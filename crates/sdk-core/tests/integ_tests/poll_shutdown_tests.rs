use crate::{
    common::{CoreWfStarter, get_integ_server_options, init_integ_telem, integ_worker_config},
    integ_tests::mk_nexus_endpoint_for_client,
};
use futures_util::FutureExt;
use prost::Message;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use temporalio_client::{
    Connection, GrpcCompression,
    callback_based::{CallbackBasedGrpcService, GrpcSuccessResponse},
    grpc::WorkflowService,
};
use temporalio_common::{
    protos::{
        coresdk::{
            ActivityTaskCompletion,
            activity_result::ActivityExecutionResult,
            nexus::{NexusTaskCompletion, nexus_task_completion},
            workflow_activation::workflow_activation_job,
            workflow_commands::{
                ActivityCancellationType, ScheduleNexusOperation, workflow_command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{nexus::v1 as nexus, workflowservice::v1 as api},
    },
    worker::WorkerTaskTypes,
};
use temporalio_sdk_core::{
    ActivitySlotKind, FixedSizeSlotSupplier, NexusSlotKind, PollError, PollerBehavior, SlotKind,
    SlotMarkUsedContext, SlotReleaseContext, SlotReservationContext, SlotSupplier,
    SlotSupplierPermit, TunerBuilder, init_worker, prost_dur,
    test_help::{WorkerExt, WorkerTestHelpers, schedule_activity_cmd},
};
use tokio::{sync::Notify, time::timeout};
use tonic::{Request, Response, Status, metadata::MetadataMap};

#[derive(Default)]
struct PollReplyGate {
    polls_started: AtomicUsize,
    two_polls_started: Notify,
    valid_received: Notify,
    empty_received: Notify,
    release_valid: Notify,
    task_token: Mutex<Vec<u8>>,
}

impl PollReplyGate {
    fn poll_started(&self) {
        if self.polls_started.fetch_add(1, Ordering::SeqCst) == 1 {
            self.two_polls_started.notify_one();
        }
    }

    async fn hold_valid(&self, task_token: &[u8]) {
        if task_token.is_empty() {
            self.empty_received.notify_one();
        } else {
            *self.task_token.lock().unwrap() = task_token.to_vec();
            self.valid_received.notify_one();
            self.release_valid.notified().await;
        }
    }
}

fn server_response<T: Message>(response: Response<T>) -> GrpcSuccessResponse {
    let (metadata, message, _) = response.into_parts();
    GrpcSuccessResponse {
        headers: metadata.into_headers(),
        proto: message.encode_to_vec(),
    }
}

async fn gated_connection(gate: Arc<PollReplyGate>) -> Connection {
    let mut options = get_integ_server_options();
    options.grpc_compression = GrpcCompression::None;
    let upstream = Connection::connect(options.clone()).await.unwrap();
    options.dns_load_balancing = None;
    options.service_override = Some(CallbackBasedGrpcService {
        callback: Arc::new(move |request| {
            let gate = gate.clone();
            let mut upstream = upstream.clone();
            async move {
                macro_rules! forward {
                    ($request_type:ty, $method:ident) => {{
                        let message = <$request_type>::decode(request.proto)
                            .map_err(|e| Status::invalid_argument(e.to_string()))?;
                        let mut forwarded = Request::new(message);
                        *forwarded.metadata_mut() = MetadataMap::from_headers(request.headers);
                        upstream.$method(forwarded).await?
                    }};
                }
                Ok(match request.rpc.as_str() {
                    "GetSystemInfo" => {
                        server_response(forward!(api::GetSystemInfoRequest, get_system_info))
                    }
                    "DescribeNamespace" => {
                        server_response(forward!(api::DescribeNamespaceRequest, describe_namespace))
                    }
                    "RecordWorkerHeartbeat" => server_response(forward!(
                        api::RecordWorkerHeartbeatRequest,
                        record_worker_heartbeat
                    )),
                    "ShutdownWorker" => {
                        server_response(forward!(api::ShutdownWorkerRequest, shutdown_worker))
                    }
                    "PollActivityTaskQueue" => {
                        gate.poll_started();
                        let response =
                            forward!(api::PollActivityTaskQueueRequest, poll_activity_task_queue);
                        if response.get_ref().task_token.is_empty() {
                            assert_eq!(
                                response.get_ref(),
                                &api::PollActivityTaskQueueResponse::default()
                            );
                        }
                        gate.hold_valid(&response.get_ref().task_token).await;
                        server_response(response)
                    }
                    "PollNexusTaskQueue" => {
                        gate.poll_started();
                        let response =
                            forward!(api::PollNexusTaskQueueRequest, poll_nexus_task_queue);
                        if response.get_ref().task_token.is_empty() {
                            assert_eq!(
                                response.get_ref(),
                                &api::PollNexusTaskQueueResponse::default()
                            );
                        }
                        gate.hold_valid(&response.get_ref().task_token).await;
                        server_response(response)
                    }
                    "RespondActivityTaskCompleted" => server_response(forward!(
                        api::RespondActivityTaskCompletedRequest,
                        respond_activity_task_completed
                    )),
                    "RespondNexusTaskCompleted" => server_response(forward!(
                        api::RespondNexusTaskCompletedRequest,
                        respond_nexus_task_completed
                    )),
                    rpc => panic!("Unexpected RPC through the poll gate: {rpc}"),
                })
            }
            .boxed()
        }),
    });
    Connection::connect(options).await.unwrap()
}

struct EmptyPollRelease<SK> {
    inner: FixedSizeSlotSupplier<SK>,
    released: Arc<Notify>,
}

#[async_trait::async_trait]
impl<SK: SlotKind + Send + Sync> SlotSupplier for EmptyPollRelease<SK> {
    type SlotKind = SK;

    async fn reserve_slot(&self, ctx: &dyn SlotReservationContext) -> SlotSupplierPermit {
        self.inner.reserve_slot(ctx).await
    }

    fn try_reserve_slot(&self, ctx: &dyn SlotReservationContext) -> Option<SlotSupplierPermit> {
        self.inner.try_reserve_slot(ctx)
    }

    fn mark_slot_used(&self, ctx: &dyn SlotMarkUsedContext<SlotKind = SK>) {
        self.inner.mark_slot_used(ctx);
    }

    fn release_slot(&self, ctx: &dyn SlotReleaseContext<SlotKind = SK>) {
        self.inner.release_slot(ctx);
        if ctx.info().is_none() {
            self.released.notify_one();
        }
    }

    fn available_slots(&self) -> Option<usize> {
        self.inner.available_slots()
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::RequiresLocalServer)]
#[rstest::rstest]
#[case::activity(false)]
#[case::nexus(true)]
#[tokio::test]
async fn shutdown_drains_server_task_after_empty_poll(#[case] is_nexus: bool) {
    timeout(Duration::from_secs(30), async {
        let name = if is_nexus {
            "shutdown_nexus_poll"
        } else {
            "shutdown_activity_poll"
        };
        let mut starter = CoreWfStarter::new(name);
        starter.set_core_task_types(WorkerTaskTypes::workflow_only());
        let workflow_worker = starter.get_core_worker().await;
        let client = starter.get_core_client().await;
        let task_queue = format!("{}-tasks", starter.get_task_queue());
        let gate = Arc::new(PollReplyGate::default());
        let connection = gated_connection(gate.clone()).await;
        let empty_released = Arc::new(Notify::new());
        let mut tuner = TunerBuilder::default();
        if is_nexus {
            tuner.nexus_slot_supplier(Arc::new(EmptyPollRelease::<NexusSlotKind> {
                inner: FixedSizeSlotSupplier::new(2),
                released: empty_released.clone(),
            }));
        } else {
            tuner.activity_slot_supplier(Arc::new(EmptyPollRelease::<ActivitySlotKind> {
                inner: FixedSizeSlotSupplier::new(2),
                released: empty_released.clone(),
            }));
        }
        let mut config = integ_worker_config(&task_queue);
        config.task_types = WorkerTaskTypes {
            enable_workflows: false,
            enable_local_activities: false,
            enable_remote_activities: !is_nexus,
            enable_nexus: is_nexus,
        };
        config.max_outstanding_workflow_tasks = None;
        config.max_outstanding_activities = None;
        config.max_outstanding_local_activities = None;
        config.max_outstanding_nexus_tasks = None;
        config.tuner = Some(Arc::new(tuner.build()));
        config.activity_task_poller_behavior = Some(PollerBehavior::SimpleMaximum(2));
        config.nexus_task_poller_behavior = Some(PollerBehavior::SimpleMaximum(2));
        let worker =
            Arc::new(init_worker(init_integ_telem().unwrap(), config, connection).unwrap());
        worker.validate().await.unwrap();
        let polling_worker = worker.clone();
        let poll = tokio::spawn(async move {
            if is_nexus {
                polling_worker
                    .poll_nexus_task()
                    .await
                    .map(|task| task.unwrap_task().task_token)
            } else {
                polling_worker
                    .poll_activity_task()
                    .await
                    .map(|task| task.task_token)
            }
        });
        gate.two_polls_started.notified().await;
        let command = if is_nexus {
            workflow_command::Variant::ScheduleNexusOperation(ScheduleNexusOperation {
                seq: 1,
                endpoint: mk_nexus_endpoint_for_client(&client, &task_queue).await,
                service: "service".to_owned(),
                operation: "operation".to_owned(),
                schedule_to_close_timeout: Some(prost_dur!(from_secs(30))),
                ..Default::default()
            })
        } else {
            schedule_activity_cmd(
                1,
                &task_queue,
                "activity",
                ActivityCancellationType::TryCancel,
                Duration::from_secs(30),
                Duration::from_secs(30),
            )
        };
        starter.start_wf().await;
        let activation = workflow_worker.poll_workflow_activation().await.unwrap();
        workflow_worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                activation.run_id,
                vec![command],
            ))
            .await
            .unwrap();
        gate.valid_received.notified().await;
        worker.initiate_shutdown();
        gate.empty_received.notified().await;
        // The empty reply must reach Core first while another accepted task is still pending.
        empty_released.notified().await;
        gate.release_valid.notify_one();
        let task_token = poll
            .await
            .unwrap()
            .expect("The accepted server task must survive shutdown");
        assert_eq!(task_token, *gate.task_token.lock().unwrap());
        if is_nexus {
            worker
                .complete_nexus_task(NexusTaskCompletion {
                    task_token,
                    status: Some(nexus_task_completion::Status::Completed(nexus::Response {
                        variant: Some(nexus::response::Variant::StartOperation(
                            nexus::StartOperationResponse {
                                variant: Some(
                                    nexus::start_operation_response::Variant::SyncSuccess(
                                        nexus::start_operation_response::Sync::default(),
                                    ),
                                ),
                            },
                        )),
                    })),
                })
                .await
                .unwrap();
            assert_matches!(worker.poll_nexus_task().await, Err(PollError::ShutDown));
        } else {
            worker
                .complete_activity_task(ActivityTaskCompletion {
                    task_token,
                    result: Some(ActivityExecutionResult::ok(Default::default())),
                })
                .await
                .unwrap();
            assert_matches!(worker.poll_activity_task().await, Err(PollError::ShutDown));
        }
        worker.shutdown().await;
        let activation = workflow_worker.poll_workflow_activation().await.unwrap();
        assert!(activation.jobs.iter().any(|job| matches!(
            &job.variant,
            Some(
                workflow_activation_job::Variant::ResolveActivity(_)
                    | workflow_activation_job::Variant::ResolveNexusOperation(_)
            )
        )));
        workflow_worker.complete_execution(&activation.run_id).await;
        starter.wait_for_default_wf_finish().await.unwrap();
        workflow_worker.drain_pollers_and_shutdown_ref().await;
    })
    .await
    .expect("The real server shutdown test must finish");
}
