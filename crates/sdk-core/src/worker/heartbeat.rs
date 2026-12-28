use crate::{
    WorkerClient, WorkerConfig,
    worker::{
        PollError, PollerBehavior, TaskPollers, Worker, WorkerTelemetry, WorkerVersioningStrategy,
        worker_control_task_queue,
    },
};
use futures_util::FutureExt;
use parking_lot::RwLock;
use prost::Message;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use temporalio_client::{
    request_extensions::WORKER_COMMAND_REPLY,
    worker::{NamespaceDescriptionSource, SharedNamespaceWorkerTrait, WorkerCallbacks},
};
use temporalio_common::{
    protos::{
        TaskToken,
        coresdk::nexus::{NexusTask, NexusTaskCompletion, nexus_task, nexus_task_completion},
        temporal::api::{
            common::v1::Payload,
            nexus,
            nexusservices::workerservice::v1::{ExecuteCommandsRequest, ExecuteCommandsResponse},
            worker::v1::{
                WorkerCommandResult, worker_command::Type as WorkerCommandType,
                worker_command_result::Type as WorkerCommandResultType,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// SharedNamespaceWorker is responsible for polling nexus-delivered worker commands and sending
/// worker heartbeats to the server. This invokes callbacks on all workers in the same process that
/// share the same namespace.
pub(crate) struct SharedNamespaceWorker {
    callbacks_map: Arc<RwLock<HashMap<Uuid, RegisteredWorker>>>,
    namespace: String,
    cancel: CancellationToken,
    worker_control_task_queue_enabled: Arc<AtomicBool>,
    workers_changed: Arc<Notify>,
}

struct RegisteredWorker {
    callbacks: WorkerCallbacks,
    /// Whether a heartbeat RPC which included this registration has succeeded. Belongs to the
    /// registration rather than to the worker instance key, so that an RPC which outlives the
    /// registration can't mark a later one as reported.
    reported: Arc<AtomicBool>,
}

impl SharedNamespaceWorker {
    pub(crate) fn new(
        client: Arc<dyn WorkerClient>,
        namespace: String,
        heartbeat_interval: Duration,
        telemetry: Option<WorkerTelemetry>,
        namespace_description: Arc<NamespaceDescriptionSource>,
    ) -> Result<Self, anyhow::Error> {
        let workers_changed = Arc::new(Notify::new());
        let cancel = CancellationToken::new();
        let callbacks_map = Arc::new(RwLock::new(HashMap::<Uuid, RegisteredWorker>::new()));
        let worker_control_task_queue_enabled = Arc::new(AtomicBool::new(false));

        tokio::spawn({
            let client = client.clone();
            let namespace = namespace.clone();
            let callbacks_map = callbacks_map.clone();
            let cancel = cancel.clone();
            let worker_control_task_queue_enabled = worker_control_task_queue_enabled.clone();
            let workers_changed = workers_changed.clone();
            async move {
                let worker_commands_supported = match namespace_description
                    .resolve(|| client.describe_namespace())
                    .await
                {
                    Ok(namespace_resp) => {
                        let caps = namespace_resp
                            .namespace_info
                            .as_ref()
                            .and_then(|info| info.capabilities.as_ref());
                        if caps.map(|c| c.worker_heartbeats) != Some(true) {
                            debug!(
                                "Worker heartbeating configured for runtime, but server version does not support it."
                            );
                            return;
                        }
                        caps.map(|c| c.worker_commands).unwrap_or(false)
                    }
                    Err(e) => {
                        warn!(error=?e, "Network error while describing namespace for heartbeat capabilities");
                        return;
                    }
                };

                // Returns true if the heartbeat loop should stop.
                async fn tick_heartbeat(
                    client: &Arc<dyn WorkerClient>,
                    namespace: &str,
                    callbacks_map: &Arc<RwLock<HashMap<Uuid, RegisteredWorker>>>,
                ) -> bool {
                    let hb_callbacks: Vec<_> = callbacks_map
                        .read()
                        .values()
                        .filter_map(|worker| {
                            (worker.callbacks.heartbeat)().map(|heartbeat| {
                                (
                                    heartbeat,
                                    worker.callbacks.heartbeat_success.clone(),
                                    worker.reported.clone(),
                                )
                            })
                        })
                        .collect();
                    if hb_callbacks.is_empty() {
                        return false;
                    }
                    let mut hb_to_send = Vec::with_capacity(hb_callbacks.len());
                    for (heartbeat, _, _) in &hb_callbacks {
                        let mut heartbeat = heartbeat.clone();
                        // All of these heartbeat details rely on a client. To avoid circular
                        // dependencies, this must be populated from within SharedNamespaceWorker
                        // to get info from the current client
                        client.set_heartbeat_client_fields(&mut heartbeat);
                        hb_to_send.push(heartbeat);
                    }
                    if let Err(e) = client
                        .record_worker_heartbeat(namespace.to_owned(), hb_to_send)
                        .await
                    {
                        if matches!(e.code(), tonic::Code::Unimplemented) {
                            return true;
                        }
                        warn!(error=?e, "Network error while sending worker heartbeat");
                    } else {
                        for (_, heartbeat_success, reported) in hb_callbacks {
                            reported.store(true, Ordering::Relaxed);
                            if let Some(heartbeat_success) = heartbeat_success {
                                heartbeat_success();
                            }
                        }
                    }
                    false
                }

                // Returns true if the polling loop should stop.
                async fn handle_nexus_poll(
                    worker: &Worker,
                    callbacks_map: &Arc<RwLock<HashMap<Uuid, RegisteredWorker>>>,
                    nexus_result: Result<NexusTask, PollError>,
                ) -> bool {
                    match nexus_result {
                        Ok(task) => {
                            handle_worker_command_task(worker, callbacks_map, task).await;
                            false
                        }
                        Err(PollError::ShutDown) => true,
                        Err(e) => {
                            warn!(error=?e, control_task_queue=%worker.config.task_queue, "Error polling nexus task for worker commands");
                            false
                        }
                    }
                }

                if worker_commands_supported {
                    let config = WorkerConfig::builder()
                        .namespace(namespace.clone())
                        .task_queue(worker_control_task_queue(
                            &namespace,
                            &client.worker_grouping_key().to_string(),
                        ))
                        .task_types(WorkerTaskTypes::nexus_only())
                        .max_outstanding_nexus_tasks(5_usize)
                        .versioning_strategy(WorkerVersioningStrategy::None {
                            build_id: "1.0".to_owned(),
                        })
                        .nexus_task_poller_behavior(PollerBehavior::SimpleMaximum(1_usize))
                        .build()
                        .expect("internal shared namespace worker options are valid");
                    let worker_telemetry = telemetry.filter(|_| {
                        std::env::var("TEMPORAL_ENABLE_WORKER_COMMAND_METRICS")
                            .is_ok_and(|value| value.eq_ignore_ascii_case("true"))
                    });
                    match Worker::new_with_pollers(
                        config,
                        None,
                        client.clone(),
                        TaskPollers::Real,
                        worker_telemetry,
                        None,
                        true,
                    ) {
                        Ok(worker) => {
                            worker_control_task_queue_enabled.store(true, Ordering::Relaxed);
                            tokio::spawn({
                                let cm = callbacks_map.clone();
                                let cancel = cancel.clone();
                                let worker_control_task_queue_enabled =
                                    worker_control_task_queue_enabled.clone();
                                async move {
                                    loop {
                                        tokio::select! {
                                            nexus_result = worker.poll_nexus_task() => {
                                                if handle_nexus_poll(&worker, &cm, nexus_result).await {
                                                    break;
                                                }
                                            }
                                            _ = cancel.cancelled() => break,
                                        }
                                    }
                                    worker_control_task_queue_enabled
                                        .store(false, Ordering::Relaxed);
                                    worker.shutdown().await;
                                }
                            });
                        }
                        Err(e) => {
                            warn!(error=?e, "Failed to build worker for nexus command polling");
                        }
                    }
                } else {
                    debug!("Server does not support the worker_commands capability");
                }

                let mut ticker = tokio::time::interval(heartbeat_interval);
                // The first tick is immediate and covers every worker started by then. Reacting to
                // their notifications before it would report them twice in a row.
                ticker.tick().await;
                let mut periodic_heartbeat_due = true;
                loop {
                    // What follows covers any earlier notification. Leaving it stored would cause
                    // an immediate retry if the heartbeat fails, rather than one at the next tick.
                    let _ = workers_changed.notified().now_or_never();
                    // Workers which haven't started have no heartbeat, so registering one only causes
                    // an RPC if a started worker is still unreported, such as after a failure.
                    // Retrying that early is fine, since each notification allows only one attempt.
                    let heartbeat_due = periodic_heartbeat_due
                        || callbacks_map.read().values().any(|worker| {
                            !worker.reported.load(Ordering::Relaxed)
                                && (worker.callbacks.heartbeat)().is_some()
                        });
                    if heartbeat_due && tick_heartbeat(&client, &namespace, &callbacks_map).await {
                        break;
                    }
                    periodic_heartbeat_due = tokio::select! {
                        _ = ticker.tick() => true,
                        // Stores a permit if notified during an RPC, so that isn't missed.
                        _ = workers_changed.notified() => false,
                        _ = cancel.cancelled() => break,
                    };
                }
            }
        });

        Ok(Self {
            callbacks_map,
            namespace,
            cancel,
            worker_control_task_queue_enabled,
            workers_changed,
        })
    }
}

impl SharedNamespaceWorkerTrait for SharedNamespaceWorker {
    fn namespace(&self) -> String {
        self.namespace.clone()
    }

    fn register_callback(&self, worker_instance_key: Uuid, callbacks: WorkerCallbacks) {
        self.callbacks_map.write().insert(
            worker_instance_key,
            RegisteredWorker {
                callbacks,
                reported: Arc::new(AtomicBool::new(false)),
            },
        );
        // A worker whose client was replaced may have started already, which it only notifies of
        // once.
        self.workers_changed.notify_one();
    }

    fn unregister_callback(&self, worker_instance_key: Uuid) -> (Option<WorkerCallbacks>, bool) {
        let mut callbacks_map = self.callbacks_map.write();
        let callbacks = callbacks_map
            .remove(&worker_instance_key)
            .map(|worker| worker.callbacks);
        if callbacks_map.is_empty() {
            self.cancel.cancel();
        }
        (callbacks, callbacks_map.is_empty())
    }

    fn notify_worker_started(&self) {
        self.workers_changed.notify_one();
    }

    fn num_workers(&self) -> usize {
        self.callbacks_map.read().len()
    }

    fn worker_control_task_queue_enabled(&self) -> bool {
        self.worker_control_task_queue_enabled
            .load(Ordering::Relaxed)
    }
}

async fn handle_worker_command_task(
    worker: &Worker,
    callbacks_map: &Arc<RwLock<HashMap<Uuid, RegisteredWorker>>>,
    task: NexusTask,
) {
    let Some(nexus_task::Variant::Task(poll_resp)) = task.variant else {
        return;
    };

    let task_token = poll_resp.task_token.clone();

    let Some(request) = poll_resp.request.as_ref() else {
        warn!("Worker command nexus task missing request");
        return;
    };

    let Some(nexus::v1::request::Variant::StartOperation(start_op)) = &request.variant else {
        warn!("Worker command nexus task has unexpected request variant");
        return;
    };

    let payload_data = start_op
        .payload
        .as_ref()
        .map(|p| p.data.as_slice())
        .unwrap_or_default();

    let exec_req = match ExecuteCommandsRequest::decode(payload_data) {
        Ok(req) => req,
        Err(e) => {
            warn!(error=?e, "Failed to decode ExecuteCommandsRequest");
            return;
        }
    };

    let mut results = Vec::with_capacity(exec_req.commands.len());
    for command in &exec_req.commands {
        let result_type = match &command.r#type {
            Some(WorkerCommandType::CancelActivity(cancel_cmd)) => {
                let tt: TaskToken = cancel_cmd.task_token.clone().into();
                let cancel_callbacks: Vec<_> = callbacks_map
                    .read()
                    .values()
                    .filter_map(|worker| worker.callbacks.cancel_activity.clone())
                    .collect();
                for cb in cancel_callbacks {
                    if cb(tt.clone()) {
                        break;
                    }
                }
                Some(WorkerCommandResultType::CancelActivity(
                    temporalio_common::protos::temporal::api::worker::v1::CancelActivityResult {},
                ))
            }
            // Core does not advertise workflow heartbeat notification support on its polls.
            Some(WorkerCommandType::WorkflowHeartbeatNotification(_)) => {
                warn!("Ignoring unsupported workflow heartbeat notification worker command");
                None
            }
            None => {
                warn!("Worker command has no type set");
                None
            }
        };
        results.push(WorkerCommandResult {
            r#type: result_type,
        });
    }

    let response = ExecuteCommandsResponse { results };
    let response_bytes = response.encode_to_vec();

    let completion = NexusTaskCompletion {
        task_token,
        status: Some(nexus_task_completion::Status::Completed(
            nexus::v1::Response {
                variant: Some(nexus::v1::response::Variant::StartOperation(
                    nexus::v1::StartOperationResponse {
                        variant: Some(nexus::v1::start_operation_response::Variant::SyncSuccess(
                            nexus::v1::start_operation_response::Sync {
                                payload: Some(Payload {
                                    data: response_bytes,
                                    ..Default::default()
                                }),
                                links: vec![],
                            },
                        )),
                    },
                )),
            },
        )),
    };

    if let Err(e) = WORKER_COMMAND_REPLY
        .scope((), worker.complete_nexus_task(completion))
        .await
    {
        warn!(error=?e, control_task_queue=%worker.config.task_queue, "Failed to complete worker command nexus task");
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        WorkerClient,
        test_help::{NAMESPACE, WorkerExt, test_worker_cfg},
        worker,
        worker::{
            PollError, PollerBehavior, WorkerVersioningStrategy,
            client::{
                WorkerClientBag,
                mocks::{mock_manual_worker_client, mock_worker_client},
            },
        },
    };
    use futures_util::FutureExt;
    use prost::Message;
    use rstest::rstest;
    use std::{
        future,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use temporalio_client::{
        Connection, ConnectionOptions, SharedReplaceableClient,
        callback_based::{CallbackBasedGrpcService, GrpcSuccessResponse},
        worker::{
            CancelActivityCallback, ClientWorker, HeartbeatCallback, SharedNamespaceWorkerTrait,
            Slot, WorkerCallbacks,
        },
    };
    use temporalio_common::{
        protos::temporal::api::{
            common::v1::Payload,
            enums::v1::{TaskQueueType, WorkerStatus},
            namespace::v1::{NamespaceInfo, namespace_info::Capabilities},
            nexus::v1::{
                Request, StartOperationRequest, request, response, start_operation_response,
            },
            nexusservices::workerservice::v1::{ExecuteCommandsRequest, ExecuteCommandsResponse},
            worker::v1::{
                CancelActivityCommand, EnvironmentInfo, WorkerCommand, WorkerHeartbeat,
                worker_command, worker_command_result,
            },
            workflowservice::v1::{
                DescribeNamespaceResponse, GetSystemInfoResponse, PollActivityTaskQueueRequest,
                PollNexusTaskQueueResponse, RecordWorkerHeartbeatRequest,
                RecordWorkerHeartbeatResponse, RespondNexusTaskCompletedResponse,
                ShutdownWorkerResponse,
            },
        },
        worker::{WorkerDeploymentOptions, WorkerTaskTypes},
    };
    use tokio::{
        sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
        time::Instant,
    };
    use tokio_util::sync::CancellationToken;
    use url::Url;
    use uuid::Uuid;

    #[tokio::test]
    async fn heartbeat_only_includes_started_workers() {
        let mut mock = mock_worker_client();
        let started_worker_key = Uuid::new_v4();
        let (recorded_tx, recorded_rx) = tokio::sync::oneshot::channel();
        let recorded_tx = Mutex::new(Some(recorded_tx));
        mock.expect_record_worker_heartbeat()
            .times(1)
            .returning(move |_, heartbeats| {
                assert_eq!(heartbeats.len(), 1);
                assert_eq!(
                    heartbeats[0].worker_instance_key,
                    started_worker_key.to_string()
                );
                if let Some(tx) = recorded_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                Ok(RecordWorkerHeartbeatResponse {})
            });
        mock.expect_describe_namespace().returning(|| {
            Ok(DescribeNamespaceResponse {
                namespace_info: Some(NamespaceInfo {
                    capabilities: Some(Capabilities {
                        worker_heartbeats: true,
                        ..Capabilities::default()
                    }),
                    ..NamespaceInfo::default()
                }),
                ..DescribeNamespaceResponse::default()
            })
        });
        let client: Arc<dyn WorkerClient> = Arc::new(mock);
        let shared_worker = super::SharedNamespaceWorker::new(
            client,
            "test-namespace".to_string(),
            Duration::from_millis(100),
            None,
            Arc::new(temporalio_client::worker::NamespaceDescriptionSource::unresolved()),
        )
        .unwrap();
        shared_worker.register_callback(
            Uuid::new_v4(),
            WorkerCallbacks::new(Arc::new(|| None), None, None),
        );
        shared_worker.register_callback(
            started_worker_key,
            WorkerCallbacks::new(
                Arc::new(move || {
                    Some(WorkerHeartbeat {
                        worker_instance_key: started_worker_key.to_string(),
                        ..Default::default()
                    })
                }),
                None,
                None,
            ),
        );

        tokio::time::timeout(Duration::from_secs(5), recorded_rx)
            .await
            .expect("worker heartbeat was not recorded in time")
            .expect("heartbeat sender was dropped");
        shared_worker.cancel.cancel();
    }

    #[tokio::test]
    async fn worker_heartbeat_basic() {
        let mut mock = mock_worker_client();
        let heartbeat_count = Arc::new(AtomicUsize::new(0));
        let heartbeat_count_clone = heartbeat_count.clone();
        let (third_heartbeat_tx, third_heartbeat_rx) = tokio::sync::oneshot::channel();
        let third_heartbeat_tx = Mutex::new(Some(third_heartbeat_tx));
        mock.expect_poll_workflow_task()
            .returning(move |_namespace, _task_queue| Ok(Default::default()));
        mock.expect_poll_nexus_task()
            .returning(move |_poll_options, _nexus_options| Ok(Default::default()));
        mock.expect_record_worker_heartbeat().times(3).returning(
            move |_namespace, worker_heartbeat| {
                assert_eq!(1, worker_heartbeat.len());
                let heartbeat = worker_heartbeat[0].clone();
                let heartbeat_index = heartbeat_count_clone.fetch_add(1, Ordering::Relaxed);
                if heartbeat_index == 2
                    && let Some(tx) = third_heartbeat_tx.lock().unwrap().take()
                {
                    let _ = tx.send(());
                }
                assert_eq!(heartbeat.environment.is_some(), heartbeat_index < 2);
                let host_info = heartbeat.host_info.clone().unwrap();
                assert_eq!("test-identity", heartbeat.worker_identity);
                assert!(!heartbeat.worker_instance_key.is_empty());
                assert_eq!(
                    host_info.host_name,
                    gethostname::gethostname().to_string_lossy().to_string()
                );
                assert_eq!(host_info.process_id, std::process::id().to_string());
                assert_eq!(heartbeat.sdk_name, "test-core");
                assert_eq!(heartbeat.sdk_version, "0.0.0");
                assert!(heartbeat.heartbeat_time.is_some());
                assert!(heartbeat.start_time.is_some());

                if heartbeat_index == 0 {
                    Err(tonic::Status::unavailable("heartbeat retry"))
                } else {
                    Ok(RecordWorkerHeartbeatResponse {})
                }
            },
        );
        mock.expect_describe_namespace().returning(move || {
            Ok(DescribeNamespaceResponse {
                namespace_info: Some(NamespaceInfo {
                    capabilities: Some(Capabilities {
                        worker_heartbeats: true,
                        ..Capabilities::default()
                    }),
                    ..NamespaceInfo::default()
                }),
                ..DescribeNamespaceResponse::default()
            })
        });

        let config = test_worker_cfg()
            .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(1_usize))
            .max_outstanding_activities(1_usize)
            .build()
            .unwrap();

        let client = Arc::new(mock);
        let worker = worker::Worker::new(
            config,
            None,
            client.clone(),
            None,
            Some(Duration::from_millis(100)),
            Some(Arc::new(EnvironmentInfo::default())),
        )
        .unwrap();

        let heartbeat_callback = worker
            .client_worker_registrator
            .heartbeat_manager
            .as_ref()
            .unwrap()
            .heartbeat_callback
            .clone();
        assert!(heartbeat_callback().is_none());
        worker.mark_started();
        assert!(heartbeat_callback().is_some());
        tokio::time::timeout(Duration::from_secs(5), third_heartbeat_rx)
            .await
            .expect("worker heartbeat was not recorded in time")
            .expect("heartbeat sender was dropped");
        worker.drain_pollers_and_shutdown().await;

        assert_eq!(3, heartbeat_count.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn heartbeat_reports_auto_enroll_after_worker_starts() {
        let mut mock = mock_worker_client();
        let (reported_tx, reported_rx) = tokio::sync::oneshot::channel();
        let reported_tx = Mutex::new(Some(reported_tx));
        mock.expect_record_worker_heartbeat()
            .returning(move |_, heartbeats| {
                if let Some(tx) = reported_tx.lock().unwrap().take() {
                    let is_autoscaling = heartbeats[0]
                        .activity_poller_info
                        .as_ref()
                        .unwrap()
                        .is_autoscaling;
                    let _ = tx.send(is_autoscaling);
                }
                Ok(RecordWorkerHeartbeatResponse {})
            });
        mock.expect_describe_namespace().times(1).returning(|| {
            Ok(DescribeNamespaceResponse {
                namespace_info: Some(NamespaceInfo {
                    capabilities: Some(Capabilities {
                        worker_heartbeats: true,
                        poller_autoscaling_auto_enroll: true,
                        ..Capabilities::default()
                    }),
                    ..NamespaceInfo::default()
                }),
                ..DescribeNamespaceResponse::default()
            })
        });

        let mut config = test_worker_cfg().build().unwrap();
        config.task_types = WorkerTaskTypes::activity_only();
        let worker = worker::Worker::new(
            config,
            None,
            Arc::new(mock),
            None,
            Some(Duration::from_secs(60)),
            None,
        )
        .unwrap();

        worker.validate().await.unwrap();
        worker.mark_started();
        let reported_autoscaling = tokio::time::timeout(Duration::from_secs(5), reported_rx)
            .await
            .expect("worker heartbeat was not recorded in time")
            .expect("heartbeat sender was dropped");
        worker.drain_pollers_and_shutdown().await;

        assert!(
            reported_autoscaling,
            "heartbeat emitted after startup must reflect namespace auto-enrollment"
        );
    }

    #[tokio::test]
    async fn worker_commands_not_polled_when_capability_disabled() {
        let mut mock = mock_worker_client();
        let namespace = format!("{}-{}", crate::test_help::NAMESPACE, Uuid::new_v4());

        let poll_called = Arc::new(AtomicBool::new(false));
        let poll_called_clone = poll_called.clone();
        mock.expect_poll_nexus_task().returning(move |_, _| {
            poll_called_clone.store(true, Ordering::SeqCst);
            Ok(Default::default())
        });

        let heartbeat_count = Arc::new(AtomicUsize::new(0));
        let heartbeat_count_clone = heartbeat_count.clone();
        mock.expect_record_worker_heartbeat()
            .returning(move |_, _| {
                heartbeat_count_clone.fetch_add(1, Ordering::Relaxed);
                Ok(RecordWorkerHeartbeatResponse {})
            });
        mock.expect_describe_namespace().returning(|| {
            Ok(DescribeNamespaceResponse {
                namespace_info: Some(NamespaceInfo {
                    capabilities: Some(Capabilities {
                        worker_heartbeats: true,
                        worker_commands: false,
                        ..Capabilities::default()
                    }),
                    ..NamespaceInfo::default()
                }),
                ..DescribeNamespaceResponse::default()
            })
        });

        let client: Arc<dyn WorkerClient> = Arc::new(mock);
        let shared_worker = super::SharedNamespaceWorker::new(
            client.clone(),
            namespace.clone(),
            Duration::from_millis(100),
            None,
            Arc::new(temporalio_client::worker::NamespaceDescriptionSource::unresolved()),
        )
        .unwrap();

        let (callback_tx, callback_rx) = tokio::sync::oneshot::channel();
        let callback_tx = Mutex::new(Some(callback_tx));
        shared_worker.register_callback(
            Uuid::new_v4(),
            WorkerCallbacks::new(
                Arc::new(move || {
                    if let Some(tx) = callback_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    None
                }),
                None,
                None,
            ),
        );
        tokio::time::timeout(Duration::from_secs(5), callback_rx)
            .await
            .expect("heartbeat callback was not invoked in time")
            .expect("heartbeat callback sender was dropped");
        tokio::task::yield_now().await;
        assert_eq!(heartbeat_count.load(Ordering::Relaxed), 0);
        assert!(
            !shared_worker
                .worker_control_task_queue_enabled
                .load(Ordering::Relaxed),
            "control task queue must stay disabled without the worker_commands capability"
        );
        shared_worker.cancel.cancel();

        assert!(
            !poll_called.load(Ordering::SeqCst),
            "shared namespace worker must not poll worker commands without the capability"
        );
    }

    #[tokio::test]
    async fn worker_command_cancel_activity() {
        let mut mock = mock_worker_client();
        let namespace = format!("{}-{}", crate::test_help::NAMESPACE, Uuid::new_v4());

        let activity_task_token = vec![1, 2, 3, 4];

        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
        let completion_tx = Mutex::new(Some(completion_tx));

        let poll_returned_command = Arc::new(AtomicBool::new(false));
        let poll_returned_command_clone = poll_returned_command.clone();
        let at_clone = activity_task_token.clone();
        let expected_task_queue_prefix = format!("temporal-sys/worker-commands/{namespace}/");
        mock.expect_poll_nexus_task()
            .returning(move |poll_options, nexus_options| {
                assert!(
                    nexus_options.worker_commands_queue,
                    "shared namespace worker must poll the worker-commands queue"
                );
                let task_queue_grouping_key = poll_options
                    .task_queue
                    .strip_prefix(&expected_task_queue_prefix)
                    .expect("shared namespace worker must poll its own control task queue");
                Uuid::parse_str(task_queue_grouping_key)
                    .expect("control task queue must include worker grouping key");
                if !poll_returned_command_clone.swap(true, Ordering::SeqCst) {
                    let exec_req = ExecuteCommandsRequest {
                        commands: vec![WorkerCommand {
                            r#type: Some(worker_command::Type::CancelActivity(
                                CancelActivityCommand {
                                    task_token: at_clone.clone(),
                                },
                            )),
                        }],
                    };
                    Ok(PollNexusTaskQueueResponse {
                        task_token: vec![99],
                        request: Some(Request {
                            header: Default::default(),
                            scheduled_time: None,
                            endpoint: String::new(),
                            variant: Some(request::Variant::StartOperation(
                                StartOperationRequest {
                                    service:
                                        "temporal.api.nexusservices.workerservice.v1.WorkerService"
                                            .to_string(),
                                    operation: "ExecuteCommands".to_string(),
                                    request_id: "test-req-id".to_string(),
                                    callback: String::new(),
                                    payload: Some(Payload {
                                        data: exec_req.encode_to_vec(),
                                        ..Default::default()
                                    }),
                                    callback_header: Default::default(),
                                    links: vec![],
                                },
                            )),
                            capabilities: None,
                        }),
                        ..Default::default()
                    })
                } else {
                    Ok(Default::default())
                }
            });
        mock.expect_complete_nexus_task()
            .returning(move |_task_token, response| {
                if let Some(tx) = completion_tx.lock().unwrap().take() {
                    let _ = tx.send(response);
                }
                Ok(RespondNexusTaskCompletedResponse {})
            });

        mock.expect_record_worker_heartbeat()
            .returning(move |_namespace, _worker_heartbeat| Ok(RecordWorkerHeartbeatResponse {}));
        mock.expect_describe_namespace().returning(move || {
            Ok(DescribeNamespaceResponse {
                namespace_info: Some(NamespaceInfo {
                    capabilities: Some(Capabilities {
                        worker_heartbeats: true,
                        worker_commands: true,
                        ..Capabilities::default()
                    }),
                    ..NamespaceInfo::default()
                }),
                ..DescribeNamespaceResponse::default()
            })
        });

        let mut config = test_worker_cfg()
            .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(1_usize))
            .max_outstanding_activities(1_usize)
            .build()
            .unwrap();
        config.namespace = namespace.clone();
        config.task_types = WorkerTaskTypes::activity_only();

        let client = Arc::new(mock);
        let worker = worker::Worker::new(
            config,
            None,
            client.clone(),
            None,
            Some(Duration::from_millis(100)),
            None,
        )
        .unwrap();

        worker.mark_started();
        let response = tokio::time::timeout(Duration::from_secs(5), completion_rx)
            .await
            .expect("nexus task was not completed in time")
            .expect("completion sender was dropped");
        assert!(
            client
                .workers()
                .worker_control_task_queue_enabled(&namespace),
            "control task queue must be enabled while the command worker is polling"
        );
        worker.drain_pollers_and_shutdown().await;
        assert!(
            !client
                .workers()
                .worker_control_task_queue_enabled(&namespace),
            "control task queue must be disabled after the command worker shuts down"
        );

        let start_op = match response.variant {
            Some(response::Variant::StartOperation(s)) => s,
            other => panic!("Expected StartOperation response, got {:?}", other),
        };
        let sync_resp = match start_op.variant {
            Some(start_operation_response::Variant::SyncSuccess(s)) => s,
            other => panic!("Expected SyncSuccess, got {:?}", other),
        };
        let payload_data = sync_resp.payload.expect("Should have payload").data;
        let exec_resp = ExecuteCommandsResponse::decode(payload_data.as_slice())
            .expect("Should decode ExecuteCommandsResponse");
        assert_eq!(exec_resp.results.len(), 1, "Should have one result");
        assert!(
            matches!(
                exec_resp.results[0].r#type,
                Some(worker_command_result::Type::CancelActivity(_))
            ),
            "Result should be CancelActivity"
        );
    }

    const STARTUP_TEST_INTERVAL: Duration = Duration::from_secs(60);
    /// Far enough below the interval that a periodic tick can never be mistaken for a heartbeat
    /// caused by the worker starting.
    const PROMPT_WINDOW: Duration = Duration::from_secs(1);

    #[derive(Debug)]
    struct RecordedHeartbeat {
        at: Instant,
        workers: Vec<(String, WorkerStatus)>,
    }

    impl RecordedHeartbeat {
        fn now(heartbeats: Vec<WorkerHeartbeat>) -> Self {
            Self {
                at: Instant::now(),
                workers: heartbeats
                    .into_iter()
                    .map(|hb| (hb.worker_instance_key.clone(), hb.status()))
                    .collect(),
            }
        }

        fn status_of(&self, worker_instance_key: Uuid) -> Option<WorkerStatus> {
            let key = worker_instance_key.to_string();
            self.workers
                .iter()
                .find_map(|(k, status)| (*k == key).then_some(*status))
        }

        fn includes(&self, worker_instance_key: Uuid) -> bool {
            self.status_of(worker_instance_key).is_some()
        }
    }

    fn heartbeats_supported() -> DescribeNamespaceResponse {
        DescribeNamespaceResponse {
            namespace_info: Some(NamespaceInfo {
                capabilities: Some(Capabilities {
                    worker_heartbeats: true,
                    ..Capabilities::default()
                }),
                ..NamespaceInfo::default()
            }),
            ..DescribeNamespaceResponse::default()
        }
    }

    /// Shares the namespace's heartbeat loop with the workers under test. The loop runs every
    /// callback within a tick, so this makes ticks which send nothing observable.
    struct TickProbe {
        task_queue: String,
        worker_instance_key: Uuid,
        ticks: UnboundedSender<Instant>,
    }

    impl ClientWorker for TickProbe {
        fn namespace(&self) -> &str {
            NAMESPACE
        }
        fn task_queue(&self) -> &str {
            &self.task_queue
        }
        fn try_reserve_wft_slot(&self) -> Option<Box<dyn Slot + Send>> {
            None
        }
        fn deployment_options(&self) -> Option<WorkerDeploymentOptions> {
            None
        }
        fn worker_instance_key(&self) -> Uuid {
            self.worker_instance_key
        }
        fn heartbeat_enabled(&self) -> bool {
            true
        }
        fn heartbeat_callback(&self) -> Option<HeartbeatCallback> {
            let ticks = self.ticks.clone();
            Some(Arc::new(move || {
                let _ = ticks.send(Instant::now());
                None
            }))
        }
        fn cancel_activity_callback(&self) -> Option<CancelActivityCallback> {
            None
        }
        fn new_shared_namespace_worker(
            &self,
        ) -> Result<Box<dyn SharedNamespaceWorkerTrait + Send + Sync>, anyhow::Error> {
            panic!("the probe must join the heartbeat loop created by a real worker")
        }
        fn worker_task_types(&self) -> WorkerTaskTypes {
            WorkerTaskTypes::activity_only()
        }
    }

    /// Drives real workers against a client whose namespace description is withheld until
    /// `allow_ticks` is cancelled. The heartbeat ticker is only created after that description
    /// arrives, so the gate decides whether a worker starts before or after the first tick.
    ///
    /// Requires a paused, single-threaded runtime. Virtual time then only moves once every task is
    /// idle, so reaching a deadline proves that all work possible before it has already happened.
    struct StartupHarness {
        client: Arc<dyn WorkerClient>,
        allow_ticks: CancellationToken,
        /// Heartbeat RPCs are issued but don't complete while a test holds this.
        heartbeat_rpc_gate: Arc<tokio::sync::Mutex<()>>,
        /// Applies to heartbeat RPCs issued while set.
        fail_heartbeat_rpcs: Arc<AtomicBool>,
        heartbeats: UnboundedReceiver<RecordedHeartbeat>,
        polls: UnboundedReceiver<String>,
    }

    fn client_for(connection: &Connection) -> Arc<dyn WorkerClient> {
        Arc::new(WorkerClientBag::new(
            SharedReplaceableClient::new(connection.clone()),
            NAMESPACE.to_string(),
            WorkerVersioningStrategy::None {
                build_id: String::new(),
            },
            Uuid::new_v4(),
        ))
    }

    fn heartbeating_worker(
        client: Arc<dyn WorkerClient>,
        task_types: WorkerTaskTypes,
    ) -> worker::Worker {
        let mut config = test_worker_cfg()
            .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(1_usize))
            .nexus_task_poller_behavior(PollerBehavior::SimpleMaximum(1_usize))
            .max_outstanding_activities(1_usize)
            .build()
            .unwrap();
        config.task_types = task_types;
        worker::Worker::new(
            config,
            None,
            client,
            None,
            Some(STARTUP_TEST_INTERVAL),
            None,
        )
        .unwrap()
    }

    impl StartupHarness {
        fn new() -> Self {
            let allow_ticks = CancellationToken::new();
            let heartbeat_rpc_gate = Arc::new(tokio::sync::Mutex::new(()));
            let fail_heartbeat_rpcs = Arc::new(AtomicBool::new(false));
            let (heartbeats_tx, heartbeats) = unbounded_channel();
            let (polls_tx, polls) = unbounded_channel();
            let mut mock = mock_manual_worker_client();
            mock.expect_set_heartbeat_client_fields().returning(|_| ());
            let gate = allow_ticks.clone();
            mock.expect_describe_namespace().returning(move || {
                let gate = gate.clone();
                async move {
                    gate.cancelled().await;
                    Ok(heartbeats_supported())
                }
                .boxed()
            });
            // Recorded when the RPC is issued rather than when it resolves, so that a failed RPC
            // could not be mistaken for one that was never sent.
            let gate = heartbeat_rpc_gate.clone();
            let fail_rpcs = fail_heartbeat_rpcs.clone();
            mock.expect_record_worker_heartbeat()
                .returning(move |_, heartbeats| {
                    let fail = fail_rpcs.load(Ordering::Relaxed);
                    let _ = heartbeats_tx.send(RecordedHeartbeat::now(heartbeats));
                    let gate = gate.clone();
                    async move {
                        drop(gate.lock().await);
                        if fail {
                            return Err(tonic::Status::unavailable("heartbeat failure"));
                        }
                        Ok(RecordWorkerHeartbeatResponse::default())
                    }
                    .boxed()
                });
            // Polls stay outstanding, as completing them immediately would keep the runtime busy
            // and stop virtual time from ever advancing.
            let tx = polls_tx.clone();
            mock.expect_poll_workflow_task().returning(move |opts, _| {
                let _ = tx.send(opts.task_queue);
                future::pending().boxed()
            });
            let tx = polls_tx.clone();
            mock.expect_poll_nexus_task().returning(move |opts, _| {
                let _ = tx.send(opts.task_queue);
                future::pending().boxed()
            });
            mock.expect_poll_activity_task().returning(move |opts, _| {
                let _ = polls_tx.send(opts.task_queue);
                future::pending().boxed()
            });
            Self {
                client: Arc::new(mock),
                allow_ticks,
                heartbeat_rpc_gate,
                fail_heartbeat_rpcs,
                heartbeats,
                polls,
            }
        }

        /// Uses a real connection and worker client, since replacing a worker's client swaps out
        /// state which a mock would have to imitate. Only suitable for a single worker, as each
        /// one needs its own client in order to be replaced independently.
        async fn over_connection() -> (Self, Connection) {
            let allow_ticks = CancellationToken::new();
            let heartbeat_rpc_gate = Arc::new(tokio::sync::Mutex::new(()));
            let fail_heartbeat_rpcs = Arc::new(AtomicBool::new(false));
            let (heartbeats_tx, heartbeats) = unbounded_channel();
            let (polls_tx, polls) = unbounded_channel();
            let describe_gate = allow_ticks.clone();
            let rpc_gate = heartbeat_rpc_gate.clone();
            let fail_rpcs = fail_heartbeat_rpcs.clone();
            let service = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let heartbeats_tx = heartbeats_tx.clone();
                    let polls_tx = polls_tx.clone();
                    let describe_gate = describe_gate.clone();
                    let rpc_gate = rpc_gate.clone();
                    let fail = fail_rpcs.load(Ordering::Relaxed);
                    async move {
                        let proto = match request.rpc.as_str() {
                            "GetSystemInfo" => GetSystemInfoResponse::default().encode_to_vec(),
                            "DescribeNamespace" => {
                                describe_gate.cancelled().await;
                                heartbeats_supported().encode_to_vec()
                            }
                            "RecordWorkerHeartbeat" => {
                                let req =
                                    RecordWorkerHeartbeatRequest::decode(request.proto).unwrap();
                                let _ = heartbeats_tx
                                    .send(RecordedHeartbeat::now(req.worker_heartbeat));
                                drop(rpc_gate.lock().await);
                                if fail {
                                    return Err(tonic::Status::unavailable("heartbeat failure"));
                                }
                                RecordWorkerHeartbeatResponse::default().encode_to_vec()
                            }
                            "PollActivityTaskQueue" => {
                                let req =
                                    PollActivityTaskQueueRequest::decode(request.proto).unwrap();
                                let _ = polls_tx.send(req.task_queue.unwrap().name);
                                future::pending().await
                            }
                            "ShutdownWorker" => ShutdownWorkerResponse {}.encode_to_vec(),
                            rpc => panic!("unexpected RPC: {rpc}"),
                        };
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto,
                        })
                    }
                    .boxed()
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(Url::parse("http://localhost:7233").unwrap())
                    .service_override(service)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let harness = Self {
                client: client_for(&connection),
                allow_ticks,
                heartbeat_rpc_gate,
                fail_heartbeat_rpcs,
                heartbeats,
                polls,
            };
            (harness, connection)
        }

        fn new_worker(&self) -> worker::Worker {
            self.new_worker_with(WorkerTaskTypes::activity_only())
        }

        fn new_worker_with(&self, task_types: WorkerTaskTypes) -> worker::Worker {
            heartbeating_worker(self.client.clone(), task_types)
        }

        /// Must be called after a real worker exists, since that is what creates the loop.
        fn probe_ticks(&self) -> UnboundedReceiver<Instant> {
            let (ticks, ticks_rx) = unbounded_channel();
            self.client
                .workers()
                .register_worker(
                    Arc::new(TickProbe {
                        task_queue: Uuid::new_v4().to_string(),
                        worker_instance_key: Uuid::new_v4(),
                        ticks,
                    }),
                    false,
                )
                .unwrap();
            ticks_rx
        }

        /// Returns once the worker's first poll RPC is outstanding.
        async fn start_polling(&mut self, worker: &worker::Worker) -> Instant {
            let started_at = Instant::now();
            tokio::select! {
                r = worker.poll_activity_task() => panic!("poll unexpectedly resolved: {r:?}"),
                polled = self.polls.recv() => {
                    assert_eq!(polled.as_ref(), Some(&worker.get_config().task_queue));
                }
            }
            assert_eq!(
                Instant::now(),
                started_at,
                "starting a worker must not let virtual time reach a heartbeat tick"
            );
            started_at
        }

        async fn heartbeats_until(&mut self, deadline: Instant) -> Vec<RecordedHeartbeat> {
            let mut recorded = vec![];
            while let Ok(hb) = tokio::time::timeout_at(deadline, self.heartbeats.recv()).await {
                recorded.push(hb.expect("mock client outlives the test"));
            }
            recorded
        }
    }

    #[tokio::test(start_paused = true)]
    async fn worker_started_before_first_tick_is_in_first_heartbeat() {
        let mut harness = StartupHarness::new();
        let worker = harness.new_worker();
        let worker_key = worker.worker_instance_key();
        let mut ticks = harness.probe_ticks();

        let started_at = harness.start_polling(&worker).await;
        assert!(
            ticks.is_empty(),
            "the worker must start before the first tick"
        );
        harness.allow_ticks.cancel();
        let first_tick = ticks.recv().await.unwrap();
        let prompt = harness.heartbeats_until(started_at + PROMPT_WINDOW).await;
        worker.drain_pollers_and_shutdown().await;

        assert!(
            prompt
                .iter()
                .any(|hb| hb.at == first_tick && hb.includes(worker_key)),
            "the first tick must report a worker which already started; first tick: \
             {first_tick:?}, heartbeats: {prompt:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn worker_started_after_first_tick_heartbeats_promptly() {
        let mut harness = StartupHarness::new();
        let worker = harness.new_worker();
        let worker_key = worker.worker_instance_key();
        let mut ticks = harness.probe_ticks();

        harness.allow_ticks.cancel();
        let first_tick = ticks.recv().await.unwrap();
        // The loop doesn't yield between running callbacks and either issuing the RPC or waiting
        // for its next event. With one thread, resuming here means the first tick is over.
        assert!(
            harness.heartbeats.is_empty(),
            "a worker which has not started must not be reported"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            harness.heartbeats.is_empty() && ticks.is_empty(),
            "only the first tick may have happened before the worker starts"
        );

        let started_at = harness.start_polling(&worker).await;
        let prompt = harness.heartbeats_until(started_at + PROMPT_WINDOW).await;
        let later = harness
            .heartbeats_until(started_at + STARTUP_TEST_INTERVAL + PROMPT_WINDOW)
            .await;
        worker.drain_pollers_and_shutdown().await;

        assert!(
            later.iter().any(|hb| hb.includes(worker_key)),
            "periodic heartbeats must report the started worker; heartbeats: {later:?}"
        );
        let first_reported_after = prompt
            .iter()
            .chain(&later)
            .find(|hb| hb.includes(worker_key))
            .map(|hb| hb.at - started_at);
        assert!(
            prompt.iter().any(|hb| hb.includes(worker_key)),
            "worker started {:?} after the first tick was not reported within {PROMPT_WINDOW:?} \
             of starting; first reported after {first_reported_after:?}",
            started_at - first_tick,
        );
    }

    #[tokio::test(start_paused = true)]
    async fn worker_joining_running_heartbeat_loop_heartbeats_promptly() {
        let mut harness = StartupHarness::new();
        let worker_a = harness.new_worker();
        let a_key = worker_a.worker_instance_key();
        harness.start_polling(&worker_a).await;
        harness.allow_ticks.cancel();
        let first = harness.heartbeats.recv().await.unwrap();
        let second = harness.heartbeats.recv().await.unwrap();
        assert!(first.includes(a_key) && second.includes(a_key));
        assert_eq!(second.at - first.at, STARTUP_TEST_INTERVAL);

        tokio::time::advance(STARTUP_TEST_INTERVAL / 2).await;
        let worker_b = harness.new_worker();
        let b_key = worker_b.worker_instance_key();
        let never_started = harness.new_worker();
        let never_started_key = never_started.worker_instance_key();
        // Virtual time only advances once the loop is idle, so it has handled both registrations by
        // the end of this.
        let before_start = harness
            .heartbeats_until(Instant::now() + PROMPT_WINDOW)
            .await;
        assert!(
            before_start.is_empty(),
            "constructing workers must not cause a heartbeat; heartbeats: {before_start:?}"
        );
        let b_started_at = harness.start_polling(&worker_b).await;
        let prompt = harness.heartbeats_until(b_started_at + PROMPT_WINDOW).await;
        let later = harness
            .heartbeats_until(b_started_at + STARTUP_TEST_INTERVAL * 2)
            .await;
        worker_b.drain_pollers_and_shutdown().await;
        never_started.drain_pollers_and_shutdown().await;
        worker_a.drain_pollers_and_shutdown().await;

        assert!(
            later
                .iter()
                .any(|hb| hb.includes(a_key) && hb.includes(b_key)),
            "both workers must be reported by one shared loop; heartbeats: {later:?}"
        );
        let all: Vec<_> = [first, second]
            .into_iter()
            .chain(prompt)
            .chain(later)
            .collect();
        assert!(
            !all.iter().any(|hb| hb.includes(never_started_key)),
            "a worker which never started must not be reported; heartbeats: {all:?}"
        );
        let a_reported_at: Vec<_> = all
            .iter()
            .filter(|hb| hb.includes(a_key))
            .map(|hb| hb.at)
            .collect();
        assert!(
            a_reported_at
                .windows(2)
                .all(|w| w[1] - w[0] <= STARTUP_TEST_INTERVAL),
            "another worker starting must not delay the running worker's heartbeats; heartbeats: \
             {all:?}"
        );
        let b_first_reported_after = all
            .iter()
            .find(|hb| hb.includes(b_key))
            .map(|hb| hb.at - b_started_at);
        assert!(
            b_first_reported_after.is_some_and(|after| after < PROMPT_WINDOW),
            "worker which joined a running loop was not reported within {PROMPT_WINDOW:?} of \
             starting; first reported after {b_first_reported_after:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn worker_started_during_loop_startup_is_not_reported_twice() {
        let mut harness = StartupHarness::new();
        let worker = harness.new_worker();
        let worker_key = worker.worker_instance_key();

        // The loop is now waiting on the namespace description, so both its first tick and any
        // reaction to the worker starting are still to come.
        let started_at = harness.start_polling(&worker).await;
        assert!(harness.heartbeats.is_empty());
        harness.allow_ticks.cancel();
        let prompt = harness.heartbeats_until(started_at + PROMPT_WINDOW).await;
        worker.drain_pollers_and_shutdown().await;

        assert_eq!(prompt.len(), 1, "heartbeats: {prompt:?}");
        assert!(prompt[0].includes(worker_key));
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn only_first_poll_of_any_task_type_causes_startup_heartbeat(
        #[values(TaskQueueType::Workflow, TaskQueueType::Activity, TaskQueueType::Nexus)]
        first_poll: TaskQueueType,
    ) {
        let mut harness = StartupHarness::new();
        let worker = harness.new_worker_with(WorkerTaskTypes::all());
        let worker_key = worker.worker_instance_key();
        let mut ticks = harness.probe_ticks();
        harness.allow_ticks.cancel();
        let first_tick = ticks.recv().await.unwrap();

        // Waiting for the poll RPCs instead would be racy, since workflow polls are issued by a
        // thread which paused time doesn't wait for.
        let poll_once = |task_type| {
            let pending = match task_type {
                TaskQueueType::Workflow => {
                    worker.poll_workflow_activation().now_or_never().is_none()
                }
                TaskQueueType::Activity => worker.poll_activity_task().now_or_never().is_none(),
                TaskQueueType::Nexus => worker.poll_nexus_task().now_or_never().is_none(),
                TaskQueueType::Unspecified => unreachable!(),
            };
            assert!(pending);
        };
        // While the worker is unreported, every notification causes an RPC. The loop goes idle
        // between polls, so redundant notifications can't be merged into one either.
        harness.fail_heartbeat_rpcs.store(true, Ordering::Relaxed);
        poll_once(first_poll);
        let prompt = harness
            .heartbeats_until(Instant::now() + PROMPT_WINDOW)
            .await;
        let mut after_later_polls = vec![];
        for task_type in [
            TaskQueueType::Workflow,
            TaskQueueType::Activity,
            TaskQueueType::Nexus,
        ] {
            poll_once(task_type);
            after_later_polls.extend(
                harness
                    .heartbeats_until(Instant::now() + PROMPT_WINDOW)
                    .await,
            );
        }
        let periodic = harness
            .heartbeats_until(first_tick + STARTUP_TEST_INTERVAL + PROMPT_WINDOW)
            .await;
        // Shutting down waits for the workflow thread.
        tokio::time::resume();
        worker.initiate_shutdown();
        // The helper below doesn't drain Nexus polls, which shutdown waits for once there was one.
        assert!(matches!(
            worker.poll_nexus_task().await,
            Err(PollError::ShutDown)
        ));
        worker.drain_pollers_and_shutdown().await;

        assert_eq!(prompt.len(), 1, "heartbeats: {prompt:?}");
        assert!(prompt[0].includes(worker_key));
        assert!(
            after_later_polls.is_empty(),
            "only the first poll starts the worker; heartbeats: {after_later_polls:?}"
        );
        assert_eq!(periodic.len(), 1, "heartbeats: {periodic:?}");
        assert!(periodic[0].includes(worker_key));
    }

    #[tokio::test(start_paused = true)]
    async fn workers_started_during_heartbeat_rpc_share_next_heartbeat() {
        let mut harness = StartupHarness::new();
        let worker_a = harness.new_worker();
        harness.start_polling(&worker_a).await;
        harness.allow_ticks.cancel();
        harness.heartbeats.recv().await.unwrap();

        let rpc_gate = harness.heartbeat_rpc_gate.clone();
        let hold_rpc = rpc_gate.lock().await;
        harness.heartbeats.recv().await.unwrap();
        // That RPC's contents are fixed and it can't complete, so neither of these workers can be
        // part of it, and the loop is not waiting for events when they start.
        let worker_b = harness.new_worker();
        let worker_c = harness.new_worker();
        let started_at = harness.start_polling(&worker_b).await;
        harness.start_polling(&worker_c).await;
        assert!(harness.heartbeats.is_empty());
        drop(hold_rpc);

        let prompt = harness.heartbeats_until(started_at + PROMPT_WINDOW).await;
        let keys = [&worker_b, &worker_c].map(|w| w.worker_instance_key());
        for worker in [worker_a, worker_b, worker_c] {
            worker.drain_pollers_and_shutdown().await;
        }

        assert_eq!(
            prompt.len(),
            1,
            "workers which started during an RPC must be reported by one following RPC; \
             heartbeats: {prompt:?}"
        );
        assert!(keys.iter().all(|key| prompt[0].includes(*key)));
    }

    #[tokio::test(start_paused = true)]
    async fn worker_startups_do_not_shift_periodic_heartbeats() {
        let mut harness = StartupHarness::new();
        let worker_a = harness.new_worker();
        let a_key = worker_a.worker_instance_key();
        harness.start_polling(&worker_a).await;
        harness.allow_ticks.cancel();
        let first_at = harness.heartbeats.recv().await.unwrap().at;

        let mut heartbeats = harness
            .heartbeats_until(first_at + STARTUP_TEST_INTERVAL / 2)
            .await;
        let worker_b = harness.new_worker();
        harness.start_polling(&worker_b).await;
        heartbeats.extend(
            harness
                .heartbeats_until(first_at + STARTUP_TEST_INTERVAL * 7 / 4)
                .await,
        );
        let worker_c = harness.new_worker();
        harness.start_polling(&worker_c).await;
        heartbeats.extend(
            harness
                .heartbeats_until(first_at + STARTUP_TEST_INTERVAL * 7 / 2)
                .await,
        );
        for worker in [worker_a, worker_b, worker_c] {
            worker.drain_pollers_and_shutdown().await;
        }

        let periodic = [1, 2, 3].map(|n| first_at + STARTUP_TEST_INTERVAL * n);
        for expected in periodic {
            assert!(
                heartbeats
                    .iter()
                    .any(|hb| hb.at == expected && hb.includes(a_key)),
                "missing the periodic heartbeat {:?} after the first; heartbeats: {heartbeats:?}",
                expected - first_at
            );
        }
        assert!(
            heartbeats.len() <= periodic.len() + 2,
            "each startup may add at most one heartbeat; heartbeats: {heartbeats:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn worker_shut_down_immediately_after_starting_is_not_reported_running() {
        let mut harness = StartupHarness::new();
        let worker = harness.new_worker();
        let worker_key = worker.worker_instance_key();
        // Also keeps the loop alive once the worker is gone.
        let mut ticks = harness.probe_ticks();
        harness.allow_ticks.cancel();
        ticks.recv().await.unwrap();

        // Polling once starts the worker without yielding, so the loop can only react to that
        // after shutdown has begun.
        assert!(worker.poll_activity_task().now_or_never().is_none());
        worker.initiate_shutdown();
        // The worker stays registered until it's finalized, so the loop must still react.
        let during_shutdown = harness
            .heartbeats_until(Instant::now() + PROMPT_WINDOW)
            .await;
        worker.drain_pollers_and_shutdown().await;
        let finalized_at = Instant::now();
        while ticks.try_recv().is_ok() {}
        let after_shutdown = harness
            .heartbeats_until(finalized_at + STARTUP_TEST_INTERVAL * 2)
            .await;

        let statuses: Vec<_> = during_shutdown
            .iter()
            .map(|hb| hb.status_of(worker_key))
            .collect();
        assert_eq!(statuses, [Some(WorkerStatus::ShuttingDown)]);
        assert!(!ticks.is_empty(), "the loop must outlive the worker");
        assert!(
            !after_shutdown.iter().any(|hb| hb.includes(worker_key)),
            "heartbeats: {after_shutdown:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn worker_shut_down_before_starting_is_never_reported() {
        let mut harness = StartupHarness::new();
        let worker = harness.new_worker();
        let mut ticks = harness.probe_ticks();
        harness.allow_ticks.cancel();
        let first_tick = ticks.recv().await.unwrap();

        worker.initiate_shutdown();
        // Lang has to poll until this happens, even if it never polled before.
        assert!(matches!(
            worker.poll_activity_task().await,
            Err(PollError::ShutDown)
        ));
        // The worker is still registered, so this covers both a prompt and a periodic heartbeat.
        let heartbeats = harness
            .heartbeats_until(first_tick + STARTUP_TEST_INTERVAL + PROMPT_WINDOW)
            .await;
        worker.drain_pollers_and_shutdown().await;

        assert!(heartbeats.is_empty(), "heartbeats: {heartbeats:?}");
    }

    #[rstest]
    #[case::without_heartbeat_loop(false)]
    #[case::with_running_heartbeat_loop(true)]
    #[tokio::test(start_paused = true)]
    async fn started_worker_keeps_heartbeating_after_replacing_client(
        #[case] destination_has_loop: bool,
    ) {
        let (mut source, _) = StartupHarness::over_connection().await;
        let (mut destination, destination_connection) = StartupHarness::over_connection().await;
        let worker = source.new_worker();
        let worker_key = worker.worker_instance_key();
        source.start_polling(&worker).await;
        source.allow_ticks.cancel();
        let first_at = source.heartbeats.recv().await.unwrap().at;

        // Offset the destination's ticks from the source's.
        tokio::time::sleep_until(first_at + STARTUP_TEST_INTERVAL / 2).await;
        destination.allow_ticks.cancel();
        let destination_worker = if destination_has_loop {
            let worker = destination.new_worker();
            destination.start_polling(&worker).await;
            destination.heartbeats.recv().await.unwrap();
            Some(worker)
        } else {
            None
        };
        let last_on_source = source.heartbeats.recv().await.unwrap();
        assert!(last_on_source.includes(worker_key));
        assert_eq!(last_on_source.at - first_at, STARTUP_TEST_INTERVAL);

        tokio::time::sleep_until(first_at + STARTUP_TEST_INTERVAL * 7 / 4).await;
        worker.replace_client(destination_connection).unwrap();
        let replaced_at = Instant::now();
        let on_destination = destination
            .heartbeats_until(replaced_at + STARTUP_TEST_INTERVAL + PROMPT_WINDOW)
            .await;
        worker.drain_pollers_and_shutdown().await;
        if let Some(worker) = destination_worker {
            worker.drain_pollers_and_shutdown().await;
        }

        assert!(
            source.heartbeats.is_empty(),
            "the worker must stop being reported on the connection it left"
        );
        let first_on_destination = on_destination
            .iter()
            .find(|hb| hb.includes(worker_key))
            .expect("the worker must eventually be reported on its new connection")
            .at;
        let reported_after = first_on_destination - replaced_at;
        assert!(
            reported_after < PROMPT_WINDOW,
            "the worker was first reported {reported_after:?} after replacing its client"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn worker_in_failed_heartbeat_still_needs_reporting() {
        let mut harness = StartupHarness::new();
        let worker = harness.new_worker();
        let worker_key = worker.worker_instance_key();
        harness.start_polling(&worker).await;
        harness.fail_heartbeat_rpcs.store(true, Ordering::Relaxed);
        harness.allow_ticks.cancel();
        let failed = harness.heartbeats.recv().await.unwrap();
        assert!(failed.includes(worker_key));
        harness.fail_heartbeat_rpcs.store(false, Ordering::Relaxed);
        let retries = harness.heartbeats_until(failed.at + PROMPT_WINDOW).await;

        // Registering a worker makes the loop check for unreported ones. These never start, so any
        // heartbeat this causes can only be for the first worker.
        let idle_worker = harness.new_worker();
        let after_failure = harness
            .heartbeats_until(Instant::now() + PROMPT_WINDOW)
            .await;
        let other_idle_worker = harness.new_worker();
        let after_success = harness
            .heartbeats_until(Instant::now() + PROMPT_WINDOW)
            .await;
        let idle_keys = [&idle_worker, &other_idle_worker].map(|w| w.worker_instance_key());
        for worker in [worker, idle_worker, other_idle_worker] {
            worker.drain_pollers_and_shutdown().await;
        }

        assert!(
            retries.is_empty(),
            "a failure alone must not cause another RPC before the next tick; heartbeats: \
             {retries:?}"
        );
        assert_eq!(after_failure.len(), 1, "heartbeats: {after_failure:?}");
        assert!(after_failure[0].includes(worker_key));
        assert!(!idle_keys.iter().any(|key| after_failure[0].includes(*key)));
        assert!(
            after_success.is_empty(),
            "registering a worker which hasn't started must not cause an RPC once all others were \
             reported; heartbeats: {after_success:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeat_for_previous_registration_does_not_cover_new_one() {
        let (mut harness, connection) = StartupHarness::over_connection().await;
        // Keeps the loop alive while the other worker isn't registered.
        let loop_owner = harness.new_worker();
        let worker = heartbeating_worker(client_for(&connection), WorkerTaskTypes::activity_only());
        let worker_key = worker.worker_instance_key();
        harness.start_polling(&loop_owner).await;
        harness.start_polling(&worker).await;

        let rpc_gate = harness.heartbeat_rpc_gate.clone();
        let hold_rpc = rpc_gate.lock().await;
        harness.allow_ticks.cancel();
        let for_previous = harness.heartbeats.recv().await.unwrap();
        assert!(for_previous.includes(worker_key));
        // Unregisters the worker and registers it again with the same loop.
        worker.replace_client(connection).unwrap();
        drop(hold_rpc);
        let for_new = harness
            .heartbeats_until(for_previous.at + PROMPT_WINDOW)
            .await;
        worker.drain_pollers_and_shutdown().await;
        loop_owner.drain_pollers_and_shutdown().await;

        assert_eq!(
            for_new.len(),
            1,
            "the new registration must be reported once, even though an RPC for the previous one \
             succeeded after it was made; heartbeats: {for_new:?}"
        );
        assert!(for_new[0].includes(worker_key));
    }

    #[tokio::test(start_paused = true)]
    async fn worker_started_after_replacing_client_heartbeats_promptly_on_new_connection() {
        let (source, _) = StartupHarness::over_connection().await;
        let (mut destination, destination_connection) = StartupHarness::over_connection().await;
        let worker = source.new_worker();
        let worker_key = worker.worker_instance_key();
        source.allow_ticks.cancel();
        let destination_worker = destination.new_worker();
        destination.start_polling(&destination_worker).await;
        destination.allow_ticks.cancel();
        destination.heartbeats.recv().await.unwrap();

        worker.replace_client(destination_connection).unwrap();
        // Virtual time only advances once the loop is idle, so it has handled the registration by
        // the end of this. Only the worker starting can cause the next heartbeat.
        let before_start = destination
            .heartbeats_until(Instant::now() + PROMPT_WINDOW)
            .await;
        let started_at = destination.start_polling(&worker).await;
        let prompt = destination
            .heartbeats_until(started_at + PROMPT_WINDOW)
            .await;
        worker.drain_pollers_and_shutdown().await;
        destination_worker.drain_pollers_and_shutdown().await;

        assert!(
            before_start.is_empty(),
            "moving a worker which hasn't started must not cause an RPC; heartbeats: \
             {before_start:?}"
        );
        assert_eq!(prompt.len(), 1, "heartbeats: {prompt:?}");
        assert!(prompt[0].includes(worker_key));
        assert!(
            source.heartbeats.is_empty(),
            "the worker must not be reported on the connection it left"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeat_rpc_outliving_worker_leaves_other_registrations_alone() {
        let mut harness = StartupHarness::new();
        let remaining = harness.new_worker();
        let remaining_key = remaining.worker_instance_key();
        let departing = harness.new_worker();
        let departing_key = departing.worker_instance_key();
        harness.start_polling(&remaining).await;
        harness.start_polling(&departing).await;

        let rpc_gate = harness.heartbeat_rpc_gate.clone();
        let hold_rpc = rpc_gate.lock().await;
        harness.allow_ticks.cancel();
        let in_flight = harness.heartbeats.recv().await.unwrap();
        assert!(in_flight.includes(departing_key));
        departing.drain_pollers_and_shutdown().await;
        let joining = harness.new_worker();
        let joining_key = joining.worker_instance_key();
        harness.start_polling(&joining).await;
        assert!(harness.heartbeats.is_empty());
        drop(hold_rpc);

        let released_at = Instant::now();
        let prompt = harness.heartbeats_until(released_at + PROMPT_WINDOW).await;
        let later = harness
            .heartbeats_until(released_at + STARTUP_TEST_INTERVAL + PROMPT_WINDOW)
            .await;
        remaining.drain_pollers_and_shutdown().await;
        joining.drain_pollers_and_shutdown().await;

        assert_eq!(
            prompt.len(),
            1,
            "a worker which wasn't in the RPC still has to be reported after it succeeds; \
             heartbeats: {prompt:?}"
        );
        assert!(!later.is_empty(), "the loop must keep running");
        for hb in prompt.iter().chain(&later) {
            assert!(
                hb.includes(remaining_key)
                    && hb.includes(joining_key)
                    && !hb.includes(departing_key),
                "only registered workers must be reported; heartbeat: {hb:?}"
            );
        }
    }
}
