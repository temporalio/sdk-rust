use crate::common::{
    CoreWfStarter, get_integ_connection, get_integ_server_options, integ_namespace,
};
use prost::Message;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use temporalio_client::{
    Client, ClientOptions, Connection, GrpcCompression, NamespacedClient, WorkflowStartOptions,
    callback_based::{CallbackBasedGrpcService, GrpcSuccessResponse},
    grpc::WorkflowService,
};
use temporalio_common::{
    protos::temporal::api::{
        common::v1::{WorkflowExecution, WorkflowType},
        enums::v1::{EventType, TaskQueueKind},
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{
            DescribeNamespaceRequest, GetSystemInfoRequest, GetWorkflowExecutionHistoryRequest,
            PollNexusTaskQueueRequest, RecordWorkerHeartbeatRequest,
            RespondNexusTaskCompletedRequest, RespondNexusTaskFailedRequest, ShutdownWorkerRequest,
            StartWorkflowExecutionRequest, StartWorkflowExecutionResponse,
            TerminateWorkflowExecutionRequest,
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowResult};
use tokio::sync::Notify;
use tonic::{IntoRequest, metadata::MetadataMap};

#[workflow]
#[derive(Default)]
pub(crate) struct EagerWf;

#[workflow_methods]
impl EagerWf {
    #[run(name = "eager_wf_start")]
    pub(crate) async fn run(_ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn eager_wf_start() {
    let wf_name = "eager_wf_start";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.enable_eager_workflow_start = true;
    // hang the test if eager task dispatch failed
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1500));
    starter.sdk_config.register_workflow::<EagerWf>().unwrap();
    let mut worker = starter.worker().await;
    let task_queue = starter.get_task_queue().to_string();
    let res = eager_start(
        wf_name,
        task_queue,
        &starter.get_core_client().await,
        starter.workflow_options.clone(),
    )
    .await;
    res.eager_workflow_task
        .as_ref()
        .expect("no eager workflow task");
    worker.expect_workflow_completion(starter.get_task_queue(), Some(res.run_id));
    worker.run_until_done().await.unwrap();
}

#[tokio::test]
async fn eager_wf_start_different_clients() {
    let wf_name = "eager_wf_start";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.enable_eager_workflow_start = true;
    // hang the test if wf task needs retry
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1500));
    starter.sdk_config.register_workflow::<EagerWf>().unwrap();
    let mut worker = starter.worker().await;

    let connection = get_integ_connection(None).await;
    let client_opts =
        temporalio_client::ClientOptions::new(starter.get_core_client().await.namespace()).build();
    let client = Client::new(connection, client_opts).unwrap();
    let task_queue = starter.get_task_queue().to_string();
    let res = eager_start(
        wf_name,
        task_queue,
        &client,
        starter.workflow_options.clone(),
    )
    .await;
    // different clients means no eager_wf_start.
    assert!(res.eager_workflow_task.is_none());

    //wf task delivered through default path
    worker.expect_workflow_completion(starter.get_task_queue(), Some(res.run_id));
    worker.run_until_done().await.unwrap();
}

#[tokio::test]
async fn shutdown_releases_eager_slot_while_server_response_waits() {
    let mut options = get_integ_server_options();
    options.grpc_compression = GrpcCompression::None;
    let upstream = Connection::connect(options.clone()).await.unwrap();
    let response_ready = Arc::new(Notify::new());
    let release_response = Arc::new(Notify::new());
    let unexpected_rpc = Arc::new(AtomicBool::new(false));
    options.service_override = Some(CallbackBasedGrpcService {
        callback: Arc::new({
            let upstream = upstream.clone();
            let response_ready = response_ready.clone();
            let release_response = release_response.clone();
            let unexpected_rpc = unexpected_rpc.clone();
            move |request| {
                let mut server = upstream.workflow_service();
                let response_ready = response_ready.clone();
                let release_response = release_response.clone();
                let unexpected_rpc = unexpected_rpc.clone();
                Box::pin(async move {
                    macro_rules! forward {
                        ($request:ty, $method:ident) => {{
                            let payload = <$request>::decode(request.proto).unwrap();
                            let mut forwarded = payload.into_request();
                            *forwarded.metadata_mut() = MetadataMap::from_headers(request.headers);
                            let response = server.$method(forwarded).await?;
                            let (metadata, payload, _) = response.into_parts();
                            (metadata.into_headers(), payload.encode_to_vec())
                        }};
                    }
                    let (headers, proto) = match request.rpc.as_str() {
                        "GetSystemInfo" => forward!(GetSystemInfoRequest, get_system_info),
                        "DescribeNamespace" => {
                            forward!(DescribeNamespaceRequest, describe_namespace)
                        }
                        "RecordWorkerHeartbeat" => {
                            forward!(RecordWorkerHeartbeatRequest, record_worker_heartbeat)
                        }
                        "ShutdownWorker" => forward!(ShutdownWorkerRequest, shutdown_worker),
                        "PollNexusTaskQueue" => {
                            forward!(PollNexusTaskQueueRequest, poll_nexus_task_queue)
                        }
                        "RespondNexusTaskCompleted" => {
                            forward!(
                                RespondNexusTaskCompletedRequest,
                                respond_nexus_task_completed
                            )
                        }
                        "RespondNexusTaskFailed" => {
                            forward!(RespondNexusTaskFailedRequest, respond_nexus_task_failed)
                        }
                        "StartWorkflowExecution" => {
                            let payload =
                                StartWorkflowExecutionRequest::decode(request.proto).unwrap();
                            assert!(payload.request_eager_execution);
                            let mut forwarded = payload.into_request();
                            *forwarded.metadata_mut() = MetadataMap::from_headers(request.headers);
                            let response = server.start_workflow_execution(forwarded).await?;
                            assert!(response.get_ref().eager_workflow_task.is_some());
                            // A delayed reply must not keep the stopped Worker's reservation alive.
                            response_ready.notify_one();
                            release_response.notified().await;
                            let (metadata, payload, _) = response.into_parts();
                            (metadata.into_headers(), payload.encode_to_vec())
                        }
                        rpc => {
                            unexpected_rpc.store(true, Ordering::SeqCst);
                            panic!("Unexpected RPC {rpc}");
                        }
                    };
                    Ok(GrpcSuccessResponse { headers, proto })
                })
            }
        }),
    });
    options.dns_load_balancing = None;
    let client = Client::new(
        Connection::connect(options).await.unwrap(),
        ClientOptions::new(integ_namespace()).build(),
    )
    .unwrap();
    let mut starter = CoreWfStarter::new_with_overrides(
        "shutdown_releases_eager_slot_while_server_response_waits",
        None,
        Some(client),
    );
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    starter.workflow_options.enable_eager_workflow_start = true;
    starter.workflow_options.execution_timeout = Some(Duration::from_secs(30));
    let worker = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let queue = starter.get_task_queue().to_owned();
    let start_options = starter.workflow_options.clone();
    let start_queue = queue.clone();
    let start = tokio::spawn(async move {
        eager_start("eager_wf_start", start_queue, &client, start_options).await
    });
    tokio::time::timeout(Duration::from_secs(10), response_ready.notified())
        .await
        .unwrap();
    let mut shutdown = tokio::spawn(async move { worker.shutdown().await });
    let stopped = tokio::time::timeout(Duration::from_secs(3), &mut shutdown).await;
    release_response.notify_one();
    let started = start.await.unwrap();
    if stopped.is_err() {
        shutdown.await.unwrap();
    }
    let execution = WorkflowExecution {
        workflow_id: queue,
        run_id: started.run_id,
    };
    let mut server = upstream.workflow_service();
    let history = server
        .get_workflow_execution_history(
            GetWorkflowExecutionHistoryRequest {
                namespace: integ_namespace(),
                execution: Some(execution.clone()),
                ..Default::default()
            }
            .into_request(),
        )
        .await
        .unwrap()
        .into_inner()
        .history
        .unwrap();
    assert!(
        history
            .events
            .iter()
            .any(|event| event.event_type() == EventType::WorkflowTaskStarted)
    );
    server
        .terminate_workflow_execution(
            TerminateWorkflowExecutionRequest {
                namespace: integ_namespace(),
                workflow_execution: Some(execution),
                reason: "Eager shutdown regression finished".to_owned(),
                ..Default::default()
            }
            .into_request(),
        )
        .await
        .unwrap();
    assert!(!unexpected_rpc.load(Ordering::SeqCst));
    stopped
        .expect("Worker shutdown must finish while the start response waits")
        .expect("Worker shutdown must release the pending eager reservation");
}

pub(crate) async fn eager_start(
    wf_name: impl Into<String>,
    task_queue: String,
    client: &Client,
    options: WorkflowStartOptions,
) -> StartWorkflowExecutionResponse {
    assert!(options.enable_eager_workflow_start);
    client
        .clone()
        .start_workflow_execution(
            StartWorkflowExecutionRequest {
                namespace: client.namespace(),
                input: None,
                workflow_id: task_queue.clone(),
                workflow_type: Some(WorkflowType {
                    name: wf_name.into(),
                }),
                task_queue: Some(TaskQueue {
                    name: task_queue.clone(),
                    kind: TaskQueueKind::Unspecified as i32,
                    normal_name: "".to_string(),
                }),
                request_id: uuid::Uuid::new_v4().to_string(),
                workflow_id_reuse_policy: options.id_reuse_policy as i32,
                workflow_id_conflict_policy: options.id_conflict_policy as i32,
                workflow_execution_timeout: options
                    .execution_timeout
                    .and_then(|d| d.try_into().ok()),
                workflow_run_timeout: options.run_timeout.and_then(|d| d.try_into().ok()),
                workflow_task_timeout: options.task_timeout.and_then(|d| d.try_into().ok()),
                search_attributes: options.search_attributes.map(|d| d.into_proto()),
                cron_schedule: options.cron_schedule.unwrap_or_default(),
                request_eager_execution: options.enable_eager_workflow_start,
                retry_policy: options.retry_policy.map(Into::into),
                links: options.links,
                completion_callbacks: options.completion_callbacks,
                priority: Some(options.priority.into()),
                ..Default::default()
            }
            .into_request(),
        )
        .await
        .unwrap()
        .into_inner()
}
