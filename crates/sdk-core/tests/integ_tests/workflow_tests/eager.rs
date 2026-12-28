use crate::common::{CoreWfStarter, get_integ_connection};
use std::time::Duration;
use temporalio_client::{Client, NamespacedClient, WorkflowStartOptions, grpc::WorkflowService};
use temporalio_common::protos::temporal::api::{
    common::v1::WorkflowType,
    enums::v1::TaskQueueKind,
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{StartWorkflowExecutionRequest, StartWorkflowExecutionResponse},
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowResult};
use tonic::IntoRequest;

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
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"edits":[["\n    worker.expect_workflow_completion(starter.get_task_queue(), Some(res.run_id));","\n    let capture_run_id = res.run_id.clone();\n    worker.expect_workflow_completion(starter.get_task_queue(), Some(res.run_id));"]],"kind":"executions","roots":[["starter.get_task_queue()","capture_run_id"]]},"factory":"factory_eager_same_client","id":"eager.same_client","initial_roots":1,"instances":1,"workflow_sources":{},"workflows":["EagerWf"]}"###,
    );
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
    let capture_run_id = res.run_id.clone();
    worker.expect_workflow_completion(starter.get_task_queue(), Some(res.run_id));
    worker.run_until_done().await.unwrap();
    history_case
        .export_for_id(&starter, starter.get_task_queue(), &capture_run_id)
        .await
        .unwrap();
}

#[tokio::test]
async fn eager_wf_start_different_clients() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"edits":[["\n    worker.expect_workflow_completion(starter.get_task_queue(), Some(res.run_id));","\n    let capture_run_id = res.run_id.clone();\n    worker.expect_workflow_completion(starter.get_task_queue(), Some(res.run_id));"]],"kind":"executions","roots":[["starter.get_task_queue()","capture_run_id"]]},"factory":"factory_eager_different_clients","id":"eager.different_clients","initial_roots":1,"instances":1,"workflow_sources":{},"workflows":["EagerWf"]}"###,
    );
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
    let capture_run_id = res.run_id.clone();
    worker.expect_workflow_completion(starter.get_task_queue(), Some(res.run_id));
    worker.run_until_done().await.unwrap();
    history_case
        .export_for_id(&starter, starter.get_task_queue(), &capture_run_id)
        .await
        .unwrap();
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
