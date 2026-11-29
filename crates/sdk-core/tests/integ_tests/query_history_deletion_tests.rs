use crate::common::{CoreWfStarter, INTEG_SERVER_TARGET_ENV_VAR, NAMESPACE};
use bytes::{Buf, BufMut, Bytes};
use prost::Message;
use std::{
    env,
    sync::{Arc, Mutex},
    time::Duration,
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions,
    callback_based::{CallbackBasedGrpcService, GrpcSuccessResponse},
    grpc::WorkflowService,
};
use temporalio_common::{
    protos::{
        coresdk::{
            workflow_activation::workflow_activation_job,
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::WorkflowExecution,
            query::v1::WorkflowQuery,
            workflowservice::v1::{
                DeleteWorkflowExecutionRequest, GetWorkflowExecutionHistoryRequest,
                PollWorkflowTaskQueueResponse, QueryWorkflowRequest, ResetStickyTaskQueueRequest,
                SignalWorkflowExecutionRequest,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_sdk_core::test_help::{WorkerExt, WorkerTestHelpers};
use tokio::sync::Notify;
use tonic::{
    Code, IntoRequest, Request, Status,
    client::Grpc,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    metadata::MetadataMap,
    transport::Endpoint,
};

// Re-encoding could change the server task used by this regression.
struct UnchangedBytes;

impl Codec for UnchangedBytes {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self {
        Self
    }

    fn decoder(&mut self) -> Self {
        Self
    }
}

impl Encoder for UnchangedBytes {
    type Item = Bytes;
    type Error = Status;

    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put_slice(&item);
        Ok(())
    }
}

impl Decoder for UnchangedBytes {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining())))
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::RequiresLocalServer)]
#[tokio::test]
async fn deleted_query_history_does_not_fail_a_workflow_task() {
    if env::var_os("INTEG_TEMPORAL_DEV_SERVER_ON").is_none() {
        eprintln!("Workflow deletion requires the integration runner's dev server");
        return;
    }
    let target = env::var(INTEG_SERVER_TARGET_ENV_VAR).unwrap();
    let endpoint = Endpoint::from_shared(target.clone()).unwrap();
    let channel = endpoint.connect().await.unwrap();
    let real =
        Connection::connect(ConnectionOptions::new(target.parse::<url::Url>().unwrap()).build())
            .await
            .unwrap();
    let failures = Arc::new(Mutex::new(Vec::new()));
    let history_failed = Arc::new(Notify::new());
    let deletion_target = Arc::new(Mutex::new(None));
    let delegate = CallbackBasedGrpcService {
        callback: Arc::new({
            let failures = failures.clone();
            let history_failed = history_failed.clone();
            let deletion_target = deletion_target.clone();
            let real = real.clone();
            move |request| {
                let mut grpc = Grpc::new(channel.clone());
                let mut real = real.clone();
                let failures = failures.clone();
                let history_failed = history_failed.clone();
                let deletion_target = deletion_target.clone();
                Box::pin(async move {
                    let path = format!("/{}/{}", request.service, request.rpc)
                        .parse()
                        .unwrap();
                    let req = Request::from_parts(
                        MetadataMap::from_headers(request.headers),
                        Default::default(),
                        request.proto,
                    );
                    grpc.ready()
                        .await
                        .map_err(|err| Status::unknown(err.to_string()))?;
                    let response = grpc.unary(req, path, UnchangedBytes).await;
                    if request.rpc == "RespondWorkflowTaskFailed" {
                        let code = response.as_ref().err().map(Status::code);
                        failures.lock().unwrap().push(code);
                        println!("Workflow task failure RPC returned {code:?}");
                    }
                    if request.rpc == "GetWorkflowExecutionHistory"
                        && let Err(err) = &response
                    {
                        assert_eq!(err.code(), Code::NotFound);
                        println!("Core History fetch returned {}", err.message());
                        history_failed.notify_one();
                    }
                    let (metadata, proto, _) = response?.into_parts();
                    if request.rpc == "PollWorkflowTaskQueue" {
                        let task = PollWorkflowTaskQueueResponse::decode(proto.clone()).unwrap();
                        if task.query.is_some() {
                            let events = &task.history.as_ref().unwrap().events;
                            println!(
                                "Real query cursor {} start {} page {} through {} token bytes {}",
                                task.previous_started_event_id,
                                task.started_event_id,
                                events.len(),
                                events.last().unwrap().event_id,
                                task.next_page_token.len()
                            );
                            assert!(!task.next_page_token.is_empty());
                            assert_eq!(task.started_event_id, 0);
                            assert!(
                                task.previous_started_event_id > events.last().unwrap().event_id
                            );
                            let execution = task.workflow_execution.unwrap();
                            assert_eq!(Some(&execution), deletion_target.lock().unwrap().as_ref());
                            // Deletion must finish before Core uses this genuine page token.
                            real.delete_workflow_execution(
                                DeleteWorkflowExecutionRequest {
                                    namespace: NAMESPACE.to_owned(),
                                    workflow_execution: Some(execution.clone()),
                                }
                                .into_request(),
                            )
                            .await?;
                            tokio::time::timeout(Duration::from_secs(10), async {
                                loop {
                                    let result = real
                                        .get_workflow_execution_history(
                                            GetWorkflowExecutionHistoryRequest {
                                                namespace: NAMESPACE.to_owned(),
                                                execution: Some(execution.clone()),
                                                next_page_token: task.next_page_token.clone(),
                                                ..Default::default()
                                            }
                                            .into_request(),
                                        )
                                        .await;
                                    match result {
                                        Err(err) if err.code() == Code::NotFound => break,
                                        Err(err) => return Err(err),
                                        Ok(_) => tokio::task::yield_now().await,
                                    }
                                }
                                Ok(())
                            })
                            .await
                            .expect("test Workflow deletion must finish")?;
                        }
                    }
                    Ok(GrpcSuccessResponse {
                        headers: metadata.into_headers(),
                        proto: proto.to_vec(),
                    })
                })
            }
        }),
    };
    let connection = Connection::connect(
        ConnectionOptions::new(target.parse::<url::Url>().unwrap())
            .service_override(delegate)
            .dns_load_balancing(None)
            .build(),
    )
    .await
    .unwrap();
    let client = Client::new(connection, ClientOptions::new(NAMESPACE).build()).unwrap();
    let mut starter = CoreWfStarter::new_with_overrides(
        "deleted_query_history_does_not_fail_a_workflow_task",
        None,
        Some(client),
    );
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    starter.set_core_cfg_mutator(|config| config.fetching_concurrency = 1);
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let initial = core.poll_workflow_activation().await.unwrap();
    assert_eq!(initial.run_id, run_id);
    let execution = WorkflowExecution {
        workflow_id: starter.get_task_queue().to_owned(),
        run_id: run_id.clone(),
    };
    let mut real = real;
    // The query must need another History page after its first server reply.
    for _ in 0..260 {
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(run_id.clone()))
            .await
            .unwrap();
        real.signal_workflow_execution(
            SignalWorkflowExecutionRequest {
                namespace: NAMESPACE.to_owned(),
                workflow_execution: Some(execution.clone()),
                signal_name: "advance".to_owned(),
                ..Default::default()
            }
            .into_request(),
        )
        .await
        .unwrap();
        let activation = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            activation.jobs[0].variant,
            Some(workflow_activation_job::Variant::SignalWorkflow(_))
        );
    }
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(run_id.clone()))
        .await
        .unwrap();
    core.request_workflow_eviction(&run_id);
    core.handle_eviction().await;
    *deletion_target.lock().unwrap() = Some(execution.clone());
    real.reset_sticky_task_queue(
        ResetStickyTaskQueueRequest {
            namespace: NAMESPACE.to_owned(),
            execution: Some(execution.clone()),
        }
        .into_request(),
    )
    .await
    .unwrap();
    let query = tokio::spawn(async move {
        let mut request = QueryWorkflowRequest {
            namespace: NAMESPACE.to_owned(),
            execution: Some(execution),
            query: Some(WorkflowQuery {
                query_type: "state".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
        .into_request();
        request.set_timeout(Duration::from_secs(15));
        real.query_workflow(request).await
    });
    let next_workflow = async {
        history_failed.notified().await;
        starter
            .start_wf_with_id(format!("{}-next", starter.get_task_queue()))
            .await
    };
    let (activation, next_run) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(core.poll_workflow_activation(), next_workflow)
    })
    .await
    .expect("Core must keep polling after the failed query fetch");
    let activation = activation.unwrap();
    assert_eq!(activation.run_id, next_run);
    core.complete_execution(&activation.run_id).await;
    core.drain_pollers_and_shutdown_ref().await;
    assert!(
        failures.lock().unwrap().is_empty(),
        "a query token is not a Workflow Task token"
    );
    let error = query.await.unwrap().unwrap_err();
    println!(
        "Original query returned {:?} {}",
        error.code(),
        error.message()
    );
}
