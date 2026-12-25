use crate::{
    common::{
        CoreWfStarter, eventually, get_integ_connection, get_integ_runtime_options,
        integ_namespace, prom_metrics, rand_6_chars,
    },
    integ_tests::{metrics_tests::get_text, mk_nexus_endpoint_for_client},
};
use futures::{
    TryStreamExt,
    future::{self, BoxFuture},
};
use nexus_rpc::service;
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use temporalio_client::{
    ActivityIdentifier, ActivityStartOptions, Client, ClientOptions, NexusOperationStartOptions,
    WorkflowDescribeOptions, WorkflowExecuteUpdateOptions, WorkflowHistory, WorkflowListOptions,
    WorkflowQueryOptions, WorkflowSignalOptions, WorkflowStartOptions, WorkflowTerminateOptions,
    errors::{WorkflowGetResultError, WorkflowStartError},
    schedules::{CreateScheduleOptions, ScheduleAction, ScheduleDescriptionAction, ScheduleSpec},
};
use temporalio_common::{
    MemoValues,
    data_converters::{
        DataConverter, DefaultFailureConverter, ExternalStorage, ExternalStorageError,
        InMemoryPayloadCache, PayloadCache, PayloadCacheError, PayloadCodec,
        PayloadConversionError, PayloadConverter, SerializationContextData, StorageDriver,
        StorageDriverActivityInfo, StorageDriverClaim, StorageDriverError, StorageDriverNexusInfo,
        StorageDriverRetrieveContext, StorageDriverStoreContext, StorageDriverTargetInfo,
        StorageDriverWorkflowInfo,
    },
    protos::{
        coresdk::{
            AsJsonPayloadExt, common::ExternalStorageMetrics,
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::{ActivityType, Header, Payload, Payloads, RetryPolicy},
            enums::v1::WorkflowTaskFailedCause,
            failure::v1::failure::FailureInfo,
            history::v1::{WorkflowExecutionStartedEventAttributes, history_event::Attributes},
            nexus::v1::PropagatedSerializationContext,
            workflowservice::v1::PollActivityTaskQueueResponse,
        },
        utilities::pack_any,
    },
    telemetry::telemetry_init,
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, ChildWorkflowOptions, ContinueAsNewOptions, EventGroup, LocalActivityOptions,
    Runtime, SyncWorkflowContext, WorkerOptions, WorkflowContext, WorkflowContextView,
    WorkflowResult,
    activities::{ActivityContext, ActivityError},
    interceptors::WorkerInterceptor,
    nexus::{
        NexusOperationOptions, NexusServiceClientOptions, NexusServiceHandler,
        TemporalOperationResult,
    },
    runtime::RuntimeOptions,
    workflow_interceptors::{
        CancellableWorkflowOutboundFuture, ContinueAsNewInput, ContinueAsNewResult,
        ScheduleActivityInput, ScheduleActivityResult, ScheduleLocalActivityInput,
        SignalWorkflowInput, SignalWorkflowResult, StartChildWorkflowInput,
        StartChildWorkflowResult, SyncWorkflowInterceptorContext, WorkflowInterceptor,
        WorkflowInterceptorConstructor, WorkflowInterceptorContext, WorkflowNext,
    },
    workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions},
};
use temporalio_sdk_core::{
    CoreRuntime,
    replay::{DEFAULT_WORKFLOW_TYPE, TestHistoryBuilder, default_wes_attribs},
    test_help::{
        MockPollCfg, PollWFTRespExt, ResponseType, build_mock_pollers, hist_to_poll_resp,
        mock_worker,
    },
};
use tokio::sync::mpsc;

const REFERENCE_MESSAGE_TYPE: &[u8] = b"temporal.api.sdk.v1.ExternalStorageReference";

#[derive(Default)]
struct InMemoryDriver {
    stored: Mutex<HashMap<String, Payload>>,
    targets: Mutex<Vec<Option<StorageDriverTargetInfo>>>,
    namespaces: Mutex<Vec<Option<String>>>,
}

impl InMemoryDriver {
    fn assert_every_store_had_namespace(&self, namespace: &str) {
        let namespaces = self.namespaces.lock().unwrap();
        assert!(!namespaces.is_empty(), "nothing was stored");
        assert!(
            namespaces.iter().all(|ns| ns.as_deref() == Some(namespace)),
            "{namespaces:?}"
        );
    }
}

impl StorageDriver for InMemoryDriver {
    fn name(&self) -> &str {
        "memory"
    }

    fn driver_type(&self) -> &str {
        "test.memory"
    }

    fn store(
        &self,
        context: &StorageDriverStoreContext,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
        self.targets.lock().unwrap().push(context.target.clone());
        self.namespaces
            .lock()
            .unwrap()
            .push(context.namespace.clone());
        let mut stored = self.stored.lock().unwrap();
        let claims = payloads
            .into_iter()
            .map(|payload| {
                let key = format!("k{}", stored.len());
                stored.insert(key.clone(), payload);
                StorageDriverClaim::new(HashMap::from([("key".to_owned(), key)]))
            })
            .collect();
        Box::pin(future::ready(Ok(claims)))
    }

    fn retrieve(
        &self,
        _context: &StorageDriverRetrieveContext,
        claims: Vec<StorageDriverClaim>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
        let stored = self.stored.lock().unwrap();
        let payloads = claims
            .iter()
            .map(|claim| {
                stored
                    .get(&claim.claim_data["key"])
                    .cloned()
                    .ok_or_else(|| {
                        StorageDriverError::Other(
                            format!("nothing stored for {:?}", claim.claim_data).into(),
                        )
                    })
            })
            .collect();
        Box::pin(future::ready(payloads))
    }
}

struct UnreachableDriver;

impl StorageDriver for UnreachableDriver {
    fn name(&self) -> &str {
        "unreachable"
    }

    fn driver_type(&self) -> &str {
        "test.unreachable"
    }

    fn store(
        &self,
        _context: &StorageDriverStoreContext,
        _payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
        Box::pin(future::ready(Err(StorageDriverError::Other(
            "bucket unreachable".into(),
        ))))
    }

    fn retrieve(
        &self,
        _context: &StorageDriverRetrieveContext,
        _claims: Vec<StorageDriverClaim>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
        Box::pin(future::ready(Err(StorageDriverError::Other(
            "bucket unreachable".into(),
        ))))
    }
}

const INJECTED_FAILURE: &str = "injected storage failure";

/// Fails the store or retrieve call with the given 1-based number, once. Every other call is
/// served from memory.
#[derive(Default)]
struct FailingDriver {
    inner: InMemoryDriver,
    fail_store: Option<usize>,
    fail_retrieve: Option<usize>,
    stores: AtomicUsize,
    retrieves: AtomicUsize,
}

impl StorageDriver for FailingDriver {
    fn name(&self) -> &str {
        "failing"
    }

    fn driver_type(&self) -> &str {
        "test.failing"
    }

    fn store(
        &self,
        context: &StorageDriverStoreContext,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
        let call = self.stores.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_store == Some(call) {
            return Box::pin(future::ready(Err(StorageDriverError::Other(
                INJECTED_FAILURE.into(),
            ))));
        }
        self.inner.store(context, payloads)
    }

    fn retrieve(
        &self,
        context: &StorageDriverRetrieveContext,
        claims: Vec<StorageDriverClaim>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
        let call = self.retrieves.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_retrieve == Some(call) {
            return Box::pin(future::ready(Err(StorageDriverError::Other(
                INJECTED_FAILURE.into(),
            ))));
        }
        self.inner.retrieve(context, claims)
    }
}

struct LargePayloadActivities;
#[activities]
impl LargePayloadActivities {
    #[activity]
    async fn echo(_ctx: ActivityContext, input: String) -> Result<String, ActivityError> {
        Ok(input)
    }
}

#[workflow]
#[derive(Default)]
struct LargePayloadWorkflow;
#[workflow_methods]
impl LargePayloadWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let output = ctx
            .execute_activity(
                LargePayloadActivities::echo,
                input,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
            )
            .await?;
        Ok(output)
    }
}

#[workflow]
#[derive(Default)]
struct LargeUpdateWorkflow {
    done: bool,
}
#[workflow_methods]
impl LargeUpdateWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.wait_condition(|s| s.done).await?;
        Ok(())
    }

    #[update]
    fn echo(&mut self, _ctx: &mut SyncWorkflowContext<Self>, input: String) -> String {
        self.done = true;
        input
    }
}

#[workflow]
#[derive(Default)]
struct LargeSignalWorkflow {
    value: Option<String>,
}
#[workflow_methods]
impl LargeSignalWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        ctx.wait_condition(|s| s.value.is_some()).await?;
        Ok(ctx.state(|s| s.value.clone().unwrap_or_default()))
    }

    #[signal]
    fn deliver(&mut self, _ctx: &mut SyncWorkflowContext<Self>, value: String) {
        self.value = Some(value);
    }

    #[query]
    fn current(&self, _ctx: &WorkflowContextView) -> String {
        self.value.clone().unwrap_or_default()
    }
}

struct AsyncCompletionActivities {
    task_token: mpsc::Sender<Vec<u8>>,
}
#[activities]
impl AsyncCompletionActivities {
    #[activity]
    async fn complete_later(
        self: Arc<Self>,
        ctx: ActivityContext,
    ) -> Result<String, ActivityError> {
        let _ = self.task_token.send(ctx.info().task_token.clone()).await;
        Err(ActivityError::WillCompleteAsync)
    }
}

#[workflow]
#[derive(Default)]
struct AsyncCompletionWorkflow;
#[workflow_methods]
impl AsyncCompletionWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let output = ctx
            .execute_activity(
                AsyncCompletionActivities::complete_later,
                (),
                ActivityOptions::start_to_close_timeout(Duration::from_secs(30)),
            )
            .await?;
        Ok(output)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct TargetsInput {
    value: String,
    child_id: String,
    continued: bool,
}

#[workflow]
#[derive(Default)]
struct TargetsParentWorkflow;
#[workflow_methods]
impl TargetsParentWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, input: TargetsInput) -> WorkflowResult<String> {
        if input.continued {
            return Ok(input.value);
        }
        let echoed = ctx
            .execute_activity(
                LargePayloadActivities::echo,
                input.value.clone(),
                ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
            )
            .await?;
        let child = ctx
            .start_child_workflow(
                TargetsChildWorkflow::run,
                echoed.clone(),
                ChildWorkflowOptions::builder()
                    .workflow_id(input.child_id.clone())
                    .build(),
            )
            .await
            .expect("child should start");
        ctx.external_workflow(input.child_id.clone(), None)
            .signal(TargetsChildWorkflow::deliver, echoed, Default::default())
            .await
            .expect("child should be signalled");
        let value = child.result().await?;
        match ctx.continue_as_new(
            TargetsInput {
                value,
                continued: true,
                ..input
            },
            ContinueAsNewOptions::default(),
        )? {}
    }
}

#[workflow]
#[derive(Default)]
struct TargetsChildWorkflow {
    delivered: bool,
}
#[workflow_methods]
impl TargetsChildWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        ctx.wait_condition(|s| s.delivered).await?;
        Ok(input)
    }

    #[signal]
    fn deliver(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _value: String) {
        self.delivered = true;
    }
}

struct HeartbeatActivities;
#[activities]
impl HeartbeatActivities {
    #[activity]
    async fn heartbeat_until_timeout(ctx: ActivityContext) -> Result<(), ActivityError> {
        ctx.record_heartbeat("h".repeat(10_000)).await?;
        ctx.cancelled().await;
        Ok(())
    }

    #[activity]
    async fn report_heartbeat_failure(ctx: ActivityContext) -> Result<String, ActivityError> {
        Ok(match ctx.record_heartbeat("h".repeat(10_000)).await {
            Ok(()) => String::new(),
            Err(err) => err.to_string(),
        })
    }
}

#[workflow]
#[derive(Default)]
struct HeartbeatFailureWorkflow;
#[workflow_methods]
impl HeartbeatFailureWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        Ok(ctx
            .execute_activity(
                HeartbeatActivities::report_heartbeat_failure,
                (),
                ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
            )
            .await?)
    }
}

#[workflow]
#[derive(Default)]
struct HeartbeatDetailsWorkflow;
#[workflow_methods]
impl HeartbeatDetailsWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let err = ctx
            .execute_activity(
                HeartbeatActivities::heartbeat_until_timeout,
                (),
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30))
                    .heartbeat_timeout(Duration::from_secs(1))
                    .retry_policy(RetryPolicy {
                        maximum_attempts: 1,
                        ..Default::default()
                    })
                    .build(),
            )
            .await
            .expect_err("activity should time out");
        let timeout = err.as_timeout().expect("activity should time out");
        Ok(timeout
            .last_heartbeat_details()?
            .expect("heartbeat details should be present"))
    }
}

/// Fails unless `recorded` holds exactly the `expected` targets, in any order.
fn assert_same_targets(
    recorded: Vec<Option<StorageDriverTargetInfo>>,
    expected: Vec<Option<StorageDriverTargetInfo>>,
) {
    let mut unmatched = expected;
    for target in recorded {
        let Some(index) = unmatched.iter().position(|e| *e == target) else {
            panic!("unexpected target {target:?}, still expecting {unmatched:?}");
        };
        unmatched.remove(index);
    }
    assert!(unmatched.is_empty(), "never stored for {unmatched:?}");
}

fn is_reference(payload: &Payload) -> bool {
    payload.metadata.get("messageType").map(Vec::as_slice) == Some(REFERENCE_MESSAGE_TYPE)
}

fn is_marked_reference(payload: &Payload) -> bool {
    payload
        .metadata
        .get("__temporal_external_storage_reference")
        .map(Vec::as_slice)
        == Some(b"true")
}

fn is_encoded_reference(payload: &Payload) -> bool {
    is_marked_reference(payload)
        && payload.metadata.get("encoding").map(Vec::as_slice) == Some(WRAPPED_ENCODING)
}

async fn client_with_storage(driver: Arc<dyn StorageDriver>) -> Client {
    let storage = ExternalStorage::new(driver)
        .unwrap()
        .with_payload_size_threshold(1024);
    let client_opts = ClientOptions::new(integ_namespace())
        .data_converter(DataConverter::default().with_external_storage(storage))
        .build();
    Client::new(get_integ_connection(None).await, client_opts).unwrap()
}

const WRAPPED_ENCODING: &[u8] = b"binary/wrapped";

/// Wraps each whole payload in a new one, so an encoded reference keeps none of its metadata.
struct WrappingCodec;

impl PayloadCodec for WrappingCodec {
    fn encode(
        &self,
        _context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        let encoded = payloads
            .iter()
            .map(|payload| Payload {
                metadata: HashMap::from([("encoding".to_owned(), WRAPPED_ENCODING.to_vec())]),
                data: payload.encode_to_vec(),
                external_payloads: vec![],
            })
            .collect();
        Box::pin(future::ready(Ok(encoded)))
    }

    fn decode(
        &self,
        _context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        let decoded = payloads
            .into_iter()
            .map(|payload| {
                if payload.metadata.get("encoding").map(Vec::as_slice) == Some(WRAPPED_ENCODING) {
                    Payload::decode(payload.data.as_slice())
                        .map_err(|e| PayloadConversionError::EncodingError(e.into()))
                } else {
                    Ok(payload)
                }
            })
            .collect();
        Box::pin(future::ready(decoded))
    }
}

/// A client whose converter applies [`WrappingCodec`], when `codec` is set, and offloads with
/// `driver`, writing plain references, as earlier releases did, when `plain_references` is set.
fn client_with_encoded_storage(
    connection: temporalio_client::Connection,
    driver: Arc<dyn StorageDriver>,
    codec: bool,
    plain_references: bool,
) -> Client {
    let storage = ExternalStorage::new(driver)
        .unwrap()
        .with_payload_size_threshold(1024)
        .with_encoded_references(!plain_references);
    let data_converter = if codec {
        DataConverter::new(
            PayloadConverter::default(),
            DefaultFailureConverter::default(),
            WrappingCodec,
        )
    } else {
        DataConverter::default()
    };
    let client_opts = ClientOptions::new(integ_namespace())
        .data_converter(data_converter.with_external_storage(storage))
        .build();
    Client::new(connection, client_opts).unwrap()
}

#[tokio::test]
async fn encoded_references_round_trip_and_read_where_writing_them_is_off() {
    let driver = Arc::new(InMemoryDriver::default());
    let connection = get_integ_connection(None).await;
    let writer = client_with_encoded_storage(connection.clone(), driver.clone(), true, false);
    let reader = client_with_encoded_storage(connection, driver.clone(), true, true);

    let mut starter =
        CoreWfStarter::new_with_overrides(LargePayloadWorkflow::name(), None, Some(writer.clone()));
    starter
        .sdk_config
        .register_activities(LargePayloadActivities);
    starter
        .sdk_config
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap();
    let workflow_id = starter.get_task_queue().to_owned();
    let mut worker = starter.worker().await;

    let input = "e".repeat(10_000);
    worker
        .submit_workflow(
            LargePayloadWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(starter.get_task_queue(), workflow_id.clone()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();

    let result = reader
        .get_workflow_handle::<LargePayloadWorkflow>(workflow_id)
        .get_result(Default::default())
        .await
        .unwrap();
    assert_eq!(result, input);

    let history = starter.get_history().await;
    let mut references = Vec::new();
    for event in history.events {
        match event.attributes {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(attrs)) => {
                references.extend(attrs.input.map(|p| p.payloads[0].clone()));
            }
            Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) => {
                references.extend(attrs.input.map(|p| p.payloads[0].clone()));
            }
            Some(Attributes::ActivityTaskCompletedEventAttributes(attrs)) => {
                references.extend(attrs.result.map(|p| p.payloads[0].clone()));
            }
            Some(Attributes::WorkflowExecutionCompletedEventAttributes(attrs)) => {
                references.extend(attrs.result.map(|p| p.payloads[0].clone()));
            }
            _ => {}
        }
    }
    assert_eq!(references.len(), 4);
    for reference in references {
        assert!(is_encoded_reference(&reference), "{reference:?}");
        assert!(!reference.external_payloads.is_empty(), "{reference:?}");
    }
}

/// Applies [`WrappingCodec`], counting every external storage reference it is handed.
#[derive(Default)]
struct ReferenceCountingCodec(Arc<AtomicUsize>);

impl ReferenceCountingCodec {
    fn count(&self, payloads: &[Payload]) {
        let references = payloads
            .iter()
            .filter(|p| is_reference(p) || is_marked_reference(p))
            .count();
        self.0.fetch_add(references, Ordering::SeqCst);
    }
}

impl PayloadCodec for ReferenceCountingCodec {
    fn encode(
        &self,
        context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        self.count(&payloads);
        WrappingCodec.encode(context, payloads)
    }

    fn decode(
        &self,
        context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        self.count(&payloads);
        WrappingCodec.decode(context, payloads)
    }
}

#[tokio::test]
async fn plain_references_written_by_earlier_releases_are_read() {
    let driver = Arc::new(InMemoryDriver::default());
    let references_seen = Arc::new(AtomicUsize::new(0));
    let converter = |plain_references: bool| {
        let storage = ExternalStorage::new(driver.clone())
            .unwrap()
            .with_payload_size_threshold(1024)
            .with_encoded_references(!plain_references);
        DataConverter::new(
            PayloadConverter::default(),
            DefaultFailureConverter::default(),
            ReferenceCountingCodec(references_seen.clone()),
        )
        .with_external_storage(storage)
    };
    let connection = get_integ_connection(None).await;
    let writer = Client::new(
        connection.clone(),
        ClientOptions::new(integ_namespace())
            .data_converter(converter(true))
            .build(),
    )
    .unwrap();
    let reader = Client::new(
        connection,
        ClientOptions::new(integ_namespace())
            .data_converter(converter(false))
            .build(),
    )
    .unwrap();

    let mut starter =
        CoreWfStarter::new_with_overrides(LargePayloadWorkflow::name(), None, Some(writer));
    // Without a cache, every workflow task replays the references already in history.
    starter.sdk_config.max_cached_workflows = 0_usize;
    starter
        .sdk_config
        .register_activities(LargePayloadActivities);
    starter
        .sdk_config
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap();
    let workflow_id = starter.get_task_queue().to_owned();
    let mut worker = starter.worker().await;

    let input = "p".repeat(10_000);
    worker
        .submit_workflow(
            LargePayloadWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(starter.get_task_queue(), workflow_id.clone()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();

    let result = reader
        .get_workflow_handle::<LargePayloadWorkflow>(workflow_id)
        .get_result(Default::default())
        .await
        .unwrap();
    assert_eq!(result, input);

    let history = starter.get_history().await;
    let mut references = Vec::new();
    for event in history.events {
        match event.attributes {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(attrs)) => {
                references.extend(attrs.input.map(|p| p.payloads[0].clone()));
            }
            Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) => {
                references.extend(attrs.input.map(|p| p.payloads[0].clone()));
            }
            Some(Attributes::ActivityTaskCompletedEventAttributes(attrs)) => {
                references.extend(attrs.result.map(|p| p.payloads[0].clone()));
            }
            Some(Attributes::WorkflowExecutionCompletedEventAttributes(attrs)) => {
                references.extend(attrs.result.map(|p| p.payloads[0].clone()));
            }
            _ => {}
        }
    }
    assert_eq!(references.len(), 4);
    for reference in references {
        assert!(is_reference(&reference), "{reference:?}");
        assert!(!is_marked_reference(&reference), "{reference:?}");
    }
    assert_eq!(references_seen.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn encoded_signals_queries_and_memos_are_read() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_encoded_storage(
        get_integ_connection(None).await,
        driver.clone(),
        true,
        false,
    );
    let task_queue = format!("encoded_signal_{}", rand_6_chars());
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<LargeSignalWorkflow>()
        .unwrap()
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let value = "s".repeat(10_000);
    let memo_value = "m".repeat(10_000);
    let mut memo = MemoValues::new();
    memo.insert("big", memo_value.clone());
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    LargeSignalWorkflow::run,
                    (),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone())
                        .memo(memo)
                        .build(),
                )
                .await
                .unwrap();
            handle
                .signal(
                    LargeSignalWorkflow::deliver,
                    value.clone(),
                    WorkflowSignalOptions::default(),
                )
                .await
                .unwrap();
            let queried = handle
                .query(
                    LargeSignalWorkflow::current,
                    (),
                    WorkflowQueryOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(queried, value);
            assert_eq!(handle.get_result(Default::default()).await.unwrap(), value);
        })
        .await
        .unwrap();

    let handle = client.get_workflow_handle::<LargeSignalWorkflow>(task_queue.clone());
    let description = handle
        .describe(WorkflowDescribeOptions::default())
        .await
        .unwrap();
    assert_eq!(
        description.memo().get::<String>("big").unwrap(),
        Some(memo_value)
    );

    let events = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let mut memo_payload = None;
    let mut signal_input = None;
    for event in events {
        match event.attributes {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(attrs)) => {
                memo_payload = attrs.memo.and_then(|m| m.fields.get("big").cloned());
            }
            Some(Attributes::WorkflowExecutionSignaledEventAttributes(attrs)) => {
                signal_input = attrs.input.map(|p| p.payloads[0].clone());
            }
            _ => {}
        }
    }
    assert!(is_encoded_reference(&memo_payload.unwrap()));
    assert!(is_encoded_reference(&signal_input.unwrap()));
}

#[tokio::test]
async fn an_encoded_reference_reaching_a_worker_without_its_codec_fails_the_workflow_task() {
    let driver = Arc::new(InMemoryDriver::default());
    let connection = get_integ_connection(None).await;
    let client = client_with_encoded_storage(connection.clone(), driver.clone(), true, false);
    let worker_client = client_with_encoded_storage(connection, driver, false, false);
    let task_queue = format!("encoded_without_codec_{}", rand_6_chars());
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap()
        .register_activities(LargePayloadActivities)
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, worker_client, worker_options).unwrap();

    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    LargePayloadWorkflow::run,
                    "n".repeat(10_000),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone()).build(),
                )
                .await
                .unwrap();
            let failed = eventually(
                || {
                    let handle = &handle;
                    async move {
                        handle
                            .fetch_history(Default::default())
                            .into_events()
                            .await
                            .unwrap()
                            .into_iter()
                            .find_map(|event| match event.attributes {
                                Some(Attributes::WorkflowTaskFailedEventAttributes(attrs)) => {
                                    Some(attrs)
                                }
                                _ => None,
                            })
                            .ok_or("the workflow task has not failed")
                    }
                },
                Duration::from_secs(10),
            )
            .await
            .unwrap();
            assert!(
                failed
                    .failure
                    .as_ref()
                    .unwrap()
                    .message
                    .contains("TMPRL1106"),
                "{failed:?}"
            );
            assert_eq!(
                failed.cause(),
                WorkflowTaskFailedCause::ExternalStorageFailure
            );
            handle
                .terminate(WorkflowTerminateOptions::default())
                .await
                .unwrap();
        })
        .await
        .unwrap();
}

const CONTEXT_TAGGED_ENCODING: &[u8] = b"binary/context-tagged";

fn context_name(context: &SerializationContextData) -> &'static str {
    match context {
        SerializationContextData::Workflow(_) => "workflow",
        SerializationContextData::Activity(_) => "activity",
        SerializationContextData::Nexus(_) => "nexus",
        _ => "none",
    }
}

#[derive(Debug)]
enum ContextLogEntry {
    /// A decoded reference, and what the codec knows of the stored payload it points at.
    Reference {
        content: String,
        encoded_under: Option<String>,
        decoded_under: &'static str,
        payload_id: Option<String>,
        payload_encoded_under: Option<String>,
    },
    /// A decoded payload this codec encoded.
    Payload {
        id: String,
        decoded_under: &'static str,
    },
}

/// Wraps every payload it encodes in one tagged with a unique id and the serialization context it
/// was encoded under, and logs every payload it decodes. Reading the tags of the stored payload a
/// reference points at lets the test compare the reference's contexts with that payload's.
struct ContextLoggingCodec {
    driver: Arc<InMemoryDriver>,
    next_id: AtomicUsize,
    log: Arc<Mutex<Vec<ContextLogEntry>>>,
}

impl ContextLoggingCodec {
    fn unwrap(payload: Payload) -> (Payload, Option<String>, Option<String>) {
        if payload.metadata.get("encoding").map(Vec::as_slice) != Some(CONTEXT_TAGGED_ENCODING) {
            return (payload, None, None);
        }
        let tag = |key: &str| {
            payload
                .metadata
                .get(key)
                .map(|v| String::from_utf8_lossy(v).into_owned())
        };
        let (id, context) = (tag("id"), tag("context"));
        (
            Payload::decode(payload.data.as_slice()).unwrap(),
            id,
            context,
        )
    }
}

impl PayloadCodec for ContextLoggingCodec {
    fn encode(
        &self,
        context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        let encoded = payloads
            .iter()
            .map(|payload| Payload {
                metadata: HashMap::from([
                    ("encoding".to_owned(), CONTEXT_TAGGED_ENCODING.to_vec()),
                    (
                        "id".to_owned(),
                        self.next_id
                            .fetch_add(1, Ordering::SeqCst)
                            .to_string()
                            .into_bytes(),
                    ),
                    (
                        "context".to_owned(),
                        context_name(context).as_bytes().to_vec(),
                    ),
                ]),
                data: payload.encode_to_vec(),
                external_payloads: vec![],
            })
            .collect();
        Box::pin(future::ready(Ok(encoded)))
    }

    fn decode(
        &self,
        context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        let decoded_under = context_name(context);
        let mut log = self.log.lock().unwrap();
        let decoded = payloads
            .into_iter()
            .map(|payload| {
                let (inner, id, encoded_under) = Self::unwrap(payload);
                if is_reference(&inner) {
                    let reference: serde_json::Value = serde_json::from_slice(&inner.data).unwrap();
                    let key = reference["claimData"]["key"].as_str().unwrap();
                    let stored = self.driver.stored.lock().unwrap()[key].clone();
                    let (stored, payload_id, payload_encoded_under) = Self::unwrap(stored);
                    log.push(ContextLogEntry::Reference {
                        content: String::from_utf8_lossy(&stored.data).into_owned(),
                        encoded_under,
                        decoded_under,
                        payload_id,
                        payload_encoded_under,
                    });
                } else if let Some(id) = id {
                    log.push(ContextLogEntry::Payload { id, decoded_under });
                }
                inner
            })
            .collect();
        Box::pin(future::ready(Ok(decoded)))
    }
}

fn labelled_payload(label: &str) -> Payload {
    Payload {
        metadata: HashMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
        data: serde_json::to_vec(label).unwrap(),
        external_payloads: vec![],
    }
}

fn labelled_header(label: &str) -> Header {
    Header {
        fields: HashMap::from([("test".to_owned(), labelled_payload(label))]),
    }
}

struct HeaderSettingInterceptor;

#[allow(clippy::result_large_err)]
impl WorkflowInterceptor for HeaderSettingInterceptor {
    fn schedule_activity(
        &self,
        _ctx: WorkflowInterceptorContext,
        mut input: ScheduleActivityInput,
        next: WorkflowNext<
            'static,
            ScheduleActivityInput,
            CancellableWorkflowOutboundFuture<ScheduleActivityResult>,
        >,
    ) -> CancellableWorkflowOutboundFuture<ScheduleActivityResult> {
        input
            .headers_mut()
            .insert("test".to_owned(), labelled_payload("activity header"));
        next.run(input)
    }

    fn schedule_local_activity(
        &self,
        _ctx: WorkflowInterceptorContext,
        mut input: ScheduleLocalActivityInput,
        next: WorkflowNext<
            'static,
            ScheduleLocalActivityInput,
            CancellableWorkflowOutboundFuture<ScheduleActivityResult>,
        >,
    ) -> CancellableWorkflowOutboundFuture<ScheduleActivityResult> {
        input
            .headers_mut()
            .insert("test".to_owned(), labelled_payload("local activity header"));
        next.run(input)
    }

    fn start_child_workflow(
        &self,
        _ctx: WorkflowInterceptorContext,
        mut input: StartChildWorkflowInput,
        next: WorkflowNext<
            'static,
            StartChildWorkflowInput,
            CancellableWorkflowOutboundFuture<StartChildWorkflowResult>,
        >,
    ) -> CancellableWorkflowOutboundFuture<StartChildWorkflowResult> {
        input
            .headers_mut()
            .insert("test".to_owned(), labelled_payload("child header"));
        next.run(input)
    }

    fn signal_workflow(
        &self,
        _ctx: WorkflowInterceptorContext,
        mut input: SignalWorkflowInput,
        next: WorkflowNext<
            'static,
            SignalWorkflowInput,
            CancellableWorkflowOutboundFuture<SignalWorkflowResult>,
        >,
    ) -> CancellableWorkflowOutboundFuture<SignalWorkflowResult> {
        input.headers_mut().insert(
            "test".to_owned(),
            labelled_payload("external signal header"),
        );
        next.run(input)
    }

    fn continue_as_new(
        &self,
        _ctx: SyncWorkflowInterceptorContext,
        mut input: ContinueAsNewInput,
        next: WorkflowNext<'static, ContinueAsNewInput, ContinueAsNewResult>,
    ) -> ContinueAsNewResult {
        input.headers_mut().insert(
            "test".to_owned(),
            labelled_payload("continue-as-new header"),
        );
        next.run(input)
    }
}

#[workflow]
#[derive(Default)]
struct ContextsWorkflow {
    signalled: bool,
    updated: bool,
}
#[workflow_methods]
impl ContextsWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, input: TargetsInput) -> WorkflowResult<String> {
        if input.continued {
            return Ok(input.value);
        }
        ctx.wait_condition(|s| s.signalled && s.updated).await?;
        ctx.execute_activity(
            LargePayloadActivities::echo,
            "activity input".to_owned(),
            ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
        )
        .await?;
        ctx.execute_local_activity(
            LargePayloadActivities::echo,
            "local activity input".to_owned(),
            LocalActivityOptions::builder()
                .start_to_close_timeout(Duration::from_secs(5))
                .build(),
        )
        .await?;
        let child = ctx
            .start_child_workflow(
                TargetsChildWorkflow::run,
                "child input".to_owned(),
                ChildWorkflowOptions::builder()
                    .workflow_id(input.child_id.clone())
                    .build(),
            )
            .await
            .expect("child should start");
        ctx.external_workflow(input.child_id.clone(), None)
            .signal(
                TargetsChildWorkflow::deliver,
                "external signal input".to_owned(),
                Default::default(),
            )
            .await
            .expect("child should be signalled");
        child.result().await?;
        match ctx.continue_as_new(
            TargetsInput {
                continued: true,
                ..input
            },
            ContinueAsNewOptions::default(),
        )? {}
    }

    #[signal]
    fn deliver(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _value: String) {
        self.signalled = true;
    }

    #[update]
    fn echo(&mut self, _ctx: &mut SyncWorkflowContext<Self>, input: String) -> String {
        self.updated = true;
        input
    }

    #[query]
    fn current(&self, _ctx: &WorkflowContextView) -> String {
        "query result".to_owned()
    }
}

#[tokio::test]
async fn references_are_encoded_and_decoded_under_the_contexts_of_the_payloads_they_replace() {
    let driver = Arc::new(InMemoryDriver::default());
    let log = Arc::new(Mutex::new(Vec::new()));
    let storage = ExternalStorage::new(driver.clone())
        .unwrap()
        .with_payload_size_threshold(0);
    let data_converter = DataConverter::new(
        PayloadConverter::default(),
        DefaultFailureConverter::default(),
        ContextLoggingCodec {
            driver,
            next_id: AtomicUsize::new(0),
            log: log.clone(),
        },
    )
    .with_external_storage(storage);
    let client = Client::new(
        get_integ_connection(None).await,
        ClientOptions::new(integ_namespace())
            .data_converter(data_converter)
            .build(),
    )
    .unwrap();
    let task_queue = format!("reference_contexts_{}", rand_6_chars());
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<ContextsWorkflow>()
        .unwrap()
        .register_workflow::<TargetsChildWorkflow>()
        .unwrap()
        .register_activities(LargePayloadActivities)
        .register_workflow_interceptors(vec![WorkflowInterceptorConstructor::new(|_| {
            HeaderSettingInterceptor
        })])
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    ContextsWorkflow::run,
                    TargetsInput {
                        value: "workflow result".to_owned(),
                        child_id: format!("{task_queue}-child"),
                        continued: false,
                    },
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone())
                        .header(labelled_header("start header"))
                        .build(),
                )
                .await
                .unwrap();
            handle
                .query(
                    ContextsWorkflow::current,
                    (),
                    WorkflowQueryOptions::builder()
                        .header(labelled_header("query header"))
                        .build(),
                )
                .await
                .unwrap();
            handle
                .execute_update(
                    ContextsWorkflow::echo,
                    "update input".to_owned(),
                    WorkflowExecuteUpdateOptions::builder()
                        .header(labelled_header("update header"))
                        .build(),
                )
                .await
                .unwrap();
            handle
                .signal(
                    ContextsWorkflow::deliver,
                    "signal input".to_owned(),
                    WorkflowSignalOptions::builder()
                        .header(labelled_header("signal header"))
                        .build(),
                )
                .await
                .unwrap();
            handle.get_result(Default::default()).await.unwrap();

            let activity = client
                .start_activity(
                    LargePayloadActivities::echo,
                    "standalone activity input".to_owned(),
                    ActivityStartOptions::with_schedule_to_close_timeout(
                        task_queue.clone(),
                        format!("{task_queue}-activity"),
                        Duration::from_secs(60),
                    )
                    .header(labelled_header("standalone activity header"))
                    .build(),
                )
                .await
                .unwrap();
            activity.result().await.unwrap();
        })
        .await
        .unwrap();

    let log = log.lock().unwrap();
    let mut mismatches = Vec::new();
    let mut read = Vec::new();
    for entry in log.iter() {
        let ContextLogEntry::Reference {
            content,
            encoded_under,
            decoded_under,
            payload_id,
            payload_encoded_under,
        } = entry
        else {
            continue;
        };
        read.push(content.clone());
        match payload_encoded_under {
            Some(payload_encoded_under) => {
                if encoded_under.as_ref() != Some(payload_encoded_under) {
                    mismatches.push(format!(
                        "reference to {content} encoded under {encoded_under:?}, the payload under {payload_encoded_under}"
                    ));
                }
                let payload_decoded_alike = log.iter().any(|e| {
                    matches!(e, ContextLogEntry::Payload { id, decoded_under: d }
                        if Some(id) == payload_id.as_ref() && d == decoded_under)
                });
                if !payload_decoded_alike {
                    mismatches.push(format!(
                        "reference to {content} decoded under {decoded_under}, but the payload was not"
                    ));
                }
            }
            // A payload the codec never encoded, such as a client's header, has no context of its
            // own to compare with, so its reference must be read under the context it was written.
            None => {
                if encoded_under.as_deref() != Some(*decoded_under) {
                    mismatches.push(format!(
                        "reference to {content} encoded under {encoded_under:?}, decoded under {decoded_under}"
                    ));
                }
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    for label in [
        "start header",
        "query header",
        "update header",
        "signal header",
        "standalone activity header",
        "activity header",
        "local activity header",
        "child header",
        "external signal header",
        "continue-as-new header",
    ] {
        assert!(
            read.iter()
                .any(|content| content == &format!("\"{label}\"")),
            "no reference to the {label} was read: {read:#?}"
        );
    }
}

#[tokio::test]
async fn large_payloads_round_trip_through_external_storage() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;

    let mut starter =
        CoreWfStarter::new_with_overrides(LargePayloadWorkflow::name(), None, Some(client.clone()));
    starter
        .sdk_config
        .register_activities(LargePayloadActivities);
    starter
        .sdk_config
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap();
    let workflow_id = starter.get_task_queue().to_owned();
    let mut worker = starter.worker().await;

    let input = "x".repeat(10_000);
    let handle = worker
        .submit_workflow(
            LargePayloadWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(starter.get_task_queue(), workflow_id.clone()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();

    assert_eq!(handle.get_result(Default::default()).await.unwrap(), input);
    // The workflow's input, the activity's input and result, and the workflow's result.
    assert_eq!(driver.stored.lock().unwrap().len(), 4);

    let history = starter.get_history().await;
    let mut workflow_input = None;
    let mut activity_input = None;
    let mut workflow_result = None;
    for event in history.events {
        match event.attributes {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(attrs)) => {
                workflow_input = attrs.input.map(|p| p.payloads[0].clone());
            }
            Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) => {
                activity_input = attrs.input.map(|p| p.payloads[0].clone());
            }
            Some(Attributes::WorkflowExecutionCompletedEventAttributes(attrs)) => {
                workflow_result = attrs.result.map(|p| p.payloads[0].clone());
            }
            _ => {}
        }
    }
    assert!(is_reference(&workflow_input.unwrap()));
    assert!(is_reference(&activity_input.unwrap()));
    assert!(is_reference(&workflow_result.unwrap()));

    let client_without_storage = Client::new(
        get_integ_connection(None).await,
        ClientOptions::new(integ_namespace()).build(),
    )
    .unwrap();
    let err = client_without_storage
        .get_workflow_handle::<LargePayloadWorkflow>(workflow_id)
        .get_result(Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            WorkflowGetResultError::PayloadConversion(PayloadConversionError::ExternalStorage(
                ExternalStorageError::NotConfigured
            ))
        ),
        "got {err:?}"
    );
}

#[tokio::test]
async fn large_update_arguments_and_results_round_trip_through_external_storage() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let task_queue = format!("large_update_{}", rand_6_chars());
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<LargeUpdateWorkflow>()
        .unwrap()
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let input = "y".repeat(10_000);
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    LargeUpdateWorkflow::run,
                    (),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone()).build(),
                )
                .await
                .unwrap();
            let output = handle
                .execute_update(
                    LargeUpdateWorkflow::echo,
                    input.clone(),
                    WorkflowExecuteUpdateOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(output, input);
            handle.get_result(Default::default()).await.unwrap();
        })
        .await
        .unwrap();

    // The update's argument, stored by the client, and its result, stored by the worker.
    assert_eq!(driver.stored.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_failing_store_is_reported_as_an_external_storage_error() {
    let storage = ExternalStorage::new(Arc::new(UnreachableDriver))
        .unwrap()
        .with_payload_size_threshold(1024);
    let client_opts = ClientOptions::new(integ_namespace())
        .data_converter(DataConverter::default().with_external_storage(storage))
        .build();
    let client = Client::new(get_integ_connection(None).await, client_opts).unwrap();
    let task_queue = format!("failing_store_{}", rand_6_chars());

    let Err(err) = client
        .start_workflow(
            LargePayloadWorkflow::run,
            "x".repeat(10_000),
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
    else {
        panic!("starting the workflow should fail when its input cannot be stored");
    };

    assert!(
        matches!(
            err,
            WorkflowStartError::PayloadConversion(PayloadConversionError::ExternalStorage(
                ExternalStorageError::Driver(_)
            ))
        ),
        "got {err:?}"
    );
}

#[tokio::test]
async fn signals_queries_and_memos_round_trip_through_external_storage() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let task_queue = format!("large_signal_{}", rand_6_chars());
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<LargeSignalWorkflow>()
        .unwrap()
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let value = "s".repeat(10_000);
    let memo_value = "m".repeat(10_000);
    let mut memo = MemoValues::new();
    memo.insert("big", memo_value.clone());
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    LargeSignalWorkflow::run,
                    (),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone())
                        .memo(memo)
                        .build(),
                )
                .await
                .unwrap();
            handle
                .signal(
                    LargeSignalWorkflow::deliver,
                    value.clone(),
                    WorkflowSignalOptions::default(),
                )
                .await
                .unwrap();
            let queried = handle
                .query(
                    LargeSignalWorkflow::current,
                    (),
                    WorkflowQueryOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(queried, value);
            assert_eq!(handle.get_result(Default::default()).await.unwrap(), value);
        })
        .await
        .unwrap();

    let handle = client.get_workflow_handle::<LargeSignalWorkflow>(task_queue.clone());
    let description = handle
        .describe(WorkflowDescribeOptions::default())
        .await
        .unwrap();
    assert_eq!(
        description.memo().get::<String>("big").unwrap(),
        Some(memo_value.clone())
    );

    let listed = eventually(
        || {
            let client = client.clone();
            let query = format!("WorkflowId = '{task_queue}'");
            async move {
                let executions: Vec<_> = client
                    .list_workflows(query, WorkflowListOptions::default())
                    .try_collect()
                    .await
                    .map_err(|e| e.to_string())?;
                executions
                    .into_iter()
                    .next()
                    .ok_or_else(|| "workflow not listed yet".to_owned())
            }
        },
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert_eq!(
        listed.memo().get::<String>("big").unwrap(),
        Some(memo_value)
    );

    let events = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let mut memo_payload = None;
    let mut signal_input = None;
    for event in events {
        match event.attributes {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(attrs)) => {
                memo_payload = attrs.memo.and_then(|m| m.fields.get("big").cloned());
            }
            Some(Attributes::WorkflowExecutionSignaledEventAttributes(attrs)) => {
                signal_input = attrs.input.map(|p| p.payloads[0].clone());
            }
            _ => {}
        }
    }
    assert!(is_reference(&memo_payload.unwrap()));
    assert!(is_reference(&signal_input.unwrap()));
}

#[tokio::test]
async fn schedule_arguments_round_trip_through_external_storage() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let schedule_id = format!("large_schedule_{}", rand_6_chars());
    let input = "a".repeat(10_000);

    let handle = client
        .create_schedule(
            &schedule_id,
            CreateScheduleOptions::builder()
                .action(ScheduleAction::start_workflow(
                    LargePayloadWorkflow::run,
                    input.clone(),
                    "unused-task-queue",
                    format!("wf-{schedule_id}"),
                ))
                .spec(ScheduleSpec::from_interval(Duration::from_secs(3600)))
                .paused(true)
                .build(),
        )
        .await
        .unwrap();
    assert_eq!(driver.stored.lock().unwrap().len(), 1);

    let description = handle.describe(Default::default()).await.unwrap();
    let ScheduleDescriptionAction::StartWorkflow(action) = description.action() else {
        panic!("expected a start workflow action");
    };
    let stored: String = action
        .args()
        .await
        .unwrap()
        .expect("input should be present");
    assert_eq!(stored, input);

    handle
        .update(
            |update| {
                update.set_note("updated");
            },
            Default::default(),
        )
        .await
        .unwrap();
    handle
        .send_update(description.into_update(), Default::default())
        .await
        .unwrap();
    assert_eq!(driver.stored.lock().unwrap().len(), 1);

    let description = handle.describe(Default::default()).await.unwrap();
    let ScheduleDescriptionAction::StartWorkflow(action) = description.action() else {
        panic!("expected a start workflow action");
    };
    let stored: String = action
        .args()
        .await
        .unwrap()
        .expect("input should be present");
    assert_eq!(stored, input);

    handle.delete(Default::default()).await.unwrap();
}

#[tokio::test]
async fn async_activity_results_round_trip_through_external_storage() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let task_queue = format!("large_async_activity_{}", rand_6_chars());
    let (token_tx, mut token_rx) = mpsc::channel(1);
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<AsyncCompletionWorkflow>()
        .unwrap()
        .register_activities(AsyncCompletionActivities {
            task_token: token_tx,
        })
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let result = "r".repeat(10_000);
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    AsyncCompletionWorkflow::run,
                    (),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone()).build(),
                )
                .await
                .unwrap();
            let token = token_rx.recv().await.unwrap();
            client
                .get_async_activity_handle(ActivityIdentifier::TaskToken(token.into()))
                .complete(Some(result.clone()), Default::default())
                .await
                .unwrap();
            assert_eq!(handle.get_result(Default::default()).await.unwrap(), result);
        })
        .await
        .unwrap();

    let events = client
        .get_workflow_handle::<AsyncCompletionWorkflow>(task_queue)
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let activity_result = events.into_iter().find_map(|event| match event.attributes {
        Some(Attributes::ActivityTaskCompletedEventAttributes(attrs)) => {
            attrs.result.map(|p| p.payloads[0].clone())
        }
        _ => None,
    });
    assert!(is_reference(&activity_result.unwrap()));
    driver.assert_every_store_had_namespace(&integ_namespace());
}

type RecordedStorageMetrics = Vec<(
    Option<ExternalStorageMetrics>,
    Option<ExternalStorageMetrics>,
)>;

struct StorageMetricsRecorder(Arc<Mutex<RecordedStorageMetrics>>);

#[async_trait::async_trait(?Send)]
impl WorkerInterceptor for StorageMetricsRecorder {
    async fn on_workflow_activation_completion(&self, completion: &WorkflowActivationCompletion) {
        self.0.lock().unwrap().push((
            completion.payload_download_metrics.clone(),
            completion.payload_upload_metrics.clone(),
        ));
    }
}

#[tokio::test]
async fn workflow_completions_report_what_external_storage_moved() {
    let client = client_with_storage(Arc::new(InMemoryDriver::default())).await;

    let mut starter =
        CoreWfStarter::new_with_overrides(LargePayloadWorkflow::name(), None, Some(client.clone()));
    starter
        .sdk_config
        .register_activities(LargePayloadActivities);
    starter
        .sdk_config
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap();
    let workflow_id = starter.get_task_queue().to_owned();
    let mut worker = starter.worker().await;

    worker
        .submit_workflow(
            LargePayloadWorkflow::run,
            "m".repeat(10_000),
            WorkflowStartOptions::new(starter.get_task_queue(), workflow_id).build(),
        )
        .await
        .unwrap();
    let recorded = Arc::new(Mutex::new(vec![]));
    worker
        .run_until_done_intercepted(Some(StorageMetricsRecorder(Arc::clone(&recorded))))
        .await
        .unwrap();

    let recorded = recorded.lock().unwrap();
    // The workflow's input and the activity's result were retrieved, and the activity's input and
    // the workflow's result were stored.
    for (direction, reported) in [
        (
            "download",
            recorded
                .iter()
                .filter_map(|(d, _)| d.as_ref())
                .collect::<Vec<_>>(),
        ),
        (
            "upload",
            recorded
                .iter()
                .filter_map(|(_, u)| u.as_ref())
                .collect::<Vec<_>>(),
        ),
    ] {
        let payload_count: u64 = reported.iter().map(|m| m.payload_count).sum();
        assert_eq!(payload_count, 2, "{direction}: {reported:?}");
        for metrics in reported {
            assert_eq!(
                metrics.driver_names,
                vec!["memory".to_owned()],
                "{direction}"
            );
            assert!(
                metrics.total_size_bytes > 10_000,
                "{direction}: {metrics:?}"
            );
            assert!(metrics.total_duration.is_some(), "{direction}: {metrics:?}");
        }
    }
}

/// Fails the first decode of a workflow's payloads, after they have been retrieved.
#[derive(Default)]
struct FailFirstWorkflowDecode(AtomicBool);

impl PayloadCodec for FailFirstWorkflowDecode {
    fn encode(
        &self,
        _context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        Box::pin(future::ready(Ok(payloads)))
    }

    fn decode(
        &self,
        context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        let fail = matches!(context, SerializationContextData::Workflow(_))
            && !payloads.is_empty()
            && !payloads.iter().any(is_marked_reference)
            && !self.0.swap(true, Ordering::SeqCst);
        Box::pin(future::ready(if fail {
            Err(PayloadConversionError::EncodingError(
                "intentional decode failure".into(),
            ))
        } else {
            Ok(payloads)
        }))
    }
}

#[tokio::test]
async fn a_failed_activation_decode_reports_what_was_retrieved() {
    let storage = ExternalStorage::new(Arc::new(InMemoryDriver::default()))
        .unwrap()
        .with_payload_size_threshold(1024);
    let data_converter = DataConverter::new(
        PayloadConverter::default(),
        DefaultFailureConverter::default(),
        FailFirstWorkflowDecode::default(),
    )
    .with_external_storage(storage);
    let client = Client::new(
        get_integ_connection(None).await,
        ClientOptions::new(integ_namespace())
            .data_converter(data_converter)
            .build(),
    )
    .unwrap();

    let mut starter =
        CoreWfStarter::new_with_overrides("failed_activation_decode", None, Some(client.clone()));
    starter
        .sdk_config
        .register_activities(LargePayloadActivities);
    starter
        .sdk_config
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap();
    let workflow_id = starter.get_task_queue().to_owned();
    let mut worker = starter.worker().await;

    worker
        .submit_workflow(
            LargePayloadWorkflow::run,
            "d".repeat(10_000),
            WorkflowStartOptions::new(starter.get_task_queue(), workflow_id).build(),
        )
        .await
        .unwrap();
    let recorded = Arc::new(Mutex::new(vec![]));
    worker
        .run_until_done_intercepted(Some(StorageMetricsRecorder(Arc::clone(&recorded))))
        .await
        .unwrap();

    assert!(
        starter
            .get_history()
            .await
            .events
            .iter()
            .any(|event| matches!(
                event.attributes,
                Some(Attributes::WorkflowTaskFailedEventAttributes(_))
            )),
        "the first workflow task should have failed"
    );
    // The failed completion stores nothing, which tells it apart from the retry's, which stores
    // the activity's input.
    let recorded = recorded.lock().unwrap();
    let (download, upload) = &recorded[0];
    assert_eq!(
        download.as_ref().map(|m| m.payload_count),
        Some(1),
        "{recorded:?}"
    );
    assert_eq!(upload, &None, "{recorded:?}");
}

#[tokio::test]
async fn drivers_are_told_which_workflow_a_payload_is_stored_for() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let task_queue = format!("store_targets_{}", rand_6_chars());
    let workflow_id = task_queue.clone();
    let child_id = format!("{workflow_id}-child");
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<TargetsParentWorkflow>()
        .unwrap()
        .register_workflow::<TargetsChildWorkflow>()
        .unwrap()
        .register_activities(LargePayloadActivities)
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let value = "t".repeat(10_000);
    let mut first_run_id = String::new();
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    TargetsParentWorkflow::run,
                    TargetsInput {
                        value: value.clone(),
                        child_id: child_id.clone(),
                        continued: false,
                    },
                    WorkflowStartOptions::new(task_queue.clone(), workflow_id.clone()).build(),
                )
                .await
                .unwrap();
            assert_eq!(handle.get_result(Default::default()).await.unwrap(), value);
            first_run_id = handle.run_id().unwrap().to_owned();
        })
        .await
        .unwrap();
    let last_run_id = client
        .get_workflow_handle::<TargetsParentWorkflow>(workflow_id.clone())
        .describe(WorkflowDescribeOptions::default())
        .await
        .unwrap()
        .run_id()
        .to_owned();

    let workflow = |id: &str, run_id: Option<&str>, workflow_type: Option<&str>| {
        Some(StorageDriverTargetInfo::Workflow(
            StorageDriverWorkflowInfo::builder()
                .namespace(integ_namespace())
                .id(id.to_owned())
                .maybe_run_id(run_id.map(str::to_owned))
                .maybe_workflow_type(workflow_type.map(str::to_owned))
                .build(),
        ))
    };
    let parent_type = Some(TargetsParentWorkflow::name());
    let child_type = Some(TargetsChildWorkflow::name());
    let first_run = Some(first_run_id.as_str());
    assert_same_targets(
        driver.targets.lock().unwrap().clone(),
        vec![
            // Started by the client, before any run exists.
            workflow(&workflow_id, None, parent_type),
            // The activity's input and its result both belong to the workflow that scheduled it.
            workflow(&workflow_id, first_run, parent_type),
            workflow(&workflow_id, first_run, parent_type),
            workflow(&child_id, None, child_type),
            workflow(&child_id, None, None),
            // A child's result is delivered to its parent.
            workflow(&workflow_id, first_run, None),
            // Continuing as new hands its input to a run that does not exist yet.
            workflow(&workflow_id, None, parent_type),
            workflow(&workflow_id, Some(&last_run_id), parent_type),
        ],
    );
    driver.assert_every_store_had_namespace(&integ_namespace());
}

#[tokio::test]
async fn drivers_are_told_which_standalone_activity_a_payload_is_stored_for() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let task_queue = format!("standalone_store_targets_{}", rand_6_chars());
    let activity_id = task_queue.clone();
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_activities(LargePayloadActivities)
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let input = "u".repeat(10_000);
    let mut run_id = String::new();
    worker
        .run_until(async {
            let handle = client
                .start_activity(
                    LargePayloadActivities::echo,
                    input.clone(),
                    ActivityStartOptions::with_schedule_to_close_timeout(
                        task_queue.clone(),
                        activity_id.clone(),
                        Duration::from_secs(60),
                    )
                    .build(),
                )
                .await
                .unwrap();
            assert_eq!(handle.result().await.unwrap(), input);
            run_id = handle.run_id().unwrap().to_owned();
        })
        .await
        .unwrap();

    let activity = |run_id: Option<&str>| {
        Some(StorageDriverTargetInfo::Activity(
            StorageDriverActivityInfo::builder()
                .namespace(integ_namespace())
                .id(activity_id.clone())
                .maybe_run_id(run_id.map(str::to_owned))
                .activity_type(LargePayloadActivities::echo.name().to_owned())
                .build(),
        ))
    };
    assert_same_targets(
        driver.targets.lock().unwrap().clone(),
        vec![activity(None), activity(Some(&run_id))],
    );
}

#[service(name = "storage-target-service")]
trait StorageTargetService {
    #[operation(name = "echo")]
    fn echo(input: String) -> String;
}

fn echo_service() -> NexusServiceHandler<StorageTargetService> {
    NexusServiceHandler::new(StorageTargetService)
        .operation(StorageTargetService::echo, |_, _, input| async move {
            Ok(TemporalOperationResult::Sync(input))
        })
        .unwrap()
}

fn echo_operation_target(endpoint: &str) -> Option<StorageDriverTargetInfo> {
    Some(StorageDriverTargetInfo::Nexus(
        StorageDriverNexusInfo::builder()
            .endpoint(endpoint.to_owned())
            .service("storage-target-service".to_owned())
            .operation("echo".to_owned())
            .build(),
    ))
}

#[workflow]
struct NexusTargetsWorkflow {
    endpoint: String,
}

#[workflow_methods]
impl NexusTargetsWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, endpoint: String) -> Self {
        Self { endpoint }
    }

    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<usize> {
        let client = ctx.nexus_client(
            StorageTargetService,
            NexusServiceClientOptions::new(ctx.state(|wf| wf.endpoint.clone())).build(),
        );
        let output = client
            .execute(
                StorageTargetService::echo,
                "n".repeat(10_000),
                NexusOperationOptions::builder()
                    .schedule_to_close_timeout(Duration::from_secs(30))
                    .event_groups(vec![EventGroup::new("group").with_label("g".repeat(2_000))])
                    .build(),
            )
            .await?;
        Ok(output.len())
    }
}

#[temporalio_macros::cloud_test_exclusion(
    crate::CloudTestExclusionReason::RequiresCloudProvisioning,
    "Creates a Nexus endpoint through the Operator Service, unavailable to isolated Cloud namespace credentials."
)]
#[tokio::test]
async fn drivers_are_told_which_nexus_operation_a_workflow_payload_is_stored_for() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let task_queue = format!("nexus_store_targets_{}", rand_6_chars());
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<NexusTargetsWorkflow>()
        .unwrap()
        .register_nexus_service(echo_service())
        .unwrap()
        .build();
    let endpoint = mk_nexus_endpoint_for_client(&client, &task_queue).await;
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let mut run_id = String::new();
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    NexusTargetsWorkflow::run,
                    endpoint.clone(),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone()).build(),
                )
                .await
                .unwrap();
            assert_eq!(handle.get_result(Default::default()).await.unwrap(), 10_000);
            run_id = handle.run_id().unwrap().to_owned();
        })
        .await
        .unwrap();

    assert_same_targets(
        driver.targets.lock().unwrap().clone(),
        vec![
            // The handler reads the operation's input, and the caller its output.
            echo_operation_target(&endpoint),
            echo_operation_target(&endpoint),
            // The Event Group label is written to the workflow's own history.
            Some(StorageDriverTargetInfo::Workflow(
                StorageDriverWorkflowInfo::builder()
                    .namespace(integ_namespace())
                    .id(task_queue.clone())
                    .run_id(run_id)
                    .workflow_type(NexusTargetsWorkflow::name().to_owned())
                    .build(),
            )),
        ],
    );
}

#[temporalio_macros::cloud_test_exclusion(
    crate::CloudTestExclusionReason::RequiresCloudProvisioning,
    "Creates a Nexus endpoint through the Operator Service, unavailable to isolated Cloud namespace credentials."
)]
#[tokio::test]
async fn drivers_are_told_which_nexus_operation_a_client_payload_is_stored_for() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let task_queue = format!("standalone_nexus_store_targets_{}", rand_6_chars());
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_nexus_service(echo_service())
        .unwrap()
        .build();
    let endpoint = mk_nexus_endpoint_for_client(&client, &task_queue).await;
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let input = "c".repeat(10_000);
    worker
        .run_until(async {
            let handle = client
                .nexus_client(StorageTargetService, endpoint.clone())
                .start(
                    StorageTargetService::echo,
                    input.clone(),
                    NexusOperationStartOptions::new(format!("{task_queue}/operation"))
                        .schedule_to_close_timeout(Duration::from_secs(30))
                        .static_summary("s".repeat(2_000))
                        .build(),
                )
                .await
                .unwrap();
            assert_eq!(handle.result().await.unwrap(), input);
        })
        .await
        .unwrap();

    // The summary is kept on the operation, beside its input and output.
    assert_same_targets(
        driver.targets.lock().unwrap().clone(),
        vec![
            echo_operation_target(&endpoint),
            echo_operation_target(&endpoint),
            echo_operation_target(&endpoint),
        ],
    );
}

#[service(name = "workflow-backed-target-service")]
trait WorkflowBackedTargetService {
    #[operation(name = "run")]
    fn run(input: String) -> String;
}

#[workflow]
#[derive(Default)]
struct NexusBackingWorkflow;

#[workflow_methods]
impl NexusBackingWorkflow {
    #[run]
    async fn run(_ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        Ok(input)
    }
}

#[temporalio_macros::cloud_test_exclusion(
    crate::CloudTestExclusionReason::RequiresCloudProvisioning,
    "Creates a Nexus endpoint through the Operator Service, unavailable to isolated Cloud namespace credentials."
)]
#[tokio::test]
async fn result_of_a_workflow_started_by_a_nexus_handler_is_stored_for_the_operation() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;
    let task_queue = format!("nexus_backing_store_targets_{}", rand_6_chars());
    let workflow_id = format!("{task_queue}/backing");
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<NexusBackingWorkflow>()
        .unwrap()
        .register_nexus_service(
            NexusServiceHandler::new(WorkflowBackedTargetService)
                .operation(WorkflowBackedTargetService::run, {
                    let workflow_id = workflow_id.clone();
                    move |_, client, input| {
                        let options = client.workflow_start_options(workflow_id.clone()).build();
                        async move {
                            client
                                .start_workflow(NexusBackingWorkflow::run, input, options)
                                .await
                        }
                    }
                })
                .unwrap(),
        )
        .unwrap()
        .build();
    let endpoint = mk_nexus_endpoint_for_client(&client, &task_queue).await;
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let input = "w".repeat(10_000);
    worker
        .run_until(async {
            let handle = client
                .nexus_client(WorkflowBackedTargetService, endpoint.clone())
                .start(
                    WorkflowBackedTargetService::run,
                    input.clone(),
                    NexusOperationStartOptions::new(format!("{task_queue}/operation"))
                        .schedule_to_close_timeout(Duration::from_secs(30))
                        .build(),
                )
                .await
                .unwrap();
            assert_eq!(handle.result().await.unwrap(), input);
        })
        .await
        .unwrap();

    let operation = Some(StorageDriverTargetInfo::Nexus(
        StorageDriverNexusInfo::builder()
            .endpoint(endpoint)
            .service("workflow-backed-target-service".to_owned())
            .operation("run".to_owned())
            .build(),
    ));
    assert_same_targets(
        driver.targets.lock().unwrap().clone(),
        vec![
            // The operation's input, and the backing workflow's result that the caller reads.
            operation.clone(),
            operation,
            Some(StorageDriverTargetInfo::Workflow(
                StorageDriverWorkflowInfo::builder()
                    .namespace(integ_namespace())
                    .id(workflow_id)
                    .workflow_type(NexusBackingWorkflow::name().to_owned())
                    .build(),
            )),
        ],
    );
}

#[workflow]
#[derive(Default)]
struct NexusStartedWorkflow {
    updated: bool,
}

#[workflow_methods(factory_only)]
impl NexusStartedWorkflow {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        ctx.wait_condition(|s| s.updated).await?;
        Ok("r".repeat(10_000))
    }

    #[update(name = "update_fn")]
    fn update_fn(&mut self, _ctx: &mut SyncWorkflowContext<Self>) -> String {
        self.updated = true;
        "u".repeat(10_000)
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn results_returned_to_a_nexus_caller_are_stored_for_the_operation() {
    let caller = |operation: &str| PropagatedSerializationContext {
        endpoint: "caller-endpoint".to_owned(),
        service: "caller-service".to_owned(),
        operation: operation.to_owned(),
    };
    let mut history = TestHistoryBuilder::default();
    history.add(WorkflowExecutionStartedEventAttributes {
        propagated_nexus_serialization_context: Some(caller("start-workflow")),
        ..default_wes_attribs()
    });
    history.add_workflow_task_scheduled_and_started();
    let mut task = hist_to_poll_resp(&history, "fake_wf_id", ResponseType::AllHistory).resp;
    let mut request = task.add_update_request("update", task.started_event_id - 1);
    request.propagated_nexus_serialization_context = Some(caller("update-workflow"));
    task.messages.last_mut().unwrap().body = Some(
        pack_any(
            "type.googleapis.com/temporal.api.update.v1.Request".to_owned(),
            &request,
        )
        .unwrap(),
    );
    let mut mock_cfg = MockPollCfg::from_resps(history, [ResponseType::Raw(task)]);
    mock_cfg.using_rust_sdk = true;
    mock_cfg.activity_responses = Some(vec![
        PollActivityTaskQueueResponse {
            task_token: vec![1],
            activity_id: "activity".to_owned(),
            activity_type: Some(ActivityType {
                name: LargePayloadActivities::echo.name().to_owned(),
            }),
            input: Some(Payloads {
                payloads: vec!["a".repeat(10_000).as_json_payload().unwrap()],
            }),
            propagated_nexus_serialization_context: Some(caller("start-activity")),
            ..Default::default()
        }
        .into(),
    ]);
    mock_cfg
        .mock_client
        .expect_complete_activity_task()
        .times(1)
        .returning(|_, _| Ok(Default::default()));
    let core = mock_worker(build_mock_pollers(mock_cfg));
    let driver = Arc::new(InMemoryDriver::default());
    let storage = ExternalStorage::new(driver.clone())
        .unwrap()
        .with_payload_size_threshold(1024);
    let client_options = ClientOptions::new(core.get_config().namespace.clone())
        .data_converter(DataConverter::default().with_external_storage(storage))
        .build();
    let mut worker_options = WorkerOptions::new(core.get_config().task_queue.clone()).build();
    worker_options
        .register_workflow_with_factory(NexusStartedWorkflow::default)
        .unwrap()
        .register_activities(LargePayloadActivities);
    let mut worker = temporalio_sdk::Worker::new_from_core_options(
        Arc::new(core),
        client_options,
        worker_options,
    )
    .unwrap();

    worker.run().await.unwrap();

    let operation = |operation: &str| {
        Some(StorageDriverTargetInfo::Nexus(
            StorageDriverNexusInfo::builder()
                .endpoint("caller-endpoint".to_owned())
                .service("caller-service".to_owned())
                .operation(operation.to_owned())
                .build(),
        ))
    };
    assert_same_targets(
        driver.targets.lock().unwrap().clone(),
        vec![
            operation("update-workflow"),
            operation("start-workflow"),
            operation("start-activity"),
        ],
    );
}

#[tokio::test]
async fn heartbeat_details_round_trip_through_external_storage() {
    let driver = Arc::new(InMemoryDriver::default());
    let client = client_with_storage(driver.clone()).await;

    let mut starter = CoreWfStarter::new_with_overrides(
        HeartbeatDetailsWorkflow::name(),
        None,
        Some(client.clone()),
    );
    starter.sdk_config.register_activities(HeartbeatActivities);
    starter
        .sdk_config
        .register_workflow::<HeartbeatDetailsWorkflow>()
        .unwrap();
    let workflow_id = starter.get_task_queue().to_owned();
    let mut worker = starter.worker().await;

    let handle = worker
        .submit_workflow(
            HeartbeatDetailsWorkflow::run,
            (),
            WorkflowStartOptions::new(starter.get_task_queue(), workflow_id.clone()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();

    assert_eq!(
        handle.get_result(Default::default()).await.unwrap(),
        "h".repeat(10_000)
    );

    let history = starter.get_history().await;
    let last_heartbeat_details = history
        .events
        .into_iter()
        .find_map(|event| match event.attributes {
            Some(Attributes::ActivityTaskTimedOutEventAttributes(attrs)) => {
                match attrs.failure.and_then(|failure| failure.failure_info) {
                    Some(FailureInfo::TimeoutFailureInfo(info)) => info.last_heartbeat_details,
                    _ => None,
                }
            }
            _ => None,
        })
        .expect("the activity's timeout should carry its last heartbeat details");
    assert!(is_reference(&last_heartbeat_details.payloads[0]));

    let workflow_target = Some(StorageDriverTargetInfo::Workflow(
        StorageDriverWorkflowInfo::builder()
            .namespace(integ_namespace())
            .id(workflow_id)
            .run_id(handle.run_id().unwrap().to_owned())
            .workflow_type(HeartbeatDetailsWorkflow::name().to_owned())
            .build(),
    ));
    // The heartbeat details, and the workflow's result that repeats them.
    assert_same_targets(
        driver.targets.lock().unwrap().clone(),
        vec![workflow_target.clone(), workflow_target],
    );
}

#[derive(Debug, Clone, Copy)]
enum FailedTask {
    Workflow,
    Activity,
}

// The client stores the workflow's input, the workflow stores the activity's input, the
// activity stores its result and the workflow stores its own. Retrieval follows the same
// order, so a call number picks out exactly one task path.
#[rstest::rstest]
#[case::workflow_task_retrieve(None, Some(1), FailedTask::Workflow)]
#[case::workflow_task_store(Some(2), None, FailedTask::Workflow)]
#[case::activity_task_retrieve(None, Some(2), FailedTask::Activity)]
#[case::activity_task_store(Some(3), None, FailedTask::Activity)]
#[tokio::test]
async fn a_storage_failure_fails_the_task_which_is_retried(
    #[case] fail_store: Option<usize>,
    #[case] fail_retrieve: Option<usize>,
    #[case] failed_task: FailedTask,
) {
    let driver = Arc::new(FailingDriver {
        fail_store,
        fail_retrieve,
        ..Default::default()
    });
    let client = client_with_storage(driver).await;
    let (telemopts, addr, _aborter) = prom_metrics(None);
    let runtime = CoreRuntime::new_assume_tokio(get_integ_runtime_options(telemopts)).unwrap();

    let mut starter = CoreWfStarter::new_with_overrides(
        &format!("storage_failure_{failed_task:?}"),
        Some(runtime),
        Some(client.clone()),
    );
    starter
        .sdk_config
        .register_activities(LargePayloadActivities);
    starter
        .sdk_config
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap();
    let workflow_id = starter.get_task_queue().to_owned();
    let mut worker = starter.worker().await;

    let input = "f".repeat(10_000);
    let handle = worker
        .submit_workflow(
            LargePayloadWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(starter.get_task_queue(), workflow_id).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    assert_eq!(handle.get_result(Default::default()).await.unwrap(), input);

    let events = starter.get_history().await.events;
    match failed_task {
        FailedTask::Workflow => {
            let failed = events
                .iter()
                .find_map(|event| match &event.attributes {
                    Some(Attributes::WorkflowTaskFailedEventAttributes(attrs)) => Some(attrs),
                    _ => None,
                })
                .expect("the workflow task should have failed");
            assert!(
                failed
                    .failure
                    .as_ref()
                    .unwrap()
                    .message
                    .contains(INJECTED_FAILURE),
                "{failed:?}"
            );
            assert_eq!(
                failed.cause(),
                WorkflowTaskFailedCause::ExternalStorageFailure
            );
        }
        FailedTask::Activity => {
            let started = events
                .iter()
                .find_map(|event| match &event.attributes {
                    Some(Attributes::ActivityTaskStartedEventAttributes(attrs)) => Some(attrs),
                    _ => None,
                })
                .expect("the activity should have started");
            assert_eq!(started.attempt, 2, "the failed attempt should be retried");
            assert!(
                started
                    .last_failure
                    .as_ref()
                    .unwrap()
                    .message
                    .contains(INJECTED_FAILURE),
                "{started:?}"
            );
        }
    }

    let failure_metric = match failed_task {
        FailedTask::Workflow => "temporal_workflow_task_execution_failed{",
        FailedTask::Activity => "temporal_activity_execution_failed{",
    };
    let metric_line = eventually(
        || {
            let endpoint = format!("http://{addr}/metrics");
            async move {
                get_text(endpoint)
                    .await
                    .lines()
                    .find(|l| l.starts_with(failure_metric))
                    .map(ToString::to_string)
                    .ok_or("the task failure has not been counted")
            }
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(
        metric_line.contains("failure_reason=\"ExternalStorageError\""),
        "{metric_line}"
    );
}

#[tokio::test]
async fn a_reference_reaching_a_worker_without_storage_fails_the_workflow_task() {
    let client = client_with_storage(Arc::new(InMemoryDriver::default())).await;
    let worker_client = Client::new(
        get_integ_connection(None).await,
        ClientOptions::new(integ_namespace()).build(),
    )
    .unwrap();
    let task_queue = format!("storage_not_configured_{}", rand_6_chars());
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap()
        .register_activities(LargePayloadActivities)
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, worker_client, worker_options).unwrap();

    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    LargePayloadWorkflow::run,
                    "n".repeat(10_000),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone()).build(),
                )
                .await
                .unwrap();
            let failed = eventually(
                || {
                    let handle = &handle;
                    async move {
                        handle
                            .fetch_history(Default::default())
                            .into_events()
                            .await
                            .unwrap()
                            .into_iter()
                            .find_map(|event| match event.attributes {
                                Some(Attributes::WorkflowTaskFailedEventAttributes(attrs)) => {
                                    Some(attrs)
                                }
                                _ => None,
                            })
                            .ok_or("the workflow task has not failed")
                    }
                },
                Duration::from_secs(10),
            )
            .await
            .unwrap();
            assert!(
                failed
                    .failure
                    .as_ref()
                    .unwrap()
                    .message
                    .contains("TMPRL1105"),
                "{failed:?}"
            );
            assert_eq!(
                failed.cause(),
                WorkflowTaskFailedCause::ExternalStorageFailure
            );
            handle
                .terminate(WorkflowTerminateOptions::default())
                .await
                .unwrap();
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_failed_heartbeat_store_is_returned_to_the_activity() {
    let driver = Arc::new(FailingDriver {
        fail_store: Some(1),
        ..Default::default()
    });
    let client = client_with_storage(driver).await;

    let mut starter = CoreWfStarter::new_with_overrides(
        HeartbeatFailureWorkflow::name(),
        None,
        Some(client.clone()),
    );
    starter.sdk_config.register_activities(HeartbeatActivities);
    starter
        .sdk_config
        .register_workflow::<HeartbeatFailureWorkflow>()
        .unwrap();
    let workflow_id = starter.get_task_queue().to_owned();
    let mut worker = starter.worker().await;

    let handle = worker
        .submit_workflow(
            HeartbeatFailureWorkflow::run,
            (),
            WorkflowStartOptions::new(starter.get_task_queue(), workflow_id).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();

    let reported = handle.get_result(Default::default()).await.unwrap();
    assert!(reported.contains(INJECTED_FAILURE), "{reported}");
}

/// An in-memory payload cache that counts its lookups and hits.
#[derive(Default)]
struct CountingCache {
    inner: InMemoryPayloadCache,
    lookups: AtomicUsize,
    hits: AtomicUsize,
}

impl PayloadCache for CountingCache {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>> {
        Box::pin(async move {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            let found = self.inner.get(key).await?;
            if found.is_some() {
                self.hits.fetch_add(1, Ordering::SeqCst);
            }
            Ok(found)
        })
    }

    fn set<'a>(
        &'a self,
        key: &'a str,
        payload: &'a Payload,
    ) -> BoxFuture<'a, Result<bool, PayloadCacheError>> {
        self.inner.set(key, payload)
    }
}

#[rstest::rstest]
#[case::default_prefix(None)]
#[case::custom_prefix(Some("payload_cache_test_"))]
#[tokio::test]
async fn the_worker_reads_through_its_clients_payload_cache_and_replay_does_not(
    #[case] metric_prefix: Option<&str>,
) {
    let driver = Arc::new(InMemoryDriver::default());
    let cache = Arc::new(CountingCache::default());
    let storage = ExternalStorage::new(driver.clone())
        .unwrap()
        .with_payload_size_threshold(1024);
    let client = Client::new(
        get_integ_connection(None).await,
        ClientOptions::new(integ_namespace())
            .data_converter(DataConverter::default().with_external_storage(storage))
            .payload_cache(Some(cache.clone()))
            .build(),
    )
    .unwrap();
    let (mut telemopts, addr, _aborter) = prom_metrics(None);
    if let Some(metric_prefix) = metric_prefix {
        telemopts.metric_prefix = metric_prefix.to_owned();
    }
    let prefix = telemopts.metric_prefix.clone();
    let runtime = Runtime::from_current_tokio(
        RuntimeOptions::builder()
            .telemetry_options(telemopts)
            .build()
            .unwrap(),
    )
    .unwrap();
    let task_queue = format!("payload_cache_{}", rand_6_chars());
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_activities(LargePayloadActivities)
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap()
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let input = "c".repeat(10_000);
    let mut history = None;
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    LargePayloadWorkflow::run,
                    input.clone(),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone()).build(),
                )
                .await
                .unwrap();
            assert_eq!(handle.get_result(Default::default()).await.unwrap(), input);
            history = Some(
                temporalio_common::protos::temporal::api::history::v1::History {
                    events: handle
                        .fetch_history(Default::default())
                        .into_events()
                        .await
                        .unwrap(),
                },
            );
        })
        .await
        .unwrap();
    assert_eq!(
        cache.hits.load(Ordering::SeqCst),
        cache.lookups.load(Ordering::SeqCst)
    );
    assert!(cache.hits.load(Ordering::SeqCst) > 0);

    let hit_metric = format!("{prefix}payload_cache_lookup_hit{{");
    let metrics = eventually(
        || {
            let endpoint = format!("http://{addr}/metrics");
            let hit_metric = hit_metric.clone();
            async move {
                let text = get_text(endpoint).await;
                if text.lines().any(|l| l.starts_with(&hit_metric)) {
                    Ok(text)
                } else {
                    Err("no payload cache hit has been counted")
                }
            }
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let hit_line = metrics
        .lines()
        .find(|l| l.starts_with(&hit_metric) && l.contains(&format!("task_queue=\"{task_queue}\"")))
        .unwrap();
    assert!(
        metrics
            .lines()
            .any(|l| l.starts_with(&format!("{prefix}payload_cache_lookup_hit_bytes{{"))),
        "{metrics}"
    );
    assert!(
        metrics
            .lines()
            .any(|l| l.starts_with(&format!("{prefix}workflow_completed{{"))),
        "{metrics}"
    );
    if prefix != "temporal_" {
        assert!(!metrics.contains("temporal_payload_cache"), "{metrics}");
    }
    assert!(
        hit_line.contains(&format!("namespace=\"{}\"", integ_namespace())),
        "{hit_line}"
    );

    let lookups_before_replay = cache.lookups.load(Ordering::SeqCst);
    let history: WorkflowHistory = history.unwrap().into();
    WorkflowReplayer::new(
        WorkflowReplayerOptions::new()
            .data_converter(client.options().data_converter.clone())
            .register_workflow::<LargePayloadWorkflow>()
            .unwrap()
            .build(),
    )
    .unwrap()
    .replay_workflow(history)
    .await
    .unwrap();
    assert_eq!(cache.lookups.load(Ordering::SeqCst), lookups_before_replay);
}

struct ActivityClientActivities;
#[activities]
impl ActivityClientActivities {
    #[activity]
    async fn heartbeat_and_read_result(
        ctx: ActivityContext,
        workflow_id: String,
    ) -> Result<usize, ActivityError> {
        ctx.record_heartbeat("h".repeat(10_000)).await?;
        let output = ctx
            .client()
            .get_workflow_handle::<LargePayloadWorkflow>(workflow_id)
            .get_result(Default::default())
            .await?;
        Ok(output.len())
    }
}

#[workflow]
#[derive(Default)]
struct ActivityClientWorkflow;
#[workflow_methods]
impl ActivityClientWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, workflow_id: String) -> WorkflowResult<usize> {
        Ok(ctx
            .execute_activity(
                ActivityClientActivities::heartbeat_and_read_result,
                workflow_id,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
            )
            .await?)
    }
}

#[tokio::test]
async fn an_activitys_client_counts_as_a_client_and_its_heartbeats_count_as_the_worker() {
    let (telemopts, addr, _aborter) = prom_metrics(None);
    let prefix = telemopts.metric_prefix.clone();
    let mut client_telemopts = telemopts.clone();
    client_telemopts.logging = None;
    let client_meter = telemetry_init(client_telemopts)
        .unwrap()
        .get_temporal_metric_meter();
    let runtime = Runtime::from_current_tokio(
        RuntimeOptions::builder()
            .telemetry_options(telemopts)
            .build()
            .unwrap(),
    )
    .unwrap();
    let storage = ExternalStorage::new(Arc::new(InMemoryDriver::default()))
        .unwrap()
        .with_payload_size_threshold(1024);
    let client = Client::new(
        get_integ_connection(client_meter).await,
        ClientOptions::new(integ_namespace())
            .data_converter(DataConverter::default().with_external_storage(storage))
            .payload_cache(Some(Arc::new(
                InMemoryPayloadCache::builder()
                    .max_total_bytes(5_000)
                    .build(),
            )))
            .build(),
    )
    .unwrap();
    let task_queue = format!("payload_cache_{}", rand_6_chars());
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_activities(LargePayloadActivities)
        .register_activities(ActivityClientActivities)
        .register_workflow::<LargePayloadWorkflow>()
        .unwrap()
        .register_workflow::<ActivityClientWorkflow>()
        .unwrap()
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();

    let input = "c".repeat(2_000);
    let reader_id = format!("{task_queue}_reader");
    worker
        .run_until(async {
            client
                .start_workflow(
                    LargePayloadWorkflow::run,
                    input.clone(),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue.clone()).build(),
                )
                .await
                .unwrap();
            let reader = client
                .start_workflow(
                    ActivityClientWorkflow::run,
                    task_queue.clone(),
                    WorkflowStartOptions::new(task_queue.clone(), reader_id.clone()).build(),
                )
                .await
                .unwrap();
            assert_eq!(
                reader.get_result(Default::default()).await.unwrap(),
                input.len()
            );
        })
        .await
        .unwrap();

    let hit_metric = format!("{prefix}payload_cache_lookup_hit{{");
    let rejection_metric = format!("{prefix}payload_cache_rejection{{");
    let worker_tag = format!("task_queue=\"{task_queue}\"");
    let namespace_tag = format!("namespace=\"{}\"", integ_namespace());
    let metrics = eventually(
        || {
            let endpoint = format!("http://{addr}/metrics");
            let hit_metric = hit_metric.clone();
            let rejection_metric = rejection_metric.clone();
            async move {
                let text = get_text(endpoint).await;
                let has_client_hit = text
                    .lines()
                    .any(|l| l.starts_with(&hit_metric) && !l.contains("task_queue="));
                let has_rejection = text.lines().any(|l| l.starts_with(&rejection_metric));
                if has_client_hit && has_rejection {
                    Ok(text)
                } else {
                    Err("the expected payload cache metrics have not been counted")
                }
            }
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let client_hits: Vec<_> = metrics
        .lines()
        .filter(|l| l.starts_with(&hit_metric) && !l.contains("task_queue="))
        .collect();
    assert_eq!(client_hits.len(), 1, "{metrics}");
    assert!(client_hits[0].contains(&namespace_tag), "{metrics}");
    assert!(client_hits[0].ends_with(" 1"), "{metrics}");
    assert!(
        metrics
            .lines()
            .any(|l| l.starts_with(&hit_metric) && l.contains(&worker_tag)),
        "{metrics}"
    );
    let rejections: Vec<_> = metrics
        .lines()
        .filter(|l| l.starts_with(&rejection_metric))
        .collect();
    assert_eq!(rejections.len(), 1, "{metrics}");
    assert!(rejections[0].contains(&worker_tag), "{metrics}");
    assert!(rejections[0].contains(&namespace_tag), "{metrics}");
    assert!(rejections[0].contains("reason=\"declined\""), "{metrics}");
    assert!(rejections[0].ends_with(" 1"), "{metrics}");
}
