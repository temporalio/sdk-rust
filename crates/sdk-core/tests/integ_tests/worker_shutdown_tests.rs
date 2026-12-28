//! Shutdown behavior of a worker which fails to poll for tasks. See
//! <https://github.com/temporalio/sdk-rust/issues/1947>.
//!
//! Tests of activity-only workers run on a paused clock, which only advances once no task can make
//! progress. A guard timeout therefore elapses because the worker is stuck, not because the machine
//! is slow.

use crate::common::init_integ_telem;
use assert_matches::assert_matches;
use futures_util::{FutureExt, future::LocalBoxFuture};
use prost::Message;
use std::{
    future::pending,
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use temporalio_client::{
    ClientOptions, Connection, ConnectionOptions,
    callback_based::{CallbackBasedGrpcService, GrpcSuccessResponse},
};
use temporalio_common::{
    protos::{
        coresdk::{
            AsJsonPayloadExt, workflow_activation::WorkflowActivation,
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::ActivityType,
            namespace::v1::{NamespaceInfo, namespace_info::Capabilities},
            nexus,
            workflowservice::v1::{
                DescribeNamespaceResponse, PollActivityTaskQueueResponse,
                PollNexusTaskQueueResponse, PollWorkflowTaskQueueResponse,
                RespondActivityTaskCompletedResponse, RespondNexusTaskCompletedResponse,
                RespondWorkflowTaskCompletedResponse, RespondWorkflowTaskFailedResponse,
                ShutdownWorkerResponse,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    LocalActivityOptions, Worker, WorkerOptions, WorkflowContext, WorkflowResult,
    activities::{ActivityContext, ActivityError},
    error::WorkerRunError,
    interceptors::{Next, RunWorkerInput, WorkerInterceptor},
    nexus::{
        NexusContext, TemporalNexusClient, TemporalOperationError, TemporalOperationResult,
        temporal_nexus_service_handler,
    },
};
use temporalio_sdk_core::{
    CoreRuntime, PollError, PollerBehavior, RuntimeOptions, Worker as CoreWorker, WorkerConfig,
    WorkerVersioningStrategy, init_worker,
    replay::{DEFAULT_WORKFLOW_TYPE, canned_histories},
    test_help::{MocksHolder, QueueResponse, hist_to_poll_resp, mock_worker, mock_worker_client},
};
use tokio::{
    sync::Notify,
    time::{error::Elapsed, timeout},
};
use tokio_util::sync::CancellationToken;
use url::Url;

/// Must exceed every timer Core uses while shutting down.
const HANG_GUARD: Duration = Duration::from_secs(60);
const GRACE_PERIOD: Duration = Duration::from_secs(1);

/// What was observed when the polling loops returned an error, which happens before `Worker::run`
/// waits for activities and before `Worker::run_until` finalizes Core.
#[derive(Debug)]
struct LoopFailure {
    error: String,
    /// Whether the worker went through its regular shutdown, which it only gets to once all of its
    /// polling loops ended without an error of their own
    shut_down_regularly: bool,
}

struct FailureRecorder {
    shut_down_regularly: AtomicBool,
    failure: Arc<Mutex<Option<LoopFailure>>>,
}

#[async_trait::async_trait(?Send)]
impl WorkerInterceptor for FailureRecorder {
    fn run_worker<'a>(
        &'a self,
        input: RunWorkerInput<'a>,
        next: Next<'a, RunWorkerInput<'a>, LocalBoxFuture<'a, Result<(), WorkerRunError>>>,
    ) -> LocalBoxFuture<'a, Result<(), WorkerRunError>> {
        Box::pin(async move {
            let result = next.run(input).await;
            if let Err(e) = &result {
                *self.failure.lock().unwrap() = Some(LoopFailure {
                    error: e.to_string(),
                    shut_down_regularly: self.shut_down_regularly.load(Ordering::SeqCst),
                });
            }
            result
        })
    }

    fn on_shutdown(&self, _: &Worker) {
        self.shut_down_regularly.store(true, Ordering::SeqCst);
    }
}

/// Reports how it stopped waiting, so that a test can tell a delivered cancellation from its own
/// cleanup.
#[derive(Clone, Default)]
struct CancellationProbe {
    waiting: Arc<Notify>,
    release: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
}

#[activities]
impl CancellationProbe {
    #[activity]
    async fn wait_for_cancel(self: Arc<Self>, ctx: ActivityContext) -> Result<(), ActivityError> {
        tokio::select! {
            // Polling cancellation first means it is already being awaited once `waiting` fires.
            biased;
            _ = ctx.cancelled() => self.cancelled.store(true, Ordering::SeqCst),
            _ = async {
                self.waiting.notify_one();
                self.release.notified().await;
            } => {}
        }
        Ok(())
    }
}

struct TestSetup {
    worker: Worker,
    core: Arc<CoreWorker>,
    failure: Arc<Mutex<Option<LoopFailure>>>,
}

fn activity_worker(
    responses: Vec<QueueResponse<PollActivityTaskQueueResponse>>,
    probe: CancellationProbe,
) -> TestSetup {
    init_integ_telem();
    let mut client = mock_worker_client();
    client
        .expect_describe_namespace()
        .returning(|| Ok(DescribeNamespaceResponse::default()));
    client
        .expect_complete_activity_task()
        .returning(|_, _| Ok(Default::default()));

    let mut mocks = MocksHolder::from_client_with_activities(client, responses);
    mocks.worker_cfg(|cfg| {
        cfg.task_types = WorkerTaskTypes::activity_only();
        cfg.graceful_shutdown_period = Some(GRACE_PERIOD);
    });
    let core = Arc::new(mock_worker(mocks));

    let failure = Arc::new(Mutex::new(None));
    let client_options = ClientOptions::new(core.get_config().namespace.clone()).build();
    let worker_options = WorkerOptions::new(core.get_config().task_queue.clone())
        .register_activities(probe)
        .worker_interceptor(FailureRecorder {
            shut_down_regularly: AtomicBool::new(false),
            failure: failure.clone(),
        })
        .build();
    let worker = Worker::new_from_core_options(core.clone(), client_options, worker_options)
        .expect("worker options are valid");
    TestSetup {
        worker,
        core,
        failure,
    }
}

/// Core rejects a task without a token, and surfaces that as the same `PollError::TonicError` as an
/// RPC error it won't retry.
fn fatal_poll_response() -> PollActivityTaskQueueResponse {
    PollActivityTaskQueueResponse {
        activity_id: "no-task-token".to_owned(),
        ..Default::default()
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test(start_paused = true)]
async fn run_until_returns_fatal_activity_poll_error() {
    let TestSetup {
        worker,
        core,
        failure,
    } = activity_worker(
        vec![fatal_poll_response().into()],
        CancellationProbe::default(),
    );
    let core_weak = Arc::downgrade(&core);
    drop(core);

    let mut run_until = pin!(worker.run_until(pending::<()>()));
    let result = timeout(HANG_GUARD, &mut run_until).await;
    let failure = failure
        .lock()
        .unwrap()
        .take()
        .expect("the worker's polling loops should have failed");
    let error = result
        .unwrap_or_else(|_| {
            panic!(
                "run_until is stuck after its polling loops returned {failure:?}. Finalizing Core: \
                 {}",
                // `run_until` holds the only reference until it unwraps it to finalize Core
                core_weak.strong_count() == 0
            )
        })
        .expect_err("the worker should fail");
    assert_matches!(
        &error,
        WorkerRunError::Fatal { message, .. } if message == "activity polling failed"
    );
    assert_eq!(error.to_string(), failure.error);
    assert!(failure.shut_down_regularly);
}

/// `graceful_shutdown_period` promises that outstanding activities are cancelled once it elapses
/// after shutdown was initiated, which Core does itself upon a fatal activity poll error. Without
/// that option it isn't specified whether a failed worker cancels its activities.
#[rstest::rstest]
#[case::requested_shutdown(false)]
#[case::fatal_poll_error(true)]
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test(start_paused = true)]
async fn run_cancels_in_flight_activity_after_grace_period(#[case] poll_fails: bool) {
    let probe = CancellationProbe::default();
    let activity_waiting = probe.waiting.clone();
    let until_second_response = if poll_fails {
        async move { activity_waiting.notified().await }.boxed()
    } else {
        pending().boxed()
    };
    let TestSetup {
        mut worker,
        core,
        failure,
    } = activity_worker(
        vec![
            PollActivityTaskQueueResponse {
                task_token: vec![1],
                activity_id: "A1".to_owned(),
                activity_type: Some(ActivityType {
                    name: CancellationProbe::wait_for_cancel.name().to_owned(),
                }),
                ..Default::default()
            }
            .into(),
            QueueResponse {
                resp: fatal_poll_response(),
                delay_until: Some(until_second_response),
            },
        ],
        probe.clone(),
    );

    let mut run = pin!(worker.run());
    let returned = timeout(HANG_GUARD, async {
        let request_shutdown = async {
            if !poll_fails {
                probe.waiting.notified().await;
                core.initiate_shutdown();
            }
        };
        tokio::join!(&mut run, request_shutdown).0
    })
    .await;

    let returned_by_itself = returned.is_ok();
    // If the worker is stuck, find out whether Core has a cancellation that nobody polls for
    let unpolled_task = if returned_by_itself {
        None
    } else {
        timeout(HANG_GUARD, core.poll_activity_task()).await.ok()
    };

    // Finish everything before asserting, so that a failure leaves nothing blocked
    probe.release.notify_one();
    let result = match returned {
        Ok(result) => result,
        Err(_) => timeout(HANG_GUARD, run)
            .await
            .expect("run should return once its only activity finishes"),
    };
    if poll_fails {
        shut_down_while_draining(&core).await;
    }

    let failure = failure.lock().unwrap().take();
    if poll_fails {
        assert_matches!(
            &result,
            Err(WorkerRunError::Fatal { message, .. }) if message == "activity polling failed"
        );
        assert!(failure.is_some());
    } else {
        result.unwrap();
    }
    assert!(
        returned_by_itself && probe.cancelled.load(Ordering::SeqCst),
        "run returned without the test releasing the activity: {returned_by_itself}, activity was \
         cancelled: {}, polling loops returned: {failure:?}, next activity task in Core: \
         {unpolled_task:?}",
        probe.cancelled.load(Ordering::SeqCst),
    );
}

async fn shut_down_while_draining(core: &CoreWorker) {
    let drain =
        async { while !matches!(core.poll_activity_task().await, Err(PollError::ShutDown)) {} };
    timeout(HANG_GUARD, async { tokio::join!(core.shutdown(), drain) })
        .await
        .expect("Core should shut down once activity polling is drained");
}

// Failures of one polling loop while another still has work. These need Core's workflow thread,
// which runs on a clock of its own that a paused clock would outrun, so they use real time.

/// Must exceed the 5 seconds Core allows for slot permits to be released while shutting down.
const REAL_TIME_HANG_GUARD: Duration = Duration::from_secs(10);
const SHORT_GRACE_PERIOD: Duration = Duration::from_millis(100);

const ACTIVITY_POLL_FAILED: &str = "activity poll failed";
const WORKFLOW_POLL_FAILED: &str = "workflow poll failed";
const SHUTDOWN_RPC: &str = "ShutdownWorker received";
const ACTIVATION_HELD: &str = "workflow activation is being processed";
const WORKFLOW_COMPLETED: &str = "workflow completed";
const WORKFLOW_TASK_REPORTED: &str = "RespondWorkflowTaskCompleted received";

/// What `CancellationProbe` runs as
#[derive(Clone, Copy, Debug, PartialEq)]
enum ActivityKind {
    Remote,
    /// Finishes after shutdown was initiated, as Core doesn't cancel these
    Local,
}

#[workflow]
#[derive(Default)]
struct LocalActivityWf;

#[workflow_methods]
impl LocalActivityWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.execute_local_activity(
            CancellationProbe::wait_for_cancel,
            (),
            LocalActivityOptions::default(),
        )
        .await?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum MixedScenario {
    RequestedShutdown,
    /// The activity loop itself stays healthy
    WorkflowPollFails,
    /// The workflow poll fails only once the activity poll error has shut down the whole worker.
    /// Without any workflow to finish, Core has stopped reporting workflow poll errors by then.
    ActivityThenWorkflowPollFails,
    /// Processing a workflow activation makes Core report the second error too
    ActivityThenWorkflowPollFailsWhileBusy,
    /// The activity poll fails while an activation is being processed, and the eviction that follows
    /// is rejected
    ActivityPollFailsThenEvictionRejected,
}

impl MixedScenario {
    fn fails_activity_poll(self) -> bool {
        self.fails_workflow_poll_second() || self == Self::ActivityPollFailsThenEvictionRejected
    }

    fn fails_workflow_poll_second(self) -> bool {
        matches!(
            self,
            Self::ActivityThenWorkflowPollFails | Self::ActivityThenWorkflowPollFailsWhileBusy
        )
    }

    fn assert_result(self, result: &Result<(), WorkerRunError>) {
        let expected = match self {
            Self::RequestedShutdown => return assert_matches!(result, Ok(())),
            Self::WorkflowPollFails => "workflow polling failed",
            Self::ActivityThenWorkflowPollFails
            | Self::ActivityThenWorkflowPollFailsWhileBusy
            | Self::ActivityPollFailsThenEvictionRejected => "activity polling failed",
        };
        assert_matches!(
            result,
            Err(WorkerRunError::Fatal { message, .. }) if message == expected
        );
    }

    fn is_busy(self) -> bool {
        matches!(
            self,
            Self::ActivityThenWorkflowPollFailsWhileBusy
                | Self::ActivityPollFailsThenEvictionRejected
        )
    }
}

#[derive(Clone, Default)]
struct EventLog(Arc<Mutex<Vec<String>>>);

impl EventLog {
    fn push(&self, event: impl Into<String>) {
        self.0.lock().unwrap().push(event.into());
    }

    fn snapshot(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    /// Fails if the scenario didn't happen as intended, whatever the worker made of it.
    fn assert_scenario(&self, scenario: MixedScenario) {
        let events = self.snapshot();
        assert!(
            !events.iter().any(|e| e.starts_with("unexpected RPC")),
            "{events:?}"
        );
        let server_events: Vec<_> = events
            .iter()
            .map(String::as_str)
            .filter(|e| {
                [
                    ACTIVITY_POLL_FAILED,
                    WORKFLOW_POLL_FAILED,
                    SHUTDOWN_RPC,
                    ACTIVATION_HELD,
                ]
                .contains(e)
            })
            .collect();
        let expected: &[_] = match scenario {
            MixedScenario::RequestedShutdown => &[SHUTDOWN_RPC],
            MixedScenario::WorkflowPollFails => &[WORKFLOW_POLL_FAILED, SHUTDOWN_RPC],
            MixedScenario::ActivityThenWorkflowPollFails => {
                &[ACTIVITY_POLL_FAILED, SHUTDOWN_RPC, WORKFLOW_POLL_FAILED]
            }
            MixedScenario::ActivityThenWorkflowPollFailsWhileBusy => &[
                ACTIVATION_HELD,
                ACTIVITY_POLL_FAILED,
                SHUTDOWN_RPC,
                WORKFLOW_POLL_FAILED,
            ],
            MixedScenario::ActivityPollFailsThenEvictionRejected => {
                &[ACTIVATION_HELD, ACTIVITY_POLL_FAILED, SHUTDOWN_RPC]
            }
        };
        assert_eq!(server_events, expected);
    }
}

#[derive(Clone, Default)]
struct MixedInterceptor {
    events: EventLog,
    /// Taken by the first activation, whose completion then waits to be released
    holds_completion: Arc<AtomicBool>,
    held_run_id: Arc<Mutex<Option<String>>>,
    completion_held: Arc<Notify>,
    release_completion: Arc<Notify>,
    rejects_evictions: Arc<AtomicBool>,
    eviction_rejected: Arc<Notify>,
}

#[async_trait::async_trait(?Send)]
impl WorkerInterceptor for MixedInterceptor {
    fn run_worker<'a>(
        &'a self,
        input: RunWorkerInput<'a>,
        next: Next<'a, RunWorkerInput<'a>, LocalBoxFuture<'a, Result<(), WorkerRunError>>>,
    ) -> LocalBoxFuture<'a, Result<(), WorkerRunError>> {
        Box::pin(async move {
            let result = next.run(input).await;
            self.events
                .push(format!("polling loops returned {result:?}"));
            result
        })
    }

    async fn on_workflow_activation_completion(&self, completion: &WorkflowActivationCompletion) {
        if completion.has_complete_workflow_execution() {
            self.events.push(WORKFLOW_COMPLETED);
        }
        if self.holds_completion.swap(false, Ordering::SeqCst) {
            *self.held_run_id.lock().unwrap() = Some(completion.run_id.clone());
            self.events.push(ACTIVATION_HELD);
            self.completion_held.notify_one();
            self.release_completion.notified().await;
        }
    }

    async fn on_workflow_activation(
        &self,
        activation: &WorkflowActivation,
    ) -> Result<(), anyhow::Error> {
        if activation.is_only_eviction() && self.rejects_evictions.load(Ordering::SeqCst) {
            self.eviction_rejected.notify_one();
            anyhow::bail!(REJECTED_EVICTION);
        }
        Ok(())
    }
}

/// Answers the worker's RPCs, holding polls open until shutdown like a server which supports
/// completing them then. Core only waits for polls which are still open with such a server, which is
/// what lets one fail after shutdown was initiated.
struct FakeServer {
    scenario: MixedScenario,
    activity_kind: ActivityKind,
    probe: CancellationProbe,
    interceptor: MixedInterceptor,
    activity_polls: AtomicUsize,
    workflow_polls: AtomicUsize,
    workflow_poll_open: Notify,
    shutdown: CancellationToken,
}

impl FakeServer {
    async fn respond(&self, rpc: &str) -> Result<Vec<u8>, tonic::Status> {
        Ok(match rpc {
            "DescribeNamespace" => describe_namespace(true).encode_to_vec(),
            "PollActivityTaskQueue" => {
                let has_task = self.activity_kind == ActivityKind::Remote;
                let poll = self.activity_polls.fetch_add(1, Ordering::SeqCst);
                if has_task && poll == 0 {
                    return Ok(probe_activity_task().encode_to_vec());
                }
                if poll == usize::from(has_task) && self.scenario.fails_activity_poll() {
                    self.probe.waiting.notified().await;
                    if self.scenario.is_busy() {
                        self.interceptor.completion_held.notified().await;
                    }
                    self.workflow_poll_open.notified().await;
                    return Err(self.fatal_poll_error(ACTIVITY_POLL_FAILED));
                }
                self.shutdown.cancelled().await;
                PollActivityTaskQueueResponse::default().encode_to_vec()
            }
            "PollWorkflowTaskQueue" => {
                let poll = self.workflow_polls.fetch_add(1, Ordering::SeqCst);
                let has_task = self.scenario.is_busy() || self.activity_kind == ActivityKind::Local;
                if has_task && poll == 0 {
                    return Ok(workflow_task().encode_to_vec());
                }
                let fails = poll == usize::from(has_task);
                self.workflow_poll_open.notify_one();
                if fails && self.scenario == MixedScenario::WorkflowPollFails {
                    self.probe.waiting.notified().await;
                    return Err(self.fatal_poll_error(WORKFLOW_POLL_FAILED));
                }
                self.shutdown.cancelled().await;
                if fails && self.scenario.fails_workflow_poll_second() {
                    return Err(self.fatal_poll_error(WORKFLOW_POLL_FAILED));
                }
                PollWorkflowTaskQueueResponse::default().encode_to_vec()
            }
            "RespondActivityTaskCompleted" => {
                // By now the second error had the whole grace period to disrupt the cancellation
                self.interceptor.release_completion.notify_one();
                RespondActivityTaskCompletedResponse::default().encode_to_vec()
            }
            "RespondWorkflowTaskCompleted" => {
                self.interceptor.events.push(WORKFLOW_TASK_REPORTED);
                RespondWorkflowTaskCompletedResponse::default().encode_to_vec()
            }
            "RespondWorkflowTaskFailed" => {
                RespondWorkflowTaskFailedResponse::default().encode_to_vec()
            }
            "ShutdownWorker" => {
                self.interceptor.events.push(SHUTDOWN_RPC);
                self.shutdown.cancel();
                if self.activity_kind == ActivityKind::Local {
                    self.probe.release.notify_one();
                }
                if self.scenario == MixedScenario::ActivityPollFailsThenEvictionRejected {
                    self.interceptor.release_completion.notify_one();
                }
                ShutdownWorkerResponse::default().encode_to_vec()
            }
            rpc => {
                self.interceptor
                    .events
                    .push(format!("unexpected RPC {rpc}"));
                return Err(tonic::Status::unimplemented("unexpected RPC"));
            }
        })
    }

    fn fatal_poll_error(&self, event: &str) -> tonic::Status {
        self.interceptor.events.push(event);
        message_too_large()
    }
}

/// Of the errors a poll can fail with, the client retries all but this one for a minute.
fn message_too_large() -> tonic::Status {
    tonic::Status::resource_exhausted("grpc: received message larger than max")
}

fn describe_namespace(graceful: bool) -> DescribeNamespaceResponse {
    DescribeNamespaceResponse {
        namespace_info: Some(NamespaceInfo {
            capabilities: Some(Capabilities {
                worker_poll_complete_on_shutdown: graceful,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Processing this just fails the task unless [`LocalActivityWf`] is registered.
fn workflow_task() -> PollWorkflowTaskQueueResponse {
    hist_to_poll_resp(&canned_histories::single_timer("1"), "wf", 1.into()).resp
}

fn probe_activity_task() -> PollActivityTaskQueueResponse {
    PollActivityTaskQueueResponse {
        task_token: vec![1],
        activity_id: "A1".to_owned(),
        activity_type: Some(ActivityType {
            name: CancellationProbe::wait_for_cancel.name().to_owned(),
        }),
        ..Default::default()
    }
}

struct MixedSetup {
    worker: Worker,
    core: Arc<CoreWorker>,
    probe: CancellationProbe,
    interceptor: MixedInterceptor,
}

/// Core's real pollers and client on top of `respond`, which gets the name of each RPC.
async fn fake_connection<F>(respond: impl Fn(String) -> F + Send + Sync + 'static) -> Connection
where
    F: Future<Output = Result<Vec<u8>, tonic::Status>> + Send + 'static,
{
    Connection::connect(
        ConnectionOptions::new(Url::parse("http://localhost:7233").unwrap())
            .identity("fake-server-worker")
            .skip_get_system_info(true)
            .service_override(CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let response = respond(request.rpc);
                    Box::pin(async move {
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto: response.await?,
                        })
                    })
                }),
            })
            .dns_load_balancing(None)
            .build(),
    )
    .await
    .unwrap()
}

fn fake_server_runtime() -> CoreRuntime {
    CoreRuntime::new_assume_tokio(
        RuntimeOptions::builder()
            .heartbeat_interval(None)
            .build()
            .unwrap(),
    )
    .unwrap()
}

/// Polls for one task of each type at a time.
fn fake_worker_config(task_types: WorkerTaskTypes, grace_period: Option<Duration>) -> WorkerConfig {
    WorkerConfig::builder()
        .namespace("default")
        .task_queue("fake-server-worker")
        .task_types(task_types)
        .versioning_strategy(WorkerVersioningStrategy::None {
            build_id: "test".to_owned(),
        })
        .workflow_task_poller_behavior(PollerBehavior::SimpleMaximum(1))
        .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(1))
        .nexus_task_poller_behavior(PollerBehavior::SimpleMaximum(1))
        .maybe_graceful_shutdown_period(grace_period)
        .build()
        .unwrap()
}

async fn mixed_worker(scenario: MixedScenario, activity_kind: ActivityKind) -> MixedSetup {
    init_integ_telem();
    let probe = CancellationProbe::default();
    let interceptor = MixedInterceptor::default();
    interceptor
        .holds_completion
        .store(scenario.is_busy(), Ordering::SeqCst);
    interceptor.rejects_evictions.store(
        scenario == MixedScenario::ActivityPollFailsThenEvictionRejected,
        Ordering::SeqCst,
    );
    let server = Arc::new(FakeServer {
        scenario,
        activity_kind,
        probe: probe.clone(),
        interceptor: interceptor.clone(),
        activity_polls: AtomicUsize::new(0),
        workflow_polls: AtomicUsize::new(0),
        workflow_poll_open: Notify::new(),
        shutdown: CancellationToken::new(),
    });
    let connection = fake_connection(move |rpc| {
        let server = server.clone();
        async move { server.respond(&rpc).await }
    })
    .await;
    let config = fake_worker_config(
        WorkerTaskTypes {
            enable_nexus: false,
            ..WorkerTaskTypes::all()
        },
        Some(SHORT_GRACE_PERIOD),
    );
    let client_options = ClientOptions::new(config.namespace.clone()).build();
    let mut worker_options = WorkerOptions::new(config.task_queue.clone())
        .register_activities(probe.clone())
        .worker_interceptor(interceptor.clone())
        .build();
    if activity_kind == ActivityKind::Local {
        worker_options
            .register_workflow::<LocalActivityWf>()
            .unwrap();
    }
    let core = Arc::new(init_worker(&fake_server_runtime(), config, connection).unwrap());
    let worker = Worker::new_from_core_options(core.clone(), client_options, worker_options)
        .expect("worker options are valid");
    MixedSetup {
        worker,
        core,
        probe,
        interceptor,
    }
}

async fn drain_activity_polls(core: &CoreWorker) {
    while !matches!(core.poll_activity_task().await, Err(PollError::ShutDown)) {}
}

/// Completes activations without doing anything, which is enough for Core to be done with them.
async fn drain_workflow_polls(core: &CoreWorker) {
    loop {
        match core.poll_workflow_activation().await {
            Ok(activation) => complete_activation(core, activation.run_id).await,
            Err(PollError::ShutDown) => break,
            Err(_) => {}
        }
    }
}

async fn complete_activation(core: &CoreWorker, run_id: String) {
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(run_id))
        .await
        .unwrap();
}

/// Finishes everything a stuck worker left behind, since that would block the end of the test too.
async fn finish_mixed_run(
    returned: Result<Result<(), WorkerRunError>, Elapsed>,
    run: impl Future<Output = Result<(), WorkerRunError>>,
    core: &CoreWorker,
    probe: &CancellationProbe,
    interceptor: &MixedInterceptor,
) -> Result<(), WorkerRunError> {
    probe.release.notify_one();
    if let Ok(result) = returned {
        return result;
    }
    let result = timeout(REAL_TIME_HANG_GUARD, run)
        .await
        .expect("run should return once its only activity finishes");
    timeout(REAL_TIME_HANG_GUARD, async {
        let held_run_id = interceptor.held_run_id.lock().unwrap().take();
        if let Some(run_id) = held_run_id {
            complete_activation(core, run_id).await;
        }
        tokio::join!(
            core.shutdown(),
            drain_activity_polls(core),
            drain_workflow_polls(core)
        )
    })
    .await
    .expect("Core should shut down once all polling is drained");
    result
}

/// As in [`run_cancels_in_flight_activity_after_grace_period`], but another loop's error must not
/// take away the polls that deliver the cancellation.
#[rstest::rstest]
#[case::requested_shutdown(MixedScenario::RequestedShutdown)]
#[case::workflow_poll_fails(MixedScenario::WorkflowPollFails)]
#[case::activity_then_workflow_poll_fails(MixedScenario::ActivityThenWorkflowPollFails)]
#[case::activity_then_workflow_poll_fails_while_busy(
    MixedScenario::ActivityThenWorkflowPollFailsWhileBusy
)]
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn mixed_worker_run_cancels_in_flight_activity(#[case] scenario: MixedScenario) {
    let MixedSetup {
        mut worker,
        core,
        probe,
        interceptor,
    } = mixed_worker(scenario, ActivityKind::Remote).await;

    let mut run = pin!(worker.run());
    let returned = timeout(REAL_TIME_HANG_GUARD, async {
        let request_shutdown = async {
            if scenario == MixedScenario::RequestedShutdown {
                probe.waiting.notified().await;
                core.initiate_shutdown();
            }
        };
        tokio::join!(&mut run, request_shutdown).0
    })
    .await;

    let returned_by_itself = returned.is_ok();
    // If the worker is stuck, find out what Core has that nobody polls for
    let (unpolled_activity_task, unpolled_activation) = if returned_by_itself {
        (None, None)
    } else {
        (
            timeout(REAL_TIME_HANG_GUARD, core.poll_activity_task())
                .await
                .ok(),
            timeout(REAL_TIME_HANG_GUARD, core.poll_workflow_activation())
                .await
                .ok(),
        )
    };

    let result = finish_mixed_run(returned, run, &core, &probe, &interceptor).await;

    interceptor.events.assert_scenario(scenario);
    scenario.assert_result(&result);
    assert!(
        returned_by_itself && probe.cancelled.load(Ordering::SeqCst),
        "run returned without the test releasing the activity: {returned_by_itself}, activity was \
         cancelled: {}, next activity task in Core: {unpolled_activity_task:?}, next workflow \
         activation in Core: {unpolled_activation:?}, events: {:#?}",
        probe.cancelled.load(Ordering::SeqCst),
        interceptor.events.snapshot(),
    );
}

/// A local activity's result only reaches the server if its workflow still gets it, and finishes
/// the workflow task, while the worker shuts down.
#[rstest::rstest]
#[case::requested_shutdown(MixedScenario::RequestedShutdown)]
#[case::workflow_poll_fails(MixedScenario::WorkflowPollFails)]
#[case::activity_then_workflow_poll_fails(MixedScenario::ActivityThenWorkflowPollFails)]
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn mixed_worker_run_reports_in_flight_local_activity(#[case] scenario: MixedScenario) {
    let MixedSetup {
        mut worker,
        core,
        probe,
        interceptor,
    } = mixed_worker(scenario, ActivityKind::Local).await;

    let mut run = pin!(worker.run());
    let returned = timeout(REAL_TIME_HANG_GUARD, async {
        let request_shutdown = async {
            if scenario == MixedScenario::RequestedShutdown {
                probe.waiting.notified().await;
                core.initiate_shutdown();
            }
        };
        tokio::join!(&mut run, request_shutdown).0
    })
    .await;
    let returned_by_itself = returned.is_ok();
    let events = interceptor.events.snapshot();
    let result = finish_mixed_run(returned, run, &core, &probe, &interceptor).await;

    interceptor.events.assert_scenario(scenario);
    scenario.assert_result(&result);
    assert!(
        returned_by_itself
            && [WORKFLOW_COMPLETED, WORKFLOW_TASK_REPORTED]
                .iter()
                .all(|e| events.iter().any(|h| h == e)),
        "run returned by itself: {returned_by_itself}, events until then: {events:#?}"
    );
}

#[rstest::rstest]
#[case::requested_shutdown(MixedScenario::RequestedShutdown)]
#[case::workflow_poll_fails(MixedScenario::WorkflowPollFails)]
#[case::activity_then_workflow_poll_fails(MixedScenario::ActivityThenWorkflowPollFails)]
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn mixed_worker_run_until_returns(#[case] scenario: MixedScenario) {
    let MixedSetup {
        worker,
        core,
        probe,
        interceptor,
    } = mixed_worker(scenario, ActivityKind::Remote).await;
    let core_weak = Arc::downgrade(&core);
    drop(core);

    let activity_waiting = probe.waiting.clone();
    let shutdown = async move {
        if scenario == MixedScenario::RequestedShutdown {
            activity_waiting.notified().await;
        } else {
            pending::<()>().await;
        }
    };
    let mut run_until = Box::pin(worker.run_until(shutdown));
    let returned = timeout(REAL_TIME_HANG_GUARD, &mut run_until).await;
    let returned_by_itself = returned.is_ok();
    // `run_until` holds the only reference until it unwraps it to finalize Core
    let finalizing_with_activity = core_weak.strong_count() == 0;
    let returned = match returned {
        Ok(result) => Ok(result),
        Err(_) => {
            probe.release.notify_one();
            timeout(REAL_TIME_HANG_GUARD, &mut run_until).await
        }
    };
    let finalizing = core_weak.strong_count() == 0;
    drop(run_until);

    interceptor.events.assert_scenario(scenario);
    if let Ok(result) = &returned {
        scenario.assert_result(result);
    }
    assert!(
        returned_by_itself,
        "run_until is stuck. Finalizing Core: {finalizing_with_activity}. Once the test released \
         the activity, it returned: {}, finalizing Core: {finalizing}, events: {:#?}",
        returned.is_ok(),
        interceptor.events.snapshot(),
    );
}

const REJECTED_EVICTION: &str = "eviction rejected by the test";

async fn shut_down_after_rejected_eviction(core: &CoreWorker, interceptor: &MixedInterceptor) {
    let evicted_run_id = interceptor.held_run_id.lock().unwrap().take().unwrap();
    timeout(REAL_TIME_HANG_GUARD, async {
        complete_activation(core, evicted_run_id).await;
        tokio::join!(
            core.shutdown(),
            drain_activity_polls(core),
            drain_workflow_polls(core)
        )
    })
    .await
    .expect("Core should shut down once all polling is drained");
}

/// Another error while the loops drain Core is often a mere consequence of what shut down the
/// worker, so it must not hide that.
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn run_returns_poll_error_despite_later_error() {
    let scenario = MixedScenario::ActivityPollFailsThenEvictionRejected;
    let MixedSetup {
        mut worker,
        core,
        probe,
        interceptor,
    } = mixed_worker(scenario, ActivityKind::Remote).await;

    let result = timeout(REAL_TIME_HANG_GUARD, async {
        let finish_activity = async {
            interceptor.eviction_rejected.notified().await;
            probe.release.notify_one();
        };
        tokio::join!(worker.run(), finish_activity).0
    })
    .await
    .expect("run should return once its only activity finishes");
    shut_down_after_rejected_eviction(&core, &interceptor).await;

    interceptor.events.assert_scenario(scenario);
    scenario.assert_result(&result);
}

// Failures of a worker that serves Nexus operations. Without workflows, these can use a paused
// clock.

const NEXUS_POLL_FAILED: &str = "Nexus poll failed";
const HANDLER_FINISHED: &str = "Nexus handler finished";
const HANDLER_CANCELLED: &str = "Nexus handler was cancelled";
const HANDLER_ABORTED: &str = "Nexus handler was dropped without being cancelled";
const NEXUS_RESULT_REPORTED: &str = "RespondNexusTaskCompleted received";

#[derive(Clone, Copy, Debug, PartialEq)]
enum NexusScenario {
    RequestedShutdown,
    NexusPollFails,
    /// The Nexus loop itself stays healthy
    ActivityPollFails,
}

/// What the worker is still doing when it fails or is asked to shut down
#[derive(Clone, Copy, Debug, PartialEq)]
enum InFlight {
    Nothing,
    Activity,
    /// Only stops once it is cancelled
    NexusHandler,
    /// Finishes after shutdown was initiated, but before the grace period is over
    FinishingNexusHandler,
}

#[nexus_rpc::service(name = "probe-service")]
trait ProbeService {
    #[operation(name = "wait")]
    fn wait(input: String) -> String;
}

struct ProbeHandlers {
    probe: CancellationProbe,
    events: EventLog,
    ended: Arc<Notify>,
}

/// A cancelled handler is dropped, so only its context tells that apart from the worker abandoning
/// it.
struct HandlerOutcome {
    events: EventLog,
    ended: Arc<Notify>,
    cancellation: CancellationToken,
    finished: bool,
}

impl Drop for HandlerOutcome {
    fn drop(&mut self) {
        self.events.push(if self.finished {
            HANDLER_FINISHED
        } else if self.cancellation.is_cancelled() {
            HANDLER_CANCELLED
        } else {
            HANDLER_ABORTED
        });
        self.ended.notify_one();
    }
}

#[temporal_nexus_service_handler(service = ProbeService)]
impl ProbeHandlers {
    #[temporal_operation]
    async fn wait(
        &self,
        ctx: NexusContext,
        _client: TemporalNexusClient,
        input: String,
    ) -> Result<TemporalOperationResult<String>, TemporalOperationError> {
        let mut outcome = HandlerOutcome {
            events: self.events.clone(),
            ended: self.ended.clone(),
            cancellation: ctx.info().cancellation_token.clone(),
            finished: false,
        };
        self.probe.waiting.notify_one();
        self.probe.release.notified().await;
        outcome.finished = true;
        Ok(TemporalOperationResult::Sync(input))
    }
}

struct NexusServer {
    scenario: NexusScenario,
    in_flight: InFlight,
    probe: CancellationProbe,
    events: EventLog,
    activity_polls: AtomicUsize,
    nexus_polls: AtomicUsize,
    shutdown: CancellationToken,
}

impl NexusServer {
    /// Delivers the only task first, then fails or stays open until shutdown.
    async fn poll<T: Message + Default>(
        &self,
        polls: &AtomicUsize,
        task: Option<T>,
        failure: Option<&str>,
    ) -> Result<Vec<u8>, tonic::Status> {
        let has_task = task.is_some();
        let poll = polls.fetch_add(1, Ordering::SeqCst);
        if let Some(task) = task
            && poll == 0
        {
            return Ok(task.encode_to_vec());
        }
        if let Some(failure) = failure
            && poll == usize::from(has_task)
        {
            if self.in_flight != InFlight::Nothing {
                self.probe.waiting.notified().await;
            }
            self.events.push(failure);
            return Err(message_too_large());
        }
        self.shutdown.cancelled().await;
        Ok(T::default().encode_to_vec())
    }

    async fn respond(&self, rpc: &str) -> Result<Vec<u8>, tonic::Status> {
        Ok(match rpc {
            "DescribeNamespace" => describe_namespace(true).encode_to_vec(),
            "PollActivityTaskQueue" => {
                return self
                    .poll(
                        &self.activity_polls,
                        (self.in_flight == InFlight::Activity).then(probe_activity_task),
                        (self.scenario == NexusScenario::ActivityPollFails)
                            .then_some(ACTIVITY_POLL_FAILED),
                    )
                    .await;
            }
            "PollNexusTaskQueue" => {
                return self
                    .poll(
                        &self.nexus_polls,
                        matches!(
                            self.in_flight,
                            InFlight::NexusHandler | InFlight::FinishingNexusHandler
                        )
                        .then(probe_nexus_task),
                        (self.scenario == NexusScenario::NexusPollFails)
                            .then_some(NEXUS_POLL_FAILED),
                    )
                    .await;
            }
            "RespondActivityTaskCompleted" => {
                RespondActivityTaskCompletedResponse::default().encode_to_vec()
            }
            "RespondNexusTaskCompleted" => {
                self.events.push(NEXUS_RESULT_REPORTED);
                RespondNexusTaskCompletedResponse::default().encode_to_vec()
            }
            "ShutdownWorker" => {
                self.events.push(SHUTDOWN_RPC);
                self.shutdown.cancel();
                if self.in_flight == InFlight::FinishingNexusHandler {
                    self.probe.release.notify_one();
                }
                ShutdownWorkerResponse::default().encode_to_vec()
            }
            rpc => {
                self.events.push(format!("unexpected RPC {rpc}"));
                return Err(tonic::Status::unimplemented("unexpected RPC"));
            }
        })
    }
}

fn probe_nexus_task() -> PollNexusTaskQueueResponse {
    PollNexusTaskQueueResponse {
        task_token: vec![2],
        request: Some(nexus::v1::Request {
            variant: Some(nexus::v1::request::Variant::StartOperation(
                nexus::v1::StartOperationRequest {
                    service: "probe-service".to_owned(),
                    operation: "wait".to_owned(),
                    request_id: "N1".to_owned(),
                    payload: Some("input".as_json_payload().unwrap()),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct NexusSetup {
    worker: Worker,
    core: Arc<CoreWorker>,
    probe: CancellationProbe,
    events: EventLog,
    handler_ended: Arc<Notify>,
}

async fn nexus_worker(scenario: NexusScenario, in_flight: InFlight) -> NexusSetup {
    init_integ_telem();
    let probe = CancellationProbe::default();
    let interceptor = MixedInterceptor::default();
    let events = interceptor.events.clone();
    let server = Arc::new(NexusServer {
        scenario,
        in_flight,
        probe: probe.clone(),
        events: events.clone(),
        activity_polls: AtomicUsize::new(0),
        nexus_polls: AtomicUsize::new(0),
        shutdown: CancellationToken::new(),
    });
    let connection = fake_connection(move |rpc| {
        let server = server.clone();
        async move { server.respond(&rpc).await }
    })
    .await;
    // Leaving activities out where they have no part shows that Nexus alone is enough to get stuck
    let has_activities =
        in_flight == InFlight::Activity || scenario == NexusScenario::ActivityPollFails;
    let config = fake_worker_config(
        WorkerTaskTypes {
            enable_remote_activities: has_activities,
            ..WorkerTaskTypes::nexus_only()
        },
        Some(GRACE_PERIOD),
    );
    let client_options = ClientOptions::new(config.namespace.clone()).build();
    let mut worker_options =
        WorkerOptions::new(config.task_queue.clone()).worker_interceptor(interceptor);
    if has_activities {
        worker_options = worker_options.register_activities(probe.clone());
    }
    let handler_ended = Arc::new(Notify::new());
    let worker_options = worker_options
        .register_nexus_service(ProbeHandlers {
            probe: probe.clone(),
            events: events.clone(),
            ended: handler_ended.clone(),
        })
        .unwrap()
        .build();
    let core = Arc::new(init_worker(&fake_server_runtime(), config, connection).unwrap());
    let worker = Worker::new_from_core_options(core.clone(), client_options, worker_options)
        .expect("worker options are valid");
    NexusSetup {
        worker,
        core,
        probe,
        events,
        handler_ended,
    }
}

impl NexusScenario {
    fn matches_result(self, result: &Result<(), WorkerRunError>) -> bool {
        let expected = match self {
            Self::RequestedShutdown => return result.is_ok(),
            Self::NexusPollFails => "Nexus polling failed",
            Self::ActivityPollFails => "activity polling failed",
        };
        matches!(result, Err(WorkerRunError::Fatal { message, .. }) if message == expected)
    }

    /// Fails if the scenario didn't happen as intended, whatever the worker made of it.
    fn assert_happened(self, events: &[String]) {
        assert!(
            !events.iter().any(|e| e.starts_with("unexpected RPC")),
            "{events:?}"
        );
        let failures: Vec<_> = events
            .iter()
            .map(String::as_str)
            .filter(|e| [ACTIVITY_POLL_FAILED, NEXUS_POLL_FAILED].contains(e))
            .collect();
        let expected: &[_] = match self {
            Self::RequestedShutdown => &[],
            Self::NexusPollFails => &[NEXUS_POLL_FAILED],
            Self::ActivityPollFails => &[ACTIVITY_POLL_FAILED],
        };
        assert_eq!(failures, expected);
    }
}

async fn drain_nexus_polls(core: &CoreWorker) {
    while !matches!(core.poll_nexus_task().await, Err(PollError::ShutDown)) {}
}

/// Also checks that Core's shutdown has nothing left to wait for once `run` returned.
#[rstest::rstest]
#[case::requested_shutdown(NexusScenario::RequestedShutdown)]
#[case::nexus_poll_fails(NexusScenario::NexusPollFails)]
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test(start_paused = true)]
async fn nexus_worker_run_cancels_in_flight_activity(#[case] scenario: NexusScenario) {
    let NexusSetup {
        mut worker,
        core,
        probe,
        events,
        ..
    } = nexus_worker(scenario, InFlight::Activity).await;

    let mut run = pin!(worker.run());
    let returned = timeout(HANG_GUARD, async {
        let request_shutdown = async {
            if scenario == NexusScenario::RequestedShutdown {
                probe.waiting.notified().await;
                core.initiate_shutdown();
            }
        };
        tokio::join!(&mut run, request_shutdown).0
    })
    .await;
    let returned_by_itself = returned.is_ok();
    let events_when_returned = events.snapshot();

    // Finish everything before asserting, so that a failure leaves nothing blocked
    probe.release.notify_one();
    let result = match returned {
        Ok(result) => result,
        Err(_) => timeout(HANG_GUARD, run)
            .await
            .expect("run should return once its only activity finishes"),
    };
    let mut shutdown = pin!(core.shutdown());
    let core_was_drained = timeout(HANG_GUARD, &mut shutdown).await.is_ok();
    if !core_was_drained {
        timeout(HANG_GUARD, async {
            tokio::join!(
                shutdown,
                drain_activity_polls(&core),
                drain_nexus_polls(&core)
            )
        })
        .await
        .expect("Core should shut down once all polling is drained");
    }

    scenario.assert_happened(&events_when_returned);
    assert!(scenario.matches_result(&result), "{result:?}");
    let cancelled = probe.cancelled.load(Ordering::SeqCst);
    assert!(
        returned_by_itself && cancelled && core_was_drained,
        "run returned without the test releasing the activity: {returned_by_itself}, activity was \
         cancelled: {cancelled}, Core was drained: {core_was_drained}, events before the test \
         stepped in: {events_when_returned:#?}"
    );
}

/// Besides getting stuck, `run_until` must not replace the error with one about references to Core
/// that abandoned Nexus handlers still hold.
#[rstest::rstest]
#[case::idle_nexus_poll_fails(NexusScenario::NexusPollFails, InFlight::Nothing)]
#[case::activity_requested_shutdown(NexusScenario::RequestedShutdown, InFlight::Activity)]
#[case::activity_nexus_poll_fails(NexusScenario::NexusPollFails, InFlight::Activity)]
#[case::handler_requested_shutdown(NexusScenario::RequestedShutdown, InFlight::NexusHandler)]
#[case::handler_nexus_poll_fails(NexusScenario::NexusPollFails, InFlight::NexusHandler)]
#[case::handler_activity_poll_fails(NexusScenario::ActivityPollFails, InFlight::NexusHandler)]
#[case::finishing_handler_requested_shutdown(
    NexusScenario::RequestedShutdown,
    InFlight::FinishingNexusHandler
)]
#[case::finishing_handler_nexus_poll_fails(
    NexusScenario::NexusPollFails,
    InFlight::FinishingNexusHandler
)]
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test(start_paused = true)]
async fn nexus_worker_run_until_returns(
    #[case] scenario: NexusScenario,
    #[case] in_flight: InFlight,
) {
    let NexusSetup {
        worker,
        core,
        probe,
        events,
        handler_ended,
    } = nexus_worker(scenario, in_flight).await;
    let core_weak = Arc::downgrade(&core);
    drop(core);

    let in_flight_started = probe.waiting.clone();
    let shutdown = async move {
        if scenario == NexusScenario::RequestedShutdown {
            in_flight_started.notified().await;
        } else {
            pending::<()>().await;
        }
    };
    let mut run_until = Box::pin(worker.run_until(shutdown));
    let returned = timeout(HANG_GUARD, &mut run_until).await;
    // `run_until` holds the only reference until it unwraps it to finalize Core
    let finalizing = core_weak.strong_count() == 0;
    drop(run_until);
    let had_handler = matches!(
        in_flight,
        InFlight::NexusHandler | InFlight::FinishingNexusHandler
    );
    if had_handler {
        timeout(HANG_GUARD, handler_ended.notified())
            .await
            .expect("the handler should have ended along with the worker");
    }
    probe.release.notify_one();

    let events = events.snapshot();
    scenario.assert_happened(&events);
    let result = returned.unwrap_or_else(|_| {
        panic!("run_until is stuck. Finalizing Core: {finalizing}, events: {events:#?}")
    });
    let expected_events: &[&str] = match in_flight {
        InFlight::Nothing | InFlight::Activity => &[],
        InFlight::NexusHandler => &[HANDLER_CANCELLED],
        InFlight::FinishingNexusHandler => &[HANDLER_FINISHED, NEXUS_RESULT_REPORTED],
    };
    assert!(
        scenario.matches_result(&result)
            && expected_events
                .iter()
                .all(|e| events.iter().any(|h| h == e)),
        "run_until returned {result:?}, expected events: {expected_events:?}, events: {events:#?}"
    );
    if in_flight == InFlight::Activity {
        assert!(probe.cancelled.load(Ordering::SeqCst));
    }
}

/// The client retries most errors, like the ones after a namespace was deleted, for a while. Core
/// may open another poll just before it learns that one failed, so that can happen twice in a row.
#[rstest::rstest]
#[case::polls_complete_on_shutdown(true)]
#[case::polls_interrupted_on_shutdown(false)]
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test(start_paused = true)]
async fn run_until_returns_after_namespace_is_deleted(#[case] graceful: bool) {
    init_integ_telem();
    let connection = fake_connection(move |rpc| async move {
        if rpc == "DescribeNamespace" {
            return Ok(describe_namespace(graceful).encode_to_vec());
        }
        Err(tonic::Status::not_found("namespace was deleted"))
    })
    .await;
    let config = fake_worker_config(WorkerTaskTypes::activity_only(), None);
    let client_options = ClientOptions::new(config.namespace.clone()).build();
    let worker_options = WorkerOptions::new(config.task_queue.clone())
        .register_activities(CancellationProbe::default())
        .build();
    let core = Arc::new(init_worker(&fake_server_runtime(), config, connection).unwrap());
    let worker = Worker::new_from_core_options(core, client_options, worker_options)
        .expect("worker options are valid");

    let result = timeout(5 * HANG_GUARD, worker.run_until(pending::<()>()))
        .await
        .expect("run_until should return once the client gives up on all polls");
    assert_matches!(
        result,
        Err(WorkerRunError::Fatal { message, .. }) if message == "activity polling failed"
    );
}
