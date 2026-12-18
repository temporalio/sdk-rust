//! Tests for Workflow Stream appends and flushes that a dev server can't run. They need a scripted
//! History, a second Worker on the same run, or exact control of when the Store answers. The mock
//! server writes each completion into History, so a replay Worker can replay the same run.

use crate::{
    StreamRuntimes, StreamSettings, Worker, WorkerConfig, init_replay_worker,
    internal_flags::CoreInternalFlags,
    replay::{HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder, default_act_sched},
    test_help::{
        MockPollCfg, MocksHolder, PollWFTRespExt, ResponseType, WorkerExt, build_mock_pollers,
        hist_to_poll_resp, mock_worker,
        stream_store::{BatchingStore, MemoryStore},
        test_worker_cfg,
    },
    worker::{
        client::{
            MockWorkerClient, WorkflowTaskCompletion,
            mocks::{DEFAULT_TEST_CAPABILITIES, mock_manual_worker_client, mock_worker_client},
        },
        streams::marker_details,
    },
};
use futures_util::{FutureExt, StreamExt, stream};
use parking_lot::Mutex;
use prost::Message;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_client::worker::ClientWorkerSet;
use temporalio_common::protos::{
    constants::STREAM_FLUSH_MARKER_NAME,
    coresdk::{
        ActivityTaskCompletion, FromJsonPayloadExt,
        activity_result::ActivityExecutionResult,
        activity_task::activity_task,
        external_data::{
            StreamFailure, StreamFlushMarkerData, StreamFlushOffset, StreamRefusal,
            stream_flush_marker_data,
        },
        workflow_activation::{
            ResolveStreamFlush, StreamFlushed, WorkflowActivation,
            remove_from_cache::EvictionReason, resolve_stream_flush,
            workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            ActivityCancellationType, AppendToStream, CompleteWorkflowExecution, FlushStream,
            QueryResult, QuerySuccess, RequestCancelActivity, ScheduleActivity,
            ScheduleLocalActivity, StartTimer, UpdateResponse, query_result, update_response,
            workflow_command::Variant as Command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        command::v1::command::Attributes,
        common::v1::Payload,
        enums::v1::{CommandType, WorkflowTaskFailedCause},
        failure::v1::{Failure, failure::FailureInfo},
        history::v1::{
            MarkerRecordedEventAttributes, WorkflowExecutionUpdateAcceptedEventAttributes,
            WorkflowExecutionUpdateCompletedEventAttributes, history_event,
        },
        query::v1::WorkflowQuery,
        update::v1::{Acceptance, Response as UpdateOutcome},
        workflowservice::v1::{
            PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedResponse,
            ShutdownWorkerResponse, get_system_info_response::Capabilities,
        },
    },
};
use temporalio_streams::{
    AnyError, StreamRuntime, StreamStore,
    proto::{
        CreateStreamRequest, WorkflowProducer, producer::Kind as ProducerKind, sdk::StreamRef,
    },
    record::StoreLimits,
};
use tokio::sync::{Notify, mpsc::UnboundedReceiver};
use tokio_stream::wrappers::UnboundedReceiverStream;
use uuid::Uuid;

const STORE: &str = "mem";

/// The failure of a Stream command in a run with Workflow Task chunking on.
const CHUNKING_ON: &str = "Streams need a Workflow run with Workflow Task chunking off, and this \
                           run has it on. A run keeps the mode of its first completed Workflow \
                           Task. It has chunking off when an SDK that turns chunking off \
                           completes that Workflow Task on a server that supports SDK metadata.";

async fn store(ids: &[&str]) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::default());
    for id in ids {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(&create, id).await.unwrap();
    }
    store
}

fn runtimes(store: Arc<dyn StreamStore>) -> StreamRuntimes {
    let runtime = StreamRuntime::new(store, StoreLimits::default());
    StreamRuntimes::new([(STORE.to_string(), Arc::new(runtime))]).unwrap()
}

/// Prints the seed of a generated test if it panics while this guard is alive. Panics on Core's own
/// threads reach the test without the seed in their message.
struct SeedOnPanic(u64);

impl Drop for SeedOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("The test failed at seed {}", self.0);
        }
    }
}

fn history(task_timeout: Duration) -> TestHistoryBuilder {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(task_timeout);
    t.add_workflow_task_scheduled_and_started();
    t
}

/// Produces the Workflow Task the mock server serves after completion `number`, if any.
type NextTask =
    Box<dyn FnMut(usize, &mut TestHistoryBuilder) -> Option<PollWorkflowTaskQueueResponse> + Send>;

/// Produces the Workflow Task the mock server returns in its response to a completion, if any.
type Eager = Box<
    dyn FnMut(
            &WorkflowTaskCompletion,
            &mut TestHistoryBuilder,
        ) -> Option<PollWorkflowTaskQueueResponse>
        + Send,
>;

struct StartOpts {
    /// Workflow Tasks the poller serves from the History.
    responses: Vec<ResponseType>,
    /// When set, the poller serves the Workflow Tasks the test sends here as soon as they arrive,
    /// instead of `responses`, so Core can receive a task while an activation is outstanding.
    tasks: Option<UnboundedReceiver<PollWorkflowTaskQueueResponse>>,
    store: Arc<MemoryStore>,
    /// Defaults to one runtime serving `store` as [`STORE`].
    runtimes: StreamRuntimes,
    /// Produces the task the mock server returns when a completion asks for a new Workflow Task.
    served: Option<NextTask>,
    /// When set, produces the Workflow Task returned with every completion, replacing `served`.
    eager: Option<Eager>,
    /// Runs a replay Worker over the History instead of a live one.
    replay: bool,
    /// Number of Workflow Task failures the test expects.
    fails: usize,
    /// Runs on each Workflow Task failure before the mock server answers it. It blocks the report,
    /// so a test that waits in it for Store calls needs a second runtime thread.
    on_fail: fn(&MemoryStore),
    /// Number of legacy query answers the test expects.
    legacy_queries: usize,
    configure: fn(&mut WorkerConfig),
}

impl StartOpts {
    fn new(store: &Arc<MemoryStore>) -> Self {
        Self {
            responses: vec![ResponseType::AllHistory],
            tasks: None,
            store: store.clone(),
            runtimes: runtimes(store.clone()),
            served: Some(Box::new(|_, t| Some(next_task(t)))),
            eager: None,
            replay: false,
            fails: 0,
            on_fail: |_| {},
            legacy_queries: 0,
            configure: |_| {},
        }
    }
}

struct Run {
    worker: Worker,
    store: Arc<MemoryStore>,
    sent: Arc<Mutex<Vec<WorkflowTaskCompletion>>>,
    /// Cause and message of each failed Workflow Task.
    failed: Arc<Mutex<Vec<(WorkflowTaskFailedCause, String)>>>,
    /// History built from the completions.
    history: Arc<Mutex<TestHistoryBuilder>>,
}

fn start(t: TestHistoryBuilder, opts: StartOpts) -> Run {
    let StartOpts {
        responses,
        tasks,
        store,
        runtimes,
        mut served,
        mut eager,
        replay,
        fails,
        on_fail,
        legacy_queries,
        configure,
    } = opts;
    let sent = Arc::new(Mutex::new(vec![]));
    let failed = Arc::new(Mutex::new(vec![]));
    let history = Arc::new(Mutex::new(t.clone()));
    if replay {
        let mut config = test_worker_cfg().build().unwrap();
        config.stream_runtimes = runtimes;
        configure(&mut config);
        let t = HistoryForReplay::new(t.get_full_history_info().unwrap(), "fake_wf_id");
        let input = ReplayWorkerInput::new(config, stream::once(async move { t }));
        let worker = init_replay_worker(input).unwrap();
        return Run {
            worker,
            store,
            sent,
            failed,
            history,
        };
    }
    let (kept, written) = (sent.clone(), history.clone());
    let complete = move |completion: &WorkflowTaskCompletion| {
        kept.lock().push(completion.clone());
        let number = kept.lock().len();
        let mut history = written.lock();
        write(&mut history, completion);
        let forced = completion.force_create_new_workflow_task;
        let workflow_task = match eager.as_mut() {
            Some(eager) => eager(completion, &mut history),
            None => served
                .as_mut()
                .filter(|_| forced && completion.return_new_workflow_task)
                .and_then(|next_task| next_task(number, &mut history)),
        };
        Ok(RespondWorkflowTaskCompletedResponse {
            workflow_task,
            ..Default::default()
        })
    };
    let (kept, failing) = (failed.clone(), store.clone());
    let fail = move |cause: &WorkflowTaskFailedCause, failure: &Option<Failure>| {
        on_fail(&failing);
        let message = failure.as_ref().map(|f| f.message.clone());
        let mut failed = kept.lock();
        failed.push((*cause, message.unwrap_or_default()));
        assert!(failed.len() <= fails, "A task failed: {failed:?}");
    };
    let from_channel = tasks.is_some();
    let mut mock = match tasks {
        None => {
            let mut cfg = MockPollCfg::from_resps(t, responses);
            cfg.make_poll_stream_interminable = true;
            cfg.num_expected_completions = Some((0..).into());
            cfg.num_expected_fails = fails;
            cfg.num_expected_legacy_query_resps = legacy_queries;
            cfg.completion_mock_fn = Some(Box::new(complete));
            cfg.expect_fail_wft_matcher = Box::new(move |_, cause, failure| {
                fail(cause, failure);
                true
            });
            build_mock_pollers(cfg)
        }
        Some(tasks) => {
            let input = UnboundedReceiverStream::new(tasks).chain(stream::pending());
            let mut client = mock_worker_client();
            let mut complete = complete;
            client
                .expect_complete_workflow_task()
                .returning(move |completion, _| complete(&completion));
            client
                .expect_fail_workflow_task()
                .times(fails)
                .returning(move |_, cause, failure| {
                    fail(&cause, &failure);
                    Ok(Default::default())
                });
            client
                .expect_respond_legacy_query()
                .times(legacy_queries)
                .returning(|_, _| Ok(Default::default()));
            MocksHolder::from_wft_stream(client, input)
        }
    };
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 1;
        wc.stream_runtimes = runtimes;
        if from_channel {
            // One History fetch at a time keeps the poller from pulling the next Workflow Task off
            // the channel before the previous one is processed.
            wc.fetching_concurrency = 1;
        }
        configure(wc);
    });
    Run {
        worker: mock_worker(mock),
        store,
        sent,
        failed,
        history,
    }
}

/// Adds a new Workflow Task to `t` and returns it with the full History.
fn next_task(t: &mut TestHistoryBuilder) -> PollWorkflowTaskQueueResponse {
    t.add_workflow_task_scheduled_and_started();
    task_of(t)
}

/// Returns the Workflow Task at the end of `t`, with the full History.
fn task_of(t: &TestHistoryBuilder) -> PollWorkflowTaskQueueResponse {
    let mut task = hist_to_poll_resp(t, "fake_wf_id", ResponseType::AllHistory).resp;
    task.attempt = 1;
    task
}

fn query() -> WorkflowQuery {
    WorkflowQuery {
        query_type: "q".to_string(),
        ..Default::default()
    }
}

/// Answers the query in `activation`, if its first job is one.
fn answer(activation: &WorkflowActivation) -> Option<Command> {
    let Some(Job::QueryWorkflow(query)) = &activation.jobs[0].variant else {
        return None;
    };
    let answer = QueryResult {
        query_id: query.query_id.clone(),
        variant: Some(query_result::Variant::Succeeded(QuerySuccess::default())),
    };
    Some(answer.into())
}

/// Adds `marker` to `t`, as a command of the Workflow Task completed at event `completed`.
fn add_marker(t: &mut TestHistoryBuilder, completed: i64, marker: &StreamFlushMarkerData) {
    t.add(MarkerRecordedEventAttributes {
        marker_name: STREAM_FLUSH_MARKER_NAME.to_string(),
        details: marker_details(marker),
        workflow_task_completed_event_id: completed,
        ..Default::default()
    });
}

/// The marker of flush `seq` of Stream `id`, which returned `offset` in activation `activation`
/// after append `appended_through`. A marker with `seq` 0 records the flushes that Core made, with
/// the mark of the Stream.
fn flush_marker(
    seq: u32,
    id: &str,
    offset: Vec<u8>,
    activation: u64,
    appended: u32,
) -> StreamFlushMarkerData {
    StreamFlushMarkerData {
        seq,
        stream_id: id.to_string(),
        store: STORE.to_string(),
        activation_index: activation,
        activation_sub_index: 0,
        result: Some(stream_flush_marker_data::Result::Flushed(
            StreamFlushOffset {
                last_offset: offset,
            },
        )),
        appended_through: appended,
        refusals: vec![],
    }
}

/// Adds the events the server writes for `completion` to `history`.
fn write(history: &mut TestHistoryBuilder, completion: &WorkflowTaskCompletion) {
    history.add_workflow_task_completed();
    if let Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(event)) = history
        .last_event()
        .and_then(|event| event.attributes.as_mut())
    {
        event.sdk_metadata = Some(completion.sdk_metadata.clone());
    }
    let completed = history.current_event_id();
    let mut accepted = HashMap::new();
    for command in &completion.commands {
        match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker)) => {
                history.add(MarkerRecordedEventAttributes {
                    marker_name: marker.marker_name.clone(),
                    details: marker.details.clone(),
                    workflow_task_completed_event_id: completed,
                    ..Default::default()
                });
            }
            Some(Attributes::StartTimerCommandAttributes(timer)) => {
                history.add_timer_started(timer.timer_id.clone());
            }
            Some(Attributes::CompleteWorkflowExecutionCommandAttributes(_)) => {
                history.add_workflow_execution_completed();
            }
            Some(Attributes::ProtocolMessageCommandAttributes(message)) => {
                write_update(history, completion, &message.message_id, &mut accepted);
            }
            other => panic!("The mock server can't write {other:?}"),
        }
    }
}

/// Adds the event for Update message `id` of `completion` at the position of its command, as the
/// server does. `accepted` maps the protocol instance id of each Update the completion accepted to
/// its accepted event id.
fn write_update(
    history: &mut TestHistoryBuilder,
    completion: &WorkflowTaskCompletion,
    id: &str,
    accepted: &mut HashMap<String, i64>,
) {
    let message = completion
        .messages
        .iter()
        .find(|message| message.id == id)
        .expect("A protocol message command has its message");
    let instance = message.protocol_instance_id.clone();
    let body = message.body.as_ref().unwrap();
    let kind = body.type_url.rsplit('.').next().unwrap();
    match kind {
        "Acceptance" => {
            let acceptance = Acceptance::decode(&body.value[..]).unwrap();
            let event = history.add(WorkflowExecutionUpdateAcceptedEventAttributes {
                protocol_instance_id: instance.clone(),
                accepted_request_message_id: acceptance.accepted_request_message_id,
                accepted_request_sequencing_event_id: acceptance
                    .accepted_request_sequencing_event_id,
                accepted_request: acceptance.accepted_request,
            });
            accepted.insert(instance, event);
        }
        "Response" => {
            let response = UpdateOutcome::decode(&body.value[..]).unwrap();
            let accepted_event_id = *accepted
                .get(&instance)
                .expect("The mock server can't write the result of an Update of an earlier task");
            history.add(WorkflowExecutionUpdateCompletedEventAttributes {
                meta: response.meta,
                accepted_event_id,
                outcome: response.outcome,
            });
        }
        other => panic!("The mock server can't write the Update message {other}"),
    }
}

type Workflow = fn(&WorkflowActivation) -> Vec<Command>;

/// Completes each activation of `worker` with the commands from `workflow` until the run is
/// evicted. Returns the jobs of each activation and the eviction reason.
async fn drive_until_evicted(
    worker: &Worker,
    mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<Vec<Job>>, Option<EvictionReason>) {
    let mut jobs = vec![];
    let mut evicted = None;
    while let Ok(activation) = worker.poll_workflow_activation().await {
        let run_id = activation.run_id.clone();
        if let [job] = &activation.jobs[..]
            && let Some(Job::RemoveFromCache(eviction)) = &job.variant
        {
            evicted = Some(eviction.reason());
            let _ = worker
                .complete_workflow_activation(WorkflowActivationCompletion::empty(run_id))
                .await;
            break;
        }
        jobs.push(variants(&activation));
        let completion = WorkflowActivationCompletion::from_cmds(run_id, workflow(&activation));
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
    }
    (jobs, evicted)
}

impl Run {
    /// Drives the run until it's evicted, and returns the jobs of each activation.
    async fn drive(
        &self,
        workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
    ) -> Vec<Vec<Job>> {
        drive_until_evicted(&self.worker, workflow).await.0
    }

    /// Replays the History written by the completions on a replay Worker backed by the same
    /// Store, and returns the jobs of each activation. The replay must reach the end of that
    /// History.
    async fn replay(
        &self,
        workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
    ) -> Vec<Vec<Job>> {
        let t = self.history.lock().clone();
        let mut opts = StartOpts::new(&self.store);
        opts.replay = true;
        let replay = start(t, opts);
        let (jobs, evicted) = drive_until_evicted(&replay.worker, workflow).await;
        assert_eq!(evicted, Some(EvictionReason::LangRequested), "{jobs:?}");
        replay.worker.drain_pollers_and_shutdown_ref().await;
        jobs
    }

    fn sent(&self) -> Vec<WorkflowTaskCompletion> {
        self.sent.lock().clone()
    }
}

async fn respond(worker: &Worker, activation: &WorkflowActivation, workflow: Workflow) {
    let commands = workflow(activation);
    let completion = WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
    worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
}

fn stream_ref(id: &str) -> Option<StreamRef> {
    Some(StreamRef {
        id: id.to_string(),
        store: STORE.to_string(),
    })
}

/// Returns the command for append `seq` to Stream `id` in [`STORE`], with a single Record whose
/// body is the seq.
fn append(seq: u32, id: &str) -> Command {
    AppendToStream {
        seq,
        stream: stream_ref(id),
        bodies: vec![Payload {
            data: vec![seq as u8],
            ..Default::default()
        }],
    }
    .into()
}

fn flush(seq: u32, id: &str) -> Command {
    FlushStream {
        seq,
        stream: stream_ref(id),
    }
    .into()
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
}

/// Returns the job of flush `seq` that returned `offset`.
fn flushed(seq: u32, offset: Vec<u8>) -> Job {
    Job::ResolveStreamFlush(ResolveStreamFlush {
        seq,
        status: Some(resolve_stream_flush::Status::Flushed(StreamFlushed {
            last_offset: offset,
        })),
    })
}

/// Returns each Stream marker in `completion`, in order.
fn markers(completion: &WorkflowTaskCompletion) -> Vec<StreamFlushMarkerData> {
    let commands = completion.commands.iter();
    commands
        .filter_map(|command| match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker))
                if marker.marker_name == STREAM_FLUSH_MARKER_NAME =>
            {
                let data = &marker.details.get("data")?.payloads[0];
                Some(StreamFlushMarkerData::from_json_payload(data).unwrap())
            }
            _ => None,
        })
        .collect()
}

fn command_types(completion: &WorkflowTaskCompletion) -> Vec<CommandType> {
    completion
        .commands
        .iter()
        .map(|command| command.command_type())
        .collect()
}

fn variants(activation: &WorkflowActivation) -> Vec<Job> {
    activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.clone())
        .collect()
}

fn flushes(activation: &WorkflowActivation, seq: u32) -> bool {
    activation
        .jobs
        .iter()
        .any(|job| matches!(&job.variant, Some(Job::ResolveStreamFlush(flush)) if flush.seq == seq))
}

/// Returns the body of each Record of Stream `id`, which is the seq of its append.
fn bodies(store: &MemoryStore, id: &str) -> Vec<u8> {
    let records = store.records(id).into_iter();
    records.map(|record| record.body.unwrap().data[0]).collect()
}

/// Keeps an append parked on a Store hold from timing out as an unanswered try.
fn long_try_deadline(wc: &mut WorkerConfig) {
    let settings = StreamSettings {
        try_deadline: Duration::from_secs(600),
        ..Default::default()
    };
    wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings).unwrap();
}

fn local_activity(seq: u32) -> Command {
    let local_activity = ScheduleLocalActivity {
        seq,
        activity_id: seq.to_string(),
        activity_type: "la".to_string(),
        start_to_close_timeout: Some(Duration::from_secs(60).try_into().unwrap()),
        ..Default::default()
    };
    local_activity.into()
}

/// Returns an Activity that Workflow code cancels when it schedules it. The Activity leaves no
/// event, and its result arrives in an activation of its own.
fn cancelled(seq: u32) -> [Command; 2] {
    let activity = ScheduleActivity {
        seq,
        activity_id: seq.to_string(),
        cancellation_type: ActivityCancellationType::TryCancel as i32,
        ..default_act_sched()
    };
    [activity.into(), RequestCancelActivity { seq }.into()]
}

fn timer(seq: u32) -> Command {
    let timer = StartTimer {
        seq,
        start_to_fire_timeout: Some(Duration::from_secs(1).try_into().unwrap()),
    };
    timer.into()
}

fn update_response(
    activation: &WorkflowActivation,
    response: update_response::Response,
) -> Command {
    let Some(Job::DoUpdate(update)) = &activation.jobs[0].variant else {
        panic!("{activation:?}");
    };
    UpdateResponse {
        protocol_instance_id: update.protocol_instance_id.clone(),
        response: Some(response),
    }
    .into()
}

// A History can end in a Workflow Task that never completed, which the machines treat as live.
// A replay Worker still pushes none of its Stream commands, so the completion records mark 0.
#[tokio::test]
async fn a_replay_worker_makes_no_store_call_in_a_task_that_never_completed() {
    let store = store(&["a"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut config = test_worker_cfg().build().unwrap();
    config.stream_runtimes = runtimes(store.clone());
    let sent = Arc::new(Mutex::new(vec![]));
    let mut client = mock_manual_worker_client();
    let kept = sent.clone();
    client
        .expect_complete_workflow_task()
        .returning(move |completion, _| {
            kept.lock().push(completion);
            async { Ok(RespondWorkflowTaskCompletedResponse::default()) }.boxed()
        });
    let t = HistoryForReplay::new(t.get_full_history_info().unwrap(), "fake_wf_id");
    let mut input = ReplayWorkerInput::new(config, stream::once(async move { t }));
    input.client_override = Some(client);
    let worker = init_replay_worker(input).unwrap();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::SignalWorkflow(_)) => vec![append(1, "a"), flush(1, "a")],
        _ => vec![],
    };
    let (jobs, _) = drive_until_evicted(&worker, workflow).await;
    worker.drain_pollers_and_shutdown_ref().await;
    assert!(
        matches!(&jobs[..], [_, signal] if matches!(signal[..], [Job::SignalWorkflow(_)])),
        "{jobs:?}"
    );
    let sent = sent.lock().clone();
    assert!(!sent.is_empty());
    let markers: Vec<_> = sent.iter().flat_map(markers).collect();
    assert_eq!(markers, [flush_marker(0, "a", vec![], 0, 0)], "{sent:?}");
    assert!(store.requests().is_empty());
}

// History settles Stream "s" up to append 1, and changed Workflow code issues append 1 only in
// the live Workflow Task. That task fails as nondeterministic, and nothing reaches the Store.
#[tokio::test]
async fn a_live_append_that_history_settles_fails_as_nondeterministic() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    let completed = t.current_event_id();
    add_marker(&mut t, completed, &flush_marker(0, "s", vec![7], 0, 1));
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::SignalWorkflow(_)) => vec![append(1, "s")],
        _ => vec![],
    };
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let failed = run.failed.lock().clone();
    let message = "Stream append 1 to Stream `s` is live, and History settles the appends to that \
                   Stream up to 1";
    let [(WorkflowTaskFailedCause::NonDeterministicError, received)] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert!(received.contains(message), "{received}");
    assert_eq!(store.requests(), []);
}

// The first completion of this run left chunking on, as on an SDK that keeps it on. The first
// Stream command fails the Workflow Task, and nothing reaches the Store.
#[rstest::rstest]
#[case::an_append(append(1, "s"))]
#[case::a_flush(flush(1, "s"))]
#[tokio::test]
async fn a_stream_command_fails_its_task_in_a_run_with_chunking_on(#[case] command: Command) {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(t, opts);
    run.drive(|activation| match &activation.jobs[0].variant {
        Some(Job::SignalWorkflow(_)) => vec![command.clone(), complete()],
        _ => vec![],
    })
    .await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let failed = run.failed.lock().clone();
    let cause = WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;
    assert_eq!(failed, [(cause, CHUNKING_ON.to_string())]);
    assert_eq!(store.requests(), []);
}

// The first completion of this run left chunking on, and only the second one has the flag that
// turns it off. The run keeps the mode of its first completion, as History splitting does, so the
// Stream command in the next Workflow Task fails it.
#[tokio::test]
async fn a_stream_command_fails_its_task_when_only_a_later_completion_turns_chunking_off() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_completed();
    t.set_flags_last_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(t, opts);
    run.drive(|activation| match &activation.jobs[0].variant {
        Some(Job::SignalWorkflow(_)) => vec![append(1, "s"), complete()],
        _ => vec![],
    })
    .await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let failed = run.failed.lock().clone();
    let cause = WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;
    assert_eq!(failed, [(cause, CHUNKING_ON.to_string())]);
    assert_eq!(store.requests(), []);
}

// Workflow code issues an append in a Workflow Task that History completed with chunking on. The
// append leaves no event for replay to check, so the refusal fails the Workflow Task.
#[tokio::test]
async fn a_stream_command_fails_its_task_in_the_replay_of_a_run_with_chunking_on() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_completed();
    t.add_we_signaled("later", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(t, opts);
    let mut replaying = vec![];
    run.drive(|activation| match &activation.jobs[0].variant {
        Some(Job::SignalWorkflow(signal)) if signal.signal_name == "go" => {
            replaying.push(activation.is_replaying);
            vec![append(1, "s")]
        }
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    })
    .await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(replaying, [true]);
    let failed = run.failed.lock().clone();
    let cause = WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;
    assert_eq!(failed, [(cause, CHUNKING_ON.to_string())]);
    assert_eq!(store.requests(), []);
}

// A server with no SDK metadata can't record that a new run turns chunking off, so the run keeps
// it on from its first Workflow Task.
#[tokio::test]
async fn a_stream_command_fails_its_task_on_a_server_with_no_sdk_metadata() {
    let store = store(&["s"]).await;
    // Built by hand, because mockall matches expectations in creation order, so the capabilities
    // of `mock_worker_client` can't be overridden.
    let mut client = MockWorkerClient::new();
    let workers = Arc::new(ClientWorkerSet::new());
    let capabilities = Capabilities {
        sdk_metadata: false,
        ..*DEFAULT_TEST_CAPABILITIES
    };
    client
        .expect_capabilities()
        .returning(move || Some(capabilities));
    client.expect_payload_error_limits().returning(|| None);
    client.expect_workers().returning(move || workers.clone());
    client.expect_is_mock().returning(|| true);
    client
        .expect_shutdown_worker()
        .returning(|_, _, _, _| Ok(ShutdownWorkerResponse {}));
    client
        .expect_sdk_name_and_version()
        .returning(|| ("test-core".to_string(), "0.0.0".to_string()));
    client
        .expect_identity()
        .returning(|| "test-identity".to_string());
    client.expect_worker_grouping_key().returning(Uuid::new_v4);
    client.expect_worker_instance_key().returning(Uuid::new_v4);
    client
        .expect_set_heartbeat_client_fields()
        .returning(|_| {});
    let t = history(Duration::from_secs(60));
    let mut cfg =
        MockPollCfg::from_resp_batches("fake_wf_id", t, [ResponseType::AllHistory], client);
    cfg.make_poll_stream_interminable = true;
    cfg.num_expected_fails = 1;
    let failed = Arc::new(Mutex::new(vec![]));
    let kept = failed.clone();
    cfg.expect_fail_wft_matcher = Box::new(move |_, cause, failure| {
        let message = failure.as_ref().map(|f| f.message.clone());
        kept.lock().push((*cause, message.unwrap_or_default()));
        true
    });
    let mut mock = build_mock_pollers(cfg);
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 1;
        wc.stream_runtimes = runtimes(store.clone());
    });
    let worker = mock_worker(mock);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), complete()],
        _ => vec![],
    };
    drive_until_evicted(&worker, workflow).await;
    worker.drain_pollers_and_shutdown_ref().await;
    let cause = WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;
    assert_eq!(*failed.lock(), [(cause, CHUNKING_ON.to_string())]);
    assert_eq!(store.requests(), []);
}

// A run that started with chunking off keeps it off in replay, so its Stream commands in a later
// Workflow Task replay with no failure.
#[tokio::test]
async fn a_run_with_chunking_off_replays_its_stream_commands() {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.eager = Some(Box::new(|completion, t| {
        let types = command_types(completion);
        (!types.contains(&CommandType::CompleteWorkflowExecution)).then(|| {
            t.add_we_signaled("go", vec![]);
            next_task(t)
        })
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::SignalWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        Some(Job::ResolveStreamFlush(_)) => vec![complete()],
        _ => vec![],
    };
    let first = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(first.len(), 3, "{first:?}");
    let replayed = run.replay(workflow).await;
    assert_eq!(replayed, first);
    assert_eq!(bodies(&store, "s"), [1]);
}

// A Store may answer an append with no offset. The flush of appends 1 and 2 returns the offset
// of append 1, not the empty answer of append 2.
#[tokio::test]
async fn a_flush_returns_the_last_offset_when_a_later_append_receives_none() {
    let store = store(&["s"]).await;
    store.omit_offset_from(2);
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "s"), flush(1, "s")],
        Some(Job::ResolveStreamFlush(_)) => vec![complete()],
        _ => vec![],
    };
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(jobs.last().unwrap(), &[flushed(1, offset)], "{jobs:?}");
    assert_eq!(bodies(&store, "s"), [1, 2]);
}

// The heartbeat is due while Workflow code holds an activation, and its completion ends the
// Workflow. The Workflow Task completes with no new one, and the appends that the Store hasn't
// answered are dropped: append 3 is never sent, and append 2 isn't written once the Store answers.
#[tokio::test]
async fn a_completion_at_the_heartbeat_ends_the_workflow_without_its_unanswered_appends() {
    let store = store(&["a", "b", "c"]).await;
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.configure = |wc| {
        let settings = StreamSettings {
            retry_initial_interval: Duration::from_millis(10),
            retry_max_interval: Duration::from_millis(20),
            try_deadline: Duration::from_millis(50),
            ..Default::default()
        };
        wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings).unwrap();
    };
    let run = start(history(Duration::from_secs(1)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let workflow: Workflow = |_| vec![append(1, "c"), flush(1, "c"), append(2, "a")];
    respond(&run.worker, &init, workflow).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(flushes(&resolved, 1), "{resolved:?}");
    // The Store has 1 request of append 1 and 18 of append 2 at 50 ms each, so more than 800 ms
    // have passed, and the heartbeat of the 1 s Workflow Task is due.
    store.wait_until(|store| store.requests().len() >= 19).await;
    respond(&run.worker, &resolved, |_| vec![append(3, "b"), complete()]).await;
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(|_| vec![])).await;
    assert!(driven.expect("The run was never evicted").is_empty());
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(*run.failed.lock(), []);
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert!(!completion.force_create_new_workflow_task);
    let end = [
        CommandType::RecordMarker,
        CommandType::CompleteWorkflowExecution,
    ];
    assert_eq!(command_types(completion), end);
    let seqs: Vec<_> = markers(completion)
        .iter()
        .map(|marker| marker.seq)
        .collect();
    assert_eq!(seqs, [1]);
    store.release_stream("a");
    store.wait_until(|store| store.pending_calls() == 0).await;
    assert_eq!(store.records("a"), []);
    let requests = store.requests();
    assert!(requests.iter().all(|(append, _)| append.stream_id != "b"));
}

// History closes the run in Workflow Task 1, whose append 1 has no marker, as after a completion
// that dropped it at the heartbeat. A legacy query on the closed run and a replay Worker both
// replay that Workflow Task, and neither sends append 1 to the Store.
#[tokio::test]
async fn a_replay_of_a_closed_run_sends_no_append_of_its_last_task() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    t.add_workflow_execution_completed();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), complete()],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        _ => vec![],
    };
    let mut legacy = task_of(&t);
    legacy.query = Some(query());
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    tasks.send(legacy).unwrap();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.legacy_queries = 1;
    let run = start(t, opts);
    let mut replayed = vec![];
    loop {
        let activation = run.worker.poll_workflow_activation().await.unwrap();
        respond(&run.worker, &activation, workflow).await;
        replayed.push(variants(&activation));
        if matches!(activation.jobs[0].variant, Some(Job::QueryWorkflow(_))) {
            break;
        }
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(replayed.len(), 2, "{replayed:?}");
    run.replay(workflow).await;
    assert_eq!(store.requests(), []);
}

// A heartbeat completion recorded the outage refusal of append 1 in a marker with `seq` 0, while
// `FlushStream` 1 waited for it. On a new Worker the replayed `FlushStream` 1 fails with that
// refusal, and append 1 doesn't go to the Store again.
#[tokio::test]
async fn a_replayed_flush_reports_the_outage_refusal_that_a_marker_recorded() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    let completed = t.current_event_id();
    let down = StreamFailure {
        reason: "STREAM_ERROR_REASON_STORE_UNAVAILABLE".to_string(),
        message: "The Store is down".to_string(),
    };
    let marker = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(down),
        }],
        ..flush_marker(0, "s", vec![], 0, 1)
    };
    add_marker(&mut t, completed, &marker);
    t.add_workflow_task_scheduled_and_started();
    let run = start(t, StartOpts::new(&store));
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let results: Vec<Job> = jobs
        .concat()
        .into_iter()
        .filter(|job| matches!(job, Job::ResolveStreamFlush(_)))
        .collect();
    let [Job::ResolveStreamFlush(result)] = &results[..] else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_flush::Status::Failed(failure)) = &result.status else {
        panic!("{result:?}");
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        panic!("{failure:?}");
    };
    assert_eq!(
        (info.r#type.as_str(), failure.message.as_str()),
        ("stream_store_unavailable", "The Store is down")
    );
    assert_eq!(store.requests(), []);
}

// A Store outage completes Workflow Task 1 at its heartbeat, as a running Local Activity does.
// Past `outage_deadline` Core refuses append 1 for the `FlushStream` that waits behind it, and a
// normal completion then ends the queue.
#[tokio::test]
async fn a_store_outage_keeps_the_workflow_going_until_the_append_is_refused() {
    let store = store(&["s"]).await;
    let down = || AnyError::store_unavailable("The Store is down");
    store.fail(down(), 1);
    store.hold_from(2);
    let mut opts = StartOpts::new(&store);
    // The deadline passes during the wait before the second try.
    opts.configure = |wc| {
        let settings = StreamSettings {
            retry_initial_interval: Duration::from_millis(50),
            retry_max_interval: Duration::from_millis(50),
            try_deadline: Duration::from_secs(600),
            outage_deadline: Duration::from_millis(10),
            ..Default::default()
        };
        wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings).unwrap();
    };
    let mut signaled = false;
    opts.eager = Some(Box::new(move |completion, t| {
        if completion.force_create_new_workflow_task {
            // A second heartbeat before the refusal would otherwise add a second Signal.
            if !std::mem::replace(&mut signaled, true) {
                t.add_we_signaled("go", vec![]);
            }
            return Some(next_task(t));
        }
        let ended = command_types(completion).contains(&CommandType::CompleteWorkflowExecution);
        (!ended).then(|| {
            t.add_we_signaled("again", vec![]);
            next_task(t)
        })
    }));
    let run = start(history(Duration::from_millis(200)), opts);
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        Some(Job::SignalWorkflow(signal)) if signal.signal_name == "go" => {
            store.fail(down(), 1);
            store.release();
            vec![]
        }
        Some(Job::SignalWorkflow(_)) => vec![append(2, "s"), flush(2, "s")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let jobs = run.drive(&workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(run.sent()[0].force_create_new_workflow_task);
    let [_, signal, refused, again, written] = &jobs[..] else {
        panic!("{jobs:?}");
    };
    assert!(matches!(signal[..], [Job::SignalWorkflow(_)]), "{jobs:?}");
    assert!(matches!(again[..], [Job::SignalWorkflow(_)]), "{jobs:?}");
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(*written, [flushed(2, offset)]);
    let [Job::ResolveStreamFlush(result)] = &refused[..] else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_flush::Status::Failed(failure)) = &result.status else {
        panic!("{result:?}");
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        panic!("{failure:?}");
    };
    assert_eq!(
        (info.r#type.as_str(), failure.message.as_str()),
        ("stream_store_unavailable", "The Store is down")
    );
    let markers: Vec<_> = run.sent().iter().flat_map(markers).collect();
    assert!(
        markers.iter().all(|marker| marker.refusals.is_empty()),
        "{markers:?}"
    );
    let requests = store.requests().len();
    let replayed = run.replay(&workflow).await;
    let results = |jobs: &[Vec<Job>]| -> Vec<Job> {
        let jobs = jobs.concat().into_iter();
        jobs.filter(|job| matches!(job, Job::ResolveStreamFlush(_)))
            .collect()
    };
    assert_eq!(results(&replayed), results(&jobs));
    assert_eq!(store.requests().len(), requests);
}

/// What completes Workflow Task 1, which holds a refusal that no `FlushStream` waits for.
#[derive(Clone, Copy, Debug, PartialEq)]
enum CompletedBy {
    /// A normal completion.
    Normal,
    /// A query answer.
    Query,
    /// An eviction, while the append to Stream "t" waits.
    Eviction,
    /// The heartbeat, while the append to Stream "t" waits.
    Heartbeat,
}

/// Why the Store refuses append 1 to Stream "s".
#[derive(Clone, Copy, Debug)]
enum Refused {
    /// An outage, which ends the writes of the queue.
    Outage,
    /// Stream "s" doesn't exist.
    NotFound,
}

// A refusal that no `FlushStream` waits for fails no completion, whatever completes the Workflow
// Task. Its marker with `seq` 0 records the refusal, and `FlushStream` 1 in Workflow Task 2 fails
// with it, also on the run that replays Workflow Task 1 after an eviction. Nobody sends append 1
// again, and a replay delivers the same result.
#[rstest::rstest]
#[tokio::test]
async fn a_refusal_that_no_flush_stream_waits_for_fails_no_completion(
    #[values(
        CompletedBy::Normal,
        CompletedBy::Query,
        CompletedBy::Eviction,
        CompletedBy::Heartbeat
    )]
    end: CompletedBy,
    #[values(Refused::Outage, Refused::NotFound)] refused: Refused,
) {
    let store = match refused {
        Refused::Outage => store(&["s", "t"]).await,
        Refused::NotFound => store(&["t"]).await,
    };
    let failure = match refused {
        Refused::Outage => {
            store.fail(AnyError::store_unavailable("The Store is down"), 1);
            StreamFailure {
                reason: "STREAM_ERROR_REASON_STORE_UNAVAILABLE".to_string(),
                message: "The Store is down".to_string(),
            }
        }
        Refused::NotFound => StreamFailure {
            reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
            message: "Nobody created the Stream".to_string(),
        },
    };
    store.hold_stream("t");
    let batching = Arc::new(BatchingStore::new(store.clone()));
    let t = history(Duration::from_secs(if end == CompletedBy::Heartbeat {
        1
    } else {
        60
    }));
    let mut task = task_of(&t);
    if end == CompletedBy::Query {
        task.queries.insert("q1".to_string(), query());
    }
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(batching.clone());
    opts.responses = vec![ResponseType::Raw(task)];
    opts.eager = Some(Box::new(|completion, t| {
        let ended = command_types(completion).contains(&CommandType::CompleteWorkflowExecution);
        (!ended).then(|| {
            t.add_we_signaled("go", vec![]);
            next_task(t)
        })
    }));
    let run = start(t, opts);
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => {
            let mut commands = vec![append(1, "s")];
            if matches!(end, CompletedBy::Eviction | CompletedBy::Heartbeat) {
                commands.push(append(2, "t"));
            }
            commands.extend(cancelled(1));
            commands
        }
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::SignalWorkflow(_)) => {
            store.release_stream("t");
            vec![flush(1, "s")]
        }
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    let respond = async |activation: &WorkflowActivation| {
        let run_id = activation.run_id.clone();
        let completion = WorkflowActivationCompletion::from_cmds(run_id, workflow(activation));
        run.worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
    };
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&init).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(
        matches!(variants(&resolved)[..], [Job::ResolveActivity(_)]),
        "{resolved:?}"
    );
    // The run holds the refusal before anything completes Workflow Task 1.
    batching.wait_for_answers(1).await;
    respond(&resolved).await;
    let drive = async {
        if end == CompletedBy::Eviction {
            run.worker.request_workflow_eviction(&init.run_id);
            run.drive(&workflow).await;
        }
        run.drive(&workflow).await
    };
    let driven = tokio::time::timeout(Duration::from_secs(30), drive).await;
    let jobs = driven.expect("The run was never evicted");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(*run.failed.lock(), []);
    let sent = run.sent();
    let waits = matches!(end, CompletedBy::Eviction | CompletedBy::Heartbeat);
    assert_eq!(sent[0].force_create_new_workflow_task, waits);
    assert_eq!(
        sent[0].query_responses.len(),
        usize::from(end == CompletedBy::Query)
    );
    let first = markers(&sent[0]).into_iter();
    let kept = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(failure.clone()),
        }],
        ..flush_marker(0, "s", vec![], 0, 1)
    };
    assert_eq!(
        first
            .filter(|marker| marker.stream_id == "s")
            .collect::<Vec<_>>(),
        [kept]
    );
    let results = |jobs: &[Vec<Job>]| -> Vec<Job> {
        let jobs = jobs.concat().into_iter();
        jobs.filter(|job| matches!(job, Job::ResolveStreamFlush(_)))
            .collect()
    };
    let flushed = results(&jobs);
    let [Job::ResolveStreamFlush(result)] = &flushed[..] else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_flush::Status::Failed(reported)) = &result.status else {
        panic!("{result:?}");
    };
    assert_eq!(reported.message, failure.message);
    let to_s = store.requests().into_iter();
    assert_eq!(
        to_s.filter(|(append, _)| append.stream_id == "s").count(),
        1
    );
    let requests = store.requests().len();
    assert_eq!(results(&run.replay(&workflow).await), flushed);
    assert_eq!(store.requests().len(), requests);
}

// The completion that records the outage refusal of Stream "s" leaves no flush of "s"
// unanswered, so it ends the stopped queue. Append 3 to "s" is written while "t" still waits.
#[tokio::test]
async fn a_completion_ends_the_stopped_queue_of_one_stream_while_another_waits() {
    let store = store(&["s", "t"]).await;
    store.fail(AnyError::store_unavailable("The Store is down"), 1);
    store.hold_stream("t");
    let mut opts = StartOpts::new(&store);
    // `FlushStream` 1 comes in the same completion as append 1, so the first failed try of
    // append 1 refuses it.
    opts.configure = |wc| {
        let settings = StreamSettings {
            try_deadline: Duration::from_secs(600),
            outage_deadline: Duration::ZERO,
            ..Default::default()
        };
        wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings).unwrap();
    };
    opts.eager = Some(Box::new(|completion, t| {
        if !completion.force_create_new_workflow_task {
            return None;
        }
        // Only the completion that records the refusal ends the queue of "s".
        if markers(completion).iter().any(|marker| marker.seq == 1) {
            t.add_we_signaled("again", vec![]);
        }
        Some(next_task(t))
    }));
    let run = start(history(Duration::from_secs(1)), opts);
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        // The append to "t" comes after the refusal, so the failure can only hit "s".
        _ if flushes(activation, 1) => vec![append(2, "t")],
        Some(Job::SignalWorkflow(_)) => vec![append(3, "s"), flush(2, "s")],
        _ if flushes(activation, 2) => {
            store.release_stream("t");
            vec![complete()]
        }
        _ => vec![],
    };
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(&workflow)).await;
    let jobs = driven.expect("The run was never evicted");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(run.sent()[0].force_create_new_workflow_task);
    assert_eq!(bodies(&store, "s"), [3], "{jobs:?}");
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(jobs.last().unwrap(), &[flushed(2, offset)], "{jobs:?}");
    assert_eq!(bodies(&store, "t"), [2]);
    let requests = store.requests().into_iter();
    let to_s = requests.filter(|(append, _)| append.stream_id == "s");
    assert_eq!(to_s.count(), 2);
}

// A consumer that drops a flush with no answer leaves Core with no record of what the Store
// wrote. The Workflow Task fails at its heartbeat, and its retry sends the append again.
#[tokio::test]
async fn a_flush_that_the_store_drops_fails_the_task_at_its_heartbeat() {
    let store = store(&["s"]).await;
    let batching = Arc::new(BatchingStore::new(store.clone()));
    batching.drop_a_flush();
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(batching.clone());
    opts.fails = 1;
    let run = start(history(Duration::from_secs(1)), opts);
    let drive = run.drive(|_| vec![append(1, "s")]);
    let driven = tokio::time::timeout(Duration::from_secs(30), drive).await;
    assert_eq!(driven.expect("The run was never evicted").len(), 1);
    let message = format!(
        "StreamStoreUnavailable: The consumer of Stream \"s\" on Store \"{STORE}\" ended with no \
         answer"
    );
    let failed = run.failed.lock().clone();
    assert_eq!(
        failed,
        [(
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            message
        )]
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// Core evicts a run only after it reports the failed Workflow Task. A consumer that still
// writes as the failed attempt would race the retry, so the run stops its consumers first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_task_stops_its_consumers_before_core_reports_it() {
    let store = store(&["a", "c"]).await;
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = long_try_deadline;
    // The hook blocks the report. Stream "a" stays held, so the call of append 2 can only end by
    // the stop of its consumer.
    opts.on_fail = |store| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while store.pending_calls() > 0 {
            assert!(
                Instant::now() < deadline,
                "The run didn't stop its consumer"
            );
            std::thread::yield_now();
        }
    };
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let workflow: Workflow = |_| vec![append(1, "c"), flush(1, "c"), append(2, "a")];
    respond(&run.worker, &init, workflow).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(flushes(&resolved, 1), "{resolved:?}");
    store.wait_until(|store| store.pending_calls() == 1).await;
    let failed = WorkflowActivationCompletion::fail(resolved.run_id, "boom".into(), None);
    run.worker
        .complete_workflow_activation(failed)
        .await
        .unwrap();
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(|_| vec![])).await;
    assert!(driven.expect("The run was never evicted").is_empty());
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.failed.lock().len(), 1);
}

// The marker of a refusal holds no offset. So the completion after a failed `FlushStream` also
// records a marker with `seq` 0, which gives a later Worker the offset of the last Record.
#[tokio::test]
async fn a_completion_after_a_failed_flush_records_the_last_offset() {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    // Append 2 has no Record, so the check before the push refuses it.
    let no_record = AppendToStream {
        seq: 2,
        stream: stream_ref("s"),
        bodies: vec![],
    };
    let commands = vec![append(1, "s"), no_record.into(), flush(1, "s")];
    let completion = WorkflowActivationCompletion::from_cmds(init.run_id.clone(), commands);
    run.worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    let refused = run.worker.poll_workflow_activation().await.unwrap();
    assert!(flushes(&refused, 1), "{refused:?}");
    respond(&run.worker, &refused, |_| vec![timer(1)]).await;
    run.worker.request_workflow_eviction(&init.run_id);
    run.drive(|_| vec![]).await;
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sent:?}");
    };
    let markers = markers(completion);
    let [refusal, mark] = &markers[..] else {
        panic!("{markers:?}");
    };
    assert!(matches!(
        refusal.result,
        Some(stream_flush_marker_data::Result::Failure(_))
    ));
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(*mark, flush_marker(0, "s", offset, 0, 2));
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// An eviction completes the Workflow Task that an unanswered append keeps open, with a forced
// new task. Its marker with `seq` 0 records mark 0, so the next run pushes the append again.
#[tokio::test]
async fn an_eviction_completes_a_task_that_an_unanswered_append_keeps_open() {
    let store = store(&["s"]).await;
    store.hold();
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    opts.configure = long_try_deadline;
    let run = start(history(Duration::from_secs(60)), opts);
    let first = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &first, |_| vec![append(1, "s")]).await;
    store.wait_until(|store| store.pending_calls() == 1).await;
    run.worker.request_workflow_eviction(&first.run_id);
    assert_eq!(run.drive(|_| vec![]).await.len(), 0);
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert!(completion.force_create_new_workflow_task);
    assert_eq!(markers(completion), [flush_marker(0, "s", vec![], 0, 0)]);
    // The call that the Store holds ended with its consumer.
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release();
    assert_eq!(store.records("s"), []);
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// An eviction while a Local Activity runs reports a completion whose only output is the marker
// of an append that the Store wrote. Without it the replay would push that append again.
#[tokio::test]
async fn an_eviction_reports_the_marker_of_settled_appends() {
    let store = store(&["s"]).await;
    let batching = Arc::new(BatchingStore::new(store.clone()));
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(batching.clone());
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    let first = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &first, |_| {
        vec![append(1, "s"), local_activity(1)]
    })
    .await;
    // The answer and then the eviction request reach the run as local inputs, in that order.
    batching.wait_for_answers(1).await;
    run.worker.request_workflow_eviction(&first.run_id);
    run.drive(|_| vec![]).await;
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert!(completion.force_create_new_workflow_task);
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(
        markers(completion),
        [flush_marker(0, "s", offset.clone(), 0, 1)]
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// The Store refuses an append after the completion at the heartbeat, with no `FlushStream`
// after it. The next Workflow Task completes normally and records the refusal in its marker with
// `seq` 0, and `FlushStream` 1 in the Workflow Task after it fails with it.
#[tokio::test]
async fn a_refusal_after_a_heartbeat_goes_to_the_next_flush_stream() {
    let store = store(&[]).await;
    let batching = Arc::new(BatchingStore::new(store.clone()));
    store.hold();
    let heartbeat = Arc::new(Notify::new());
    let t = history(Duration::from_secs(1));
    let first = task_of(&t);
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(batching.clone());
    opts.tasks = Some(receiver);
    let reported = heartbeat.clone();
    opts.eager = Some(Box::new(move |completion, t| {
        if completion.force_create_new_workflow_task {
            reported.notify_one();
            return None;
        }
        let ended = command_types(completion).contains(&CommandType::CompleteWorkflowExecution);
        (!ended).then(|| {
            t.add_we_signaled("flush", vec![]);
            next_task(t)
        })
    }));
    let run = start(t, opts);
    tasks.send(first).unwrap();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "missing")],
        Some(Job::SignalWorkflow(signal)) if signal.signal_name == "flush" => {
            vec![flush(1, "missing")]
        }
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    let next = async {
        heartbeat.notified().await;
        store.release();
        batching.wait_for_answers(1).await;
        // The request of `cached_workflows` follows the refusal through the run's local inputs,
        // so the run holds the refusal before Workflow Task 2 arrives.
        run.worker.cached_workflows().await;
        let task = {
            let mut t = run.history.lock();
            t.add_we_signaled("go", vec![]);
            next_task(&mut t)
        };
        tasks.send(task).unwrap();
        std::future::pending::<()>().await
    };
    let driven = async {
        tokio::select! {
            jobs = run.drive(workflow) => jobs,
            () = next => unreachable!(),
        }
    };
    let jobs = tokio::time::timeout(Duration::from_secs(30), driven)
        .await
        .expect("The run was never evicted");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(*run.failed.lock(), []);
    let sent = run.sent();
    let [heartbeat, normal, ended] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert_eq!(
        markers(heartbeat),
        [flush_marker(0, "missing", vec![], 0, 0)]
    );
    let not_found = StreamFailure {
        reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
        message: "Nobody created the Stream".to_string(),
    };
    let kept = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(not_found.clone()),
        }],
        ..flush_marker(0, "missing", vec![], 0, 1)
    };
    assert_eq!(markers(normal), [kept]);
    let results: Vec<_> = markers(ended)
        .into_iter()
        .map(|marker| marker.result)
        .collect();
    let [Some(stream_flush_marker_data::Result::Failure(failure))] = &results[..] else {
        panic!("{jobs:?}");
    };
    assert_eq!(failure.message, not_found.message);
    assert_eq!(store.requests().len(), 1);
}

// A query answer completes the Workflow Task and sends the command that ends the Workflow. So
// the query waits until the Store has answered every append before that command, or until the
// heartbeat drops them.
#[tokio::test]
async fn a_query_waits_while_the_last_command_waits_for_its_appends() {
    let store = store(&["s", "t"]).await;
    let batching = Arc::new(BatchingStore::new(store.clone()));
    store.hold_stream("t");
    let t = history(Duration::from_secs(60));
    let mut task = task_of(&t);
    task.queries.insert("q1".to_string(), query());
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(batching.clone());
    opts.responses = vec![ResponseType::Raw(task)];
    opts.served = None;
    let (written, at_completion) = (store.clone(), Arc::new(Mutex::new(vec![])));
    let seen = at_completion.clone();
    opts.eager = Some(Box::new(move |_, _| {
        seen.lock().push(bodies(&written, "t"));
        None
    }));
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "t"), complete()],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        _ => vec![],
    };
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, workflow).await;
    let release = async {
        // The answer for "s" reaches the run as a local input before the one for "t".
        batching.wait_for_answers(1).await;
        store.release_stream("t");
        std::future::pending::<()>().await
    };
    let asked = tokio::select! {
        asked = run.worker.poll_workflow_activation() => asked.unwrap(),
        () = release => unreachable!(),
    };
    assert!(
        matches!(variants(&asked)[..], [Job::QueryWorkflow(_)]),
        "{asked:?}"
    );
    respond(&run.worker, &asked, workflow).await;
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert_eq!(completion.query_responses.len(), 1);
    let end = [CommandType::CompleteWorkflowExecution];
    assert_eq!(command_types(completion), end);
    assert_eq!(*at_completion.lock(), [vec![2]]);
}

// An eviction while the command that ends the Workflow waits for its appends reports no
// completion, since that would send the command. The server times the task out instead.
#[tokio::test]
async fn an_eviction_reports_nothing_while_the_last_command_waits() {
    let store = store(&["s"]).await;
    store.hold();
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    opts.configure = long_try_deadline;
    let run = start(history(Duration::from_secs(60)), opts);
    let first = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &first, |_| vec![append(1, "s"), complete()]).await;
    store.wait_until(|store| store.pending_calls() == 1).await;
    run.worker.request_workflow_eviction(&first.run_id);
    assert_eq!(run.drive(|_| vec![]).await.len(), 0);
    assert_eq!(run.sent().len(), 0);
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release();
    assert_eq!(store.records("s"), []);
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A replay drops the appends that the flush markers of a completed Workflow Task settle, here
// `FlushStream` 1 for Stream "s" and `seq` 0 for "t". A legacy query first replays the run.
#[tokio::test]
async fn a_new_worker_pushes_no_append_of_a_completed_task() {
    let store = store(&["s", "t"]).await;
    let reported = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    let report = reported.clone();
    opts.eager = Some(Box::new(move |_, _| {
        report.notify_one();
        None
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "t"), flush(1, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    let leave = async {
        reported.notified().await;
        run.worker.request_workflow_eviction(&run_id);
        std::future::pending::<()>().await
    };
    let first = tokio::select! {
        jobs = run.drive(workflow) => jobs,
        () = leave => unreachable!(),
    };
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(store.requests().len(), 2, "{first:?}");

    let t = run.history.lock().clone();
    let mut legacy = task_of(&t);
    legacy.query = Some(query());
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    tasks.send(legacy).unwrap();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.legacy_queries = 1;
    let taken_over = start(t, opts);
    let mut replayed = vec![];
    loop {
        let activation = taken_over.worker.poll_workflow_activation().await.unwrap();
        respond(&taken_over.worker, &activation, workflow).await;
        let asked = matches!(activation.jobs[0].variant, Some(Job::QueryWorkflow(_)));
        replayed.push(variants(&activation));
        if asked {
            break;
        }
    }
    assert_eq!(replayed.len(), 3, "{replayed:?}");
    assert_eq!(store.requests().len(), 2);
    {
        let mut t = taken_over.history.lock();
        t.add_we_signaled("go", vec![]);
        tasks.send(next_task(&mut t)).unwrap();
    }
    let jobs = taken_over.drive(workflow).await;
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    assert!(
        matches!(&jobs[..], [signal] if matches!(signal[..], [Job::SignalWorkflow(_)])),
        "{jobs:?}"
    );
    assert_eq!(store.requests().len(), 2);
    assert_eq!(
        (bodies(&store, "s"), bodies(&store, "t")),
        (vec![1], vec![2])
    );
}

// Another Worker completes Workflow Task 2 while the cached run has `FlushStream` 1 in flight.
// The run fails Workflow Task 3 before any activation, and the retry replays from History.
#[rstest::rstest]
#[case::with_the_result(true)]
#[case::without_the_result(false)]
#[tokio::test]
async fn a_cached_run_that_missed_a_task_with_a_flush_in_flight_replays_from_history(
    #[case] delivered: bool,
) {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let batching = Arc::new(BatchingStore::new(store.clone()));
    let heartbeat = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(batching.clone());
    opts.configure = long_try_deadline;
    opts.fails = 1;
    let reported = heartbeat.clone();
    // The server creates Workflow Task 2 for the completion at the heartbeat, and the other Worker
    // takes it.
    opts.eager = Some(Box::new(move |completion, t| {
        if completion.force_create_new_workflow_task {
            t.add_workflow_task_scheduled_and_started();
            reported.notify_one();
        }
        None
    }));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    opts.tasks = Some(receiver);
    let t = history(Duration::from_secs(1));
    tasks.send(task_of(&t)).unwrap();
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    let other_worker = async {
        heartbeat.notified().await;
        store.release_stream("s");
        // Append 1 and flush 1 each receive an answer.
        batching.wait_for_answers(2).await;
        if !delivered {
            // The other Worker completes Workflow Task 2 at its heartbeat, before an answer comes.
            store.hold_stream("s");
        }
        let mut t = run.history.lock().clone();
        if delivered {
            // On a slow machine, the other Worker's heartbeat must not be due before its answer.
            t.modify_event(1, |started| {
                if let Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) =
                    &mut started.attributes
                {
                    a.workflow_task_timeout = Some(Duration::from_secs(60).try_into().unwrap());
                }
            });
        }
        let run_id = t.get_orig_run_id().to_string();
        let completed = Arc::new(Notify::new());
        let mut opts = StartOpts::new(&store);
        opts.responses = vec![ResponseType::Raw(task_of(&t))];
        opts.configure = long_try_deadline;
        let reported = completed.clone();
        opts.eager = Some(Box::new(move |_, _| {
            reported.notify_one();
            None
        }));
        let other = start(t, opts);
        let leave = async {
            completed.notified().await;
            other.worker.request_workflow_eviction(&run_id);
            std::future::pending::<()>().await
        };
        tokio::select! {
            _ = other.drive(workflow) => {}
            () = leave => unreachable!(),
        }
        other.worker.drain_pollers_and_shutdown_ref().await;
        // A held call of the other Worker ended with its consumer.
        store.wait_until(|store| store.pending_calls() == 0).await;
        store.release_stream("s");
        let mut t = other.history.lock().clone();
        t.add_we_signaled("done", vec![]);
        tasks.send(next_task(&mut t)).unwrap();
        t
    };
    let (cached, mut t) = tokio::join!(run.drive(workflow), other_worker);
    assert!(
        matches!(&cached[..], [init] if matches!(init[..], [Job::InitializeWorkflow(_)])),
        "{cached:?}"
    );
    let failed = run.failed.lock().clone();
    let [(cause, message)] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert_ne!(
        *cause,
        WorkflowTaskFailedCause::NonDeterministicError,
        "{failed:?}"
    );
    // The run fails at the result of flush 1 in History if there is one, and else at the Workflow
    // Task that it missed.
    let cause_text = match delivered {
        true => "result of Stream flush 1",
        false => "which this run didn't complete",
    };
    assert!(message.contains(cause_text), "{failed:?}");

    t.add_workflow_task_failed_with_failure(*cause, Default::default());
    t.add_workflow_task_scheduled_and_started();
    let mut retry = task_of(&t);
    retry.attempt = 2;
    tasks.send(retry).unwrap();
    let replayed = run.drive(workflow).await;
    drop(tasks);
    run.worker.drain_pollers_and_shutdown_ref().await;
    let offset = store.records("s")[0].offset.clone();
    // The retry replays the result of flush 1 if History has it. Else flush 1 goes live, and its
    // answer can come with the Signal.
    match &replayed[..] {
        [_, result, signal] if delivered => {
            assert_eq!(*result, [flushed(1, offset)]);
            assert!(
                matches!(signal[..], [Job::SignalWorkflow(_)]),
                "{replayed:?}"
            );
        }
        [_, signal] if !delivered => {
            assert!(matches!(signal[0], Job::SignalWorkflow(_)), "{replayed:?}");
        }
        _ => panic!("{replayed:?}"),
    }
    let last = command_types(run.sent().last().unwrap());
    assert_eq!(last.last(), Some(&CommandType::CompleteWorkflowExecution));
    assert_eq!(bodies(&store, "s"), [1]);
}

// Another Worker completes Workflow Task 2, and then a legacy query reaches the cached run. A
// query can't fail a Workflow Task, so the run answers it and fails Workflow Task 3.
#[tokio::test]
async fn a_cached_run_that_missed_a_task_fails_the_task_after_a_legacy_query() {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let heartbeat = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    opts.fails = 1;
    opts.legacy_queries = 1;
    let reported = heartbeat.clone();
    // The server creates Workflow Task 2 for the completion at the heartbeat, and the other Worker
    // takes it.
    opts.eager = Some(Box::new(move |completion, t| {
        if completion.force_create_new_workflow_task {
            t.add_workflow_task_scheduled_and_started();
            reported.notify_one();
        }
        None
    }));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    opts.tasks = Some(receiver);
    let t = history(Duration::from_secs(1));
    tasks.send(task_of(&t)).unwrap();
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    let other_worker = async {
        heartbeat.notified().await;
        // The run's own answer for append 1 arrives and waits for the next Workflow Task.
        store.release_stream("s");
        let mut t = run.history.lock().clone();
        t.add_workflow_task_completed();
        let completed = t.current_event_id();
        add_marker(&mut t, completed, &flush_marker(0, "s", vec![7], 0, 1));
        let mut legacy = task_of(&t);
        legacy.query = Some(query());
        // The server sends a query with no Workflow Task of its own.
        legacy.started_event_id = 0;
        tasks.send(legacy).unwrap();
        t
    };
    let to_the_query = async {
        loop {
            let activation = run.worker.poll_workflow_activation().await.unwrap();
            respond(&run.worker, &activation, workflow).await;
            if matches!(activation.jobs[0].variant, Some(Job::QueryWorkflow(_))) {
                break;
            }
        }
    };
    let ((), mut t) = tokio::join!(to_the_query, other_worker);
    t.add_we_signaled("go", vec![]);
    tasks.send(next_task(&mut t)).unwrap();
    let cached = run.drive(workflow).await;
    drop(tasks);
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(cached.is_empty(), "{cached:?}");
    let failed = run.failed.lock().clone();
    let [(cause, message)] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert_ne!(
        *cause,
        WorkflowTaskFailedCause::NonDeterministicError,
        "{failed:?}"
    );
    assert!(
        message.contains("which this run didn't complete"),
        "{failed:?}"
    );
}

// As above, with `FlushStream` 1 queued on the cached run, whose Store doesn't answer. The other
// Worker's Store answers, and Workflow Task 2 records the result of flush 1. The cached run can't
// apply that result when the legacy query reaches it, and an answer from its own state would
// contradict History. So the query receives no answer, the run leaves the cache, and Workflow Task
// 3 replays from History.
#[tokio::test]
async fn a_legacy_query_evicts_a_cached_run_that_missed_a_flush_result() {
    let held = store(&["s"]).await;
    held.hold_stream("s");
    let store = store(&["s"]).await;
    let heartbeat = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&held);
    opts.configure = long_try_deadline;
    let reported = heartbeat.clone();
    // The server creates Workflow Task 2 for the completion at the heartbeat, and the other Worker
    // takes it.
    opts.eager = Some(Box::new(move |completion, t| {
        if completion.force_create_new_workflow_task {
            t.add_workflow_task_scheduled_and_started();
            reported.notify_one();
        }
        None
    }));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    opts.tasks = Some(receiver);
    let t = history(Duration::from_secs(1));
    tasks.send(task_of(&t)).unwrap();
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    let other_worker = async {
        heartbeat.notified().await;
        let mut t = run.history.lock().clone();
        // On a slow machine, the other Worker's heartbeat must not be due before its answer.
        t.modify_event(1, |started| {
            if let Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) =
                &mut started.attributes
            {
                a.workflow_task_timeout = Some(Duration::from_secs(60).try_into().unwrap());
            }
        });
        let run_id = t.get_orig_run_id().to_string();
        let completed = Arc::new(Notify::new());
        let mut opts = StartOpts::new(&store);
        opts.responses = vec![ResponseType::Raw(task_of(&t))];
        let reported = completed.clone();
        opts.eager = Some(Box::new(move |_, _| {
            reported.notify_one();
            None
        }));
        let other = start(t, opts);
        let leave = async {
            completed.notified().await;
            other.worker.request_workflow_eviction(&run_id);
            std::future::pending::<()>().await
        };
        tokio::select! {
            _ = other.drive(workflow) => {}
            () = leave => unreachable!(),
        }
        other.worker.drain_pollers_and_shutdown_ref().await;
        let recorded: Vec<_> = other.sent().iter().flat_map(markers).collect();
        assert!(
            recorded.iter().any(|marker| marker.seq == 1),
            "{recorded:?}"
        );
        let mut t = other.history.lock().clone();
        let mut legacy = task_of(&t);
        legacy.query = Some(query());
        // The server sends a query with no Workflow Task of its own.
        legacy.started_event_id = 0;
        tasks.send(legacy).unwrap();
        t.add_we_signaled("go", vec![]);
        tasks.send(next_task(&mut t)).unwrap();
    };
    let cached = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow));
    let (cached, ()) = tokio::join!(cached, other_worker);
    let cached = cached.expect("The run never left the cache");
    assert!(
        matches!(&cached[..], [init] if matches!(init[..], [Job::InitializeWorkflow(_)])),
        "{cached:?}"
    );
    let replayed = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    let replayed = replayed.expect("Workflow Task 3 didn't replay");
    drop(tasks);
    run.worker.drain_pollers_and_shutdown_ref().await;
    let offset = store.records("s")[0].offset.clone();
    assert!(
        matches!(&replayed[..], [init, result, signal]
            if matches!(init[..], [Job::InitializeWorkflow(_)])
                && *result == [flushed(1, offset)]
                && matches!(signal[..], [Job::SignalWorkflow(_)])),
        "{replayed:?}"
    );
    let last = command_types(run.sent().last().unwrap());
    assert_eq!(last.last(), Some(&CommandType::CompleteWorkflowExecution));
}

// A task that has only an Update holds its Stream commands until Workflow code accepts the
// Update. Held commands then go live in command order, before a later command of their Stream.
#[tokio::test]
async fn held_commands_go_live_in_order_before_a_new_one() {
    let store = store(&["s"]).await;
    // Core never writes a completed Workflow Task with appends and no marker, so this History is
    // built by hand.
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    t.add_workflow_task_scheduled_and_started();
    let mut task = task_of(&t);
    task.add_update_request("u", t.current_event_id() - 1);
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task)];
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => {
            vec![append(1, "s"), append(2, "s"), append(3, "s")]
        }
        Some(Job::DoUpdate(_)) => vec![
            update_response(activation, update_response::Response::Accepted(())),
            append(4, "s"),
            flush(1, "s"),
        ],
        Some(Job::ResolveStreamFlush(_)) => {
            let completed = UpdateResponse {
                protocol_instance_id: "u".to_string(),
                response: Some(update_response::Response::Completed(Payload::default())),
            };
            vec![completed.into(), complete()]
        }
        _ => vec![],
    };
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(bodies(&store, "s"), [1, 2, 3, 4]);
}

/// The Workflow Task that a new Worker receives for a run whose append is unanswered.
#[derive(Clone, Copy, Debug)]
enum TakenOverAt {
    ASignal,
    /// A task with only an Update, which Workflow code accepts.
    AnAcceptedUpdate,
    /// A task with only an Update, which Workflow code rejects. Its completion forces a new task,
    /// which has a Signal.
    ARejectedUpdate,
    /// Workflow Task 3. The first Worker completed Workflow Task 2, whose flush of Stream "b"
    /// settles the held append.
    ALaterTask,
}

// A new Worker pushes only the appends above the marks in History, with the first Worker's
// attempt and request id. In a task with only an Update, it waits until the Update is accepted.
#[rstest::rstest]
#[case::a_signal(TakenOverAt::ASignal)]
#[case::an_accepted_update(TakenOverAt::AnAcceptedUpdate)]
#[case::a_rejected_update(TakenOverAt::ARejectedUpdate)]
#[case::a_later_task(TakenOverAt::ALaterTask)]
#[tokio::test]
async fn a_new_worker_pushes_only_the_appends_that_history_does_not_settle(
    #[case] at: TakenOverAt,
) {
    let store = store(&["a", "b"]).await;
    store.hold_stream("b");
    let later = matches!(at, TakenOverAt::ALaterTask);
    let heartbeat = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    let (reported, released) = (heartbeat.clone(), store.clone());
    // The server holds the next Workflow Task back for the new Worker.
    opts.eager = Some(Box::new(move |completion, t| {
        let forced = completion.force_create_new_workflow_task;
        if later && forced {
            released.release_stream("b");
            t.add_we_signaled("go", vec![]);
            return Some(next_task(t));
        }
        assert_eq!(forced, !later);
        match at {
            TakenOverAt::ASignal => t.add_we_signaled("go", vec![]),
            TakenOverAt::ALaterTask => t.add_we_signaled("done", vec![]),
            TakenOverAt::AnAcceptedUpdate | TakenOverAt::ARejectedUpdate => {}
        }
        t.add_workflow_task_scheduled_and_started();
        reported.notify_one();
        None
    }));
    let run = start(history(Duration::from_secs(1)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "b"), append(2, "a"), flush(1, "a")],
        Some(Job::DoUpdate(_)) if matches!(at, TakenOverAt::AnAcceptedUpdate) => vec![
            update_response(activation, update_response::Response::Accepted(())),
            flush(2, "b"),
        ],
        Some(Job::DoUpdate(_)) => vec![update_response(
            activation,
            update_response::Response::Rejected(Default::default()),
        )],
        Some(Job::SignalWorkflow(signal)) if signal.signal_name == "done" => vec![complete()],
        Some(Job::SignalWorkflow(_)) => vec![flush(2, "b")],
        Some(Job::ResolveStreamFlush(result)) if result.seq == 2 && !later => vec![complete()],
        _ => vec![],
    };
    let leave = async {
        heartbeat.notified().await;
        run.worker.request_workflow_eviction(&run_id);
        std::future::pending::<()>().await
    };
    let first = tokio::select! {
        jobs = run.drive(workflow) => jobs,
        () = leave => unreachable!(),
    };
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(first.len(), if later { 4 } else { 2 }, "{first:?}");
    let offset = store.records("a")[0].offset.clone();
    let heartbeat = &run.sent()[0];
    assert_eq!(
        markers(heartbeat),
        [
            flush_marker(1, "a", offset, 1, 2),
            flush_marker(0, "b", vec![], 0, 0)
        ]
    );
    // The first Worker's call ended with its consumer, before the Store wrote it.
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("b");

    let history = run.history.lock().clone();
    let mut task = task_of(&history);
    if matches!(
        at,
        TakenOverAt::AnAcceptedUpdate | TakenOverAt::ARejectedUpdate
    ) {
        task.add_update_request("u", history.current_event_id() - 1);
    }
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task)];
    opts.served = Some(Box::new(|_, t| {
        t.add_we_signaled("go", vec![]);
        Some(next_task(t))
    }));
    let taken_over = start(history, opts);
    taken_over.drive(workflow).await;
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    let forced = taken_over
        .sent()
        .iter()
        .any(|sent| sent.force_create_new_workflow_task);
    assert_eq!(forced, matches!(at, TakenOverAt::ARejectedUpdate));
    assert_eq!(
        (bodies(&store, "a"), bodies(&store, "b")),
        (vec![2], vec![1])
    );
    let requests = store.requests();
    let to = |id: &str| -> Vec<_> {
        let requests = requests.iter();
        requests
            .filter(|(append, _)| append.stream_id == id)
            .collect()
    };
    assert_eq!(to("a").len(), 1);
    let to_b = to("b");
    assert_eq!(to_b.len(), if later { 1 } else { 2 }, "{requests:?}");
    assert!(to_b.iter().all(|request| *request == to_b[0]));
    let (append, _) = to_b[0];
    let kind = append
        .producer
        .as_ref()
        .and_then(|producer| producer.kind.as_ref());
    let Some(ProducerKind::Workflow(WorkflowProducer {
        attempt: Some(task),
        ..
    })) = kind
    else {
        panic!("{append:?}");
    };
    assert_eq!((task.started_event_id, task.attempt), (3, 1));
}

// An eviction records the last answered append in a marker with `seq` 0. A new Worker sends
// only the held append after it, with the request id of its first try.
#[tokio::test]
async fn a_new_worker_sends_only_the_appends_after_the_last_answer() {
    let appends = 6;
    let store = store(&["s"]).await;
    store.hold_from(appends);
    let batching = Arc::new(BatchingStore::reading(store.clone(), 1));
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(batching.clone());
    // The server holds Workflow Task 2 back for the new Worker.
    opts.eager = Some(Box::new(|completion, t| {
        assert!(completion.force_create_new_workflow_task);
        t.add_workflow_task_scheduled_and_started();
        None
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = move |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => (1..=appends)
            .map(|seq| append(u32::try_from(seq).unwrap(), "s"))
            .chain([local_activity(1)])
            .collect(),
        Some(Job::ResolveActivity(_)) => vec![complete()],
        _ => vec![],
    };
    // Nobody runs the Local Activity on the first Worker.
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let completion = WorkflowActivationCompletion::from_cmds(init.run_id.clone(), workflow(&init));
    run.worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    // The answers and then the eviction request reach the run as local inputs, in that order.
    batching.wait_for_answers(appends - 1).await;
    run.worker.request_workflow_eviction(&init.run_id);
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let answered = store.records("s");
    let last = answered.last().unwrap().offset.clone();
    let mark = u32::try_from(appends - 1).unwrap();
    let marker = flush_marker(0, "s", last.clone(), 0, mark);
    assert_eq!(markers(&run.sent()[0]), [marker]);
    // The first Worker's call ended with its consumer, before the Store wrote it.
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release();

    let history = run.history.lock().clone();
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task_of(&history))];
    let taken_over = start(history, opts);
    let mut rng = StdRng::seed_from_u64(0);
    tokio::select! {
        _ = taken_over.drive(workflow) => {}
        () = complete_local_activities(&taken_over.worker, &mut rng) => unreachable!(),
    }
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    let seqs: Vec<u8> = (1..=appends)
        .map(|seq| u8::try_from(seq).unwrap())
        .collect();
    assert_eq!(bodies(&store, "s"), seqs);
    let requests = store.requests();
    let [.., held, sent_again] = &requests[..] else {
        panic!("{requests:?}");
    };
    assert_eq!(requests.len(), appends + 1);
    assert_eq!(held, sent_again);
}

// A completion at the heartbeat records, in its marker with `seq` 0, only the first refusal
// that the next `FlushStream` reports. A new Worker fails `FlushStream` 2 with it from History.
#[tokio::test]
async fn a_refusal_outlives_a_heartbeat_until_a_flush_reports_it() {
    let store = store(&[]).await;
    let heartbeat = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    let reported = heartbeat.clone();
    opts.eager = Some(Box::new(move |completion, t| {
        assert!(completion.force_create_new_workflow_task);
        t.add_workflow_task_scheduled_and_started();
        reported.notify_one();
        None
    }));
    let run = start(history(Duration::from_secs(1)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![
            append(1, "missing"),
            append(2, "missing"),
            flush(1, "missing"),
            append(3, "missing"),
            append(4, "missing"),
            local_activity(1),
        ],
        Some(Job::ResolveActivity(_)) => vec![flush(2, "missing")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    // Nobody runs the Local Activity on the first Worker.
    let leave = async {
        heartbeat.notified().await;
        run.worker.request_workflow_eviction(&run_id);
        std::future::pending::<()>().await
    };
    tokio::select! {
        _ = run.drive(workflow) => {}
        () = leave => unreachable!(),
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.failed.lock().len(), 0);
    let not_found = StreamFailure {
        reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
        message: "Nobody created the Stream".to_string(),
    };
    let reported = StreamFlushMarkerData {
        result: Some(stream_flush_marker_data::Result::Failure(not_found.clone())),
        ..flush_marker(1, "missing", vec![], 1, 2)
    };
    let kept = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 3,
            failure: Some(not_found),
        }],
        ..flush_marker(0, "missing", vec![], 0, 4)
    };
    assert_eq!(markers(&run.sent()[0]), [reported, kept]);

    let history = run.history.lock().clone();
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task_of(&history))];
    let taken_over = start(history, opts);
    let mut rng = StdRng::seed_from_u64(0);
    let jobs = tokio::select! {
        jobs = taken_over.drive(workflow) => jobs,
        () = complete_local_activities(&taken_over.worker, &mut rng) => unreachable!(),
    };
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(taken_over.failed.lock().len(), 0);
    let Some([Job::ResolveStreamFlush(result)]) = jobs.last().map(|jobs| &jobs[..]) else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_flush::Status::Failed(failure)) = &result.status else {
        panic!("{result:?}");
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        panic!("{failure:?}");
    };
    assert_eq!(info.r#type, "stream_not_found");
    assert_eq!(store.requests().len(), 4);
}

// History records the refusal of append 2 and no result of `FlushStream` 1, which comes between
// appends 1 and 2. On a new Worker flush 1 succeeds, and flush 2 fails with the refusal.
#[tokio::test]
async fn a_refusal_from_history_goes_to_the_flush_that_covers_its_append() {
    let store = store(&["s"]).await;
    let offset = 43u64.to_be_bytes().to_vec();
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    let completed = t.current_event_id();
    let not_found = StreamFailure {
        reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
        message: "Nobody created the Stream".to_string(),
    };
    let marker = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 2,
            failure: Some(not_found),
        }],
        ..flush_marker(0, "s", offset.clone(), 0, 2)
    };
    add_marker(&mut t, completed, &marker);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let run = start(t, StartOpts::new(&store));
    // Flush 1 can be answered before Workflow Task 2 has its first activation, so its result can
    // come with the Signal.
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s"), append(2, "s")],
        _ if flushes(activation, 1) => vec![flush(2, "s")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let results: Vec<Job> = jobs
        .concat()
        .into_iter()
        .filter(|job| matches!(job, Job::ResolveStreamFlush(_)))
        .collect();
    let [first, Job::ResolveStreamFlush(second)] = &results[..] else {
        panic!("{jobs:?}");
    };
    assert_eq!(*first, flushed(1, offset));
    let Some(resolve_stream_flush::Status::Failed(failure)) = &second.status else {
        panic!("{second:?}");
    };
    assert_eq!(failure.message, "Nobody created the Stream");
    assert_eq!(store.requests(), []);
}

// The Store answers flush 2 before flush 1, so History has their markers in that order. Changed
// Workflow code issues `FlushStream` 2 only after the result of flush 1, and the replay fails.
#[tokio::test]
async fn a_flush_issued_in_a_later_activation_than_in_history_fails_the_replay() {
    let store = store(&["s", "t"]).await;
    store.hold_stream("s");
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => {
            vec![append(1, "s"), flush(1, "s"), append(2, "t"), flush(2, "t")]
        }
        _ if flushes(activation, 2) => {
            store.release_stream("s");
            vec![]
        }
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    run.drive(&workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let changed: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s"), append(2, "t")],
        _ if flushes(activation, 1) => vec![flush(2, "t")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let mut opts = StartOpts::new(&store);
    opts.replay = true;
    let replay = start(run.history.lock().clone(), opts);
    let (jobs, evicted) = drive_until_evicted(&replay.worker, changed).await;
    replay.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(evicted, Some(EvictionReason::Nondeterminism), "{jobs:?}");
}

// Without its marker with `seq` 0, a Workflow Task that completes at its heartbeat with only an
// append has no command in History, and a replay would push the append again.
#[tokio::test]
async fn a_task_that_completes_at_its_heartbeat_replays_its_appends_once() {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    let heartbeat = Arc::new(Notify::new());
    let reported = heartbeat.clone();
    opts.eager = Some(Box::new(move |completion, t| {
        let forced = completion.force_create_new_workflow_task;
        forced.then(|| {
            reported.notify_one();
            next_task(t)
        })
    }));
    let run = start(history(Duration::from_millis(200)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), local_activity(1)],
        Some(Job::ResolveActivity(_)) => vec![complete()],
        _ => vec![],
    };
    // The Local Activity runs until the heartbeat completion is reported. Then the Worker goes
    // away during Workflow Task 2.
    let leave = async {
        heartbeat.notified().await;
        run.worker.request_workflow_eviction(&run_id);
        complete_local_activities(&run.worker, &mut StdRng::seed_from_u64(0)).await
    };
    let first = tokio::select! {
        jobs = run.drive(workflow) => jobs,
        () = leave => unreachable!(),
    };
    assert_eq!(first.len(), 1, "{first:?}");
    run.worker.drain_pollers_and_shutdown_ref().await;
    let heartbeat = &run.sent()[0];
    assert!(heartbeat.force_create_new_workflow_task);

    // A new Worker replays both Workflow Tasks and runs the Local Activity again.
    let history = run.history.lock().clone();
    let taken_over = start(history, StartOpts::new(&store));
    let mut rng = StdRng::seed_from_u64(1);
    let replayed = tokio::select! {
        jobs = taken_over.drive(workflow) => jobs,
        () = complete_local_activities(&taken_over.worker, &mut rng) => unreachable!(),
    };
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    assert!(
        matches!(replayed.last().unwrap()[..], [Job::ResolveActivity(_)]),
        "{replayed:?}"
    );
    assert_eq!(bodies(&store, "s"), [1]);
    assert_eq!(store.requests().len(), 1);
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(
        markers(&run.sent()[0]),
        [flush_marker(0, "s", offset.clone(), 0, 1)]
    );
}

// Workflow Task 1 completes at its heartbeat with no command, and the Local Activity completes in
// Workflow Task 2. The Store answers the flush only after the cancelled Activity resolved, so the
// two results arrive in separate activations. A replay gives the activations of the first run.
#[tokio::test]
async fn a_replay_keeps_the_activation_of_a_flush_after_a_task_with_no_command() {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut opts = StartOpts::new(&store);
    let heartbeat = Arc::new(Notify::new());
    let reported = heartbeat.clone();
    opts.eager = Some(Box::new(move |completion, t| {
        let forced = completion.force_create_new_workflow_task;
        forced.then(|| {
            reported.notify_one();
            next_task(t)
        })
    }));
    let run = start(history(Duration::from_millis(200)), opts);
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        _ if flushes(activation, 1) => vec![complete()],
        Some(Job::InitializeWorkflow(_)) => vec![local_activity(1)],
        Some(Job::ResolveActivity(result)) if result.is_local => {
            let [activity, cancel] = cancelled(1);
            vec![append(1, "s"), flush(1, "s"), activity, cancel]
        }
        Some(Job::ResolveActivity(_)) => {
            store.release_stream("s");
            vec![]
        }
        _ => vec![],
    };
    // The Local Activity completes in Workflow Task 2.
    let complete_local_activity = async {
        heartbeat.notified().await;
        complete_local_activities(&run.worker, &mut StdRng::seed_from_u64(0)).await
    };
    let first = tokio::select! {
        jobs = run.drive(&workflow) => jobs,
        () = complete_local_activity => unreachable!(),
    };
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(command_types(&run.sent()[0]), []);
    assert_eq!(
        with_events(&first),
        [
            vec!["InitializeWorkflow"],
            vec!["local 1"],
            vec!["activity 1 cancelled"],
            vec!["flush 1"],
        ]
    );
    let replayed = run.replay(&workflow).await;
    assert_eq!(with_events(&replayed), with_events(&first));
}

// The first Worker leaves after Workflow Task 1 completes with no command, and a new Worker takes
// Workflow Task 2. With chunking off, the new Worker replays Workflow Task 1 on its own and starts
// the Local Activity only once Workflow Task 2 is live, so its result comes after the activations
// of Workflow Task 1. A replay gives the activations of the run on the new Worker.
#[tokio::test]
async fn a_replay_keeps_the_activations_of_a_worker_that_starts_after_a_task_with_no_command() {
    let store = store(&["s"]).await;
    let reported = Arc::new(Notify::new());
    let report = reported.clone();
    let mut opts = StartOpts::new(&store);
    // The mock server keeps Workflow Task 2 for the new Worker.
    opts.eager = Some(Box::new(move |_, t| {
        t.add_workflow_task_scheduled_and_started();
        report.notify_one();
        None
    }));
    let run = start(history(Duration::from_millis(200)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let workflow: Workflow = |activation| {
        let commands = activation.jobs.iter().flat_map(|job| match &job.variant {
            Some(Job::InitializeWorkflow(_)) => {
                let [activity, cancel] = cancelled(1);
                vec![local_activity(1), activity, cancel]
            }
            Some(Job::ResolveActivity(result)) if result.is_local => {
                vec![append(1, "s"), flush(1, "s")]
            }
            Some(Job::ResolveActivity(result)) if result.seq == 1 => cancelled(2).to_vec(),
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            _ => vec![],
        });
        commands.collect()
    };
    // No one runs the Local Activity on the first Worker.
    let leave = async {
        reported.notified().await;
        run.worker.request_workflow_eviction(&run_id);
        std::future::pending::<()>().await
    };
    tokio::select! {
        _ = run.drive(workflow) => {}
        () = leave => unreachable!(),
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(command_types(&run.sent()[0]), []);

    let t = run.history.lock().clone();
    let taken_over = start(t, StartOpts::new(&store));
    let mut rng = StdRng::seed_from_u64(0);
    let first = tokio::select! {
        jobs = taken_over.drive(workflow) => jobs,
        () = complete_local_activities(&taken_over.worker, &mut rng) => unreachable!(),
    };
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(
        with_events(&first),
        [
            vec!["InitializeWorkflow"],
            vec!["activity 1 cancelled"],
            vec!["activity 2 cancelled"],
            vec!["local 1"],
            vec!["flush 1"],
        ]
    );
    let replayed = taken_over.replay(workflow).await;
    assert_eq!(with_events(&replayed), with_events(&first));
}

// Workflow Tasks 2 and 3 complete at their heartbeats with no command, and Local Activity 1
// answers after that. The cached run delivers its result with the Signal of Workflow Task 4. A
// replay must deliver the two together, because Workflow code that races them can branch on which
// one comes first.
#[rstest::rstest]
#[case::with_a_timer(false)]
#[case::with_a_flush(true)]
#[tokio::test]
async fn a_replay_keeps_a_signal_and_a_local_activity_result_that_arrived_together(
    #[case] stream: bool,
) {
    let store = store(&["s"]).await;
    let t = history(Duration::from_millis(200));
    let first_task = task_of(&t);
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    let heartbeat = Arc::new(Notify::new());
    let reported = heartbeat.clone();
    let mut heartbeats = 0;
    opts.eager = Some(Box::new(move |completion, t| {
        if completion.force_create_new_workflow_task {
            heartbeats += 1;
            if heartbeats < 3 {
                return Some(next_task(t));
            }
            // The test serves Workflow Task 4 after the Local Activity answers.
            reported.notify_one();
            return None;
        }
        let starts_timer = completion.commands.last()?.command_type() == CommandType::StartTimer;
        starts_timer.then(|| {
            t.add_timer_fired(t.current_event_id(), "2".to_string());
            next_task(t)
        })
    }));
    let run = start(t, opts);
    tasks.send(first_task).unwrap();
    // Workflow code takes the Local Activity result when both are ready.
    let workflow = |activation: &WorkflowActivation| {
        let local = activation.jobs.iter().any(
            |job| matches!(&job.variant, Some(Job::ResolveActivity(result)) if result.is_local),
        );
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![local_activity(1), timer(1)],
            _ if local && stream => vec![append(1, "s"), flush(1, "s")],
            _ if local => vec![timer(2)],
            Some(Job::ResolveStreamFlush(_) | Job::FireTimer(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let answer = async {
        let task = run.worker.poll_activity_task().await.unwrap();
        heartbeat.notified().await;
        let done = ActivityTaskCompletion {
            task_token: task.task_token,
            result: Some(ActivityExecutionResult::ok(vec![1].into())),
        };
        run.worker.complete_activity_task(done).await.unwrap();
        // The request of `cached_workflows` follows the result through the run's local inputs,
        // so the run holds the result before Workflow Task 4 arrives. The Signal goes after the
        // scheduled event, so that event directly follows the completion of Workflow Task 3.
        run.worker.cached_workflows().await;
        {
            let mut t = run.history.lock();
            t.add_workflow_task_scheduled();
            t.add_we_signaled("go", vec![]);
            t.add_workflow_task_started();
            tasks.send(task_of(&t)).unwrap();
        }
        std::future::pending::<()>().await
    };
    let first = tokio::select! {
        jobs = run.drive(&workflow) => jobs,
        () = answer => unreachable!(),
    };
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    assert_eq!(command_types(&sent[0]), [CommandType::StartTimer]);
    assert_eq!(command_types(&sent[1]), []);
    assert_eq!(command_types(&sent[2]), []);
    assert_eq!(with_events(&first)[1], ["SignalWorkflow", "local 1"]);
    let replayed = run.replay(&workflow).await;
    assert_eq!(with_events(&replayed), with_events(&first));
}

// As above, with an Update in place of the Signal. After a completion at the heartbeat, the
// server starts the next Workflow Task in the same transaction, so no event goes between its
// scheduled and started events, and an Update admitted meanwhile comes as a message with it.
#[rstest::rstest]
#[case::with_a_flush(true)]
#[case::with_a_cancelled_activity(false)]
#[tokio::test]
async fn a_replay_keeps_an_update_and_a_local_activity_result_that_arrived_together(
    #[case] stream: bool,
) {
    let store = store(&["s"]).await;
    let t = history(Duration::from_millis(200));
    let first_task = task_of(&t);
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    let heartbeat = Arc::new(Notify::new());
    let reported = heartbeat.clone();
    let mut heartbeats = 0;
    opts.eager = Some(Box::new(move |completion, t| {
        if !completion.force_create_new_workflow_task {
            return None;
        }
        heartbeats += 1;
        if heartbeats < 3 {
            return Some(next_task(t));
        }
        // The test serves Workflow Task 4 after the Local Activity answers.
        reported.notify_one();
        None
    }));
    let run = start(t, opts);
    tasks.send(first_task).unwrap();
    // Workflow code accepts the Update and takes the Local Activity result when both are ready.
    // It completes the Update and the Workflow at the result that comes after it.
    let workflow = |activation: &WorkflowActivation| {
        let jobs = variants(activation);
        let local = jobs
            .iter()
            .any(|job| matches!(job, Job::ResolveActivity(result) if result.is_local));
        let mut commands = vec![];
        for job in &jobs {
            match job {
                Job::InitializeWorkflow(_) => commands.extend([local_activity(1), timer(1)]),
                Job::DoUpdate(_) => commands.push(update_response(
                    activation,
                    update_response::Response::Accepted(()),
                )),
                Job::ResolveStreamFlush(_) | Job::ResolveActivity(_) if !local => {
                    let completed = UpdateResponse {
                        protocol_instance_id: "u".to_string(),
                        response: Some(update_response::Response::Completed(Payload::default())),
                    };
                    commands.extend([completed.into(), complete()]);
                }
                _ => {}
            }
        }
        match (local, stream) {
            (true, true) => commands.extend([append(1, "s"), flush(1, "s")]),
            (true, false) => commands.extend(cancelled(2)),
            _ => {}
        }
        commands
    };
    let answer = async {
        let task = run.worker.poll_activity_task().await.unwrap();
        heartbeat.notified().await;
        let done = ActivityTaskCompletion {
            task_token: task.task_token,
            result: Some(ActivityExecutionResult::ok(vec![1].into())),
        };
        run.worker.complete_activity_task(done).await.unwrap();
        // The request of `cached_workflows` follows the result through the run's local inputs,
        // so the run holds the result before Workflow Task 4 arrives.
        run.worker.cached_workflows().await;
        let mut task = {
            let mut t = run.history.lock();
            t.add_workflow_task_scheduled_and_started();
            task_of(&t)
        };
        let scheduled = task.started_event_id - 1;
        task.add_update_request("u", scheduled);
        tasks.send(task).unwrap();
        std::future::pending::<()>().await
    };
    let first = tokio::select! {
        jobs = run.drive(&workflow) => jobs,
        () = answer => unreachable!(),
    };
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    assert_eq!(command_types(&sent[0]), [CommandType::StartTimer]);
    assert_eq!(command_types(&sent[1]), []);
    assert_eq!(command_types(&sent[2]), []);
    let summaries = |jobs: &[Vec<Job>]| -> Vec<Vec<String>> {
        let activations = jobs.iter();
        activations
            .map(|jobs| jobs.iter().map(summary).collect())
            .collect()
    };
    assert_eq!(summaries(&first)[1], ["DoUpdate", "local 1"]);
    let replayed = run.replay(&workflow).await;
    assert_eq!(summaries(&replayed), summaries(&first));
}

/// Generates Workflow code as the commands for each activation that has a job other than a query
/// or an Update, in order. The last step completes the Workflow.
fn script(rng: &mut StdRng) -> Vec<Vec<Command>> {
    let (mut appends, mut flushes, mut locals, mut timers, mut activities) = (0, 0, 0, 0, 0);
    let steps = rng.random_range(3..=10);
    (1..=steps)
        .map(|step| {
            let mut commands = vec![];
            for _ in 0..rng.random_range(0..=3) {
                let id = format!("s{}", rng.random_range(0..3));
                match rng.random_range(0..13) {
                    0..=4 => {
                        appends += 1;
                        commands.push(append(appends, &id));
                    }
                    5..=7 => {
                        flushes += 1;
                        commands.push(flush(flushes, &id));
                    }
                    8..=10 => {
                        locals += 1;
                        commands.push(local_activity(locals));
                    }
                    11 => {
                        timers += 1;
                        commands.push(timer(timers));
                    }
                    _ => {
                        activities += 1;
                        commands.extend(cancelled(activities));
                    }
                }
            }
            if step == steps {
                // Next to the last command, a Local Activity could record its marker after it,
                // and a cancelled Activity would produce one more activation.
                commands.retain(|command| {
                    !matches!(
                        command,
                        Command::ScheduleLocalActivity(_)
                            | Command::ScheduleActivity(_)
                            | Command::RequestCancelActivity(_)
                    )
                });
                commands.push(complete());
            }
            commands
        })
        .collect()
}

/// Workflow code's progress through its script.
#[derive(Default)]
struct Progress {
    /// Index of the next script step.
    step: usize,
    /// Number of Local Activities still waiting for their results.
    running: usize,
    /// Script steps taken by each activation that leaves an event.
    taken: Vec<Vec<usize>>,
}

/// The activations of a run on the first Worker before a new Worker takes it over, and the script
/// steps each one takes.
struct Earlier {
    first: Vec<Vec<String>>,
    taken: Vec<Vec<usize>>,
    /// How many of those activations the new Worker has delivered again so far.
    at: usize,
}

/// Returns the commands of `script` for `activation`. It answers each query, rejects each Update,
/// and takes the next step for an activation with any other job.
///
/// The last step waits until every Local Activity has its result. See [`script`] for why.
///
/// On a Worker that takes the run over, an activation that repeats one from the `earlier` Worker
/// takes the same steps it took.
fn scripted(
    script: &[Vec<Command>],
    progress: &mut Progress,
    earlier: Option<&mut Earlier>,
    activation: &WorkflowActivation,
) -> Vec<Command> {
    let mut commands = vec![];
    let mut leaves_events = false;
    for job in &activation.jobs {
        match job.variant.as_ref() {
            Some(Job::QueryWorkflow(query)) => commands.push(
                QueryResult {
                    query_id: query.query_id.clone(),
                    variant: Some(query_result::Variant::Succeeded(QuerySuccess::default())),
                }
                .into(),
            ),
            Some(Job::DoUpdate(update)) => commands.push(
                UpdateResponse {
                    protocol_instance_id: update.protocol_instance_id.clone(),
                    response: Some(update_response::Response::Rejected(Failure::default())),
                }
                .into(),
            ),
            Some(Job::ResolveActivity(local)) if local.is_local => {
                progress.running -= 1;
                leaves_events = true;
            }
            _ => leaves_events = true,
        }
    }
    if !leaves_events {
        return commands;
    }
    let steps = match earlier {
        Some(earlier) if earlier.at < earlier.first.len() => {
            let jobs = with_events(&[variants(activation)]).concat();
            assert_eq!(jobs, earlier.first[earlier.at]);
            earlier.at += 1;
            earlier.taken[earlier.at - 1].clone()
        }
        _ => {
            let last = progress.step + 1 == script.len();
            match progress.step < script.len() && (!last || progress.running == 0) {
                true => vec![progress.step],
                false => vec![],
            }
        }
    };
    if let Some(step) = steps.last() {
        progress.step = step + 1;
    }
    let step_commands = steps.iter().flat_map(|step| &script[*step]);
    progress.running += step_commands
        .clone()
        .filter(|command| matches!(command, Command::ScheduleLocalActivity(_)))
        .count();
    commands.extend(step_commands.cloned());
    progress.taken.push(steps);
    commands
}

/// Returns the replay's commands for the next activation, which takes the `script` steps that the
/// first run took in its activation `at` (`taken`).
fn replayed(script: &[Vec<Command>], taken: &[Vec<usize>], at: &mut usize) -> Vec<Command> {
    let steps = &taken[*at];
    *at += 1;
    steps
        .iter()
        .flat_map(|step| script[*step].iter().cloned())
        .collect()
}

/// Summarizes a job as `flush 3`, `local 2`, `activity 1 cancelled`, or its variant name.
fn summary(job: &Job) -> String {
    match job {
        Job::ResolveStreamFlush(flush) => format!("flush {}", flush.seq),
        Job::ResolveActivity(local) if local.is_local => format!("local {}", local.seq),
        Job::ResolveActivity(activity) => format!("activity {} cancelled", activity.seq),
        other => format!("{other:?}")
            .split(['(', ' '])
            .next()
            .unwrap()
            .to_string(),
    }
}

/// Returns the job summaries of each activation that leaves an event in History, leaving out
/// queries and Updates.
fn with_events(jobs: &[Vec<Job>]) -> Vec<Vec<String>> {
    let kept = jobs.iter().map(|jobs| {
        jobs.iter()
            .filter(|job| !matches!(job, Job::QueryWorkflow(_) | Job::DoUpdate(_)))
            .map(summary)
            .collect::<Vec<_>>()
    });
    kept.filter(|jobs| !jobs.is_empty()).collect()
}

/// Completes each Local Activity of `worker` after a random number of yields, so its result and
/// the Store's answers reach the run in random order. Cancels complete immediately.
async fn complete_local_activities(worker: &Worker, rng: &mut StdRng) {
    while let Ok(task) = worker.poll_activity_task().await {
        let result = match task.variant {
            Some(activity_task::Variant::Cancel(_)) => {
                ActivityExecutionResult::cancel_from_details(None)
            }
            _ => {
                for _ in 0..rng.random_range(0..30) {
                    tokio::task::yield_now().await;
                }
                ActivityExecutionResult::ok(vec![1].into())
            }
        };
        let completion = ActivityTaskCompletion {
            task_token: task.task_token,
            result: Some(result),
        };
        worker.complete_activity_task(completion).await.unwrap();
    }
    std::future::pending().await
}

/// Cases the generated runs reached across all seeds.
#[derive(Debug, Default)]
struct Reached {
    /// Flush results delivered in the activation right after the one that issued their command.
    next: usize,
    /// Flush results delivered in a later activation.
    later: usize,
    queries: usize,
    updates: usize,
    /// Activations caused by cancelling an Activity whose command is never sent.
    cancels: usize,
    /// Runs a new Worker takes over.
    taken_over: usize,
}

// A replay of generated Workflow code delivers the jobs of the first run in the same order. Each
// Stream has each append once.
#[tokio::test]
async fn a_replay_gives_the_activations_of_the_first_run() {
    let ids = ["s0", "s1", "s2"];
    let mut reached = Reached::default();
    for seed in 0..40 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        let script = script(&mut rng);
        let store = store(&ids).await;
        // Each Workflow Task has a Signal, and some a query or an Update. A task that a completion
        // asks for has no new event. Once per run, the next task may go to a new Worker.
        let (handover, handed_over) = (Arc::new(Notify::new()), Arc::new(Mutex::new(false)));
        let server = {
            let (handover, handed_over) = (handover.clone(), handed_over.clone());
            let mut rng = StdRng::seed_from_u64(!seed);
            Arc::new(Mutex::new(
                move |completion: &WorkflowTaskCompletion, t: &mut TestHistoryBuilder| {
                    let types = command_types(completion);
                    if types.contains(&CommandType::CompleteWorkflowExecution) {
                        return None;
                    }
                    let forced = completion.force_create_new_workflow_task;
                    if !forced {
                        t.add_we_signaled("go", vec![]);
                    }
                    let mut handed = handed_over.lock();
                    if !*handed && rng.random_bool(0.15) {
                        t.add_workflow_task_scheduled_and_started();
                        *handed = true;
                        handover.notify_one();
                        return None;
                    }
                    let mut task = next_task(t);
                    if rng.random_bool(0.3) {
                        task.queries
                            .insert(format!("q{}", t.current_event_id()), query());
                    }
                    if !forced && rng.random_bool(0.3) {
                        let update = format!("u{}", t.current_event_id());
                        task.add_update_request(update, t.current_event_id() - 1);
                    }
                    Some(task)
                },
            ))
        };
        let opts = || {
            let mut opts = StartOpts::new(&store);
            opts.configure = long_try_deadline;
            let server = server.clone();
            opts.eager = Some(Box::new(move |completion, t| {
                (*server.lock())(completion, t)
            }));
            opts
        };
        let mut run = start(history(Duration::from_secs(60)), opts());
        let (mut locals_rng, mut store_rng) = (
            StdRng::seed_from_u64(seed + 1),
            StdRng::seed_from_u64(seed + 2),
        );
        let (mut earlier, mut progress, mut made) = (None, Progress::default(), HashMap::new());
        let live = loop {
            let mut number = 0;
            let workflow = |activation: &WorkflowActivation| {
                let commands = scripted(&script, &mut progress, earlier.as_mut(), activation);
                for command in &commands {
                    if let Command::FlushStream(flush) = command {
                        made.insert(format!("flush {}", flush.seq), number);
                    }
                    // Hold some appends, so their flushes wait for the Store.
                    if let Command::AppendToStream(append) = command
                        && rng.random_bool(0.3)
                    {
                        store.hold_stream(&append.stream.as_ref().unwrap().id);
                    }
                }
                number += 1;
                commands
            };
            let run_id = run.history.lock().get_orig_run_id().to_string();
            let evict = async {
                handover.notified().await;
                run.worker.request_workflow_eviction(&run_id);
                std::future::pending().await
            };
            // Releases the held Streams a random number of yields after a call waits at a hold, so
            // the Store's answers reach the run in random order.
            let release = async {
                loop {
                    store.wait_until(|store| store.pending_calls() > 0).await;
                    for _ in 0..store_rng.random_range(0..30) {
                        tokio::task::yield_now().await;
                    }
                    for id in ids {
                        store.release_stream(id);
                    }
                }
            };
            let live = tokio::select! {
                jobs = run.drive(workflow) => jobs,
                () = complete_local_activities(&run.worker, &mut locals_rng) => unreachable!(),
                () = release => unreachable!(),
                () = evict => unreachable!(),
            };
            run.worker.drain_pollers_and_shutdown_ref().await;
            if !*handed_over.lock() || earlier.is_some() {
                break live;
            }
            reached.taken_over += 1;
            // A new Worker with an empty cache receives the Workflow Task the server held back.
            let taken = std::mem::take(&mut progress.taken);
            earlier = Some(Earlier {
                first: with_events(&live),
                taken,
                at: 0,
            });
            (progress, made) = (Progress::default(), HashMap::new());
            let history = run.history.lock().clone();
            run = start(history, opts());
        };
        for id in ids {
            store.release_stream(id);
        }
        // Each Stream holds every append of the script once, in command order, even after a new
        // Worker replays the run. Each Record's body is the seq of its append.
        for id in ids {
            let appended: Vec<u8> = script
                .iter()
                .flatten()
                .filter_map(|command| match command {
                    Command::AppendToStream(append) if append.stream.as_ref()?.id == id => {
                        Some(u8::try_from(append.seq).unwrap())
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(bodies(&store, id), appended, "seed {seed}: {id}");
        }
        let requests = store.requests().len();
        let first = with_events(&live);
        let mut at = 0;
        let workflow = |_: &WorkflowActivation| replayed(&script, &progress.taken, &mut at);
        let replayed = with_events(&run.replay(workflow).await);
        assert_eq!(store.requests().len(), requests, "seed {seed}");
        assert_eq!(replayed, first, "seed {seed}");

        for (at, jobs) in live.iter().enumerate() {
            let summaries: Vec<String> = jobs.iter().map(summary).collect();
            for done in summaries.iter().filter_map(|summary| made.get(summary)) {
                match at == done + 1 {
                    true => reached.next += 1,
                    false => reached.later += 1,
                }
            }
            for job in jobs {
                reached.queries += usize::from(matches!(job, Job::QueryWorkflow(_)));
                reached.updates += usize::from(matches!(job, Job::DoUpdate(_)));
                let cancel = matches!(job, Job::ResolveActivity(activity) if !activity.is_local);
                reached.cancels += usize::from(cancel);
            }
        }
    }
    let Reached {
        next,
        later,
        queries,
        updates,
        cancels,
        taken_over,
    } = reached;
    let counts = [next, later, queries, updates, cancels, taken_over];
    assert!(counts.iter().all(|count| *count > 0), "{counts:?}");
}
