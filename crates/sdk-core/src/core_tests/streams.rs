//! Tests for Workflow Stream appends and flushes that a dev server can't run. They need a second
//! Worker on the same run, a pause inside a failure report, a History with chunking on, or many
//! generated runs. The mock server writes each completion into History, so a replay Worker can
//! replay the same run.

use crate::{
    StreamRuntimes, Worker, init_replay_worker,
    replay::{HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder, default_act_sched},
    test_help::{
        MockPollCfg, MocksHolder, PollWFTRespExt, ResponseType, WorkerExt, build_mock_pollers,
        hist_to_poll_resp, mock_worker, stream_store::MemoryStore, test_worker_cfg,
    },
    worker::{
        client::{WorkflowTaskCompletion, mocks::mock_worker_client},
        streams::{marker_details, peeked_marker, seq_hash},
    },
};
use futures_util::{StreamExt, stream};
use parking_lot::Mutex;
use prost::Message;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_common::protos::{
    constants::STREAM_FLUSH_MARKER_NAME,
    coresdk::{
        ActivityTaskCompletion, FromJsonPayloadExt,
        activity_result::ActivityExecutionResult,
        activity_task::activity_task,
        external_data::{StreamFlushMarkerData, StreamFlushOffset, stream_flush_marker_data},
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
        failure::v1::Failure,
        history::v1::{
            MarkerRecordedEventAttributes, WorkflowExecutionUpdateAcceptedEventAttributes,
            WorkflowExecutionUpdateCompletedEventAttributes, history_event,
        },
        query::v1::WorkflowQuery,
        update::v1::{Acceptance, Response as UpdateOutcome},
        workflowservice::v1::{
            PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedResponse,
        },
    },
};
use temporalio_streams::{
    StreamRuntime, StreamStore,
    proto::{CreateStreamRequest, sdk::StreamRef},
    record::StoreLimits,
};
use tokio::sync::{Notify, mpsc::UnboundedReceiver};
use tokio_stream::wrappers::UnboundedReceiverStream;

const STORE: &str = "mem";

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
    /// When set, produces the Workflow Task returned with every completion. Otherwise the mock
    /// server returns a new Workflow Task only to a completion that asks for one.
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
}

impl StartOpts {
    fn new(store: &Arc<MemoryStore>) -> Self {
        Self {
            responses: vec![ResponseType::AllHistory],
            tasks: None,
            store: store.clone(),
            eager: None,
            replay: false,
            fails: 0,
            on_fail: |_| {},
            legacy_queries: 0,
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
        mut eager,
        replay,
        fails,
        on_fail,
        legacy_queries,
    } = opts;
    let runtimes = runtimes(store.clone());
    let sent = Arc::new(Mutex::new(vec![]));
    let failed = Arc::new(Mutex::new(vec![]));
    let history = Arc::new(Mutex::new(t.clone()));
    if replay {
        let mut config = test_worker_cfg().build().unwrap();
        config.stream_runtimes = runtimes;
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
        let mut history = written.lock();
        write(&mut history, completion);
        let forced = completion.force_create_new_workflow_task;
        let workflow_task = match eager.as_mut() {
            Some(eager) => eager(completion, &mut history),
            None => {
                (forced && completion.return_new_workflow_task).then(|| next_task(&mut history))
            }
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
/// after append `appended_through` and counts the appends `counted`. A marker with `seq` 0 records
/// the watermark of the Stream at a completion.
fn flush_marker(
    seq: u32,
    id: &str,
    offset: Vec<u8>,
    activation: u64,
    appended: u32,
    counted: &[u32],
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
        count: Some(u32::try_from(counted.len()).unwrap()),
        seq_hash: seq_hash(counted.iter().copied()).to_vec(),
    }
}

/// Rewrites each Stream marker in `t` with `strip`, as a Core that writes fewer fields would.
fn strip_markers(t: &mut TestHistoryBuilder, strip: impl Fn(&mut StreamFlushMarkerData)) {
    for id in 1..=t.current_event_id() {
        t.modify_event(id, |event| {
            let Some(Ok(mut data)) = peeked_marker(event) else {
                return;
            };
            strip(&mut data);
            if let Some(history_event::Attributes::MarkerRecordedEventAttributes(marker)) =
                event.attributes.as_mut()
            {
                marker.details = marker_details(&data);
            }
        });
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
            Some(Attributes::FailWorkflowExecutionCommandAttributes(_)) => {
                history.add_workflow_execution_failed();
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

async fn respond(
    worker: &Worker,
    activation: &WorkflowActivation,
    workflow: impl FnOnce(&WorkflowActivation) -> Vec<Command>,
) {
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

// Core evicts a run only after it reports the failed Workflow Task. A Store call of the failed
// attempt could still write during the retry, so the run stops its calls first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_task_stops_its_store_calls_before_core_reports_it() {
    let store = store(&["a", "c"]).await;
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    // The hook blocks the report. Stream "a" stays held, so the call of append 2 can only end when
    // the run stops its calls.
    opts.on_fail = |store| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while store.pending_calls() > 0 {
            assert!(
                Instant::now() < deadline,
                "The run didn't stop its Store calls"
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
    let heartbeat = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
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
        store.wait_for_answers(1).await;
        if !delivered {
            // The other Worker completes Workflow Task 2 at its heartbeat, before a result comes.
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
        // The other Worker's run stopped its held call.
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
    // The retry replays the result of flush 1 if History has it. Otherwise flush 1 waits for its
    // appends again, and its result can come with the Signal.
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

// Another Worker completes Workflow Task 2 while append 1 of the cached run waits, and then a
// legacy query reaches the cached run. A query can't fail a Workflow Task, so the run answers it
// and fails Workflow Task 3.
#[tokio::test]
async fn a_cached_run_that_missed_a_task_fails_the_task_after_a_legacy_query() {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let completed = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.legacy_queries = 1;
    let reported = completed.clone();
    // A Signal creates Workflow Task 2 after the completion of Workflow Task 1, and the other
    // Worker takes it.
    let mut first = true;
    opts.eager = Some(Box::new(move |_, t| {
        if std::mem::take(&mut first) {
            t.add_we_signaled("other", vec![]);
            t.add_workflow_task_scheduled_and_started();
            reported.notify_one();
        }
        None
    }));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    opts.tasks = Some(receiver);
    let t = history(Duration::from_secs(60));
    tasks.send(task_of(&t)).unwrap();
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::SignalWorkflow(signal)) if signal.signal_name == "go" => vec![complete()],
        _ => vec![],
    };
    let other_worker = async {
        completed.notified().await;
        // The run's own result for append 1 arrives and waits for the next Workflow Task.
        store.release_stream("s");
        let mut t = run.history.lock().clone();
        t.add_workflow_task_completed();
        let completed = t.current_event_id();
        add_marker(&mut t, completed, &flush_marker(0, "s", vec![7], 0, 1, &[]));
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

// Workflow code issues `FlushStream` 1 with a query answer, after the Store wrote append 1. The
// flush resolves in that completion of Workflow Task 2, so its marker is there too, and lang
// receives the result in Workflow Task 3. A replay has no query activation, so the same Workflow
// code doesn't issue the flush and fails at its marker. Workflow code that issues the flush at the
// Signal replays, and receives the result in Workflow Task 2, where the marker puts it.
#[tokio::test]
async fn a_flush_issued_with_a_query_answer_records_its_marker_in_that_completion() {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    let mut completions = 0;
    opts.eager = Some(Box::new(move |_, t| {
        completions += 1;
        match completions {
            1 => {
                t.add_we_signaled("go", vec![]);
                let mut task = next_task(t);
                task.queries.insert("q1".to_string(), query());
                Some(task)
            }
            2 => Some(next_task(t)),
            _ => None,
        }
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::QueryWorkflow(_)) => {
            let mut commands = Vec::from_iter(answer(activation));
            commands.push(flush(1, "s"));
            commands
        }
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, workflow).await;
    store.wait_for_answers(1).await;
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    assert_eq!(sent.len(), 3, "{sent:?}");
    assert_eq!(sent[1].query_responses.len(), 1);
    assert!(sent[1].force_create_new_workflow_task);
    let markers = |completion: &WorkflowTaskCompletion| {
        let commands = completion.commands.iter();
        Vec::from_iter(commands.filter_map(|command| match &command.attributes {
            Some(Attributes::RecordMarkerCommandAttributes(marker))
                if marker.marker_name == STREAM_FLUSH_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                Some(StreamFlushMarkerData::from_json_payload(data).unwrap())
            }
            _ => None,
        }))
    };
    let recorded = markers(&sent[1]);
    let [marker] = &recorded[..] else {
        panic!("{recorded:?}");
    };
    assert_eq!(marker.seq, 1, "{marker:?}");
    assert!(markers(&sent[2]).is_empty(), "{:?}", sent[2]);
    let summaries = |jobs: &[Vec<Job>]| Vec::from_iter(jobs.iter().map(|jobs| summary(&jobs[0])));
    assert_eq!(
        summaries(&jobs),
        ["SignalWorkflow", "QueryWorkflow", "flush 1"]
    );
    let mut opts = StartOpts::new(&store);
    opts.replay = true;
    let replay = start(run.history.lock().clone(), opts);
    let (jobs, evicted) = drive_until_evicted(&replay.worker, workflow).await;
    replay.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(evicted, Some(EvictionReason::Nondeterminism), "{jobs:?}");
    let moved: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![flush(1, "s")],
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    let mut opts = StartOpts::new(&store);
    opts.replay = true;
    let replay = start(run.history.lock().clone(), opts);
    let (jobs, evicted) = drive_until_evicted(&replay.worker, moved).await;
    replay.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(evicted, Some(EvictionReason::LangRequested), "{jobs:?}");
    assert_eq!(
        summaries(&jobs),
        ["InitializeWorkflow", "SignalWorkflow", "flush 1"]
    );
}
// With chunking on, Workflow Task 1 has the markers of Local Activities 1 and 2 from activation 2
// and of Local Activity 3 from activation 3, as after Workflow code rejected an Update in
// activation 1. A replay delivers the three results in activation 1, in the order of their
// markers, since their positions in activations 2 and 3 clash.
#[tokio::test]
async fn a_replay_with_chunking_keeps_the_order_of_local_activity_markers() {
    let store = store(&[]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    for (seq, activation, position) in [(1, 2, 0), (2, 2, 1), (3, 3, 0)] {
        let id = seq.to_string();
        t.add_local_activity_marker(seq, &id, Some(Payload::default()), None, |data| {
            data.activity_type = "la".to_string();
            data.activation_index = Some(activation);
            data.activation_sub_index = Some(position);
        });
    }
    t.add_workflow_execution_completed();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => (1..=3).map(local_activity).collect(),
        _ => vec![complete()],
    };
    let mut opts = StartOpts::new(&store);
    opts.replay = true;
    let run = start(t, opts);
    let (jobs, evicted) = drive_until_evicted(&run.worker, workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(evicted, Some(EvictionReason::LangRequested), "{jobs:?}");
    let delivered = [
        vec!["InitializeWorkflow"],
        vec!["local 1", "local 2", "local 3"],
    ];
    assert_eq!(with_events(&jobs), delivered);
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
/// On a new Worker of the run, an activation that repeats one from the `earlier` Worker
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
/// the Store's responses reach the run in random order. Cancels complete immediately.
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
    flush_results: usize,
    queries: usize,
    updates: usize,
    /// Activations caused by cancelling an Activity whose command is never sent.
    cancels: usize,
    /// Runs that move to a new Worker.
    taken_over: usize,
}

// A replay of generated Workflow code delivers the jobs of the first run in the same order. Each
// Stream has the first appends to it once, through the last one that a delivered `FlushStream`
// reports on.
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
        let (mut earlier, mut progress) = (None, Progress::default());
        let live = loop {
            let workflow = |activation: &WorkflowActivation| {
                let commands = scripted(&script, &mut progress, earlier.as_mut(), activation);
                for command in &commands {
                    // Hold some appends, so their flushes wait for the Store.
                    if let Command::AppendToStream(append) = command
                        && rng.random_bool(0.3)
                    {
                        store.hold_stream(&append.stream.as_ref().unwrap().id);
                    }
                }
                commands
            };
            let run_id = run.history.lock().get_orig_run_id().to_string();
            let evict = async {
                handover.notified().await;
                run.worker.request_workflow_eviction(&run_id);
                std::future::pending().await
            };
            // Releases the held Streams a random number of yields after a call waits at a hold, so
            // the Store's responses reach the run in random order.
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
            progress = Progress::default();
            let history = run.history.lock().clone();
            run = start(history, opts());
        };
        for id in ids {
            store.release_stream(id);
        }
        // Each Stream holds the first appends of the script to it once, in command order, even
        // after a new Worker replays the run. A Workflow can end before the Store writes its last
        // appends, but not before the ones that a delivered `FlushStream` reports on. Each Record's
        // body is the seq of its append.
        let delivered: Vec<u32> = live
            .iter()
            .flatten()
            .filter_map(|job| match job {
                Job::ResolveStreamFlush(flush) => Some(flush.seq),
                _ => None,
            })
            .collect();
        for id in ids {
            let (mut appended, mut reported) = (vec![], 0);
            for command in script.iter().flatten() {
                match command {
                    Command::AppendToStream(append) if append.stream.as_ref().unwrap().id == id => {
                        appended.push(u8::try_from(append.seq).unwrap());
                    }
                    Command::FlushStream(flush)
                        if flush.stream.as_ref().unwrap().id == id
                            && delivered.contains(&flush.seq) =>
                    {
                        reported = appended.len();
                    }
                    _ => {}
                }
            }
            let written = bodies(&store, id);
            assert!(
                appended.starts_with(&written) && written.len() >= reported,
                "seed {seed}: {id} has {written:?} of {appended:?}"
            );
        }
        // A marker may come without a count or a hash, and replay then has nothing to check it
        // against.
        let (counted, hashed) = (rng.random_bool(0.5), rng.random_bool(0.5));
        strip_markers(&mut run.history.lock(), |marker| {
            marker.count = marker.count.filter(|_| counted);
            if !hashed {
                marker.seq_hash = vec![];
            }
        });
        let requests = store.requests().len();
        let first = with_events(&live);
        let mut at = 0;
        let workflow = |_: &WorkflowActivation| replayed(&script, &progress.taken, &mut at);
        let replayed = with_events(&run.replay(workflow).await);
        assert_eq!(store.requests().len(), requests, "seed {seed}");
        assert_eq!(replayed, first, "seed {seed}");

        for job in live.iter().flatten() {
            reached.flush_results += usize::from(matches!(job, Job::ResolveStreamFlush(_)));
            reached.queries += usize::from(matches!(job, Job::QueryWorkflow(_)));
            reached.updates += usize::from(matches!(job, Job::DoUpdate(_)));
            let cancel = matches!(job, Job::ResolveActivity(activity) if !activity.is_local);
            reached.cancels += usize::from(cancel);
        }
    }
    let Reached {
        flush_results,
        queries,
        updates,
        cancels,
        taken_over,
    } = reached;
    let counts = [flush_results, queries, updates, cancels, taken_over];
    assert!(counts.iter().all(|count| *count > 0), "{counts:?}");
}
