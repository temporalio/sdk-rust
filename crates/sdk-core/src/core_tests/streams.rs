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
            WorkflowTaskCompletion,
            mocks::{mock_manual_worker_client, mock_worker_client},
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
        },
    },
};
use temporalio_streams::{
    StreamRuntime, StreamStore,
    proto::{
        CreateStreamRequest, WorkflowProducer, producer::Kind as ProducerKind, sdk::StreamRef,
    },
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
    /// Has the mock server write the flag that disables chunking into the first completion, as
    /// Core does for a run with chunking off.
    chunking_off: bool,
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
            chunking_off: false,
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
        mut chunking_off,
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
        if std::mem::take(&mut chunking_off) {
            let used = &completion.sdk_metadata.core_used_flags;
            let off = CoreInternalFlags::DisableWorkflowTaskChunking;
            let core: Vec<_> = enum_iterator::all::<CoreInternalFlags>()
                .filter(|flag| *flag == off || used.contains(&(*flag as u32)))
                .collect();
            history.set_flags_first_wft(&core, &completion.sdk_metadata.lang_used_flags);
        }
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

/// Returns the sorted, deduplicated ids of the Streams the Store has received requests for.
fn calls_at(store: &MemoryStore) -> Vec<String> {
    let mut calls: Vec<String> = store
        .requests()
        .into_iter()
        .map(|(append, _)| append.stream_id)
        .collect();
    calls.sort();
    calls.dedup();
    calls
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

// A History can end in a Workflow Task that never completed. The machines treat that task as
// live, but a replay Worker must still not push its Stream commands. The eviction at the end of
// the replay would stop a consumer before it reaches the Store, so the test also checks the
// completion. It records Stream "a" at mark 0 in a `core_stream_flush` marker with `seq` 0, and it
// has no other marker. An answered flush would have raised the mark.
#[tokio::test]
async fn a_replay_worker_makes_no_store_call_in_a_task_that_never_completed() {
    let store = store(&["a"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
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

// Workflow Task 1 of History completes with a `core_stream_flush` marker with `seq` 0, which
// settles Stream "s" up to append 1 and records the offset of its Record. A new Worker replays it
// with Workflow code that issues the same append, and a live `FlushStream` with no append before it
// returns that offset. If the replayed code issues no append, its live append 1 is one that History
// settles, so the Workflow Task fails as nondeterministic. Nothing reaches the Store in either
// case.
#[rstest::rstest]
#[case::the_same_append(true)]
#[case::one_append_less(false)]
#[tokio::test]
async fn a_marker_of_the_flushes_that_core_made_restores_the_mark_and_the_offset(
    #[case] same: bool,
) {
    let store = store(&["s"]).await;
    let offset = 43u64.to_be_bytes().to_vec();
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    add_marker(
        &mut t,
        completed,
        &flush_marker(0, "s", offset.clone(), 0, 1),
    );
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.fails = usize::from(!same);
    let run = start(t, opts);
    let workflow: Workflow = match same {
        true => |activation| match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
            Some(Job::SignalWorkflow(_)) => vec![flush(1, "s")],
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            _ => vec![],
        },
        false => |activation| match &activation.jobs[0].variant {
            Some(Job::SignalWorkflow(_)) => vec![append(1, "s")],
            _ => vec![],
        },
    };
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let failed = run.failed.lock().clone();
    if same {
        assert_eq!(jobs.last().unwrap(), &[flushed(1, offset)], "{jobs:?}");
        assert_eq!(failed, []);
    } else {
        let message = "Stream append 1 to Stream `s` is live, and History settles the appends to \
                       that Stream up to 1";
        let [(WorkflowTaskFailedCause::NonDeterministicError, received)] = &failed[..] else {
            panic!("{failed:?}");
        };
        assert!(received.contains(message), "{received}");
    }
    assert_eq!(store.requests(), []);
}

// The heartbeat is due while Workflow code holds an activation, and append 2 to Stream "a" is in
// an outage. Its flush was pushed before the heartbeat, so the completion of that activation fails
// the Workflow Task, and its append 3 must not reach the Store. The retry sends append 3 again as
// a new attempt, so the Store would write it twice.
#[tokio::test]
async fn a_completion_that_fails_at_the_heartbeat_pushes_nothing() {
    let store = store(&["a", "b", "c"]).await;
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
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
    // After this wait the Store has 1 request of append 1 and 18 of append 2. Each try of append 2
    // takes its full 50 ms deadline, so more than 800 ms have passed, and the heartbeat of the 1 s
    // Workflow Task is due.
    store.wait_until(|store| store.requests().len() >= 19).await;
    respond(&run.worker, &resolved, |_| vec![append(3, "b")]).await;
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(|_| vec![])).await;
    assert!(driven.expect("The run was never evicted").is_empty());
    let message = format!(
        "StreamStoreUnavailable: append of Stream \"a\" on Store \"{STORE}\": \
         stream_store_unavailable: The Store gave no answer in 50ms"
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
    assert_eq!(calls_at(&store), ["a", "c"]);
}

// A consumer that drops a flush with no answer breaks its contract, and Core can't tell what the
// Store wrote. The Workflow Task then fails at its heartbeat, and its retry sends the append again
// as a new attempt.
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

// Core evicts a run only after it reports the failed Workflow Task. Until then a consumer could
// still write or retry as the failed attempt, and the retry of the task writes the same Records
// again. So the run stops its consumers before the report.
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

// Evicting a run completes the Workflow Task that its unanswered append keeps open, with a forced
// new task, so the task doesn't time out on the server. Its marker with `seq` 0 records the Stream
// at mark 0, so the run that replaces this one pushes the append again. The eviction stopped the
// consumer, so the Store writes nothing for this run.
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

// An eviction while a Local Activity runs reports a completion whose only output is the append
// marker of an append that the Store wrote. Without it, the server would time the task out, and the
// replay would push that append again.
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

// The Store refuses an append after the completion at the heartbeat, and no `FlushStream` waits
// for it. The refusal reaches the run before its next Workflow Task, which then has nothing
// outstanding. Its completion is a normal one, so it fails for the refusal that no `FlushStream`
// result reported.
#[tokio::test]
async fn a_refusal_after_a_heartbeat_fails_the_next_normal_completion() {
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
    opts.fails = 1;
    let reported = heartbeat.clone();
    opts.eager = Some(Box::new(move |completion, _| {
        assert!(completion.force_create_new_workflow_task);
        reported.notify_one();
        None
    }));
    let run = start(t, opts);
    tasks.send(first).unwrap();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "missing")],
        _ => vec![],
    };
    let next = async {
        heartbeat.notified().await;
        store.release();
        // The run takes its local inputs before a new Workflow Task, so the refusal comes first.
        batching.wait_for_answers(1).await;
        let mut t = run.history.lock().clone();
        tasks.send(next_task(&mut t)).unwrap();
        std::future::pending::<()>().await
    };
    let failed = async {
        tokio::select! {
            _ = run.drive(workflow) => {}
            () = next => unreachable!(),
        }
    };
    tokio::time::timeout(Duration::from_secs(30), failed)
        .await
        .expect("The run was never evicted");
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    let [heartbeat] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert_eq!(
        markers(heartbeat),
        [flush_marker(0, "missing", vec![], 0, 0)]
    );
    let failed = run.failed.lock().clone();
    let [(_, message)] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert!(message.starts_with("StreamAppendRefused:"), "{message}");
}

// A query that arrives while the command that ends the Workflow waits for its appends is answered
// only once the Store has answered all of them, since its answer completes the Workflow Task and
// sends that command. The answer for Stream "s" comes first, while the Store holds Stream "t".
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
// completion, since it would send that command first. The server times the task out instead, and
// the eviction stops the consumer, so the Store writes nothing for this run.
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

// A new Worker replays the run from History. Each completed Workflow Task recorded the last append
// that it pushed in its flush markers, one with `seq` 0 for a Stream that no `FlushStream` covers,
// so the replay drops those appends and the Store receives none of them again. A legacy query
// first replays the run with no Workflow Task open.
#[rstest::rstest]
#[case::flushed(true)]
#[case::not_flushed(false)]
#[tokio::test]
async fn a_new_worker_pushes_no_append_of_a_completed_task(#[case] flushed: bool) {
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
    let workflow: Workflow = match flushed {
        true => |activation| match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "t"), flush(1, "s")],
            Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
            Some(Job::SignalWorkflow(_)) => vec![complete()],
            _ => vec![],
        },
        false => |activation| match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "t")],
            Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
            Some(Job::SignalWorkflow(_)) => vec![complete()],
            _ => vec![],
        },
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
    assert_eq!(replayed.len(), if flushed { 3 } else { 2 }, "{replayed:?}");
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

// Attempt 1 of Workflow Task 1 fails. While the cached run works on attempt 2, another Worker
// completes attempt 2 first and records its own result of flush 1. The cached run meets that marker
// when it receives Workflow Task 2. Workflow code is the same on both Workers, so the Workflow Task
// fails with a cause other than nondeterminism, and the retry replays the other Worker's result.
#[tokio::test]
async fn a_cached_run_that_meets_another_workers_task_replays_from_history() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    let cause = WorkflowTaskFailedCause::Unspecified;
    t.add_workflow_task_failed_with_failure(cause, Default::default());
    t.add_workflow_task_scheduled_and_started();
    let mut first = task_of(&t);
    first.attempt = 2;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    opts.served = None;
    opts.fails = 1;
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    opts.tasks = Some(receiver);
    let run = start(t, opts);
    tasks.send(first).unwrap();
    let init = run.worker.poll_workflow_activation().await.unwrap();
    // The other Worker delivers the result of flush 1 in the second activation of attempt 2.
    let mut other = run.history.lock().clone();
    other.add_workflow_task_completed();
    let completed = other.current_event_id();
    add_marker(&mut other, completed, &flush_marker(1, "s", vec![7], 1, 1));
    other.add_we_signaled("done", vec![]);
    tasks.send(next_task(&mut other)).unwrap();
    respond(&run.worker, &init, workflow).await;
    let cached = run.drive(workflow).await;
    let [jobs] = &cached[..] else {
        panic!("{cached:?}");
    };
    assert!(
        matches!(jobs[..], [Job::ResolveStreamFlush(_)]),
        "{cached:?}"
    );
    let failed = run.failed.lock().clone();
    let [(cause, _)] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert_ne!(
        *cause,
        WorkflowTaskFailedCause::NonDeterministicError,
        "{failed:?}"
    );

    other.add_workflow_task_failed_with_failure(*cause, Default::default());
    other.add_workflow_task_scheduled_and_started();
    let mut retry = task_of(&other);
    retry.attempt = 2;
    tasks.send(retry).unwrap();
    let replayed = run.drive(workflow).await;
    drop(tasks);
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(replayed[1], [flushed(1, vec![7])], "{replayed:?}");
    assert!(matches!(
        replayed.last().unwrap()[..],
        [Job::SignalWorkflow(_)]
    ));
    let end = [CommandType::CompleteWorkflowExecution];
    assert_eq!(command_types(run.sent().last().unwrap()), end);
    assert_eq!(store.requests().len(), 1);
}

// Workflow Task 1 completes at its heartbeat while the Store holds append 1 to Stream "s", so
// `FlushStream` 1 is in flight. Its answer comes after the completion and waits for the next
// Workflow Task. Another Worker completes Workflow Task 2, with or without the result of flush 1,
// and then Workflow Task 3 reaches the cached run. The run fails it before any activation, with a
// cause other than nondeterminism, and the retry replays the other Worker's History.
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
            // The heartbeat of the other Worker must not be due before its answer on a slow machine.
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

// Workflow Task 1 completes at its heartbeat while the Store holds append 1 to Stream "s". Another
// Worker completes Workflow Task 2 and records the mark of "s", and then a legacy query reaches the
// cached run. A query can't fail a Workflow Task, so the run answers it and fails Workflow Task 3.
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

// A run can't push the commands of a task that has only an Update, until Workflow code accepts the
// Update. Commands held then go live first, in command order, so a later command of the same Stream
// can't reach the Store before them. Core never writes a completed Workflow Task with appends and
// no marker, so the History here is built by hand to have held appends to push. Its timer keeps a
// chunked replay from merging Workflow Task 1 into task 2.
#[tokio::test]
async fn held_commands_go_live_in_order_before_a_new_one() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.add_timer_started("1".to_string());
    t.add_workflow_task_scheduled_and_started();
    let mut task = task_of(&t);
    task.add_update_request("u", t.current_event_id() - 1);
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task)];
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => {
            vec![append(1, "s"), append(2, "s"), append(3, "s"), timer(1)]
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

// Workflow Task 1 completes at its heartbeat after the flush of Stream "a" is delivered, while the
// Store holds the earlier append to Stream "b". The marker of flush 1 settles "a", and a marker
// with `seq` 0 records "b" at mark 0. The first Worker goes away, and a new Worker takes the run
// over. Once replay is over it pushes the append to "b" as attempt 1 of task 1, with the first
// Worker's request id, so the Store can drop a second copy. It pushes nothing to "a". In a task
// with only an Update, nothing is pushed until Workflow code accepts the Update. If the first
// Worker also completes Workflow Task 2 with a flush of "b", the new Worker's replay holds the
// append to "b" until the flush marker of Workflow Task 2 settles it, and pushes nothing to "b"
// either.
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

// One activation issues six appends to Stream "s" and a Local Activity that keeps Workflow Task 1
// open. The Store writes all but the last append and holds that one. An eviction completes the
// Workflow Task, and its marker with `seq` 0 records the last answered append. A new Worker takes
// the run over and sends only the held append, with the request id of its first try, so the Store
// has each Record once.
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

// The Store wrote all eight appends of Workflow Task 1, but the marker with `seq` 0 in History
// settles only append 1, as if the Workflow Task completed before the other answers arrived. So a
// new Worker sends appends 2 to 8 of the same attempt again, with their request ids. The Store
// remembers the request ids of that attempt, so it writes none of them twice.
#[tokio::test]
async fn a_store_writes_each_append_once_when_a_new_worker_sends_it_again() {
    let appends: u8 = 8;
    let store = store(&["s"]).await;
    let batching = Arc::new(BatchingStore::reading(store.clone(), 1));
    let t = history(Duration::from_secs(60));
    let started = t.clone();
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(batching.clone());
    opts.served = None;
    let run = start(t, opts);
    let workflow = move |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => (1..=appends)
            .map(|seq| append(seq.into(), "s"))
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
    batching.wait_for_answers(appends.into()).await;
    run.worker.request_workflow_eviction(&init.run_id);
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;

    let mut t = started;
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    let first = store.records("s")[0].offset.clone();
    add_marker(&mut t, completed, &flush_marker(0, "s", first, 0, 1));
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task_of(&t))];
    let taken_over = start(t, opts);
    let mut rng = StdRng::seed_from_u64(0);
    tokio::select! {
        _ = taken_over.drive(workflow) => {}
        () = complete_local_activities(&taken_over.worker, &mut rng) => unreachable!(),
    }
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(bodies(&store, "s"), (1..=appends).collect::<Vec<_>>());
    let requests = store.requests();
    let (first_worker, new_worker) = requests.split_at(appends.into());
    assert_eq!(new_worker, &first_worker[1..]);
}

// The Store refuses an append, and Workflow Task 1 completes at its heartbeat while a Local
// Activity runs. A completion at the heartbeat doesn't fail for the refusal, and its marker with
// `seq` 0 records the refusal. A new Worker takes the run over and sends nothing, and a later
// `FlushStream` fails with the refusal from History.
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
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "missing"), local_activity(1)],
        Some(Job::ResolveActivity(_)) => vec![flush(1, "missing")],
        Some(Job::ResolveStreamFlush(_)) => vec![complete()],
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
    let refused = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(not_found),
        }],
        ..flush_marker(0, "missing", vec![], 0, 1)
    };
    assert_eq!(markers(&run.sent()[0]), [refused]);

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
    assert_eq!(store.requests().len(), 1);
}

// History has a marker with `seq` 0 that records the refusal of append 2 to Stream "s", and no
// marker of `FlushStream` 1, which comes between appends 1 and 2. On a new Worker, flush 1 goes
// live and covers only append 1, so it succeeds with the offset from History. Flush 2 covers
// append 2 and fails with the refusal. Nothing reaches the Store.
#[tokio::test]
async fn a_refusal_from_history_goes_to_the_flush_that_covers_its_append() {
    let store = store(&["s"]).await;
    let offset = 43u64.to_be_bytes().to_vec();
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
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

// The case that the marker of the flushes that Core made exists for. Workflow Task 1 appends and
// starts a Local Activity that runs past the heartbeat, so the task completes at the heartbeat
// with no other command. The run is evicted during task 2, and its replacement replays both tasks.
// With chunking on, a task with no event in History would merge into the open task, which runs
// live, so the replay would push append 1 again. With chunking off, the replayed append would wait
// and go live when task 2 starts. The marker with `seq` 0 drops it in both cases.
#[rstest::rstest]
#[case::chunking_on(false)]
#[case::chunking_off(true)]
#[tokio::test]
async fn a_task_that_completes_at_its_heartbeat_replays_its_appends_once(#[case] off: bool) {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.chunking_off = off;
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
                        // An Activity cancelled before its command is sent leaves no event, and
                        // its result arrives in an activation of its own.
                        activities += 1;
                        let activity = ScheduleActivity {
                            seq: activities,
                            activity_id: format!("a{activities}"),
                            cancellation_type: ActivityCancellationType::TryCancel as i32,
                            ..default_act_sched()
                        };
                        commands.push(activity.into());
                        commands.push(RequestCancelActivity { seq: activities }.into());
                    }
                }
            }
            if step == steps {
                // A Local Activity scheduled alongside the last command can resolve before the
                // completion is sent, which puts its marker after the last command, and then a
                // replay Worker never evicts the run. Cancelling an Activity alongside the last
                // command would produce an activation after it.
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
/// On a Worker that takes the run over, an activation that repeats activations from the `earlier`
/// Worker takes the same steps they took.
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
            let count = joined(&earlier.first, earlier.at, &jobs);
            let again = &earlier.first[earlier.at..];
            assert!(count > 0, "{jobs:?} doesn't give {again:?} again");
            let steps = earlier.taken[earlier.at..earlier.at + count].concat();
            earlier.at += count;
            steps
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

/// Returns how many first-run activations in `first`, starting at `at`, concatenate to the jobs of
/// a single replay activation (`jobs`), or 0 if none do.
fn joined(first: &[Vec<String>], at: usize, jobs: &[String]) -> usize {
    let mut rest = jobs;
    for (count, activation) in (1..).zip(&first[at.min(first.len())..]) {
        let Some(after) = rest.strip_prefix(&activation[..]) else {
            return 0;
        };
        rest = after;
        if rest.is_empty() {
            return count;
        }
    }
    0
}

/// Returns the replay's commands for an activation with `jobs`. For an activation that merges
/// several first-run activations, Workflow code takes the `script` steps the first run took in
/// each of them (`taken`).
fn replayed(
    first: &[Vec<String>],
    script: &[Vec<Command>],
    taken: &[Vec<usize>],
    at: &mut usize,
    jobs: &[String],
) -> Vec<Command> {
    let count = joined(first, *at, jobs).max(1);
    let steps = taken.iter().skip(*at).take(count).flatten();
    *at += count;
    steps
        .flat_map(|step| script[*step].iter().cloned())
        .collect()
}

/// Summarizes a job as `flush 3`, `flush 3 failed`, `local 2`, `activity 1 cancelled`, or its
/// variant name.
fn summary(job: &Job) -> String {
    match job {
        Job::ResolveStreamFlush(ResolveStreamFlush {
            seq,
            status: Some(resolve_stream_flush::Status::Failed(_)),
        }) => format!("flush {seq} failed"),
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

// Generated Workflow code mixes appends and flushes with Local Activities, queries, rejected
// Updates, Activities cancelled before their command is sent, and slow Store answers. Replaying its
// History must deliver the same jobs in the same activations, except that with chunking on one
// replay activation may hold the jobs of several consecutive ones, in order. Half the runs have
// chunking off, and in some a new Worker takes over midway. Each Stream holds each append once.
#[tokio::test]
async fn a_replay_gives_the_activations_of_the_first_run() {
    let ids = ["s0", "s1", "s2"];
    let mut reached = Reached::default();
    for seed in 0..40 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        let script = script(&mut rng);
        let store = store(&ids).await;
        let chunking = seed % 2 == 0;
        // Each Workflow Task has a Signal, and some also have a query or an Update, but a task that
        // a completion asks for has no new event. Once per run, the server may hold the next task
        // back for a new Worker.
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
        let opts = |chunking_off| {
            let mut opts = StartOpts::new(&store);
            opts.chunking_off = chunking_off;
            opts.configure = long_try_deadline;
            let server = server.clone();
            opts.eager = Some(Box::new(move |completion, t| {
                (*server.lock())(completion, t)
            }));
            opts
        };
        let mut run = start(history(Duration::from_secs(60)), opts(!chunking));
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
            // The History already has the flags from the first completion.
            let history = run.history.lock().clone();
            run = start(history, opts(false));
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
        let workflow = |activation: &WorkflowActivation| {
            let jobs = with_events(&[variants(activation)]).concat();
            replayed(&first, &script, &progress.taken, &mut at, &jobs)
        };
        let replayed = with_events(&run.replay(workflow).await);
        assert_eq!(store.requests().len(), requests, "seed {seed}");
        if chunking {
            let mut at = 0;
            for jobs in &replayed {
                let count = joined(&first, at, jobs);
                assert!(count > 0, "seed {seed}: {replayed:?} {first:?}");
                at += count;
            }
            assert_eq!(at, first.len(), "seed {seed}: {replayed:?} {first:?}");
        } else {
            assert_eq!(replayed, first, "seed {seed}");
        }

        for (at, jobs) in live.iter().enumerate() {
            let summaries: Vec<String> = jobs.iter().map(summary).collect();
            for done in summaries
                .iter()
                .filter_map(|s| made.get(s.trim_end_matches(" failed")))
            {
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
