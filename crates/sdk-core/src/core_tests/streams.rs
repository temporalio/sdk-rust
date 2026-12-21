//! Tests for Workflow Stream appends and flushes that a dev server can't run. They need a scripted
//! History, a second Worker on the same run, or exact control of when the Store responds. The mock
//! server writes each completion into History, so a replay Worker can replay the same run.

use crate::{
    StreamRuntimes, StreamSettings, Worker, WorkerConfig, WorkflowErrorType, init_replay_worker,
    internal_flags::CoreInternalFlags,
    replay::{HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder, default_act_sched},
    test_help::{
        MockPollCfg, MocksHolder, PollWFTRespExt, ResponseType, WorkerExt, build_mock_pollers,
        hist_to_poll_resp, mock_worker, stream_store::MemoryStore, test_worker_cfg,
    },
    worker::{
        client::{
            MockWorkerClient, WorkflowTaskCompletion,
            mocks::{DEFAULT_TEST_CAPABILITIES, mock_manual_worker_client, mock_worker_client},
        },
        streams::{marker_details, peeked_marker, seq_hash},
    },
};
use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream};
use parking_lot::Mutex;
use prost::Message;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    task::Poll,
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
    AppendError, AppendReason, CreateError, DescribeError, ReadError, StreamRuntime, StreamStore,
    proto::{
        AppendRecord, AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest,
        CreateStreamResponse, DescribeStreamRequest, DescribeStreamResponse, ReadRecordsRequest,
        ReadRecordsResponse, WorkflowProducer, producer::Kind as ProducerKind, sdk::StreamRef,
    },
    record::StoreLimits,
};
use tokio::sync::{
    Notify,
    mpsc::{self, UnboundedReceiver},
    oneshot,
};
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

/// Returns the `ResolveStreamFlush` jobs among `jobs`, in order.
fn flush_results(jobs: &[Vec<Job>]) -> Vec<Job> {
    let jobs = jobs.concat().into_iter();
    jobs.filter(|job| matches!(job, Job::ResolveStreamFlush(_)))
        .collect()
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

// A History can end in a Workflow Task that didn't complete, which the machines treat as live. A
// replay Worker still sends none of its Stream commands to the Store, so the completion records a
// watermark of 0.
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
    assert_eq!(
        markers,
        [flush_marker(0, "a", vec![], 0, 0, &[1])],
        "{sent:?}"
    );
    assert!(store.requests().is_empty());
}

// Workflow Task 1 appends to Streams "a" and "b". A new Worker takes Workflow Task 2 with code that
// sends some of those appends to the other Stream. The `seq` hash of a marker catches that, with or
// without results in History. The marker of "a" comes first, so its hash fails the replay before
// any check of "b". With no hash, the watermark of "b" above its last replayed append catches a
// swap of two appends with results. The replay fails before the Store receives a moved append, so
// no Stream receives an append of the other.
#[rstest::rstest]
#[case::with_results(
    &[(1, "a"), (2, "b")],
    &[(1, "b"), (2, "a")],
    false,
    true,
    "sent other appends to Stream `a`"
)]
#[case::below_the_last_append(
    &[(1, "a"), (2, "b"), (3, "b")],
    &[(1, "b"), (2, "a"), (3, "b")],
    false,
    true,
    "sent other appends to Stream `a`"
)]
#[case::pending(
    &[(1, "a"), (2, "b")],
    &[(1, "b"), (2, "a")],
    true,
    true,
    "sent other appends to Stream `a`"
)]
#[case::with_results_and_no_hash(
    &[(1, "a"), (2, "b")],
    &[(1, "b"), (2, "a")],
    false,
    false,
    "The last append of Workflow code to Stream `b` is 1"
)]
#[tokio::test]
async fn a_new_worker_with_swapped_appends_fails_as_nondeterministic(
    #[case] first: &'static [(u32, &'static str)],
    #[case] changed: &'static [(u32, &'static str)],
    #[case] pending: bool,
    #[case] hashed: bool,
    #[case] message: &str,
) {
    let store = store(&["a", "b"]).await;
    if pending {
        store.hold_stream("a");
        store.hold_stream("b");
    }
    let reported = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    let report = reported.clone();
    opts.eager = Some(Box::new(move |_, _| {
        report.notify_one();
        None
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let appends = first.iter().map(|(seq, id)| append(*seq, id).into());
    run.worker
        .submit_stream_commands(&run_id, appends.collect());
    // A completion doesn't wait for its appends, so they reach Core early, and the Store writes
    // them before the completion unless it holds them.
    if !pending {
        store.wait_for_answers(first.len()).await;
    }
    respond(&run.worker, &init, |_| vec![]).await;
    let workflow = |appends: &'static [(u32, &'static str)]| {
        move |activation: &WorkflowActivation| match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                appends.iter().map(|(seq, id)| append(*seq, id)).collect()
            }
            Some(Job::SignalWorkflow(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let leave = async {
        reported.notified().await;
        run.worker.request_workflow_eviction(&run_id);
        std::future::pending::<()>().await
    };
    tokio::select! {
        _ = run.drive(workflow(first)) => {}
        () = leave => unreachable!(),
    };
    run.worker.drain_pollers_and_shutdown_ref().await;
    // The first Worker's run stopped its held calls before the Store wrote them.
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("a");
    store.release_stream("b");
    let on = |id: &str| -> Vec<u8> {
        let appends = first.iter().filter(|(_, stream)| *stream == id);
        appends
            .map(|(seq, _)| u8::try_from(*seq).unwrap())
            .collect()
    };
    let written = if pending {
        (vec![], vec![])
    } else {
        (on("a"), on("b"))
    };
    assert_eq!((bodies(&store, "a"), bodies(&store, "b")), written);

    let mut t = run.history.lock().clone();
    if !hashed {
        strip_markers(&mut t, |marker| marker.seq_hash = vec![]);
    }
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let taken_over = start(t, opts);
    let jobs = taken_over.drive(workflow(changed)).await;
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    let failed = taken_over.failed.lock().clone();
    let [(WorkflowTaskFailedCause::NonDeterministicError, received)] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert!(received.contains(message), "{received}");
    assert_eq!(
        (bodies(&store, "a"), bodies(&store, "b")),
        written,
        "{jobs:?}"
    );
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
// turns it off. The run keeps the mode of its first completion, so the Stream command in the next
// Workflow Task fails it.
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

// A Store may return no offset for an append. The flush of appends 1 and 2 returns the offset of
// append 1, not the empty offset of append 2.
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

// Workflow code ends the Workflow while the Store holds appends 2 and 3. Core sends the command
// that ends the Workflow immediately, and drops the appends when the run leaves the cache, so the
// Store writes neither append after the release. The markers of "a" and "b" record a watermark of
// 0, so History shows that neither append has a result.
#[tokio::test]
async fn the_workflow_ends_immediately_without_its_pending_appends() {
    let store = store(&["a", "b", "c"]).await;
    store.hold_stream("a");
    store.hold_stream("b");
    let mut opts = StartOpts::new(&store);
    let (held, at_completion) = (store.clone(), Arc::new(Mutex::new(vec![])));
    let seen = at_completion.clone();
    opts.eager = Some(Box::new(move |_, _| {
        seen.lock().push(held.pending_calls() > 0);
        None
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let workflow: Workflow = |_| vec![append(1, "c"), flush(1, "c"), append(2, "a")];
    respond(&run.worker, &init, workflow).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(flushes(&resolved, 1), "{resolved:?}");
    store.wait_until(|store| store.pending_calls() == 1).await;
    respond(&run.worker, &resolved, |_| vec![append(3, "b"), complete()]).await;
    assert!(run.drive(|_| vec![]).await.is_empty());
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(*run.failed.lock(), []);
    assert_eq!(*at_completion.lock(), [true]);
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert!(!completion.force_create_new_workflow_task);
    let end = [
        CommandType::RecordMarker,
        CommandType::RecordMarker,
        CommandType::RecordMarker,
        CommandType::CompleteWorkflowExecution,
    ];
    assert_eq!(command_types(completion), end);
    let markers = markers(completion);
    let [flush, rest @ ..] = &markers[..] else {
        panic!("{markers:?}");
    };
    assert_eq!((flush.seq, flush.count), (1, Some(1)));
    let dropped = [
        flush_marker(0, "a", vec![], 0, 0, &[2]),
        flush_marker(0, "b", vec![], 0, 0, &[3]),
    ];
    assert_eq!(rest, dropped);
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("a");
    store.release_stream("b");
    assert_eq!(store.records("a"), []);
    assert_eq!(store.records("b"), []);
}

// History closes the run in Workflow Task 1, whose append 1 has no result, as after a completion
// that ended the Workflow while append 1 waited. A legacy query on the closed run and a replay Worker both
// replay that Workflow Task, and neither sends append 1 to the Store.
#[tokio::test]
async fn a_replay_of_a_closed_run_sends_no_append_of_its_last_task() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    let completed = t.current_event_id();
    add_marker(&mut t, completed, &flush_marker(0, "s", vec![], 0, 0, &[1]));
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

// During a Store outage, the pending `FlushStream` 1 completes Workflow Task 1 at its heartbeat,
// like a running Local Activity. After `outage_deadline`, `FlushStream` 1 fails, and append 1
// stays pending. The Store writes append 1 after the outage, and then append 2, so `FlushStream` 2
// returns the offset of append 2.
#[tokio::test]
async fn a_store_outage_fails_the_flush_stream_and_keeps_the_append() {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut opts = StartOpts::new(&store);
    // `outage_deadline` passes after the heartbeat of Workflow Task 1, at 160 ms, and before the
    // heartbeat of Workflow Task 2.
    opts.configure = |wc| {
        let settings = StreamSettings::builder()
            .outage_deadline(Duration::from_millis(250))
            .build();
        wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings);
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
    let workflow = |activation: &WorkflowActivation| {
        if flushes(activation, 1) {
            store.release_stream("s");
        }
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
            Some(Job::SignalWorkflow(signal)) if signal.signal_name == "again" => {
                vec![append(2, "s"), flush(2, "s")]
            }
            _ if flushes(activation, 2) => vec![complete()],
            _ => vec![],
        }
    };
    let jobs = run.drive(&workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(run.sent()[0].force_create_new_workflow_task);
    // Under load, `outage_deadline` can pass before Core delivers the "go" Signal, so one
    // activation has both. Core sorts a Signal before a flush result.
    let all = jobs.concat();
    let [
        Job::InitializeWorkflow(_),
        Job::SignalWorkflow(go),
        Job::ResolveStreamFlush(result),
        Job::SignalWorkflow(again),
        written,
    ] = &all[..]
    else {
        panic!("{jobs:?}");
    };
    assert_eq!((&*go.signal_name, &*again.signal_name), ("go", "again"));
    assert_eq!(bodies(&store, "s"), [1, 2]);
    let offset = store.records("s")[1].offset.clone();
    assert_eq!(*written, flushed(2, offset));
    let Some(resolve_stream_flush::Status::Failed(failure)) = &result.status else {
        panic!("{result:?}");
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        panic!("{failure:?}");
    };
    assert_eq!(info.r#type, "stream_store_unavailable");
    assert_eq!(
        failure.message,
        "The oldest pending append to this Stream has been the oldest for 250ms with no result"
    );
    let markers: Vec<_> = run.sent().iter().flat_map(markers).collect();
    assert!(
        markers.iter().all(|marker| marker.refusals.is_empty()),
        "{markers:?}"
    );
    let requests = store.requests().len();
    let replayed = run.replay(&workflow).await;
    assert_eq!(flush_results(&replayed), flush_results(&jobs));
    assert_eq!(store.requests().len(), requests);
}

// The Store is down, so `FlushStream` 1 fails at `outage_deadline`, and append 1 stays pending. A
// new Worker then takes over the run. History has no result for append 1, so the new Worker sends
// it again with its first request id, and `FlushStream` 2 returns its offset.
#[tokio::test]
async fn a_new_worker_sends_the_appends_that_were_pending_after_an_outage() {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut opts = StartOpts::new(&store);
    opts.configure = |wc| {
        let settings = StreamSettings::builder()
            .outage_deadline(Duration::from_millis(50))
            .build();
        wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings);
    };
    let left = Arc::new(Notify::new());
    let reported = left.clone();
    // The server holds the next Workflow Task back for the new Worker.
    opts.eager = Some(Box::new(move |_, t| {
        t.add_we_signaled("go", vec![]);
        t.add_workflow_task_scheduled_and_started();
        reported.notify_one();
        None
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![flush(2, "s")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let leave = async {
        left.notified().await;
        run.worker.request_workflow_eviction(&run_id);
        std::future::pending::<()>().await
    };
    let first = tokio::select! {
        jobs = run.drive(workflow) => jobs,
        () = leave => unreachable!(),
    };
    run.worker.drain_pollers_and_shutdown_ref().await;
    // The first Worker's run stopped its call before the Store wrote it.
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("s");

    let history = run.history.lock().clone();
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task_of(&history))];
    let taken_over = start(history, opts);
    let jobs = taken_over.drive(workflow).await;
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(bodies(&store, "s"), [1]);
    let offset = store.records("s")[0].offset.clone();
    let results = flush_results(&jobs);
    assert_eq!(results[0], flush_results(&first)[0]);
    assert_eq!(results[1], flushed(2, offset));
    let requests = store.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
}

// A Store outage keeps append 1 pending through three completions. Only the first one records a
// marker with `seq` 0, which counts append 1. The other two add nothing to History. The completion
// after the outage records the new watermark, and a replay of that History passes.
#[tokio::test]
async fn completions_during_an_outage_record_one_marker() {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut opts = StartOpts::new(&store);
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    opts.tasks = Some(receiver);
    let third = Arc::new(Notify::new());
    let reported = third.clone();
    let mut completions = 0;
    opts.eager = Some(Box::new(move |_, t| {
        completions += 1;
        match completions {
            1 | 2 => {
                t.add_we_signaled("wait", vec![]);
                Some(next_task(t))
            }
            3 => {
                reported.notify_one();
                None
            }
            _ => None,
        }
    }));
    let t = history(Duration::from_secs(60));
    tasks.send(task_of(&t)).unwrap();
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::SignalWorkflow(signal)) if signal.signal_name == "go" => vec![complete()],
        _ => vec![],
    };
    let after_the_outage = async {
        third.notified().await;
        store.release_stream("s");
        store.wait_for_answers(1).await;
        let task = {
            let mut t = run.history.lock();
            t.add_we_signaled("go", vec![]);
            next_task(&mut t)
        };
        tasks.send(task).unwrap();
    };
    let (jobs, ()) = tokio::join!(run.drive(workflow), after_the_outage);
    drop(tasks);
    run.worker.drain_pollers_and_shutdown_ref().await;
    let markers: Vec<_> = run.sent().iter().map(markers).collect();
    let offset = store.records("s")[0].offset.clone();
    let expected = [
        vec![flush_marker(0, "s", vec![], 0, 0, &[1])],
        vec![],
        vec![],
        vec![flush_marker(0, "s", offset, 0, 1, &[])],
    ];
    assert_eq!(markers, expected, "{jobs:?}");
    run.replay(workflow).await;
}

/// Sets a `max_pending_append_bytes` of 1, so two pending appends to a Store are over it.
fn limit_of_one_byte(wc: &mut WorkerConfig) {
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings);
}

/// Returns the `seq` of the append of each Store call, in order.
fn called(store: &MemoryStore) -> Vec<u8> {
    let calls = store.calls().into_iter();
    calls
        .map(|call| call.records[0].body.as_ref().unwrap().data[0])
        .collect()
}

/// Asserts that the Workflow Task failed once for `max_pending_append_bytes`, at its heartbeat.
fn failed_at_heartbeat(run: &Run, started: Instant, task_timeout: Duration) {
    assert!(started.elapsed() >= task_timeout.mul_f32(0.8));
    let failed = run.failed.lock().clone();
    let [(WorkflowTaskFailedCause::PendingStreamAppendsLimitExceeded, _)] = &failed[..] else {
        panic!("{failed:?}");
    };
}

// Workflow Task 1 appends to Stream "s", and the Store holds the calls. Workflow Task 2 appends to
// Streams "s" and "t" of the same Store, over `max_pending_append_bytes`, and flushes both. Core
// sends none of those appends, waits with no completion until the heartbeat, and fails Workflow
// Task 2. The retry sends the appends of Workflow Task 1 again, and its own appends wait until the
// Store answers them. It completes in one Workflow Task, and each Record is in its Stream once.
// Workflow Task 1 may go over the limit, since no other append is pending.
#[tokio::test]
async fn appends_over_the_limit_fail_the_task_at_its_heartbeat_and_the_retry_writes_them_once() {
    let task_timeout = Duration::from_millis(500);
    let record = AppendRecord {
        body: Some(Payload {
            data: vec![0],
            ..Default::default()
        }),
    };
    for seed in 0..10 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        let first: u32 = rng.random_range(1..=3);
        let streams: Vec<&str> = (0..rng.random_range(1..=3))
            .map(|_| ["s", "t"][rng.random_range(0..2)])
            .collect();
        let all = first as usize + streams.len();
        let settings = StreamSettings::builder()
            .max_pending_append_bytes(rng.random_range(1..all * record.encoded_len()))
            .build();
        let store = store(&["s", "t"]).await;
        store.hold_stream("s");
        store.hold_stream("t");
        let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => (1..=first).map(|seq| append(seq, "s")).collect(),
            Some(Job::SignalWorkflow(_)) => {
                let appends = streams.iter().zip(first + 1..);
                let appends = appends.map(|(id, seq)| append(seq, id));
                appends.chain([flush(1, "s")]).collect()
            }
            _ if flushes(activation, 1) => vec![flush(2, "t")],
            _ if flushes(activation, 2) => vec![complete()],
            _ => vec![],
        };
        let mut opts = StartOpts::new(&store);
        opts.runtimes = runtimes(store.clone()).with_settings(settings);
        opts.fails = 1;
        let mut served = false;
        opts.eager = Some(Box::new(move |_, t| {
            assert!(
                !std::mem::replace(&mut served, true),
                "Workflow Task 2 completed"
            );
            t.add_we_signaled("go", vec![]);
            Some(next_task(t))
        }));
        let run = start(history(task_timeout), opts);
        let started = Instant::now();
        run.drive(workflow).await;
        run.worker.drain_pollers_and_shutdown_ref().await;
        failed_at_heartbeat(&run, started, task_timeout);
        let appends_of_task_1: Vec<u8> = (1..=first as u8).collect();
        assert_eq!(called(&store), appends_of_task_1);
        // The run stopped its calls before the Store wrote them.
        store.wait_until(|store| store.pending_calls() == 0).await;

        let mut t = run.history.lock().clone();
        t.add_workflow_task_failed_with_failure(
            WorkflowTaskFailedCause::PendingStreamAppendsLimitExceeded,
            Default::default(),
        );
        t.add_workflow_task_scheduled_and_started();
        // The retry doesn't reach its heartbeat while the Store holds the calls.
        t.modify_event(1, |started| {
            if let Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) =
                &mut started.attributes
            {
                a.workflow_task_timeout = Some(Duration::from_secs(10).try_into().unwrap());
            }
        });
        let mut task = task_of(&t);
        task.attempt = 2;
        let mut opts = StartOpts::new(&store);
        opts.runtimes = runtimes(store.clone()).with_settings(settings);
        opts.responses = vec![ResponseType::Raw(task)];
        let retry = start(t, opts);
        let init = retry.worker.poll_workflow_activation().await.unwrap();
        respond(&retry.worker, &init, workflow).await;
        let signal = retry.worker.poll_workflow_activation().await.unwrap();
        respond(&retry.worker, &signal, workflow).await;
        assert!(retry.sent().is_empty());
        store.release_stream("s");
        store.release_stream("t");
        let driven = tokio::time::timeout(Duration::from_secs(30), retry.drive(workflow)).await;
        driven.expect("The retry never completed");
        retry.worker.drain_pollers_and_shutdown_ref().await;
        assert_eq!(retry.sent().len(), 1);
        let to = |id| {
            let appends = streams.iter().zip(first as u8 + 1..);
            let appends = appends.filter(|(stream, _)| **stream == id);
            appends.map(|(_, seq)| seq).collect::<Vec<_>>()
        };
        let mut to_s = appends_of_task_1;
        to_s.extend(to("s"));
        assert_eq!((bodies(&store, "s"), bodies(&store, "t")), (to_s, to("t")));
    }
}

// Stores "mem" and "other" share the Store of the test. Workflow Task 1 appends to the Store
// `full`, and the Store holds the call. The next activation appends to both Stores, over the limit
// of `full`. Core sends neither append, and the Workflow Task fails at its heartbeat.
#[rstest::rstest]
#[case::the_first_store(STORE)]
#[case::the_second_store("other")]
#[tokio::test]
async fn appends_over_the_limit_of_one_store_go_to_no_store(#[case] full: &'static str) {
    let task_timeout = Duration::from_millis(500);
    let store = store(&["s", "t"]).await;
    store.hold_stream("s");
    store.hold_stream("t");
    let runtime = || Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    let names = [
        (STORE.to_string(), runtime()),
        ("other".to_string(), runtime()),
    ];
    let mut opts = StartOpts::new(&store);
    opts.runtimes = StreamRuntimes::new(names).unwrap();
    opts.configure = limit_of_one_byte;
    opts.fails = 1;
    let mut served = false;
    opts.eager = Some(Box::new(move |_, t| {
        assert!(
            !std::mem::replace(&mut served, true),
            "Workflow Task 2 completed"
        );
        t.add_we_signaled("go", vec![]);
        Some(next_task(t))
    }));
    let run = start(history(task_timeout), opts);
    // Store "mem" has Stream "s", and Store "other" has Stream "t".
    let append_to = |seq: u32, store: &str| -> Command {
        let id = if store == STORE { "s" } else { "t" };
        let Command::AppendToStream(mut append) = append(seq, id) else {
            unreachable!("`append` returns an append");
        };
        append.stream = Some(StreamRef {
            id: id.to_string(),
            store: store.to_string(),
        });
        append.into()
    };
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append_to(1, full)],
        Some(Job::SignalWorkflow(_)) => vec![append_to(2, STORE), append_to(3, "other")],
        _ => vec![],
    };
    let started = Instant::now();
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    failed_at_heartbeat(&run, started, task_timeout);
    let failed = run.failed.lock().clone();
    assert!(
        failed[0].1.contains(&format!("Store `{full}`")),
        "{failed:?}"
    );
    assert_eq!(called(&store), [1]);
}

// Lang hands over append 1, which goes to the Store, and append 2, which would take the pending
// appends past the limit, so Core holds it. With `room`, the Store answers append 1 and then holds
// its calls again. Core holds append 3 of a later hand-off too, so the completion, which adds
// append 4, finds no other pending append and sends appends 2 to 4 in order. Sending append 3 at
// its hand-off would leave appends 2 and 3 pending at the completion, and the Workflow Task would
// fail. Without `room`, the Workflow Task fails at its heartbeat with no completion, and the Store
// receives only append 1.
#[rstest::rstest]
#[case::room(true)]
#[case::no_room(false)]
#[tokio::test]
async fn appends_held_at_a_hand_off_wait_for_the_completion(#[case] room: bool) {
    let task_timeout = Duration::from_secs(2);
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut opts = StartOpts::new(&store);
    opts.configure = limit_of_one_byte;
    opts.fails = usize::from(!room);
    opts.served = None;
    let run = start(history(task_timeout), opts);
    let started = Instant::now();
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let hand_off = |seq| {
        let commands = vec![append(seq, "s").into()];
        run.worker.submit_stream_commands(&init.run_id, commands);
    };
    hand_off(1);
    store.wait_until(|store| store.calls().len() == 1).await;
    hand_off(2);
    if room {
        store.release_stream("s");
        store.wait_for_answers(1).await;
        store.hold_stream("s");
    }
    hand_off(3);
    respond(&run.worker, &init, |_| vec![append(4, "s")]).await;
    if room {
        assert_eq!(run.sent().len(), 1);
        store.release_stream("s");
        store.wait_for_answers(4).await;
        run.worker.drain_pollers_and_shutdown_ref().await;
        assert_eq!(called(&store), [1, 2, 3, 4]);
        assert_eq!(bodies(&store, "s"), [1, 2, 3, 4]);
        return;
    }
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(|_| vec![])).await;
    driven.expect("The Workflow Task never failed");
    run.worker.drain_pollers_and_shutdown_ref().await;
    failed_at_heartbeat(&run, started, task_timeout);
    assert!(run.sent().is_empty());
    assert_eq!(called(&store), [1]);
}

// Append 1 is pending when Workflow Task 2 issues append 2 and ends the Workflow, so append 2 is
// over `max_pending_append_bytes`. Core doesn't wait for room. It sends the command that ends the
// Workflow immediately, and the Store receives only append 1.
#[tokio::test]
async fn an_activation_that_ends_the_workflow_does_not_wait_for_its_held_appends() {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut opts = StartOpts::new(&store);
    opts.configure = limit_of_one_byte;
    let mut completions = 0;
    opts.eager = Some(Box::new(move |_, t| {
        completions += 1;
        (completions == 1).then(|| {
            t.add_we_signaled("go", vec![]);
            next_task(t)
        })
    }));
    // The heartbeat of this Workflow Task comes after the timeout below.
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![append(2, "s"), complete()],
        _ => vec![],
    };
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    driven.expect("The Workflow waited for its held append");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(*run.failed.lock(), []);
    let sent = run.sent();
    assert_eq!(sent.len(), 2);
    let end = [
        CommandType::RecordMarker,
        CommandType::CompleteWorkflowExecution,
    ];
    assert_eq!(command_types(&sent[1]), end);
    assert_eq!(
        markers(&sent[1]),
        [flush_marker(0, "s", vec![], 0, 0, &[2])]
    );
    assert_eq!(called(&store), [1]);
}

// Append 1 is pending when Workflow Task 2 issues append 2, so Core holds append 2. A query answer
// then completes Workflow Task 2 and forces Workflow Task 3, which still holds append 2. With
// `room`, the Store responds to append 1, and Core sends append 2. Without `room`, Workflow Task 3
// fails at its heartbeat, and the Store receives only append 1.
#[rstest::rstest]
#[case::room(true)]
#[case::no_room(false)]
#[tokio::test]
async fn a_query_answer_keeps_the_held_appends_for_the_next_task(#[case] room: bool) {
    let task_timeout = Duration::from_millis(500);
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut opts = StartOpts::new(&store);
    opts.configure = limit_of_one_byte;
    opts.fails = usize::from(!room);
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
    let run = start(history(task_timeout), opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![append(2, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        _ => vec![],
    };
    let started = Instant::now();
    for _ in ["init", "signal", "query"] {
        let activation = run.worker.poll_workflow_activation().await.unwrap();
        respond(&run.worker, &activation, workflow).await;
    }
    let sent = run.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].query_responses.len(), 1);
    assert!(sent[1].force_create_new_workflow_task);
    assert_eq!(called(&store), [1]);
    if room {
        store.release_stream("s");
        store.wait_for_answers(2).await;
        run.worker.drain_pollers_and_shutdown_ref().await;
        assert_eq!(*run.failed.lock(), []);
        assert_eq!(run.sent().len(), 3);
        assert_eq!(bodies(&store, "s"), [1, 2]);
        return;
    }
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    driven.expect("The Workflow Task never failed");
    run.worker.drain_pollers_and_shutdown_ref().await;
    failed_at_heartbeat(&run, started, task_timeout);
    assert_eq!(called(&store), [1]);
}

// A new Worker takes over a run whose append 1 has no result in History, in a Workflow Task with
// only an Update. Accepting the Update sends append 1, which then counts as pending, so Core holds
// append 2 of the Update handler. The Store holds append 1, so the Workflow Task fails at its
// heartbeat, and the Store receives only append 1.
#[tokio::test]
async fn an_append_that_replay_sends_counts_as_pending() {
    let task_timeout = Duration::from_millis(500);
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut t = history(task_timeout);
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    let completed = t.current_event_id();
    add_marker(&mut t, completed, &flush_marker(0, "s", vec![], 0, 0, &[1]));
    t.add_workflow_task_scheduled_and_started();
    let mut task = task_of(&t);
    task.add_update_request("u", t.current_event_id() - 1);
    let mut opts = StartOpts::new(&store);
    opts.configure = limit_of_one_byte;
    opts.responses = vec![ResponseType::Raw(task)];
    opts.fails = 1;
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::DoUpdate(_)) => vec![
            update_response(activation, update_response::Response::Accepted(())),
            append(2, "s"),
            flush(1, "s"),
        ],
        _ => vec![],
    };
    let started = Instant::now();
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    driven.expect("The Workflow Task never failed");
    run.worker.drain_pollers_and_shutdown_ref().await;
    failed_at_heartbeat(&run, started, task_timeout);
    assert_eq!(called(&store), [1]);
}

// The Store refuses append 1 to Stream "s", which nobody created, and no `FlushStream` waits for
// it. The refusal doesn't fail the completion, whether a query answer completes the Workflow Task
// or not. Its marker with `seq` 0 records the refusal, and `FlushStream` 1 in Workflow Task 2 fails
// with it. No Worker sends append 1 again, and a replay delivers the same result.
#[rstest::rstest]
#[tokio::test]
async fn a_refusal_that_no_flush_stream_waits_for_fails_no_completion(
    #[values(false, true)] queried: bool,
) {
    let store = store(&[]).await;
    let failure = StreamFailure {
        reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
        message: "Nobody created the Stream".to_string(),
    };
    let t = history(Duration::from_secs(60));
    let mut task = task_of(&t);
    if queried {
        task.queries.insert("q1".to_string(), query());
    }
    let mut opts = StartOpts::new(&store);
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
            commands.extend(cancelled(1));
            commands
        }
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::SignalWorkflow(_)) => vec![flush(1, "s")],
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
    store.wait_for_answers(1).await;
    respond(&resolved).await;
    let jobs = run.drive(&workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(*run.failed.lock(), []);
    let sent = run.sent();
    assert!(!sent[0].force_create_new_workflow_task);
    assert_eq!(sent[0].query_responses.len(), usize::from(queried));
    let kept = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(failure.clone()),
        }],
        ..flush_marker(0, "s", vec![], 0, 1, &[1])
    };
    assert_eq!(markers(&sent[0]), [kept]);
    let flushed = flush_results(&jobs);
    let [Job::ResolveStreamFlush(result)] = &flushed[..] else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_flush::Status::Failed(reported)) = &result.status else {
        panic!("{result:?}");
    };
    assert_eq!(reported.message, failure.message);
    assert_eq!(store.requests().len(), 1);
    assert_eq!(flush_results(&run.replay(&workflow).await), flushed);
    assert_eq!(store.requests().len(), 1);
}

// A Store that panics in append 1 gives it `StoreCorrupt`. Append 2 still goes to the Store,
// `FlushStream` 1 reports the panic, and `FlushStream` 2 doesn't report it again. No Workflow Task
// fails.
#[tokio::test]
async fn a_store_that_panics_fails_one_flush_with_store_corrupt() {
    let store = store(&["s"]).await;
    store.panic_once();
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "s"), flush(1, "s")],
        _ if flushes(activation, 1) => vec![flush(2, "s")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    let jobs = driven.expect("The panicked append has no result");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(*run.failed.lock(), []);
    let offset = store.records("s")[0].offset.clone();
    let flushed_jobs = flush_results(&jobs);
    let [Job::ResolveStreamFlush(first), second] = &flushed_jobs[..] else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_flush::Status::Failed(failure)) = &first.status else {
        panic!("{first:?}");
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        panic!("{failure:?}");
    };
    assert_eq!(
        (info.r#type.as_str(), failure.message.as_str()),
        ("stream_store_corrupt", "The Store panicked in this append")
    );
    assert_eq!(*second, flushed(2, offset));
    assert_eq!(bodies(&store, "s"), [2]);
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

// An eviction while a Local Activity runs reports a completion whose only output is the marker
// of an append that the Store wrote. Without it the replay would send that append again.
#[tokio::test]
async fn an_eviction_reports_the_marker_of_written_appends() {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    let first = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &first, |_| {
        vec![append(1, "s"), local_activity(1)]
    })
    .await;
    // The result and then the eviction request reach the run as local inputs, in that order.
    store.wait_for_answers(1).await;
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
        [flush_marker(0, "s", offset.clone(), 0, 1, &[1])]
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// The Store panics in append 1 with a payload that panics again when Core drops it, which ends the
// task that calls the Store for the run. `FlushStream` 1 can't receive a result, so the Workflow
// Task fails at its heartbeat. The retry starts a new task, which writes append 1, and the run
// completes.
#[tokio::test]
async fn a_task_that_ends_fails_the_workflow_task_at_its_heartbeat() {
    let task_timeout = Duration::from_millis(500);
    let store = store(&["s"]).await;
    store.panic_past_the_call();
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(history(task_timeout), opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    let started = Instant::now();
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    driven.expect("The Workflow Task never failed");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(started.elapsed() >= task_timeout.mul_f32(0.8));
    let failed = run.failed.lock().clone();
    let [(WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure, _)] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert!(run.sent().is_empty());

    let mut t = run.history.lock().clone();
    t.add_workflow_task_failed_with_failure(
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
        Default::default(),
    );
    t.add_workflow_task_scheduled_and_started();
    let mut task = task_of(&t);
    task.attempt = 2;
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task)];
    let retry = start(t, opts);
    let driven = tokio::time::timeout(Duration::from_secs(30), retry.drive(workflow)).await;
    driven.expect("The retry never completed");
    retry.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(bodies(&store, "s"), [1]);
}

// The Store call of append 1 blocks its thread while Core evicts the run, and the same Worker takes
// the run again before the call returns. The Store then refuses that call. The new run drops the
// result from the task that it replaced, so flush 1 returns the result of the new calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_taken_again_drops_the_result_of_its_stopped_task() {
    // The first call blocks the thread that polls it, so its task reports it after the eviction.
    // The later calls go to `store`, and `dropped` receives a message for each that Core drops.
    struct Blocking {
        store: Arc<MemoryStore>,
        first: Mutex<Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
        dropped: mpsc::UnboundedSender<()>,
    }
    struct Dropped(mpsc::UnboundedSender<()>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    impl StreamStore for Blocking {
        fn create_stream<'a>(
            &'a self,
            request: &'a CreateStreamRequest,
            request_id: &'a str,
        ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>> {
            self.store.create_stream(request, request_id)
        }

        fn append_records<'a>(
            &'a self,
            request: &'a AppendRecordsRequest,
            request_id: &'a str,
        ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>> {
            let Some((entered, released)) = self.first.lock().take() else {
                let dropped = Dropped(self.dropped.clone());
                let call = self.store.append_records(request, request_id);
                return Box::pin(async move {
                    let answer = call.await;
                    std::mem::forget(dropped);
                    answer
                });
            };
            let _ = entered.send(());
            Box::pin(std::future::poll_fn(move |_| {
                released.recv().expect("The test releases the first call");
                Poll::Ready(Err(AppendError::operation(AppendReason::NotFound, "Gone")))
            }))
        }

        fn read_records<'a>(
            &'a self,
            request: &'a ReadRecordsRequest,
        ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
            self.store.read_records(request)
        }

        fn describe_stream<'a>(
            &'a self,
            request: &'a DescribeStreamRequest,
        ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>> {
            self.store.describe_stream(request)
        }
    }
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let (entered, in_store) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (dropped, mut dropped_calls) = mpsc::unbounded_channel();
    let blocking = Blocking {
        store: store.clone(),
        first: Mutex::new(Some((entered, released))),
        dropped,
    };
    let (tasks, received) = mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.runtimes = runtimes(Arc::new(blocking));
    opts.tasks = Some(received);
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    tasks.send(task_of(&run.history.lock())).unwrap();
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "s"), flush(1, "s")],
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, workflow).await;
    in_store.await.unwrap();
    run.worker.request_workflow_eviction(&init.run_id);
    let (jobs, evicted) = drive_until_evicted(&run.worker, workflow).await;
    assert_eq!(evicted, Some(EvictionReason::LangRequested), "{jobs:?}");
    tasks.send(next_task(&mut run.history.lock())).unwrap();
    let answer_late = async {
        store.wait_until(|store| store.pending_calls() == 2).await;
        release.send(()).unwrap();
        // The stopped task sends its answer before it ends and drops its own call of append 2.
        dropped_calls.recv().await.unwrap();
        store.release_stream("s");
        std::future::pending::<()>().await
    };
    let driven = async {
        tokio::select! {
            driven = drive_until_evicted(&run.worker, workflow) => driven,
            () = answer_late => unreachable!(),
        }
    };
    let driven = tokio::time::timeout(Duration::from_secs(30), driven).await;
    let (jobs, evicted) = driven.expect("The run was never evicted");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(evicted, Some(EvictionReason::WorkflowExecutionEnding));
    let offset = store.records("s")[1].offset.clone();
    assert_eq!(flush_results(&jobs), [flushed(1, offset)]);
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

// A Workflow Task that has only an Update holds its Stream commands until Workflow code accepts the
// Update. Core then sends the held commands in command order, before a later command of their
// Stream.
#[tokio::test]
async fn held_commands_go_live_in_order_before_a_new_one() {
    let store = store(&["s"]).await;
    // Workflow Task 1 completed with its three appends pending.
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    let completed = t.current_event_id();
    add_marker(
        &mut t,
        completed,
        &flush_marker(0, "s", vec![], 0, 0, &[1, 2, 3]),
    );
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

/// The Workflow Task that a new Worker receives for a run whose append has no result.
#[derive(Clone, Copy, Debug)]
enum TakenOverAt {
    ASignal,
    /// A task with only an Update, which Workflow code accepts.
    AnAcceptedUpdate,
    /// A task with only an Update, which Workflow code rejects. The next task has a Signal.
    ARejectedUpdate,
    /// Workflow Task 3. The first Worker completed Workflow Task 2, whose flush of Stream "b"
    /// reports on the held append.
    ALaterTask,
}

// A new Worker sends only the appends above the watermarks in History, with the first Worker's
// attempt and request id. In a Workflow Task with only an Update, it waits until the Update is
// accepted. A completion forces a new Workflow Task only while an append waits to be sent, such as
// after a rejected Update, and not for an append that waits for the Store.
#[rstest::rstest]
#[case::a_signal(TakenOverAt::ASignal)]
#[case::an_accepted_update(TakenOverAt::AnAcceptedUpdate)]
#[case::a_rejected_update(TakenOverAt::ARejectedUpdate)]
#[case::a_later_task(TakenOverAt::ALaterTask)]
#[tokio::test]
async fn a_new_worker_sends_only_the_appends_with_no_result_in_history(#[case] at: TakenOverAt) {
    let store = store(&["a", "b"]).await;
    store.hold_stream("b");
    let later = matches!(at, TakenOverAt::ALaterTask);
    let left = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    let (reported, released) = (left.clone(), store.clone());
    let mut completions = 0;
    // The server holds the next Workflow Task back for the new Worker.
    opts.eager = Some(Box::new(move |completion, t| {
        assert!(!completion.force_create_new_workflow_task);
        completions += 1;
        if later && completions == 1 {
            released.release_stream("b");
            t.add_we_signaled("go", vec![]);
            return Some(next_task(t));
        }
        match at {
            TakenOverAt::ASignal => t.add_we_signaled("go", vec![]),
            TakenOverAt::ALaterTask => t.add_we_signaled("done", vec![]),
            TakenOverAt::AnAcceptedUpdate | TakenOverAt::ARejectedUpdate => {}
        }
        t.add_workflow_task_scheduled_and_started();
        reported.notify_one();
        None
    }));
    let run = start(history(Duration::from_secs(60)), opts);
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
        left.notified().await;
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
    assert_eq!(
        markers(&run.sent()[0]),
        [
            flush_marker(1, "a", offset, 1, 2, &[2]),
            flush_marker(0, "b", vec![], 0, 0, &[1])
        ]
    );
    // The first Worker's run stopped its call before the Store wrote it.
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
    let mut rejected = matches!(at, TakenOverAt::ARejectedUpdate);
    opts.eager = Some(Box::new(move |completion, t| {
        // Only the completion that rejects the Update holds an append that Core hasn't sent.
        let unsent = std::mem::take(&mut rejected);
        assert_eq!(completion.force_create_new_workflow_task, unsent);
        unsent.then(|| {
            t.add_we_signaled("go", vec![]);
            next_task(t)
        })
    }));
    let taken_over = start(history, opts);
    taken_over.drive(workflow).await;
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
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

// History records the refusal of append 2 and no result of `FlushStream` 1, which comes between
// appends 1 and 2. On a new Worker flush 1 succeeds, and flush 2 fails with the refusal.
#[tokio::test]
async fn a_refusal_from_history_fails_the_flush_after_its_append() {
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
        ..flush_marker(0, "s", offset.clone(), 0, 2, &[1, 2])
    };
    add_marker(&mut t, completed, &marker);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let run = start(t, StartOpts::new(&store));
    // Flush 1 can have its result before Workflow Task 2 has its first activation, so the result
    // can come with the Signal.
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s"), append(2, "s")],
        _ if flushes(activation, 1) => vec![flush(2, "s")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let results = flush_results(&jobs);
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

// In Workflow Task 1, `FlushStream` 1 failed in an outage, and then the Store refused append 1.
// History has the failure of flush 1 and the refusal in the marker with `seq` 0. On a new Worker,
// `FlushStream` 2 fails with the refusal, because flush 1 reported only the outage.
#[tokio::test]
async fn a_refusal_after_a_flush_that_failed_in_an_outage_fails_the_next_flush() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    let completed = t.current_event_id();
    let outage = StreamFailure {
        reason: "STREAM_ERROR_REASON_STORE_UNAVAILABLE".to_string(),
        message: "The oldest pending append to this Stream has been the oldest for 1s with no \
                  result"
            .to_string(),
    };
    let failed = StreamFlushMarkerData {
        result: Some(stream_flush_marker_data::Result::Failure(outage)),
        ..flush_marker(1, "s", vec![], 1, 1, &[1])
    };
    add_marker(&mut t, completed, &failed);
    let not_found = StreamFailure {
        reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
        message: "Nobody created the Stream".to_string(),
    };
    let watermark = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(not_found),
        }],
        ..flush_marker(0, "s", vec![], 0, 1, &[])
    };
    add_marker(&mut t, completed, &watermark);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let run = start(t, StartOpts::new(&store));
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![flush(2, "s")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let results = flush_results(&jobs);
    let [_, Job::ResolveStreamFlush(second)] = &results[..] else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_flush::Status::Failed(failure)) = &second.status else {
        panic!("{second:?}");
    };
    assert_eq!(failure.message, "Nobody created the Stream");
    assert_eq!(store.requests(), []);
}

// The marker with `seq` 0 of Workflow Task 1 keeps the refusal of append 1, and `FlushStream` 1 in
// Workflow Task 2 reports it. On a new Worker, `FlushStream` 2 in Workflow Task 3 succeeds.
#[tokio::test]
async fn a_refusal_that_a_flush_in_history_reported_fails_no_later_flush() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    let first = t.current_event_id();
    let not_found = StreamFailure {
        reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
        message: "Nobody created the Stream".to_string(),
    };
    let kept = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(not_found.clone()),
        }],
        ..flush_marker(0, "s", vec![], 0, 1, &[1])
    };
    add_marker(&mut t, first, &kept);
    t.add_we_signaled("go", vec![]);
    t.add_full_wf_task();
    let second = t.current_event_id();
    let reported = StreamFlushMarkerData {
        result: Some(stream_flush_marker_data::Result::Failure(not_found)),
        ..flush_marker(1, "s", vec![], 1, 1, &[])
    };
    add_marker(&mut t, second, &reported);
    t.add_we_signaled("again", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let run = start(t, StartOpts::new(&store));
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::SignalWorkflow(signal)) if signal.signal_name == "go" => vec![flush(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![flush(2, "s")],
        _ if flushes(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let results = flush_results(&jobs);
    let [_, second] = &results[..] else {
        panic!("{jobs:?}");
    };
    assert_eq!(*second, flushed(2, vec![]));
    assert_eq!(store.requests(), []);
}

// Flush 2 has its result before flush 1, so History has their markers in that order. Changed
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

/// Starts a run whose mock server answers each completion that doesn't end the Workflow with a
/// new Workflow Task. That task has a Signal named after the number of the completion.
fn signalled_run(store: &Arc<MemoryStore>) -> Run {
    let mut opts = StartOpts::new(store);
    let mut completions = 0;
    opts.eager = Some(Box::new(move |completion, t| {
        completions += 1;
        let ended = command_types(completion).contains(&CommandType::CompleteWorkflowExecution);
        (!ended).then(|| {
            t.add_we_signaled(&completions.to_string(), vec![]);
            next_task(t)
        })
    }));
    start(history(Duration::from_secs(60)), opts)
}

/// Replays the History of `run` with `workflow` on a replay Worker, and returns the eviction
/// reason.
async fn replay_reason(
    run: &Run,
    workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> Option<EvictionReason> {
    let mut opts = StartOpts::new(&run.store);
    opts.replay = true;
    let replay = start(run.history.lock().clone(), opts);
    let (_, evicted) = drive_until_evicted(&replay.worker, workflow).await;
    replay.worker.drain_pollers_and_shutdown_ref().await;
    evicted
}

// A run appends `seq` 1 and 2 to Stream A, flushes A and appends `seq` 3 to X in one Workflow
// Task. A replay that appends `seq` 1 to X and `seq` 2 to A keeps `appended_through` of the flush
// and the count of the marker for X. It fails, because the marker of the flush has `count` 2 and
// the replay has one append to A before the flush. A replay that flushes before append 2 keeps
// each count, and fails because the flush comes after another append.
#[tokio::test]
async fn a_replay_that_changes_the_appends_before_a_flush_fails() {
    let store = store(&["a", "x"]).await;
    let run = signalled_run(&store);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => {
            vec![
                append(1, "a"),
                append(2, "a"),
                flush(1, "a"),
                append(3, "x"),
            ]
        }
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(
        replay_reason(&run, workflow).await,
        Some(EvictionReason::LangRequested)
    );
    let changed: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "x"), append(2, "a"), flush(1, "a")],
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    assert_eq!(
        replay_reason(&run, changed).await,
        Some(EvictionReason::Nondeterminism)
    );
    let moved: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => {
            vec![
                append(1, "a"),
                flush(1, "a"),
                append(2, "a"),
                append(3, "x"),
            ]
        }
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    assert_eq!(
        replay_reason(&run, moved).await,
        Some(EvictionReason::Nondeterminism)
    );
}

/// The commands of the first activation in [`run_with_early_hand_off`].
fn early_commands() -> Vec<Command> {
    vec![
        append(1, "a"),
        append(2, "b"),
        flush(1, "a"),
        append(3, "a"),
        append(4, "b"),
    ]
}

/// Runs a Workflow whose first activation issues [`early_commands`], and sends the first `early` of
/// them to Core before it completes the activation. Returns the command types and markers of each
/// completion that Core sent.
async fn run_with_early_hand_off(
    early: usize,
) -> Vec<(Vec<CommandType>, Vec<StreamFlushMarkerData>)> {
    let store = store(&["a", "b"]).await;
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let mut handed = early_commands();
    let completed = handed.split_off(early);
    let appends = handed
        .iter()
        .filter(|command| matches!(command, Command::AppendToStream(_)))
        .count();
    let handed = handed.into_iter().map(Into::into).collect();
    run.worker.submit_stream_commands(&init.run_id, handed);
    // The Store writes the appends that lang sent early while the activation is open.
    let answered = tokio::time::timeout(Duration::from_secs(30), store.wait_for_answers(appends));
    answered
        .await
        .expect("Core never sent the appends that lang handed over");
    let completion = WorkflowActivationCompletion::from_cmds(init.run_id.clone(), completed);
    run.worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    // The Workflow ends only after a `FlushStream` reports on each append, so its last completion
    // doesn't depend on when the Store responds.
    run.drive(|activation| {
        if flushes(activation, 1) {
            vec![flush(2, "a")]
        } else if flushes(activation, 2) {
            vec![flush(3, "b")]
        } else if flushes(activation, 3) {
            vec![complete()]
        } else {
            vec![]
        }
    })
    .await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    sent.iter()
        .map(|completion| (command_types(completion), markers(completion)))
        .collect()
}

// Lang can send any first part of the Stream commands of an activation to Core early. The Store
// writes those appends before the activation completes, and Core sends the same completions as
// without the early hand-off.
#[tokio::test]
async fn an_early_hand_off_changes_only_when_the_appends_leave() {
    let without = run_with_early_hand_off(0).await;
    for early in 1..=early_commands().len() {
        let with = run_with_early_hand_off(early).await;
        assert_eq!(with, without, "lang handed over {early} commands early");
    }
}

// Core rejects a command that lang sends early. The append before it reaches the Store, and
// neither the append after it nor the appends of the completion do. The completion of the
// activation fails the Workflow Task with the reason.
#[rstest::rstest]
#[case::not_a_stream_command(timer(1), "isn't a Stream command")]
#[case::a_seq_that_isnt_greater(append(1, "s"), "must be greater than 1")]
#[tokio::test]
async fn a_rejected_early_command_fails_the_task_at_completion(
    #[case] rejected: Command,
    #[case] reason: &str,
) {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let handed = [append(1, "s"), rejected, append(2, "s")];
    let handed = handed.into_iter().map(Into::into).collect();
    run.worker.submit_stream_commands(&init.run_id, handed);
    store.wait_for_answers(1).await;
    let completion =
        WorkflowActivationCompletion::from_cmds(init.run_id.clone(), vec![append(3, "s")]);
    run.worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    run.drive(|_| vec![]).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let failed = run.failed.lock().clone();
    let [(_, message)] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert!(message.contains(reason), "{message}");
    assert_eq!(bodies(&store, "s"), [1]);
}

// Lang sends early a command that Core rejects, and then fails the activation as nondeterministic,
// on a Worker that fails the Workflow on nondeterminism. The failure drops the commands that lang
// sent early, so Core fails the Workflow like it does without them.
#[rstest::rstest]
#[case::with_a_rejected_early_command(true)]
#[case::without_an_early_command(false)]
#[tokio::test]
async fn a_failed_activation_drops_the_commands_handed_over_early(#[case] early: bool) {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.configure = |config| {
        config.workflow_failure_errors = HashSet::from([WorkflowErrorType::Nondeterminism]);
    };
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    if early {
        run.worker
            .submit_stream_commands(&init.run_id, vec![timer(1).into()]);
    }
    let failed = WorkflowActivationCompletion::fail(
        init.run_id.clone(),
        "changed".into(),
        Some(WorkflowTaskFailedCause::NonDeterministicError),
    );
    run.worker
        .complete_workflow_activation(failed)
        .await
        .unwrap();
    run.drive(|_| vec![]).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let types: Vec<_> = run.sent().iter().map(command_types).collect();
    assert_eq!(types, [[CommandType::FailWorkflowExecution]]);
}

// Lang sends an append early after it completed the activation, while it holds none. Core logs a
// warning and drops the append, so nothing reaches the Store, and the next Workflow Task of the run
// completes.
#[tokio::test]
async fn a_call_with_no_activation_changes_nothing() {
    let store = store(&["s"]).await;
    let t = history(Duration::from_secs(60));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    tasks.send(task_of(&t)).unwrap();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    let run = start(t, opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, |_| vec![]).await;
    run.worker
        .submit_stream_commands(&init.run_id, vec![append(1, "s").into()]);
    // Core takes local inputs before Workflow Tasks, so it handles the call first.
    {
        let mut t = run.history.lock();
        t.add_we_signaled("go", vec![]);
        tasks.send(next_task(&mut t)).unwrap();
    }
    let jobs = run.drive(|_| vec![complete()]).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(run.failed.lock().is_empty(), "{:?}", run.failed.lock());
    assert_eq!(jobs.len(), 1, "{jobs:?}");
    assert_eq!(store.requests(), []);
    let types: Vec<_> = run.sent().iter().map(command_types).collect();
    assert_eq!(
        types,
        [vec![], vec![CommandType::CompleteWorkflowExecution]]
    );
}

// In a Workflow Task with only an Update, lang sends an append early and then rejects the Update.
// A rejected Update can't issue commands, so the Workflow Task fails as nondeterministic, whether
// the append came early or in the completion. Nothing reaches the Store.
#[rstest::rstest]
#[case::early(true)]
#[case::in_the_completion(false)]
#[tokio::test]
async fn an_append_with_a_rejected_update_fails_the_task(#[case] early: bool) {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let mut completions = 0;
    opts.eager = Some(Box::new(move |_, t| {
        completions += 1;
        (completions == 1).then(|| {
            t.add_workflow_task_scheduled_and_started();
            let mut task = task_of(t);
            task.add_update_request("u", t.current_event_id() - 1);
            task
        })
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, |_| vec![]).await;
    let update = run.worker.poll_workflow_activation().await.unwrap();
    let rejected = update_response(
        &update,
        update_response::Response::Rejected(Failure::default()),
    );
    let mut commands = vec![rejected];
    if early {
        run.worker
            .submit_stream_commands(&update.run_id, vec![append(1, "s").into()]);
    } else {
        commands.insert(0, append(1, "s"));
    }
    let completion = WorkflowActivationCompletion::from_cmds(update.run_id.clone(), commands);
    run.worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    // Core reports the failure before the completion call returns.
    let failed = run.failed.lock().clone();
    let [(WorkflowTaskFailedCause::NonDeterministicError, _)] = &failed[..] else {
        panic!("{failed:?}");
    };
    run.drive(|_| vec![]).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(store.requests().is_empty());
}

// Workflow code appends 1 and 2, flushes, appends 3 and returns, all in one Workflow Task. The
// Workflow ends immediately, while the Store holds append 3. The completion that ends the Workflow
// has the flush marker with `count` 2, and then the marker with `seq` 0 and `count` 1, before the
// command that ends the Workflow. A replay that drops append 3, or adds an append to Stream "t",
// which has no marker, fails.
#[tokio::test]
async fn the_completion_that_ends_the_workflow_counts_its_appends() {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "s"), flush(1, "s")],
        _ if flushes(activation, 1) => vec![append(3, "s"), complete()],
        _ => vec![],
    };
    run.drive(|activation: &WorkflowActivation| {
        if flushes(activation, 1) {
            store.hold_stream("s");
        }
        workflow(activation)
    })
    .await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sent:?}");
    };
    let types = [
        CommandType::RecordMarker,
        CommandType::RecordMarker,
        CommandType::CompleteWorkflowExecution,
    ];
    assert_eq!(command_types(completion), types);
    let records = store.records("s");
    assert_eq!(records.len(), 2);
    let expected = [
        flush_marker(1, "s", records[1].offset.clone(), 1, 2, &[1, 2]),
        flush_marker(0, "s", records[1].offset.clone(), 0, 2, &[3]),
    ];
    assert_eq!(markers(completion), expected);
    assert_eq!(
        replay_reason(&run, workflow).await,
        Some(EvictionReason::LangRequested)
    );
    let added: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "s"), flush(1, "s")],
        _ if flushes(activation, 1) => vec![append(3, "s"), append(4, "t"), complete()],
        _ => vec![],
    };
    assert_eq!(
        replay_reason(&run, added).await,
        Some(EvictionReason::Nondeterminism)
    );
    let dropped: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "s"), flush(1, "s")],
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    assert_eq!(
        replay_reason(&run, dropped).await,
        Some(EvictionReason::Nondeterminism)
    );
}

// Workflow Task 1 completes at its heartbeat while flush 1 waits. Workflow code rejects an Update
// in the first activation of Workflow Task 2, which leaves no event, and flush 1 resolves in the
// second one. A replay raises the activation index to that result and gives the activations of
// the first run.
#[tokio::test]
async fn a_replay_keeps_the_activation_of_a_flush_after_a_rejected_update() {
    let store = store(&["s"]).await;
    store.hold_stream("s");
    let mut opts = StartOpts::new(&store);
    opts.eager = Some(Box::new(|completion, t| {
        completion.force_create_new_workflow_task.then(|| {
            let mut task = next_task(t);
            task.add_update_request("u", t.current_event_id() - 1);
            task
        })
    }));
    let run = start(history(Duration::from_millis(200)), opts);
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), flush(1, "s")],
        Some(Job::DoUpdate(_)) => {
            store.release_stream("s");
            let rejected = update_response::Response::Rejected(Default::default());
            vec![update_response(activation, rejected)]
        }
        _ if flushes(activation, 1) => vec![complete()],
        _ => vec![],
    };
    let first = run.drive(&workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    let [heartbeat, ended] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert!(heartbeat.force_create_new_workflow_task);
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(markers(ended), [flush_marker(1, "s", offset, 1, 1, &[])]);
    let replayed = run.replay(&workflow).await;
    assert_eq!(with_events(&replayed), with_events(&first));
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

// Workflow Task 1 completes at its heartbeat with no command, and the Local Activity completes in
// Workflow Task 2. The Store writes the append only after the cancelled Activity resolved, so the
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
// completes after that. The cached run delivers its result with the Signal of Workflow Task 4. A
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

// The same test with an Update instead of the Signal. After a completion at the heartbeat, the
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
