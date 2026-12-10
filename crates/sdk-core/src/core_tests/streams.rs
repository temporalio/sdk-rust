//! Tests for Workflow Stream appends. The mock server writes each completion into History, so a
//! replay Worker can replay the same run.

use self::AtTheEnd::{Answered, Runs, Taken, Waits, WithTheCommand};
use crate::{
    StreamRuntimes, StreamSettings, Worker, WorkerConfig, init_replay_worker,
    internal_flags::CoreInternalFlags,
    replay::{HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder, default_act_sched},
    test_help::{
        MockPollCfg, MocksHolder, NAMESPACE, PollWFTRespExt, ResponseType, WorkerExt,
        build_mock_pollers, hist_to_poll_resp, mock_worker,
        stream_store::{MemoryStore, Op, Request},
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
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_common::{
    protos::{
        constants::{LOCAL_ACTIVITY_MARKER_NAME, STREAM_APPEND_MARKER_NAME},
        coresdk::{
            ActivityTaskCompletion, FromJsonPayloadExt,
            activity_result::ActivityExecutionResult,
            activity_task::activity_task,
            common::extract_local_activity_marker_data,
            external_data::{
                StreamAppendMarkerData, StreamAppendOffsets, StreamAppendOrigin,
                StreamAppendResult, stream_append_result,
            },
            workflow_activation::{
                ResolveStreamAppend, StreamAppended, WorkflowActivation,
                remove_from_cache::EvictionReason, resolve_stream_append,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{
                ActivityCancellationType, AppendToStream, CompleteWorkflowExecution, QueryResult,
                QuerySuccess, RequestCancelActivity, RequestCancelLocalActivity, ScheduleActivity,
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
                WorkflowExecutionUpdateCompletedEventAttributes,
            },
            query::v1::WorkflowQuery,
            update::v1::{Acceptance, Response as UpdateOutcome},
            workflowservice::v1::{
                PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedResponse,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_streams::{
    StreamError, StreamRuntime, StreamStore,
    attempt::{attempt_key, producer_key},
    proto::{
        CreateStreamRequest, Producer, WorkflowProducer, WorkflowTaskAttempt,
        producer::Kind as ProducerKind, sdk::StreamRef,
    },
    record::StoreLimits,
};
use tokio::sync::{
    Notify,
    mpsc::{UnboundedReceiver, UnboundedSender},
    oneshot::{self, error::TryRecvError},
};
use tokio_stream::wrappers::UnboundedReceiverStream;

const STORE: &str = "mem";

async fn store(ids: &[&str]) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::default());
    for id in ids {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(create, id.to_string()).await.unwrap();
    }
    store
}

fn runtimes(store: &Arc<MemoryStore>) -> StreamRuntimes {
    let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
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
    /// While handling completion `number`, the mock server sends the Workflow Task this returns
    /// to `tasks`, closes `tasks`, and doesn't respond until Core has taken that task.
    during_report: Option<(UnboundedSender<PollWorkflowTaskQueueResponse>, NextTask)>,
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
            during_report: None,
            store: store.clone(),
            runtimes: runtimes(store),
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
    /// Resolves once the test has dropped its sender and Core has taken every Workflow Task from
    /// `StartOpts::tasks`.
    all_taken: Option<oneshot::Receiver<()>>,
}

fn start(t: TestHistoryBuilder, opts: StartOpts) -> Run {
    let StartOpts {
        responses,
        tasks,
        during_report,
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
            all_taken: None,
        };
    }
    let (taken, all_taken) = oneshot::channel();
    let (mut during_report, all_taken) = match during_report {
        Some((sender, next_task)) => (Some((Some(sender), next_task, all_taken)), None),
        None => (None, Some(all_taken)),
    };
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
        if let Some((sender, next_task, taken)) = during_report.as_mut()
            && let Some(task) = next_task(number, &mut history)
        {
            let sender = sender.take().expect("One task comes during a report");
            sender.send(task).unwrap();
            drop(sender);
            // Core takes the Workflow Task on its own thread, so spin here until it has.
            let deadline = Instant::now() + Duration::from_secs(30);
            while matches!(taken.try_recv(), Err(TryRecvError::Empty)) {
                assert!(Instant::now() < deadline, "Core never took the task");
                std::thread::yield_now();
            }
        }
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
            let input = UnboundedReceiverStream::new(tasks).chain(stream::once(async move {
                let _ = taken.send(());
                std::future::pending().await
            }));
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
        all_taken: all_taken.filter(|_| from_channel),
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

/// Adds a Stream marker holding `data` to `t`, as a command of the Workflow Task completed at
/// event `completed`.
fn add_stream_marker(t: &mut TestHistoryBuilder, completed: i64, data: &StreamAppendMarkerData) {
    t.add(MarkerRecordedEventAttributes {
        marker_name: STREAM_APPEND_MARKER_NAME.to_string(),
        details: marker_details(data),
        workflow_task_completed_event_id: completed,
        ..Default::default()
    });
}

/// Adds the marker written when the first Workflow Task completes at event `completed` with an
/// append still in flight.
fn add_origin_marker(t: &mut TestHistoryBuilder, completed: i64) {
    add_origin_marker_of(t, completed, 0);
}

/// Adds the marker written when a Workflow Task completes at event `completed` while an append it
/// started is still in flight, and returns the origin the marker records. `workflow_task_id` is
/// the started event id of the last Workflow Task completed before this one.
fn add_origin_marker_of(
    t: &mut TestHistoryBuilder,
    completed: i64,
    workflow_task_id: i64,
) -> StreamAppendOrigin {
    let origin = StreamAppendOrigin {
        workflow_task_id,
        started_event_id: completed - 1,
        attempt: 1,
        started_time: Some(t.wft_start_time()),
    };
    let data = StreamAppendMarkerData {
        pending_origin: Some(origin),
        appends: vec![],
    };
    add_stream_marker(t, completed, &data);
    origin
}

/// Returns the marker entry for append `seq` to Stream `id`, with one Record at `offset`,
/// delivered in activation `activation`.
fn appended(seq: u32, id: &str, offset: Vec<u8>, activation: u64) -> StreamAppendResult {
    let offsets = StreamAppendOffsets {
        first_offset: offset.clone(),
        last_offset: offset,
    };
    StreamAppendResult {
        seq,
        stream_id: id.to_string(),
        store: STORE.to_string(),
        activation_index: activation,
        activation_sub_index: 0,
        result: Some(stream_append_result::Result::Appended(offsets)),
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
        jobs.push(
            activation
                .jobs
                .iter()
                .map(|job| job.variant.clone().unwrap())
                .collect(),
        );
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

fn append(seq: u32, id: &str) -> Command {
    append_to(seq, id, STORE)
}

/// Returns the command for append `seq` to Stream `id` in Store `store`, with a single Record
/// whose body is the seq.
fn append_to(seq: u32, id: &str, store: &str) -> Command {
    let stream = StreamRef {
        id: id.to_string(),
        store: store.to_string(),
    };
    AppendToStream {
        seq,
        stream: Some(stream),
        bodies: vec![Payload {
            data: vec![seq as u8],
            ..Default::default()
        }],
    }
    .into()
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
}

/// Returns the job resolving append `seq` with one Record at `offset`.
fn resolved(seq: u32, offset: Vec<u8>) -> Job {
    Job::ResolveStreamAppend(ResolveStreamAppend {
        seq,
        status: Some(resolve_stream_append::Status::Appended(StreamAppended {
            first_offset: offset.clone(),
            last_offset: offset,
        })),
    })
}

/// Returns the data of each Stream marker in `completion`, in order.
fn markers(completion: &WorkflowTaskCompletion) -> Vec<StreamAppendMarkerData> {
    completion
        .commands
        .iter()
        .filter_map(|command| match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker))
                if marker.marker_name == STREAM_APPEND_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                Some(StreamAppendMarkerData::from_json_payload(data).unwrap())
            }
            _ => None,
        })
        .collect()
}

/// Returns the seq and activation index of every result in each Stream marker of `completion`.
fn entries(completion: &WorkflowTaskCompletion) -> Vec<Vec<(u32, u64)>> {
    let entries = |marker: &StreamAppendMarkerData| {
        marker
            .appends
            .iter()
            .map(|entry| (entry.seq, entry.activation_index))
            .collect()
    };
    markers(completion).iter().map(entries).collect()
}

/// Returns the seq of every result in each Stream marker of `completion`, with its position among
/// the Stream and Local Activity results of its activation.
fn positions(completion: &WorkflowTaskCompletion) -> Vec<Vec<(u32, u32)>> {
    let positions = |marker: &StreamAppendMarkerData| {
        marker
            .appends
            .iter()
            .map(|entry| (entry.seq, entry.activation_sub_index))
            .collect()
    };
    markers(completion).iter().map(positions).collect()
}

/// Returns the seq and result position of each Local Activity marker in `completion`, in order.
fn local_positions(completion: &WorkflowTaskCompletion) -> Vec<(u32, Option<u32>)> {
    completion
        .commands
        .iter()
        .filter_map(|command| match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker))
                if marker.marker_name == LOCAL_ACTIVITY_MARKER_NAME =>
            {
                let data = extract_local_activity_marker_data(&marker.details).unwrap();
                Some((data.seq, data.activation_sub_index))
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

fn producer(run_id: &str, workflow_task_id: i64, attempt: WorkflowTaskAttempt) -> Producer {
    Producer {
        kind: Some(ProducerKind::Workflow(WorkflowProducer {
            namespace: NAMESPACE.to_string(),
            workflow_id: "fake_wf_id".to_string(),
            run_id: run_id.to_string(),
            workflow_task_id,
            attempt: Some(attempt),
        })),
    }
}

#[tokio::test]
async fn an_append_writes_as_its_workflow_task_and_replays_from_its_marker() {
    let store = store(&["s"]).await;
    let t = history(Duration::from_secs(60));
    let run_id = t.get_orig_run_id().to_string();
    let started_time = t.get_full_history_info().unwrap().events()[2].event_time;
    let run = start(t, StartOpts::new(&store));
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        _ => vec![complete()],
    };
    let live = run.drive(workflow).await;

    let records = store.records("s");
    let attempt = WorkflowTaskAttempt {
        started_event_id: 3,
        attempt: 1,
        started_time,
    };
    assert_eq!(records[0].producer, Some(producer(&run_id, 0, attempt)));
    let bodies: Vec<&[u8]> = records
        .iter()
        .map(|record| &record.body.as_ref().unwrap().data[..])
        .collect();
    assert_eq!(bodies, [[1]]);
    let offset = records[0].offset.clone();
    assert_eq!(live[1], [resolved(1, offset.clone())]);
    // The marker for the activation that delivers the result precedes that activation's commands.
    let expected = StreamAppendMarkerData {
        pending_origin: None,
        appends: vec![self::appended(1, "s", offset, 1)],
    };
    let sent = &run.sent()[0];
    assert_eq!(markers(sent), [expected]);
    let types = [
        CommandType::RecordMarker,
        CommandType::CompleteWorkflowExecution,
    ];
    assert_eq!(command_types(sent), types);
    run.worker.drain_pollers_and_shutdown_ref().await;
    let writes = store.requests().len();
    assert_eq!(run.replay(workflow).await, live);
    assert_eq!(store.requests().len(), writes);
}

// The Store rejects an append to a Stream that nobody created. Workflow code receives the failure
// as the result of the append, and a replay builds the same failure from the marker.
#[tokio::test]
async fn an_append_that_the_store_rejects_resolves_with_a_failure_and_replays() {
    let store = store(&["s"]).await;
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "missing")],
        _ => vec![complete()],
    };
    let live = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let [Job::ResolveStreamAppend(result)] = &live[1][..] else {
        panic!("{live:?}");
    };
    let Some(resolve_stream_append::Status::Failed(failure)) = &result.status else {
        panic!("{result:?}");
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        panic!("{failure:?}");
    };
    assert_eq!(info.r#type, "stream_not_found");
    let [marker]: [StreamAppendMarkerData; 1] = markers(&run.sent()[0]).try_into().unwrap();
    let Some(stream_append_result::Result::Failure(recorded)) = &marker.appends[0].result else {
        panic!("{marker:?}");
    };
    assert_eq!(recorded.reason, "STREAM_ERROR_REASON_NOT_FOUND");
    let requests = store.requests().len();
    assert_eq!(run.replay(workflow).await, live);
    assert_eq!(store.requests().len(), requests);
}

// A History can end in a Workflow Task that never completed. The machines treat that task as
// live, but a replay Worker must still not call the Store for its appends. The eviction at the end
// of the replay can cancel a call before it reaches the Store, so the test also checks the
// completions. A live append would hold the task open, and the completion that ends it would have
// a Stream marker.
#[tokio::test]
async fn a_replay_worker_makes_no_store_call_in_a_task_that_never_completed() {
    let store = store(&["a"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut config = test_worker_cfg().build().unwrap();
    config.stream_runtimes = runtimes(&store);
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
        Some(Job::SignalWorkflow(_)) => vec![append(1, "a")],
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
    assert_eq!(markers, [], "{sent:?}");
    assert!(store.requests().is_empty());
}

// Replaying Workflow code that doesn't take the result History holds for append 1 must fail as
// nondeterministic without calling the Store. Stream ids are only unique within a Store, and a
// command with no Store name uses the runtime registered under the empty name, so the last case
// is for a different Stream than the one in History.
#[rstest::rstest]
#[case::never_makes_the_append(vec![complete()])]
#[case::ends_before_the_result(vec![append(1, "a"), complete()])]
#[case::appends_to_another_stream(vec![append(1, "b")])]
#[case::appends_with_no_store_name(vec![append_to(1, "a", "")])]
#[tokio::test]
async fn a_recorded_result_that_workflow_code_does_not_take_is_a_nondeterminism_error(
    #[case] first_commands: Vec<Command>,
) {
    let store = store(&["a"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    let marker = StreamAppendMarkerData {
        appends: vec![appended(1, "a", vec![1], 1)],
        ..Default::default()
    };
    add_stream_marker(&mut t, completed, &marker);
    t.add_workflow_execution_completed();
    let mut opts = StartOpts::new(&store);
    opts.replay = true;
    let replay = start(t, opts);
    let mut first_commands = Some(first_commands);
    let workflow = |_: &WorkflowActivation| first_commands.take().unwrap_or(vec![complete()]);
    let (_, evicted) = drive_until_evicted(&replay.worker, workflow).await;
    replay.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(evicted, Some(EvictionReason::Nondeterminism));
    assert!(store.requests().is_empty());
}

// An append's `seq` is part of its request id, so the Store would treat a second append with the
// same `seq` as a resend of the first and write nothing. A repeated `seq`, an invalid Stream id,
// or a Store that the Worker has no runtime for fails the Workflow Task, and none of that task's
// appends reach the Store.
#[rstest::rstest]
#[case::seq_twice(vec![append(1, "s"), append(1, "s")], "seq 1, and it must be greater than 1")]
#[case::no_stream_id(vec![append(1, "")], "Stream append 1 is invalid")]
#[case::no_runtime(vec![append_to(1, "s", "other")], "no Stream runtime for the Store `other`")]
#[tokio::test]
async fn an_append_that_is_not_valid_fails_its_task(
    #[case] commands: Vec<Command>,
    #[case] message: &str,
) {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(history(Duration::from_secs(60)), opts);
    run.drive(|_| commands.clone()).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let failed = run.failed.lock().clone();
    assert!(
        matches!(&failed[..], [(_, failure)] if failure.contains(message)),
        "{failed:?}"
    );
    assert!(store.requests().is_empty());
}

// A Worker can serve several Stores that each have a Stream with the same id. An append with a
// Store name writes only to that Store, and doesn't wait for an append to the Stream of that id
// in another Store.
#[tokio::test]
async fn a_named_append_writes_to_its_own_store() {
    let (named, other) = (store(&["s"]).await, store(&["s"]).await);
    named.hold_stream("s");
    let runtime = |store: &Arc<MemoryStore>| {
        Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()))
    };
    let mut opts = StartOpts::new(&named);
    let stores = [
        ("named".to_string(), runtime(&named)),
        ("other".to_string(), runtime(&other)),
    ];
    opts.runtimes = StreamRuntimes::new(stores).unwrap();
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => {
            vec![append_to(1, "s", "named"), append_to(2, "s", "other")]
        }
        _ if resolves_append(activation, 2) => {
            named.release_stream("s");
            vec![]
        }
        _ => vec![complete()],
    };
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    driven.expect("Append 2 waited for append 1");
    run.worker.drain_pollers_and_shutdown_ref().await;
    let bodies = |store: &MemoryStore| -> Vec<Vec<u8>> {
        store
            .records("s")
            .into_iter()
            .map(|record| record.body.unwrap().data)
            .collect()
    };
    assert_eq!(
        (bodies(&named), bodies(&other)),
        (vec![vec![1]], vec![vec![2]])
    );
}

/// Where an append stands when Workflow code sends its last command.
#[derive(Clone, Copy, Debug, PartialEq)]
enum AtTheEnd {
    /// Its result is delivered to Workflow code in an activation.
    Taken,
    /// The Store responds while the last activation is outstanding, so no activation delivers the
    /// result.
    Answered,
    /// The Store has received the request but hasn't responded.
    Runs,
    /// Queued behind an in-flight append to the same Stream.
    Waits,
    /// Sent in the same completion as the last command.
    WithTheCommand,
}

#[derive(Clone, Debug)]
struct EndingCall {
    seq: u32,
    stream: String,
    state: AtTheEnd,
}

impl EndingCall {
    fn command(&self) -> Command {
        append(self.seq, &self.stream)
    }

    fn reaches_the_store(&self) -> bool {
        matches!(self.state, Taken | Answered | Runs)
    }
}

/// A Workflow that completes in Workflow Task 2, which a Signal starts, while some of its appends
/// are unfinished. Task 1 completes with its appends still in flight, so they run again in task 2.
#[derive(Debug)]
struct Ending {
    calls: Vec<EndingCall>,
    /// Number of appends started in Workflow Task 1, which come first in `calls`.
    in_history: usize,
    /// Indexes into `calls` of the appends whose results Workflow code receives, in result order.
    taken: Vec<usize>,
}

impl Ending {
    fn with(&self, state: AtTheEnd) -> impl Iterator<Item = &EndingCall> {
        self.calls.iter().filter(move |call| call.state == state)
    }

    /// Returns the History through the start of Workflow Task 2.
    fn history(&self, task_timeout: Duration) -> TestHistoryBuilder {
        let mut t = history(task_timeout);
        t.add_workflow_task_completed();
        let completed = t.current_event_id();
        add_origin_marker(&mut t, completed);
        t.add_we_signaled("go", vec![]);
        t.add_workflow_task_scheduled_and_started();
        t
    }

    /// Returns the Workflow's commands for activation `number`.
    fn commands(&self, number: usize) -> Vec<Command> {
        let mut commands = vec![];
        if number == 0 {
            let first = &self.calls[..self.in_history];
            return first.iter().map(EndingCall::command).collect();
        }
        if number == 1 {
            let sent =
                (self.calls[self.in_history..].iter()).filter(|call| call.state != WithTheCommand);
            commands.extend(sent.map(EndingCall::command));
        }
        if number == 1 + self.taken.len() {
            // The last activation sends one append before the completion command and one after
            // it. Both are unfinished, so the completion drops them.
            let mut with_the_command = self.with(WithTheCommand).map(EndingCall::command);
            commands.extend(with_the_command.next());
            commands.push(complete());
            commands.extend(with_the_command);
        }
        commands
    }
}

#[rstest::rstest]
#[case::complete(false)]
#[case::store_outage(true)]
#[tokio::test]
async fn the_last_command_of_a_workflow_drops_each_call_with_no_result(#[case] down: bool) {
    let mut calls = if down {
        vec![(Runs, "running"), (Waits, "running")]
    } else {
        vec![
            (Taken, "taken"),
            (Answered, "answered"),
            (Runs, "running"),
            (Waits, "running"),
            (Taken, "later_taken"),
            (Answered, "later_answered"),
            (Runs, "later_running"),
        ]
    };
    calls.extend([
        (WithTheCommand, "before_terminal"),
        (WithTheCommand, "after_terminal"),
    ]);
    let calls = calls
        .into_iter()
        .enumerate()
        .map(|(at, (state, stream))| EndingCall {
            seq: at as u32 + 1,
            stream: stream.to_string(),
            state,
        })
        .collect();
    let ending = Ending {
        calls,
        in_history: if down { 2 } else { 4 },
        taken: if down { vec![] } else { vec![4, 0] },
    };
    let ids: Vec<&str> = ending
        .calls
        .iter()
        .map(|call| call.stream.as_str())
        .collect();
    let store = store(&ids).await;
    if down {
        let error = StreamError::store_unavailable("The Store is down");
        store.fail(Op::Append, error, usize::MAX);
    } else {
        for id in &ids {
            store.hold_stream(id);
        }
    }
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    // With the Store down, the task timeout is short enough that the Workflow Task heartbeat is
    // due as soon as its timer is armed.
    let task_timeout = if down {
        Duration::from_millis(1)
    } else {
        Duration::from_secs(60)
    };
    let run = start(ending.history(task_timeout), opts);
    let worker = &run.worker;
    let mut live = vec![];
    let last = 1 + ending.taken.len();
    let mut activation = worker.poll_workflow_activation().await.unwrap();
    for number in 0..=last {
        if number > 1 {
            // Release one append so this activation delivers its result.
            store.release_stream(&ending.calls[ending.taken[number - 2]].stream);
        }
        if number > 0 {
            activation = worker.poll_workflow_activation().await.unwrap();
        }
        let jobs = activation.jobs.iter();
        live.push(
            jobs.map(|job| job.variant.clone().unwrap())
                .collect::<Vec<_>>(),
        );
        let run_id = activation.run_id.clone();
        let completion = WorkflowActivationCompletion::from_cmds(run_id, ending.commands(number));
        if number == last {
            // Wait for every append that should reach the Store, then let the Store answer some
            // of them while this activation is outstanding.
            let reached = ending.calls.iter().filter(|call| call.reaches_the_store());
            let reached = reached.count();
            store
                .wait_until(|store| calls_at(store).len() == reached)
                .await;
            for call in ending.with(Answered) {
                store.release_stream(&call.stream);
                store.wait_until(|store| written(store, call)).await;
            }
            if down {
                // The in-flight append is retried only after the first retry backoff, which is far
                // longer than the task timeout, so once the Store has the second request the
                // heartbeat is pending. The last command must still complete the task rather than
                // fail it because of the outage.
                store.wait_until(|store| store.requests().len() >= 2).await;
            }
        }
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
    }
    // Any append the last command didn't cancel would write now, unless the Store is down.
    for call in &ending.calls {
        store.release_stream(&call.stream);
    }
    let after = run.drive(|_| vec![]).await;
    assert_eq!(after, Vec::<Vec<Job>>::new(), "{ending:?}");
    worker.drain_pollers_and_shutdown_ref().await;

    // The completion holds a marker for each result Workflow code received, followed by the last
    // command, and doesn't ask for a new Workflow Task.
    let expected: Vec<StreamAppendMarkerData> = (1..)
        .zip(&ending.taken)
        .map(|(activation, at)| {
            let call = &ending.calls[*at];
            let offset = store.records(&call.stream)[0].offset.clone();
            let appends = vec![appended(call.seq, &call.stream, offset, activation)];
            StreamAppendMarkerData {
                appends,
                ..Default::default()
            }
        })
        .collect();
    let sent = run.sent();
    assert_eq!(sent.len(), 1, "{ending:?}");
    assert_eq!(markers(&sent[0]), expected, "{ending:?}");
    let mut types = vec![CommandType::RecordMarker; expected.len()];
    types.push(CommandType::CompleteWorkflowExecution);
    assert_eq!(command_types(&sent[0]), types, "{ending:?}");
    assert!(!sent[0].force_create_new_workflow_task, "{ending:?}");

    // No Store call starts after the last command, and unanswered calls write nothing. Each append
    // reaches the Store once, except during an outage, where it's retried.
    let mut reached: Vec<String> = ending
        .calls
        .iter()
        .filter(|call| call.reaches_the_store())
        .map(|call| call.stream.clone())
        .collect();
    reached.sort();
    assert_eq!(calls_at(&store), reached, "{ending:?}");
    assert!(
        down || store.requests().len() == reached.len(),
        "{ending:?}"
    );
    for call in &ending.calls {
        let answered = matches!(call.state, Taken | Answered);
        assert_eq!(written(&store, call), answered, "{call:?}");
    }

    let requests = store.requests().len();
    let mut number = 0;
    let replayed = run
        .replay(|_| {
            number += 1;
            ending.commands(number - 1)
        })
        .await;
    assert_eq!(replayed, live, "{ending:?}");
    assert_eq!(store.requests().len(), requests, "{ending:?}");
}

/// Returns the sorted, deduplicated ids of the Streams the Store has received requests for.
fn calls_at(store: &MemoryStore) -> Vec<String> {
    let mut calls: Vec<String> = store
        .requests()
        .into_iter()
        .map(|Request::Append(append, _)| append.stream_id)
        .collect();
    calls.sort();
    calls.dedup();
    calls
}

fn written(store: &MemoryStore, call: &EndingCall) -> bool {
    !store.records(&call.stream).is_empty()
}

/// Keeps an append parked on a Store hold from timing out as an unanswered try.
fn long_try_deadline(wc: &mut WorkerConfig) {
    let settings = StreamSettings {
        try_deadline: Duration::from_secs(600),
        ..Default::default()
    };
    wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings).unwrap();
}

fn fast_tries(wc: &mut WorkerConfig) {
    let settings = StreamSettings {
        retry_initial_interval: Duration::from_millis(10),
        retry_max_interval: Duration::from_millis(20),
        try_deadline: Duration::from_millis(50),
        ..Default::default()
    };
    wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings).unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Outage {
    Fails,
    Panics,
    FailsWithNoLocalActivityManager,
}

// A Store outage that lasts until the Workflow Task heartbeat fails the task, so the server
// retries it later.
#[rstest::rstest]
#[case(Outage::Fails)]
#[case(Outage::Panics)]
#[case(Outage::FailsWithNoLocalActivityManager)]
#[tokio::test]
async fn a_call_in_an_outage_fails_its_task_at_the_heartbeat(#[case] outage: Outage) {
    let store = store(&["s"]).await;
    let down = StreamError::store_unavailable("The Store is down");
    match outage {
        Outage::Panics => store.panic_once(Op::Append),
        _ => store.fail(Op::Append, down, usize::MAX),
    }
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = match outage {
        Outage::FailsWithNoLocalActivityManager => |wc| {
            fast_tries(wc);
            wc.task_types = WorkerTaskTypes::workflow_only();
        },
        _ => fast_tries,
    };
    let run = start(history(Duration::from_secs(1)), opts);
    let workflow: Workflow = |_| vec![append(1, "s")];
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    assert_eq!(driven.expect("The call never failed its task").len(), 1);
    let message = match outage {
        Outage::Panics => {
            "StreamStoreUnavailable: A Stream Store task ended without a result".to_string()
        }
        _ => format!(
            "StreamStoreUnavailable: append of Stream \"s\" on Store \"{STORE}\": \
             stream_store_unavailable: The Store is down"
        ),
    };
    let failed = run.failed.lock().clone();
    assert_eq!(
        failed,
        [(
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            message
        )]
    );
    // The failed Workflow Task sends no completion, so it doesn't ask for a new task.
    assert!(run.sent().is_empty());
    match outage {
        Outage::Panics => assert_eq!(store.requests().len(), 1),
        _ => assert!(store.requests().len() > 1, "{:?}", store.requests()),
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A Store outage fails the Workflow Task only at the heartbeat. Workflow code completes an
// activation long before it, while append 2 retries after a try with no answer. The task stays
// open, and the append receives its result when the Store answers.
#[tokio::test]
async fn an_outage_before_the_heartbeat_fails_no_task() {
    let store = store(&["a", "c"]).await;
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.configure = fast_tries;
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, |_| vec![append(1, "c"), append(2, "a")]).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&resolved, 1), "{resolved:?}");
    // The second request of append 2 means that its first try ended with no answer.
    store.wait_until(|store| store.requests().len() > 2).await;
    respond(&run.worker, &resolved, |_| vec![]).await;
    store.release_stream("a");
    let workflow: Workflow = |activation| match resolves_append(activation, 2) {
        true => vec![complete()],
        false => vec![],
    };
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(with_events(&jobs), [["append 2"]]);
    assert_eq!(run.sent().len(), 1);
}

// The heartbeat is due while Workflow code holds an activation, and append 2 is in an outage on
// Stream "a". The completion of that activation fails the Workflow Task, so its append 3 must not
// reach the Store. The retry sends append 3 again as a new attempt, so the Store would write it
// twice.
#[tokio::test]
async fn a_completion_that_fails_at_the_heartbeat_starts_no_store_call() {
    let store = store(&["a", "b", "c"]).await;
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = fast_tries;
    let run = start(history(Duration::from_secs(1)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, |_| vec![append(1, "c"), append(2, "a")]).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&resolved, 1), "{resolved:?}");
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

// Core evicts a run only after it reports the failed Workflow Task. Until then a running Store call
// could still write or retry as the failed attempt, and the retry of the task writes the same
// Records again. So the run cancels its Store calls before the report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_task_stops_its_store_calls_before_core_reports_it() {
    let store = store(&["a", "c"]).await;
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = long_try_deadline;
    // The hook blocks the report. Stream "a" stays held, so the call of append 2 can only end by
    // a cancel.
    opts.on_fail = |store| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while store.pending_calls() > 0 {
            assert!(Instant::now() < deadline, "The run didn't cancel its call");
            std::thread::yield_now();
        }
    };
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, |_| vec![append(1, "c"), append(2, "a")]).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&resolved, 1), "{resolved:?}");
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

// A Workflow that ends doesn't take the results of its running appends, so their Store calls must
// stop rather than write for a run that's over.
#[tokio::test]
async fn a_command_that_ends_the_workflow_stops_its_store_calls() {
    let store = store(&["a", "c"]).await;
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, |_| vec![append(1, "c"), append(2, "a")]).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&resolved, 1), "{resolved:?}");
    store.wait_until(|store| store.pending_calls() == 1).await;
    respond(&run.worker, &resolved, |_| vec![complete()]).await;
    let stopped = store.wait_until(|store| store.pending_calls() == 0);
    tokio::time::timeout(Duration::from_secs(10), stopped)
        .await
        .expect("The run didn't stop the call of append 2");
}

#[tokio::test]
async fn the_answer_of_a_query_completes_a_task_that_a_running_append_keeps_open() {
    let store = store(&["s"]).await;
    store.hold(Op::Append);
    let t = history(Duration::from_secs(60));
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    let mut task = hist_to_poll_resp(&t, "fake_wf_id", ResponseType::AllHistory).resp;
    let question = WorkflowQuery {
        query_type: "q".to_string(),
        ..Default::default()
    };
    task.queries.insert("q1".to_string(), question);
    opts.responses = vec![ResponseType::Raw(task)];
    let held = store.clone();
    // Release the append once the server has the completion of Workflow Task 1, so the result
    // arrives in the next task.
    opts.served = Some(Box::new(move |_, t| {
        held.release();
        Some(next_task(t))
    }));
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        _ => vec![complete()],
    };
    let jobs = run.drive(workflow).await;
    assert!(matches!(
        jobs.last().unwrap()[..],
        [Job::ResolveStreamAppend(_)]
    ));
    let sent = run.sent();
    assert!(sent[0].force_create_new_workflow_task);
    let [marker]: [StreamAppendMarkerData; 1] = markers(&sent[0]).try_into().unwrap();
    let origin = marker.pending_origin.unwrap();
    assert!(marker.appends.is_empty());
    assert_eq!(
        (
            origin.workflow_task_id,
            origin.started_event_id,
            origin.attempt
        ),
        (0, 3, 1)
    );
    assert_eq!(command_types(&sent[0]), [CommandType::RecordMarker]);
    assert_eq!(sent[0].query_responses.len(), 1);
    let recorded: Vec<usize> = (sent[1..].iter().flat_map(markers))
        .map(|marker| marker.appends.len())
        .filter(|len| *len > 0)
        .collect();
    assert_eq!(recorded, [1]);
    assert_eq!(store.requests().len(), 1);
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// Workflow Task 1 completes at its heartbeat with append 1 in flight and append 2 waiting behind
// it, and append 1 writes before a legacy query arrives with the run's History. A legacy query
// task has no new History and must cause no side effects. So it must neither start append 2 nor
// deliver append 1's result. Only the next Workflow Task can record that result.
#[tokio::test]
async fn a_legacy_query_starts_no_append_and_delivers_no_result() {
    let store = store(&["s"]).await;
    store.hold(Op::Append);
    let t = history(Duration::from_secs(1));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    tasks.send(task_of(&t)).unwrap();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.legacy_queries = 1;
    opts.configure = long_try_deadline;
    let held = store.clone();
    // Release append 1 once the heartbeat has completed Workflow Task 1, so its result arrives
    // while the run has no Workflow Task.
    opts.eager = Some(Box::new(move |_, _| {
        held.release();
        None
    }));
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s"), append(2, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        _ if resolves_append(activation, 2) => vec![complete()],
        _ => vec![],
    };
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, workflow).await;
    // On the test's single-threaded runtime, the Store task has sent append 1's result once its
    // record is visible, and the Worker takes such local inputs before polls.
    let send_query = async {
        store
            .wait_until(|store| !store.records("s").is_empty())
            .await;
        // The query has History and a started event id, so the run applies the results it held
        // for the next Workflow Task.
        let mut query = task_of(&run.history.lock());
        query.query = Some(WorkflowQuery {
            query_type: "q".to_string(),
            ..Default::default()
        });
        tasks.send(query).unwrap();
    };
    let (asked, ()) = tokio::join!(run.worker.poll_workflow_activation(), send_query);
    let asked = asked.unwrap();
    assert!(
        matches!(variants(&asked)[..], [Job::QueryWorkflow(_)]),
        "{asked:?}"
    );
    assert_eq!(store.requests().len(), 1);
    respond(&run.worker, &asked, workflow).await;

    tasks.send(next_task(&mut run.history.lock())).unwrap();
    let mut live = vec![variants(&init)];
    // A slow Workflow Task 2 completes at its heartbeat and asks for a task that never comes.
    let drive = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow));
    live.extend(drive.await.expect("Workflow Task 2 finishes"));
    run.worker.drain_pollers_and_shutdown_ref().await;
    let records = store.records("s");
    let results = [
        [resolved(1, records[0].offset.clone())],
        [resolved(2, records[1].offset.clone())],
    ];
    assert_eq!(live[1..], results);
    assert_eq!(run.replay(workflow).await, live);
}

// A Worker with no cached run receives a legacy query while History has no result for append 1.
// The run replays to the end of History with no Workflow Task open, so it must answer the query
// and start no Store call. The next Workflow Task then sends the append as its first request.
#[tokio::test]
async fn a_legacy_query_on_a_new_run_leaves_the_append_to_the_next_task() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    let origin = add_origin_marker_of(&mut t, completed, 0);
    let mut query = task_of(&t);
    query.query = Some(WorkflowQuery {
        query_type: "q".to_string(),
        ..Default::default()
    });
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    tasks.send(query).unwrap();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.legacy_queries = 1;
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        _ => vec![complete()],
    };
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, workflow).await;
    let asked = run.worker.poll_workflow_activation().await.unwrap();
    assert!(
        matches!(variants(&asked)[..], [Job::QueryWorkflow(_)]),
        "{asked:?}"
    );
    respond(&run.worker, &asked, workflow).await;
    assert_eq!(store.requests(), []);

    tasks.send(next_task(&mut run.history.lock())).unwrap();
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let records = store.records("s");
    assert_eq!(jobs, [[resolved(1, records[0].offset.clone())]]);
    let (_, started_event_id, attempt) = writer(records[0].producer.clone());
    assert_eq!(
        (started_event_id, attempt),
        (origin.started_event_id, origin.attempt)
    );
    assert_eq!(store.requests().len(), 1);
}

#[tokio::test]
async fn a_heartbeat_completion_while_appends_run_replays_as_the_first_run() {
    let store = store(&["s1", "s2"]).await;
    store.hold_stream("s1");
    store.hold_stream("s2");
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    let held = store.clone();
    // Release append 1 once the heartbeat has completed Workflow Task 1, and append 2 once
    // Workflow code has the result of append 1, so task 2 delivers the results in two activations.
    opts.served = Some(Box::new(move |_, t| {
        held.release_stream("s1");
        Some(next_task(t))
    }));
    // Workflow Task 2 must not reach its heartbeat before append 2 resolves.
    let run = start(history(Duration::from_secs(1)), opts);
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s1"), append(2, "s2")],
        _ if resolves_append(activation, 2) => vec![complete()],
        _ => {
            store.release_stream("s2");
            vec![]
        }
    };
    let live = run.drive(workflow).await;
    let results: Vec<Vec<String>> = live
        .iter()
        .map(|jobs| jobs.iter().map(summary).collect())
        .collect();
    assert_eq!(
        results,
        [["InitializeWorkflow"], ["append 1"], ["append 2"]]
    );
    let sent = run.sent();
    assert!(sent[0].force_create_new_workflow_task);
    assert_eq!(entries(&sent[1]), [[(1, 0)], [(2, 1)]]);
    assert_eq!(sent.len(), 2);
    // Each append reaches the Store exactly once, in its own request.
    let request_ids: HashSet<String> = store
        .requests()
        .into_iter()
        .map(|Request::Append(_, request_id)| request_id)
        .collect();
    assert_eq!((store.requests().len(), request_ids.len()), (2, 2));
    assert_eq!(command_types(&sent[0]), [CommandType::RecordMarker]);
    let [marker]: [StreamAppendMarkerData; 1] = markers(&sent[0]).try_into().unwrap();
    assert!(marker.appends.is_empty() && marker.pending_origin.is_some());
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.replay(workflow).await, live);
}

// Workflow Tasks 2 and 3 each deliver a Signal and complete at their heartbeat with no commands
// while appends 1 and 2 of task 1 are still in flight. Each completion still needs a Stream marker,
// even one with no results and no origin. With chunking on, a replay merges a completion with no
// events into the next task when the completion before it has none either, and would then deliver
// the first result of task 4 in the activation of the second Signal. Task 1 has a Stream marker
// for the result of append 3, which must not count for tasks 2 and 3.
#[tokio::test]
async fn heartbeat_completions_with_no_command_keep_the_next_task_apart_on_replay() {
    let store = store(&["a", "b", "c"]).await;
    store.hold_stream("a");
    store.hold_stream("b");
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    let held = store.clone();
    // The server has a Signal for tasks 2 and 3. Release append 1 once the heartbeat has completed
    // task 3, and append 2 once Workflow code has the result of append 1.
    opts.served = Some(Box::new(move |number, t| {
        match number {
            1 | 2 => t.add_we_signaled("go", vec![]),
            3 => held.release_stream("a"),
            _ => {}
        }
        Some(next_task(t))
    }));
    let run = start(history(Duration::from_secs(1)), opts);
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => {
            vec![append(1, "a"), append(2, "b"), append(3, "c")]
        }
        _ if resolves_append(activation, 2) => vec![complete()],
        _ if resolves_append(activation, 1) => {
            store.release_stream("b");
            vec![]
        }
        _ => vec![],
    };
    let live = with_events(&run.drive(workflow).await);
    run.worker.drain_pollers_and_shutdown_ref().await;
    let expected = [
        ["InitializeWorkflow"],
        ["append 3"],
        ["SignalWorkflow"],
        ["SignalWorkflow"],
        ["append 1"],
        ["append 2"],
    ];
    assert_eq!(live, expected);
    let sent = run.sent();
    assert!(markers(&sent[0])[1].pending_origin.is_some());
    for heartbeat in &sent[1..3] {
        assert_eq!(markers(heartbeat), [StreamAppendMarkerData::default()]);
    }
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

// Evicting a run completes the Workflow Task that its in-flight append is holding open, so the
// task doesn't time out on the server.
#[tokio::test]
async fn an_eviction_completes_a_task_that_a_running_append_keeps_open() {
    let store = store(&["s"]).await;
    store.hold(Op::Append);
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    let first = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &first, |_| vec![append(1, "s")]).await;
    run.worker.request_workflow_eviction(&first.run_id);
    assert_eq!(run.drive(|_| vec![]).await.len(), 0);
    let sent = run.sent();
    let last = sent.last().unwrap();
    assert!(last.force_create_new_workflow_task);
    // The marker records only the Workflow Task the append started in, with no result.
    let [marker]: [StreamAppendMarkerData; 1] = markers(last).try_into().unwrap();
    assert!(marker.appends.is_empty() && marker.pending_origin.is_some());
    // The eviction cancelled the append, so releasing the Store writes nothing.
    store.release();
    tokio::task::yield_now().await;
    assert_eq!(store.records("s"), []);
    run.worker.drain_pollers_and_shutdown_ref().await;
}

fn resolves_append(activation: &WorkflowActivation, seq: u32) -> bool {
    activation.jobs.iter().any(
        |job| matches!(&job.variant, Some(Job::ResolveStreamAppend(append)) if append.seq == seq),
    )
}

/// Returns the key, started event id, and attempt of a Workflow Producer.
fn writer(producer: Option<Producer>) -> (Vec<u8>, i64, i32) {
    let producer = producer.unwrap();
    let Some(ProducerKind::Workflow(WorkflowProducer {
        attempt: Some(task),
        ..
    })) = &producer.kind
    else {
        panic!("{producer:?}");
    };
    let key = producer_key(&producer).unwrap();
    (key, task.started_event_id, task.attempt)
}

// The Store fences off any attempt older than one that has written, so the retry of a failed
// Workflow Task must write as a later attempt.
#[tokio::test]
async fn the_retry_of_a_failed_task_writes_above_the_failed_attempt() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    let run_id = t.get_orig_run_id().to_string();
    let first = task_of(&t);
    // The server records the failure of attempt 1, and attempt 2 has new events.
    let cause = WorkflowTaskFailedCause::Unspecified;
    t.add_workflow_task_failed_with_failure(cause, Default::default());
    let mut retry = next_task(&mut t);
    retry.attempt = 2;
    // Unlike `responses`, the channel preserves the attempt number of each Workflow Task.
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    tasks.send(first).unwrap();
    opts.fails = 1;
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        _ => vec![complete()],
    };
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, workflow).await;
    let appended = run.worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&appended, 1), "{appended:?}");
    let failed = WorkflowActivationCompletion::fail(appended.run_id, "boom".into(), None);
    run.worker
        .complete_workflow_activation(failed)
        .await
        .unwrap();
    assert_eq!(run.drive(workflow).await.len(), 0);
    tasks.send(retry).unwrap();
    let jobs = run.drive(workflow).await;
    let offset = store.records("s")[1].offset.clone();
    assert_eq!(jobs.last().unwrap(), &[resolved(1, offset)]);
    let id = producer_key(&producer(&run_id, 0, Default::default())).unwrap();
    let writers: Vec<_> = store
        .records("s")
        .into_iter()
        .map(|record| writer(record.producer))
        .collect();
    assert_eq!(writers, [(id.clone(), 3, 1), (id, 6, 2)]);
    // Each request id has the key of a single attempt, so the Store can't mistake the retry's
    // append for a resend of the failed attempt's append.
    let mut attempts = HashMap::new();
    for Request::Append(append, request_id) in store.requests() {
        let (_, task, attempt) = writer(append.producer);
        let first = *attempts.entry(request_id).or_insert((task, attempt));
        assert_eq!(first, (task, attempt));
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

/// The Workflow Task a new Worker receives for a run whose append is still waiting for its result.
#[derive(Clone, Copy, Debug)]
enum TakenOverAt {
    ATask,
    AnAcceptedUpdate,
    ARejectedUpdate,
}

// The first Worker completes Workflow Task 1 at its heartbeat with the append still in flight. The
// Store then writes the append, but that Worker goes away before History has the result. Only a
// resend with the same Producer and request id keeps the Store from writing it twice. A Workflow
// Task with only an Update starts no Store call until Workflow code accepts the Update.
#[rstest::rstest]
#[case(TakenOverAt::ATask)]
#[case(TakenOverAt::AnAcceptedUpdate)]
#[case(TakenOverAt::ARejectedUpdate)]
#[tokio::test]
async fn a_new_worker_resends_an_append_with_no_result_as_its_first_request(
    #[case] at: TakenOverAt,
) {
    let store = store(&["s"]).await;
    store.hold(Op::Append);
    let handover = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    let (held, kept) = (store.clone(), handover.clone());
    // The server holds Workflow Task 2 back for the new Worker.
    opts.eager = Some(Box::new(move |_, t| {
        t.add_workflow_task_scheduled_and_started();
        held.release();
        kept.notify_one();
        None
    }));
    let run = start(history(Duration::from_secs(1)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::DoUpdate(_)) => {
            let response = match at {
                TakenOverAt::AnAcceptedUpdate => update_response::Response::Accepted(()),
                _ => update_response::Response::Rejected(Default::default()),
            };
            vec![update_response(activation, response)]
        }
        _ => vec![complete()],
    };
    let leave = async {
        handover.notified().await;
        store
            .wait_until(|store| store.records("s").len() == 1)
            .await;
        run.worker.request_workflow_eviction(&run_id);
        std::future::pending::<()>().await
    };
    let first = tokio::select! {
        jobs = run.drive(workflow) => jobs,
        () = leave => unreachable!(),
    };
    assert_eq!(first.len(), 1, "{first:?}");
    run.worker.drain_pollers_and_shutdown_ref().await;

    let history = run.history.lock().clone();
    let mut task = task_of(&history);
    if !matches!(at, TakenOverAt::ATask) {
        task.add_update_request("u", history.current_event_id() - 1);
    }
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task)];
    let taken_over = start(history, opts);
    let second = taken_over.drive(workflow).await;
    taken_over.worker.drain_pollers_and_shutdown_ref().await;
    // With an accepted Update, the append runs in the Update's Workflow Task. After a rejected
    // Update, the completion asks for a new task.
    let forced = taken_over
        .sent()
        .iter()
        .any(|sent| sent.force_create_new_workflow_task);
    assert_eq!(forced, matches!(at, TakenOverAt::ARejectedUpdate));
    // The resend receives the offsets of the first write.
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(second.last().unwrap(), &[resolved(1, offset)]);
    let requests = store.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    assert_eq!(store.records("s").len(), 1);
}

// Workflow Tasks 1 and 2 each complete while an append they started is still in flight, so each
// marker records the origin of its own append. A new Worker replays both markers and resends each
// append with the Producer attempt and request id of the Workflow Task that started it. The marker
// of task 2 must not change the origin of append 1 to task 2.
#[tokio::test]
async fn a_new_worker_resends_each_append_as_the_task_that_started_it() {
    let store = store(&["a", "b"]).await;
    let mut t = history(Duration::from_secs(60));
    let run_id = t.get_orig_run_id().to_string();
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    let first = add_origin_marker_of(&mut t, completed, 0);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    let second = add_origin_marker_of(&mut t, completed, first.started_event_id);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let run = start(t, StartOpts::new(&store));
    let (mut signals, mut results) = (0, 0);
    let workflow = |activation: &WorkflowActivation| {
        let mut commands = vec![];
        for job in &activation.jobs {
            match &job.variant {
                Some(Job::InitializeWorkflow(_)) => commands.push(append(1, "a")),
                Some(Job::SignalWorkflow(_)) => {
                    signals += 1;
                    if signals == 1 {
                        commands.push(append(2, "b"));
                    }
                }
                Some(Job::ResolveStreamAppend(_)) => {
                    results += 1;
                    if results == 2 {
                        commands.push(complete());
                    }
                }
                _ => {}
            }
        }
        commands
    };
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let resend = |seq: u32, origin: &StreamAppendOrigin| {
        let attempt = WorkflowTaskAttempt {
            started_event_id: origin.started_event_id,
            attempt: origin.attempt,
            started_time: origin.started_time,
        };
        let producer = producer(&run_id, origin.workflow_task_id, attempt);
        let key: String = attempt_key(producer.kind.as_ref())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        (Some(producer), format!("{run_id}/{key}/{seq}"))
    };
    let mut sent: Vec<_> = store
        .requests()
        .into_iter()
        .map(|Request::Append(append, request_id)| (append.stream_id, append.producer, request_id))
        .collect();
    sent.sort_by(|a, b| a.0.cmp(&b.0));
    let sent: Vec<_> = sent
        .into_iter()
        .map(|(_, producer, request_id)| (producer, request_id))
        .collect();
    assert_eq!(sent, [resend(1, &first), resend(2, &second)]);
}

/// How a cached run receives a Workflow Task after another attempt or Worker has completed the
/// run's previous one.
#[derive(Clone, Copy, Debug, PartialEq)]
enum OtherTask {
    /// Workflow Task 1 completes with the append in flight, and another Worker completes task 2.
    WithNoActivationOut,
    /// Attempt 1 of Workflow Task 1 fails. While the first activation of attempt 2 is
    /// outstanding, another Worker completes a later attempt with the started event id of
    /// attempt 2.
    AtTheSameStartedEventId,
}

async fn respond(worker: &Worker, activation: &WorkflowActivation, workflow: Workflow) {
    let commands = workflow(activation);
    let completion = WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
    worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
}

// A cached run can't adopt results recorded by another attempt or Worker, because its live appends
// are waiting on their own Store calls, so it replays from History instead.
#[rstest::rstest]
#[case(OtherTask::WithNoActivationOut)]
#[case(OtherTask::AtTheSameStartedEventId)]
#[tokio::test]
async fn a_cached_run_that_meets_another_workers_task_replays_from_history(
    #[case] other_task: OtherTask,
) {
    let store = store(&["s"]).await;
    store.hold(Op::Append);
    let retried = other_task == OtherTask::AtTheSameStartedEventId;
    let mut t = history(Duration::from_secs(60));
    if retried {
        let cause = WorkflowTaskFailedCause::Unspecified;
        t.add_workflow_task_failed_with_failure(cause, Default::default());
        t.add_workflow_task_scheduled_and_started();
    }
    let mut first = hist_to_poll_resp(&t, "fake_wf_id", ResponseType::AllHistory).resp;
    first.attempt = if retried { 2 } else { 1 };
    // The other attempt or Worker completes its Workflow Task with the result of append 1 in its
    // marker. The cached run completes task 1 with the append in flight, so its marker holds the
    // append's origin.
    let mut other = t.clone();
    if !retried {
        other.add_workflow_task_completed();
        let completed = other.current_event_id();
        add_origin_marker(&mut other, completed);
        other.add_workflow_task_scheduled_and_started();
    }
    other.add_workflow_task_completed();
    // The other Worker delivers the result in the first activation of Workflow Task 2, or in the
    // second activation of the retried task 1.
    let appends = vec![appended(1, "s", vec![7], u64::from(retried))];
    let completed = other.current_event_id();
    add_stream_marker(
        &mut other,
        completed,
        &StreamAppendMarkerData {
            appends,
            ..Default::default()
        },
    );
    other.add_we_signaled("done", vec![]);
    let next = next_task(&mut other);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    let mut opts = StartOpts::new(&store);
    opts.configure = long_try_deadline;
    opts.served = None;
    let run = if other_task == OtherTask::WithNoActivationOut {
        // Answering a query completes Workflow Task 1 while the append is in flight.
        let question = WorkflowQuery {
            query_type: "q".to_string(),
            ..Default::default()
        };
        first.queries.insert("q1".to_string(), question);
        opts.responses = vec![ResponseType::Raw(first), ResponseType::Raw(next)];
        let run = start(t, opts);
        let init = run.worker.poll_workflow_activation().await.unwrap();
        respond(&run.worker, &init, workflow).await;
        // The append must reach the Store before the other Worker's Workflow Task cancels it.
        store.wait_until(|store| store.requests().len() == 1).await;
        assert_eq!(run.drive(workflow).await.len(), 1);
        run
    } else {
        let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
        opts.tasks = Some(receiver);
        let mut run = start(t, opts);
        tasks.send(first).unwrap();
        let init = run.worker.poll_workflow_activation().await.unwrap();
        tasks.send(next).unwrap();
        drop(tasks);
        run.all_taken.take().unwrap().await.unwrap();
        respond(&run.worker, &init, workflow).await;
        assert_eq!(run.drive(workflow).await.len(), 0);
        // Workflow code sends the append after the run has cancelled its calls, so the append
        // holds no Workflow Task open.
        let stale = run.sent()[0].clone();
        assert!(stale.commands.is_empty() && !stale.force_create_new_workflow_task);
        run
    };
    let replayed = run.drive(workflow).await;
    assert_eq!(replayed[1], [resolved(1, vec![7])]);
    assert!(matches!(replayed[2][..], [Job::SignalWorkflow(_)]));
    // The cached run's append is either in flight or never starts.
    let in_flight = other_task == OtherTask::WithNoActivationOut;
    assert_eq!(store.requests().len(), usize::from(in_flight));
    store.release();
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(store.records("s"), []);
}

// A Workflow Task that comes directly after the run's own completion, even one that arrives while
// that completion is still being reported, has no marker from another attempt or Worker, so the
// cached run continues without a replay.
#[tokio::test]
async fn a_task_that_comes_while_core_reports_a_completion_keeps_the_run() {
    let store = store(&["s"]).await;
    let t = history(Duration::from_secs(60));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    tasks.send(task_of(&t)).unwrap();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.served = None;
    // The Worker takes Workflow Task 2, which has a Signal, before the server responds to the
    // completion of task 1.
    opts.during_report = Some((
        tasks,
        Box::new(|number, t| {
            (number == 1).then(|| {
                t.add_we_signaled("go", vec![]);
                next_task(t)
            })
        }),
    ));
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    let jobs = run.drive(workflow).await;
    // The cached run processes Workflow Task 2 once the report finishes, without an eviction or a
    // replay.
    assert_eq!(jobs.len(), 3, "{jobs:?}");
    assert!(
        matches!(jobs[1][..], [Job::ResolveStreamAppend(_)]),
        "{jobs:?}"
    );
    assert!(matches!(jobs[2][..], [Job::SignalWorkflow(_)]), "{jobs:?}");
    assert_eq!(run.sent().len(), 2);
    assert_eq!(store.requests().len(), 1);
    run.worker.drain_pollers_and_shutdown_ref().await;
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

#[rstest::rstest]
#[case::with_chunking(true)]
#[case::with_no_chunking(false)]
#[tokio::test]
async fn an_update_whose_append_has_its_result_in_its_task_replays_as_its_first_run(
    #[case] chunking: bool,
) {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.chunking_off = !chunking;
    // The server responds to the completion of Workflow Task 1 with an Update's Workflow Task.
    // Task 1 has no commands, so with chunking on, only the rule for accepted Updates keeps a
    // replay from merging it into task 2.
    opts.eager = Some(Box::new(|completion, t| {
        if !completion.commands.is_empty() {
            return None;
        }
        let mut task = next_task(t);
        task.add_update_request("u", t.current_event_id() - 1);
        Some(task)
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![],
        Some(Job::DoUpdate(_)) => {
            let accepted = update_response::Response::Accepted(());
            vec![update_response(activation, accepted), append(1, "s")]
        }
        _ => {
            let completed = UpdateResponse {
                protocol_instance_id: "u".to_string(),
                response: Some(update_response::Response::Completed(Payload::default())),
            };
            vec![completed.into(), complete()]
        }
    };
    let live = run.drive(workflow).await;
    let offset = store.records("s")[0].offset.clone();
    assert!(matches!(live[1][..], [Job::DoUpdate(_)]), "{live:?}");
    assert_eq!(live[2], [resolved(1, offset.clone())]);
    // Workflow Task 2 accepts the Update, records the result of its append, and completes the
    // Update.
    let sent = run.sent();
    assert_eq!(sent.len(), 2);
    let expected = StreamAppendMarkerData {
        pending_origin: None,
        appends: vec![self::appended(1, "s", offset, 1)],
    };
    assert_eq!(markers(&sent[1]), [expected]);
    let types = [
        CommandType::ProtocolMessage,
        CommandType::RecordMarker,
        CommandType::ProtocolMessage,
        CommandType::CompleteWorkflowExecution,
    ];
    assert_eq!(command_types(&sent[1]), types);
    run.worker.drain_pollers_and_shutdown_ref().await;

    let writes = store.requests().len();
    let mut replayed = run.replay(workflow).await;
    // Only a live run asks lang to validate an Update.
    for job in replayed.iter_mut().flatten() {
        if let Job::DoUpdate(update) = job {
            assert!(!update.run_validator);
            update.run_validator = true;
        }
    }
    assert_eq!(replayed, live);
    assert_eq!(store.requests().len(), writes);
}

// A new Worker receives a Workflow Task with only an Update while appends 1 to 3 are still waiting,
// since their results aren't in History. Workflow code accepts the Update and sends append 4 to
// the same Stream in that completion. The Store must receive all four in command order.
#[tokio::test]
async fn a_new_worker_starts_the_waiting_appends_in_order_before_a_new_one() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    add_origin_marker(&mut t, completed);
    t.add_workflow_task_scheduled_and_started();
    let mut task = task_of(&t);
    task.add_update_request("u", t.current_event_id() - 1);
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task)];
    let run = start(t, opts);
    let mut results = 0;
    let workflow = |activation: &WorkflowActivation| {
        let mut commands = vec![];
        for job in &activation.jobs {
            match &job.variant {
                Some(Job::InitializeWorkflow(_)) => {
                    commands.extend([append(1, "s"), append(2, "s"), append(3, "s")]);
                }
                Some(Job::DoUpdate(_)) => {
                    let accepted = update_response::Response::Accepted(());
                    commands.push(update_response(activation, accepted));
                    commands.push(append(4, "s"));
                }
                Some(Job::ResolveStreamAppend(_)) => {
                    results += 1;
                    if results == 4 {
                        let completed = update_response::Response::Completed(Payload::default());
                        let completed = UpdateResponse {
                            protocol_instance_id: "u".to_string(),
                            response: Some(completed),
                        };
                        commands.push(completed.into());
                        commands.push(complete());
                    }
                }
                _ => {}
            }
        }
        commands
    };
    run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let bodies: Vec<Vec<u8>> = store
        .records("s")
        .into_iter()
        .map(|record| record.body.unwrap().data)
        .collect();
    assert_eq!(bodies, [[1], [2], [3], [4]]);
}

fn variants(activation: &WorkflowActivation) -> Vec<Job> {
    activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.clone())
        .collect()
}

// Stream and Local Activity results interleave in arrival order. The markers record the position
// of each result so a replay can put it back in the same place.
#[rstest::rstest]
#[case::with_chunking(true)]
#[case::with_no_chunking(false)]
#[tokio::test]
async fn results_interleave_in_the_order_that_they_arrive(#[case] chunking: bool) {
    let store = store(&["a", "b", "c"]).await;
    store.hold_stream("b");
    store.hold_stream("c");
    let mut opts = StartOpts::new(&store);
    opts.chunking_off = !chunking;
    let run = start(history(Duration::from_secs(60)), opts);
    let worker = &run.worker;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![
            local_activity(1),
            local_activity(2),
            append(1, "a"),
            append(2, "b"),
            append(3, "c"),
        ],
        _ if activation.jobs.len() == 4 => vec![complete()],
        _ => vec![],
    };
    let mut live = vec![];
    let init = worker.poll_workflow_activation().await.unwrap();
    live.push(variants(&init));
    respond(worker, &init, workflow).await;
    let mut locals = HashMap::new();
    for _ in 0..2 {
        let task = worker.poll_activity_task().await.unwrap();
        let Some(activity_task::Variant::Start(start)) = &task.variant else {
            panic!("expected a Local Activity start");
        };
        locals.insert(start.activity_id.clone(), task.task_token.clone());
    }
    let first = worker.poll_workflow_activation().await.unwrap();
    live.push(variants(&first));
    let done = |token: &Vec<u8>| ActivityTaskCompletion {
        task_token: token.clone(),
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    // Results arrive in this order: append 3, Local Activity 2, append 2, Local Activity 1.
    store.release_stream("c");
    store
        .wait_until(|store| !store.records("c").is_empty())
        .await;
    worker
        .complete_activity_task(done(&locals["2"]))
        .await
        .unwrap();
    store.release_stream("b");
    store
        .wait_until(|store| !store.records("b").is_empty())
        .await;
    worker
        .complete_activity_task(done(&locals["1"]))
        .await
        .unwrap();
    respond(worker, &first, workflow).await;
    live.extend(run.drive(workflow).await);
    run.worker.drain_pollers_and_shutdown_ref().await;

    let live = with_events(&live);
    let expected = [
        vec!["InitializeWorkflow".to_string()],
        vec!["append 1".to_string()],
        vec![
            "append 3".to_string(),
            "local 2".to_string(),
            "append 2".to_string(),
            "local 1".to_string(),
        ],
    ];
    assert_eq!(live, expected);
    assert_eq!(
        entries(&run.sent()[0]),
        [vec![(1, 1)], vec![(2, 2), (3, 2)]]
    );
    // A marker lists its results by seq, each with its position.
    assert_eq!(
        positions(&run.sent()[0]),
        [vec![(1, 0)], vec![(2, 2), (3, 0)]]
    );
    // Local Activity markers come in the order that their results arrive.
    assert_eq!(
        local_positions(&run.sent()[0]),
        [(2, Some(1)), (1, Some(3))]
    );
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

/// The state of the Local Activity that Workflow code cancels in
/// [`a_cancelled_local_activity_result_keeps_its_position`].
#[derive(Clone, Copy, Debug)]
enum Cancelled {
    /// A running TryCancel Local Activity, which resolves as soon as Workflow code cancels it.
    Running,
    /// A WaitCancellationCompleted Local Activity cancelled in the activation that schedules it,
    /// so it's still queued and resolves immediately.
    Queued,
}

// Workflow code cancels a Local Activity while the Store's response to an append is waiting for the
// next activation. An activation's commands are applied before results that arrive while it's
// outstanding, so the cancelled result comes first. Each marker records the position of its
// result, so a replay produces the same activations.
#[rstest::rstest]
#[case::running(Cancelled::Running)]
#[case::queued(Cancelled::Queued)]
#[tokio::test]
async fn a_cancelled_local_activity_result_keeps_its_position(#[case] cancelled: Cancelled) {
    let store = store(&["a", "b"]).await;
    store.hold_stream("a");
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let worker = &run.worker;
    let schedule = move || -> Command {
        let cancellation_type = match cancelled {
            Cancelled::Running => ActivityCancellationType::TryCancel,
            Cancelled::Queued => ActivityCancellationType::WaitCancellationCompleted,
        };
        ScheduleLocalActivity {
            seq: 1,
            activity_id: "1".to_string(),
            activity_type: "la".to_string(),
            start_to_close_timeout: Some(Duration::from_secs(60).try_into().unwrap()),
            cancellation_type: cancellation_type as i32,
            ..Default::default()
        }
        .into()
    };
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        let cancel = RequestCancelLocalActivity { seq: 1 }.into();
        match (&activation.jobs[0].variant, cancelled) {
            (Some(Job::InitializeWorkflow(_)), Cancelled::Running) => {
                vec![schedule(), append(1, "a"), append(2, "b")]
            }
            (Some(Job::InitializeWorkflow(_)), Cancelled::Queued) => {
                vec![append(1, "a"), append(2, "b")]
            }
            (Some(Job::ResolveStreamAppend(append)), Cancelled::Running) if append.seq == 2 => {
                vec![cancel]
            }
            (Some(Job::ResolveStreamAppend(append)), Cancelled::Queued) if append.seq == 2 => {
                vec![schedule(), cancel]
            }
            _ => vec![complete()],
        }
    };
    let complete_with = async |activation: &WorkflowActivation| {
        let commands = workflow(activation);
        let completion =
            WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
    };
    let mut live = vec![];
    let init = worker.poll_workflow_activation().await.unwrap();
    live.push(variants(&init));
    complete_with(&init).await;
    let local = match cancelled {
        Cancelled::Running => Some(worker.poll_activity_task().await.unwrap()),
        Cancelled::Queued => None,
    };
    // The Store answers append 2 immediately, and append 1 while that activation is outstanding.
    let first = worker.poll_workflow_activation().await.unwrap();
    live.push(variants(&first));
    store.release_stream("a");
    store
        .wait_until(|store| !store.records("a").is_empty())
        .await;
    complete_with(&first).await;
    if let Some(local) = local {
        // The running Local Activity receives its cancel as an activity task.
        let task = worker.poll_activity_task().await.unwrap();
        assert_eq!(task.task_token, local.task_token);
        assert!(matches!(
            task.variant,
            Some(activity_task::Variant::Cancel(_))
        ));
        let result = ActivityTaskCompletion {
            task_token: task.task_token,
            result: Some(ActivityExecutionResult::cancel_from_details(None)),
        };
        worker.complete_activity_task(result).await.unwrap();
    }
    live.extend(run.drive(workflow).await);
    run.worker.drain_pollers_and_shutdown_ref().await;

    let live = with_events(&live);
    let expected = [
        vec!["InitializeWorkflow".to_string()],
        vec!["append 2".to_string()],
        vec!["local 1".to_string(), "append 1".to_string()],
    ];
    assert_eq!(live, expected, "{cancelled:?}");
    assert_eq!(entries(&run.sent()[0]), [[(2, 1)], [(1, 2)]]);
    assert_eq!(positions(&run.sent()[0]), [[(2, 0)], [(1, 1)]]);
    assert_eq!(local_positions(&run.sent()[0]), [(1, Some(0))]);
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

/// Kind of a first-run call that [`replay_calls`] replays.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Append,
    LocalActivity,
}

/// A first-run call whose result Workflow Task 2 delivers. Its seq is its position in the list of
/// calls.
#[derive(Clone, Copy, Debug)]
struct Call {
    kind: Kind,
    /// The activation of Workflow Task 2 that delivers the result.
    activation: u64,
    /// Seq of the call whose result prompts Workflow code to make this one, or `None` if Workflow
    /// Task 1 makes it.
    after: Option<u32>,
}

/// Returns the result seqs of each first-run activation of `calls`, in job order, with each
/// activation's Stream results after its Local Activity results.
fn first_run(calls: &[Call]) -> Vec<Vec<u32>> {
    let mut results: Vec<(u64, Kind, u32)> = (1..)
        .zip(calls)
        .map(|(seq, call)| (call.activation, call.kind, seq))
        .collect();
    results.sort_unstable_by_key(|(at, kind, seq)| (*at, *kind == Kind::Append, *seq));
    let activations = results.chunk_by(|a, b| a.0 == b.0);
    activations
        .map(|results| results.iter().map(|result| result.2).collect())
        .collect()
}

/// Replays the History of the first run of `calls` and returns the result seqs of each
/// activation, in job order.
async fn replay_calls(
    store: &Arc<MemoryStore>,
    calls: &[Call],
    (chunking, timer_in_task_1): (bool, bool),
) -> Vec<Vec<u32>> {
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let task_1 = t.current_event_id();
    if !chunking {
        t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    }
    if timer_in_task_1 {
        t.add_timer_started("1".to_string());
    }
    // Workflow Task 1 completes with its appends still in flight, so its completion records their
    // origin.
    let open = |call: &Call| call.kind == Kind::Append && call.after.is_none();
    if calls.iter().any(open) {
        add_origin_marker(&mut t, task_1);
    }
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    // History holds the first run's activations in order. Within each, the Local Activity markers
    // precede the Stream marker, matching the order a live Worker writes them, and each marker
    // records the position of its result.
    for seqs in first_run(calls) {
        let mut appends = vec![];
        for (position, seq) in (0..).zip(seqs) {
            let activation_index = calls[seq as usize - 1].activation;
            match calls[seq as usize - 1].kind {
                Kind::LocalActivity => {
                    let result = Some(Payload::default());
                    t.add_local_activity_marker(seq, &seq.to_string(), result, None, |marker| {
                        marker.activity_type = "la".to_string();
                        marker.activation_index = Some(activation_index);
                        marker.activation_sub_index = Some(position);
                    });
                }
                Kind::Append => {
                    let id = format!("a{seq}");
                    let mut entry = appended(seq, &id, vec![1], activation_index);
                    entry.activation_sub_index = position;
                    appends.push(entry);
                }
            }
        }
        if !appends.is_empty() {
            add_stream_marker(
                &mut t,
                completed,
                &StreamAppendMarkerData {
                    appends,
                    ..Default::default()
                },
            );
        }
    }
    t.add_workflow_execution_completed();
    let mut opts = StartOpts::new(store);
    opts.replay = true;
    let replay = start(t, opts);
    // Calls Workflow code makes when it receives the result of call `after`.
    let made_at = |after: Option<u32>| {
        let made = (1..)
            .zip(calls)
            .filter(move |(_, call)| call.after == after);
        made.map(|(seq, call)| match call.kind {
            Kind::LocalActivity => local_activity(seq),
            Kind::Append => append(seq, &format!("a{seq}")),
        })
    };
    let (mut activations, mut left) = (vec![], calls.len());
    let workflow = |activation: &WorkflowActivation| {
        if let Some(Job::InitializeWorkflow(_)) = &activation.jobs[0].variant {
            let timer = timer_in_task_1.then(|| timer(1));
            return timer.into_iter().chain(made_at(None)).collect();
        }
        let seqs: Vec<u32> = activation
            .jobs
            .iter()
            .map(|job| match job.variant.as_ref() {
                Some(Job::ResolveActivity(result)) => result.seq,
                Some(Job::ResolveStreamAppend(result)) => result.seq,
                other => panic!("{other:?}"),
            })
            .collect();
        let mut commands: Vec<Command> = seqs.iter().flat_map(|seq| made_at(Some(*seq))).collect();
        left -= seqs.len();
        if left == 0 {
            commands.push(complete());
        }
        activations.push(seqs);
        commands
    };
    // A replay that hits a nondeterminism error ends with a different eviction reason.
    let (_, evicted) = drive_until_evicted(&replay.worker, workflow).await;
    assert_eq!(evicted, Some(EvictionReason::LangRequested), "{calls:?}");
    replay.worker.drain_pollers_and_shutdown_ref().await;
    activations
}

// A replay delivers an append result wherever it would deliver a Local Activity result recorded in
// the same place. A Workflow Task with both delivers its results in the order of the first run.
#[tokio::test]
async fn stream_markers_preserve_recorded_result_groups() {
    let store = store(&[]).await;
    let (local, append) = (Kind::LocalActivity, Kind::Append);
    let mut batched = 0;
    for seed in 0..200 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        // A timer in Workflow Task 1 keeps a replay with chunking on from merging the two tasks.
        // A rejected Update at the start of task 2 leaves no event, so the first result has
        // activation index 1.
        let (timer_in_task_1, first, picked) = match seed {
            // Workflow code makes call 3 on receiving the result of call 1, and the first run
            // receives the result of call 3 before that of call 2.
            0 => (
                true,
                1,
                vec![(local, 0, None), (local, 2, None), (append, 1, Some(1))],
            ),
            // The first run receives the append's result one activation before the Local
            // Activity's.
            1 => (false, 0, vec![(append, 0, None), (local, 1, None)]),
            2 => (true, 1, vec![(append, 0, None), (local, 1, None)]),
            // Workflow code makes Local Activity 4 on receiving the result of call 1, and the
            // first run receives its result before that of append 2, in the activation after the
            // one with append 3.
            3 => (
                true,
                1,
                vec![
                    (local, 0, None),
                    (append, 2, None),
                    (append, 1, None),
                    (local, 2, Some(1)),
                ],
            ),
            // Workflow code makes append 4 on receiving the result of call 1, and the first run
            // receives its result after that of Local Activity 2, in the activation after the one
            // with Local Activity 3.
            4 => (
                true,
                1,
                vec![
                    (local, 0, None),
                    (local, 2, None),
                    (local, 1, None),
                    (append, 2, Some(1)),
                ],
            ),
            // No event separates the two tasks, so a replay with chunking on merges them. Each
            // result must still land in its recorded activation.
            5 => (
                false,
                0,
                vec![(local, 0, None), (local, 1, None), (append, 2, Some(1))],
            ),
            6 => (
                false,
                0,
                vec![(local, 0, None), (append, 1, Some(1)), (append, 2, Some(1))],
            ),
            _ => {
                let kind = |rng: &mut StdRng| [local, append][rng.random_range(0..2)];
                let mut picked: Vec<(Kind, u64, Option<u32>)> = (0..rng.random_range(1..=3))
                    .map(|_| (kind(&mut rng), rng.random_range(0..4), None))
                    .collect();
                // Seqs are in the order in which Workflow code makes the calls.
                let mut made: Vec<(Kind, u64, u32)> = (0..rng.random_range(0..=2))
                    .map(|_| {
                        let after = rng.random_range(0..picked.len());
                        let at = picked[after].1 + rng.random_range(1..=2);
                        (kind(&mut rng), at, after as u32 + 1)
                    })
                    .collect();
                made.sort_by_key(|(_, _, after)| (picked[*after as usize - 1].1, *after));
                picked.extend(
                    made.into_iter()
                        .map(|(kind, at, after)| (kind, at, Some(after))),
                );
                (rng.random_bool(0.5), rng.random_range(0..=1), picked)
            }
        };
        // Every activation of Workflow Task 2 after the first delivers a result, so the result
        // activations are consecutive.
        let mut ranks: Vec<u64> = picked.iter().map(|call| call.1).collect();
        ranks.sort_unstable();
        ranks.dedup();
        let rank = |at: u64| first + ranks.iter().position(|rank| *rank == at).unwrap() as u64;
        let calls: Vec<Call> = picked
            .iter()
            .map(|&(kind, at, after)| Call {
                kind,
                activation: rank(at),
                after,
            })
            .collect();
        // Results are delivered as soon as they arrive, so a result delivered in the activation
        // right after the one that made its call is alone in that activation.
        let alone = |call: &Call| {
            let with = calls
                .iter()
                .filter(|other| other.activation == call.activation);
            with.count() == 1
        };
        let made_one_before = |call: &Call| {
            let after = call.after.map(|after| calls[after as usize - 1].activation);
            after.is_some_and(|after| after + 1 == call.activation)
        };
        if calls
            .iter()
            .any(|call| made_one_before(call) && !alone(call))
        {
            continue;
        }
        let all = |kind: Kind| -> Vec<Call> {
            let of_kind = |call: &Call| Call { kind, ..*call };
            calls.iter().map(of_kind).collect()
        };
        for chunking in [true, false] {
            let shape = (chunking, timer_in_task_1);
            for calls in [all(local), all(append), calls.clone()] {
                let case = format!("seed {seed}: {shape:?}, {calls:?}");
                let replayed = replay_calls(&store, &calls, shape).await;
                let original = first_run(&calls);
                if chunking && calls.iter().all(|c| c.kind == Kind::LocalActivity) {
                    assert_eq!(replayed.concat(), original.concat(), "{case}");
                    batched += usize::from(replayed != original);
                } else {
                    assert_eq!(replayed, original, "{case}");
                }
            }
        }
    }
    assert!(
        batched > 0,
        "Local Activity-only History retains its chunking behavior"
    );
}

/// Generates Workflow code as the commands for each activation that has a job other than a query
/// or an Update, in order. The last step completes the Workflow.
fn script(rng: &mut StdRng) -> Vec<Vec<Command>> {
    let (mut appends, mut locals, mut timers, mut activities) = (0, 0, 0, 0);
    let steps = rng.random_range(3..=10);
    (1..=steps)
        .map(|step| {
            let mut commands = vec![];
            for _ in 0..rng.random_range(0..=3) {
                let id = format!("s{}", rng.random_range(0..3));
                match rng.random_range(0..11) {
                    0..=5 => {
                        appends += 1;
                        commands.push(append(appends, &id));
                    }
                    6..=8 => {
                        locals += 1;
                        commands.push(local_activity(locals));
                    }
                    9 => {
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
            let jobs: Vec<Job> = activation
                .jobs
                .iter()
                .filter_map(|job| job.variant.clone())
                .collect();
            let jobs = with_events(&[jobs]).concat();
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

/// Summarizes a job as `append 3`, `append 3 failed`, `local 2`, `activity 1 cancelled`, or its
/// variant name.
fn summary(job: &Job) -> String {
    match job {
        Job::ResolveStreamAppend(ResolveStreamAppend {
            seq,
            status: Some(resolve_stream_append::Status::Failed(_)),
        }) => format!("append {seq} failed"),
        Job::ResolveStreamAppend(append) => format!("append {}", append.seq),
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
    /// Stream results delivered in the activation right after the one that made their call.
    next: usize,
    /// Stream results delivered in a later activation.
    later: usize,
    queries: usize,
    updates: usize,
    /// Activations caused by cancelling an Activity whose command is never sent.
    cancels: usize,
    /// Completions that ask for a new Workflow Task.
    forced: usize,
    /// Runs a new Worker takes over.
    taken_over: usize,
}

// Generated Workflow code mixes appends with Local Activities, queries, rejected Updates,
// Activities cancelled before their command is sent, and slow Store calls. Replaying its History
// must deliver the same jobs in the same activations, except that with chunking on one replay
// activation may hold the jobs of several consecutive ones, in order. Half the runs have chunking
// off, and in some a new Worker takes over midway.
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
        // a completion asks for has no new event. Each completion lets the Store answer the
        // waiting calls. Once per run, the server holds the next task back for a new Worker.
        let (handover, handed_over) = (Arc::new(Notify::new()), Arc::new(Mutex::new(false)));
        let server = {
            let (released, handover, handed_over) =
                (store.clone(), handover.clone(), handed_over.clone());
            let mut rng = StdRng::seed_from_u64(!seed);
            Arc::new(Mutex::new(
                move |completion: &WorkflowTaskCompletion, t: &mut TestHistoryBuilder| {
                    for id in ids {
                        released.release_stream(id);
                    }
                    let types = command_types(completion);
                    if types.contains(&CommandType::CompleteWorkflowExecution) {
                        return None;
                    }
                    let forced = completion.force_create_new_workflow_task;
                    if !forced {
                        t.add_we_signaled("go", vec![]);
                    }
                    let heartbeat = forced
                        && types
                            .iter()
                            .all(|kind| *kind == CommandType::ProtocolMessage);
                    let mut handed = handed_over.lock();
                    if !*handed && rng.random_bool(if heartbeat { 1.0 } else { 0.1 }) {
                        t.add_workflow_task_scheduled_and_started();
                        *handed = true;
                        handover.notify_one();
                        return None;
                    }
                    let mut task = next_task(t);
                    if rng.random_bool(0.3) {
                        let question = WorkflowQuery {
                            query_type: "q".to_string(),
                            ..Default::default()
                        };
                        task.queries
                            .insert(format!("q{}", t.current_event_id()), question);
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
            let server = server.clone();
            opts.eager = Some(Box::new(move |completion, t| {
                (*server.lock())(completion, t)
            }));
            opts
        };
        // The short task timeout keeps the wait for each heartbeat short.
        let mut run = start(history(Duration::from_millis(100)), opts(!chunking));
        let mut locals_rng = StdRng::seed_from_u64(seed + 1);
        let (mut earlier, mut progress, mut made) = (None, Progress::default(), HashMap::new());
        let live = loop {
            let mut number = 0;
            let workflow = |activation: &WorkflowActivation| {
                // Answer some waiting calls, and hold back some of this activation's calls.
                for id in ids.iter().filter(|_| rng.random_bool(0.5)) {
                    store.release_stream(id);
                }
                let commands = scripted(&script, &mut progress, earlier.as_mut(), activation);
                for command in &commands {
                    let Command::AppendToStream(append) = command else {
                        continue;
                    };
                    let (call, stream) = (format!("append {}", append.seq), &append.stream);
                    made.insert(call, number);
                    if rng.random_bool(0.3) {
                        store.hold_stream(&stream.as_ref().unwrap().id);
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
            let live = tokio::select! {
                jobs = run.drive(workflow) => jobs,
                () = complete_local_activities(&run.worker, &mut locals_rng) => unreachable!(),
                () = evict => unreachable!(),
            };
            run.worker.drain_pollers_and_shutdown_ref().await;
            let sent = run.sent();
            reached.forced += sent
                .iter()
                .filter(|c| c.force_create_new_workflow_task)
                .count();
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
        // Each Stream holds every append once, in call order, even after a new Worker resends the
        // appends still waiting for results. Each Record's body is the seq of its append.
        for id in ids {
            let seqs: Vec<u8> = store
                .records(id)
                .iter()
                .map(|record| record.body.as_ref().unwrap().data[0])
                .collect();
            assert!(
                seqs.is_sorted_by(|a, b| a < b),
                "seed {seed}: {id} has {seqs:?}"
            );
        }
        let first = with_events(&live);
        let mut at = 0;
        let workflow = |activation: &WorkflowActivation| {
            let jobs: Vec<Job> = activation
                .jobs
                .iter()
                .filter_map(|job| job.variant.clone())
                .collect();
            let jobs = with_events(&[jobs]).concat();
            replayed(&first, &script, &progress.taken, &mut at, &jobs)
        };
        let replayed = with_events(&run.replay(workflow).await);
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
        forced,
        taken_over,
    } = reached;
    let counts = [next, later, queries, updates, cancels, forced, taken_over];
    assert!(counts.iter().all(|count| *count > 0), "{reached:?}");
}
