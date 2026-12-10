//! Tests for Workflow Stream calls. The mock server writes each completion into History, so a
//! replay Worker can replay the same run.

mod reads;

use crate::{
    StreamRuntimes, StreamSettings, Worker, WorkerConfig, WorkflowErrorType, init_replay_worker,
    internal_flags::CoreInternalFlags,
    replay::{HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder, default_act_sched},
    test_help::{
        MockPollCfg, MocksHolder, PollWFTRespExt, ResponseType, WorkerExt, build_mock_pollers,
        hist_to_poll_resp, mock_worker,
        stream_store::{MemoryStore, Op, Request},
        test_worker_cfg,
    },
    worker::{
        client::{
            LegacyQueryResult, MockWorkerClient, WorkflowTaskCompletion,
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
    iter,
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_common::protos::{
    TaskToken,
    constants::STREAM_APPEND_MARKER_NAME,
    coresdk::{
        ActivityTaskCompletion, FromJsonPayloadExt,
        activity_result::ActivityExecutionResult,
        activity_task::activity_task,
        external_data::{
            StreamAppendMarkerData, StreamAppendOffsets, StreamAppendResult, stream_append_result,
        },
        workflow_activation::{
            ResolveStreamAppend, ResolveStreamRead, StreamAppended, WorkflowActivation,
            remove_from_cache::EvictionReason, resolve_stream_append, resolve_stream_read,
            workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            ActivityCancellationType, AppendToStream, CompleteWorkflowExecution, QueryResult,
            QuerySuccess, ReadStream, RequestCancelActivity, ScheduleActivity,
            ScheduleLocalActivity, StartTimer, UpdateResponse, query_result, update_response,
            workflow_command::Variant as Command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        command::v1::command::Attributes,
        common::v1::Payload,
        enums::v1::{CommandType, EventType, WorkflowTaskFailedCause},
        failure::v1::Failure,
        history::v1::{
            History, HistoryEvent, MarkerRecordedEventAttributes,
            UpsertWorkflowSearchAttributesEventAttributes,
            WorkflowExecutionUpdateAcceptedEventAttributes,
            WorkflowExecutionUpdateCompletedEventAttributes, history_event,
        },
        query::v1::WorkflowQuery,
        update::v1::{Acceptance, Response as UpdateOutcome},
        workflowservice::v1::{
            GetWorkflowExecutionHistoryResponse, PollWorkflowTaskQueueResponse,
            RespondWorkflowTaskCompletedResponse,
        },
    },
};
use temporalio_streams::{
    StreamError, StreamRuntime, StreamStore,
    attempt::producer_key,
    proto::{
        CreateStreamRequest, Producer, WorkflowProducer, producer::Kind as ProducerKind,
        sdk::StreamRef,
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
        store.create_stream(&create, id).await.unwrap();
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
    cache: usize,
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
    /// History pages the client fetches, in order.
    pages: Vec<GetWorkflowExecutionHistoryResponse>,
    /// Number of History page fetches that fail, after `pages`.
    failed_fetches: usize,
    configure: Box<dyn FnOnce(&mut WorkerConfig)>,
    /// The generated input the run comes from, for the message of a failed task.
    label: String,
}

impl StartOpts {
    fn new(store: &Arc<MemoryStore>) -> Self {
        Self {
            responses: vec![ResponseType::AllHistory],
            tasks: None,
            during_report: None,
            store: store.clone(),
            runtimes: runtimes(store),
            cache: 1,
            served: Some(Box::new(|_, t| Some(next_task(t)))),
            eager: None,
            replay: false,
            chunking_off: false,
            fails: 0,
            on_fail: |_| {},
            legacy_queries: 0,
            pages: vec![],
            failed_fetches: 0,
            configure: Box::new(|_| {}),
            label: String::new(),
        }
    }
}

/// The task token of a query task that got an answer, with the message of a failed answer.
type Answer = (Vec<u8>, Option<String>);

struct Run {
    worker: Worker,
    store: Arc<MemoryStore>,
    sent: Arc<Mutex<Vec<WorkflowTaskCompletion>>>,
    /// Cause and message of each failed Workflow Task.
    failed: Arc<Mutex<Vec<(WorkflowTaskFailedCause, String)>>>,
    /// Task token of each answered query task, with the message of a failed answer.
    answers: Arc<Mutex<Vec<Answer>>>,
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
        cache,
        mut served,
        mut eager,
        replay,
        mut chunking_off,
        fails,
        on_fail,
        legacy_queries,
        pages,
        failed_fetches,
        configure,
        label,
    } = opts;
    let sent = Arc::new(Mutex::new(vec![]));
    let failed = Arc::new(Mutex::new(vec![]));
    let answers = Arc::new(Mutex::new(vec![]));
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
            answers,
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
        assert!(failed.len() <= fails, "A task failed: {failed:?} {label}");
    };
    let kept = answers.clone();
    let answer = move |token: &TaskToken, result: &LegacyQueryResult| {
        let failure = match result {
            LegacyQueryResult::Succeeded(_) => None,
            LegacyQueryResult::Failed(failed) => Some(
                failed
                    .failure
                    .as_ref()
                    .map_or_else(String::new, |f| f.message.clone()),
            ),
        };
        kept.lock().push((token.clone().into_inner(), failure));
    };
    let from_channel = tasks.is_some();
    let mut mock = match tasks {
        None => {
            let mut cfg = MockPollCfg::from_resps(t, responses);
            cfg.make_poll_stream_interminable = true;
            cfg.num_expected_completions = Some((0..).into());
            cfg.num_expected_fails = fails;
            cfg.num_expected_legacy_query_resps = legacy_queries;
            cfg.expect_legacy_query_matcher = Box::new(move |token, result| {
                answer(token, result);
                true
            });
            expect_pages(&mut cfg.mock_client, pages, failed_fetches);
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
                .returning(move |token, result| {
                    answer(&token, &result);
                    Ok(Default::default())
                });
            expect_pages(&mut client, pages, failed_fetches);
            MocksHolder::from_wft_stream(client, input)
        }
    };
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = cache;
        // A read that gets no answer ends at its read limit, so a short limit keeps tests fast.
        wc.stream_runtimes = runtimes.with_read_time(Duration::from_millis(250)).unwrap();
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
        answers,
        history,
        all_taken: all_taken.filter(|_| from_channel),
    }
}

/// The only page of a History with `events`.
fn page(events: &[HistoryEvent]) -> GetWorkflowExecutionHistoryResponse {
    GetWorkflowExecutionHistoryResponse {
        history: Some(History {
            events: events.to_vec(),
        }),
        ..Default::default()
    }
}

fn expect_pages(
    client: &mut MockWorkerClient,
    pages: Vec<GetWorkflowExecutionHistoryResponse>,
    failed_fetches: usize,
) {
    for page in pages {
        client
            .expect_get_workflow_execution_history()
            .times(1)
            .returning(move |_, _, _| Ok(page.clone()));
    }
    client
        .expect_get_workflow_execution_history()
        .times(failed_fetches)
        .returning(|_, _, _| Err(tonic::Status::not_found("The Workflow is gone")));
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

/// The query task the server hands out right before it schedules `task`, when the last event of
/// History is `last_event_id`.
fn query_before(
    task: &PollWorkflowTaskQueueResponse,
    last_event_id: i64,
) -> PollWorkflowTaskQueueResponse {
    let mut query = task.clone();
    query.task_token = rand::random::<[u8; 16]>().to_vec();
    query.started_event_id = 0;
    let history = query.history.as_mut().expect("The task has its History");
    history
        .events
        .retain(|event| event.event_id <= last_event_id);
    // The server sends the started event id of the last completed task.
    let completed = history
        .events
        .iter()
        .rposition(|event| event.event_type() == EventType::WorkflowTaskCompleted);
    let started = history.events[..completed.unwrap_or(0)]
        .iter()
        .rev()
        .find(|event| event.event_type() == EventType::WorkflowTaskStarted);
    query.previous_started_event_id = started.map_or(0, |event| event.event_id);
    query.query = Some(WorkflowQuery {
        query_type: "q".to_string(),
        ..Default::default()
    });
    query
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

/// Adds the marker with no results written when a Workflow Task completes at event `completed`
/// while an append is still in flight.
fn add_completion_marker(t: &mut TestHistoryBuilder, completed: i64) {
    add_stream_marker(t, completed, &StreamAppendMarkerData::default());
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
    // A replay decides some commands by the flags that the completion used, such as a patch's
    // search attribute. The flag that turns workflow task chunking off goes, so a History has
    // chunking on, also from a build with the Cargo feature, unless a test turns it off.
    let unchunked = CoreInternalFlags::DisableWorkflowTaskChunking as u32;
    let mut metadata = completion.sdk_metadata.clone();
    metadata.core_used_flags.retain(|flag| *flag != unchunked);
    let event = history.last_event().map(|event| event.attributes.as_mut());
    if let Some(Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(attrs))) =
        event
    {
        attrs.sdk_metadata = Some(metadata);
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
                    failure: marker.failure.clone(),
                    ..Default::default()
                });
            }
            Some(Attributes::StartTimerCommandAttributes(timer)) => {
                history.add_timer_started(timer.timer_id.clone());
            }
            Some(Attributes::UpsertWorkflowSearchAttributesCommandAttributes(upsert)) => {
                history.add(UpsertWorkflowSearchAttributesEventAttributes {
                    workflow_task_completed_event_id: completed,
                    search_attributes: upsert.search_attributes.clone(),
                });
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

/// The event id of the acceptance of Update `id` in an earlier completion.
fn accepted_event_id(history: &TestHistoryBuilder, id: &str) -> i64 {
    let events = history.get_full_history_info().unwrap().into_events();
    events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a))
                if a.protocol_instance_id == id =>
            {
                Some(event.event_id)
            }
            _ => None,
        })
        .expect("A completed Update was accepted")
}

/// Adds the event for Update message `id` of `completion` at the position of its command, as the
/// server does. `accepted` maps the protocol instance id of each Update the completion accepted to
/// its accepted event id. An Update an earlier completion accepted has its event in `history`.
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
            let accepted_id = accepted
                .get(&instance)
                .copied()
                .unwrap_or_else(|| accepted_event_id(history, &instance));
            history.add(WorkflowExecutionUpdateCompletedEventAttributes {
                meta: response.meta,
                accepted_event_id: accepted_id,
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

fn stream(id: &str) -> StreamRef {
    StreamRef {
        id: id.to_string(),
        store: STORE.to_string(),
    }
}

/// Returns the command for append `seq` to Stream `id` in [`STORE`], with a single Record whose
/// body is the seq.
fn append(seq: u32, id: &str) -> Command {
    AppendToStream {
        seq,
        stream: Some(stream(id)),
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

fn command_types(completion: &WorkflowTaskCompletion) -> Vec<CommandType> {
    completion
        .commands
        .iter()
        .map(|command| command.command_type())
        .collect()
}

/// The type of each command of `completion`, with the message of its failure, if any.
fn with_failures(completion: &WorkflowTaskCompletion) -> Vec<(CommandType, Option<String>)> {
    completion
        .commands
        .iter()
        .map(|command| {
            let failure = match command.attributes.as_ref() {
                Some(Attributes::FailWorkflowExecutionCommandAttributes(fail)) => {
                    fail.failure.as_ref().map(|failure| failure.message.clone())
                }
                _ => None,
            };
            (command.command_type(), failure)
        })
        .collect()
}

// The error is found at the marker, so the Workflow fails with Core's error alone. Lang's command
// that ends the Workflow came from the replayed task, which the server already has.
#[tokio::test]
async fn a_stream_marker_with_no_call_fails_the_workflow_with_one_command() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    let appends = vec![appended(1, "s", vec![7], 1)];
    add_stream_marker(&mut t, completed, &StreamAppendMarkerData { appends });
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    opts.configure = Box::new(|wc| {
        wc.workflow_failure_errors = HashSet::from([WorkflowErrorType::Nondeterminism]);
    });
    let run = start(t, opts);
    assert_eq!(run.drive(|_| vec![complete()]).await.len(), 1);
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent: Vec<_> = run.sent().iter().map(with_failures).collect();
    let [completion] = &sent[..] else {
        panic!("One completion: {sent:?}");
    };
    let [(CommandType::FailWorkflowExecution, Some(message))] = &completion[..] else {
        panic!("One fail command: {completion:?}");
    };
    assert!(message.contains("Nondeterminism"), "{message}");
    assert_eq!(store.requests(), []);
}

/// Registers the test's Store under the empty name, next to a runtime on another Store.
fn the_store_under_the_empty_name(wc: &mut WorkerConfig) {
    let runtime = wc.stream_runtimes.get(STORE).unwrap().clone();
    let other = StreamRuntime::new(Arc::new(MemoryStore::default()), StoreLimits::default());
    let runtimes = StreamRuntimes::new([
        (String::new(), runtime),
        ("other".to_string(), Arc::new(other)),
    ])
    .unwrap();
    let mut runtimes = runtimes
        .with_settings(wc.stream_runtimes.settings(STORE))
        .unwrap();
    if let Some(time) = wc.stream_runtimes.read_time() {
        runtimes = runtimes.with_read_time(time).unwrap();
    }
    wc.stream_runtimes = runtimes;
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

// A Store outage that is pending at the heartbeat doesn't fail a completion that ends the
// Workflow, because the last command drops the calls in the outage. The first Workflow Task
// completed while appends 1 and 2 ran, and a Signal starts the second.
#[tokio::test]
async fn an_outage_at_the_heartbeat_fails_no_completion_that_ends_the_workflow() {
    let store = store(&["running"]).await;
    let error = StreamError::store_unavailable("The Store is down");
    store.fail(Op::Append, error, usize::MAX);
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    // The task timeout is so short that the heartbeat is due as soon as its timer is armed.
    let mut t = history(Duration::from_millis(1));
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    add_completion_marker(&mut t, completed);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let run = start(t, opts);
    // Append 2 waits for append 1 to the same Stream.
    let workflow: Workflow = |activation| match activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "running"), append(2, "running")],
        _ => vec![
            append(3, "before_terminal"),
            complete(),
            append(4, "after_terminal"),
        ],
    };
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, workflow).await;
    let signaled = run.worker.poll_workflow_activation().await.unwrap();
    // Append 1 is retried only after the first retry backoff, which is far longer than the task
    // timeout, so once the Store has its second request the heartbeat is pending.
    store.wait_until(|store| store.requests().len() >= 2).await;
    respond(&run.worker, &signaled, workflow).await;
    assert_eq!(run.drive(|_| vec![]).await, Vec::<Vec<Job>>::new());
    run.worker.drain_pollers_and_shutdown_ref().await;

    let sent = run.sent();
    assert_eq!(sent.len(), 1);
    let types = command_types(&sent[0]);
    assert_eq!(types, [CommandType::CompleteWorkflowExecution]);
    assert!(!sent[0].force_create_new_workflow_task);
    assert_eq!(calls_at(&store), ["running"]);
    let requests = store.requests().len();
    let jobs = |activation: &WorkflowActivation| -> Vec<Job> {
        let jobs = activation.jobs.iter();
        jobs.map(|job| job.variant.clone().unwrap()).collect()
    };
    assert_eq!(run.replay(workflow).await, [jobs(&init), jobs(&signaled)]);
    assert_eq!(store.requests().len(), requests);
}

/// Returns the sorted, deduplicated ids of the Streams the Store has received requests for.
fn calls_at(store: &MemoryStore) -> Vec<String> {
    let mut calls: Vec<String> = store
        .requests()
        .into_iter()
        .filter_map(|request| match request {
            Request::Append(append, _) => Some(append.stream_id),
            Request::Read(_) => None,
        })
        .collect();
    calls.sort();
    calls.dedup();
    calls
}

/// Sets the read time of `wc`, or clears it so the default applies.
fn set_read_time(wc: &mut WorkerConfig, time: Option<Duration>) {
    let runtimes = wc.stream_runtimes.clone();
    wc.stream_runtimes = match time {
        Some(time) => runtimes.with_read_time(time).unwrap(),
        None => runtimes.without_read_time(),
    };
}

/// Changes the Stream settings of `wc`, keeping the others.
fn change_settings(wc: &mut WorkerConfig, change: impl FnOnce(&mut StreamSettings)) {
    let mut settings = wc.stream_runtimes.settings(STORE);
    change(&mut settings);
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

/// Keeps an append parked on a Store hold from timing out as an unanswered try.
fn long_try_deadline(wc: &mut WorkerConfig) {
    let settings = StreamSettings {
        try_deadline: Duration::from_secs(600),
        ..Default::default()
    };
    wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings).unwrap();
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
    opts.configure = Box::new(|wc| {
        let settings = StreamSettings {
            retry_initial_interval: Duration::from_millis(10),
            retry_max_interval: Duration::from_millis(20),
            try_deadline: Duration::from_millis(50),
            ..Default::default()
        };
        wc.stream_runtimes = wc.stream_runtimes.clone().with_settings(settings).unwrap();
    });
    let run = start(history(Duration::from_millis(200)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &init, |_| vec![append(1, "c"), append(2, "a")]).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&resolved, 1), "{resolved:?}");
    // After this wait the Store has 1 request of append 1 and 4 of append 2. Three tries of append
    // 2 took their full 50 ms deadline, with waits of at least 8, 16 and 16 ms after them, so more
    // than 160 ms have passed, and the heartbeat of the 200 ms Workflow Task is due.
    store.wait_until(|store| store.requests().len() >= 5).await;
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
    opts.configure = Box::new(long_try_deadline);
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

#[tokio::test]
async fn a_panicked_waiting_read_fails_its_task_at_the_read_limit() {
    let store = store(&["s"]).await;
    store.panic_once(Op::Read);
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = Box::new(|wc| {
        set_read_time(wc, Some(Duration::from_millis(200)));
    });
    // The task heartbeat is due long after the read limit.
    let run = start(history(Duration::from_secs(60)), opts);
    let drive = run.drive(|activation| {
        assert!(matches!(
            activation.jobs[0].variant,
            Some(Job::InitializeWorkflow(_))
        ));
        vec![
            ReadStream {
                seq: 1,
                stream: Some(stream("s")),
                wait: Some(Duration::from_secs(30).try_into().unwrap()),
                ..Default::default()
            }
            .into(),
        ]
    });
    tokio::time::timeout(Duration::from_secs(10), drive)
        .await
        .expect("The read limit did not fail the task");
    assert_eq!(
        run.failed.lock()[0],
        (
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            "StreamStoreUnavailable: A Stream Store task ended without a result".to_string(),
        )
    );
    assert!(run.sent().is_empty());
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A read whose Store task ended with no result fails its Workflow Task at the read limit, also
// while lang works on an activation. The cut of the reads then waits for that activation, and a
// read with no result must not turn into a page with no Record. Append 1 is in an outage the whole
// time, and its tries tell the test when the read limit is past.
#[tokio::test]
async fn a_panicked_waiting_read_fails_its_task_at_the_read_limit_while_lang_holds_an_activation() {
    let store = store(&["s"]).await;
    store.panic_once(Op::Read);
    let down = StreamError::store_unavailable("The Store is down");
    store.fail(Op::Append, down, usize::MAX);
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = Box::new(|wc| {
        fast_tries(wc);
        set_read_time(wc, Some(Duration::from_millis(200)));
    });
    let run = start(history(Duration::from_secs(60)), opts);
    let worker = &run.worker;
    let init = worker.poll_workflow_activation().await.unwrap();
    let read = ReadStream {
        seq: 1,
        stream: Some(stream("s")),
        wait: Some(Duration::from_secs(30).try_into().unwrap()),
        ..Default::default()
    };
    respond(worker, &init, |_| {
        vec![read.into(), local_activity(1), append(1, "s")]
    })
    .await;
    let local = worker.poll_activity_task().await.unwrap();
    let finished = ActivityTaskCompletion {
        task_token: local.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    worker.complete_activity_task(finished).await.unwrap();
    // Lang holds the activation of the Local Activity's result past the read limit, which comes
    // 200 ms after the calls start. Append 1 waits at least 8 ms before its second try and 16 ms
    // before each later one, so its 15th try comes after the limit.
    let out = worker.poll_workflow_activation().await.unwrap();
    assert!(
        matches!(out.jobs[0].variant, Some(Job::ResolveActivity(_))),
        "{out:?}"
    );
    store.wait_until(|store| store.appends().len() >= 15).await;
    let completion = WorkflowActivationCompletion::from_cmds(out.run_id.clone(), vec![]);
    let _ = worker.complete_workflow_activation(completion).await;
    let drive = run.drive(|_| vec![]);
    tokio::time::timeout(Duration::from_secs(10), drive)
        .await
        .expect("The read limit did not fail the task");
    assert_eq!(
        run.failed.lock()[0],
        (
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            "StreamStoreUnavailable: A Stream Store task ended without a result".to_string(),
        )
    );
    assert!(run.sent().is_empty());
    run.worker.drain_pollers_and_shutdown_ref().await;
}

#[tokio::test]
async fn a_terminal_command_drops_a_panicked_read() {
    let store = store(&["s"]).await;
    store.panic_once(Op::Read);
    store.hold(Op::Append);
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let drive = run.drive(|activation| match activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![
            ReadStream {
                seq: 1,
                stream: Some(stream("s")),
                wait: Some(Duration::from_secs(30).try_into().unwrap()),
                ..Default::default()
            }
            .into(),
            append(1, "s"),
        ],
        Some(Job::ResolveStreamAppend(_)) => vec![complete()],
        ref job => panic!("Unexpected activation {job:?}"),
    });
    let release = async {
        store.wait_until(|store| !store.reads().is_empty()).await;
        store.release();
    };
    let (jobs, ()) = tokio::join!(drive, release);
    assert_eq!(jobs.len(), 2);
    assert!(run.failed.lock().is_empty());
    assert!(command_types(&run.sent()[0]).contains(&CommandType::CompleteWorkflowExecution));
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
    let t = history(Duration::from_millis(200));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    tasks.send(task_of(&t)).unwrap();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.legacy_queries = 1;
    opts.configure = Box::new(long_try_deadline);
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
    add_completion_marker(&mut t, completed);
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
    // The append writes as attempt 1 of the first task, whose started event is the one before
    // its completion.
    let (_, started_event_id, attempt) = writer(records[0].producer.clone());
    assert_eq!((started_event_id, attempt), (completed - 1, 1));
    assert_eq!(store.requests().len(), 1);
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
    assert_eq!(marker, StreamAppendMarkerData::default());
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

/// What Workflow code does with the Update of the Workflow Task that a new Worker receives for a
/// run whose append is still waiting for its result.
#[derive(Clone, Copy, Debug)]
enum TakenOverAt {
    AnAcceptedUpdate,
    ARejectedUpdate,
}

// The first Worker completes Workflow Task 1 at its heartbeat with the append still in flight. The
// Store then writes the append, but that Worker goes away before History has the result. The new
// Worker receives a Workflow Task with only an Update, which starts no Store call until Workflow
// code accepts the Update. Only a resend with the same Producer and request id keeps the Store
// from writing the append twice.
#[rstest::rstest]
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
    opts.configure = Box::new(long_try_deadline);
    let (held, kept) = (store.clone(), handover.clone());
    // The server holds Workflow Task 2 back for the new Worker.
    opts.eager = Some(Box::new(move |_, t| {
        t.add_workflow_task_scheduled_and_started();
        held.release();
        kept.notify_one();
        None
    }));
    let run = start(history(Duration::from_millis(200)), opts);
    let run_id = run.history.lock().get_orig_run_id().to_string();
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::DoUpdate(_)) => {
            let response = match at {
                TakenOverAt::AnAcceptedUpdate => update_response::Response::Accepted(()),
                TakenOverAt::ARejectedUpdate => {
                    update_response::Response::Rejected(Default::default())
                }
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
    task.add_update_request("u", history.current_event_id() - 1);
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
        add_completion_marker(&mut other, completed);
        other.add_workflow_task_scheduled_and_started();
    }
    other.add_workflow_task_completed();
    // The other Worker delivers the result in the first activation of Workflow Task 2, or in the
    // second activation of the retried task 1.
    let appends = vec![appended(1, "s", vec![7], u64::from(retried))];
    let completed = other.current_event_id();
    add_stream_marker(&mut other, completed, &StreamAppendMarkerData { appends });
    other.add_we_signaled("done", vec![]);
    let next = next_task(&mut other);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s")],
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::SignalWorkflow(_)) => vec![complete()],
        _ => vec![],
    };
    let mut opts = StartOpts::new(&store);
    opts.configure = Box::new(long_try_deadline);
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

// A new Worker receives a Workflow Task with only an Update while appends 1 to 3 are still waiting,
// since their results aren't in History. Workflow code accepts the Update and sends append 4 to
// the same Stream in that completion. The Store must receive all four in command order.
#[tokio::test]
async fn a_new_worker_starts_the_waiting_appends_in_order_before_a_new_one() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    add_completion_marker(&mut t, completed);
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
        add_completion_marker(&mut t, task_1);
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
            add_stream_marker(&mut t, completed, &StreamAppendMarkerData { appends });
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
    let (mut appends, mut reads, mut locals, mut timers, mut activities) = (0, 0, 0, 0, 0);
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
                    // A read from the start of a Stream. Some of these reads wait for a Record
                    // if the Stream has none.
                    5..=6 => {
                        reads += 1;
                        let wait = rng.random_bool(0.5).then(|| Duration::from_secs(60));
                        let read = ReadStream {
                            seq: reads,
                            stream: Some(stream(&id)),
                            wait: wait.map(|wait| wait.try_into().unwrap()),
                            max_records: 2,
                            ..Default::default()
                        };
                        commands.push(read.into());
                    }
                    7..=9 => {
                        locals += 1;
                        commands.push(local_activity(locals));
                    }
                    10 => {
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

/// Summarizes a job as `append 3`, `append 3 failed`, `read 2 failed`, `local 2`, `activity 1
/// cancelled`, or its variant name. A page has its Record count and last Record offset, as in
/// `read 2 1 [5]`.
fn summary(job: &Job) -> String {
    match job {
        Job::ResolveStreamRead(ResolveStreamRead {
            seq,
            status: Some(resolve_stream_read::Status::Page(page)),
        }) => {
            let offset = page.records.last().map_or(&[][..], |r| r.offset.as_slice());
            format!("read {seq} {} {offset:?}", page.records.len())
        }
        Job::ResolveStreamRead(read) => format!("read {} failed", read.seq),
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
    /// The pages of reads with Records, and those with none.
    pages: usize,
    empty_pages: usize,
    /// The pages of reads that don't wait, of a Stream that had a Record.
    no_wait_pages: usize,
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
        let mut run = start(history(Duration::from_millis(40)), opts(!chunking));
        let mut locals_rng = StdRng::seed_from_u64(seed + 1);
        let (mut earlier, mut progress, mut made) = (None, Progress::default(), HashMap::new());
        // For each read that doesn't wait, true if its Stream had a Record when the first run sent
        // it.
        let mut had_records = HashMap::new();
        let live = loop {
            let mut number = 0;
            let workflow = |activation: &WorkflowActivation| {
                // Answer some waiting calls, and hold back some of this activation's calls.
                for id in ids.iter().filter(|_| rng.random_bool(0.5)) {
                    store.release_stream(id);
                }
                let commands = scripted(&script, &mut progress, earlier.as_mut(), activation);
                for command in &commands {
                    let (call, stream) = match command {
                        Command::AppendToStream(append) => {
                            (format!("append {}", append.seq), &append.stream)
                        }
                        Command::ReadStream(read) => {
                            if read.wait.is_none() {
                                let id = &read.stream.as_ref().unwrap().id;
                                let had = !store.records(id).is_empty();
                                had_records.entry(read.seq).or_insert(had);
                            }
                            (format!("read {}", read.seq), &read.stream)
                        }
                        _ => continue,
                    };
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

        // Core never ends a read that has no wait with an empty page of its own. So if the
        // Stream had a Record, such a read gets a page with a Record, or a failure.
        let results = live.iter().flatten().filter_map(|job| match job {
            Job::ResolveStreamRead(read) => Some(read),
            _ => None,
        });
        for read in results.filter(|read| had_records.get(&read.seq) == Some(&true)) {
            if let Some(resolve_stream_read::Status::Page(page)) = &read.status {
                assert!(!page.records.is_empty(), "seed {seed}: {read:?}");
                reached.no_wait_pages += 1;
            }
        }
        for (at, jobs) in live.iter().enumerate() {
            let summaries: Vec<String> = jobs.iter().map(summary).collect();
            for done in summaries
                .iter()
                .filter_map(|s| made.get(&s.split(' ').take(2).collect::<Vec<_>>().join(" ")))
            {
                match at == done + 1 {
                    true => reached.next += 1,
                    false => reached.later += 1,
                }
            }
            for summary in summaries.iter().filter(|s| s.starts_with("read")) {
                match summary.split(' ').nth(2) {
                    Some("0") => reached.empty_pages += 1,
                    Some("failed") => {}
                    _ => reached.pages += 1,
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
        pages,
        empty_pages,
        no_wait_pages,
    } = reached;
    let counts = [
        next,
        later,
        queries,
        updates,
        cancels,
        forced,
        taken_over,
        pages,
        empty_pages,
        no_wait_pages,
    ];
    assert!(counts.iter().all(|count| *count > 0), "{reached:?}");
}
