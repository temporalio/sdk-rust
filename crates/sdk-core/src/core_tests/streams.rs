//! Tests of the Stream calls of Workflow code. The tests run a Worker on a mock server, which
//! writes the History of each completion, so a replay Worker can replay the same run.

mod reads;

use self::AtTheEnd::{Answered, Runs, Taken, Waits, WithTheCommand};
use crate::{
    StreamRuntimes, StreamSettings, Worker, WorkerConfig, WorkflowErrorType, init_replay_worker,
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
            LegacyQueryResult, MockWorkerClient, WorkflowTaskCompletion, mocks::mock_worker_client,
        },
        streams::marker_details,
    },
};
use futures_util::{StreamExt, stream};
use parking_lot::Mutex;
use prost::Message;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::{HashMap, HashSet},
    iter,
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_common::{
    protos::{
        TaskToken,
        constants::{STREAM_APPEND_MARKER_NAME, STREAM_READ_MARKER_NAME},
        coresdk::{
            ActivityTaskCompletion, FromJsonPayloadExt,
            activity_result::ActivityExecutionResult,
            activity_task::activity_task,
            external_data::{
                StreamAppendMarkerData, StreamAppendOffsets, StreamAppendOrigin,
                StreamAppendResult, stream_append_result,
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
    },
    worker::WorkerTaskTypes,
};
use temporalio_streams::{
    StreamError, StreamRuntime, StreamStore,
    attempt::producer_key,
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

fn stream(id: &str) -> StreamRef {
    StreamRef {
        id: id.to_string(),
        store: STORE.to_string(),
    }
}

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
    StreamRuntimes::new([(STORE.to_string(), Arc::new(runtime))])
}

/// Returns a runtime on a new Store for each name of `stores`. Each name gets its own runtime, so
/// the config passes the check that refuses one runtime under two names.
fn runtimes_of(stores: &[&str]) -> StreamRuntimes {
    StreamRuntimes::new(stores.iter().map(|name| {
        let runtime = StreamRuntime::new(Arc::new(MemoryStore::default()), StoreLimits::default());
        (name.to_string(), Arc::new(runtime))
    }))
}

/// Prints the seed of a generated test if the test panics while this lives. A panic on a thread of
/// Core reaches the test with no seed in its message.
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

/// The Workflow Task that the mock server gives after completion `number`, if any.
type NextTask =
    Box<dyn FnMut(usize, &mut TestHistoryBuilder) -> Option<PollWorkflowTaskQueueResponse> + Send>;

/// The Workflow Task that the mock server gives in its answer to a completion, if any.
type Eager = Box<
    dyn FnMut(
            &WorkflowTaskCompletion,
            &mut TestHistoryBuilder,
        ) -> Option<PollWorkflowTaskQueueResponse>
        + Send,
>;

struct StartOpts {
    /// The Workflow Tasks of the History that the poller gives.
    responses: Vec<ResponseType>,
    /// When set, the poller gives the Workflow Tasks that the test sends here instead of
    /// `responses`, as soon as they arrive. Core can then get a task while an activation is
    /// outstanding.
    tasks: Option<UnboundedReceiver<PollWorkflowTaskQueueResponse>>,
    /// While the mock server answers completion `number`, it sends the Workflow Task that this
    /// returns to `tasks` and closes `tasks`. It answers once Core took that task.
    during_report: Option<(UnboundedSender<PollWorkflowTaskQueueResponse>, NextTask)>,
    store: Arc<MemoryStore>,
    cache: usize,
    /// When a completion asks for a new Workflow Task, the mock server answers with that task.
    served: Option<NextTask>,
    /// When set, the mock server answers each completion with the Workflow Task that this
    /// returns, in place of `served`.
    eager: Option<Eager>,
    /// Runs a replay Worker on the History.
    replay: bool,
    /// The mock server writes the flag that turns chunking off in the first completion, as Core
    /// does in a run with chunking off.
    chunking_off: bool,
    /// The number of Workflow Task failures that the test expects.
    fails: usize,
    /// The query tasks that the server gets an answer for.
    queries: usize,
    /// The pages of History that the client fetches, in order.
    pages: Vec<GetWorkflowExecutionHistoryResponse>,
    /// The fetches of a page of History that fail, after `pages`.
    failed_fetches: usize,
    configure: Box<dyn FnOnce(&mut WorkerConfig)>,
    /// The generated input that the run comes from, for the message of a failed task.
    label: String,
}

impl StartOpts {
    fn new(store: &Arc<MemoryStore>) -> Self {
        Self {
            responses: vec![ResponseType::AllHistory],
            tasks: None,
            during_report: None,
            store: store.clone(),
            cache: 1,
            served: Some(Box::new(|_, t| Some(next_task(t)))),
            eager: None,
            replay: false,
            chunking_off: false,
            fails: 0,
            queries: 0,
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
    /// The cause and the message of each failed Workflow Task.
    failed: Arc<Mutex<Vec<(WorkflowTaskFailedCause, String)>>>,
    answers: Arc<Mutex<Vec<Answer>>>,
    /// The History that the completions wrote.
    history: Arc<Mutex<TestHistoryBuilder>>,
    /// Resolves once Core has taken each Workflow Task of `StartOpts::tasks`, after the test
    /// dropped its sender.
    all_taken: Option<oneshot::Receiver<()>>,
}

fn start(t: TestHistoryBuilder, opts: StartOpts) -> Run {
    let StartOpts {
        responses,
        tasks,
        during_report,
        store,
        cache,
        mut served,
        mut eager,
        replay,
        mut chunking_off,
        fails,
        queries,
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
        config.stream_runtimes = runtimes(&store);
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
            let core: Vec<_> = CoreInternalFlags::all_except_too_high()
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
            // Core takes the Workflow Task on its own thread while this thread waits.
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
    let kept = failed.clone();
    let fail = move |cause: &WorkflowTaskFailedCause, failure: &Option<Failure>| {
        let message = failure.as_ref().map(|f| f.message.clone());
        let mut failed = kept.lock();
        failed.push((*cause, message.unwrap_or_default()));
        assert!(failed.len() <= fails, "A task failed: {failed:?} {label}");
    };
    let kept = answers.clone();
    let answer = move |token: &TaskToken, result: &LegacyQueryResult| {
        let failure = match result {
            LegacyQueryResult::Succeeded(_) => None,
            LegacyQueryResult::Failed(failed) => {
                Some((failed.failure.as_ref()).map_or_else(String::new, |f| f.message.clone()))
            }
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
            cfg.num_expected_legacy_query_resps = queries;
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
            (client.expect_complete_workflow_task())
                .returning(move |completion, _| complete(&completion));
            (client.expect_fail_workflow_task()).times(fails).returning(
                move |_, cause, failure| {
                    fail(&cause, &failure);
                    Ok(Default::default())
                },
            );
            (client.expect_respond_legacy_query())
                .times(queries)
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
        wc.stream_runtimes = runtimes(&store);
        // A read that gets no answer ends at its read limit, so a short limit keeps tests fast.
        wc.stream_runtimes.settings.read_time = Some(Duration::from_millis(250));
        if from_channel {
            // With one History fetch at a time, Core polls for the next Workflow Task of the
            // channel only after it processed the last one.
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

/// Returns the one page of a History with `events`.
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
        (client.expect_get_workflow_execution_history())
            .times(1)
            .returning(move |_, _, _| Ok(page.clone()));
    }
    (client.expect_get_workflow_execution_history())
        .times(failed_fetches)
        .returning(|_, _, _| Err(tonic::Status::not_found("The Workflow is gone")));
}

/// Adds the next Workflow Task to `t`, and returns it with the whole History.
fn next_task(t: &mut TestHistoryBuilder) -> PollWorkflowTaskQueueResponse {
    t.add_workflow_task_scheduled_and_started();
    task_of(t)
}

/// Returns the Workflow Task at the end of `t`, with the whole History.
fn task_of(t: &TestHistoryBuilder) -> PollWorkflowTaskQueueResponse {
    let mut task = hist_to_poll_resp(t, "fake_wf_id", ResponseType::AllHistory).resp;
    task.attempt = 1;
    task
}

/// Returns the query task that the server gave out directly before it scheduled `task`, when the
/// last event of History was `last_event_id`.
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
    // The server gives the started event of the last completed task.
    let completed = (history.events.iter())
        .rposition(|event| event.event_type() == EventType::WorkflowTaskCompleted);
    let started = (history.events[..completed.unwrap_or(0)].iter().rev())
        .find(|event| event.event_type() == EventType::WorkflowTaskStarted);
    query.previous_started_event_id = started.map_or(0, |event| event.event_id);
    query.query = Some(WorkflowQuery {
        query_type: "q".to_string(),
        ..Default::default()
    });
    query
}

/// Answers the query of `activation`, if that's its first job.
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

/// Adds a Stream marker with `data` to `t`, as a command of the completion `completed`.
fn add_stream_marker(t: &mut TestHistoryBuilder, completed: i64, data: &StreamAppendMarkerData) {
    t.add(MarkerRecordedEventAttributes {
        marker_name: STREAM_APPEND_MARKER_NAME.to_string(),
        details: marker_details(data).unwrap(),
        workflow_task_completed_event_id: completed,
        ..Default::default()
    });
}

/// Adds the marker that Core writes in the completion `completed` of the first Workflow Task,
/// while an append still runs.
fn add_origin_marker(t: &mut TestHistoryBuilder, completed: i64) {
    let origin = StreamAppendOrigin {
        workflow_task_id: 0,
        started_event_id: completed - 1,
        attempt: 1,
        started_time: Some(t.wft_start_time()),
    };
    let data = StreamAppendMarkerData {
        pending_origin: Some(origin),
        appends: vec![],
    };
    add_stream_marker(t, completed, &data);
}

/// Returns the result of append `seq` to the Stream `id` with one Record at `offset`, as a marker
/// records it at `activation`.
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
        before_local_activity: None,
        result: Some(stream_append_result::Result::Appended(offsets)),
    }
}

/// Adds the events of a completion that the server took to `history`.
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
            Some(Attributes::CancelWorkflowExecutionCommandAttributes(_)) => {
                history.add_cancelled();
            }
            Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(_)) => {
                history.add_continued_as_new();
            }
            Some(Attributes::ProtocolMessageCommandAttributes(message)) => {
                write_update(history, completion, &message.message_id, &mut accepted);
            }
            other => panic!("The mock server can't write {other:?}"),
        }
    }
}

/// Returns the event id of the acceptance of Update `id` in an earlier completion.
fn accepted_event_id(history: &TestHistoryBuilder, id: &str) -> i64 {
    let events = history.get_full_history_info().unwrap().into_events();
    (events.iter())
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

/// Adds the event of the Update message `id` of `completion`, at the place of its command, as the
/// server does. `accepted` has the event id of each Update that the completion accepted. An Update
/// that an earlier completion accepted has its event in `history`.
fn write_update(
    history: &mut TestHistoryBuilder,
    completion: &WorkflowTaskCompletion,
    id: &str,
    accepted: &mut HashMap<String, i64>,
) {
    let message = (completion.messages.iter())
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
            let accepted_id = (accepted.get(&instance).copied())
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

/// Completes each activation of `worker` with the commands of `workflow` until the run is
/// evicted, and returns the jobs of each activation with the reason of the eviction.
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

    /// Replays the History that the completions wrote on a replay Worker with the same Store, and
    /// returns the jobs of each activation. The replay must reach the end of that History.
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

/// Returns the job that gives Workflow code the result of append `seq`, one Record at `offset`.
fn resolved(seq: u32, offset: Vec<u8>) -> Job {
    Job::ResolveStreamAppend(ResolveStreamAppend {
        seq,
        status: Some(resolve_stream_append::Status::Appended(StreamAppended {
            first_offset: offset.clone(),
            last_offset: offset,
        })),
    })
}

/// Returns the data of each Stream marker of `completion`, in order.
fn markers(completion: &WorkflowTaskCompletion) -> Vec<StreamAppendMarkerData> {
    (completion.commands.iter())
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

/// Returns the seq and the activation index of each result of each Stream marker of `completion`.
fn entries(completion: &WorkflowTaskCompletion) -> Vec<Vec<(u32, u64)>> {
    let entries = |marker: &StreamAppendMarkerData| {
        (marker.appends.iter())
            .map(|entry| (entry.seq, entry.activation_index))
            .collect()
    };
    markers(completion).iter().map(entries).collect()
}

/// Returns the seq of each result of each Stream marker of `completion`, with the Local Activity
/// result that it goes right before.
fn places(completion: &WorkflowTaskCompletion) -> Vec<Vec<(u32, Option<u32>)>> {
    let places = |marker: &StreamAppendMarkerData| {
        (marker.appends.iter())
            .map(|entry| (entry.seq, entry.before_local_activity))
            .collect()
    };
    markers(completion).iter().map(places).collect()
}

fn command_types(completion: &WorkflowTaskCompletion) -> Vec<CommandType> {
    (completion.commands.iter())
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
    let bodies: Vec<&[u8]> = (records.iter())
        .map(|record| &record.body.as_ref().unwrap().data[..])
        .collect();
    assert_eq!(bodies, [[1]]);
    let offset = records[0].offset.clone();
    assert_eq!(live[1], [resolved(1, offset.clone())]);
    // The marker of the activation with the result goes before the commands of that activation.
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

/// Returns the type of each command of `completion`, with the message of its failure if any.
fn with_failures(completion: &WorkflowTaskCompletion) -> Vec<(CommandType, Option<String>)> {
    (completion.commands.iter())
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

// Core finds the error at the marker, so the Workflow fails with Core's error alone. Lang's
// command that ends the Workflow came from the replayed task, and the server has that task.
#[tokio::test]
async fn a_stream_marker_with_no_call_fails_the_workflow_with_one_command() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    let appends = vec![appended(1, "s", vec![7], 1)];
    add_stream_marker(
        &mut t,
        completed,
        &StreamAppendMarkerData {
            appends,
            ..Default::default()
        },
    );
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
    let error = "History has a result of Stream append 1 that Workflow code never issued";
    assert!(message.contains(error), "{message}");
    assert_eq!(store.requests(), []);
}

/// Puts the runtime of the test's Store under the empty name, next to a runtime on another Store.
fn the_store_under_the_empty_name(wc: &mut WorkerConfig) {
    let runtime = wc.stream_runtimes.get(STORE).unwrap().clone();
    let other = StreamRuntime::new(Arc::new(MemoryStore::default()), StoreLimits::default());
    wc.stream_runtimes = StreamRuntimes::new([
        (String::new(), runtime),
        ("other".to_string(), Arc::new(other)),
    ]);
}

fn start_worker(config: WorkerConfig, replay: bool) -> Result<(), String> {
    let started = if replay {
        let histories = stream::empty::<HistoryForReplay>();
        init_replay_worker(ReplayWorkerInput::new(config, histories)).map(drop)
    } else {
        let client = Arc::new(mock_worker_client());
        Worker::new(config, None, client, None, None, None).map(drop)
    };
    started.map_err(|error| error.to_string())
}

// The settings are public fields, so a test can change them after the builder checked them. Each
// kind of Worker checks them again when it starts, so no call runs with a value out of bounds.
#[rstest::rstest]
#[case::worker(false)]
#[case::replay_worker(true)]
#[tokio::test]
async fn stream_settings_out_of_bounds_fail_the_start_of_a_worker(#[case] replay: bool) {
    let mut config = test_worker_cfg().build().unwrap();
    config.stream_runtimes.settings.try_deadline = Duration::ZERO;
    assert_eq!(
        start_worker(config, replay),
        Err("The Stream setting `try_deadline` must be more than 0".to_string())
    );
}

#[rstest::rstest]
#[case::worker(false)]
#[case::replay_worker(true)]
#[tokio::test]
async fn a_store_name_over_4096_bytes_fails_the_start_of_a_worker(#[case] replay: bool) {
    let with_store = |name: &str| {
        let mut config = test_worker_cfg().build().unwrap();
        config.stream_runtimes = runtimes_of(&[STORE, name]);
        config
    };
    assert_eq!(start_worker(with_store(&"x".repeat(4096)), replay), Ok(()));
    assert_eq!(
        start_worker(with_store(&"x".repeat(4097)), replay),
        Err("The Store name of a Stream runtime has 4097 bytes, more than 4096".to_string())
    );
}

#[test]
fn a_store_name_over_4096_bytes_fails_the_build_of_a_worker_config() {
    let build = |name: &str| {
        let config = test_worker_cfg().stream_runtimes(runtimes_of(&[name]));
        config.build().map(drop)
    };
    assert_eq!(build(&"x".repeat(4096)), Ok(()));
    assert_eq!(
        build(&"x".repeat(4097)),
        Err("The Store name of a Stream runtime has 4097 bytes, more than 4096".to_string())
    );
}

/// Returns three runtimes, under `mem`, `other` and the empty name. If `shared`, the empty name
/// gets the runtime of `mem`, which the check must refuse.
fn runtimes_with_a_default(shared: bool) -> StreamRuntimes {
    let runtime = || {
        let store = Arc::new(MemoryStore::default());
        Arc::new(StreamRuntime::new(store, StoreLimits::default()))
    };
    let mem = runtime();
    let default = if shared { mem.clone() } else { runtime() };
    StreamRuntimes::new([
        (STORE.to_string(), mem),
        ("other".to_string(), runtime()),
        (String::new(), default),
    ])
}

const ONE_RUNTIME_UNDER_TWO_NAMES: &str = "The Stream runtime for Store `mem` is also registered \
                                           under the empty name. Register each runtime under one \
                                           name.";

// `stream_runtimes` is a public field, so a caller can replace it after the builder checked it.
// Each kind of Worker checks it again when it starts.
#[rstest::rstest]
#[case::worker(false)]
#[case::replay_worker(true)]
#[tokio::test]
async fn one_runtime_under_two_names_fails_the_start_of_a_worker(#[case] replay: bool) {
    let with_runtimes = |shared: bool| {
        let mut config = test_worker_cfg().build().unwrap();
        config.stream_runtimes = runtimes_with_a_default(shared);
        config
    };
    assert_eq!(start_worker(with_runtimes(false), replay), Ok(()));
    assert_eq!(
        start_worker(with_runtimes(true), replay),
        Err(ONE_RUNTIME_UNDER_TWO_NAMES.to_string())
    );
}

#[test]
fn one_runtime_under_two_names_fails_the_build_of_a_worker_config() {
    let build = |shared: bool| {
        let config = test_worker_cfg().stream_runtimes(runtimes_with_a_default(shared));
        config.build().map(drop)
    };
    assert_eq!(build(false), Ok(()));
    assert_eq!(build(true), Err(ONE_RUNTIME_UNDER_TWO_NAMES.to_string()));
}

/// The state of a call when Workflow code sends its last command.
#[derive(Clone, Copy, Debug, PartialEq)]
enum AtTheEnd {
    /// An activation took the result.
    Taken,
    /// The Store answered while the last activation was outstanding, so no activation got the
    /// result.
    Answered,
    /// The Store has the request, and hasn't answered.
    Runs,
    /// The append waits behind a running append to the same Stream.
    Waits,
    /// The call is in the completion that has the last command.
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

/// A Workflow that ends in Workflow Task 2 while it has Stream calls with no result. A Signal
/// starts task 2. Task 1 completed while its appends still ran, so they run again in task 2.
#[derive(Debug)]
struct Ending {
    calls: Vec<EndingCall>,
    /// The number of appends that Workflow Task 1 started. They come first in `calls`.
    in_history: usize,
    /// The indexes of the calls whose results Workflow code takes, in the order of their results.
    taken: Vec<usize>,
}

impl Ending {
    fn with(&self, state: AtTheEnd) -> impl Iterator<Item = &EndingCall> {
        self.calls.iter().filter(move |call| call.state == state)
    }

    /// Returns the History up to task 2.
    fn history(&self, task_timeout: Duration) -> TestHistoryBuilder {
        let mut t = history(task_timeout);
        t.add_workflow_task_completed();
        let completed = t.current_event_id();
        add_origin_marker(&mut t, completed);
        t.add_we_signaled("go", vec![]);
        t.add_workflow_task_scheduled_and_started();
        t
    }

    /// Returns the commands of activation `number` of the Workflow.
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
            // In the last activation, Workflow code sends one append before its completion command
            // and one after it. Neither append has a result yet, so the completion drops both.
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
    let task_timeout = Duration::from_secs(if down { 1 } else { 60 });
    let run = start(ending.history(task_timeout), opts);
    let worker = &run.worker;
    let mut live = vec![];
    let last = 1 + ending.taken.len();
    let mut activation = worker.poll_workflow_activation().await.unwrap();
    // Core got the Workflow Task before it gave this activation, so the heartbeat of the task
    // comes before `heartbeat`.
    let heartbeat = Instant::now() + task_timeout.mul_f32(0.9);
    for number in 0..=last {
        if number > 1 {
            // The Store answers one call, and Workflow code takes its result.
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
            // Wait until each call that reaches the Store is there. The Store then answers some
            // of them while the activation is outstanding.
            let reached = ending.calls.iter().filter(|call| call.reaches_the_store());
            let reached = reached.count();
            wait_until(|| calls_at(&store).len() == reached).await;
            for call in ending.with(Answered) {
                store.release_stream(&call.stream);
                wait_until(|| written(&store, call)).await;
            }
            if down {
                tokio::time::sleep(heartbeat.saturating_duration_since(Instant::now())).await;
            }
        }
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
    }
    // A call that the last command didn't stop would write at this point, unless the Store is down.
    for call in &ending.calls {
        store.release_stream(&call.stream);
    }
    // Lang gets no job after the last command.
    let after = run.drive(|_| vec![]).await;
    assert_eq!(after, Vec::<Vec<Job>>::new(), "{ending:?}");
    worker.drain_pollers_and_shutdown_ref().await;

    // The completion has a marker for each result that Workflow code took, and then the last
    // command. It doesn't ask for a new Workflow Task.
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

    // No Store call starts after the last command, and a call that had no answer writes
    // nothing. Each call reaches the Store once, except an append in an outage, which tries
    // again.
    let mut reached: Vec<String> = (ending.calls.iter())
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

/// Returns the Streams that the Store got a request for, in order, each one once.
fn calls_at(store: &MemoryStore) -> Vec<String> {
    let mut calls: Vec<String> = (store.requests().into_iter())
        .filter_map(|request| match request {
            Request::Append(append, _) => Some(append.stream_id),
            Request::Read(_) => None,
        })
        .collect();
    calls.sort();
    calls.dedup();
    calls
}

fn written(store: &MemoryStore, call: &EndingCall) -> bool {
    !store.records(&call.stream).is_empty()
}

/// An append that waits at a hold of the Store must not count as a try with no answer.
fn long_try_deadline(wc: &mut WorkerConfig) {
    wc.stream_runtimes.settings.try_deadline = Duration::from_secs(600);
}

fn fast_tries(wc: &mut WorkerConfig) {
    wc.stream_runtimes.settings = StreamSettings {
        retry_initial_interval: Duration::from_millis(10),
        retry_max_interval: Duration::from_millis(20),
        try_deadline: Duration::from_millis(50),
        ..Default::default()
    };
}

#[derive(Clone, Copy, Debug)]
enum Outage {
    Fails,
    Panics,
    FailsWithNoLocalActivityManager,
}

// Completing the Workflow Task at its heartbeat would force a new task, which only adds events to
// History while the Store is down. So the run fails the task, and the server retries it later.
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
    let configure: fn(&mut WorkerConfig) = match outage {
        Outage::FailsWithNoLocalActivityManager => |wc| {
            fast_tries(wc);
            wc.task_types = WorkerTaskTypes::workflow_only();
        },
        _ => fast_tries,
    };
    opts.configure = Box::new(configure);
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
    // The Workflow Task that the outage failed sent no completion, so it asked for no new
    // task.
    assert!(run.sent().is_empty());
    match outage {
        Outage::Panics => assert_eq!(store.requests().len(), 1),
        _ => assert!(store.requests().len() > 1, "{:?}", store.requests()),
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

#[tokio::test]
async fn a_panicked_waiting_read_fails_its_task_at_the_read_limit() {
    let store = store(&["s"]).await;
    store.panic_once(Op::Read);
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = Box::new(|wc| {
        wc.stream_runtimes.settings.read_time = Some(Duration::from_millis(200));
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
// read with no result must not turn into a page with no Record.
#[tokio::test]
async fn a_panicked_waiting_read_fails_its_task_at_the_read_limit_while_lang_holds_an_activation() {
    let store = store(&["a", "s"]).await;
    store.panic_once(Op::Read);
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = Box::new(|wc| {
        wc.stream_runtimes.settings.read_time = Some(Duration::from_millis(200));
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
    respond(worker, &init, |_| vec![read.into(), append(1, "a")]).await;
    // The Store answers the append immediately, and the Store task of the read panics. Lang holds
    // the activation of the append result well past the read limit.
    let out = worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&out, 1));
    tokio::time::sleep(Duration::from_secs(1)).await;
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
        wait_until(|| !store.reads().is_empty()).await;
        store.release();
    };
    let (jobs, ()) = tokio::join!(drive, release);
    assert_eq!(jobs.len(), 2);
    assert!(run.failed.lock().is_empty());
    assert!(command_types(&run.sent()[0]).contains(&CommandType::CompleteWorkflowExecution));
    run.worker.drain_pollers_and_shutdown_ref().await;
}

/// Returns the bytes of the data of each Stream marker of `completion`, of either kind.
fn marker_sizes(completion: &WorkflowTaskCompletion) -> Vec<usize> {
    let names = [STREAM_APPEND_MARKER_NAME, STREAM_READ_MARKER_NAME];
    (completion.commands.iter())
        .filter_map(|command| match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker))
                if names.contains(&marker.marker_name.as_str()) =>
            {
                Some(marker.details["data"].payloads[0].data.len())
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn the_answer_of_a_query_completes_a_task_that_a_running_append_keeps_open() {
    let store = store(&["s"]).await;
    store.hold(Op::Append);
    let t = history(Duration::from_secs(60));
    let mut opts = StartOpts::new(&store);
    opts.configure = Box::new(long_try_deadline);
    let mut task = hist_to_poll_resp(&t, "fake_wf_id", ResponseType::AllHistory).resp;
    let question = WorkflowQuery {
        query_type: "q".to_string(),
        ..Default::default()
    };
    task.queries.insert("q1".to_string(), question);
    opts.responses = vec![ResponseType::Raw(task)];
    let held = store.clone();
    // The Store answers the append once the server has the completion of Workflow Task 1, so
    // the result comes in the next task.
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

#[tokio::test]
async fn a_heartbeat_completion_while_appends_run_replays_as_the_first_run() {
    let store = store(&["s1", "s2"]).await;
    store.hold_stream("s1");
    store.hold_stream("s2");
    let mut opts = StartOpts::new(&store);
    opts.configure = Box::new(long_try_deadline);
    let held = store.clone();
    // The Store answers append 1 once the heartbeat completed Workflow Task 1, and append 2 once
    // Workflow code has the result of append 1. So task 2 gives the results in two activations.
    opts.served = Some(Box::new(move |_, t| {
        held.release_stream("s1");
        Some(next_task(t))
    }));
    // The heartbeat of Workflow Task 2 must not come before append 2 has its result.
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
    let results: Vec<Vec<String>> = (live.iter())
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
    // Each append goes to the Store once, as a request of its own.
    let request_ids: HashSet<String> = (store.requests().into_iter())
        .filter_map(|request| match request {
            Request::Append(_, request_id) => Some(request_id),
            Request::Read(_) => None,
        })
        .collect();
    assert_eq!((store.requests().len(), request_ids.len()), (2, 2));
    assert_eq!(command_types(&sent[0]), [CommandType::RecordMarker]);
    let [marker]: [StreamAppendMarkerData; 1] = markers(&sent[0]).try_into().unwrap();
    assert!(marker.appends.is_empty() && marker.pending_origin.is_some());
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.replay(workflow).await, live);
}

// An evicted run completes the Workflow Task that its append keeps open, so the task doesn't time
// out on the server.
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
    // The marker has no result, only the Workflow Task in which the append started.
    let [marker]: [StreamAppendMarkerData; 1] = markers(last).try_into().unwrap();
    assert!(marker.appends.is_empty() && marker.pending_origin.is_some());
    // The eviction stopped the call, so the Store writes nothing after the release.
    store.release();
    tokio::task::yield_now().await;
    assert_eq!(store.records("s"), []);
    run.worker.drain_pollers_and_shutdown_ref().await;
}

fn resolves_append(activation: &WorkflowActivation, seq: u32) -> bool {
    (activation.jobs.iter()).any(
        |job| matches!(&job.variant, Some(Job::ResolveStreamAppend(append)) if append.seq == seq),
    )
}

/// Returns the key, the started event id and the attempt of a Workflow's Producer.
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

// The Store fences an attempt below one that wrote, so the retry of a failed Workflow Task must
// write as a later attempt.
#[tokio::test]
async fn the_retry_of_a_failed_task_writes_above_the_failed_attempt() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    let run_id = t.get_orig_run_id().to_string();
    let first = task_of(&t);
    // The server writes the failure of attempt 1, and attempt 2 has new events.
    let cause = WorkflowTaskFailedCause::Unspecified;
    t.add_workflow_task_failed_with_failure(cause, Default::default());
    let mut retry = next_task(&mut t);
    retry.attempt = 2;
    // Unlike `responses`, the channel keeps the attempt of each Workflow Task.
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
    let writers: Vec<_> = (store.records("s").into_iter())
        .map(|record| writer(record.producer))
        .collect();
    assert_eq!(writers, [(id.clone(), 3, 1), (id, 6, 2)]);
    // Each request id belongs to one attempt, so the Store can't take the append of the retry for a
    // resend of the failed attempt's append.
    let mut attempts = HashMap::new();
    for request in store.requests() {
        let Request::Append(append, request_id) = request else {
            continue;
        };
        let (_, task, attempt) = writer(append.producer);
        let first = *attempts.entry(request_id).or_insert((task, attempt));
        assert_eq!(first, (task, attempt));
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

/// The Workflow Task that a new Worker gets for a run whose append has no result yet.
#[derive(Clone, Copy, Debug)]
enum TakenOverAt {
    ATask,
    AnAcceptedUpdate,
    ARejectedUpdate,
}

// The first Worker completes Workflow Task 1 at its heartbeat while the append runs. The Store
// then writes the append, and that Worker goes away before History has the result. Only a resend
// with the same Producer and request id keeps the Store from a second write. A task with only an
// Update starts no call until Workflow code accepts the Update.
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
    opts.configure = Box::new(long_try_deadline);
    let (held, kept) = (store.clone(), handover.clone());
    // The server keeps Workflow Task 2 for the new Worker.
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
        wait_until(|| store.records("s").len() == 1).await;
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
    // The append runs in the Workflow Task of an accepted Update. After a rejected Update, the
    // completion asks for a new task.
    let forced = (taken_over.sent().iter()).any(|sent| sent.force_create_new_workflow_task);
    assert_eq!(forced, matches!(at, TakenOverAt::ARejectedUpdate));
    // The resend got the offsets of the first write.
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(second.last().unwrap(), &[resolved(1, offset)]);
    let requests = store.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    assert_eq!(store.records("s").len(), 1);
}

/// How a cached run gets a Workflow Task after another attempt or Worker completed its task.
#[derive(Clone, Copy, Debug, PartialEq)]
enum OtherTask {
    /// Workflow Task 1 completed while the append ran, and another Worker completed task 2.
    WithNoActivationOut,
    /// Attempt 1 of Workflow Task 1 failed. Another Worker completed a later attempt, which has
    /// the started event id of attempt 2, while the first activation of attempt 2 was
    /// outstanding.
    AtTheSameStartedEventId,
}

/// Waits until `done` returns true, for at most 30 seconds, so that a test fails rather than hangs.
async fn wait_until(mut done: impl FnMut() -> bool) {
    let wait = async {
        while !done() {
            tokio::task::yield_now().await;
        }
    };
    (tokio::time::timeout(Duration::from_secs(30), wait).await).expect("The wait timed out");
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

// A cached run can't take the results that another attempt or Worker recorded, because its live
// appends wait for their own Store calls. So it replays from History.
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
    // The other attempt or Worker completed its Workflow Task, with the result of append 1 in its
    // marker. The cached run completed task 1 while the append ran, so its marker has the
    // origin of the append.
    let mut other = t.clone();
    if !retried {
        other.add_workflow_task_completed();
        let completed = other.current_event_id();
        add_origin_marker(&mut other, completed);
        other.add_workflow_task_scheduled_and_started();
    }
    other.add_workflow_task_completed();
    // The other Worker gave the result in the first activation of Workflow Task 2, or in the one
    // after the first activation of the retried task 1.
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
    opts.configure = Box::new(long_try_deadline);
    opts.served = None;
    let run = if other_task == OtherTask::WithNoActivationOut {
        // The answer of a query completes Workflow Task 1 while the append runs.
        let question = WorkflowQuery {
            query_type: "q".to_string(),
            ..Default::default()
        };
        first.queries.insert("q1".to_string(), question);
        opts.responses = vec![ResponseType::Raw(first), ResponseType::Raw(next)];
        let run = start(t, opts);
        let init = run.worker.poll_workflow_activation().await.unwrap();
        respond(&run.worker, &init, workflow).await;
        // The append must reach the Store before the Workflow Task of the other Worker stops it.
        wait_until(|| store.requests().len() == 1).await;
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
        // Workflow code sent the append after the run stopped its calls, so the append keeps no
        // Workflow Task open.
        let stale = run.sent()[0].clone();
        assert!(stale.commands.is_empty() && !stale.force_create_new_workflow_task);
        run
    };
    let replayed = run.drive(workflow).await;
    assert_eq!(replayed[1], [resolved(1, vec![7])]);
    assert!(matches!(replayed[2][..], [Job::SignalWorkflow(_)]));
    // The append of the cached run was in flight, or never started.
    let in_flight = other_task == OtherTask::WithNoActivationOut;
    assert_eq!(store.requests().len(), usize::from(in_flight));
    store.release();
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(store.records("s"), []);
}

// A task that follows the run's own completion holds no marker from anyone else, so the cached run
// goes on without a replay.
#[tokio::test]
async fn a_task_that_comes_while_core_reports_a_completion_keeps_the_run() {
    let store = store(&["s"]).await;
    let t = history(Duration::from_secs(60));
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    tasks.send(task_of(&t)).unwrap();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.served = None;
    // Core takes Workflow Task 2, which has a Signal, before the server answers the completion of
    // task 1.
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
    // The cached run takes Workflow Task 2 once the report is done, with no eviction and no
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
    // The server answers Workflow Task 1 with the task of an Update. Task 1 has no command, so with
    // chunking on, only the rule for an accepted Update stops a replay from joining it with task 2.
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
    // Workflow Task 2 accepts the Update, records the result of its append and completes it.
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

/// Returns the jobs of `activation`.
fn variants(activation: &WorkflowActivation) -> Vec<Job> {
    (activation.jobs.iter())
        .filter_map(|job| job.variant.clone())
        .collect()
}

// A Stream result and a Local Activity result that arrive while one activation is outstanding go
// in the next activation with one index, in the order that they arrived. Here the Stream result
// arrives first, and a replay with chunking on or off gives the same activations.
#[rstest::rstest]
#[case::with_chunking(true)]
#[case::with_no_chunking(false)]
#[tokio::test]
async fn a_stream_result_that_arrives_first_goes_first(#[case] chunking: bool) {
    let store = store(&["a", "b"]).await;
    store.hold_stream("b");
    let mut opts = StartOpts::new(&store);
    opts.chunking_off = !chunking;
    let run = start(history(Duration::from_secs(60)), opts);
    let worker = &run.worker;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![local_activity(1), append(1, "a"), append(2, "b")],
        _ if activation.jobs.len() == 2 => vec![complete()],
        _ => vec![],
    };
    let mut live = vec![];
    let init = worker.poll_workflow_activation().await.unwrap();
    live.push(variants(&init));
    respond(worker, &init, workflow).await;
    let local = worker.poll_activity_task().await.unwrap();
    // The Store answers append 1 immediately. The Local Activity and the held append have no
    // result yet.
    let first = worker.poll_workflow_activation().await.unwrap();
    live.push(variants(&first));
    // Both results arrive while that activation is outstanding. The run gets them in the order that
    // the Store and the Local Activity send them, and the Store sends its answer as soon as it
    // writes.
    store.release_stream("b");
    wait_until(|| !store.records("b").is_empty()).await;
    let result = ActivityTaskCompletion {
        task_token: local.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    worker.complete_activity_task(result).await.unwrap();
    respond(worker, &first, workflow).await;
    live.extend(run.drive(workflow).await);
    run.worker.drain_pollers_and_shutdown_ref().await;

    let live = with_events(&live);
    let expected = [
        vec!["InitializeWorkflow".to_string()],
        vec!["append 1".to_string()],
        vec!["append 2".to_string(), "local 1".to_string()],
    ];
    assert_eq!(live, expected);
    assert_eq!(entries(&run.sent()[0]), [[(1, 1)], [(2, 2)]]);
    assert_eq!(places(&run.sent()[0]), [[(1, None)], [(2, Some(1))]]);
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

// The reverse order: the Local Activity result arrives first, so it goes first. The append result
// names no Local Activity result in its marker.
#[rstest::rstest]
#[case::with_chunking(true)]
#[case::with_no_chunking(false)]
#[tokio::test]
async fn a_local_activity_result_that_arrives_first_goes_first(#[case] chunking: bool) {
    let store = store(&["a", "b"]).await;
    store.hold_stream("b");
    let mut opts = StartOpts::new(&store);
    opts.chunking_off = !chunking;
    let run = start(history(Duration::from_secs(60)), opts);
    let worker = &run.worker;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![local_activity(1), append(1, "a"), append(2, "b")],
        _ if activation.jobs.len() == 2 => vec![complete()],
        _ => vec![],
    };
    let mut live = vec![];
    let init = worker.poll_workflow_activation().await.unwrap();
    live.push(variants(&init));
    respond(worker, &init, workflow).await;
    let local = worker.poll_activity_task().await.unwrap();
    let first = worker.poll_workflow_activation().await.unwrap();
    live.push(variants(&first));
    // Both results arrive while that activation is outstanding, in the order that the Store and the
    // Local Activity send them.
    let result = ActivityTaskCompletion {
        task_token: local.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    worker.complete_activity_task(result).await.unwrap();
    store.release_stream("b");
    wait_until(|| !store.records("b").is_empty()).await;
    respond(worker, &first, workflow).await;
    live.extend(run.drive(workflow).await);
    run.worker.drain_pollers_and_shutdown_ref().await;

    let live = with_events(&live);
    let expected = [
        vec!["InitializeWorkflow".to_string()],
        vec!["append 1".to_string()],
        vec!["local 1".to_string(), "append 2".to_string()],
    ];
    assert_eq!(live, expected);
    assert_eq!(entries(&run.sent()[0]), [[(1, 1)], [(2, 2)]]);
    assert_eq!(places(&run.sent()[0]), [[(1, None)], [(2, None)]]);
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

// Results of both kinds interleave in the order that they arrive. Each append result names the
// Local Activity result that arrived right after it.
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
    // The results arrive in the order that the Store and the Local Activities send them: append 3,
    // Local Activity 2, append 2, Local Activity 1.
    store.release_stream("c");
    wait_until(|| !store.records("c").is_empty()).await;
    worker
        .complete_activity_task(done(&locals["2"]))
        .await
        .unwrap();
    store.release_stream("b");
    wait_until(|| !store.records("b").is_empty()).await;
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
    // A marker lists its results by seq, and each one names its place.
    assert_eq!(
        places(&run.sent()[0]),
        [vec![(1, None)], vec![(2, Some(1)), (3, Some(2))]]
    );
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

/// The kind of a call of a first run that [`replay_calls`] replays. Its markers record no place
/// for an append result, so in one activation the first run gave the results of Local Activities
/// before those of appends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Append,
    LocalActivity,
}

/// A call of a first run whose Workflow Task 2 gave its result. Its seq is its place in the list
/// of calls.
#[derive(Clone, Copy, Debug)]
struct Call {
    kind: Kind,
    /// The activation of Workflow Task 2 that gave the result.
    activation: u64,
    /// The seq of the call at whose result Workflow code made this one, or `None` for Workflow
    /// Task 1.
    after: Option<u32>,
}

/// Returns the seqs of the results of each activation of the first run of `calls`, in the order
/// of its jobs. The markers of the test record no place for a Stream result, so it comes after the
/// Local Activity results of its activation.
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

/// Replays the History of the first run of `calls`, and returns the seqs of the results of each
/// activation, in the order of its jobs.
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
    // Workflow Task 1 completes while its appends still run, so its completion records their
    // origin.
    let open = |call: &Call| call.kind == Kind::Append && call.after.is_none();
    if calls.iter().any(open) {
        add_origin_marker(&mut t, task_1);
    }
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    // History has the activations of the first run in order. In each activation the Local Activity
    // markers come before the Stream marker, as Core writes them.
    for seqs in first_run(calls) {
        let mut appends = vec![];
        for seq in seqs {
            let activation_index = calls[seq as usize - 1].activation;
            match calls[seq as usize - 1].kind {
                Kind::LocalActivity => {
                    let result = Some(Payload::default());
                    t.add_local_activity_marker(seq, &seq.to_string(), result, None, |marker| {
                        marker.activity_type = "la".to_string();
                        marker.activation_index = Some(activation_index);
                    });
                }
                Kind::Append => {
                    let id = format!("a{seq}");
                    appends.push(appended(seq, &id, vec![1], activation_index));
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
    // The calls that Workflow code makes at the result of call `after`.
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
        let seqs: Vec<u32> = (activation.jobs.iter())
            .map(|job| match job.variant.as_ref() {
                Some(Job::ResolveActivity(result)) => result.seq,
                Some(Job::ResolveStreamAppend(result)) => result.seq,
                other => panic!("{other:?}"),
            })
            .collect();
        let mut commands: Vec<Command> =
            (seqs.iter()).flat_map(|seq| made_at(Some(*seq))).collect();
        left -= seqs.len();
        if left == 0 {
            commands.push(complete());
        }
        activations.push(seqs);
        commands
    };
    // A replay with a nondeterminism error ends with another reason.
    let (_, evicted) = drive_until_evicted(&replay.worker, workflow).await;
    assert_eq!(evicted, Some(EvictionReason::LangRequested), "{calls:?}");
    replay.worker.drain_pollers_and_shutdown_ref().await;
    activations
}

// A replay gives the result of an append where it gives the result of a Local Activity at the
// same place. A Workflow Task with both gives its results in the order of the first run.
#[tokio::test]
async fn stream_markers_preserve_recorded_result_groups() {
    let store = store(&[]).await;
    let (local, append) = (Kind::LocalActivity, Kind::Append);
    let mut batched = 0;
    for seed in 0..200 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        // A timer of Workflow Task 1 stops a replay with chunking on from joining the two tasks. A
        // rejected Update at the start of task 2 left no event, so the first result has the
        // index 1.
        let (timer_in_task_1, first, picked) = match seed {
            // Workflow code makes call 3 at the result of call 1, and the first run got the
            // result of call 3 before the one of call 2.
            0 => (
                true,
                1,
                vec![(local, 0, None), (local, 2, None), (append, 1, Some(1))],
            ),
            // The first run got the result of the append one activation before the other one.
            1 => (false, 0, vec![(append, 0, None), (local, 1, None)]),
            2 => (true, 1, vec![(append, 0, None), (local, 1, None)]),
            // Workflow code makes Local Activity 4 at the result of call 1, and the first run got
            // its result before the one of append 2, in one activation after the one of append 3.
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
            // Workflow code makes append 4 at the result of call 1, and the first run got its
            // result after the one of Local Activity 2, in one activation after the one of
            // Local Activity 3.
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
            // No event separates the two tasks, so a replay with chunking on joins them. Each
            // result still goes in its recorded activation.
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
                // The calls take seqs in the order that Workflow code makes them.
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
        // Each activation of Workflow Task 2 after the first one is for a result, so the
        // activations of the results are consecutive.
        let mut ranks: Vec<u64> = picked.iter().map(|call| call.1).collect();
        ranks.sort_unstable();
        ranks.dedup();
        let rank = |at: u64| first + ranks.iter().position(|rank| *rank == at).unwrap() as u64;
        let calls: Vec<Call> = (picked.iter())
            .map(|&(kind, at, after)| Call {
                kind,
                activation: rank(at),
                after,
            })
            .collect();
        // Core gives a result as soon as it arrives. So a result that arrives in the activation
        // after the one that made its call is alone in it.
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

/// Returns Workflow code that a generated test runs, as the commands of each activation that has
/// a job other than a query or an Update, in order. The last of them ends the Workflow.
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
                        // An Activity that Workflow code cancels before Core sends it leaves no
                        // event, and its result gives an activation of its own.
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
                // A Local Activity that starts with the last command can resolve before the
                // completion goes out. Its marker then follows the last command, and a replay
                // Worker never evicts the run. A cancel with the last command would give an
                // activation after it.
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

/// How far the Workflow code of a script got.
#[derive(Default)]
struct Progress {
    /// The next step of the script.
    step: usize,
    /// The Local Activities that have no result yet.
    running: usize,
    /// The steps of the script that each activation with an event took.
    taken: Vec<Vec<usize>>,
}

/// The activations that a run had on a Worker before a new Worker took it over, with the steps of
/// the script that each of them took.
struct Earlier {
    first: Vec<Vec<String>>,
    taken: Vec<Vec<usize>>,
    /// The number of those activations that the new Worker gave again.
    at: usize,
}

/// Returns the commands of `script` for `activation`. It answers each query, rejects each Update,
/// and takes the next step for an activation with any other job.
///
/// It takes the last step only after each Local Activity has its result. See [`script`] for why.
///
/// On a Worker that took the run over, an activation that repeats activations of the `earlier`
/// Worker takes the steps that they took.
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
            let jobs: Vec<Job> = (activation.jobs.iter())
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
    progress.running += (step_commands.clone())
        .filter(|command| matches!(command, Command::ScheduleLocalActivity(_)))
        .count();
    commands.extend(step_commands.cloned());
    progress.taken.push(steps);
    commands
}

/// Returns the number of activations of the first run (`first`), from `at` on, whose jobs one after
/// the other are the jobs of one activation of a replay (`jobs`). Returns 0 if there are none.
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

/// Returns the commands of a replay for an activation with the jobs `jobs`. For an activation
/// that joins activations of the first run, Workflow code takes the steps of `script` that the
/// first run took in each of them (`taken`).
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

/// Returns a job as `append 3`, `append 3 failed`, `read 2 failed`, `local 2`, `activity 1
/// cancelled` or the name of its kind. A page has its Record count and last Record offset, as in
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

/// Returns the jobs of each activation that leaves an event in History, with no query and no
/// Update.
fn with_events(jobs: &[Vec<Job>]) -> Vec<Vec<String>> {
    let kept = jobs.iter().map(|jobs| {
        (jobs.iter())
            .filter(|job| !matches!(job, Job::QueryWorkflow(_) | Job::DoUpdate(_)))
            .map(summary)
            .collect::<Vec<_>>()
    });
    kept.filter(|jobs| !jobs.is_empty()).collect()
}

/// Completes each Local Activity of `worker` after a random wait, and each cancel of one
/// immediately.
async fn complete_local_activities(worker: &Worker, rng: &mut StdRng) {
    while let Ok(task) = worker.poll_activity_task().await {
        let result = match task.variant {
            Some(activity_task::Variant::Cancel(_)) => {
                ActivityExecutionResult::cancel_from_details(None)
            }
            _ => {
                tokio::time::sleep(Duration::from_millis(rng.random_range(0..30))).await;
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

/// The cases that the generated runs reached, over all seeds.
#[derive(Debug, Default)]
struct Reached {
    /// The Stream results that came in the activation right after the one of their call.
    next: usize,
    /// The Stream results that came in a later activation.
    later: usize,
    queries: usize,
    updates: usize,
    /// The activations that came from the cancel of an Activity that Core never sent.
    cancels: usize,
    /// The completions that asked for a new Workflow Task.
    forced: usize,
    /// The runs that a new Worker took over.
    taken_over: usize,
    /// The pages of reads with Records, and those with none.
    pages: usize,
    empty_pages: usize,
    /// The pages of reads that don't wait, of a Stream that had a Record.
    no_wait_pages: usize,
}

// Generated Workflow code runs with Local Activities, queries, rejected Updates, Activities that it
// cancels before Core sends them, and slow Store calls. A replay of its History must give the same
// jobs in the same activations. With chunking on, one replay activation can have the jobs of
// several, in order. Half of the runs have chunking off. In some runs a new Worker takes over
// midway.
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
        // Each Workflow Task has a Signal, and some have a query or an Update. A task that a
        // completion asked for has no new event. Each completion lets the Store answer the calls
        // that wait. Once in a run, the server keeps the next task for a new Worker.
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
        let mut run = start(history(Duration::from_secs(1)), opts(!chunking));
        let mut locals_rng = StdRng::seed_from_u64(seed + 1);
        let (mut earlier, mut progress, mut made) = (None, Progress::default(), HashMap::new());
        // For each read that doesn't wait, true if its Stream had a Record when the first run sent
        // it.
        let mut had_records = HashMap::new();
        let live = loop {
            let mut number = 0;
            let workflow = |activation: &WorkflowActivation| {
                // The Store answers some of the calls that wait, and some calls of this activation
                // wait.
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
            // A new Worker with an empty cache gets the Workflow Task that the server kept.
            let taken = std::mem::take(&mut progress.taken);
            earlier = Some(Earlier {
                first: with_events(&live),
                taken,
                at: 0,
            });
            (progress, made) = (Progress::default(), HashMap::new());
            // The History has the flags of the first completion.
            let history = run.history.lock().clone();
            run = start(history, opts(false));
        };
        // The Store has each append once, in call order, also after a new Worker sent the appends
        // that had no result again. The body of a Record is the seq of its append.
        for id in ids {
            let seqs: Vec<u8> = (store.records(id).iter())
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
            let jobs: Vec<Job> = (activation.jobs.iter())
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
