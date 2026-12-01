//! Tests of the Stream calls of Workflow code. The tests run a Worker on a mock server, which
//! writes the History of each completion, so a replay Worker can replay the same run.

use crate::{
    StreamRuntimes, StreamSettings, Worker, WorkerConfig, init_replay_worker,
    replay::{HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder},
    test_help::{
        MockPollCfg, NAMESPACE, PollWFTRespExt, ResponseType, WorkerExt, build_mock_pollers,
        hist_to_poll_resp, mock_worker,
        stream_store::{MemoryStore, Op},
        test_worker_cfg,
    },
    worker::client::{WorkflowTaskCompletion, mocks::mock_worker_client},
};
use futures_util::stream;
use parking_lot::Mutex;
use prost::Message;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_common::{
    protos::{
        constants::STREAM_APPEND_MARKER_NAME,
        coresdk::{
            FromJsonPayloadExt,
            external_data::StreamAppendMarkerData,
            workflow_activation::{
                WorkflowActivation, remove_from_cache::EvictionReason,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{
                AppendToStream, CompleteWorkflowExecution, QueryResult, QuerySuccess, StartTimer,
                UpdateResponse, query_result, update_response,
                workflow_command::Variant as Command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            command::v1::command::Attributes,
            common::v1::Payload,
            enums::v1::WorkflowTaskFailedCause,
            failure::v1::Failure,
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
    attempt::producer_key,
    proto::{
        CreateStreamRequest, Producer, WorkflowProducer, WorkflowTaskAttempt,
        producer::Kind as ProducerKind, sdk::StreamRef,
    },
    record::StoreLimits,
};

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

fn history(task_timeout: Duration) -> TestHistoryBuilder {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(task_timeout);
    t.add_workflow_task_scheduled_and_started();
    t
}

/// The task that the mock server gives after completion `number`, if any.
type NextTask =
    Box<dyn FnMut(usize, &mut TestHistoryBuilder) -> Option<PollWorkflowTaskQueueResponse> + Send>;

/// The task that the mock server gives in its answer to a completion, if any.
type Eager = Box<
    dyn FnMut(
            &WorkflowTaskCompletion,
            &mut TestHistoryBuilder,
        ) -> Option<PollWorkflowTaskQueueResponse>
        + Send,
>;

struct StartOpts {
    /// The tasks of the History that the poller gives.
    responses: Vec<ResponseType>,
    store: Arc<MemoryStore>,
    cache: usize,
    /// The mock server answers a forced completion with the next task, inline.
    served: Option<NextTask>,
    /// When set, the mock server answers each completion with the task that this returns, inline,
    /// in place of `served`.
    eager: Option<Eager>,
    /// Runs a replay Worker on the History.
    replay: bool,
    /// The completion that the server refuses for an event that the Worker didn't see.
    refuse: Option<usize>,
    /// The failed Workflow Tasks that the server gets.
    fails: usize,
    configure: fn(&mut WorkerConfig),
}

impl StartOpts {
    fn new(store: &Arc<MemoryStore>) -> Self {
        Self {
            responses: vec![ResponseType::AllHistory],
            store: store.clone(),
            cache: 1,
            served: Some(Box::new(|_, t| Some(next_task(t)))),
            eager: None,
            replay: false,
            refuse: None,
            fails: 0,
            configure: |_| {},
        }
    }
}

struct Run {
    worker: Worker,
    sent: Arc<Mutex<Vec<WorkflowTaskCompletion>>>,
    /// The cause and the message of each failed Workflow Task.
    failed: Arc<Mutex<Vec<(WorkflowTaskFailedCause, String)>>>,
}

fn start(t: TestHistoryBuilder, opts: StartOpts) -> Run {
    let StartOpts {
        responses,
        store,
        cache,
        mut served,
        mut eager,
        replay,
        refuse,
        fails,
        configure,
    } = opts;
    let sent = Arc::new(Mutex::new(vec![]));
    let failed = Arc::new(Mutex::new(vec![]));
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
            sent,
            failed,
        };
    }
    let (kept, written) = (sent.clone(), history.clone());
    let complete = move |completion: &WorkflowTaskCompletion| {
        kept.lock().push(completion.clone());
        let number = kept.lock().len();
        if refuse == Some(number) {
            return Err(tonic::Status::invalid_argument("UnhandledCommand"));
        }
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
    let kept = failed.clone();
    let fail = move |cause: &WorkflowTaskFailedCause, failure: &Option<Failure>| {
        let message = failure.as_ref().map(|f| f.message.clone());
        let mut failed = kept.lock();
        failed.push((*cause, message.unwrap_or_default()));
        assert!(failed.len() <= fails, "A task failed: {failed:?}");
    };
    let mut cfg = MockPollCfg::from_resps(t, responses);
    cfg.make_poll_stream_interminable = true;
    cfg.num_expected_completions = Some((0..).into());
    cfg.num_expected_fails = fails;
    cfg.completion_mock_fn = Some(Box::new(complete));
    cfg.expect_fail_wft_matcher = Box::new(move |_, cause, failure| {
        fail(cause, failure);
        true
    });
    let mut mock = build_mock_pollers(cfg);
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = cache;
        wc.stream_runtimes = runtimes(&store);
        configure(wc);
    });
    Run {
        worker: mock_worker(mock),
        sent,
        failed,
    }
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

/// Adds the events of a completion that the server took to `history`.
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

/// Adds the event of the Update message `id` of `completion`, at the place of its command, as the
/// server does. `accepted` has the event id of each Update that the completion accepted.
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
            let accepted_event_id = *(accepted.get(&instance))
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

fn append_with_no_store_name(seq: u32, id: &str) -> Command {
    let Command::AppendToStream(mut command) = append(seq, id) else {
        unreachable!()
    };
    command.stream.as_mut().unwrap().store.clear();
    command.into()
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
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

#[rstest::rstest]
#[case::no_runtime(0)]
#[case::two_runtimes(2)]
#[tokio::test]
async fn an_append_with_no_store_name_fails_its_task_with_no_runtime_to_pick(#[case] count: usize) {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = match count {
        0 => |wc| wc.stream_runtimes = StreamRuntimes::default(),
        2 => |wc| wc.stream_runtimes = runtimes_of(&[STORE, "other"]),
        _ => unreachable!(),
    };
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow: Workflow = |_| vec![append_with_no_store_name(1, "s")];
    assert_eq!(run.drive(workflow).await.len(), 1);
    let message = format!(
        "A Stream call with no Store name needs a Stream runtime under the empty name or exactly \
         one Stream runtime, and this Worker has {count}"
    );
    let failed = run.failed.lock().clone();
    assert_eq!(
        failed,
        [(
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            message
        )]
    );
    assert!(run.sent().is_empty());
    run.worker.drain_pollers_and_shutdown_ref().await;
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

fn fast_tries(wc: &mut WorkerConfig) {
    wc.stream_runtimes.settings = StreamSettings {
        retry_initial_interval: Duration::from_millis(10),
        retry_max_interval: Duration::from_millis(20),
        try_deadline: Duration::from_millis(50),
    };
}

#[derive(Clone, Copy, Debug)]
enum Outage {
    Fails,
    Panics,
    GetsNoAnswer,
    FailsWithNoLocalActivityManager,
    /// The task fails on two attempts. Core reports the failure of a task only on its first
    /// attempt, so the server learns of the second one by the task timeout.
    FailsOnALaterAttempt,
}

#[rstest::rstest]
#[case(Outage::Fails)]
#[case(Outage::GetsNoAnswer)]
#[case(Outage::Panics)]
#[case(Outage::FailsWithNoLocalActivityManager)]
#[case(Outage::FailsOnALaterAttempt)]
#[tokio::test]
async fn a_call_in_an_outage_fails_its_task_at_the_heartbeat(#[case] outage: Outage) {
    let store = store(&["s"]).await;
    let down = StreamError::store_unavailable("The Store is down");
    match outage {
        Outage::GetsNoAnswer => store.hold(Op::Append),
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
    let t = history(Duration::from_secs(1));
    let mut attempts = 1;
    if let Outage::FailsOnALaterAttempt = outage {
        // The mock poller numbers the attempts of a task from 1.
        attempts = 2;
        let task = task_of(&t);
        opts.responses = vec![ResponseType::Raw(task.clone()), ResponseType::Raw(task)];
    }
    let run = start(t, opts);
    let workflow: Workflow = |_| vec![append(1, "s")];
    for _ in 0..attempts {
        let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
        assert_eq!(driven.expect("The call never failed its task").len(), 1);
    }
    // The try with no answer ends at the deadline of the Worker's settings.
    let message = match outage {
        Outage::Panics => {
            "StreamStoreUnavailable: A Stream Store task ended without a result".to_string()
        }
        _ => {
            let error = match outage {
                Outage::GetsNoAnswer => "The Store gave no answer in 50ms",
                _ => "The Store is down",
            };
            format!(
                "StreamStoreUnavailable: append of Stream \"s\" on Store \"{STORE}\": \
                 stream_store_unavailable: {error}"
            )
        }
    };
    let failed = run.failed.lock().clone();
    assert_eq!(
        failed,
        [(
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            message
        )]
    );
    // The task that the outage failed sent no completion, so it forced no task.
    assert!(run.sent().is_empty());
    match outage {
        Outage::Panics => assert_eq!(store.requests().len(), 1),
        _ => assert!(store.requests().len() > 1, "{:?}", store.requests()),
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

/// Returns the bytes of the data of each Stream marker of `completion`.
fn marker_sizes(completion: &WorkflowTaskCompletion) -> Vec<usize> {
    (completion.commands.iter())
        .filter_map(|command| match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker))
                if marker.marker_name == STREAM_APPEND_MARKER_NAME =>
            {
                Some(marker.details["data"].payloads[0].data.len())
            }
            _ => None,
        })
        .collect()
}

// The server refuses an event over 2 MB, so the data of one marker can have at most 1 MiB. Each
// failed append has a Store message of 4 KiB, the most that a marker keeps, so about 247 results
// fill one marker. The results of `streams` appends all arrive while one activation is
// outstanding, so the next activation gives them all and its marker records them all.
#[rstest::rstest]
#[case::under_the_bound(200, false)]
#[case::over_the_bound(300, true)]
#[tokio::test]
async fn a_stream_marker_over_1_mib_fails_its_task(#[case] streams: u32, #[case] over: bool) {
    const BOUND: usize = 1024 * 1024;
    let store = store(&[]).await;
    let refused = StreamError::invalid_argument("x".repeat(4096));
    // Append 1 answers first, and the activation of its result stays outstanding while the others
    // answer.
    store.fail(Op::Append, refused, streams as usize + 1);
    let held: Vec<String> = (2..=streams + 1).map(|seq| format!("s{seq}")).collect();
    for id in &held {
        store.hold_stream(id);
    }
    let mut opts = StartOpts::new(&store);
    opts.fails = usize::from(over);
    let run = start(history(Duration::from_secs(60)), opts);
    let worker = &run.worker;
    let init = worker.poll_workflow_activation().await.unwrap();
    let appends = (1..=streams + 1).map(|seq| append(seq, &format!("s{seq}")));
    let completion =
        WorkflowActivationCompletion::from_cmds(init.run_id.clone(), appends.collect());
    worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    let first = worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&first, 1), "{first:?}");
    // Each input reaches the run in the order that it was sent, and the Store sends an answer as
    // soon as it fails the call.
    for id in &held {
        store.release_stream(id);
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    while store.failures_left(Op::Append) > 0 {
        assert!(
            Instant::now() < deadline,
            "The Store never answered each append"
        );
        tokio::task::yield_now().await;
    }
    let completion = WorkflowActivationCompletion::from_cmds(first.run_id.clone(), vec![]);
    worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    let mut results = 0;
    let workflow = |activation: &WorkflowActivation| {
        results += (activation.jobs.iter())
            .filter(|job| matches!(job.variant, Some(Job::ResolveStreamAppend(_))))
            .count();
        vec![complete()]
    };
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    driven.expect("The run never ended");
    let failed = run.failed.lock().clone();
    if over {
        let [(cause, message)] = &failed[..] else {
            panic!("One task fails: {failed:?}");
        };
        assert_eq!(
            *cause,
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
        );
        let size = (message.strip_prefix("StreamMarkerTooLarge: The data of a Stream marker has "))
            .and_then(|rest| rest.strip_suffix(&format!(" bytes, more than {BOUND}")))
            .and_then(|size| size.parse::<usize>().ok());
        assert!(size.is_some_and(|size| size > BOUND), "{message}");
        // Workflow code never got the results, and the task that the marker failed sent no
        // completion.
        assert_eq!(results, 0);
        assert_eq!(run.sent().len(), 0);
    } else {
        assert_eq!(failed, []);
        assert_eq!(results, streams as usize);
        let sent = run.sent();
        let entries: Vec<usize> = (sent.iter().flat_map(markers))
            .map(|marker| marker.appends.len())
            .collect();
        assert_eq!(entries, [1, streams as usize]);
        let sizes: Vec<usize> = sent.iter().flat_map(marker_sizes).collect();
        assert!(sizes.iter().all(|size| *size <= BOUND), "{sizes:?}");
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

#[rstest::rstest]
#[case::at_the_heartbeat(false)]
#[case::at_a_query(true)]
#[tokio::test]
async fn a_call_in_flight_goes_on_in_a_forced_task(#[case] query: bool) {
    let store = store(&["s"]).await;
    store.hold(Op::Append);
    let task_timeout = Duration::from_millis(if query { 60_000 } else { 200 });
    let t = history(task_timeout);
    let mut opts = StartOpts::new(&store);
    // An append that waits at the hold must not count as a try with no answer.
    opts.configure = |wc| wc.stream_runtimes.settings.try_deadline = Duration::from_secs(600);
    if query {
        let mut task = hist_to_poll_resp(&t, "fake_wf_id", ResponseType::AllHistory).resp;
        let question = WorkflowQuery {
            query_type: "q".to_string(),
            ..Default::default()
        };
        task.queries.insert("q1".to_string(), question);
        opts.responses = vec![ResponseType::Raw(task)];
    }
    let held = store.clone();
    // The append answers once the server took the task, so its result needs the next one.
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
    assert_eq!(sent[0].query_responses.len(), usize::from(query));
    let recorded: Vec<usize> = (sent[1..].iter().flat_map(markers))
        .map(|marker| marker.appends.len())
        .filter(|len| *len > 0)
        .collect();
    assert_eq!(recorded, [1]);
    assert_eq!(store.requests().len(), 1);
    run.worker.drain_pollers_and_shutdown_ref().await;
}

#[rstest::rstest]
#[case::with_a_marker_to_send(true, 1)]
#[case::with_nothing_else(false, 1)]
#[case::with_no_cache(false, 0)]
#[tokio::test]
async fn an_eviction_completes_a_task_that_a_call_holds(
    #[case] with_a_marker: bool,
    #[case] cache: usize,
) {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.cache = cache;
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    let first = run.worker.poll_workflow_activation().await.unwrap();
    let run_id = first.run_id.clone();
    if !with_a_marker {
        store.hold(Op::Append);
    }
    let completion = WorkflowActivationCompletion::from_cmd(run_id.clone(), append(1, "s"));
    run.worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    if with_a_marker {
        let result = run.worker.poll_workflow_activation().await.unwrap();
        assert!(matches!(
            result.jobs[0].variant,
            Some(Job::ResolveStreamAppend(_))
        ));
        store.hold(Op::Append);
        let completion = WorkflowActivationCompletion::from_cmd(run_id.clone(), append(2, "s"));
        run.worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
    }
    run.worker.request_workflow_eviction(&run_id);
    assert_eq!(run.drive(|_| vec![]).await.len(), 0);
    let sent = run.sent();
    let last = sent.last().unwrap();
    assert!(last.force_create_new_workflow_task);
    // The completion has the sticky queue of a Worker with a cache, as any completion has.
    assert_eq!(last.sticky_attributes.is_some(), cache > 0);
    run.worker.drain_pollers_and_shutdown_ref().await;
}

#[tokio::test]
async fn a_replay_worker_makes_no_live_call() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.replay = true;
    let run = start(t, opts);
    let jobs = run.drive(|_| vec![append(1, "s")]).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(store.requests(), []);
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

/// Returns the writer of each Record of the Stream `id`.
fn writers(store: &MemoryStore, id: &str) -> Vec<(Vec<u8>, i64, i32)> {
    (store.records(id).into_iter())
        .map(|record| writer(record.producer))
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum UpdateTask {
    OfACachedRun,
    OfANewRun,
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
#[case(UpdateTask::OfACachedRun)]
#[case(UpdateTask::OfANewRun)]
#[tokio::test]
async fn a_call_of_an_update_handler_runs_after_the_update_is_accepted(#[case] case: UpdateTask) {
    let store = store(&["s"]).await;
    // Task 1 starts a timer, so that task 2 is a task of its own in a replay.
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.add_timer_started("1".to_string());
    let mut update = next_task(&mut t);
    update.add_update_request("u", 6);
    let run_id = t.get_orig_run_id().to_string();
    let mut opts = StartOpts::new(&store);
    opts.responses = match case {
        UpdateTask::OfACachedRun => vec![ResponseType::ToTaskNum(1), ResponseType::Raw(update)],
        UpdateTask::OfANewRun => vec![ResponseType::Raw(update)],
    };
    let run = start(t, opts);
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![timer(1)],
        Some(Job::DoUpdate(_)) => {
            let accepted = update_response::Response::Accepted(());
            vec![update_response(activation, accepted), append(1, "s")]
        }
        _ => vec![complete()],
    };
    let jobs = run.drive(workflow).await;
    assert!(
        matches!(jobs.last().unwrap()[..], [Job::ResolveStreamAppend(_)]),
        "{jobs:?}"
    );
    let id = producer_key(&producer(&run_id, 3, Default::default())).unwrap();
    assert_eq!(writers(&store, "s"), [(id, 7, 1)]);
    // A completion at the heartbeat would force a new task.
    let sent = run.sent();
    assert_eq!(
        sent.len(),
        1 + usize::from(matches!(case, UpdateTask::OfACachedRun))
    );
    assert!(
        sent.iter()
            .all(|completion| !completion.force_create_new_workflow_task)
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}
