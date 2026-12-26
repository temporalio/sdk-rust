//! Workflow Stream append and flush tests against a dev server.
//!
//! A real server writes the History and counts the Workflow Task attempts. These tests check
//! Producer attempts, markers and replay against what the server records.

use crate::{
    common::{CoreWfStarter, integ_worker_config},
    integ_tests::update_tests::TicketedWftSlots,
};
use futures_util::{StreamExt, stream};
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use temporalio_client::{
    Client, NamespacedClient, UntypedQuery, UntypedSignal, UntypedUpdate, UntypedWorkflow,
    UntypedWorkflowHandle, WorkflowExecuteUpdateOptions, WorkflowFetchHistoryOptions,
    WorkflowQueryOptions, WorkflowSignalOptions, errors::WorkflowUpdateError,
    grpc::WorkflowService,
};
use temporalio_common::{
    data_converters::RawValue,
    protos::{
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
                ActivityCancellationType, AppendToStream, CompleteWorkflowExecution,
                RequestCancelLocalActivity, StartTimer, UpdateResponse, update_response,
                workflow_command::Variant as Command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::{Payload, WorkflowExecution},
            enums::v1::{EventType, WorkflowTaskFailedCause},
            failure::v1::Failure,
            history::v1::{History, history_event::Attributes},
            sdk::v1::{StreamRef, WorkflowTaskCompletedMetadata},
            taskqueue::v1::TaskQueue,
            workflowservice::v1::{
                PollWorkflowTaskQueueRequest, ResetWorkflowExecutionRequest,
                RespondWorkflowTaskCompletedRequest,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_sdk_core::{
    StreamRuntimes, StreamSettings, TunerBuilder, Worker, WorkflowErrorType, init_replay_worker,
    replay::{HistoryForReplay, ReplayWorkerInput},
    test_help::{
        CoreInternalFlags, WorkerExt, query_ok, schedule_local_activity_cmd,
        stream_store::{MemoryStore, append_cmd, flush_cmd},
    },
};
use temporalio_streams::{
    AnyReason, StreamError, StreamRuntime, StreamStore,
    attempt::{attempt_key, producer_key},
    proto::{
        Producer, StreamErrorReason as Reason, WorkflowProducer, WorkflowTaskAttempt,
        producer::Kind as ProducerKind,
    },
    record::StoreLimits,
};
use tokio::sync::Semaphore;
use tonic::IntoRequest;

const STORE: &str = "mem";

/// The Workflow Task timeout of most tests. It has this value for two reasons:
///
/// - The tests expect one attempt of each Workflow Task, and a slow server could time one out at
///   the default of 10 seconds.
/// - If a Workflow Task is lost, the server schedules it again after this timeout, which is before
///   [`bounded`] fails the test.
const TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// The Workflow Task timeout of the tests that wait for a Workflow Task heartbeat.
///
/// Core completes or fails the Workflow Task at 80% of the timeout, and the server times it out at
/// 100%. The 4 seconds between the two keep a slow runner from a timeout, which would give the
/// append another attempt.
const HEARTBEAT_TASK_TIMEOUT: Duration = Duration::from_secs(20);

fn append(seq: u32, id: &str) -> Command {
    append_cmd(STORE, seq, id)
}

/// Returns the command for append 1 to Stream "s", with a Record for each of `bodies`.
fn append_bodies(bodies: Vec<Payload>) -> Command {
    let stream = Some(StreamRef {
        id: "s".to_string(),
        store: STORE.to_string(),
    });
    let command = AppendToStream {
        seq: 1,
        stream,
        bodies,
    };
    command.into()
}

fn flush(seq: u32, id: &str) -> Command {
    flush_cmd(STORE, seq, id)
}

fn local_activity(seq: u32) -> Command {
    let cancel = ActivityCancellationType::TryCancel;
    schedule_local_activity_cmd(seq, &seq.to_string(), cancel, Duration::from_secs(60))
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
}

fn respond_to_update(id: &str, response: update_response::Response) -> Command {
    UpdateResponse {
        protocol_instance_id: id.to_string(),
        response: Some(response),
    }
    .into()
}

fn reject(update: &str) -> Command {
    let rejected = update_response::Response::Rejected(Failure::default());
    respond_to_update(update, rejected)
}

fn accept(update: &str) -> Command {
    respond_to_update(update, update_response::Response::Accepted(()))
}

/// Completes the accepted Update `update`.
fn complete_update(update: &str) -> Command {
    let completed = update_response::Response::Completed(Payload::default());
    respond_to_update(update, completed)
}

/// Returns Workflow code that handles each job with the commands that `handlers` has for its
/// [`job_name`]. A job with no handler gets no commands, and the code answers every query.
fn script<const N: usize>(
    handlers: [(&'static str, Vec<Command>); N],
) -> impl Fn(&WorkflowActivation) -> Vec<Command> {
    let handlers = HashMap::from(handlers);
    move |activation| {
        let jobs = activation
            .jobs
            .iter()
            .filter_map(|job| job.variant.as_ref());
        jobs.flat_map(|job| match job {
            Job::QueryWorkflow(query) => vec![query_ok(&query.query_id, Payload::default())],
            _ => handlers
                .get(&job_name(job)[..])
                .cloned()
                .unwrap_or_default(),
        })
        .collect()
    }
}

/// Returns Workflow code that sends `init` first, and completes once it has `n` flush results.
fn completes_after(
    n: usize,
    init: Vec<Command>,
) -> impl FnMut(&WorkflowActivation) -> Vec<Command> {
    let mut seen = 0;
    move |activation| {
        seen += flush_results([activation]).len();
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => init.clone(),
            _ if seen == n => vec![complete()],
            _ => vec![],
        }
    }
}

/// Returns Worker runtimes that serve each Store under its name.
fn runtimes<const N: usize>(stores: [(&str, Arc<dyn StreamStore>); N]) -> StreamRuntimes {
    let stores = stores.map(|(name, store)| {
        let runtime = StreamRuntime::new(store, StoreLimits::default());
        (name.to_string(), Arc::new(runtime))
    });
    StreamRuntimes::new(stores).unwrap()
}

/// Returns a starter for a Workflow whose Worker has `runtimes`.
fn starter(name: &str, runtimes: StreamRuntimes) -> CoreWfStarter {
    let mut starter = CoreWfStarter::new(name);
    starter.workflow_options.task_timeout = Some(TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    starter
}

/// Starts a Workflow whose Worker serves a Store with the empty Streams `ids` as [`STORE`].
async fn start(name: &str, ids: &[&str]) -> (Arc<MemoryStore>, TestRun) {
    start_with(name, ids, StreamSettings::default(), TASK_TIMEOUT).await
}

async fn start_with(
    name: &str,
    ids: &[&str],
    settings: StreamSettings,
    task_timeout: Duration,
) -> (Arc<MemoryStore>, TestRun) {
    let store = MemoryStore::with_streams(ids).await;
    let runtimes = runtimes([(STORE, store.clone())]).with_settings(settings);
    let mut starter = starter(name, runtimes);
    starter.workflow_options.task_timeout = Some(task_timeout);
    (store, TestRun::start(starter).await)
}

/// Awaits `run`, and fails a stuck test after 60 seconds.
async fn bounded<T>(run: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("The test is stuck")
}

/// Returns the next activation of `worker`, and prints it. If a test gets stuck, its output shows
/// how far the run got.
async fn poll(worker: &Worker) -> WorkflowActivation {
    let activation = bounded(worker.poll_workflow_activation()).await.unwrap();
    println!("{activation}");
    activation
}

/// Completes the outstanding activation of run `run_id` with `commands`.
async fn respond(worker: &Worker, run_id: &str, commands: Vec<Command>) {
    let completion = WorkflowActivationCompletion::from_cmds(run_id, commands);
    bounded(worker.complete_workflow_activation(completion))
        .await
        .unwrap();
}

/// Completes the next activation of `worker` with the commands of `workflow`, and returns it.
async fn step(
    worker: &Worker,
    workflow: impl FnOnce(&WorkflowActivation) -> Vec<Command>,
) -> WorkflowActivation {
    let activation = poll(worker).await;
    respond(worker, &activation.run_id, workflow(&activation)).await;
    activation
}

/// A Workflow on the dev server, with the Worker that runs it. The test takes the place of lang, so
/// it polls each activation and completes it with commands.
struct TestRun {
    starter: CoreWfStarter,
    core: Arc<Worker>,
    client: Client,
    handle: UntypedWorkflowHandle<Client>,
    run_id: String,
}

impl TestRun {
    async fn start(mut starter: CoreWfStarter) -> Self {
        let core = starter.get_core_worker().await;
        let client = starter.get_core_client().await;
        let run_id = starter.start_wf().await;
        let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
        Self {
            starter,
            core,
            client,
            handle,
            run_id,
        }
    }

    async fn poll(&self) -> WorkflowActivation {
        poll(&self.core).await
    }

    async fn respond(&self, commands: Vec<Command>) {
        respond(&self.core, &self.run_id, commands).await;
    }

    /// Fails the outstanding activation.
    async fn fail(&self, message: &str, cause: Option<WorkflowTaskFailedCause>) {
        let failed = WorkflowActivationCompletion::fail(&self.run_id, message.into(), cause);
        self.core
            .complete_workflow_activation(failed)
            .await
            .unwrap();
    }

    /// Completes the next activation with the commands of `workflow`, and returns it.
    async fn step(
        &self,
        workflow: impl FnOnce(&WorkflowActivation) -> Vec<Command>,
    ) -> WorkflowActivation {
        step(&self.core, workflow).await
    }

    /// Steps up to the activation that has `job`, by [`job_name`]. Returns the activations.
    async fn until(
        &self,
        job: &str,
        mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
    ) -> Vec<WorkflowActivation> {
        let mut activations = vec![];
        loop {
            let activation = self.step(&mut workflow).await;
            assert!(!is_eviction(&activation), "{activation:?}");
            let found = summary(&activation).iter().any(|name| name == job);
            activations.push(activation);
            if found {
                return activations;
            }
        }
    }

    /// Steps until `workflow` completes the Workflow or the run leaves the cache. Returns the
    /// activations.
    async fn drive(
        &self,
        mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
    ) -> Vec<WorkflowActivation> {
        let mut activations = vec![];
        loop {
            let activation = self.poll().await;
            let commands = workflow(&activation);
            let ends = commands.contains(&complete()) || is_eviction(&activation);
            self.respond(commands).await;
            activations.push(activation);
            if ends {
                return activations;
            }
        }
    }

    /// Completes the next activation, which must be an eviction.
    async fn evicted(&self) {
        let evicted = self.step(|_| vec![]).await;
        assert!(is_eviction(&evicted), "{evicted:?}");
    }

    /// Evicts the run, which must have no outstanding activation.
    async fn evict(&self) {
        self.core.request_workflow_eviction(&self.run_id);
        let evicted = self.step(|_| vec![]).await;
        let reason = eviction_reason(&evicted);
        assert_eq!(reason, Some(EvictionReason::LangRequested));
    }

    /// Sends `commands` to Core before the completion of the outstanding activation.
    fn hand_over(&self, commands: impl IntoIterator<Item = Command>) {
        let commands = commands.into_iter().map(Into::into).collect();
        self.core.submit_stream_commands(&self.run_id, commands);
    }

    /// Returns the activity id and the task token of the next Local Activity that starts.
    async fn next_local_activity(&self) -> (String, Vec<u8>) {
        let task = bounded(self.core.poll_activity_task()).await.unwrap();
        let Some(activity_task::Variant::Start(start)) = task.variant else {
            panic!("expected a Local Activity start, received {task:?}");
        };
        (start.activity_id, task.task_token)
    }

    async fn end_local_activity(&self, task_token: Vec<u8>, result: ActivityExecutionResult) {
        let done = ActivityTaskCompletion {
            task_token,
            result: Some(result),
        };
        self.core.complete_activity_task(done).await.unwrap();
    }

    async fn signal(&self, name: &str) {
        let options = WorkflowSignalOptions::default();
        self.handle
            .signal(UntypedSignal::new(name), RawValue::empty(), options)
            .await
            .unwrap();
    }

    /// Sends Update `name`, which is also its id, and waits for its result.
    async fn update(&self, name: &str) -> Result<RawValue, WorkflowUpdateError> {
        let mut options = WorkflowExecuteUpdateOptions::default();
        options.update_id = Some(name.to_string());
        let update = UntypedUpdate::new(name);
        bounded(
            self.handle
                .execute_update(update, RawValue::empty(), options),
        )
        .await
    }

    /// Sends Update `name`, and steps until the run leaves the cache with the Update still open.
    async fn update_until_evicted(
        &self,
        name: &str,
        workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
    ) {
        tokio::select! {
            _ = self.drive(workflow) => {}
            result = self.update(name) => panic!("The Update ended with {result:?}"),
        }
    }

    async fn query(&self) {
        let query = UntypedQuery::<UntypedWorkflow>::new("q");
        let options = WorkflowQueryOptions::default();
        let answer = self.handle.query(query, RawValue::empty(), options);
        bounded(answer).await.unwrap();
    }

    async fn history(&self) -> History {
        self.starter.get_history().await
    }

    /// Waits until the History has `count` events of `event_type`. The fetch long-polls the server
    /// for each new event.
    async fn wait_for_events(&self, event_type: EventType, count: usize) {
        let options = WorkflowFetchHistoryOptions::builder()
            .wait_new_event(true)
            .build();
        let mut events = self.handle.fetch_history(options);
        let mut seen = 0;
        while seen < count {
            let event = bounded(events.next()).await.expect("The History ended");
            seen += usize::from(event.unwrap().event_type() == event_type);
        }
    }
}

/// Returns the reason of the eviction in `activation`, if it has one.
fn eviction_reason(activation: &WorkflowActivation) -> Option<EvictionReason> {
    match &activation.jobs[0].variant {
        Some(Job::RemoveFromCache(eviction)) => Some(eviction.reason()),
        _ => None,
    }
}

fn is_eviction(activation: &WorkflowActivation) -> bool {
    eviction_reason(activation).is_some()
}

/// Returns a short name for `job`, such as `init`, `flush 3`, `local 2` or `signal go`.
fn job_name(job: &Job) -> String {
    match job {
        Job::InitializeWorkflow(_) => "init".to_string(),
        Job::ResolveStreamFlush(flush) => format!("flush {}", flush.seq),
        Job::ResolveActivity(local) => format!("local {}", local.seq),
        Job::FireTimer(timer) => format!("timer {}", timer.seq),
        Job::SignalWorkflow(signal) => format!("signal {}", signal.signal_name),
        Job::DoUpdate(update) => format!("update {}", update.name),
        Job::QueryWorkflow(_) => "query".to_string(),
        Job::RemoveFromCache(_) => "evict".to_string(),
        Job::UpdateRandomSeed(_) => "reseed".to_string(),
        other => panic!("unexpected job {other:?}"),
    }
}

/// Returns the [`job_name`] of each job of `activation`.
fn summary(activation: &WorkflowActivation) -> Vec<String> {
    let jobs = activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref());
    jobs.map(job_name).collect()
}

fn summaries(activations: &[WorkflowActivation]) -> Vec<Vec<String>> {
    activations.iter().map(summary).collect()
}

fn flush_results<'a>(
    activations: impl IntoIterator<Item = &'a WorkflowActivation>,
) -> Vec<ResolveStreamFlush> {
    let jobs = activations
        .into_iter()
        .flat_map(|activation| &activation.jobs);
    jobs.filter_map(|job| match &job.variant {
        Some(Job::ResolveStreamFlush(result)) => Some(result.clone()),
        _ => None,
    })
    .collect()
}

fn flushed(seq: u32, last_offset: Vec<u8>) -> ResolveStreamFlush {
    ResolveStreamFlush {
        seq,
        status: Some(resolve_stream_flush::Status::Flushed(StreamFlushed {
            last_offset,
        })),
    }
}

/// Returns the reason and the message of the failure of `result`, or panics if it succeeded.
fn failure_of(result: &ResolveStreamFlush) -> (Reason, &str) {
    let Some(resolve_stream_flush::Status::Failed(failure)) = &result.status else {
        panic!("{result:?} didn't fail");
    };
    (failure.reason(), &failure.message)
}

fn count_of(history: &History, event_type: EventType) -> usize {
    let events = history.events.iter();
    events
        .filter(|event| event.event_type() == event_type)
        .count()
}

/// Returns the cause and the failure message of the only failed Workflow Task in `history`.
fn task_failure(history: &History) -> (WorkflowTaskFailedCause, String) {
    let events = history.events.iter();
    let mut failures = events.filter_map(|event| match &event.attributes {
        Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed),
        _ => None,
    });
    let failed = failures.next().expect("No Workflow Task failed");
    assert_eq!(failures.next(), None);
    let failure = failed.failure.clone().unwrap_or_default();
    (failed.cause(), failure.message)
}

/// Returns the Stream markers of each completed Workflow Task in `history`, in event order.
fn markers_by_task(history: &History) -> Vec<Vec<StreamFlushMarkerData>> {
    let mut tasks: Vec<Vec<StreamFlushMarkerData>> = vec![];
    for event in &history.events {
        match &event.attributes {
            Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => tasks.push(vec![]),
            Some(Attributes::MarkerRecordedEventAttributes(marker))
                if marker.marker_name == STREAM_FLUSH_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                let marker = StreamFlushMarkerData::from_json_payload(data).unwrap();
                tasks.last_mut().unwrap().push(marker);
            }
            _ => {}
        }
    }
    tasks
}

fn flush_markers(history: &History) -> Vec<StreamFlushMarkerData> {
    markers_by_task(history).into_iter().flatten().collect()
}

/// Returns the `seq` of `marker` and the index of the activation that delivers its result.
fn place(marker: &StreamFlushMarkerData) -> (u32, u64) {
    (marker.seq, marker.activation_index)
}

/// Returns the marker with `seq` 0 for Stream `id` in [`STORE`]. `appended_through` is the
/// watermark of the Stream, `last_offset` is the offset of the last Record written to it, and
/// `counted` has the `seq` of each append that the marker counts. Each append has one Record.
fn core_flush_marker(
    id: &str,
    appended_through: u32,
    last_offset: &[u8],
    counted: &[u32],
) -> StreamFlushMarkerData {
    // Core hashes the `seq` and the number of Records of each append with 64-bit FNV-1a, each as
    // little-endian bytes. It records the hash most significant byte first.
    let numbers = counted.iter().flat_map(|seq| [*seq, 1]);
    let bytes = numbers.flat_map(u32::to_le_bytes);
    let hash = bytes.fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    StreamFlushMarkerData {
        seq: 0,
        stream_id: id.to_string(),
        store: STORE.to_string(),
        activation_index: 0,
        result: Some(stream_flush_marker_data::Result::Flushed(
            StreamFlushOffset {
                last_offset: last_offset.to_vec(),
            },
        )),
        appended_through,
        count: Some(u32::try_from(counted.len()).unwrap()),
        append_hash: hash.to_be_bytes().to_vec(),
    }
}

/// Replays `history` on a Worker with `runtimes`, and completes each activation with the commands
/// of `workflow`. Returns the activations before the eviction, and its reason.
async fn replay(
    history: &History,
    runtimes: StreamRuntimes,
    mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<WorkflowActivation>, EvictionReason) {
    let history = HistoryForReplay::new(history.clone(), "fake".to_owned());
    let mut config = integ_worker_config("stream_replay");
    config.stream_runtimes = runtimes;
    let input = ReplayWorkerInput::new(config, stream::iter([history]));
    let worker = init_replay_worker(input).unwrap();
    let mut activations = vec![];
    loop {
        let activation = step(&worker, |activation| match eviction_reason(activation) {
            Some(_) => vec![],
            None => workflow(activation),
        })
        .await;
        if let Some(reason) = eviction_reason(&activation) {
            return (activations, reason);
        }
        activations.push(activation);
    }
}

/// Asserts that a replay of `history` with no Stream runtime delivers the jobs and flush results of
/// `live` in the same activations.
async fn assert_replays(
    history: &History,
    workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
    live: &[WorkflowActivation],
) {
    let (replayed, evicted) = replay(history, StreamRuntimes::default(), workflow).await;
    assert_eq!(evicted, EvictionReason::LangRequested);
    let results = |activations: &[WorkflowActivation]| -> Vec<_> {
        let activations = activations.iter();
        activations
            .map(|activation| (summary(activation), flush_results([activation])))
            .collect()
    };
    assert_eq!(results(&replayed), results(live));
}

/// Asserts that a replay of `history` with `workflow` fails as nondeterministic.
async fn assert_nondeterministic(
    history: &History,
    workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) {
    let (_, evicted) = replay(history, StreamRuntimes::default(), workflow).await;
    assert_eq!(evicted, EvictionReason::Nondeterminism);
}

// Appends with no Store name go to the runtime under the empty name, and each Stream has its
// Records in command order. A replay Worker with no Stream runtime gives the same results.
#[tokio::test]
async fn appends_keep_their_order_and_replay_with_no_store() {
    let store = MemoryStore::with_streams(&["s", "t"]).await;
    let runtimes = runtimes([("", store.clone())]);
    let run = TestRun::start(starter("stream_append_order", runtimes)).await;
    let stream_of = |seq: u32| if seq % 2 == 1 { "s" } else { "t" };
    let appends = (1..=6).map(|seq| append_cmd("", seq, stream_of(seq)));
    let flushes = [(1, "s"), (2, "t"), (3, "u")];
    let flushes = flushes.map(|(seq, id)| flush_cmd("", seq, id));
    let init: Vec<_> = appends.chain(flushes).collect();
    let live = run.drive(completes_after(3, init.clone())).await;

    assert_eq!(store.bodies("s"), [1, 3, 5]);
    assert_eq!(store.bodies("t"), [2, 4, 6]);
    let mut results = flush_results(&live);
    results.sort_by_key(|result| result.seq);
    assert_eq!(results[0], flushed(1, store.offset("s", 2)));
    assert_eq!(results[1], flushed(2, store.offset("t", 2)));
    assert_eq!(results[2], flushed(3, vec![]));
    // Core sends the appends of the completion to a Stream in one call, and counts the Records of
    // each Stream separately.
    assert_eq!(store.called("s"), [[1, 3, 5]]);
    assert_eq!(store.called("t"), [[2, 4, 6]]);
    let requests = store.requests().into_iter();
    let sequences = requests.map(|(request, _)| request.sequence);
    assert_eq!(Vec::from_iter(sequences), [1, 1]);

    // Core sent every append in the run's first Workflow Task, so each Record has the Producer of
    // that Workflow Task as the server recorded it.
    let history = run.history().await;
    let Some(Attributes::WorkflowTaskScheduledEventAttributes(scheduled)) =
        &history.events[1].attributes
    else {
        panic!("{history:?}");
    };
    let started = &history.events[2];
    let producer = Producer {
        kind: Some(ProducerKind::Workflow(WorkflowProducer {
            namespace: run.core.get_config().namespace.clone(),
            workflow_id: run.starter.get_wf_id().to_string(),
            run_id: run.run_id.clone(),
            // No Workflow Task completed before the first one.
            workflow_task_id: 0,
            attempt: Some(WorkflowTaskAttempt {
                started_event_id: started.event_id,
                attempt: scheduled.attempt,
                started_time: started.event_time,
            }),
        })),
    };
    for record in [store.records("s"), store.records("t")].concat() {
        assert_eq!(record.producer.as_ref(), Some(&producer));
    }
    // Each flush has a marker with the activation that delivered its result, and the markers are in
    // the order of the results.
    //
    // The flushes report on every append, so no completion records a marker with `seq` 0.
    let mut expected: Vec<(u32, u64)> = vec![];
    for (activation, index) in live.iter().zip(0..) {
        let results = flush_results([activation]);
        expected.extend(results.iter().map(|result| (result.seq, index)));
    }
    let recorded: Vec<_> = flush_markers(&history).iter().map(place).collect();
    assert_eq!(recorded, expected);
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);

    assert_replays(&history, completes_after(3, init.clone()), &live).await;
    let with = |index: usize, command: Command| {
        let mut commands = init.clone();
        commands[index] = command;
        commands
    };
    let changes = [
        with(6, flush_cmd("", 1, "t")),
        with(6, flush_cmd(STORE, 1, "s")),
        [&init[..6], &[append_cmd("", 7, "s")], &init[6..]].concat(),
        [&init[..4], &init[5..]].concat(),
        // Each Stream keeps its number of appends and its last one, so only the hash differs.
        [
            &init[..1],
            &[append_cmd("", 2, "s"), append_cmd("", 3, "t")],
            &init[3..],
        ]
        .concat(),
        with(8, flush_cmd("", 3, "v")),
        init[..6].to_vec(),
        [&init[..], &[complete()]].concat(),
    ];
    for changed in changes {
        println!("Replaying {changed:?}");
        assert_nondeterministic(&history, completes_after(3, changed)).await;
    }
}

// A replay of a Workflow that is still open writes nothing to the Store.
//
// The History of such a Workflow ends in a Workflow Task that no Worker completed, and Core treats
// that Workflow Task as live. If a replay Worker sent its appends, a replay of a running Workflow
// would add Records to its Stream.
#[tokio::test]
async fn a_replay_of_an_open_workflow_writes_nothing() {
    let (store, run) = start("replay_of_open_workflow", &["s"]).await;
    let workflow = script([
        ("init", vec![append(1, "s"), flush(1, "s")]),
        ("signal go", vec![append(2, "s"), flush(2, "s")]),
    ]);
    run.until("flush 1", &workflow).await;
    run.signal("go").await;
    run.wait_for_events(EventType::WorkflowTaskScheduled, 2)
        .await;
    let runtimes = runtimes([(STORE, store.clone())]);
    let (replayed, _) = replay(&run.history().await, runtimes, &workflow).await;

    let expected = [["init"], ["flush 1"], ["signal go"]];
    assert_eq!(summaries(&replayed), expected);
    // The only request is the one of the first run.
    assert_eq!(store.requests().len(), 1);
}

// If a Stream doesn't exist, the appends to it stay pending. Once something creates the Stream, the
// Store writes them in order.
//
// The Store refuses the call with appends 1 and 2, and then the call with append 1 alone, with
// `NotFound`. Append 3 of the next Workflow Task waits, so Core makes no call for it. Flushes 1 and
// 2 fail with the refusal of append 1.
#[tokio::test]
async fn a_stream_created_after_a_refusal_gets_the_pending_appends_in_order() {
    let (store, run) = start("stream_created_after_refusal", &[]).await;
    let workflow = script([
        ("init", vec![append(1, "s"), append(2, "s"), flush(1, "s")]),
        ("signal a", vec![append(3, "s"), flush(2, "s")]),
        ("signal b", vec![append(4, "s"), flush(3, "s")]),
        ("flush 3", vec![complete()]),
    ]);
    let mut live = run.until("flush 1", &workflow).await;
    run.signal("a").await;
    live.extend(run.until("flush 2", &workflow).await);
    let mut requests = store.requests();
    requests.dedup();
    store.create("s").await;
    run.signal("b").await;
    live.extend(run.drive(&workflow).await);

    // Each retry after a backoff has append 1 alone, so `dedup` leaves two requests.
    assert_eq!(requests.len(), 2, "{requests:?}");
    let called = store.called("s");
    assert_eq!(called[..2], [vec![1, 2], vec![1]]);
    // Appends 2 to 4 are from three Workflow Tasks, so each one has a separate call.
    assert_eq!(called[called.len() - 3..], [[2], [3], [4]]);
    let results = flush_results(&live);
    let refused = (Reason::NotFound, "Nobody created the Stream");
    assert_eq!(failure_of(&results[0]), refused);
    assert_eq!(failure_of(&results[1]), refused);
    assert_eq!(results[2], flushed(3, store.offset("s", 3)));
    assert_eq!(store.bodies("s"), [1, 2, 3, 4]);
    assert_replays(&run.history().await, &workflow, &live).await;
}

// Core makes one call at a time for a Stream. The appends of one Workflow Task go in one call, and
// the append of the next Workflow Task waits for that call.
//
// The Store writes append 5 to Stream `t`, so Core had each append to `s` by then.
#[tokio::test]
async fn a_stream_gets_one_call_at_a_time_with_the_appends_of_one_workflow_task() {
    let (store, run) = start("one_call_at_a_time", &["s", "t"]).await;
    store.hold_stream("s");
    let workflow = script([
        ("init", vec![append(1, "s"), append(2, "s"), append(3, "s")]),
        (
            "signal go",
            vec![append(4, "s"), append(5, "t"), flush(1, "s")],
        ),
        ("flush 1", vec![complete()]),
    ]);
    run.step(&workflow).await;
    run.signal("go").await;
    run.step(&workflow).await;
    store
        .wait_until(|store| store.records("t").len() == 1)
        .await;
    assert_eq!(store.called("s"), [[1, 2, 3]]);
    store.release_stream("s");
    run.drive(&workflow).await;

    assert_eq!(store.called("s"), [vec![1, 2, 3], vec![4]]);
    assert_eq!(store.bodies("s"), [1, 2, 3, 4]);
}

// Core ends a call at an append that a flush waits for, and at the Record limit of the
// `StoreLimits`. Flush 1 then returns the offset of append 3, and not the one of append 4.
#[tokio::test]
async fn a_call_ends_at_a_flush_and_at_the_store_limits() {
    let store = MemoryStore::with_streams(&["s"]).await;
    let limits = StoreLimits::default().with_max_batch_records(2).unwrap();
    let runtime = Arc::new(StreamRuntime::new(store.clone(), limits));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]).unwrap();
    let run = TestRun::start(starter("call_ends_at_flush_and_limits", runtimes)).await;
    let appends = |seqs: std::ops::RangeInclusive<u32>| seqs.map(|seq| append(seq, "s"));
    let init: Vec<_> = appends(1..=3)
        .chain([flush(1, "s")])
        .chain(appends(4..=6))
        .chain([flush(2, "s")])
        .collect();
    let results = flush_results(&run.drive(completes_after(2, init)).await);

    let expected = [
        flushed(1, store.offset("s", 2)),
        flushed(2, store.offset("s", 5)),
    ];
    assert_eq!(results, expected);
    assert_eq!(
        store.called("s"),
        [vec![1, 2], vec![3], vec![4, 5], vec![6]]
    );
    let requests = store.requests().into_iter();
    let sequences = requests.map(|(request, _)| request.sequence);
    assert_eq!(Vec::from_iter(sequences), [1, 3, 4, 6]);
}

// A Store can take fewer Records in one call than its `StoreLimits` say. It refuses the call with
// appends 1 to 3 as `TooLarge`. Core then makes one call for each append, so the Stream gets every
// Record in order, and no flush fails.
#[tokio::test]
async fn a_store_with_lower_limits_gets_one_call_for_each_append() {
    let (store, run) = start("store_with_lower_limits", &["s"]).await;
    store.refuse_over(1);
    let init = vec![
        append(1, "s"),
        append(2, "s"),
        append(3, "s"),
        flush(1, "s"),
    ];
    let results = flush_results(&run.drive(completes_after(1, init)).await);

    assert_eq!(results, [flushed(1, store.offset("s", 2))]);
    assert_eq!(
        store.called("s"),
        [vec![1, 2, 3], vec![1], vec![2], vec![3]]
    );
    assert_eq!(store.bodies("s"), [1, 2, 3]);
}

// A replay that groups the appends in other calls writes each Record once.
//
// The Store writes appends 1 and 2 in one call, and Core doesn't get the response. History then has
// no result for them, and the new run sends them with append 3 in one call. The Store writes only
// the Record of append 3.
#[tokio::test]
async fn a_replay_with_other_calls_writes_each_record_once() {
    let (store, run) = start("replay_with_other_calls", &["s"]).await;
    let workflow = script([
        ("init", vec![append(1, "s"), append(2, "s"), append(3, "s")]),
        ("signal go", vec![flush(1, "s")]),
        ("flush 1", vec![complete()]),
    ]);
    let init = run.poll().await;
    let mut commands = workflow(&init);
    store.hold_stream("s");
    store.lose_next_response();
    run.hand_over(commands.drain(..2));
    store.wait_until(|store| store.pending_calls() == 1).await;
    store.release_one("s");
    store.wait_for_answers(1).await;
    assert_eq!(store.bodies("s"), [1, 2]);
    run.respond(commands).await;
    run.evict().await;
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("s");
    run.signal("go").await;
    let results = flush_results(&run.drive(&workflow).await);

    let called = store.called("s");
    assert_eq!(called.first(), Some(&vec![1, 2]));
    assert_eq!(called.last(), Some(&vec![1, 2, 3]));
    assert_eq!(store.bodies("s"), [1, 2, 3]);
    assert_eq!(results, [flushed(1, store.offset("s", 2))]);
}

// Core sends a refused append again after a backoff, with no flush and no new Workflow Task.
#[tokio::test]
async fn the_backoff_writes_a_refused_append_with_no_flush() {
    let (store, run) = start("backoff_with_no_flush", &[]).await;
    run.step(|_| vec![append(1, "s")]).await;
    store.wait_for_answers(1).await;
    store.create("s").await;
    store
        .wait_until(|store| store.records("s").len() == 1)
        .await;

    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskScheduled), 1);
}

// If the Store refuses a call that was in flight when a flush started to wait, Core sends the
// append again immediately. The flush doesn't fail, because the cause of the refusal can be gone.
//
// Core sends append 2 to the Store after it handles flush 1, so flush 1 waits by then.
#[tokio::test]
async fn a_flush_gets_one_more_call_for_an_append_that_was_in_flight() {
    let (store, run) = start("one_more_call_for_flush", &["s", "t"]).await;
    store.hold_stream("s");
    run.poll().await;
    run.hand_over([append(1, "s")]);
    store.wait_until(|store| store.pending_calls() == 1).await;
    run.respond(vec![flush(1, "s"), append(2, "t")]).await;
    store
        .wait_until(|store| store.records("t").len() == 1)
        .await;
    store.refuse_next(StreamError::new(AnyReason::Unsupported, "refused"));
    store.release_stream("s");
    let results = flush_results(&run.drive(completes_after(1, vec![])).await);

    assert_eq!(results, [flushed(1, store.offset("s", 0))]);
    assert_eq!(store.called("s"), [[1], [1]]);
}

// A flush doesn't fail with a refusal from before it started to wait.
//
// Flush 1 fails while the activation is outstanding. Core applies the failure after it handles
// flush 2, and the Store writes append 1 for flush 2.
#[tokio::test]
async fn a_failure_reaches_no_flush_that_started_to_wait_after_it() {
    let (store, run) = start("failure_before_flush", &[]).await;
    run.poll().await;
    run.hand_over([append(1, "s"), flush(1, "s")]);
    // Core sends append 1 again when flush 1 starts to wait.
    store.wait_for_answers(2).await;
    store.create("s").await;
    run.respond(vec![flush(2, "s")]).await;
    let results = flush_results(&run.drive(completes_after(2, vec![])).await);

    assert_eq!(failure_of(&results[0]).0, Reason::NotFound);
    assert_eq!(results[1], flushed(2, store.offset("s", 0)));
}

// A Stream has the appends of a run in command order, each one time.
//
// Each seed runs 3 to 5 Workflow Tasks with 1 to 3 appends, and with a flush in half of them.
// Before each Workflow Task, one of these things happens:
//
// - The Store starts to refuse the appends.
// - The Store accepts the appends again, and loses the response of the next write.
// - The run leaves the cache.
//
// After each Workflow Task, the Stream has the first appends of the run. After the last one, the
// Store accepts the appends, and the last flush succeeds.
#[tokio::test]
async fn a_stream_has_the_appends_of_a_run_in_order() {
    for seed in 0..10 {
        println!("Seed {seed}");
        let mut rng = StdRng::seed_from_u64(seed);
        let (store, run) = start("random_appends", &["s"]).await;
        let (mut appends, mut flushes) = (0, 0);
        let signals = ["signal 1", "signal 2", "signal 3", "signal 4", "signal 5"];
        let tasks = signals.map(|signal| {
            let first = appends + 1;
            appends += rng.random_range(1..=3);
            let mut commands: Vec<_> = (first..=appends).map(|seq| append(seq, "s")).collect();
            if rng.random_bool(0.5) {
                flushes += 1;
                commands.push(flush(flushes, "s"));
            }
            (signal, commands)
        });
        let count = rng.random_range(3..=5);
        // A lost response can fail flush 6, and flush 7 then waits for the same append.
        let last = script([
            ("signal end", vec![flush(6, "s")]),
            ("flush 6", vec![flush(7, "s")]),
            ("flush 7", vec![complete()]),
        ]);
        let of_signals = script(tasks.clone());
        let workflow =
            |activation: &WorkflowActivation| [of_signals(activation), last(activation)].concat();
        run.step(&workflow).await;
        let mut issued = 0;
        for (signal, commands) in &tasks[..count] {
            match rng.random_range(0..3) {
                0 => store.refuse_stream("s", StreamError::new(AnyReason::Unsupported, "refused")),
                1 => {
                    store.accept_stream("s");
                    store.lose_next_response();
                }
                _ => run.evict().await,
            }
            run.signal(signal.trim_start_matches("signal ")).await;
            run.until(signal, &workflow).await;
            let flush = commands.iter().find_map(|command| match command {
                Command::FlushStream(flush) => Some(format!("flush {}", flush.seq)),
                _ => None,
            });
            issued += commands.len() - usize::from(flush.is_some());
            if let Some(flush) = flush {
                run.until(&flush, &workflow).await;
            }
            let written = store.bodies("s");
            assert_eq!(written, Vec::from_iter(1..=written.len() as u32));
        }
        store.accept_stream("s");
        run.signal("end").await;
        let results = flush_results(&run.drive(&workflow).await);

        let expected = flushed(7, store.offset("s", issued - 1));
        assert_eq!(results.last(), Some(&expected));
        assert_eq!(store.bodies("s"), Vec::from_iter(1..=issued as u32));
    }
}

// Each flush that waits fails with the refusal of the oldest pending append of its Stream. After
// the Store wrote the appends, a flush returns the last offset of its Stream.
#[tokio::test]
async fn a_flush_returns_the_refusal_of_the_oldest_pending_append_or_the_last_offset() {
    let (store, run) = start("flush_refusal_and_offset", &["s", "t"]).await;
    let workflow = script([
        ("init", vec![append(1, "s"), flush(1, "s"), flush(2, "t")]),
        (
            "signal a",
            vec![
                append(2, "s"),
                append(3, "s"),
                flush(3, "s"),
                append(4, "s"),
                flush(4, "s"),
                append(5, "t"),
                flush(5, "t"),
            ],
        ),
        ("signal b", vec![flush(6, "s")]),
        ("flush 6", vec![complete()]),
    ]);
    // Core cuts a failure message at 4,096 bytes, which is inside a character here.
    let refused = StreamError::new(AnyReason::Unsupported, "€".repeat(2000));
    let mut live = run.until("flush 1", &workflow).await;
    store.refuse_stream("s", refused);
    run.signal("a").await;
    live.extend(run.until("flush 4", &workflow).await);
    store.accept_stream("s");
    run.signal("b").await;
    live.extend(run.drive(&workflow).await);

    assert_eq!(store.bodies("s"), [1, 2, 3, 4]);
    let mut results = flush_results(&live);
    results.sort_by_key(|result| result.seq);
    let cut = "€".repeat(1364) + "...";
    for refused in results.drain(2..4) {
        assert_eq!(failure_of(&refused), (Reason::Unsupported, &cut[..]));
    }
    let expected = [
        flushed(1, store.offset("s", 0)),
        flushed(2, vec![]),
        flushed(5, store.offset("t", 0)),
        flushed(6, store.offset("s", 3)),
    ];
    assert_eq!(results, expected);
    assert_replays(&run.history().await, &workflow, &live).await;
}

// The Store panics in the call with appends 1 to 3. The flush doesn't fail, because the call has
// several appends. Core sends append 1 alone, and then appends 2 and 3 in one call. The Store
// returns no offset for that call, so the flush returns the offset of append 1.
#[tokio::test]
async fn a_store_panic_loses_no_append_and_an_append_with_no_offset_keeps_the_last_one() {
    let (store, run) = start("store_panic_and_no_offset", &["s"]).await;
    store.panic_once();
    store.omit_offset_from(2);
    let init = vec![
        append(1, "s"),
        append(2, "s"),
        append(3, "s"),
        flush(1, "s"),
    ];
    let results = flush_results(&run.drive(completes_after(1, init)).await);

    assert_eq!(store.bodies("s"), [1, 2, 3]);
    // `called` doesn't have the call that panicked.
    assert_eq!(store.called("s"), [vec![1], vec![2, 3]]);
    assert_eq!(results, [flushed(1, store.offset("s", 0))]);
}

// If a `FlushStream` has no marker in History, a new run resolves it from the append results that
// History has. The Workflow code of the first run had no flush, and the new run adds two:
//
// - Flush 1 returns no offset. History has one offset for the Stream, which is the offset of
//   append 2. A reader that starts after it would miss the Record of append 2.
// - Flush 2 waits for append 3, which was pending when the first run left the cache.
#[tokio::test]
async fn flushes_that_a_new_run_adds_take_their_results_from_history() {
    let (store, run) = start("flushes_added_in_new_run", &["s"]).await;
    run.poll().await;
    // Lang sends the appends before the completion, so the marker of the completion has their
    // results.
    run.hand_over([append(1, "s"), append(2, "s")]);
    store.wait_for_answers(1).await;
    store.hold_stream("s");
    run.respond(vec![append(3, "s")]).await;
    run.evict().await;
    store.wait_until(|store| store.pending_calls() == 0).await;
    run.signal("go").await;
    let init = vec![
        append(1, "s"),
        flush(1, "s"),
        append(2, "s"),
        append(3, "s"),
        flush(2, "s"),
    ];
    let mut workflow = completes_after(2, init);
    let first = flush_results(&run.until("flush 1", &mut workflow).await);
    store.release_stream("s");
    let second = flush_results(&run.drive(&mut workflow).await);

    let marker = core_flush_marker("s", 2, &store.offset("s", 1), &[1, 2, 3]);
    assert_eq!(markers_by_task(&run.history().await)[0], [marker]);
    assert_eq!(first, [flushed(1, vec![])]);
    assert_eq!(second, [flushed(2, store.offset("s", 2))]);
    assert_eq!(store.bodies("s"), [1, 2, 3]);
}

// A new run counts the two Records of append 1, though History has its result and the run doesn't
// send it. Append 2 then has the same `sequence` as in the first run.
//
// If the run didn't count them, append 2 would have the `sequence` of append 1. The Store would
// take it for a repeat, and the Stream would miss its Record. For the same reason, a replay fails
// if append 1 has another number of Records than in the first run.
#[tokio::test]
async fn a_new_run_counts_the_records_that_history_has_results_for() {
    let (store, run) = start("sequence_on_new_run", &["s"]).await;
    let appends = |bodies: &[u32]| {
        let bodies = bodies.iter();
        let bodies = bodies.map(|body| Payload::from(body.to_be_bytes().to_vec()));
        script([
            (
                "init",
                vec![append_bodies(bodies.collect()), append(2, "s")],
            ),
            ("signal go", vec![flush(1, "s")]),
            ("flush 1", vec![complete()]),
        ])
    };
    let workflow = appends(&[10, 11]);
    let init = run.poll().await;
    let mut commands = workflow(&init);
    // The marker of the completion has the result of append 1, and none for append 2.
    run.hand_over(commands.drain(..1));
    store.wait_for_answers(1).await;
    store.hold_stream("s");
    run.respond(commands).await;
    run.evict().await;
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("s");
    run.signal("go").await;
    run.drive(&workflow).await;

    assert_eq!(store.bodies("s"), [10, 11, 2]);
    let requests = store.requests();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(requests[1], requests[2]);
    assert_eq!(requests[2].0.sequence, 3);
    let history = run.history().await;
    for changed in [&[10][..], &[10, 11, 12]] {
        assert_nondeterministic(&history, appends(changed)).await;
    }
}

// The Store writes the first append of a Producer, even if its `sequence` is above 1.
//
// A Workflow reset starts a run with a new run id, so its Producers are new to the Store. The reset
// point is after Workflow Task 1, whose marker has the result of append 1 and none for append 2.
// The new run then sends only append 2. The first run wrote append 2 too, so the Stream has two
// Records of it.
#[tokio::test]
async fn a_run_after_a_reset_starts_with_a_sequence_above_1() {
    let (store, mut run) = start("sequence_after_reset", &["s"]).await;
    let workflow = script([
        ("init", vec![append(1, "s"), append(2, "s")]),
        ("signal go", vec![flush(1, "s")]),
        ("flush 1", vec![complete()]),
    ]);
    let init = run.poll().await;
    let mut commands = workflow(&init);
    run.hand_over(commands.drain(..1));
    store.wait_for_answers(1).await;
    store.hold_stream("s");
    run.respond(commands).await;
    store.release_stream("s");
    run.signal("go").await;
    run.drive(&workflow).await;
    run.evicted().await;

    // The new run starts with the events before the completion of the last Workflow Task.
    let history = run.history().await;
    let mut events = history.events.iter().rev();
    let completed = events.find(|event| event.event_type() == EventType::WorkflowTaskCompleted);
    let reset = ResetWorkflowExecutionRequest {
        namespace: run.client.namespace(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: run.starter.get_wf_id().to_string(),
            run_id: run.run_id.clone(),
        }),
        workflow_task_finish_event_id: completed.unwrap().event_id,
        request_id: "reset".to_string(),
        ..Default::default()
    };
    let mut client = run.client.clone();
    let reset = client.reset_workflow_execution(reset.into_request()).await;
    let first_run = std::mem::replace(&mut run.run_id, reset.unwrap().into_inner().run_id);
    let results = flush_results(&run.drive(&workflow).await);

    let requests = store.requests().into_iter();
    let sent = requests.map(|(request, _)| match request.producer.unwrap().kind {
        Some(ProducerKind::Workflow(producer)) => (producer.run_id, request.sequence),
        other => panic!("{other:?} isn't a Workflow Producer"),
    });
    let expected = [
        (first_run.clone(), 1),
        (first_run, 2),
        (run.run_id.clone(), 2),
    ];
    assert_eq!(Vec::from_iter(sent), expected);
    assert_eq!(store.bodies("s"), [1, 2, 2]);
    assert_eq!(results, [flushed(1, store.offset("s", 2))]);
}

// An activation has its Local Activity results first and its flush results after them. The results
// of each kind keep the order that Core received them in, and a replay gives the same order.
//
// While the activation with flush 1 is outstanding, Core receives the results of flush 3, Local
// Activity 2, flush 2 and Local Activity 1, in this order. The completion of the activation then
// cancels Local Activity 3 and issues flush 4, whose appends all have a result. Core takes the
// results of these commands before the results that it received, so Local Activity 3 and flush 4
// are the first of their kind.
//
// The flushes resolve in the opposite order of their `seq`, so the replay has to take the order
// from the markers.
#[tokio::test]
async fn flush_results_come_after_local_activity_results_in_the_order_of_their_markers() {
    let (store, run) = start("local_activity_and_flush_order", &["s", "t", "u"]).await;
    store.hold_stream("t");
    store.hold_stream("u");
    let init = [
        [local_activity(1), local_activity(2)],
        [append(1, "s"), flush(1, "s")],
        [append(2, "t"), flush(2, "t")],
        [append(3, "u"), flush(3, "u")],
    ];
    let cancel = RequestCancelLocalActivity { seq: 3 }.into();
    let workflow = script([
        ("init", init.concat()),
        ("flush 1", vec![flush(4, "s"), local_activity(3), cancel]),
        ("local 1", vec![complete()]),
    ]);
    let init = run.step(&workflow).await;
    let started = [
        run.next_local_activity().await,
        run.next_local_activity().await,
    ];
    let task_tokens = HashMap::from(started);
    let first = run.poll().await;
    for (answers, stream, local) in [(2, "u", "2"), (3, "t", "1")] {
        store.release_stream(stream);
        store.wait_for_answers(answers).await;
        let done = ActivityExecutionResult::ok(vec![1].into());
        run.end_local_activity(task_tokens[local].clone(), done)
            .await;
    }
    run.respond(workflow(&first)).await;
    let live = [init, first, run.step(&workflow).await];

    let last = [
        "local 3", "local 2", "local 1", "flush 4", "flush 3", "flush 2",
    ];
    assert_eq!(summaries(&live), [&["init"][..], &["flush 1"], &last]);
    let history = run.history().await;
    let recorded: Vec<_> = flush_markers(&history).iter().map(place).collect();
    assert_eq!(recorded, [(1, 1), (4, 2), (3, 2), (2, 2)]);
    assert_replays(&history, &workflow, &live).await;
}

// If a run leaves the cache while a Local Activity runs, Core reports a completion with only the
// marker of append 1. The next run replays that marker, so it doesn't send append 1 again.
#[tokio::test]
async fn an_eviction_reports_the_marker_of_written_appends() {
    let (store, run) = start("eviction_reports_marker", &["s"]).await;
    let workflow = script([
        ("init", vec![append(1, "s"), local_activity(1)]),
        ("local 1", vec![complete()]),
    ]);
    run.step(&workflow).await;
    let (_, first) = run.next_local_activity().await;
    store.wait_for_answers(1).await;
    let cancelled = async {
        let task = bounded(run.core.poll_activity_task()).await.unwrap();
        let is_cancel = matches!(task.variant, Some(activity_task::Variant::Cancel(_)));
        assert!(is_cancel && task.task_token == first, "{task:?}");
        let result = ActivityExecutionResult::cancel_from_details(None);
        run.end_local_activity(first.clone(), result).await;
    };
    tokio::join!(run.evict(), cancelled);
    let replayed = run.step(&workflow).await;
    assert!(replayed.is_replaying, "{replayed:?}");
    let (_, next) = run.next_local_activity().await;
    run.end_local_activity(next, ActivityExecutionResult::ok(vec![1].into()))
        .await;
    assert_eq!(summary(&run.step(&workflow).await), ["local 1"]);

    assert_eq!(store.requests().len(), 1);
    let history = run.history().await;
    let marker = core_flush_marker("s", 1, &store.offset("s", 0), &[1]);
    assert_eq!(markers_by_task(&history)[0], [marker]);
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
}

// A replay resolves each flush in the same activation as the first run, though a rejected Update
// left no event in History.
//
// - Workflow Task 1 completes at its heartbeat, because the Store holds append 1.
// - Workflow Task 2 has an Update that Workflow code rejects.
// - Flush 2 belongs to the handler of a second Update, which Workflow code accepts.
#[tokio::test]
async fn flushes_around_updates_replay_as_the_first_run() {
    let settings = StreamSettings::default();
    let (store, run) = start_with(
        "flushes_around_updates",
        &["s"],
        settings,
        HEARTBEAT_TASK_TIMEOUT,
    )
    .await;
    store.hold_stream("s");
    let workflow = script([
        ("init", vec![append(1, "s"), flush(1, "s")]),
        ("update rejected", vec![reject("rejected")]),
        (
            "update accepted",
            vec![accept("accepted"), append(2, "s"), flush(2, "s")],
        ),
        ("flush 2", vec![complete_update("accepted"), complete()]),
    ]);
    let mut live = vec![run.step(&workflow).await];
    let updates = async {
        assert!(run.update("rejected").await.is_err());
        run.update("accepted").await.unwrap();
    };
    let drive = async {
        live.extend(run.until("update rejected", &workflow).await);
        store.release_stream("s");
        live.extend(run.drive(&workflow).await);
    };
    tokio::join!(updates, drive);

    let rejected = live.remove(1);
    assert_eq!(summary(&rejected), ["update rejected"]);
    let expected = [["init"], ["flush 1"], ["update accepted"], ["flush 2"]];
    assert_eq!(summaries(&live), expected);
    assert_replays(&run.history().await, &workflow, &live).await;
}

// If a Stream command isn't valid, Core fails its Workflow Task and doesn't call the Store. The
// cases are a repeated `seq`, an invalid Stream id, a Store with no runtime, an append with no
// Record and an append over the limits of its Store.
//
// The `seq` of an append is part of its request id. If two appends had the same `seq`, a Store
// would treat the second one as a retry of the first one, and wouldn't write it.
#[rstest::rstest]
#[case::append_seq_twice(
    vec![append(1, "s"), append(1, "s")],
    "Stream append has seq 1, and it must be greater than 1"
)]
#[case::append_no_record(
    vec![append_bodies(vec![])],
    "Stream append 1 is invalid: The batch has no Record"
)]
#[case::append_over_the_record_limit(
    vec![append_bodies(vec![Payload::default(), Payload::from(vec![0; 2 << 20])])],
    "Stream append 1 is invalid: Record 1 of the batch has"
)]
#[case::flush_seq_twice(
    vec![append(1, "s"), flush(1, "s"), flush(1, "s")],
    "Stream flush has seq 1, and it must be greater than 1"
)]
#[case::flush_no_stream_id(vec![flush(1, "")], "Stream flush 1 is invalid")]
#[case::flush_no_runtime(
    vec![flush_cmd("other", 1, "s")],
    "no Stream runtime for the Store `other`"
)]
#[tokio::test]
async fn a_stream_command_that_is_not_valid_fails_its_workflow_task(
    #[case] commands: Vec<Command>,
    #[case] message: &str,
) {
    let (store, run) = start("stream_command_not_valid", &["s"]).await;
    run.step(|_| commands).await;
    run.evicted().await;
    run.step(|_| vec![complete()]).await;

    let (cause, failure) = task_failure(&run.history().await);
    assert_eq!(cause, WorkflowTaskFailedCause::StreamFailure);
    assert!(failure.contains(message), "{failure}");
    assert_eq!(store.requests(), []);
}

// Core fails a Workflow Task with `StreamFailure` also when it rejects an append outside a
// completion. Workflow code changed after the first run, and its replay issues append 1 with a
// Record over the limit:
//
// - The replay ends in a Workflow Task that has only an Update, so Core holds the append.
// - Workflow code rejects the Update, and Core forces a new Workflow Task to send the append.
// - Core checks the append when that Workflow Task arrives, and fails the Workflow Task.
#[tokio::test]
async fn an_append_that_core_refuses_outside_a_completion_fails_with_the_stream_cause() {
    let (store, run) = start("append_refused_outside_completion", &["s"]).await;
    store.hold_stream("s");
    run.step(|_| vec![append(1, "s")]).await;
    run.evict().await;
    let changed = script([
        (
            "init",
            vec![append_bodies(vec![Payload::from(vec![0; 2 << 20])])],
        ),
        ("update rejected", vec![reject("rejected")]),
    ]);
    let rejected = async { assert!(run.update("rejected").await.is_err()) };
    tokio::join!(rejected, run.until("update rejected", &changed));
    run.evicted().await;

    let (cause, message) = task_failure(&run.history().await);
    assert_eq!(cause, WorkflowTaskFailedCause::StreamFailure);
    assert!(message.contains("Record 0 of the batch has"), "{message}");
    assert_eq!(store.requests().len(), 1);
}

// During a Store outage, a Worker with no Local Activity manager still completes the Workflow Task
// at its heartbeat. Such a Worker runs the Workflow Task heartbeat timer itself.
//
// - After `outage_deadline`, flush 1 fails with `StoreUnavailable`.
// - Append 1 stays pending. The Store writes it after the outage, and then append 2.
// - Flush 2 returns the offset of append 2.
#[tokio::test]
async fn a_store_outage_completes_the_task_at_its_heartbeat_with_no_local_activity_manager() {
    let store = MemoryStore::with_streams(&["s"]).await;
    store.hold_stream("s");
    // `outage_deadline` passes after the heartbeat of Workflow Task 1, at 16 s, and before the
    // heartbeat of Workflow Task 2, at 32 s.
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::from_secs(24))
        .build();
    let runtimes = runtimes([(STORE, store.clone())]).with_settings(settings);
    let mut starter = starter("store_outage_at_heartbeat", runtimes);
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    let run = TestRun::start(starter).await;
    let workflow = script([
        ("init", vec![append(1, "s"), flush(1, "s")]),
        ("flush 1", vec![append(2, "s"), flush(2, "s")]),
        ("flush 2", vec![complete()]),
    ]);
    run.step(&workflow).await;
    let failed = run.poll().await;
    // Append 1 is past the deadline, so flush 2 fails too unless Core gets the result of append 1
    // first.
    store.release_stream("s");
    store.wait_for_answers(1).await;
    run.respond(workflow(&failed)).await;
    let written = run.step(&workflow).await;

    let failed = flush_results([&failed]);
    assert_eq!(failure_of(&failed[0]).0, Reason::StoreUnavailable);
    let expected = [flushed(2, store.offset("s", 1))];
    assert_eq!(flush_results([&written]), expected);
    assert_eq!(store.requests().len(), 2);
    assert_eq!(store.bodies("s"), [1, 2]);
    // Workflow Task 1 completed at its heartbeat, and Workflow Task 2 ends the Workflow.
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 2);
    let marker = core_flush_marker("s", 0, &[], &[1]);
    assert_eq!(markers_by_task(&history)[0], [marker]);
}

// A new run sends the append that was pending when the previous run left the cache.
//
// An outage fails flush 1, and append 1 to Stream `s` stays pending. History has no result for
// append 1, so the next run sends it again with the same request id.
//
// The marker of flush 2 raises the watermark of its own Stream `t` only. If it also raised the
// watermark of `s`, the next run wouldn't send append 1, and the Stream would miss its Record.
#[tokio::test]
async fn a_new_run_sends_the_append_that_was_pending_after_an_outage() {
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::from_millis(100))
        .build();
    let ids = ["s", "t"];
    let (store, run) = start_with("pending_after_outage", &ids, settings, TASK_TIMEOUT).await;
    store.hold_stream("s");
    let workflow = script([
        ("init", vec![append(1, "s"), flush(1, "s")]),
        ("signal t", vec![append(2, "t"), flush(2, "t")]),
        ("signal s", vec![flush(3, "s")]),
        ("flush 3", vec![complete()]),
    ]);
    let mut live = run.until("flush 1", &workflow).await;
    run.signal("t").await;
    live.extend(run.until("flush 2", &workflow).await);
    run.evict().await;
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("s");
    run.signal("s").await;
    let next_run = flush_results(&run.drive(&workflow).await);

    assert_eq!(ids.map(|id| store.bodies(id)), [[1], [2]]);
    let mut expected = flush_results(&live);
    assert_eq!(failure_of(&expected[0]).0, Reason::StoreUnavailable);
    assert_eq!(expected[1..], [flushed(2, store.offset("t", 0))]);
    expected.push(flushed(3, store.offset("s", 0)));
    assert_eq!(next_run, expected);
    let requests = store.requests();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(requests[0], requests[2]);
    // The failure for an outage arrives in the Workflow Task of the append.
    let tasks = markers_by_task(&run.history().await);
    assert!(tasks[0].iter().any(|marker| marker.seq == 1), "{tasks:?}");
}

// If a Store panic ends the run's tokio task, flush 1 gets no result, and Core fails Workflow Task
// 1 at its heartbeat. The retry starts a new tokio task, which writes append 1.
#[tokio::test]
async fn a_task_that_ends_fails_the_workflow_task_at_its_heartbeat() {
    let settings = StreamSettings::default();
    let (store, run) =
        start_with("stream_task_ends", &["s"], settings, HEARTBEAT_TASK_TIMEOUT).await;
    store.panic_past_the_call();
    let init = vec![append(1, "s"), flush(1, "s")];
    run.drive(completes_after(1, init.clone())).await;
    let retry = run.drive(completes_after(1, init)).await;

    let expected = [flushed(1, store.offset("s", 0))];
    assert_eq!(flush_results(&retry), expected);
    assert_eq!(store.bodies("s"), [1]);
    let history = run.history().await;
    let (cause, _) = task_failure(&history);
    assert_eq!(
        cause,
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    );
    assert_eq!(count_of(&history, EventType::WorkflowTaskTimedOut), 0);
}

// Appends that lang sends before the completion reach the Store while the activation is still
// outstanding.
//
// Lang sends appends 1 and 2 to Core while the first activation is open, and the Store writes
// them. The completion then has the flush and append 3. History is the same as if the completion
// had all the commands, so a replay with no Store gives the same activations.
#[tokio::test]
async fn appends_handed_over_early_reach_the_store_before_the_completion() {
    let (store, run) = start("early_hand_off", &["s"]).await;
    let commands = vec![
        append(1, "s"),
        append(2, "s"),
        flush(1, "s"),
        append(3, "s"),
    ];
    let workflow = script([("init", commands), ("flush 1", vec![complete()])]);
    let init = run.poll().await;
    let mut commands = workflow(&init);
    run.hand_over(commands.drain(..2));
    store.wait_for_answers(1).await;
    assert_eq!(store.bodies("s"), [1, 2]);
    run.respond(commands).await;
    let live = [init, run.step(&workflow).await];

    assert_eq!(flush_results(&live), [flushed(1, store.offset("s", 1))]);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    assert_replays(&history, &workflow, &live).await;
    assert_eq!(store.bodies("s"), [1, 2, 3]);
}

// An append fails its Workflow Task in a run with Workflow Task chunking on, because a replay of
// such a run could deliver its flush results in other activations.
//
// The test completes the first two Workflow Tasks itself. The first completion leaves chunking on,
// and that sets the mode of the run. The second one asks to turn chunking off, with no effect.
//
// - In the `live` case, the append comes from a new Workflow Task.
// - In the `in_replay` case, it comes from a replayed Workflow Task, whose Workflow code changed
//   after the first run.
#[rstest::rstest]
#[case::live(["other", "go"])]
#[case::in_replay(["go", "other"])]
#[tokio::test]
async fn an_append_fails_its_workflow_task_in_a_run_with_chunking_on(#[case] signals: [&str; 2]) {
    let (store, run) = start("append_with_chunking_on", &["s"]).await;
    let mut client = run.client.clone();
    let namespace = client.namespace().to_owned();
    let task_queue = TaskQueue {
        name: run.starter.get_task_queue().to_owned(),
        ..Default::default()
    };
    // Core polls only once the test asks it for an activation, so the test takes these Workflow
    // Tasks.
    for (turns_chunking_off, name) in [false, true].into_iter().zip(signals) {
        let poll = PollWorkflowTaskQueueRequest {
            namespace: namespace.clone(),
            task_queue: Some(task_queue.clone()),
            identity: "older-sdk".to_owned(),
            ..Default::default()
        };
        let task = client.poll_workflow_task_queue(poll.into_request()).await;
        let flags = WorkflowTaskCompletedMetadata {
            core_used_flags: vec![CoreInternalFlags::DisableWorkflowTaskChunking as u32],
            ..Default::default()
        };
        let completion = RespondWorkflowTaskCompletedRequest {
            namespace: namespace.clone(),
            task_token: task.unwrap().into_inner().task_token,
            identity: "older-sdk".to_owned(),
            sdk_metadata: turns_chunking_off.then_some(flags),
            ..Default::default()
        };
        client
            .respond_workflow_task_completed(completion.into_request())
            .await
            .unwrap();
        run.signal(name).await;
    }
    run.drive(script([("signal go", vec![append(1, "s")])]))
        .await;

    assert_eq!(store.requests(), []);
    let (_, message) = task_failure(&run.history().await);
    assert!(message.contains("this run has it on"), "{message}");
}

// If Core rejects a command that lang sends before the completion, the Workflow Task fails when
// the activation completes.
//
// - The append that lang sent before the rejected command still reaches the Store.
// - Core drops the append that lang sent after it, and the one in the completion.
// - In the retry, Core ignores an append that lang sends while no activation is outstanding.
#[tokio::test]
async fn a_rejected_early_command_fails_the_workflow_task_at_completion() {
    let (store, run) = start("rejected_early_command", &["s"]).await;
    run.poll().await;
    let timer = StartTimer::default().into();
    run.hand_over([append(1, "s"), timer, append(2, "s")]);
    store.wait_for_answers(1).await;
    run.respond(vec![append(3, "s")]).await;
    run.evicted().await;
    run.step(|_| vec![]).await;
    run.hand_over([append(4, "s")]);
    run.signal("go").await;
    run.step(|_| vec![complete()]).await;

    assert_eq!(store.requests().len(), 1);
    let (_, message) = task_failure(&run.history().await);
    assert!(message.contains("isn't a Stream command"), "{message}");
}

// If lang sends a command that Core rejects, and then fails the activation as nondeterministic,
// Core drops the command. The Workflow fails as it would without the command.
#[tokio::test]
async fn a_failed_activation_drops_the_commands_handed_over_early() {
    let runtimes = runtimes([(STORE, MemoryStore::with_streams(&[]).await)]);
    let mut starter = CoreWfStarter::new("failed_activation_drops_early_commands");
    starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = runtimes.clone();
        config.workflow_failure_errors = HashSet::from([WorkflowErrorType::Nondeterminism]);
    });
    let run = TestRun::start(starter).await;
    run.poll().await;
    run.hand_over([StartTimer::default().into()]);
    let cause = WorkflowTaskFailedCause::NonDeterministicError;
    run.fail("changed", Some(cause)).await;
    run.wait_for_events(EventType::WorkflowExecutionFailed, 1)
        .await;

    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
}

// If Core still holds an append over `max_pending_append_bytes` at the heartbeat, it fails the
// Workflow Task. The retry writes each Record once.
//
// - The Store holds append 1. The limit is per Store, so append 2 to Store `other` doesn't wait.
// - Core holds append 3, which goes to the same Store as append 1. It also holds append 4 to
//   Store `other`, because the run holds every unsent call of the activation. Workflow Task 3
//   fails at its heartbeat.
// - The retry sends append 1 again with the same request id, and the Store writes it once.
#[tokio::test]
async fn appends_over_the_limit_fail_the_workflow_task_and_the_retry_writes_them_once() {
    let (store, other) = (
        MemoryStore::with_streams(&["s"]).await,
        MemoryStore::with_streams(&["t"]).await,
    );
    store.hold_stream("s");
    // The Records of appends 1 and 3 fit together. With their Producers they don't.
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(100)
        .build();
    let runtimes = runtimes([(STORE, store.clone()), ("other", other.clone())]);
    let mut starter = starter("pending_append_limit", runtimes.with_settings(settings));
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    let run = TestRun::start(starter).await;
    let completions = script([
        ("init", vec![append(1, "s")]),
        ("signal a", vec![append_cmd("other", 2, "t")]),
        ("signal b", vec![append_cmd("other", 4, "t")]),
        ("signal c", vec![complete()]),
    ]);
    let workflow = |activation: &WorkflowActivation| {
        if summary(activation) == ["signal b"] {
            run.hand_over([append(3, "s")]);
        }
        completions(activation)
    };
    run.step(&workflow).await;
    store.wait_until(|store| store.requests().len() == 1).await;
    run.signal("a").await;
    run.step(&workflow).await;
    other
        .wait_until(|other| other.records("t").len() == 1)
        .await;
    run.signal("b").await;
    run.step(&workflow).await;
    run.evicted().await;
    assert_eq!([store.requests().len(), other.requests().len()], [1, 1]);
    // The retry replays Workflow Tasks 1 and 2, and holds append 3 while append 1 is pending.
    run.until("signal b", &workflow).await;
    store.wait_until(|store| store.requests().len() == 2).await;
    store.release_stream("s");
    store
        .wait_until(|store| store.records("s").len() == 2)
        .await;
    other
        .wait_until(|other| other.records("t").len() == 2)
        .await;
    run.signal("c").await;
    run.step(&workflow).await;

    assert_eq!([store.bodies("s"), other.bodies("t")], [[1, 3], [2, 4]]);
    let history = run.history().await;
    let (cause, message) = task_failure(&history);
    assert_eq!(cause, WorkflowTaskFailedCause::StreamFailure);
    assert!(message.contains("Store `mem`"), "{message}");
    // The retry completes its Workflow Task once the Store writes append 1, so its marker for `s`
    // records that result.
    let retry = &markers_by_task(&history)[2];
    let of_s = retry.iter().find(|marker| marker.stream_id == "s").unwrap();
    assert!(of_s.appended_through >= 1, "{retry:?}");
}

// The pending append 1 fills the limit, so Core holds append 2. Core doesn't hold the flush, and
// Workflow code ends the Workflow after the refusal. If Core held the flush, the Workflow Task
// would fail at its heartbeat.
#[tokio::test]
async fn a_flush_fails_with_the_refusal_at_the_pending_append_limit() {
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    let (store, run) = start_with("refusal_at_the_limit", &["s"], settings, TASK_TIMEOUT).await;
    store.refuse_stream("s", StreamError::new(AnyReason::Unsupported, "refused"));
    let workflow = script([
        ("init", vec![append(1, "s")]),
        ("signal go", vec![append(2, "s"), flush(1, "s")]),
        ("flush 1", vec![complete()]),
    ]);
    run.step(&workflow).await;
    run.signal("go").await;
    let results = flush_results(&run.drive(&workflow).await);

    assert_eq!(failure_of(&results[0]), (Reason::Unsupported, "refused"));
    assert!(store.called("s").iter().all(|call| *call == [1]));
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
}

// The pending append 1 fills the limit, so Core holds append 2. The Store writes append 1 while
// lang has the activation that ends the Workflow. Core drops append 2 and doesn't send it after
// the end.
#[tokio::test]
async fn core_drops_a_held_append_when_the_workflow_ends() {
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    let (store, run) = start_with("held_append_at_the_end", &["s"], settings, TASK_TIMEOUT).await;
    store.hold_stream("s");
    let workflow = script([
        ("init", vec![append(1, "s")]),
        ("signal go", vec![append(2, "s"), local_activity(1)]),
        ("local 1", vec![complete()]),
    ]);
    run.step(&workflow).await;
    store.wait_until(|store| store.requests().len() == 1).await;
    run.signal("go").await;
    run.step(&workflow).await;
    let (_, task_token) = run.next_local_activity().await;
    run.end_local_activity(task_token, ActivityExecutionResult::ok(vec![1].into()))
        .await;
    let last = run.poll().await;
    store.release_stream("s");
    store.wait_for_answers(1).await;
    run.respond(workflow(&last)).await;
    run.evicted().await;

    assert_eq!(store.called("s"), [[1]]);
}

// If lang sends an append and then rejects an Update, Core fails the Workflow Task and doesn't
// call the Store. The Workflow Task has only the Update, and a rejected Update can't issue
// commands.
#[tokio::test]
async fn an_append_with_a_rejected_update_fails_the_workflow_task() {
    let (store, run) = start("append_with_rejected_update", &["s"]).await;
    let workflow = |activation: &WorkflowActivation| {
        if summary(activation) != ["update u"] {
            return vec![];
        }
        run.hand_over([append(1, "s")]);
        vec![reject("u")]
    };
    run.step(&workflow).await;
    // The Update comes after Workflow Task 1, so it has a separate Workflow Task.
    run.update_until_evicted("u", &workflow).await;

    assert_eq!(store.requests(), []);
    let (cause, _) = task_failure(&run.history().await);
    assert_eq!(cause, WorkflowTaskFailedCause::NonDeterministicError);
}

// A new run sends an append that has no result in History, even if its first Workflow Task has
// only a rejected Update.
//
// That Workflow Task can't call the Store, so Core forces a new one and sends append 1 there.
#[tokio::test]
async fn an_append_held_for_a_rejected_update_goes_out_in_a_new_workflow_task() {
    let (store, run) = start("append_held_for_rejected_update", &["s"]).await;
    store.hold_stream("s");
    let workflow = script([
        ("init", vec![append(1, "s")]),
        ("update u", vec![reject("u")]),
        ("signal done", vec![complete()]),
    ]);
    run.step(&workflow).await;
    run.evict().await;
    // The run stopped its call, so append 1 has no result in History.
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("s");
    let rejected_then_signal = async {
        assert!(run.update("u").await.is_err());
        store
            .wait_until(|store| !store.records("s").is_empty())
            .await;
        run.signal("done").await;
    };
    tokio::join!(run.drive(&workflow), rejected_then_signal);

    assert_eq!(store.bodies("s"), [1]);
    let requests = store.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
}

// An append that a new run sends again counts against `max_pending_append_bytes`.
//
// The new run sends append 1 again once Workflow code accepts an Update. The Store holds it, so
// Core holds append 2 of the Update handler, and the Workflow Task fails at its heartbeat.
#[tokio::test]
async fn an_append_that_a_new_run_sends_again_counts_as_pending() {
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    let name = "resent_append_counts_as_pending";
    let (store, run) = start_with(name, &["s"], settings, HEARTBEAT_TASK_TIMEOUT).await;
    store.hold_stream("s");
    let workflow = script([
        ("init", vec![append(1, "s")]),
        ("update u", vec![accept("u"), append(2, "s"), flush(1, "s")]),
    ]);
    run.step(&workflow).await;
    store.wait_until(|store| store.pending_calls() == 1).await;
    run.evict().await;
    // The run stopped its held call, so only the next run's call of append 1 can wait.
    store.wait_until(|store| store.pending_calls() == 0).await;
    run.update_until_evicted("u", &workflow).await;

    let requests = store.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    let (cause, message) = task_failure(&run.history().await);
    assert_eq!(cause, WorkflowTaskFailedCause::StreamFailure);
    assert!(message.contains("max_pending_append_bytes"), "{message}");
}

// Core ends the Workflow without waiting for appends that the Store or `max_pending_append_bytes`
// holds. It drops them, and the markers with `seq` 0 record that appends 1, 3 and 4 have no result.
#[tokio::test]
async fn the_workflow_ends_immediately_without_its_pending_appends() {
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    let ids = ["a", "before", "after"];
    let name = "ends_without_pending_appends";
    let (store, run) = start_with(name, &ids, settings, TASK_TIMEOUT).await;
    store.hold_stream("before");
    store.hold_stream("after");
    // Core moves `complete()` to the end, so append 4 and `more` can come after it.
    let ends = |third, fourth, more: &[Command]| {
        let last = [append(3, third), flush(2, "before"), complete()];
        script([
            (
                "init",
                vec![append(1, "before"), append(2, "a"), flush(1, "a")],
            ),
            ("flush 1", [&last[..], &[append(4, fourth)], more].concat()),
        ])
    };
    let workflow = ends("before", "after", &[]);
    let live = run.drive(&workflow).await;
    // Core evicts the run once it has reported the completion.
    run.evicted().await;
    // The run stopped the held calls, and nothing writes the appends once the Store is back.
    store.wait_until(|store| store.pending_calls() == 0).await;
    store.release_stream("before");
    store.release_stream("after");

    assert_eq!(summaries(&live), [["init"], ["flush 1"]]);
    let history = run.history().await;
    assert_replays(&history, &workflow, &live).await;
    // Appends 3 and 4 swap Streams. Each Stream keeps its count, so only the hash catches the
    // change.
    assert_nondeterministic(&history, ends("after", "before", &[])).await;
    // No marker counts an append to Stream `other`.
    let added = ends("before", "after", &[append(5, "other")]);
    assert_nondeterministic(&history, added).await;
    assert_eq!(ids.map(|id| store.bodies(id)), [vec![2], vec![], vec![]]);
    // Event 4 completes the only Workflow Task.
    let types: Vec<_> = history.events[3..]
        .iter()
        .map(|event| event.event_type())
        .collect();
    let completion = [
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::MarkerRecorded,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, completion);
    let markers = flush_markers(&history);
    assert_eq!((markers[0].seq, markers[0].count), (1, Some(1)));
    let dropped = [
        core_flush_marker("after", 0, &[], &[4]),
        core_flush_marker("before", 0, &[], &[1, 3]),
    ];
    assert_eq!(markers[1..], dropped);
}

// A retry of a failed Workflow Task writes its append with a later attempt of the same Producer,
// with request ids that the failed attempt didn't use.
#[tokio::test]
async fn a_retry_of_a_failed_workflow_task_writes_as_a_later_attempt() {
    let (store, run) = start("workflow_task_producers", &["s"]).await;
    let workflow = script([
        ("init", vec![append(1, "s"), flush(1, "s")]),
        ("signal go", vec![append(2, "s"), flush(2, "s")]),
        ("flush 2", vec![complete()]),
    ]);
    run.until("flush 1", &workflow).await;
    run.signal("go").await;
    run.step(&workflow).await;
    assert_eq!(summary(&run.poll().await), ["flush 2"]);
    run.fail("retry the writer", None).await;
    run.evicted().await;
    run.drive(&workflow).await;

    // The Records are append 1, and append 2 from both the failed attempt and its retry.
    assert_eq!(store.bodies("s"), [1, 2, 2]);
    let keys: Vec<_> = store
        .records("s")
        .iter()
        .map(|record| {
            let producer = record.producer.as_ref().unwrap();
            let attempt = attempt_key(producer.kind.as_ref());
            (producer_key(producer).unwrap(), attempt)
        })
        .collect();
    // Both copies of append 2 have one Producer, and the retry has the later attempt.
    assert_ne!(keys[0].0, keys[1].0);
    assert_eq!(keys[1].0, keys[2].0);
    assert!(keys[1].1 < keys[2].1);
    // Each request id appears in a single attempt. The Store then can't treat append 2 of the
    // retry as a repeat of append 2 of the failed attempt.
    let mut attempts = HashMap::new();
    for (request, request_id) in store.requests() {
        // Each append is the first one of its Workflow Task attempt.
        assert_eq!(request.sequence, 1);
        let attempt = attempt_key(request.producer.unwrap().kind.as_ref());
        assert_eq!(*attempts.entry(request_id).or_insert(attempt), attempt);
    }
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 1);
}

// Workflow code gets the refusal of append 2 and fails its Workflow Task. Core then drops appends 2
// and 3, and the retry makes both again, as a later attempt.
#[tokio::test]
async fn the_retry_of_a_workflow_task_that_failed_after_a_refusal_writes_in_order() {
    let (store, run) = start("retry_after_refusal", &["s"]).await;
    let workflow = script([
        ("init", vec![append(1, "s"), flush(1, "s")]),
        (
            "signal go",
            vec![append(2, "s"), append(3, "s"), flush(2, "s")],
        ),
        ("flush 2", vec![complete()]),
    ]);
    run.until("flush 1", &workflow).await;
    store.refuse_stream("s", StreamError::new(AnyReason::Unsupported, "refused"));
    run.signal("go").await;
    run.step(&workflow).await;
    let results = flush_results(&[run.poll().await]);
    assert_eq!(failure_of(&results[0]), (Reason::Unsupported, "refused"));
    run.fail("retry the writer", None).await;
    run.evicted().await;
    let refused = store.requests().split_off(1);
    store.accept_stream("s");
    run.drive(&workflow).await;

    assert_eq!(store.bodies("s"), [1, 2, 3]);
    let records = store.records("s").into_iter();
    let written: Vec<_> = records
        .map(|record| attempt_key(record.producer.unwrap().kind.as_ref()))
        .collect();
    assert_eq!(written[1], written[2]);
    for (request, _) in refused {
        assert!(attempt_key(request.producer.unwrap().kind.as_ref()) < written[1]);
    }
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 1);
}

// When a new run sends an append again, the request equals the first one. The Store recognizes the
// repeat only if both have the same Producer attempt and `sequence`.
//
// The first request takes the attempt from the poll, and the new run takes it from History. The
// test uses Workflow Tasks whose events the server writes only when they complete:
//
// - Append 1 comes from a second attempt of a Workflow Task.
// - Append 2 comes from a Workflow Task that has only an Update. It goes to a separate Stream, so
//   the first run calls the Store for it while append 1 is pending.
#[tokio::test]
async fn an_append_that_a_new_run_sends_again_equals_the_first_request() {
    let (store, run) = start("append_sent_again_on_new_run", &["s", "t"]).await;
    store.hold_stream("s");
    store.hold_stream("t");
    let workflow = script([
        ("init", vec![append(1, "s")]),
        (
            "update u",
            vec![accept("u"), append(2, "t"), complete_update("u")],
        ),
        ("signal go", vec![flush(1, "s")]),
        ("flush 1", vec![flush(2, "t")]),
        ("flush 2", vec![complete()]),
    ]);
    run.poll().await;
    run.fail("retry the task", None).await;
    run.evicted().await;
    run.step(&workflow).await;
    let (updated, _) = tokio::join!(run.update("u"), run.step(&workflow));
    updated.unwrap();
    run.core.request_workflow_eviction(&run.run_id);
    let evicted = run.poll().await;
    assert!(is_eviction(&evicted), "{evicted:?}");
    // The run stops its calls before lang completes the eviction, so they can't overlap with
    // those of the next run.
    store.wait_until(|store| store.pending_calls() == 0).await;
    run.respond(vec![]).await;
    store.release_stream("s");
    store.release_stream("t");
    run.signal("go").await;
    let next_run = run.drive(&workflow).await;

    let expected = [
        ["init"],
        ["update u"],
        ["signal go"],
        ["flush 1"],
        ["flush 2"],
    ];
    assert_eq!(summaries(&next_run), expected);
    assert_eq!(["s", "t"].map(|id| store.bodies(id)), [[1], [2]]);
    let requests = store.requests();
    let [first, second, again @ ..] = &requests[..] else {
        panic!("{requests:?}");
    };
    // The calls for two Streams have no order.
    let mut again = again.to_vec();
    again.sort_by_key(|(request, _)| request.stream_id.clone());
    assert_eq!(again, [first.clone(), second.clone()]);
    let Some(ProducerKind::Workflow(producer)) = first.0.producer.clone().unwrap().kind else {
        panic!("{first:?} has no Workflow Producer");
    };
    assert!(producer.attempt.unwrap().attempt > 1, "{first:?}");
}

// A completion records no marker for a `FlushStream` that still waits, and a replay gives the
// activations of the first run.
//
// Flush 2 waits through three completions. Two are at a Workflow Task heartbeat, and one answers
// a query. The result of flush 2 arrives while Workflow code answers the query.
//
// The marker of flush 2 goes in the Workflow Task that delivers the result. A replay has no query,
// so a marker in the completion that answers the query would move the result to another
// activation.
#[tokio::test]
async fn completions_while_appends_run_replay_as_the_first_run() {
    // `Instant` can't represent this deadline, so Core waits with no deadline.
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::MAX)
        .build();
    let name = "completions_while_appends_run";
    let (store, run) = start_with(name, &["s", "t"], settings, HEARTBEAT_TASK_TIMEOUT).await;
    store.hold_stream("t");
    let workflow = script([
        ("init", vec![append(1, "t"), append(2, "s"), flush(1, "s")]),
        ("flush 1", vec![flush(2, "t")]),
        ("flush 2", vec![complete()]),
    ]);
    let mut live = vec![run.step(&workflow).await];
    // Flush 2 keeps Workflow Task 1 open, so the signal goes to Workflow Task 2. Workflow Task 2
    // also stays open until its heartbeat, so the server sends the query with Workflow Task 3.
    run.signal("go").await;
    live.extend(run.until("signal go", &workflow).await);
    let answer = async {
        let query = run.poll().await;
        assert_eq!(summary(&query), ["query"]);
        store.release_stream("t");
        store.wait_for_answers(2).await;
        run.respond(workflow(&query)).await;
    };
    tokio::join!(run.query(), answer);
    live.extend(run.drive(&workflow).await);

    let expected = [["init"], ["flush 1"], ["signal go"], ["flush 2"]];
    assert_eq!(summaries(&live), expected);
    // Workflow Task 2 has no marker with `seq` 0 either. The watermark of `t` didn't change, and
    // Workflow Task 1 counted append 1.
    let history = run.history().await;
    let tasks = markers_by_task(&history);
    let seqs = tasks
        .iter()
        .map(|markers| markers.iter().map(|marker| marker.seq).collect());
    assert_eq!(
        Vec::<Vec<u32>>::from_iter(seqs),
        [vec![1, 0], vec![], vec![], vec![2]]
    );
    assert_replays(&history, &workflow, &live).await;
}

// A new run ignores the late result of a call that the previous run stopped, and the stopped run
// makes no new call.
//
// The Store refuses the call with appends 2 and 3, and then append 2 alone. The next call for
// append 2 blocks its thread while the run leaves the cache, so Core can't drop it. The tokio task
// of the run doesn't have append 4 yet. The next run calls the Store again for appends 1 to 3. The
// blocked call then writes append 2 and returns:
//
// - The new run doesn't take it as the result of its own call.
// - The stopped tokio task ends with no call for append 3 or 4.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_run_drops_the_late_result_of_a_stopped_call() {
    let (store, run) = start("late_result_of_stopped_call", &["s"]).await;
    store.hold_stream("s");
    let init = vec![
        append(1, "s"),
        append(2, "t"),
        append(3, "t"),
        flush(1, "t"),
        append(4, "t"),
        flush(2, "t"),
    ];
    run.poll().await;
    run.hand_over(init[..3].to_vec());
    store.wait_for_answers(2).await;
    store.create("t").await;
    let (in_store, unblock) = store.block_next();
    // Flush 1 makes Core send append 2 again immediately, and that call blocks.
    run.hand_over([init[3].clone()]);
    bounded(in_store).await.unwrap();
    store.hold_stream("t");
    run.respond(init[4..].to_vec()).await;
    run.evict().await;
    let answer_late = async {
        store.wait_until(|store| store.pending_calls() == 3).await;
        unblock.send(()).unwrap();
        // The stopped tokio task drops its call of append 1 when it ends.
        store.wait_until(|store| store.dropped_calls() == 1).await;
        assert_eq!(store.bodies("t"), [2]);
        store.release_stream("s");
        store.release_stream("t");
    };
    let (next_run, ()) = tokio::join!(run.drive(completes_after(2, init)), answer_late);

    let expected = [
        flushed(1, store.offset("t", 1)),
        flushed(2, store.offset("t", 2)),
    ];
    assert_eq!(flush_results(&next_run), expected);
    assert_eq!(store.bodies("t"), [2, 3, 4]);
    // `called` doesn't have the blocked call. The last two calls are from the new run.
    let called = [vec![2, 3], vec![2], vec![2, 3], vec![4]];
    assert_eq!(store.called("t"), called);
}

// If another Worker completes a Workflow Task while a cached run has a pending append, the cached
// run fails its next Workflow Task. The retry replays from History.
//
// Another Worker completes Workflow Task 2 while the cached run waits for append 1. The cached run
// could then deliver results in other activations than History has, so it fails Workflow Task 3.
//
// A query arrives before Workflow Task 3. A query can't fail a Workflow Task, so the cached run
// answers it.
#[tokio::test]
async fn a_cached_run_that_missed_a_task_replays_from_history() {
    let store = MemoryStore::with_streams(&["s"]).await;
    store.hold_stream("s");
    let runtimes = runtimes([(STORE, store.clone())]);
    let mut starter = CoreWfStarter::new("cached_stream_run_missed_a_task");
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    let mut other_starter = starter.clone_no_worker();
    let other_runtimes = runtimes.clone();
    other_starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = other_runtimes.clone();
        config.max_cached_workflows = 0;
    });
    starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = runtimes.clone();
        config.sticky_queue_schedule_to_start_timeout = Duration::from_secs(1);
    });
    // The first Worker can take Workflow Task 1 only, until the test grants more tickets.
    let slots = Arc::new(TicketedWftSlots {
        nonsticky: Semaphore::new(1),
        sticky: Semaphore::new(0),
    });
    let mut tuner = TunerBuilder::default();
    tuner.workflow_slot_supplier(slots.clone());
    starter.set_core_tuner(Arc::new(tuner.build()));
    let run = TestRun::start(starter).await;
    let workflow = script([
        ("init", vec![append(1, "s")]),
        ("signal go", vec![flush(1, "s")]),
        ("flush 1", vec![complete()]),
    ]);
    run.step(&workflow).await;
    run.signal("other").await;
    let other = other_starter.get_core_worker().await;
    assert_eq!(summary(&step(&other, &workflow).await), ["init"]);
    assert_eq!(summary(&step(&other, &workflow).await), ["signal other"]);
    other.drain_pollers_and_shutdown_ref().await;
    slots.grant_all();
    let cached = async { [run.step(&workflow).await, run.step(&workflow).await] };
    let ((), cached) = tokio::join!(run.query(), cached);
    assert_eq!(summaries(&cached), [["signal other"], ["query"]]);
    run.signal("go").await;
    run.evicted().await;
    store.release_stream("s");
    let retry = run.drive(&workflow).await;

    let expected = [["init"], ["signal other"], ["signal go"], ["flush 1"]];
    assert_eq!(summaries(&retry), expected);
    assert_eq!(store.bodies("s"), [1]);
    // The cause isn't nondeterminism, because that could fail the Workflow, and its code didn't
    // change.
    let (cause, message) = task_failure(&run.history().await);
    assert_eq!(
        cause,
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    );
    assert!(
        message.contains("which this run didn't complete"),
        "{message}"
    );
}
