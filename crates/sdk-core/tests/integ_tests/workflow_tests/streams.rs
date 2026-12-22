//! Workflow Stream append and flush tests against a dev server. A real server writes the History
//! and counts the Workflow Task attempts, so these tests check Producer attempts, markers and
//! replay against what it actually records.

use crate::{
    common::{CoreWfStarter, integ_worker_config},
    integ_tests::update_tests::TicketedWftSlots,
};
use futures_util::{StreamExt, future::BoxFuture, stream};
use parking_lot::Mutex;
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    task::Poll,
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
        constants::{LOCAL_ACTIVITY_MARKER_NAME, STREAM_FLUSH_MARKER_NAME},
        coresdk::{
            ActivityTaskCompletion, FromJsonPayloadExt,
            activity_result::ActivityExecutionResult,
            activity_task::activity_task,
            common::extract_local_activity_marker_data,
            external_data::{
                StreamFailure, StreamFlushMarkerData, StreamFlushOffset, StreamRefusal,
                stream_flush_marker_data,
            },
            workflow_activation::{
                DoUpdate, QueryWorkflow, ResolveStreamFlush, StreamFlushed, WorkflowActivation,
                remove_from_cache::EvictionReason, resolve_stream_flush,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{
                AppendToStream, CompleteWorkflowExecution, FlushStream, QueryResult, QuerySuccess,
                RequestCancelLocalActivity, ScheduleLocalActivity, StartTimer, UpdateResponse,
                update_response, workflow_command::Variant as Command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::Payload,
            enums::v1::{EventType, WorkflowTaskFailedCause},
            failure::v1::{Failure, failure::FailureInfo},
            history::v1::{History, history_event::Attributes},
            sdk::v1::WorkflowTaskCompletedMetadata,
            taskqueue::v1::TaskQueue,
            workflowservice::v1::{
                PollWorkflowTaskQueueRequest, RespondWorkflowTaskCompletedRequest,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_sdk_core::{
    StreamRuntimes, StreamSettings, TunerBuilder, Worker, WorkflowErrorType, init_replay_worker,
    prost_dur,
    replay::{HistoryForReplay, ReplayWorkerInput},
    test_help::{CoreInternalFlags, WorkerExt, stream_store::MemoryStore},
};
use temporalio_streams::{
    AnyReason, AppendError, AppendReason, CreateError, DescribeError, ReadError, StreamError,
    StreamRuntime, StreamStore,
    attempt::{attempt_key, producer_key},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, Producer, ReadRecordsRequest,
        ReadRecordsResponse, StreamErrorDetails, WorkflowProducer, WorkflowTaskAttempt,
        producer::Kind as ProducerKind, sdk::StreamRef,
    },
    record::StoreLimits,
};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};
use tonic::IntoRequest;

const STORE: &str = "mem";

/// The Workflow Task timeout of the tests that wait for a Workflow Task heartbeat. Core completes
/// or fails the task at 80% of it, and the server times the task out at 100%. The 4 seconds
/// between them keep a slow runner from a timeout, which would give the append another attempt.
const HEARTBEAT_TASK_TIMEOUT: Duration = Duration::from_secs(20);

/// Returns the command for append `seq` to Stream `id` in Store `store`, with a single Record whose
/// body is the seq.
fn append(seq: u32, id: &str, store: &str) -> Command {
    AppendToStream {
        seq,
        stream: stream_ref(id, store),
        bodies: vec![Payload::from(seq.to_be_bytes().to_vec())],
    }
    .into()
}

fn flush(seq: u32, id: &str, store: &str) -> Command {
    FlushStream {
        seq,
        stream: stream_ref(id, store),
    }
    .into()
}

fn stream_ref(id: &str, store: &str) -> Option<StreamRef> {
    Some(StreamRef {
        id: id.to_string(),
        store: store.to_string(),
    })
}

fn local_activity(seq: u32) -> Command {
    ScheduleLocalActivity {
        seq,
        activity_id: seq.to_string(),
        activity_type: "la".to_string(),
        start_to_close_timeout: Some(prost_dur!(from_secs(60))),
        ..Default::default()
    }
    .into()
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
}

fn answer(query: &QueryWorkflow) -> Command {
    let success = QuerySuccess {
        response: Some(Payload::default()),
    };
    QueryResult {
        query_id: query.query_id.clone(),
        variant: Some(success.into()),
    }
    .into()
}

async fn create(store: &MemoryStore, id: &str) {
    let create = CreateStreamRequest {
        stream_id: id.to_string(),
        ..Default::default()
    };
    store.create_stream(&create, id).await.unwrap();
}

/// Returns a Store holding the empty Streams `ids`, and Worker runtimes that serve it as [`STORE`].
async fn store(ids: &[&str]) -> (Arc<MemoryStore>, StreamRuntimes) {
    let store = Arc::new(MemoryStore::default());
    for id in ids {
        create(&store, id).await;
    }
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]).unwrap();
    (store, runtimes)
}

/// Returns a starter for a Workflow whose Worker has `runtimes`. Most tests expect one attempt of
/// each Workflow Task, and a slow server could time one out at the default of 10 seconds. The
/// timeout is also short enough that a lost task comes back before [`bounded`] fails the test.
fn starter(name: &str, runtimes: StreamRuntimes) -> CoreWfStarter {
    let mut starter = CoreWfStarter::new(name);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(30));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    starter
}

/// Awaits `run`, and fails a stuck test after 60 seconds.
async fn bounded<T>(run: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("The test is stuck")
}

/// Completes the outstanding activation of run `run_id` with `commands`.
async fn respond(worker: &Worker, run_id: &str, commands: Vec<Command>) {
    let completion = WorkflowActivationCompletion::from_cmds(run_id, commands);
    worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
}

/// Completes the next activation of `worker` with the commands of `workflow`, and returns it. A
/// failed test shows the printed activations, which tell how far a stuck run got.
async fn step(
    worker: &Worker,
    workflow: impl FnOnce(&WorkflowActivation) -> Vec<Command>,
) -> WorkflowActivation {
    let activation = worker.poll_workflow_activation().await.unwrap();
    println!("{activation}");
    respond(worker, &activation.run_id, workflow(&activation)).await;
    activation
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

/// Evicts run `run_id`, which must have no outstanding activation.
async fn evict(worker: &Worker, run_id: &str) {
    worker.request_workflow_eviction(run_id);
    let evicted = worker.poll_workflow_activation().await.unwrap();
    assert!(is_eviction(&evicted), "{evicted:?}");
    respond(worker, run_id, vec![]).await;
}

async fn signal(handle: &UntypedWorkflowHandle<Client>, name: &str) {
    let options = WorkflowSignalOptions::default();
    handle
        .signal(UntypedSignal::new(name), RawValue::empty(), options)
        .await
        .unwrap();
}

/// Sends Update `name`, which is also its id, and waits for its result.
async fn update(
    handle: &UntypedWorkflowHandle<Client>,
    name: &str,
) -> Result<RawValue, WorkflowUpdateError> {
    let mut options = WorkflowExecuteUpdateOptions::default();
    options.update_id = Some(name.to_string());
    handle
        .execute_update(UntypedUpdate::new(name), RawValue::empty(), options)
        .await
}

fn respond_to_update(id: &str, response: update_response::Response) -> Command {
    UpdateResponse {
        protocol_instance_id: id.to_string(),
        response: Some(response),
    }
    .into()
}

fn reject(update: &DoUpdate) -> Command {
    let rejected = update_response::Response::Rejected(Failure::default());
    respond_to_update(&update.protocol_instance_id, rejected)
}

fn accept(update: &DoUpdate) -> Command {
    let accepted = update_response::Response::Accepted(());
    respond_to_update(&update.protocol_instance_id, accepted)
}

/// Completes the accepted Update `id`.
fn complete_update(id: &str) -> Command {
    respond_to_update(id, update_response::Response::Completed(Payload::default()))
}

fn count_of(history: &History, event_type: EventType) -> usize {
    history
        .events
        .iter()
        .filter(|event| event.event_type() == event_type)
        .count()
}

/// Returns the cause and the failure message of each failed Workflow Task in `history`.
fn task_failures(history: &History) -> Vec<(WorkflowTaskFailedCause, String)> {
    let events = history.events.iter();
    events
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => {
                let message = failed
                    .failure
                    .as_ref()
                    .map(|failure| failure.message.clone());
                Some((failed.cause(), message.unwrap_or_default()))
            }
            _ => None,
        })
        .collect()
}

/// Waits until the History of Workflow `workflow_id` has `count` events of `event_type`. The fetch
/// long-polls the server for each new event, so the wait has no clock of its own.
async fn wait_for_events(client: &Client, workflow_id: &str, event_type: EventType, count: usize) {
    let handle = client.get_workflow_handle::<UntypedWorkflow>(workflow_id);
    let options = WorkflowFetchHistoryOptions::builder()
        .wait_new_event(true)
        .build();
    let mut events = handle.fetch_history(options);
    let mut seen = 0;
    while seen < count {
        let event = events.next().await.expect("The History ended").unwrap();
        seen += usize::from(event.event_type() == event_type);
    }
}

/// Returns the body of each Record of Stream `id`, which is the seq of its append.
fn bodies(store: &MemoryStore, id: &str) -> Vec<u32> {
    let records = store.records(id).into_iter();
    let body = |data: Vec<u8>| u32::from_be_bytes(data.try_into().unwrap());
    records
        .map(|record| body(record.body.unwrap().data))
        .collect()
}

fn flush_results(activation: &WorkflowActivation) -> Vec<ResolveStreamFlush> {
    let jobs = activation.jobs.iter().filter_map(|job| job.variant.clone());
    jobs.filter_map(|job| match job {
        Job::ResolveStreamFlush(result) => Some(result),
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

/// Returns the type and the message of the failure of `result`, or panics if it succeeded.
fn failure_of(result: &ResolveStreamFlush) -> (String, String) {
    let Some(resolve_stream_flush::Status::Failed(Failure {
        message,
        failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
        ..
    })) = &result.status
    else {
        panic!("{result:?} didn't fail");
    };
    // An outage can end, so only its failure is retryable.
    assert_eq!(
        info.non_retryable,
        info.r#type != "stream_store_unavailable"
    );
    let details = &info.details.as_ref().unwrap().payloads[0];
    let details = StreamErrorDetails::decode(&details.data[..]).unwrap();
    let reason = details.reason().as_str_name().to_ascii_lowercase();
    assert_eq!(reason, format!("stream_error_reason_{}", &info.r#type[7..]));
    (info.r#type.clone(), message.clone())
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

/// The marker with `seq` 0 for Stream `id` in [`STORE`], with the watermark of the Stream, the
/// offset of the last Record written to it and the appends it counts.
fn core_flush_marker(
    id: &str,
    appended_through: u32,
    last_offset: &[u8],
    counted: &[u32],
) -> StreamFlushMarkerData {
    // Core hashes the little-endian bytes of each `seq` with 64-bit FNV-1a, and records the hash
    // most significant byte first.
    let bytes = counted.iter().flat_map(|seq| seq.to_le_bytes());
    let hash = bytes.fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    StreamFlushMarkerData {
        seq: 0,
        stream_id: id.to_string(),
        store: STORE.to_string(),
        activation_index: 0,
        activation_sub_index: 0,
        result: Some(stream_flush_marker_data::Result::Flushed(
            StreamFlushOffset {
                last_offset: last_offset.to_vec(),
            },
        )),
        appended_through,
        refusals: vec![],
        count: Some(u32::try_from(counted.len()).unwrap()),
        seq_hash: hash.to_be_bytes().to_vec(),
    }
}

fn flush_markers(history: &History) -> Vec<StreamFlushMarkerData> {
    markers_by_task(history).into_iter().flatten().collect()
}

/// Summarizes each job of `activation` as `init`, `flush 3`, `local 2`, `signal`, `query` or
/// `update`.
fn summary(activation: &WorkflowActivation) -> Vec<String> {
    let jobs = activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref());
    jobs.map(|job| match job {
        Job::InitializeWorkflow(_) => "init".to_string(),
        Job::ResolveStreamFlush(flush) => format!("flush {}", flush.seq),
        Job::ResolveActivity(local) => format!("local {}", local.seq),
        Job::SignalWorkflow(_) => "signal".to_string(),
        Job::QueryWorkflow(_) => "query".to_string(),
        Job::DoUpdate(_) => "update".to_string(),
        other => panic!("unexpected job {other:?}"),
    })
    .collect()
}

/// Replays `history` on a Worker with no Stream runtime. See [`replay`].
async fn replay_with_no_store(
    history: &History,
    workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<WorkflowActivation>, EvictionReason) {
    replay(history, StreamRuntimes::default(), workflow).await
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
        let activation = worker.poll_workflow_activation().await.unwrap();
        let eviction = eviction_reason(&activation);
        let commands = eviction.map_or_else(|| workflow(&activation), |_| vec![]);
        respond(&worker, &activation.run_id, commands).await;
        if let Some(reason) = eviction {
            return (activations, reason);
        }
        activations.push(activation);
    }
}

/// Runs Workflow code that sends `init` in its first activation and completes once it has `n`
/// flush results. Returns the flush results and the eviction reason, if any.
async fn drive_flushes(
    worker: &Worker,
    init: &[Command],
    n: usize,
) -> (Vec<ResolveStreamFlush>, Option<EvictionReason>) {
    let mut results = vec![];
    while results.len() < n {
        let activation = worker.poll_workflow_activation().await.unwrap();
        if let Some(reason) = eviction_reason(&activation) {
            respond(worker, &activation.run_id, vec![]).await;
            return (results, Some(reason));
        }
        results.extend(flush_results(&activation));
        let commands = match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => init.to_vec(),
            _ if results.len() == n => vec![complete()],
            _ => vec![],
        };
        respond(worker, &activation.run_id, commands).await;
    }
    (results, None)
}

// Appends with no Store name go to the runtime under the empty name, and each Stream has its
// Records in command order. A replay Worker with no Stream runtime gives the same results.
#[tokio::test]
async fn appends_keep_their_order_and_replay_with_no_store() {
    let store = Arc::new(MemoryStore::default());
    for id in ["s", "t"] {
        create(&store, id).await;
    }
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    let runtimes = StreamRuntimes::new([(String::new(), runtime)]).unwrap();
    let mut starter = starter("stream_append_order", runtimes);
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let stream_of = |seq: u32| match seq {
        6 => "missing",
        _ if seq % 2 == 1 => "s",
        _ => "t",
    };
    let mut init: Vec<_> = (1..=6).map(|seq| append(seq, stream_of(seq), "")).collect();
    init.extend([
        flush(1, "s", ""),
        flush(2, "t", ""),
        flush(3, "missing", ""),
        flush(4, "u", ""),
    ]);
    // Workflow code that issues `init` first and completes once it has all four flush results.
    let workflow = |init: Vec<Command>| {
        let mut seen = 0;
        move |activation: &WorkflowActivation| -> Vec<Command> {
            seen += flush_results(activation).len();
            match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) => init.clone(),
                _ if seen == 4 => vec![complete()],
                _ => vec![],
            }
        }
    };
    let run = async {
        let mut workflow = workflow(init.clone());
        let mut live: Vec<Vec<ResolveStreamFlush>> = vec![];
        while live.iter().map(Vec::len).sum::<usize>() < 4 {
            live.push(flush_results(&step(&core, &mut workflow).await));
        }
        live
    };
    let live = bounded(run).await;

    assert_eq!(bodies(&store, "s"), [1, 3, 5]);
    assert_eq!(bodies(&store, "t"), [2, 4]);
    let last = |id: &str| store.records(id).last().unwrap().offset.clone();
    let mut results = live.concat();
    results.sort_by_key(|result| result.seq);
    assert_eq!(results[..2], [flushed(1, last("s")), flushed(2, last("t"))]);
    assert_eq!(failure_of(&results[2]).0, "stream_not_found");
    assert_eq!(results[3], flushed(4, vec![]));

    // Every append went out in the run's first Workflow Task, so each Record has the Producer of
    // that task as the server recorded it.
    let history = starter.get_history().await;
    let Some(Attributes::WorkflowTaskScheduledEventAttributes(scheduled)) =
        &history.events[1].attributes
    else {
        panic!("{history:?}");
    };
    let started = &history.events[2];
    let producer = Producer {
        kind: Some(ProducerKind::Workflow(WorkflowProducer {
            namespace: core.get_config().namespace.clone(),
            workflow_id: starter.get_wf_id().to_string(),
            run_id,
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
    // Each flush has a marker with the activation that delivered its result and the result's
    // position in it. The four consumers respond in any order, so the markers are compared by
    // `seq`. The flushes report on every append. The marker of the failed flush has no offset, so
    // the completion also records a marker with `seq` 0 for Stream "missing".
    let mut expected: Vec<(u32, u64, u32)> = vec![(0, 0, 0)];
    for (index, results) in live.iter().enumerate() {
        for (position, result) in results.iter().enumerate() {
            expected.push((result.seq, index as u64, position as u32));
        }
    }
    expected.sort();
    let place =
        |data: &StreamFlushMarkerData| (data.seq, data.activation_index, data.activation_sub_index);
    let mut recorded: Vec<_> = flush_markers(&history).iter().map(place).collect();
    recorded.sort();
    assert_eq!(recorded, expected);
    let made_by_core: Vec<_> = flush_markers(&history)
        .into_iter()
        .filter(|data| data.seq == 0)
        .collect();
    let missing = StreamFlushMarkerData {
        store: String::new(),
        ..core_flush_marker("missing", 6, &[], &[])
    };
    assert_eq!(made_by_core, [missing]);
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);

    // The replay Worker has no Stream runtime, so a Store call in a replayed activation fails the
    // run as `Fatal`. A replay that reaches the end of History is evicted as `LangRequested`.
    let replay = replay_with_no_store(&history, workflow(init.clone()));
    let (replayed, evicted) = bounded(replay).await;
    let replayed: Vec<_> = replayed.iter().map(flush_results).collect();
    assert_eq!(replayed, live);
    assert_eq!(evicted, EvictionReason::LangRequested);
    let mut other_stream = init.clone();
    other_stream[6] = flush(1, "t", "");
    let mut other_store = init.clone();
    other_store[6] = flush(1, "s", STORE);
    let mut one_append_more = init.clone();
    one_append_more.insert(6, append(7, "s", ""));
    let mut one_append_less = init.clone();
    one_append_less.remove(4);
    // Each Stream keeps its number of appends and its last one, so only the `seq` hash differs.
    let mut swapped_appends = init.clone();
    swapped_appends[1] = append(2, "s", "");
    swapped_appends[2] = append(3, "t", "");
    let mut other_empty_stream = init.clone();
    other_empty_stream[9] = flush(4, "v", "");
    let mut ends_early = init.clone();
    ends_early.push(complete());
    let changes = [
        other_stream,
        other_store,
        one_append_more,
        one_append_less,
        swapped_appends,
        other_empty_stream,
        init[..6].to_vec(),
        ends_early,
    ];
    for changed in changes {
        let replay = replay_with_no_store(&history, workflow(changed.clone()));
        let (_, evicted) = bounded(replay).await;
        assert_eq!(evicted, EvictionReason::Nondeterminism, "{changed:?}");
    }
}

// A replay of a Workflow that is still open writes nothing. Its History ends in a Workflow Task
// that no Worker completed, and Core treats that task as live. If a replay Worker sent the appends
// of that task, a replay of a running Workflow would add Records to its Stream.
#[tokio::test]
async fn a_replay_of_an_open_workflow_writes_nothing() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("replay_of_open_workflow", runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let workflow_id = starter.get_wf_id().to_string();
    let handle = client.get_workflow_handle::<UntypedWorkflow>(&workflow_id);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE), flush(1, "s", STORE)],
            Some(Job::SignalWorkflow(_)) => vec![append(2, "s", STORE), flush(2, "s", STORE)],
            _ => vec![],
        }
    };
    let run = async {
        step(&core, &workflow).await;
        step(&core, &workflow).await;
        signal(&handle, "go").await;
        wait_for_events(&client, &workflow_id, EventType::WorkflowTaskScheduled, 2).await;
        replay(&starter.get_history().await, runtimes, &workflow).await
    };
    let (replayed, _) = bounded(run).await;

    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, [["init"], ["flush 1"], ["signal"]]);
    // The only request is the one of the first run.
    assert_eq!(store.requests().len(), 1);
}

// A flush fails with the first refusal among the appends of its Stream since the previous flush.
// A refused append doesn't stop the later ones, so the next flush returns the last offset.
#[tokio::test]
async fn a_flush_returns_the_first_refusal_or_the_last_offset_of_its_stream() {
    let (store, runtimes) = store(&["s", "t"]).await;
    let mut starter = starter("flush_refusal_and_offset", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    // Appends 2 and 6 have no Record, so the runtime refuses them before it calls the Store.
    let empty = |seq| -> Command {
        AppendToStream {
            seq,
            stream: stream_ref("s", STORE),
            bodies: vec![],
        }
        .into()
    };
    // Core cuts a failure message at 4,096 bytes, which is inside a character here.
    let long_message = "€".repeat(2000);
    let has_result = |activation: &WorkflowActivation, seq: u32| {
        flush_results(activation)
            .iter()
            .any(|result| result.seq == seq)
    };
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "s", STORE),
                empty(2),
                append(3, "s", STORE),
                local_activity(1),
            ],
            Some(Job::ResolveActivity(_)) => vec![
                flush(1, "s", STORE),
                flush(2, "s", STORE),
                flush(3, "t", STORE),
            ],
            Some(Job::SignalWorkflow(_)) => vec![flush(4, "s", STORE)],
            // The driver makes the Store refuse append 4. Flush 5 reports that refusal and not
            // the later one of append 6.
            _ if has_result(activation, 4) => vec![
                append(4, "s", STORE),
                append(5, "s", STORE),
                empty(6),
                append(7, "s", STORE),
                flush(5, "s", STORE),
                flush(6, "s", STORE),
            ],
            _ if has_result(activation, 6) => vec![complete()],
            _ => vec![],
        }
    };
    let run = async {
        let mut live = vec![];
        let mut seen = 0;
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            if has_result(&activation, 4) {
                store.refuse_next(StreamError::new(AnyReason::Unsupported, &long_message));
            }
            respond(&core, &run_id, workflow(&activation)).await;
            if matches!(activation.jobs[0].variant, Some(Job::InitializeWorkflow(_))) {
                let task = core.poll_activity_task().await.unwrap();
                let done = ActivityTaskCompletion {
                    task_token: task.task_token,
                    result: Some(ActivityExecutionResult::ok(vec![1].into())),
                };
                core.complete_activity_task(done).await.unwrap();
            }
            let results = flush_results(&activation);
            seen += results.len();
            let done = has_result(&activation, 6);
            live.push(results);
            if seen == 3 && !done {
                seen += 1;
                signal(&handle, "go").await;
            }
            if done {
                break;
            }
        }
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (live, replayed, evicted)
    };
    let (live, replayed, evicted) = bounded(run).await;

    assert_eq!(bodies(&store, "s"), [1, 3, 5, 7]);
    let mut results = live.concat();
    results.sort_by_key(|result| result.seq);
    let records = store.records("s");
    assert_eq!(
        failure_of(&results[0]),
        (
            "stream_invalid_argument".to_string(),
            "The batch has no Record".to_string()
        )
    );
    let expected = [
        flushed(2, records[1].offset.clone()),
        flushed(3, vec![]),
        flushed(4, records[1].offset.clone()),
    ];
    assert_eq!(results[1..4], expected);
    assert_eq!(
        failure_of(&results[4]),
        ("stream_unsupported".to_string(), "€".repeat(1364) + "...")
    );
    assert_eq!(results[5], flushed(6, records[3].offset.clone()));
    let replayed: Vec<_> = replayed.iter().map(flush_results).collect();
    assert_eq!(replayed, live);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// A Store panic in append 1 fails only flush 1, with `StoreCorrupt`. The Store returns no offset
// for append 3, so flush 2 returns the offset of append 2.
#[tokio::test]
async fn a_store_panic_fails_one_flush_and_an_append_with_no_offset_keeps_the_last_one() {
    let (store, runtimes) = store(&["s"]).await;
    store.panic_once();
    // Append 1 writes nothing, so append 3 is the second write.
    store.omit_offset_from(2);
    let mut starter = starter("store_panic_and_no_offset", runtimes);
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let init = [
        append(1, "s", STORE),
        append(2, "s", STORE),
        append(3, "s", STORE),
        flush(1, "s", STORE),
        flush(2, "s", STORE),
    ];
    let drive = drive_flushes(&core, &init, 2);
    let (results, _) = bounded(drive).await;

    assert_eq!(bodies(&store, "s"), [2, 3]);
    let [panicked, written] = &results[..] else {
        panic!("{results:?}");
    };
    let corrupt = (
        "stream_store_corrupt".to_string(),
        "The Store panicked in this append".to_string(),
    );
    assert_eq!(failure_of(panicked), corrupt);
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(*written, flushed(2, offset));
}

// After an eviction, the next run restores the refusal of append 1 from History, so flush 1 fails
// with it. After a second eviction, the replay of flush 1 clears the refusal, so flush 2 succeeds.
#[tokio::test]
async fn a_new_run_restores_a_refusal_until_a_flush_reports_it() {
    let (store, runtimes) = store(&[]).await;
    let mut starter = starter("refusal_on_new_runs", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let workflow_id = starter.get_wf_id().to_string();
    let handle = client.get_workflow_handle::<UntypedWorkflow>(&workflow_id);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "missing", STORE),
                StartTimer {
                    seq: 1,
                    start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                }
                .into(),
            ],
            Some(Job::SignalWorkflow(signal)) if signal.signal_name == "1" => {
                vec![flush(1, "missing", STORE)]
            }
            Some(Job::SignalWorkflow(_)) => vec![flush(2, "missing", STORE)],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => vec![complete()],
            _ => vec![],
        }
    };
    let leave_and_signal = async |name: &str| {
        evict(&core, &run_id).await;
        signal(&handle, name).await;
    };
    let run = async {
        let mut live = vec![];
        loop {
            let activation = step(&core, &workflow).await;
            if activation.is_replaying {
                continue;
            }
            live.extend(flush_results(&activation));
            match activation.jobs[0].variant.as_ref() {
                Some(Job::FireTimer(_)) => {
                    wait_for_events(&client, &workflow_id, EventType::WorkflowTaskCompleted, 2)
                        .await;
                    leave_and_signal("1").await;
                }
                Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => {
                    wait_for_events(&client, &workflow_id, EventType::WorkflowTaskCompleted, 3)
                        .await;
                    leave_and_signal("2").await;
                }
                Some(Job::ResolveStreamFlush(_)) => break live,
                _ => {}
            }
        }
    };
    let live = bounded(run).await;

    let not_found = StreamFailure {
        reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
        message: "Nobody created the Stream".to_string(),
    };
    let kept = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(not_found.clone()),
        }],
        ..core_flush_marker("missing", 1, &[], &[])
    };
    let history = starter.get_history().await;
    assert_eq!(markers_by_task(&history)[1], [kept]);
    let [refused, flushed_after] = &live[..] else {
        panic!("{live:?}");
    };
    let expected = ("stream_not_found".to_string(), not_found.message);
    assert_eq!(failure_of(refused), expected);
    assert_eq!(*flushed_after, flushed(2, vec![]));
    assert_eq!(store.requests().len(), 1);
}

// A new run of Workflow code that adds a flush after each append takes the flush results from
// History. Flush 1 returns the offset of append 1, and flush 2 fails with the refusal of append 2.
#[tokio::test]
async fn flushes_that_a_new_run_adds_take_their_results_from_history() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("flushes_added_in_new_run", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let refused = StreamError::new(AnyReason::Unsupported, "The Store refused it");
    let complete_with = async |commands: Vec<Command>| {
        respond(&core, &run_id, commands).await;
    };
    let run = async {
        core.poll_workflow_activation().await.unwrap();
        // Lang hands the appends over early, so the completion's marker has their results.
        core.submit_stream_commands(&run_id, vec![append(1, "s", STORE).into()]);
        store.wait_for_answers(1).await;
        store.refuse_next(refused.clone());
        core.submit_stream_commands(&run_id, vec![append(2, "s", STORE).into()]);
        store.wait_for_answers(2).await;
        complete_with(vec![]).await;
        evict(&core, &run_id).await;
        signal(&handle, "go").await;
        let mut results = vec![];
        while results.len() < 2 {
            let activation = core.poll_workflow_activation().await.unwrap();
            results.extend(flush_results(&activation));
            let commands = match activation.jobs[0].variant.as_ref() {
                Some(Job::InitializeWorkflow(_)) => vec![
                    append(1, "s", STORE),
                    flush(1, "s", STORE),
                    append(2, "s", STORE),
                    flush(2, "s", STORE),
                ],
                _ if results.len() == 2 => vec![complete()],
                _ => vec![],
            };
            complete_with(commands).await;
        }
        results
    };
    let results = bounded(run).await;

    let offset = store.records("s")[0].offset.clone();
    let refusal = StreamRefusal {
        seq: 2,
        failure: Some(StreamFailure {
            reason: "STREAM_ERROR_REASON_UNSUPPORTED".to_string(),
            message: "The Store refused it".to_string(),
        }),
    };
    let marker = StreamFlushMarkerData {
        refusals: vec![refusal],
        ..core_flush_marker("s", 2, &offset, &[1, 2])
    };
    let history = starter.get_history().await;
    assert_eq!(markers_by_task(&history)[0], [marker]);
    let [first, second] = &results[..] else {
        panic!("{results:?}");
    };
    assert_eq!(*first, flushed(1, offset));
    let expected = ("stream_unsupported".to_string(), refused.message);
    assert_eq!(failure_of(second), expected);
    assert_eq!(bodies(&store, "s"), [1]);
}

// Local Activity and flush results that arrive while an activation is outstanding go to the next
// one in arrival order, after the results that the commands of its completion have. Those commands
// issue flush 4, whose appends all have a result, and cancel Local Activity 3. Core resolves the
// Local Activity when it handles the cancel, and flush 4 after all commands. Each marker records
// its position, so a replay gives the same order.
#[tokio::test]
async fn local_activity_and_flush_results_keep_their_order() {
    let (store, runtimes) = store(&["s", "t", "u"]).await;
    store.hold_stream("t");
    store.hold_stream("u");
    let mut starter = starter("local_activity_and_flush_order", runtimes);
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![
                local_activity(1),
                local_activity(2),
                append(1, "s", STORE),
                flush(1, "s", STORE),
                append(2, "t", STORE),
                flush(2, "t", STORE),
                append(3, "u", STORE),
                flush(3, "u", STORE),
            ],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => vec![
                flush(4, "s", STORE),
                local_activity(3),
                RequestCancelLocalActivity { seq: 3 }.into(),
            ],
            _ => vec![complete()],
        }
    };
    let run = async {
        let mut live = vec![summary(&step(&core, &workflow).await)];
        let mut tokens = HashMap::new();
        for _ in 0..2 {
            let task = core.poll_activity_task().await.unwrap();
            let Some(activity_task::Variant::Start(start)) = task.variant else {
                panic!("expected a Local Activity start, received {task:?}");
            };
            tokens.insert(start.activity_id, task.task_token);
        }
        let first = core.poll_workflow_activation().await.unwrap();
        live.push(summary(&first));
        for (answers, stream, local) in [(2, "u", "2"), (3, "t", "1")] {
            store.release_stream(stream);
            store.wait_for_answers(answers).await;
            let done = ActivityTaskCompletion {
                task_token: tokens[local].clone(),
                result: Some(ActivityExecutionResult::ok(vec![1].into())),
            };
            core.complete_activity_task(done).await.unwrap();
        }
        respond(&core, &first.run_id, workflow(&first)).await;
        live.push(summary(&step(&core, &workflow).await));

        let history = starter.get_history().await;
        let replay = replay_with_no_store(&history, workflow).await;
        (live, history, replay)
    };
    let (live, history, (replayed, evicted)) = bounded(run).await;

    let last = [
        "local 3", "flush 4", "flush 3", "local 2", "flush 2", "local 1",
    ];
    assert_eq!(live, [&["init"][..], &["flush 1"], &last]);
    let place =
        |data: &StreamFlushMarkerData| (data.seq, data.activation_index, data.activation_sub_index);
    let recorded: Vec<_> = flush_markers(&history).iter().map(place).collect();
    assert_eq!(recorded, [(1, 1, 0), (4, 2, 1), (3, 2, 2), (2, 2, 4)]);
    let recorded: Vec<_> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::MarkerRecordedEventAttributes(marker))
                if marker.marker_name == LOCAL_ACTIVITY_MARKER_NAME =>
            {
                extract_local_activity_marker_data(&marker.details)
            }
            _ => None,
        })
        .map(|data| (data.seq, data.activation_index, data.activation_sub_index))
        .collect();
    let expected = [
        (3, Some(2), Some(0)),
        (2, Some(2), Some(3)),
        (1, Some(2), Some(5)),
    ];
    assert_eq!(recorded, expected);
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, live);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// An eviction while a Local Activity runs reports a completion with only the marker of append 1.
// The next run replays that marker, so it doesn't send append 1 again.
#[tokio::test]
async fn an_eviction_reports_the_marker_of_written_appends() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("eviction_reports_marker", runtimes);
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE), local_activity(1)],
            Some(Job::ResolveActivity(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let started = Notify::new();
    // The first run's Local Activity runs until the eviction cancels it, and the next run's one
    // completes.
    let local_activities = async {
        let first = core.poll_activity_task().await.unwrap();
        started.notify_one();
        while let Ok(task) = core.poll_activity_task().await {
            let cancelled = matches!(task.variant, Some(activity_task::Variant::Cancel(_)));
            assert_eq!(task.task_token == first.task_token, cancelled, "{task:?}");
            let result = if cancelled {
                ActivityExecutionResult::cancel_from_details(None)
            } else {
                ActivityExecutionResult::ok(vec![1].into())
            };
            let done = ActivityTaskCompletion {
                task_token: task.task_token,
                result: Some(result),
            };
            core.complete_activity_task(done).await.unwrap();
        }
    };
    let run = async {
        step(&core, &workflow).await;
        started.notified().await;
        store.wait_for_answers(1).await;
        evict(&core, &run_id).await;
        let replayed = step(&core, &workflow).await;
        assert!(replayed.is_replaying, "{replayed:?}");
        assert_eq!(summary(&step(&core, &workflow).await), ["local 1"]);
    };
    bounded(async {
        tokio::select! {
            () = run => {}
            () = local_activities => unreachable!(),
        }
    })
    .await;

    assert_eq!(store.requests().len(), 1);
    let offset = store.records("s")[0].offset.clone();
    let history = starter.get_history().await;
    let markers = markers_by_task(&history);
    assert_eq!(markers[0], [core_flush_marker("s", 1, &offset, &[1])]);
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
}

// A replay resolves each flush in the same activation as the first run, though a rejected Update
// left no event. Workflow Task 1 completes at its heartbeat, because the Store holds append 1, and
// the server sends the Update with the next one. Flush 2 belongs to the handler of a later Update.
#[tokio::test]
async fn flushes_around_updates_replay_as_the_first_run() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
    let mut starter = starter("flushes_around_updates", runtimes);
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE), flush(1, "s", STORE)],
            Some(Job::DoUpdate(update)) if update.name == "rejected" => vec![reject(update)],
            Some(Job::DoUpdate(update)) => {
                vec![accept(update), append(2, "s", STORE), flush(2, "s", STORE)]
            }
            Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => {
                vec![complete_update("accepted"), complete()]
            }
            _ => vec![],
        }
    };
    let run = async {
        let mut live = vec![summary(&step(&core, &workflow).await)];
        let updates = async {
            assert!(update(&handle, "rejected").await.is_err());
            update(&handle, "accepted").await.unwrap();
        };
        let drive = async {
            for _ in 0..4 {
                let activation = step(&core, &workflow).await;
                if matches!(activation.jobs[0].variant, Some(Job::DoUpdate(_))) {
                    store.release_stream("s");
                }
                live.push(summary(&activation));
            }
        };
        tokio::join!(updates, drive);
        let history = starter.get_history().await;
        (live, replay_with_no_store(&history, workflow).await)
    };
    let (live, (replayed, evicted)) = bounded(run).await;

    let expected = [["init"], ["update"], ["flush 1"], ["update"], ["flush 2"]];
    assert_eq!(live, expected);
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, [["init"], ["flush 1"], ["update"], ["flush 2"]]);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// An append's `seq` is part of its request id, so a Store would take a repeated `seq` for a
// resend. That, an invalid Stream id, or a Store with no runtime fails the Workflow Task.
#[rstest::rstest]
#[case::append_seq_twice(
    vec![append(1, "s", STORE), append(1, "s", STORE)],
    "Stream append has seq 1, and it must be greater than 1"
)]
#[case::flush_seq_twice(
    vec![append(1, "s", STORE), flush(1, "s", STORE), flush(1, "s", STORE)],
    "Stream flush has seq 1, and it must be greater than 1"
)]
#[case::flush_no_stream_id(vec![flush(1, "", STORE)], "Stream flush 1 is invalid")]
#[case::flush_no_runtime(vec![flush(1, "s", "other")], "no Stream runtime for the Store `other`")]
#[tokio::test]
async fn a_stream_command_that_is_not_valid_fails_its_workflow_task(
    #[case] commands: Vec<Command>,
    #[case] message: &str,
) {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("stream_command_not_valid", runtimes);
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let run = async {
        step(&core, |_| commands).await;
        assert!(is_eviction(&step(&core, |_| vec![]).await));
        step(&core, |_| vec![complete()]).await;
    };
    bounded(run).await;

    let history = starter.get_history().await;
    let failures = task_failures(&history);
    let [(WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure, failure)] = &failures[..] else {
        panic!("{failures:?}");
    };
    assert!(failure.contains(message), "{failure}");
    assert_eq!(store.requests(), []);
}

// A Worker with no Local Activity manager runs the Workflow Task heartbeat timer itself. A Store
// outage still completes the Workflow Task at its heartbeat, and after `outage_deadline` the
// flush fails with `StoreUnavailable`. Append 1 stays pending, so the Store writes it after the
// outage, and then append 2. `FlushStream` 2 returns the offset of append 2.
#[tokio::test]
async fn a_store_outage_completes_the_task_at_its_heartbeat_with_no_local_activity_manager() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
    // `outage_deadline` passes after the heartbeat of Workflow Task 1, at 16 s, and before the
    // heartbeat of Workflow Task 2, at 32 s.
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::from_secs(24))
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = starter("store_outage_at_heartbeat", runtimes);
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE), flush(1, "s", STORE)],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => {
                vec![append(2, "s", STORE), flush(2, "s", STORE)]
            }
            _ => vec![complete()],
        }
    };
    let run = async {
        step(&core, &workflow).await;
        let failed = core.poll_workflow_activation().await.unwrap();
        // Append 1 is past the deadline, so flush 2 fails too unless Core has its result first.
        store.release_stream("s");
        store.wait_for_answers(1).await;
        respond(&core, &failed.run_id, workflow(&failed)).await;
        let written = step(&core, &workflow).await;
        [failed, written].map(|activation| flush_results(&activation))
    };
    let [failed, written] = bounded(run).await;

    assert_eq!(failure_of(&failed[0]).0, "stream_store_unavailable");
    let offset = store.records("s")[1].offset.clone();
    assert_eq!(written, [flushed(2, offset)]);
    assert_eq!(store.requests().len(), 2);
    assert_eq!(bodies(&store, "s"), [1, 2]);
    // Workflow Task 1 completed at its heartbeat, and Workflow Task 2 ends the Workflow.
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 2);
    assert_eq!(
        markers_by_task(&history)[0],
        [core_flush_marker("s", 0, &[], &[1])]
    );
}

// After an outage fails flush 1 and the run leaves the cache, the next run sends append 1 again
// with its first request id, since History has no result for it. The marker of flush 2 drops only
// the pending appends of its own Stream `t`. If it dropped append 1 too, that Record would be lost.
#[tokio::test]
async fn a_new_run_sends_the_append_that_was_pending_after_an_outage() {
    let (store, runtimes) = store(&["s", "t"]).await;
    store.hold_stream("s");
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::from_millis(100))
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = starter("pending_after_outage", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE), flush(1, "s", STORE)],
            Some(Job::SignalWorkflow(signal)) if signal.signal_name == "t" => {
                vec![append(2, "t", STORE), flush(2, "t", STORE)]
            }
            Some(Job::SignalWorkflow(_)) => vec![flush(3, "s", STORE)],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 3 => vec![complete()],
            _ => vec![],
        }
    };
    let steps = async |count: usize| {
        let mut results = vec![];
        for _ in 0..count {
            results.extend(flush_results(&step(&core, &workflow).await));
        }
        results
    };
    let run = async {
        let mut live = steps(2).await;
        signal(&handle, "t").await;
        live.extend(steps(2).await);
        evict(&core, &run_id).await;
        store.wait_until(|store| store.pending_calls() == 0).await;
        store.release_stream("s");
        signal(&handle, "s").await;
        (live, steps(6).await)
    };
    let (live, next_run) = bounded(run).await;

    assert_eq!([bodies(&store, "s"), bodies(&store, "t")], [[1], [2]]);
    let offsets = ["s", "t"].map(|id| store.records(id)[0].offset.clone());
    let [failed, written] = &live[..] else {
        panic!("{live:?}");
    };
    assert_eq!(failure_of(failed).0, "stream_store_unavailable");
    assert_eq!(*written, flushed(2, offsets[1].clone()));
    let expected = [
        failed.clone(),
        written.clone(),
        flushed(3, offsets[0].clone()),
    ];
    assert_eq!(next_run, expected);
    let requests = store.requests();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(requests[0], requests[2]);
}

// A Store panic that ends Core's Store task leaves flush 1 with no result, so Workflow Task 1 fails
// at its heartbeat. The retry starts a new task, which writes append 1.
#[tokio::test]
async fn a_task_that_ends_fails_the_workflow_task_at_its_heartbeat() {
    let (store, runtimes) = store(&["s"]).await;
    store.panic_past_the_call();
    let mut starter = starter("stream_task_ends", runtimes);
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let init = [append(1, "s", STORE), flush(1, "s", STORE)];
    let run = async {
        drive_flushes(&core, &init, 1).await;
        drive_flushes(&core, &init, 1).await
    };
    let (retry, _) = bounded(run).await;

    let offset = store.records("s")[0].offset.clone();
    assert_eq!(retry, [flushed(1, offset)]);
    assert_eq!(bodies(&store, "s"), [1]);
    let history = starter.get_history().await;
    let failures = task_failures(&history);
    assert!(
        matches!(
            failures[..],
            [(WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure, _)]
        ),
        "{failures:?}"
    );
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 1);
    assert_eq!(count_of(&history, EventType::WorkflowTaskTimedOut), 0);
}

// Lang sends appends 1 and 2 to Core while the first activation is open, and the Store writes them
// before the completion arrives. The completion has the flush and append 3. History is the same as
// without the early hand-off, so a replay with no Store gives the same activations.
#[tokio::test]
async fn appends_handed_over_early_reach_the_store_before_the_completion() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("early_hand_off", runtimes);
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "s", STORE),
                append(2, "s", STORE),
                flush(1, "s", STORE),
                append(3, "s", STORE),
            ],
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            other => panic!("unexpected job {other:?}"),
        }
    };
    let run = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let mut early = workflow(&init);
        let completed = early.split_off(2);
        core.submit_stream_commands(&run_id, early.into_iter().map(Into::into).collect());
        store.wait_for_answers(2).await;
        assert_eq!(bodies(&store, "s"), [1, 2]);
        respond(&core, &run_id, completed).await;
        let resolved = core.poll_workflow_activation().await.unwrap();
        let second = store.records("s")[1].offset.clone();
        assert_eq!(flush_results(&resolved), [flushed(1, second)]);
        respond(&core, &run_id, workflow(&resolved)).await;
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (history, replayed, evicted)
    };
    let (history, replayed, evicted) = bounded(run).await;

    assert_eq!(bodies(&store, "s"), [1, 2, 3]);
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, [["init"], ["flush 1"]]);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// An append fails its Workflow Task in a run with chunking on, because a replay of the run could
// deliver its flush results in other activations. An SDK that leaves chunking on completed the
// first Workflow Task. That sets the mode of the run, even though the second completion turns it
// off. In replay, the append comes from code that changed after the first run.
#[rstest::rstest]
#[case::live(["other", "go"])]
#[case::in_replay(["go", "other"])]
#[tokio::test]
async fn an_append_fails_its_workflow_task_in_a_run_with_chunking_on(#[case] signals: [&str; 2]) {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("append_with_chunking_on", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let task_queue = TaskQueue {
        name: starter.get_task_queue().to_owned(),
        ..Default::default()
    };
    // Core polls only once the test asks it for an activation, so the test takes these Workflow
    // Tasks.
    for (turns_chunking_off, name) in [false, true].into_iter().zip(signals) {
        let poll = PollWorkflowTaskQueueRequest {
            namespace: client.namespace().to_owned(),
            task_queue: Some(task_queue.clone()),
            identity: "older-sdk".to_owned(),
            ..Default::default()
        };
        let task = client
            .clone()
            .poll_workflow_task_queue(poll.into_request())
            .await
            .unwrap()
            .into_inner();
        let flags = WorkflowTaskCompletedMetadata {
            core_used_flags: vec![CoreInternalFlags::DisableWorkflowTaskChunking as u32],
            ..Default::default()
        };
        let completion = RespondWorkflowTaskCompletedRequest {
            namespace: client.namespace().to_owned(),
            task_token: task.task_token,
            identity: "older-sdk".to_owned(),
            sdk_metadata: turns_chunking_off.then_some(flags),
            ..Default::default()
        };
        client
            .clone()
            .respond_workflow_task_completed(completion.into_request())
            .await
            .unwrap();
        signal(&handle, name).await;
    }
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let go = activation.jobs.iter().any(|job| {
            matches!(&job.variant, Some(Job::SignalWorkflow(signal)) if signal.signal_name == "go")
        });
        if go {
            vec![append(1, "s", STORE)]
        } else {
            vec![]
        }
    };
    let run = async { while !is_eviction(&step(&core, &workflow).await) {} };
    bounded(run).await;

    assert_eq!(store.requests(), []);
    let history = starter.get_history().await;
    let (_, message) = &task_failures(&history)[0];
    assert!(message.contains("this run has it on"), "{message}");
}

// A command that Core rejects at an early hand-off fails the Workflow Task when the activation
// completes. The append handed over before it still reaches the Store. In the retry, Core drops an
// append that lang hands over with no activation open.
#[tokio::test]
async fn a_rejected_early_command_fails_the_workflow_task_at_completion() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("rejected_early_command", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let run = async {
        core.poll_workflow_activation().await.unwrap();
        let timer = StartTimer::default().into();
        let early = [append(1, "s", STORE), timer, append(2, "s", STORE)];
        core.submit_stream_commands(&run_id, early.into_iter().map(Into::into).collect());
        store.wait_for_answers(1).await;
        respond(&core, &run_id, vec![append(3, "s", STORE)]).await;
        assert!(is_eviction(&step(&core, |_| vec![]).await));
        step(&core, |_| vec![]).await;
        core.submit_stream_commands(&run_id, vec![append(4, "s", STORE).into()]);
        signal(&handle, "go").await;
        step(&core, |_| vec![complete()]).await;
    };
    bounded(run).await;

    assert_eq!(store.requests().len(), 1);
    let failures = task_failures(&starter.get_history().await);
    assert!(
        matches!(&failures[..], [(_, message)] if message.contains("isn't a Stream command")),
        "{failures:?}"
    );
}

// When lang fails an activation as nondeterministic, Core drops a command that it rejected at an
// early hand-off. The Workflow fails as it would without the command.
#[tokio::test]
async fn a_failed_activation_drops_the_commands_handed_over_early() {
    let (_, runtimes) = store(&[]).await;
    let mut starter = CoreWfStarter::new("failed_activation_drops_early_commands");
    starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = runtimes.clone();
        config.workflow_failure_errors = HashSet::from([WorkflowErrorType::Nondeterminism]);
    });
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let workflow_id = starter.get_wf_id().to_string();
    let run = async {
        core.poll_workflow_activation().await.unwrap();
        let timer = Command::from(StartTimer::default());
        core.submit_stream_commands(&run_id, vec![timer.into()]);
        let failed = WorkflowActivationCompletion::fail(
            run_id.clone(),
            "changed".into(),
            Some(WorkflowTaskFailedCause::NonDeterministicError),
        );
        core.complete_workflow_activation(failed).await.unwrap();
        wait_for_events(&client, &workflow_id, EventType::WorkflowExecutionFailed, 1).await;
    };
    bounded(run).await;

    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
}

// Appends over `max_pending_append_bytes` wait for the held append 1, so Workflow Task 3 fails at
// its heartbeat. The retry sends append 1 again with its request id and writes each Record once.
// The limit is per Store, so append 2 to Store `other` doesn't wait.
#[tokio::test]
async fn appends_over_the_limit_fail_the_workflow_task_and_the_retry_writes_them_once() {
    let (store, other) = (
        Arc::new(MemoryStore::default()),
        Arc::new(MemoryStore::default()),
    );
    create(&store, "s").await;
    create(&other, "t").await;
    store.hold_stream("s");
    let runtime = |store: &Arc<MemoryStore>| {
        Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()))
    };
    let runtimes = [
        (STORE.to_string(), runtime(&store)),
        ("other".to_string(), runtime(&other)),
    ];
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    let runtimes = StreamRuntimes::new(runtimes)
        .unwrap()
        .with_settings(settings);
    let mut starter = starter("pending_append_limit", runtimes);
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::SignalWorkflow(signal)) if signal.signal_name == "a" => {
                vec![append(2, "t", "other")]
            }
            Some(Job::SignalWorkflow(signal)) if signal.signal_name == "b" => {
                let early = vec![append(3, "s", STORE).into()];
                core.submit_stream_commands(&activation.run_id, early);
                vec![append(4, "t", "other")]
            }
            Some(Job::SignalWorkflow(_)) => vec![complete()],
            Some(Job::RemoveFromCache(_)) => vec![],
            other => panic!("unexpected job {other:?}"),
        }
    };
    let run = async {
        step(&core, &workflow).await;
        store.wait_until(|store| store.requests().len() == 1).await;
        signal(&handle, "a").await;
        step(&core, &workflow).await;
        other
            .wait_until(|other| other.records("t").len() == 1)
            .await;
        signal(&handle, "b").await;
        step(&core, &workflow).await;
        let evicted = step(&core, &workflow).await;
        assert!(is_eviction(&evicted), "{evicted:?}");
        assert_eq!([store.requests().len(), other.requests().len()], [1, 1]);
        // The retry replays Workflow Tasks 1 and 2, and holds append 3 behind append 1.
        for _ in 0..3 {
            step(&core, &workflow).await;
        }
        store.wait_until(|store| store.requests().len() == 2).await;
        store.release_stream("s");
        store
            .wait_until(|store| store.records("s").len() == 2)
            .await;
        other
            .wait_until(|other| other.records("t").len() == 2)
            .await;
        signal(&handle, "c").await;
        step(&core, &workflow).await;
    };
    bounded(run).await;

    assert_eq!([bodies(&store, "s"), bodies(&other, "t")], [[1, 3], [2, 4]]);
    let history = starter.get_history().await;
    let failures = task_failures(&history);
    let [(WorkflowTaskFailedCause::PendingStreamAppendsLimitExceeded, message)] = &failures[..]
    else {
        panic!("{failures:?}");
    };
    assert!(message.contains("Store `mem`"), "{message}");
    // The retry completes its Workflow Task once the Store writes append 1, so its marker for `s`
    // records that result.
    let retry = &markers_by_task(&history)[2];
    let of_s = retry.iter().find(|marker| marker.stream_id == "s").unwrap();
    assert!(of_s.appended_through >= 1, "{retry:?}");
}

// An append that lang hands over before it rejects an Update fails the Workflow Task, and nothing
// reaches the Store. The Workflow Task has only the Update, and a rejected Update can't issue
// commands.
#[tokio::test]
async fn an_append_with_a_rejected_update_fails_the_workflow_task() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("append_with_rejected_update", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let Some(Job::DoUpdate(update)) = &activation.jobs[0].variant else {
            return vec![];
        };
        core.submit_stream_commands(&run_id, vec![append(1, "s", STORE).into()]);
        vec![reject(update)]
    };
    let run = async {
        step(&core, &workflow).await;
        // The Update comes after Workflow Task 1, so it has a separate Workflow Task.
        let update = async {
            let _ = update(&handle, "u").await;
            std::future::pending::<()>().await
        };
        tokio::select! {
            () = async { while !is_eviction(&step(&core, &workflow).await) {} } => {}
            () = update => unreachable!(),
        }
    };
    bounded(run).await;

    assert_eq!(store.requests(), []);
    let history = starter.get_history().await;
    let failures = task_failures(&history);
    assert!(
        matches!(
            failures[..],
            [(WorkflowTaskFailedCause::NonDeterministicError, _)]
        ),
        "{failures:?}"
    );
}

// A new run that holds append 1 sends it in a new Workflow Task when Workflow code rejects an
// Update. Append 1 has no result in History, and a rejected Update's Workflow Task can't send it.
#[tokio::test]
async fn an_append_held_for_a_rejected_update_goes_out_in_a_new_workflow_task() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
    let mut starter = starter("append_held_for_rejected_update", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::DoUpdate(update)) => vec![reject(update)],
            Some(Job::SignalWorkflow(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let rejected_then_signal = async {
        assert!(update(&handle, "u").await.is_err());
        store
            .wait_until(|store| !store.records("s").is_empty())
            .await;
        signal(&handle, "done").await;
    };
    let run = async {
        step(&core, &workflow).await;
        evict(&core, &run_id).await;
        // The run stopped its call, so append 1 has no result in History.
        store.wait_until(|store| store.pending_calls() == 0).await;
        store.release_stream("s");
        let drive = async {
            loop {
                let activation = step(&core, &workflow).await;
                if matches!(activation.jobs[0].variant, Some(Job::SignalWorkflow(_))) {
                    break;
                }
            }
        };
        tokio::join!(drive, rejected_then_signal);
    };
    bounded(run).await;

    assert_eq!(bodies(&store, "s"), [1]);
    let requests = store.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
}

// The next run sends append 1 again once Workflow code accepts an Update, and that append counts as
// pending. Core holds append 2 of the Update handler, so the Workflow Task fails at its heartbeat.
#[tokio::test]
async fn an_append_that_a_new_run_sends_again_counts_as_pending() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = starter("resent_append_counts_as_pending", runtimes);
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::DoUpdate(update)) => {
                vec![accept(update), append(2, "s", STORE), flush(1, "s", STORE)]
            }
            _ => vec![],
        }
    };
    let update = async {
        let _ = update(&handle, "u").await;
        std::future::pending::<()>().await
    };
    let run = async {
        step(&core, &workflow).await;
        store.wait_until(|store| store.pending_calls() == 1).await;
        evict(&core, &run_id).await;
        // The run stopped its held call, so only the next run's call of append 1 can wait.
        store.wait_until(|store| store.pending_calls() == 0).await;
        tokio::select! {
            () = async { while !is_eviction(&step(&core, &workflow).await) {} } => {}
            () = update => unreachable!(),
        }
    };
    bounded(run).await;

    let requests = store.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    let history = starter.get_history().await;
    let failures = task_failures(&history);
    assert!(
        matches!(
            failures[..],
            [(
                WorkflowTaskFailedCause::PendingStreamAppendsLimitExceeded,
                _
            )]
        ),
        "{failures:?}"
    );
}

// Core ends the Workflow without waiting for appends that the Store or `max_pending_append_bytes`
// holds. It drops them, and the markers with `seq` 0 record that appends 1, 3 and 4 have no result.
#[tokio::test]
async fn the_workflow_ends_immediately_without_its_pending_appends() {
    let (store, runtimes) = store(&["a", "before", "after"]).await;
    store.hold_stream("before");
    store.hold_stream("after");
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = starter("ends_without_pending_appends", runtimes);
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    // Append 4 comes after the last command, and Core moves the last command to the end.
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "before", STORE),
                append(2, "a", STORE),
                flush(1, "a", STORE),
            ],
            Some(Job::ResolveStreamFlush(_)) => vec![
                append(3, "before", STORE),
                flush(2, "before", STORE),
                complete(),
                append(4, "after", STORE),
            ],
            other => panic!("unexpected job {other:?}"),
        }
    };
    let run = async {
        let mut live = vec![];
        for _ in 0..2 {
            live.push(summary(&step(&core, &workflow).await));
        }
        // Core evicts the run once it has reported the completion.
        assert!(is_eviction(&step(&core, |_| vec![]).await));
        // The run stopped the held calls, and nothing writes the appends once the Store is back.
        store.wait_until(|store| store.pending_calls() == 0).await;
        store.release_stream("before");
        store.release_stream("after");
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        // Appends 3 and 4 swap Streams. Each Stream keeps its count, so only the `seq` hash
        // catches the change.
        let swapped = |activation: &WorkflowActivation| {
            let mut commands = workflow(activation);
            if let [
                Command::AppendToStream(third),
                ..,
                Command::AppendToStream(fourth),
            ] = &mut commands[..]
            {
                std::mem::swap(&mut third.stream, &mut fourth.stream);
            }
            commands
        };
        // No marker counts an append to Stream `other`.
        let added = |activation: &WorkflowActivation| {
            let mut commands = workflow(activation);
            if commands.contains(&complete()) {
                commands.push(append(5, "other", STORE));
            }
            commands
        };
        let changed = [
            replay_with_no_store(&history, swapped).await.1,
            replay_with_no_store(&history, added).await.1,
        ];
        (live, history, replayed, evicted, changed)
    };
    let (live, history, replayed, evicted, changed) = bounded(run).await;

    assert_eq!(live, [vec!["init"], vec!["flush 1"]]);
    let written = [
        bodies(&store, "a"),
        bodies(&store, "before"),
        bodies(&store, "after"),
    ];
    assert_eq!(written, [vec![2], vec![], vec![]]);
    let completed = history
        .events
        .iter()
        .position(|event| event.event_type() == EventType::WorkflowTaskCompleted)
        .unwrap();
    let types: Vec<_> = history.events[completed + 1..]
        .iter()
        .map(|event| event.event_type())
        .collect();
    let completion = [
        EventType::MarkerRecorded,
        EventType::MarkerRecorded,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, completion);
    let markers = flush_markers(&history);
    let [flush, made_by_core @ ..] = &markers[..] else {
        panic!("{markers:?}");
    };
    assert_eq!((flush.seq, flush.count), (1, Some(1)));
    let dropped = [
        core_flush_marker("after", 0, &[], &[4]),
        core_flush_marker("before", 0, &[], &[1, 3]),
    ];
    assert_eq!(made_by_core, dropped);
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, live);
    assert_eq!(evicted, EvictionReason::LangRequested);
    assert_eq!(changed, [EvictionReason::Nondeterminism; 2]);
}

// A retry of a failed Workflow Task writes its append with a later attempt of the same Producer,
// with request ids that the failed attempt didn't use.
#[tokio::test]
async fn a_retry_of_a_failed_workflow_task_writes_as_a_later_attempt() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = starter("workflow_task_producers", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE), flush(1, "s", STORE)],
            Some(Job::SignalWorkflow(_)) => vec![append(2, "s", STORE), flush(2, "s", STORE)],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => vec![complete()],
            _ => vec![],
        }
    };
    let run = async {
        step(&core, &workflow).await;
        step(&core, &workflow).await;
        signal(&handle, "go").await;
        step(&core, &workflow).await;
        let resolved = core.poll_workflow_activation().await.unwrap();
        assert_eq!(summary(&resolved), ["flush 2"]);
        let failed = WorkflowActivationCompletion::fail(&run_id, "retry the writer".into(), None);
        core.complete_workflow_activation(failed).await.unwrap();
        assert!(is_eviction(&step(&core, &workflow).await));
        for _ in 0..4 {
            step(&core, &workflow).await;
        }
    };
    bounded(run).await;

    // The Records are append 1, and append 2 from both the failed attempt and its retry.
    assert_eq!(bodies(&store, "s"), [1, 2, 2]);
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
    // A request id appears in a single attempt, so the Store can't take the retry's append 2 for
    // a resend of the failed attempt's.
    let mut attempts = HashMap::new();
    for (request, request_id) in store.requests() {
        let attempt = attempt_key(request.producer.unwrap().kind.as_ref());
        assert_eq!(*attempts.entry(request_id).or_insert(attempt), attempt);
    }
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 1);
}

// On a new run, Core sends an append again with the Producer attempt and request id from History.
// The first request took them from the poll, and the Store detects the resend only if they're
// equal. The server writes the events of these Workflow Tasks only when they complete. Append 1
// comes from a second attempt, and append 2 from a Workflow Task that has only an Update.
#[tokio::test]
async fn a_resend_on_a_new_run_equals_the_first_request() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
    let mut starter = starter("resend_on_new_run", runtimes);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::DoUpdate(update)) => {
                vec![accept(update), append(2, "s", STORE), complete_update("u")]
            }
            Some(Job::SignalWorkflow(_)) => vec![flush(1, "s", STORE)],
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let run = async {
        core.poll_workflow_activation().await.unwrap();
        let failed = WorkflowActivationCompletion::fail(&run_id, "retry the task".into(), None);
        core.complete_workflow_activation(failed).await.unwrap();
        assert!(is_eviction(&step(&core, &workflow).await));
        step(&core, &workflow).await;
        let (updated, _) = tokio::join!(update(&handle, "u"), step(&core, &workflow));
        updated.unwrap();
        core.request_workflow_eviction(&run_id);
        let evicted = core.poll_workflow_activation().await.unwrap();
        assert!(is_eviction(&evicted), "{evicted:?}");
        // The run stops its calls before lang completes the eviction, so they can't overlap with
        // those of the next run.
        store.wait_until(|store| store.pending_calls() == 0).await;
        respond(&core, &run_id, vec![]).await;
        store.release_stream("s");
        signal(&handle, "go").await;
        let mut next_run = vec![];
        for _ in 0..4 {
            next_run.push(summary(&step(&core, &workflow).await));
        }
        assert_eq!(next_run, [["init"], ["update"], ["signal"], ["flush 1"]]);
    };
    bounded(run).await;

    assert_eq!(bodies(&store, "s"), [1, 2]);
    let requests = store.requests();
    let [first, second, resent @ ..] = &requests[..] else {
        panic!("{requests:?}");
    };
    assert_eq!(resent, [first.clone(), second.clone()]);
    let Some(ProducerKind::Workflow(producer)) = first.0.producer.clone().unwrap().kind else {
        panic!("{first:?} has no Workflow Producer");
    };
    assert!(producer.attempt.unwrap().attempt > 1, "{first:?}");
}

// Flush 2 waits through a completion at the heartbeat and one with a query answer. Neither records
// a marker for it, not even if its result arrives while Workflow code answers the query, because a
// marker goes in the Workflow Task that delivers the result. Otherwise a replay, which has no
// query, would deliver it in another activation.
#[tokio::test]
async fn completions_while_appends_run_replay_as_the_first_run() {
    let (store, runtimes) = store(&["s", "t"]).await;
    store.hold_stream("t");
    // `Instant` can't represent this deadline, so Core waits with no deadline.
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::MAX)
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = starter("completions_while_appends_run", runtimes);
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "t", STORE),
                append(2, "s", STORE),
                flush(1, "s", STORE),
            ],
            Some(Job::QueryWorkflow(query)) => vec![answer(query)],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => {
                vec![flush(2, "t", STORE)]
            }
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let signaled = Notify::new();
    let run = async {
        let mut live = vec![];
        let drive = async {
            loop {
                let activation = core.poll_workflow_activation().await.unwrap();
                live.push(summary(&activation));
                if matches!(activation.jobs[0].variant, Some(Job::QueryWorkflow(_))) {
                    store.release_stream("t");
                    store.wait_for_answers(2).await;
                }
                let commands = workflow(&activation);
                respond(&core, &activation.run_id, commands).await;
                match &activation.jobs[0].variant {
                    // Flush 2 keeps task 1 open, so the signal goes to task 2.
                    Some(Job::InitializeWorkflow(_)) => {
                        signal(&handle, "go").await;
                    }
                    Some(Job::SignalWorkflow(_)) => signaled.notify_one(),
                    Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => break,
                    _ => {}
                }
            }
        };
        let query = async {
            // Task 2 stays open until its heartbeat, so the server sends the query with task 3.
            signaled.notified().await;
            let query = UntypedQuery::<UntypedWorkflow>::new("q");
            let options = WorkflowQueryOptions::default();
            handle
                .query(query, RawValue::empty(), options)
                .await
                .unwrap();
        };
        tokio::join!(drive, query);
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (live, history, replayed, evicted)
    };
    let (live, history, replayed, evicted) = bounded(run).await;

    let expected = [["init"], ["flush 1"], ["signal"], ["query"], ["flush 2"]];
    assert_eq!(live, expected);
    // Task 2 has no marker with `seq` 0 either. The watermark of `t` didn't change, and task 1
    // counted append 1.
    let tasks = markers_by_task(&history);
    let seqs = tasks
        .iter()
        .map(|markers| markers.iter().map(|marker| marker.seq).collect());
    assert_eq!(
        Vec::<Vec<u32>>::from_iter(seqs),
        [vec![1, 0], vec![], vec![], vec![2]]
    );
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, [["init"], ["flush 1"], ["signal"], ["flush 2"]]);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// A new run drops the late refusal of a call that the previous run stopped. That call of append 1
// blocks its thread while the run leaves the cache, and the next run calls the Store again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_run_drops_the_late_result_of_a_stopped_call() {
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
                // The other tasks of this thread move to another one. If the task of the gRPC
                // connection stayed here, it couldn't run, and the test would hang.
                tokio::task::block_in_place(|| released.recv())
                    .expect("The test releases the first call");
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
    let store = Arc::new(MemoryStore::default());
    create(&store, "s").await;
    store.hold_stream("s");
    let (entered, in_store) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (dropped, mut dropped_calls) = mpsc::unbounded_channel();
    let blocking = Blocking {
        store: store.clone(),
        first: Mutex::new(Some((entered, released))),
        dropped,
    };
    let runtime = Arc::new(StreamRuntime::new(
        Arc::new(blocking),
        StoreLimits::default(),
    ));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]).unwrap();
    let mut starter = starter("late_result_of_stopped_call", runtimes);
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let init = [
        append(1, "s", STORE),
        append(2, "s", STORE),
        flush(1, "s", STORE),
    ];
    let leave = async {
        in_store.await.unwrap();
        core.request_workflow_eviction(&run_id);
        std::future::pending::<()>().await
    };
    let answer_late = async {
        store.wait_until(|store| store.pending_calls() == 2).await;
        release.send(()).unwrap();
        // The stopped task sends its result before it ends, and drops its own call of append 2.
        dropped_calls.recv().await.unwrap();
        store.release_stream("s");
        std::future::pending::<()>().await
    };
    let run = async {
        let (_, evicted) = tokio::select! {
            driven = drive_flushes(&core, &init, 1) => driven,
            () = leave => unreachable!(),
        };
        let (results, _) = tokio::select! {
            driven = drive_flushes(&core, &init, 1) => driven,
            () = answer_late => unreachable!(),
        };
        (evicted, results)
    };
    let (evicted, results) = bounded(run).await;

    assert_eq!(evicted, Some(EvictionReason::LangRequested));
    let offset = store.records("s")[1].offset.clone();
    assert_eq!(results, [flushed(1, offset)]);
    assert_eq!(bodies(&store, "s"), [1, 2]);
}

// Another Worker completes Workflow Task 2 while the cached run waits for append 1. The cached run
// could deliver results in other activations than History has, so it fails Workflow Task 3, and the
// retry replays from History. A query in between can't fail a Workflow Task, so the cached run
// answers it.
#[tokio::test]
async fn a_cached_run_that_missed_a_task_replays_from_history() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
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
    // `core` can take Workflow Task 1 only, until the test grants more tickets.
    let slots = Arc::new(TicketedWftSlots {
        nonsticky: Semaphore::new(1),
        sticky: Semaphore::new(0),
    });
    let mut tuner = TunerBuilder::default();
    tuner.workflow_slot_supplier(slots.clone());
    starter.set_core_tuner(Arc::new(tuner.build()));
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::QueryWorkflow(query)) => vec![answer(query)],
            Some(Job::SignalWorkflow(signal)) if signal.signal_name == "go" => {
                vec![flush(1, "s", STORE)]
            }
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let run = async {
        step(&core, &workflow).await;
        signal(&handle, "other").await;
        let other = other_starter.get_core_worker().await;
        assert_eq!(summary(&step(&other, &workflow).await), ["init"]);
        assert_eq!(summary(&step(&other, &workflow).await), ["signal"]);
        other.drain_pollers_and_shutdown_ref().await;
        slots.grant_all();
        let query = UntypedQuery::<UntypedWorkflow>::new("q");
        let query = handle.query(query, RawValue::empty(), WorkflowQueryOptions::default());
        let cached = async { [step(&core, &workflow).await, step(&core, &workflow).await] };
        let (answered, cached) = tokio::join!(query, cached);
        answered.unwrap();
        assert_eq!(cached.each_ref().map(summary), [["signal"], ["query"]]);
        signal(&handle, "go").await;
        let evicted = step(&core, &workflow).await;
        assert!(is_eviction(&evicted), "{evicted:?}");
        store.release_stream("s");
        let mut retried = vec![];
        for _ in 0..4 {
            retried.push(summary(&step(&core, &workflow).await));
        }
        assert_eq!(retried, [["init"], ["signal"], ["signal"], ["flush 1"]]);
    };
    bounded(run).await;
    assert_eq!(bodies(&store, "s"), [1]);
    let failures = task_failures(&starter.get_history().await);
    let [(cause, message)] = &failures[..] else {
        panic!("{failures:?}");
    };
    // A nondeterminism error could fail the Workflow, and its code didn't change.
    assert_eq!(
        *cause,
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    );
    assert!(
        message.contains("which this run didn't complete"),
        "{message}"
    );
}
