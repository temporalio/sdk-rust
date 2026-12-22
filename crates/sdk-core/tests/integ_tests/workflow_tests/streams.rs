//! Workflow Stream append and flush tests against a dev server. A real server writes the History
//! and counts the Workflow Task attempts, so these tests check Producer attempts, markers and
//! replay against what it actually records.

use crate::{
    common::{CoreWfStarter, init_core_replay_preloaded},
    integ_tests::update_tests::TicketedWftSlots,
};
use futures_util::{StreamExt, future::BoxFuture};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    task::Poll,
    time::Duration,
};
use temporalio_client::{
    Client, NamespacedClient, UntypedQuery, UntypedSignal, UntypedUpdate, UntypedWorkflow,
    WorkflowExecuteUpdateOptions, WorkflowFetchHistoryOptions, WorkflowQueryOptions,
    WorkflowSignalOptions, grpc::WorkflowService,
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
                QueryWorkflow, ResolveStreamFlush, StreamFlushed, WorkflowActivation,
                remove_from_cache::EvictionReason, resolve_stream_flush,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{
                ActivityCancellationType, AppendToStream, CompleteWorkflowExecution, FlushStream,
                QueryResult, QuerySuccess, RequestCancelLocalActivity, ScheduleLocalActivity,
                StartTimer, UpdateResponse, update_response, workflow_command::Variant as Command,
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
    StreamRuntimes, StreamSettings, TunerBuilder, Worker, WorkflowErrorType, prost_dur,
    replay::HistoryForReplay,
    test_help::{CoreInternalFlags, WorkerExt, stream_store::MemoryStore},
};
use temporalio_streams::{
    AnyReason, AppendError, AppendReason, CreateError, DescribeError, ReadError, StreamError,
    StreamRuntime, StreamStore,
    attempt::{attempt_key, producer_key},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, Producer, ReadRecordsRequest,
        ReadRecordsResponse, WorkflowProducer, WorkflowTaskAttempt, producer::Kind as ProducerKind,
        sdk::StreamRef,
    },
    record::StoreLimits,
};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};
use tonic::IntoRequest;

const STORE: &str = "mem";

/// The Workflow Task timeout of the tests that wait for a Workflow Task heartbeat. Core completes
/// or fails the task at 80% of it, and the server times the task out at 100%. The 2 seconds
/// between them keep a slow runner from a timeout, which would give the append another attempt.
const HEARTBEAT_TASK_TIMEOUT: Duration = Duration::from_secs(10);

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

/// Returns the type of the failure of `result`, or panics if it succeeded.
fn failure_type(result: &ResolveStreamFlush) -> (String, String) {
    let Some(resolve_stream_flush::Status::Failed(Failure {
        message,
        failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
        ..
    })) = &result.status
    else {
        panic!("{result:?} didn't fail");
    };
    assert!(info.non_retryable);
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

/// Hashes `seqs` as Core does for the `seq_hash` of a Stream marker: 64-bit FNV-1a over the
/// little-endian bytes of each `seq`, and returns the hash most significant byte first.
fn seq_hash(seqs: &[u32]) -> Vec<u8> {
    let bytes = seqs.iter().flat_map(|seq| seq.to_le_bytes());
    let hash = bytes.fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    hash.to_be_bytes().to_vec()
}

/// The marker with `seq` 0 for Stream `id` in [`STORE`], with the watermark of the Stream, the
/// offset of the last Record written to it and the appends it counts.
fn core_flush_marker(
    id: &str,
    appended_through: u32,
    last_offset: &[u8],
    counted: &[u32],
) -> StreamFlushMarkerData {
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
        seq_hash: seq_hash(counted),
    }
}

fn flush_markers(history: &History) -> Vec<StreamFlushMarkerData> {
    markers_by_task(history).into_iter().flatten().collect()
}

/// Summarizes each job of `activation` as `init`, `flush 3`, `local 2`, `signal` or `query`.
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
        other => panic!("unexpected job {other:?}"),
    })
    .collect()
}

/// Replays `history` on a Worker with no Stream runtime, and completes each activation with the
/// commands of `workflow`. Returns the activations before the eviction, and its reason.
async fn replay_with_no_store(
    history: &History,
    mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<WorkflowActivation>, EvictionReason) {
    let history = HistoryForReplay::new(history.clone(), "fake".to_owned());
    let worker = init_core_replay_preloaded("stream_replay", [history]);
    let mut activations = vec![];
    loop {
        let activation = worker.poll_workflow_activation().await.unwrap();
        if let [job] = &activation.jobs[..]
            && let Some(Job::RemoveFromCache(eviction)) = &job.variant
        {
            let completion = WorkflowActivationCompletion::empty(activation.run_id.clone());
            worker
                .complete_workflow_activation(completion)
                .await
                .unwrap();
            return (activations, eviction.reason());
        }
        let commands = workflow(&activation);
        let completion =
            WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
        activations.push(activation);
    }
}

/// Runs Workflow code that sends `init` in its first activation and completes once it has `n`
/// flush results. Returns each activation's flush results and the eviction reason, if any.
async fn drive_flushes(
    worker: &Worker,
    init: &[Command],
    n: usize,
) -> (Vec<Vec<ResolveStreamFlush>>, Option<EvictionReason>) {
    let (mut seen, mut results) = (0, vec![]);
    while let Ok(activation) = worker.poll_workflow_activation().await {
        let run_id = activation.run_id.clone();
        if let [job] = &activation.jobs[..]
            && let Some(Job::RemoveFromCache(eviction)) = &job.variant
        {
            let completion = WorkflowActivationCompletion::empty(run_id);
            let _ = worker.complete_workflow_activation(completion).await;
            return (results, Some(eviction.reason()));
        }
        let mut commands = vec![];
        if matches!(activation.jobs[0].variant, Some(Job::InitializeWorkflow(_))) {
            commands.extend_from_slice(init);
        }
        let flushes = flush_results(&activation);
        seen += flushes.len();
        results.push(flushes);
        if seen == n {
            commands.push(complete());
        }
        let completion = WorkflowActivationCompletion::from_cmds(run_id, commands);
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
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
    let mut starter = CoreWfStarter::new("stream_append_order");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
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
    let drive = drive_flushes(&core, &init, 4);
    let (live, _) = tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), [1, 3, 5]);
    assert_eq!(bodies(&store, "t"), [2, 4]);
    let last = |id: &str| store.records(id).last().unwrap().offset.clone();
    let mut results = live.concat();
    results.sort_by_key(|result| result.seq);
    assert_eq!(results[..2], [flushed(1, last("s")), flushed(2, last("t"))]);
    assert_eq!(failure_type(&results[2]).0, "stream_not_found");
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

    let replay = |init: Vec<Command>| {
        let history = HistoryForReplay::new(history.clone(), "fake".to_owned());
        async move {
            let worker = init_core_replay_preloaded("stream_append_order_replay", [history]);
            let replay = drive_flushes(&worker, &init, 4);
            tokio::time::timeout(Duration::from_secs(60), replay)
                .await
                .unwrap()
        }
    };
    // The replay Worker has no Stream runtime, so a Store call in a replayed activation fails the
    // run as `Fatal`. A replay that reaches the end of History is evicted as `LangRequested`.
    let (replayed, evicted) = replay(init.clone()).await;
    assert_eq!(replayed, live);
    assert_eq!(evicted, Some(EvictionReason::LangRequested));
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
        let (_, evicted) = replay(changed.clone()).await;
        assert_eq!(evicted, Some(EvictionReason::Nondeterminism), "{changed:?}");
    }
}

// A flush fails with the first refusal among the appends of its Stream since the previous flush.
// A refused append doesn't stop the later ones, so the next flush returns the last offset.
#[tokio::test]
async fn a_flush_returns_the_first_refusal_or_the_last_offset_of_its_stream() {
    let (store, runtimes) = store(&["s", "t"]).await;
    let mut starter = CoreWfStarter::new("flush_refusal_and_offset");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(60));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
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
                ScheduleLocalActivity {
                    seq: 1,
                    activity_id: "1".to_string(),
                    activity_type: "la".to_string(),
                    start_to_close_timeout: Some(prost_dur!(from_secs(60))),
                    ..Default::default()
                }
                .into(),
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
                let refused = StreamError::new(AnyReason::Unsupported, "The Store refused it");
                store.fail(refused, 1);
            }
            let completion =
                WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&activation));
            core.complete_workflow_activation(completion).await.unwrap();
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
                let options = WorkflowSignalOptions::default();
                handle
                    .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                    .await
                    .unwrap();
            }
            if done {
                break;
            }
        }
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (live, replayed, evicted)
    };
    let (live, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), [1, 3, 5, 7]);
    let mut results = live.concat();
    results.sort_by_key(|result| result.seq);
    let records = store.records("s");
    assert_eq!(
        failure_type(&results[0]),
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
        failure_type(&results[4]),
        (
            "stream_unsupported".to_string(),
            "The Store refused it".to_string()
        )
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
    let mut starter = CoreWfStarter::new("store_panic_and_no_offset");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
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
    let (results, _) = tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), [2, 3]);
    let results = results.concat();
    let [panicked, written] = &results[..] else {
        panic!("{results:?}");
    };
    let corrupt = (
        "stream_store_corrupt".to_string(),
        "The Store panicked in this append".to_string(),
    );
    assert_eq!(failure_type(panicked), corrupt);
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(*written, flushed(2, offset));
}

// A Workflow appends to a Stream that doesn't exist, starts a timer, and awaits no flush. The
// refusal fails no Workflow Task. Workflow Task 1 completes before the refusal comes, and the
// marker of Workflow Task 2 records it. A `FlushStream` after the timer fails with it instead, also
// in a replay, and no Worker sends the append again.
#[rstest::rstest]
#[case::with_no_flush(false)]
#[case::with_a_flush_after_the_timer(true)]
#[tokio::test]
async fn a_refusal_that_no_flush_stream_waits_for_fails_no_workflow_task(#[case] flushes: bool) {
    let (store, runtimes) = store(&[]).await;
    let mut starter = CoreWfStarter::new("unawaited_refusal");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let workflow_id = starter.get_wf_id().to_string();
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "missing", STORE),
                StartTimer {
                    seq: 1,
                    start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                }
                .into(),
            ],
            Some(Job::FireTimer(_)) if flushes => vec![flush(1, "missing", STORE)],
            Some(Job::FireTimer(_) | Job::ResolveStreamFlush(_)) => vec![complete()],
            other => panic!("unexpected job {other:?}"),
        }
    };
    let drive = async {
        let mut results = vec![];
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            results.extend(flush_results(&activation));
            let commands = workflow(&activation);
            let done = commands.contains(&complete());
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if done {
                break results;
            }
        }
    };
    let results = tokio::time::timeout(Duration::from_secs(60), async {
        let results = drive.await;
        wait_for_events(
            &client,
            &workflow_id,
            EventType::WorkflowExecutionCompleted,
            1,
        )
        .await;
        results
    })
    .await
    .unwrap();

    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    let not_found = StreamFailure {
        reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
        message: "Nobody created the Stream".to_string(),
    };
    let markers = markers_by_task(&history);
    assert_eq!(markers[0], [core_flush_marker("missing", 0, &[], &[1])]);
    let kept = StreamFlushMarkerData {
        refusals: vec![StreamRefusal {
            seq: 1,
            failure: Some(not_found.clone()),
        }],
        ..core_flush_marker("missing", 1, &[], &[])
    };
    assert_eq!(markers[1].contains(&kept), !flushes, "{markers:?}");
    let types: Vec<_> = results.iter().map(failure_type).collect();
    let expected = ("stream_not_found".to_string(), not_found.message);
    assert_eq!(types, Vec::from_iter(flushes.then_some(expected)));
    assert_eq!(store.requests().len(), 1);
    let (replayed, evicted) = replay_with_no_store(&history, workflow).await;
    let replayed: Vec<_> = replayed.iter().flat_map(flush_results).collect();
    assert_eq!(replayed, results);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// After an eviction, the next run restores the refusal of append 1 from History, so flush 1 fails
// with it. After a second eviction, the replay of flush 1 clears the refusal, so flush 2 succeeds.
#[tokio::test]
async fn a_new_run_restores_a_refusal_until_a_flush_reports_it() {
    let (store, runtimes) = store(&[]).await;
    let mut starter = CoreWfStarter::new("refusal_on_new_runs");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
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
        core.request_workflow_eviction(&run_id);
        let evicted = core.poll_workflow_activation().await.unwrap();
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        let completion = WorkflowActivationCompletion::empty(run_id.clone());
        core.complete_workflow_activation(completion).await.unwrap();
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new(name), RawValue::empty(), options)
            .await
            .unwrap();
    };
    let run = async {
        let mut live = vec![];
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let completion =
                WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&activation));
            core.complete_workflow_activation(completion).await.unwrap();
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
    let live = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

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
    assert_eq!(failure_type(refused), expected);
    assert_eq!(*flushed_after, flushed(2, vec![]));
    assert_eq!(store.requests().len(), 1);
}

// A new run of Workflow code that adds a flush after each append takes the flush results from
// History. Flush 1 returns the offset of append 1, and flush 2 fails with the refusal of append 2.
#[tokio::test]
async fn flushes_that_a_new_run_adds_take_their_results_from_history() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = CoreWfStarter::new("flushes_added_in_new_run");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let refused = StreamError::new(AnyReason::Unsupported, "The Store refused it");
    let complete_with = async |commands: Vec<Command>| {
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion).await.unwrap();
    };
    let run = async {
        core.poll_workflow_activation().await.unwrap();
        // Lang hands the appends over early, so the completion's marker has their results.
        core.submit_stream_commands(&run_id, vec![append(1, "s", STORE).into()]);
        store.wait_for_answers(1).await;
        store.fail(refused.clone(), 1);
        core.submit_stream_commands(&run_id, vec![append(2, "s", STORE).into()]);
        store.wait_for_answers(2).await;
        complete_with(vec![]).await;
        core.request_workflow_eviction(&run_id);
        let evicted = core.poll_workflow_activation().await.unwrap();
        assert!(matches!(
            evicted.jobs[0].variant,
            Some(Job::RemoveFromCache(_))
        ));
        complete_with(vec![]).await;
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
            .await
            .unwrap();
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
    let results = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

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
    assert_eq!(failure_type(second), expected);
    assert_eq!(bodies(&store, "s"), [1]);
}

// A Workflow Task records one marker with `seq` 0 for each Stream with appends that no flush
// marker counts. The completion that ends the Workflow has one for append 7.
#[tokio::test]
async fn each_task_records_the_watermark_of_each_stream_in_flush_markers() {
    let (store, runtimes) = store(&["s", "t"]).await;
    let mut starter = CoreWfStarter::new("stream_marks");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let drive = async {
        let (mut signals, mut appends) = (0, 1);
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            // A completion doesn't wait for its appends, so lang hands them over first and waits
            // for the Store. Each marker then has their results.
            let (early, commands, signal) = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) => {
                    let commands = vec![append(1, "s", STORE), flush(1, "s", STORE)];
                    (vec![], commands, false)
                }
                Some(Job::ResolveStreamFlush(_)) => (vec![], vec![], true),
                Some(Job::SignalWorkflow(_)) => {
                    signals += 1;
                    match signals {
                        1 => {
                            let early = vec![
                                append(2, "s", STORE),
                                append(3, "t", STORE),
                                append(4, "s", STORE),
                            ];
                            (early, vec![], true)
                        }
                        2 => {
                            let early = vec![append(5, "s", STORE), append(6, "t", STORE)];
                            (early, vec![flush(2, "s", STORE)], false)
                        }
                        _ => (vec![append(7, "s", STORE)], vec![complete()], false),
                    }
                }
                other => panic!("unexpected job {other:?}"),
            };
            if !early.is_empty() {
                appends += early.len();
                core.submit_stream_commands(&run_id, early.into_iter().map(Into::into).collect());
                store.wait_for_answers(appends).await;
            }
            let done = commands.contains(&complete());
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if signal {
                let options = WorkflowSignalOptions::default();
                handle
                    .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                    .await
                    .unwrap();
            }
            if done {
                break;
            }
        }
        // Core evicts the run once it has reported the last completion.
        let evicted = core.poll_workflow_activation().await.unwrap();
        assert!(matches!(
            evicted.jobs[0].variant,
            Some(Job::RemoveFromCache(_))
        ));
        let completion = WorkflowActivationCompletion::empty(run_id.clone());
        core.complete_workflow_activation(completion).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();
    let history = starter.get_history().await;
    // The offset of the Record of append `seq` to Stream `id`.
    let offset = |id: &str, seq: u32| {
        let records = store.records(id);
        let record = records
            .iter()
            .find(|record| record.body.as_ref().unwrap().data == seq.to_be_bytes());
        record.unwrap().offset.clone()
    };
    let flush = |seq, appended_through, counted: &[u32]| StreamFlushMarkerData {
        seq,
        stream_id: "s".to_string(),
        store: STORE.to_string(),
        activation_index: 1,
        activation_sub_index: 0,
        result: Some(stream_flush_marker_data::Result::Flushed(
            StreamFlushOffset {
                last_offset: offset("s", appended_through),
            },
        )),
        appended_through,
        refusals: vec![],
        count: Some(u32::try_from(counted.len()).unwrap()),
        seq_hash: seq_hash(counted),
    };
    let expected = vec![
        vec![flush(1, 1, &[1])],
        vec![
            core_flush_marker("s", 4, &offset("s", 4), &[2, 4]),
            core_flush_marker("t", 3, &offset("t", 3), &[3]),
        ],
        vec![
            flush(2, 5, &[5]),
            core_flush_marker("t", 6, &offset("t", 6), &[6]),
        ],
        vec![core_flush_marker("s", 7, &offset("s", 7), &[7])],
    ];
    assert_eq!(markers_by_task(&history), expected);
    assert_eq!(bodies(&store, "s"), [1, 2, 4, 5, 7]);
    assert_eq!(bodies(&store, "t"), [3, 6]);
}

/// How the results in [`local_activity_and_flush_results_keep_their_order`] reach the run while
/// the activation of the first flush result is outstanding.
#[derive(Clone, Copy, Debug, PartialEq)]
enum LocalResults {
    /// Flush 3, Local Activity 2, flush 2 and Local Activity 1 resolve in that order.
    Interleave,
    /// Flush 1 resolves, and the activation cancels a running `TryCancel` Local Activity, which
    /// resolves immediately.
    CancelRunning,
    /// Flush 1 resolves, and the activation schedules and cancels a `WaitCancellationCompleted`
    /// Local Activity, which is still queued, so it resolves immediately.
    CancelQueued,
    /// Like `CancelQueued`, but the activation first issues flush 3, whose appends all have a
    /// result. Flush 3 resolves after Core handles the cancel, so the Local Activity comes first.
    CancelAfterFlush,
}

// Local Activity and flush results that arrive while an activation is outstanding go to the next
// one in arrival order. Each marker records that position, so a replay gives the same order.
#[rstest::rstest]
#[case::interleave(LocalResults::Interleave)]
#[case::cancel_running(LocalResults::CancelRunning)]
#[case::cancel_queued(LocalResults::CancelQueued)]
#[case::cancel_after_flush(LocalResults::CancelAfterFlush)]
#[tokio::test]
async fn local_activity_and_flush_results_keep_their_order(#[case] results: LocalResults) {
    let (store, runtimes) = store(&["s", "t", "u"]).await;
    store.hold_stream("t");
    store.hold_stream("u");
    let mut starter = CoreWfStarter::new("local_activity_and_flush_order");
    // A heartbeat would split the run's single Workflow Task.
    starter.workflow_options.task_timeout = Some(Duration::from_secs(60));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let local_activity = |seq: u32, cancellation_type: ActivityCancellationType| -> Command {
        ScheduleLocalActivity {
            seq,
            activity_id: seq.to_string(),
            activity_type: "la".to_string(),
            start_to_close_timeout: Some(prost_dur!(from_secs(60))),
            cancellation_type: cancellation_type as i32,
            ..Default::default()
        }
        .into()
    };
    let flushed_append = |seq: u32, id: &str| [append(seq, id, STORE), flush(seq, id, STORE)];
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let (try_cancel, wait) = (
            ActivityCancellationType::TryCancel,
            ActivityCancellationType::WaitCancellationCompleted,
        );
        let cancel = || RequestCancelLocalActivity { seq: 1 }.into();
        match (&activation.jobs[0].variant, results) {
            (Some(Job::InitializeWorkflow(_)), LocalResults::Interleave) => [
                vec![local_activity(1, try_cancel), local_activity(2, try_cancel)],
                flushed_append(1, "s").to_vec(),
                flushed_append(2, "t").to_vec(),
                flushed_append(3, "u").to_vec(),
            ]
            .concat(),
            (Some(Job::InitializeWorkflow(_)), LocalResults::CancelRunning) => [
                vec![local_activity(1, try_cancel)],
                flushed_append(1, "t").to_vec(),
                flushed_append(2, "s").to_vec(),
            ]
            .concat(),
            (
                Some(Job::InitializeWorkflow(_)),
                LocalResults::CancelQueued | LocalResults::CancelAfterFlush,
            ) => [flushed_append(1, "t"), flushed_append(2, "s")].concat(),
            _ if activation.jobs.len() > 1 => vec![complete()],
            (_, LocalResults::Interleave) => vec![],
            (_, LocalResults::CancelRunning) => vec![cancel()],
            (_, LocalResults::CancelQueued) => vec![local_activity(1, wait), cancel()],
            (_, LocalResults::CancelAfterFlush) => {
                vec![flush(3, "s", STORE), local_activity(1, wait), cancel()]
            }
        }
    };
    let run = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let mut live = vec![summary(&init)];
        let completion =
            WorkflowActivationCompletion::from_cmds(init.run_id.clone(), workflow(&init));
        core.complete_workflow_activation(completion).await.unwrap();
        let mut tokens = HashMap::new();
        let started = match results {
            LocalResults::Interleave => 2,
            LocalResults::CancelRunning => 1,
            LocalResults::CancelQueued | LocalResults::CancelAfterFlush => 0,
        };
        for _ in 0..started {
            let task = core.poll_activity_task().await.unwrap();
            let Some(activity_task::Variant::Start(start)) = &task.variant else {
                panic!("expected a Local Activity start, received {task:?}");
            };
            tokens.insert(start.activity_id.clone(), task.task_token.clone());
        }
        let first = core.poll_workflow_activation().await.unwrap();
        live.push(summary(&first));
        let done = |id: &str| ActivityTaskCompletion {
            task_token: tokens[id].clone(),
            result: Some(ActivityExecutionResult::ok(vec![1].into())),
        };
        // On this current-thread runtime a consumer forwards a flush result in the poll that
        // writes the Record before it, so the result is on its way before the wait returns.
        if results == LocalResults::Interleave {
            store.release_stream("u");
            store
                .wait_until(|store| !store.records("u").is_empty())
                .await;
            core.complete_activity_task(done("2")).await.unwrap();
            store.release_stream("t");
            store
                .wait_until(|store| !store.records("t").is_empty())
                .await;
            core.complete_activity_task(done("1")).await.unwrap();
        } else {
            store.release_stream("t");
            store
                .wait_until(|store| !store.records("t").is_empty())
                .await;
        }
        let completion =
            WorkflowActivationCompletion::from_cmds(first.run_id.clone(), workflow(&first));
        core.complete_workflow_activation(completion).await.unwrap();
        if results == LocalResults::CancelRunning {
            // The running Local Activity receives its cancel as an activity task.
            let task = core.poll_activity_task().await.unwrap();
            assert_eq!(task.task_token, tokens["1"]);
            assert!(matches!(
                task.variant,
                Some(activity_task::Variant::Cancel(_))
            ));
            let cancelled = ActivityTaskCompletion {
                task_token: task.task_token,
                result: Some(ActivityExecutionResult::cancel_from_details(None)),
            };
            core.complete_activity_task(cancelled).await.unwrap();
        }
        let last = core.poll_workflow_activation().await.unwrap();
        live.push(summary(&last));
        let completion =
            WorkflowActivationCompletion::from_cmds(last.run_id.clone(), workflow(&last));
        core.complete_workflow_activation(completion).await.unwrap();

        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (live, history, replayed, evicted)
    };
    let (live, history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    let (activations, flushes, locals) = match results {
        LocalResults::Interleave => (
            vec![
                vec!["init"],
                vec!["flush 1"],
                vec!["flush 3", "local 2", "flush 2", "local 1"],
            ],
            vec![(1, 1, 0), (3, 2, 0), (2, 2, 2)],
            vec![(2, Some(2), Some(1)), (1, Some(2), Some(3))],
        ),
        LocalResults::CancelRunning | LocalResults::CancelQueued => (
            vec![vec!["init"], vec!["flush 2"], vec!["local 1", "flush 1"]],
            vec![(2, 1, 0), (1, 2, 1)],
            vec![(1, Some(2), Some(0))],
        ),
        LocalResults::CancelAfterFlush => (
            vec![
                vec!["init"],
                vec!["flush 2"],
                vec!["local 1", "flush 3", "flush 1"],
            ],
            vec![(2, 1, 0), (3, 2, 1), (1, 2, 2)],
            vec![(1, Some(2), Some(0))],
        ),
    };
    assert_eq!(live, activations);
    // Each flush marker records its activation and position. Flush markers come in the order that
    // their results arrive.
    let place =
        |data: &StreamFlushMarkerData| (data.seq, data.activation_index, data.activation_sub_index);
    let recorded: Vec<_> = flush_markers(&history).iter().map(place).collect();
    assert_eq!(recorded, flushes);
    // Local Activity markers come in the order that their results arrive.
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
    assert_eq!(recorded, locals);
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, live);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// An eviction while a Local Activity runs reports a completion with only the marker of append 1.
// The next run replays that marker, so it doesn't send append 1 again.
#[tokio::test]
async fn an_eviction_reports_the_marker_of_written_appends() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = CoreWfStarter::new("eviction_reports_marker");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "s", STORE),
                ScheduleLocalActivity {
                    seq: 1,
                    activity_id: "1".to_string(),
                    activity_type: "la".to_string(),
                    start_to_close_timeout: Some(prost_dur!(from_secs(60))),
                    ..Default::default()
                }
                .into(),
            ],
            Some(Job::ResolveActivity(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let respond = async |activation: &WorkflowActivation| {
        let completion =
            WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(activation));
        core.complete_workflow_activation(completion).await.unwrap();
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
        respond(&core.poll_workflow_activation().await.unwrap()).await;
        started.notified().await;
        store.wait_for_answers(1).await;
        core.request_workflow_eviction(&run_id);
        let evicted = core.poll_workflow_activation().await.unwrap();
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        respond(&evicted).await;
        let replayed = core.poll_workflow_activation().await.unwrap();
        assert!(replayed.is_replaying, "{replayed:?}");
        respond(&replayed).await;
        let resolved = core.poll_workflow_activation().await.unwrap();
        respond(&resolved).await;
        resolved
    };
    let resolved = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            resolved = run => resolved,
            () = local_activities => unreachable!(),
        }
    })
    .await
    .unwrap();

    assert!(
        matches!(resolved.jobs[0].variant, Some(Job::ResolveActivity(_))),
        "{resolved:?}"
    );

    assert_eq!(store.requests().len(), 1);
    let offset = store.records("s")[0].offset.clone();
    let history = starter.get_history().await;
    let markers = markers_by_task(&history);
    assert_eq!(markers[0], [core_flush_marker("s", 1, &offset, &[1])]);
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
}

// An Update that arrives with no Workflow Task open receives a separate one. Its handler's flush
// resolves there, so the flush marker goes between the Update's acceptance and its result.
#[tokio::test]
async fn an_update_handlers_flush_replays_as_its_first_run() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = CoreWfStarter::new("update_handlers_flush");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let respond = |response| -> Command {
            UpdateResponse {
                protocol_instance_id: "u".to_string(),
                response: Some(response),
            }
            .into()
        };
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![],
            Some(Job::DoUpdate(_)) => vec![
                respond(update_response::Response::Accepted(())),
                append(1, "s", STORE),
                flush(1, "s", STORE),
            ],
            _ => vec![
                respond(update_response::Response::Completed(Payload::default())),
                complete(),
            ],
        }
    };
    let jobs = |activation: &WorkflowActivation| -> Vec<Job> {
        let jobs = activation.jobs.iter();
        jobs.filter_map(|job| job.variant.clone()).collect()
    };
    let run = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let mut live = vec![jobs(&init)];
        let completion =
            WorkflowActivationCompletion::from_cmds(init.run_id.clone(), workflow(&init));
        core.complete_workflow_activation(completion).await.unwrap();
        // Core has reported the first task, so no task is open when the Update arrives.
        let mut options = WorkflowExecuteUpdateOptions::default();
        options.update_id = Some("u".to_string());
        let update = UntypedUpdate::<UntypedWorkflow>::new("u");
        let update = handle.execute_update(update, RawValue::empty(), options);
        let drive = async {
            for _ in 0..2 {
                let activation = core.poll_workflow_activation().await.unwrap();
                live.push(jobs(&activation));
                let commands = workflow(&activation);
                let completion =
                    WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
                core.complete_workflow_activation(completion).await.unwrap();
            }
        };
        let (updated, ()) = tokio::join!(update, drive);
        updated.unwrap();

        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (live, history, replayed, evicted)
    };
    let (live, history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    let offset = store.records("s")[0].offset.clone();
    assert!(matches!(live[1][..], [Job::DoUpdate(_)]), "{live:?}");
    assert_eq!(
        live[2],
        [Job::ResolveStreamFlush(flushed(1, offset.clone()))]
    );
    // The Update's task accepts it, records the result of its flush, and completes it.
    let types: Vec<EventType> = history
        .events
        .iter()
        .map(|event| event.event_type())
        .collect();
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::WorkflowExecutionUpdateAccepted,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionUpdateCompleted,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
    let marker = StreamFlushMarkerData {
        seq: 1,
        stream_id: "s".to_string(),
        store: STORE.to_string(),
        activation_index: 1,
        activation_sub_index: 0,
        result: Some(stream_flush_marker_data::Result::Flushed(
            StreamFlushOffset {
                last_offset: offset,
            },
        )),
        appended_through: 1,
        refusals: vec![],
        count: Some(1),
        seq_hash: seq_hash(&[1]),
    };
    assert_eq!(flush_markers(&history), [marker]);
    let mut replayed: Vec<_> = replayed.iter().map(jobs).collect();
    // Only a live run asks lang to validate an Update.
    for job in replayed.iter_mut().flatten() {
        if let Job::DoUpdate(update) = job {
            assert!(!update.run_validator);
            update.run_validator = true;
        }
    }
    // The replay runs under another Workflow id, so only its later activations equal the live ones.
    assert!(
        matches!(replayed[0][..], [Job::InitializeWorkflow(_)]),
        "{replayed:?}"
    );
    assert_eq!(replayed[1..], live[1..]);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// A replay resolves flush 1 in the same activation as the first run, after a rejected Update that
// left no event. Workflow Task 1 completes at its heartbeat while the Store holds flush 1.
#[tokio::test]
async fn a_flush_after_a_rejected_update_replays_as_its_first_run() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
    let mut starter = CoreWfStarter::new("flush_after_rejected_update");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE), flush(1, "s", STORE)],
            Some(Job::DoUpdate(update)) => vec![
                UpdateResponse {
                    protocol_instance_id: update.protocol_instance_id.clone(),
                    response: Some(update_response::Response::Rejected(Failure::default())),
                }
                .into(),
            ],
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let with_events = |activations: &[WorkflowActivation]| -> Vec<Vec<String>> {
        let activations = activations.iter();
        let kept = activations.filter(|a| !matches!(a.jobs[0].variant, Some(Job::DoUpdate(_))));
        kept.map(summary).collect()
    };
    let run = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let completion =
            WorkflowActivationCompletion::from_cmds(init.run_id.clone(), workflow(&init));
        core.complete_workflow_activation(completion).await.unwrap();
        // The server keeps the Update for the Workflow Task after the heartbeat.
        let update = async {
            let update = UntypedUpdate::<UntypedWorkflow>::new("u");
            let options = WorkflowExecuteUpdateOptions::default();
            let _ = handle
                .execute_update(update, RawValue::empty(), options)
                .await;
            std::future::pending::<()>().await
        };
        let drive = async {
            let mut live = vec![init];
            loop {
                let activation = core.poll_workflow_activation().await.unwrap();
                let commands = workflow(&activation);
                let completion =
                    WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
                core.complete_workflow_activation(completion).await.unwrap();
                if matches!(activation.jobs[0].variant, Some(Job::DoUpdate(_))) {
                    store.release_stream("s");
                }
                let done = matches!(activation.jobs[0].variant, Some(Job::ResolveStreamFlush(_)));
                live.push(activation);
                if done {
                    return live;
                }
            }
        };
        let live = tokio::select! {
            live = drive => live,
            () = update => unreachable!(),
        };
        let history = starter.get_history().await;
        let (replayed, _) = replay_with_no_store(&history, workflow).await;
        (live, history, replayed)
    };
    let (live, history, replayed) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    let kinds: Vec<_> = live.iter().map(|a| a.jobs[0].variant.clone()).collect();
    assert!(
        matches!(
            kinds[..],
            [
                Some(Job::InitializeWorkflow(_)),
                Some(Job::DoUpdate(_)),
                Some(Job::ResolveStreamFlush(_))
            ]
        ),
        "{live:?}"
    );
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 2);
    assert_eq!(with_events(&replayed), with_events(&live));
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
    let mut starter = CoreWfStarter::new("stream_command_not_valid");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let drive = async {
        let mut evicted = false;
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let (commands, done) = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) if !evicted => (commands.clone(), false),
                // Core evicts the run once it has reported the failure, so the next task is the
                // retry.
                Some(Job::RemoveFromCache(_)) => {
                    evicted = true;
                    (vec![], false)
                }
                Some(Job::InitializeWorkflow(_)) => (vec![complete()], true),
                other => panic!("unexpected job {other:?}"),
            };
            let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if done {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    let history = starter.get_history().await;
    let failures: Vec<_> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed),
            _ => None,
        })
        .collect();
    let [failed] = &failures[..] else {
        panic!("{history:?}");
    };
    assert_eq!(
        failed.cause(),
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    );
    let failure = failed.failure.as_ref().unwrap();
    assert!(failure.message.contains(message), "{failure:?}");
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
    // `outage_deadline` passes after the heartbeat of Workflow Task 1, at 8 s, and before the
    // heartbeat of Workflow Task 2.
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::from_secs(11))
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = CoreWfStarter::new("store_outage_at_heartbeat");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let commands = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) => {
                    vec![append(1, "s", STORE), flush(1, "s", STORE)]
                }
                Some(Job::RemoveFromCache(_)) => vec![],
                Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => {
                    let Some(resolve_stream_flush::Status::Failed(failure)) = &result.status else {
                        panic!("{result:?}");
                    };
                    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info
                    else {
                        panic!("{failure:?}");
                    };
                    // An outage can end, so its failure is retryable.
                    assert_eq!(info.r#type, "stream_store_unavailable");
                    assert!(!info.non_retryable);
                    store.release_stream("s");
                    vec![append(2, "s", STORE), flush(2, "s", STORE)]
                }
                Some(Job::ResolveStreamFlush(result)) => {
                    let offset = store.records("s")[1].offset.clone();
                    assert_eq!(*result, flushed(2, offset));
                    vec![complete()]
                }
                other => panic!("unexpected job {other:?}"),
            };
            let done = commands.contains(&complete());
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if done {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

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

// While no `FlushStream` waits, Core waits for an append through a Store outage that lasts longer
// than `outage_deadline`, and the Store retries it. Workflow Task 1 completes immediately, and the
// append is written once the Store is back. Workflow Task 2 records its result.
#[tokio::test]
async fn an_append_that_no_flush_stream_waits_for_outlasts_a_store_outage() {
    let (store, runtimes) = store(&["s"]).await;
    let down = || StreamError::store_unavailable("The Store is down");
    store.fail(down(), usize::MAX);
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::from_millis(10))
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = CoreWfStarter::new("store_outage_with_no_flush");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let workflow_id = starter.get_wf_id().to_string();
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let commands = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
                Some(Job::SignalWorkflow(_)) => vec![complete()],
                Some(Job::RemoveFromCache(_)) => vec![],
                other => panic!("unexpected job {other:?}"),
            };
            let done = commands.contains(&complete());
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if done {
                break;
            }
        }
    };
    let outage = async {
        wait_for_events(&client, &workflow_id, EventType::WorkflowTaskCompleted, 1).await;
        store.fail(down(), 0);
        store
            .wait_until(|store| !store.records("s").is_empty())
            .await;
        let handle = client.get_workflow_handle::<UntypedWorkflow>(&workflow_id);
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
            .await
            .unwrap();
        std::future::pending::<()>().await
    };
    tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            () = drive => {}
            () = outage => unreachable!(),
        }
        wait_for_events(
            &client,
            &workflow_id,
            EventType::WorkflowExecutionCompleted,
            1,
        )
        .await;
    })
    .await
    .unwrap();

    let requests = store.requests();
    // Each retry of the Store sends the same request again.
    assert!(requests.len() > 1 && requests.iter().all(|request| *request == requests[0]));
    assert_eq!(bodies(&store, "s"), [1]);
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    let offset = store.records("s")[0].offset.clone();
    let expected = vec![
        vec![core_flush_marker("s", 0, &[], &[1])],
        vec![core_flush_marker("s", 1, &offset, &[])],
    ];
    assert_eq!(markers_by_task(&history), expected);
}

// With an `outage_deadline` that `Instant` can't represent, Core waits through any outage.
#[tokio::test]
async fn the_longest_outage_deadline_waits_through_any_outage() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::MAX)
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = CoreWfStarter::new("longest_outage_deadline");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let init = [append(1, "s", STORE), flush(1, "s", STORE)];
    let release = async {
        store.wait_until(|store| store.pending_calls() == 1).await;
        store.release_stream("s");
        std::future::pending::<()>().await
    };
    let (results, _) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            driven = drive_flushes(&core, &init, 1) => driven,
            () = release => unreachable!(),
        }
    })
    .await
    .unwrap();

    let offset = store.records("s")[0].offset.clone();
    assert_eq!(results.concat(), [flushed(1, offset)]);
}

// After an outage fails flush 1 and the run leaves the cache, the next run sends append 1 again
// with its first request id, since History has no result for it. Flush 2 returns its offset.
// History has the result of the later append 2, but that one went to Stream `t`.
#[tokio::test]
async fn a_new_run_sends_the_appends_that_were_pending_after_an_outage() {
    let (store, runtimes) = store(&["s", "t"]).await;
    store.hold_stream("s");
    let settings = StreamSettings::builder()
        .outage_deadline(Duration::from_millis(100))
        .build();
    let runtimes = runtimes.with_settings(settings);
    let mut starter = CoreWfStarter::new("pending_after_outage");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "s", STORE),
                append(2, "t", STORE),
                flush(1, "s", STORE),
            ],
            Some(Job::SignalWorkflow(_)) => vec![flush(2, "s", STORE)],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => vec![complete()],
            _ => vec![],
        }
    };
    let run = async {
        let mut results = vec![];
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let completion =
                WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&activation));
            core.complete_workflow_activation(completion).await.unwrap();
            results.extend(flush_results(&activation));
            match activation.jobs[0].variant.as_ref() {
                Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => break results,
                Some(Job::ResolveStreamFlush(_)) if !activation.is_replaying => {
                    core.request_workflow_eviction(&run_id);
                }
                Some(Job::RemoveFromCache(_)) => {
                    // The run stopped its held call before the Store wrote it.
                    store.wait_until(|store| store.pending_calls() == 0).await;
                    store.release_stream("s");
                    let options = WorkflowSignalOptions::default();
                    handle
                        .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                        .await
                        .unwrap();
                }
                _ => {}
            }
        }
    };
    let results = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), [1]);
    assert_eq!(bodies(&store, "t"), [2]);
    let [failed, replayed, written] = &results[..] else {
        panic!("{results:?}");
    };
    let Some(resolve_stream_flush::Status::Failed(failure)) = &failed.status else {
        panic!("{failed:?}");
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        panic!("{failure:?}");
    };
    assert_eq!(info.r#type, "stream_store_unavailable");
    assert_eq!(replayed, failed);
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(*written, flushed(2, offset));
    // The next run's request is the held request of append 1 again.
    let requests = store.requests();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert!(requests[..2].contains(&requests[2]), "{requests:?}");
}

// Checks that a flush marker drops only the pending appends of its own Stream. If it dropped those
// of every Stream in its Store, the next run would never send append 1 to Stream `s`, and that
// Record would be lost. Append 1 has no result when the run leaves the cache, and the marker of
// flush 1 for Stream `t` is in a later Workflow Task. Flush 2 returns the offset of append 1.
#[tokio::test]
async fn a_new_run_keeps_a_pending_append_through_the_marker_of_another_stream() {
    let (store, runtimes) = store(&["s", "t"]).await;
    store.hold_stream("s");
    let mut starter = CoreWfStarter::new("pending_through_other_marker");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::SignalWorkflow(signal)) if signal.signal_name == "t" => {
                vec![append(2, "t", STORE), flush(1, "t", STORE)]
            }
            Some(Job::SignalWorkflow(_)) => vec![flush(2, "s", STORE)],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => vec![complete()],
            _ => vec![],
        }
    };
    let signal = async |name: &str| {
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new(name), RawValue::empty(), options)
            .await
            .unwrap();
    };
    let run = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let completion =
                WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&activation));
            core.complete_workflow_activation(completion).await.unwrap();
            match activation.jobs[0].variant.as_ref() {
                Some(Job::InitializeWorkflow(_)) if !activation.is_replaying => signal("t").await,
                Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => {
                    break flush_results(&activation);
                }
                Some(Job::ResolveStreamFlush(_)) if !activation.is_replaying => {
                    core.request_workflow_eviction(&run_id);
                }
                Some(Job::RemoveFromCache(_)) => {
                    // The run stopped its held call before the Store wrote it.
                    store.wait_until(|store| store.pending_calls() == 0).await;
                    store.release_stream("s");
                    signal("s").await;
                }
                _ => {}
            }
        }
    };
    let written = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), [1]);
    let offset = store.records("s")[0].offset.clone();
    assert_eq!(written, [flushed(2, offset)]);
    assert_eq!(store.requests().len(), 3);
}

// A Store panic that ends Core's Store task leaves flush 1 with no result, so Workflow Task 1 fails
// at its heartbeat. The retry starts a new task, which writes append 1.
#[tokio::test]
async fn a_task_that_ends_fails_the_workflow_task_at_its_heartbeat() {
    let (store, runtimes) = store(&["s"]).await;
    store.panic_past_the_call();
    let mut starter = CoreWfStarter::new("stream_task_ends");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let init = [append(1, "s", STORE), flush(1, "s", STORE)];
    let run = async {
        drive_flushes(&core, &init, 1).await;
        drive_flushes(&core, &init, 1).await
    };
    let (retry, _) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    let offset = store.records("s")[0].offset.clone();
    assert_eq!(retry.concat(), [flushed(1, offset)]);
    assert_eq!(bodies(&store, "s"), [1]);
    let history = starter.get_history().await;
    let failed = history
        .events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed.cause()),
            _ => None,
        });
    let cause = WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;
    assert_eq!(failed, Some(cause));
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 1);
    assert_eq!(count_of(&history, EventType::WorkflowTaskTimedOut), 0);
}

// Lang sends appends 1 and 2 to Core while the first activation is open, and the Store writes them
// before the completion arrives. The completion has the flush and append 3. History is the same as
// without the early hand-off, so a replay with no Store gives the same activations.
#[tokio::test]
async fn appends_handed_over_early_reach_the_store_before_the_completion() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = CoreWfStarter::new("early_hand_off");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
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
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), completed);
        core.complete_workflow_activation(completion).await.unwrap();
        let resolved = core.poll_workflow_activation().await.unwrap();
        let second = store.records("s")[1].offset.clone();
        assert_eq!(flush_results(&resolved), [flushed(1, second)]);
        let completion =
            WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&resolved));
        core.complete_workflow_activation(completion).await.unwrap();
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (history, replayed, evicted)
    };
    let (history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), [1, 2, 3]);
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, [["init"], ["flush 1"]]);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// An append in Signal `go` fails its Workflow Task in a run with chunking on, live or in replay.
// An older SDK completed the run's first Workflow Tasks, each after a Signal, so chunking is on.
#[rstest::rstest]
#[case::live(&[(false, "go")], false)]
#[case::after_a_later_completion_turns_it_off(&[(false, "other"), (true, "go")], false)]
#[case::in_replay(&[(false, "go"), (false, "later")], true)]
#[tokio::test]
async fn an_append_fails_its_workflow_task_in_a_run_with_chunking_on(
    #[case] older_tasks: &[(bool, &str)],
    #[case] replayed: bool,
) {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = CoreWfStarter::new("append_with_chunking_on");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let task_queue = TaskQueue {
        name: starter.get_task_queue().to_owned(),
        ..Default::default()
    };
    // Core polls only once the test asks it for an activation, so the test takes these Workflow
    // Tasks.
    for (turns_chunking_off, signal) in older_tasks {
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
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new(*signal), RawValue::empty(), options)
            .await
            .unwrap();
    }
    let run = async {
        let mut go = vec![];
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let evicted = matches!(activation.jobs[0].variant, Some(Job::RemoveFromCache(_)));
            let mut commands = vec![];
            for job in &activation.jobs {
                if let Some(Job::SignalWorkflow(signal)) = &job.variant
                    && signal.signal_name == "go"
                {
                    go.push(activation.is_replaying);
                    commands.push(append(1, "s", STORE));
                }
            }
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if evicted {
                return go;
            }
        }
    };
    let go = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(go, [replayed]);
    assert_eq!(store.requests(), []);
    let history = starter.get_history().await;
    let failure = history
        .events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => failed.failure.clone(),
            _ => None,
        });
    let message = failure.map(|failure| failure.message).unwrap_or_default();
    assert!(message.contains("this run has it on"), "{history:?}");
}

// A command that Core rejects at an early hand-off fails the Workflow Task when the activation
// completes. The append handed over before it still reaches the Store.
#[rstest::rstest]
#[case::not_a_stream_command(StartTimer::default().into(), "isn't a Stream command")]
#[case::a_seq_that_isnt_greater(append(1, "s", STORE), "must be greater than 1")]
#[tokio::test]
async fn a_rejected_early_command_fails_the_workflow_task_at_completion(
    #[case] rejected: Command,
    #[case] reason: &str,
) {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = CoreWfStarter::new("rejected_early_command");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let run = async {
        core.poll_workflow_activation().await.unwrap();
        let early = [append(1, "s", STORE), rejected, append(2, "s", STORE)];
        core.submit_stream_commands(&run_id, early.into_iter().map(Into::into).collect());
        store.wait_for_answers(1).await;
        let completion =
            WorkflowActivationCompletion::from_cmds(run_id.clone(), vec![append(3, "s", STORE)]);
        core.complete_workflow_activation(completion).await.unwrap();
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let init = matches!(activation.jobs[0].variant, Some(Job::InitializeWorkflow(_)));
            let commands = if init { vec![complete()] } else { vec![] };
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if init {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), [1]);
    let history = starter.get_history().await;
    let failures: Vec<_> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => failed.failure.clone(),
            _ => None,
        })
        .collect();
    let [failure] = &failures[..] else {
        panic!("{history:?}");
    };
    assert!(failure.message.contains(reason), "{failure:?}");
}

// Core drops an append that lang hands over after it completed the activation. Nothing reaches
// the Store, and the next Workflow Task completes.
#[tokio::test]
async fn an_append_handed_over_with_no_activation_changes_nothing() {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = CoreWfStarter::new("early_append_with_no_activation");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let run = async {
        core.poll_workflow_activation().await.unwrap();
        let completion = WorkflowActivationCompletion::empty(run_id.clone());
        core.complete_workflow_activation(completion).await.unwrap();
        core.submit_stream_commands(&run_id, vec![append(1, "s", STORE).into()]);
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
            .await
            .unwrap();
        let signaled = core.poll_workflow_activation().await.unwrap();
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), vec![complete()]);
        core.complete_workflow_activation(completion).await.unwrap();
        signaled
    };
    let signaled = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(summary(&signaled), ["signal"]);
    assert_eq!(store.requests(), []);
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
}

// When lang fails an activation as nondeterministic, Core drops a command that it rejected at an
// early hand-off. The Workflow fails as it would without the command.
#[rstest::rstest]
#[case::with_a_rejected_early_command(true)]
#[case::without_an_early_command(false)]
#[tokio::test]
async fn a_failed_activation_drops_the_commands_handed_over_early(#[case] early: bool) {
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
        if early {
            let timer = Command::from(StartTimer::default());
            core.submit_stream_commands(&run_id, vec![timer.into()]);
        }
        let failed = WorkflowActivationCompletion::fail(
            run_id.clone(),
            "changed".into(),
            Some(WorkflowTaskFailedCause::NonDeterministicError),
        );
        core.complete_workflow_activation(failed).await.unwrap();
        wait_for_events(&client, &workflow_id, EventType::WorkflowExecutionFailed, 1).await;
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
}

// A slow Store delays only its own appends. Store `slow` holds appends 1 and 2 until the test
// releases them.
#[tokio::test]
async fn a_slow_store_holds_up_only_its_own_appends() {
    let (slow, fast) = (
        Arc::new(MemoryStore::default()),
        Arc::new(MemoryStore::default()),
    );
    for store in [&slow, &fast] {
        for id in ["s", "t"] {
            create(store, id).await;
        }
    }
    slow.hold();
    let runtime = |store: &Arc<MemoryStore>| {
        Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()))
    };
    let runtimes = [
        ("slow".to_string(), runtime(&slow)),
        ("fast".to_string(), runtime(&fast)),
    ];
    let runtimes = StreamRuntimes::new(runtimes).unwrap();
    let mut starter = CoreWfStarter::new("slow_store_holds_its_own_appends");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let drive = async {
        let mut resolved: Vec<u32> = vec![];
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let mut commands = vec![];
            if let Some(Job::InitializeWorkflow(_)) = activation.jobs[0].variant {
                commands = vec![
                    append(1, "s", "slow"),
                    append(2, "t", "slow"),
                    flush(1, "t", "slow"),
                    flush(2, "s", "slow"),
                    append(3, "s", "fast"),
                    flush(3, "s", "fast"),
                ];
            }
            let seqs: Vec<u32> = flush_results(&activation)
                .iter()
                .map(|result| {
                    assert!(matches!(
                        result.status,
                        Some(resolve_stream_flush::Status::Flushed(_))
                    ));
                    result.seq
                })
                .collect();
            resolved.extend(&seqs);
            // Append 3 to Stream `s` of `fast` doesn't wait for append 1 to Stream `s` of `slow`.
            if seqs.contains(&3) {
                assert_eq!(slow.requests().len(), 2);
                assert_eq!(resolved, [3]);
                slow.release();
            }
            let done = resolved.len() == 3;
            if done {
                commands.push(complete());
            }
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if done {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    let written = [bodies(&slow, "s"), bodies(&slow, "t"), bodies(&fast, "s")];
    assert_eq!(written, [[1], [2], [3]]);
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
}

// Appends over `max_pending_append_bytes` wait for the held append 1, so Workflow Task 3 fails at
// its heartbeat. The retry sends append 1 again with its request id and writes each Record once.
#[tokio::test]
async fn appends_over_the_limit_fail_the_workflow_task_and_the_retry_writes_them_once() {
    let store = Arc::new(MemoryStore::default());
    for id in ["s", "t"] {
        create(&store, id).await;
    }
    store.hold_stream("s");
    let runtime = || Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    let runtimes = [
        (STORE.to_string(), runtime()),
        ("other".to_string(), runtime()),
    ];
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(1)
        .build();
    let runtimes = StreamRuntimes::new(runtimes)
        .unwrap()
        .with_settings(settings);
    let mut starter = CoreWfStarter::new("pending_append_limit");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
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
    let next = async || {
        let activation = core.poll_workflow_activation().await.unwrap();
        let commands = workflow(&activation);
        let completion =
            WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
        core.complete_workflow_activation(completion).await.unwrap();
        activation
    };
    let signal = async |name: &str| {
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new(name), RawValue::empty(), options)
            .await
            .unwrap();
    };
    // The `seq` of the append of each Store call, in call order.
    let called = |store: &MemoryStore| -> Vec<u32> {
        let calls = store.calls().into_iter();
        let body = |call: AppendRecordsRequest| call.records[0].body.clone().unwrap().data;
        calls
            .map(|call| u32::from_be_bytes(body(call).try_into().unwrap()))
            .collect()
    };
    let run = async {
        next().await;
        store.wait_until(|store| called(store) == [1]).await;
        signal("a").await;
        next().await;
        store
            .wait_until(|store| store.records("t").len() == 1)
            .await;
        signal("b").await;
        next().await;
        let evicted = next().await;
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        assert_eq!(called(&store), [1, 2]);
        // The retry replays Workflow Tasks 1 and 2, and holds appends 3 and 4 behind append 1.
        for _ in 0..3 {
            next().await;
        }
        let resent = |store: &MemoryStore| called(store).iter().filter(|seq| **seq == 1).count();
        store.wait_until(|store| resent(store) == 2).await;
        store.release_stream("s");
        let written = |store: &MemoryStore| [store.records("s").len(), store.records("t").len()];
        store.wait_until(|store| written(store) == [2, 2]).await;
        signal("c").await;
        next().await;
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!([bodies(&store, "s"), bodies(&store, "t")], [[1, 3], [2, 4]]);
    let history = starter.get_history().await;
    let failures: Vec<_> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed),
            _ => None,
        })
        .collect();
    let [failed] = &failures[..] else {
        panic!("{history:?}");
    };
    assert_eq!(
        failed.cause(),
        WorkflowTaskFailedCause::PendingStreamAppendsLimitExceeded
    );
    let message = &failed.failure.as_ref().unwrap().message;
    assert!(message.contains("Store `mem`"), "{message}");
    // The retry completes its Workflow Task once the Store writes append 1, so its marker for `s`
    // records that result.
    let retry = &markers_by_task(&history)[2];
    let of_s = retry.iter().find(|marker| marker.stream_id == "s").unwrap();
    assert!(of_s.appended_through >= 1, "{retry:?}");
}

// An append that comes with a rejected Update fails its Workflow Task, and nothing reaches the
// Store. The Workflow Task has only the Update, and a rejected Update can't issue commands.
#[rstest::rstest]
#[case::early(true)]
#[case::in_the_completion(false)]
#[tokio::test]
async fn an_append_with_a_rejected_update_fails_the_workflow_task(#[case] early: bool) {
    let (store, runtimes) = store(&["s"]).await;
    let mut starter = CoreWfStarter::new("append_with_rejected_update");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let run = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let completion = WorkflowActivationCompletion::empty(init.run_id);
        core.complete_workflow_activation(completion).await.unwrap();
        // The Update comes after Workflow Task 1, so it has a Workflow Task of its own.
        let update = async {
            let update = UntypedUpdate::<UntypedWorkflow>::new("u");
            let options = WorkflowExecuteUpdateOptions::default();
            let _ = handle
                .execute_update(update, RawValue::empty(), options)
                .await;
            std::future::pending::<()>().await
        };
        let drive = async {
            loop {
                let activation = core.poll_workflow_activation().await.unwrap();
                let mut commands = vec![];
                if let Some(Job::DoUpdate(update)) = &activation.jobs[0].variant {
                    let rejected = UpdateResponse {
                        protocol_instance_id: update.protocol_instance_id.clone(),
                        response: Some(update_response::Response::Rejected(Failure::default())),
                    };
                    commands.push(rejected.into());
                    if early {
                        core.submit_stream_commands(&run_id, vec![append(1, "s", STORE).into()]);
                    } else {
                        commands.insert(0, append(1, "s", STORE));
                    }
                }
                let evicted = matches!(activation.jobs[0].variant, Some(Job::RemoveFromCache(_)));
                let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
                core.complete_workflow_activation(completion).await.unwrap();
                if evicted {
                    return;
                }
            }
        };
        tokio::select! {
            () = drive => {}
            () = update => unreachable!(),
        }
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(store.requests(), []);
    let history = starter.get_history().await;
    let failed = history
        .events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed.cause()),
            _ => None,
        });
    let cause = WorkflowTaskFailedCause::NonDeterministicError;
    assert_eq!(failed, Some(cause), "{history:?}");
}

// A new run that holds append 1 sends it in a new Workflow Task when Workflow code rejects an
// Update. Append 1 has no result in History, and a rejected Update's Workflow Task can't send it.
#[tokio::test]
async fn an_append_held_for_a_rejected_update_goes_out_in_a_new_workflow_task() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold_stream("s");
    let mut starter = CoreWfStarter::new("append_held_for_rejected_update");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::DoUpdate(update)) => vec![
                UpdateResponse {
                    protocol_instance_id: update.protocol_instance_id.clone(),
                    response: Some(update_response::Response::Rejected(Failure::default())),
                }
                .into(),
            ],
            Some(Job::SignalWorkflow(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let next = async || {
        let activation = core.poll_workflow_activation().await.unwrap();
        let completion =
            WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&activation));
        core.complete_workflow_activation(completion).await.unwrap();
        activation
    };
    let rejected_then_signal = async {
        let update = UntypedUpdate::<UntypedWorkflow>::new("u");
        let options = WorkflowExecuteUpdateOptions::default();
        let rejected = handle.execute_update(update, RawValue::empty(), options);
        assert!(rejected.await.is_err());
        store
            .wait_until(|store| !store.records("s").is_empty())
            .await;
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("done"), RawValue::empty(), options)
            .await
            .unwrap();
    };
    let run = async {
        next().await;
        core.request_workflow_eviction(&run_id);
        let evicted = next().await;
        assert!(matches!(
            evicted.jobs[0].variant,
            Some(Job::RemoveFromCache(_))
        ));
        // The run stopped its call, so append 1 has no result in History.
        store.wait_until(|store| store.pending_calls() == 0).await;
        store.release_stream("s");
        let drive = async {
            loop {
                let activation = next().await;
                if matches!(activation.jobs[0].variant, Some(Job::SignalWorkflow(_))) {
                    break;
                }
            }
        };
        tokio::join!(drive, rejected_then_signal);
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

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
    let mut starter = CoreWfStarter::new("resent_append_counts_as_pending");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::DoUpdate(update)) => vec![
                UpdateResponse {
                    protocol_instance_id: update.protocol_instance_id.clone(),
                    response: Some(update_response::Response::Accepted(())),
                }
                .into(),
                append(2, "s", STORE),
                flush(1, "s", STORE),
            ],
            _ => vec![],
        }
    };
    let next = async || {
        let activation = core.poll_workflow_activation().await.unwrap();
        let completion = WorkflowActivationCompletion::from_cmds(
            activation.run_id.clone(),
            workflow(&activation),
        );
        core.complete_workflow_activation(completion).await.unwrap();
        activation
    };
    let evicted = |activation: &WorkflowActivation| {
        matches!(activation.jobs[0].variant, Some(Job::RemoveFromCache(_)))
    };
    let update = async {
        let update = UntypedUpdate::<UntypedWorkflow>::new("u");
        let options = WorkflowExecuteUpdateOptions::default();
        let _ = handle
            .execute_update(update, RawValue::empty(), options)
            .await;
        std::future::pending::<()>().await
    };
    let run = async {
        next().await;
        store.wait_until(|store| store.pending_calls() == 1).await;
        core.request_workflow_eviction(&run_id);
        assert!(evicted(&next().await));
        // The run stopped its held call, so only the next run's call of append 1 can wait.
        store.wait_until(|store| store.pending_calls() == 0).await;
        tokio::select! {
            () = async { while !evicted(&next().await) {} } => {}
            () = update => unreachable!(),
        }
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    let requests = store.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    let history = starter.get_history().await;
    let failed = history
        .events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed.cause()),
            _ => None,
        });
    let cause = WorkflowTaskFailedCause::PendingStreamAppendsLimitExceeded;
    assert_eq!(failed, Some(cause));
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
    let mut starter = CoreWfStarter::new("ends_without_pending_appends");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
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
            let activation = core.poll_workflow_activation().await.unwrap();
            live.push(summary(&activation));
            let completion =
                WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&activation));
            core.complete_workflow_activation(completion).await.unwrap();
        }
        // Core evicts the run once it has reported the completion.
        let evicted = core.poll_workflow_activation().await.unwrap();
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        let completion = WorkflowActivationCompletion::empty(run_id.clone());
        core.complete_workflow_activation(completion).await.unwrap();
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
    let (live, history, replayed, evicted, changed) =
        tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .unwrap();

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
    let mut starter = CoreWfStarter::new("workflow_task_producers");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(30));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let drive = async {
        let (mut failed, mut signaled) = (false, false);
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let mut commands: Vec<Command> = vec![];
            let (mut fail_task, mut signal, mut done) = (false, false, false);
            match activation.jobs[0].variant.as_ref() {
                Some(Job::InitializeWorkflow(_)) => {
                    commands = vec![append(1, "s", STORE), flush(1, "s", STORE)];
                }
                Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => signal = !signaled,
                Some(Job::SignalWorkflow(_)) => {
                    commands = vec![append(2, "s", STORE), flush(2, "s", STORE)];
                }
                Some(Job::ResolveStreamFlush(_)) if !failed => (fail_task, failed) = (true, true),
                Some(Job::ResolveStreamFlush(_)) => (commands, done) = (vec![complete()], true),
                Some(Job::RemoveFromCache(_)) => {}
                other => panic!("unexpected job {other:?}"),
            }
            let completion = if fail_task {
                WorkflowActivationCompletion::fail(run_id.clone(), "retry the writer".into(), None)
            } else {
                WorkflowActivationCompletion::from_cmds(run_id.clone(), commands)
            };
            core.complete_workflow_activation(completion).await.unwrap();
            if signal {
                signaled = true;
                let options = WorkflowSignalOptions::default();
                handle
                    .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                    .await
                    .unwrap();
            }
            if done {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();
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

/// The Workflow Task in which Workflow code issues the append.
#[derive(Clone, Copy, Debug, PartialEq)]
enum IssuedIn {
    /// Attempt 1 of the run's first task.
    FirstAttempt,
    /// Attempt 2 of the run's first task. The server writes the events of this attempt only when
    /// it completes.
    Retry,
    /// A later task, which a Signal starts.
    LaterTask,
    /// A task that has only an Update, whose handler issues the append.
    UpdateOnly,
}

// On a new Worker, Core sends an append again with the Producer attempt and request id from
// History. The first request took them from the poll. The Store keeps one Record only if they're
// equal.
#[rstest::rstest]
#[case::first_attempt(IssuedIn::FirstAttempt)]
#[case::retry(IssuedIn::Retry)]
#[case::later_task(IssuedIn::LaterTask)]
#[case::update_only(IssuedIn::UpdateOnly)]
#[tokio::test]
async fn a_resend_after_its_task_completed_equals_the_first_request(#[case] issued_in: IssuedIn) {
    let (store, runtimes) = store(&["s"]).await;
    store.hold();
    let mut starter = CoreWfStarter::new("resend_after_task_completed");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let task_done = Notify::new();
    let drive = async {
        let (mut failed, mut released, mut update_id) = (false, false, None);
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let mut commands = vec![];
            let (mut fail, mut lose_answer, mut done) = (false, false, false);
            for job in activation
                .jobs
                .iter()
                .filter_map(|job| job.variant.as_ref())
            {
                let append_and_flush = [append(1, "s", STORE), flush(1, "s", STORE)];
                match job {
                    Job::InitializeWorkflow(_) => match issued_in {
                        IssuedIn::FirstAttempt => commands.extend(append_and_flush),
                        IssuedIn::Retry if !failed => (failed, fail) = (true, true),
                        IssuedIn::Retry => commands.extend(append_and_flush),
                        IssuedIn::LaterTask | IssuedIn::UpdateOnly => {}
                    },
                    Job::SignalWorkflow(signal) if signal.signal_name == "later" => {
                        commands.extend(append_and_flush);
                    }
                    Job::DoUpdate(update) => {
                        update_id = Some(update.protocol_instance_id.clone());
                        commands.push(
                            UpdateResponse {
                                protocol_instance_id: update.protocol_instance_id.clone(),
                                response: Some(update_response::Response::Accepted(())),
                            }
                            .into(),
                        );
                        commands.extend(append_and_flush);
                    }
                    // The server delivers the signal after the task that was open when it
                    // arrived, so the append's task has completed. The replay delivers it again.
                    Job::SignalWorkflow(_) => lose_answer = !released,
                    Job::ResolveStreamFlush(result) => {
                        assert!(matches!(
                            result.status,
                            Some(resolve_stream_flush::Status::Flushed(_))
                        ));
                        if let Some(protocol_instance_id) = update_id.clone() {
                            let response = update_response::Response::Completed(Payload::default());
                            commands.push(
                                UpdateResponse {
                                    protocol_instance_id,
                                    response: Some(response),
                                }
                                .into(),
                            );
                        }
                        commands.push(complete());
                        done = true;
                    }
                    Job::RemoveFromCache(_) => store.lose_answers(0),
                    _ => panic!("unexpected job {job:?}"),
                }
            }
            if lose_answer {
                released = true;
                store.lose_answers(usize::MAX);
                store.release();
            }
            let completion = if fail {
                WorkflowActivationCompletion::fail(run_id.clone(), "retry the task".into(), None)
            } else {
                WorkflowActivationCompletion::from_cmds(run_id.clone(), commands)
            };
            core.complete_workflow_activation(completion).await.unwrap();
            task_done.notify_one();
            if lose_answer {
                store
                    .wait_until(|store| store.records("s").len() == 1)
                    .await;
                core.request_workflow_eviction(&run_id);
            }
            if done {
                break;
            }
        }
    };
    let update = async {
        if issued_in == IssuedIn::UpdateOnly {
            // Once the first Workflow Task is done, none is open, so the Update receives one that
            // has nothing else.
            task_done.notified().await;
            let update = UntypedUpdate::<UntypedWorkflow>::new("u");
            let options = WorkflowExecuteUpdateOptions::default();
            handle
                .execute_update(update, RawValue::empty(), options)
                .await
                .unwrap();
        }
    };
    let later = async {
        if issued_in == IssuedIn::LaterTask {
            // Once the first task is done, a Signal starts the task that issues the append.
            task_done.notified().await;
            let options = WorkflowSignalOptions::default();
            handle
                .signal(UntypedSignal::new("later"), RawValue::empty(), options)
                .await
                .unwrap();
        }
    };
    let signal = async {
        // The held append keeps its task open, so the server keeps the signal for the next task.
        store.wait_until(|store| !store.requests().is_empty()).await;
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
            .await
            .unwrap();
    };
    let all = async { tokio::join!(drive, update, later, signal) };
    tokio::time::timeout(Duration::from_secs(60), all)
        .await
        .unwrap();

    // The Store resends the first request until the eviction stops the call, and then the replay
    // sends its own.
    let requests = store.requests();
    assert!(requests.len() > 1, "{requests:?}");
    assert!(requests.iter().all(|request| *request == requests[0]));
    assert_eq!(store.records("s").len(), 1);
    // The first request has the values of the poll, which must also be those of the task's events.
    // Two requests that are wrong in the same way would still be equal.
    let (request, _) = &requests[0];
    let Some(ProducerKind::Workflow(producer)) = request.producer.clone().unwrap().kind else {
        panic!("{request:?} has no Workflow Producer");
    };
    let attempt = producer.attempt.unwrap();
    let history = starter.get_history().await;
    // A full History has every event id from 1.
    let started_at = attempt.started_event_id as usize - 1;
    let started = &history.events[started_at];
    let Some(Attributes::WorkflowTaskStartedEventAttributes(started_attrs)) = &started.attributes
    else {
        panic!("{started:?} is no Workflow Task started event");
    };
    let scheduled = &history.events[started_attrs.scheduled_event_id as usize - 1];
    let Some(Attributes::WorkflowTaskScheduledEventAttributes(scheduled)) = &scheduled.attributes
    else {
        panic!("{scheduled:?} is no Workflow Task scheduled event");
    };
    assert_eq!(attempt.started_time, started.event_time);
    assert_eq!(attempt.attempt, scheduled.attempt);
    // Only the retry case issues its append in an attempt after the first.
    assert_eq!(scheduled.attempt > 1, issued_in == IssuedIn::Retry);
    let mut earlier = history.events[..started_at].iter().rev();
    let previous = earlier.find_map(|event| match &event.attributes {
        Some(Attributes::WorkflowTaskCompletedEventAttributes(attrs)) => {
            Some(attrs.started_event_id)
        }
        _ => None,
    });
    assert_eq!(producer.workflow_task_id, previous.unwrap_or(0));
    let in_first_task = matches!(issued_in, IssuedIn::FirstAttempt | IssuedIn::Retry);
    assert_eq!(previous.is_none(), in_first_task);
    // The append's task completed before the signal, so before the eviction.
    let completed = history.events.iter().position(|event| {
        matches!(
            &event.attributes,
            Some(Attributes::WorkflowTaskCompletedEventAttributes(attrs))
                if attrs.started_event_id == attempt.started_event_id
        )
    });
    let signaled = history.events.iter().position(|event| {
        matches!(
            &event.attributes,
            Some(Attributes::WorkflowExecutionSignaledEventAttributes(attrs))
                if attrs.signal_name == "go"
        )
    });
    assert!(completed.is_some() && completed < signaled, "{history:?}");
}

// Flush 2 waits through a completion at the heartbeat and one with a query answer. Neither records a
// marker for it, not even if its result arrives while Workflow code answers the query, because a
// marker goes in the Workflow Task that delivers the result. Otherwise a replay, which has no query,
// would deliver it in another activation.
#[tokio::test]
async fn completions_while_appends_run_replay_as_the_first_run() {
    let (store, runtimes) = store(&["s", "t"]).await;
    store.hold_stream("t");
    let mut starter = CoreWfStarter::new("completions_while_appends_run");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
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
                let completion =
                    WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
                core.complete_workflow_activation(completion).await.unwrap();
                match &activation.jobs[0].variant {
                    // Flush 2 keeps task 1 open, so the signal goes to task 2.
                    Some(Job::InitializeWorkflow(_)) => {
                        let options = WorkflowSignalOptions::default();
                        handle
                            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                            .await
                            .unwrap();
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
    let (live, history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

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

// A Store that batches writes the appends that wait together in one request, in append order. An
// eviction stops its calls, and the next run sends the held append again.
#[tokio::test]
async fn a_batching_store_keeps_the_order_and_stops_with_the_run() {
    let inner = Arc::new(MemoryStore::batching());
    create(&inner, "s").await;
    // The Store holds its first request until all three appends wait. The appends that aren't in
    // it go together in the next request.
    inner.hold();
    let runtime = Arc::new(StreamRuntime::new(inner.clone(), StoreLimits::default()));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]).unwrap();
    let mut starter = CoreWfStarter::new("batching_store");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let drive = async {
        let (mut evicted, mut sent) = (false, 0);
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let (commands, signal, done) = match activation.jobs[0].variant.as_ref() {
                Some(Job::InitializeWorkflow(_)) => {
                    let appends = (1..=3).map(|seq| append(seq, "s", STORE));
                    let commands = appends.chain([flush(1, "s", STORE)]).collect();
                    (commands, false, false)
                }
                // The run that replaces the evicted one replays this result.
                Some(Job::ResolveStreamFlush(result)) if result.seq == 1 && evicted => {
                    (vec![], false, false)
                }
                Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => {
                    let requests = inner.requests();
                    let sizes = requests.iter().map(|(batch, _)| batch.records.len());
                    let sizes: Vec<_> = sizes.collect();
                    assert!(matches!(sizes[..], [3] | [1, 2] | [2, 1]), "{requests:?}");
                    sent = requests.len();
                    let last = inner.records("s")[2].offset.clone();
                    assert_eq!(flush_results(&activation), [flushed(1, last)]);
                    (vec![], true, false)
                }
                Some(Job::SignalWorkflow(_)) if !evicted => {
                    inner.hold();
                    (
                        vec![append(4, "s", STORE), flush(2, "s", STORE)],
                        false,
                        false,
                    )
                }
                Some(Job::SignalWorkflow(_)) => (
                    vec![append(4, "s", STORE), flush(2, "s", STORE)],
                    false,
                    false,
                ),
                Some(Job::RemoveFromCache(_)) => (vec![], false, false),
                Some(Job::ResolveStreamFlush(_)) => (vec![complete()], false, true),
                other => panic!("unexpected job {other:?}"),
            };
            let held = commands.len() == 2 && !evicted;
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if signal {
                let options = WorkflowSignalOptions::default();
                handle
                    .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                    .await
                    .unwrap();
            }
            if held {
                evicted = true;
                // Evict the run only after the Store has the request of append 4.
                inner
                    .wait_until(|store| store.requests().len() == sent + 1)
                    .await;
                core.request_workflow_eviction(&run_id);
                let evicted = core.poll_workflow_activation().await.unwrap();
                assert!(matches!(
                    evicted.jobs[0].variant,
                    Some(Job::RemoveFromCache(_))
                ));
                // The run stopped the held call.
                inner.wait_until(|store| store.pending_calls() == 0).await;
                assert_eq!(bodies(&inner, "s"), [1, 2, 3]);
                let completion = WorkflowActivationCompletion::empty(run_id.clone());
                core.complete_workflow_activation(completion).await.unwrap();
                inner.release();
            }
            if done {
                break;
            }
        }
    };
    let release = async {
        inner.wait_until(|store| store.pending_calls() == 3).await;
        inner.release();
    };
    tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(drive, release)
    })
    .await
    .unwrap();
    assert_eq!(bodies(&inner, "s"), [1, 2, 3, 4]);
    let requests = inner.requests();
    let [.., held, sent_again] = &requests[..] else {
        panic!("{requests:?}");
    };
    assert_eq!(held, sent_again);
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskTimedOut), 0);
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
    let mut starter = CoreWfStarter::new("late_result_of_stopped_call");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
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
    let (evicted, results) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(evicted, Some(EvictionReason::LangRequested));
    let offset = store.records("s")[1].offset.clone();
    assert_eq!(results.concat(), [flushed(1, offset)]);
    assert_eq!(bodies(&store, "s"), [1, 2]);
}

// Another Worker completes Workflow Task 2 while the cached run waits for append 1. The cached run
// could deliver results in other activations than History has, so it fails Workflow Task 3, and the
// retry replays from History. A query in between can't fail a Workflow Task, so the cached run
// answers it.
#[tokio::test]
async fn a_cached_run_that_missed_a_task_replays_from_history() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold();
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
    let signal = async |signal: &str| {
        let options = WorkflowSignalOptions::default();
        let signal = UntypedSignal::new(signal);
        handle
            .signal(signal, RawValue::empty(), options)
            .await
            .unwrap();
    };
    // Answers one activation of `worker`, and returns it.
    let step = async |worker: &Worker| {
        let activation = worker.poll_workflow_activation().await.unwrap();
        let commands = match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
            Some(Job::QueryWorkflow(query)) => vec![answer(query)],
            Some(Job::SignalWorkflow(signal)) if signal.signal_name == "go" => {
                vec![flush(1, "s", STORE)]
            }
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            Some(Job::RemoveFromCache(_)) => {
                store.release();
                vec![]
            }
            _ => vec![],
        };
        let run_id = activation.run_id.clone();
        let completion = WorkflowActivationCompletion::from_cmds(run_id, commands);
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
        activation
    };
    let run = async {
        step(&core).await;
        signal("other").await;
        let other = other_starter.get_core_worker().await;
        assert_eq!(summary(&step(&other).await), ["init"]);
        assert_eq!(summary(&step(&other).await), ["signal"]);
        other.drain_pollers_and_shutdown_ref().await;
        slots.grant_all();
        let query = UntypedQuery::<UntypedWorkflow>::new("q");
        let query = handle.query(query, RawValue::empty(), WorkflowQueryOptions::default());
        let cached = async { [step(&core).await, step(&core).await] };
        let (answered, cached) = tokio::join!(query, cached);
        answered.unwrap();
        assert_eq!(cached.each_ref().map(summary), [["signal"], ["query"]]);
        signal("go").await;
        let evicted = step(&core).await;
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        let mut retried = vec![];
        while !matches!(&retried[..], [.., last] if last == &["flush 1"]) {
            retried.push(summary(&step(&core).await));
        }
        assert_eq!(retried, [["init"], ["signal"], ["signal"], ["flush 1"]]);
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();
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
