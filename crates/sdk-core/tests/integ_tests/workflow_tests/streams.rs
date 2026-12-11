//! Workflow Stream append and flush tests against a dev server. A real server writes the History
//! and counts the Workflow Task attempts, so these tests check Producer attempts, markers and
//! replay against what it actually records.

use crate::common::{CoreWfStarter, init_core_replay_preloaded};
use futures_util::StreamExt;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use temporalio_client::{
    Client, UntypedQuery, UntypedSignal, UntypedUpdate, UntypedWorkflow,
    WorkflowExecuteUpdateOptions, WorkflowFetchHistoryOptions, WorkflowQueryOptions,
    WorkflowSignalOptions,
};
use temporalio_common::{
    data_converters::RawValue,
    protos::{
        constants::{
            LOCAL_ACTIVITY_MARKER_NAME, STREAM_APPEND_MARKER_NAME, STREAM_FLUSH_MARKER_NAME,
        },
        coresdk::{
            ActivityTaskCompletion, FromJsonPayloadExt,
            activity_result::ActivityExecutionResult,
            activity_task::activity_task,
            common::extract_local_activity_marker_data,
            external_data::{
                StreamAppendMarkerData, StreamAppendProgress, StreamFlushMarkerData,
                StreamFlushOffset, stream_flush_marker_data,
            },
            workflow_activation::{
                ResolveStreamFlush, StreamFlushed, WorkflowActivation,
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
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_sdk_core::{
    StreamRuntimes, StreamSettings, Worker, prost_dur,
    replay::HistoryForReplay,
    test_help::stream_store::{BatchingStore, MemoryStore, Op, Request as StoreRequest},
};
use temporalio_streams::{
    AnyReason, StreamError, StreamRuntime, StreamStore,
    attempt::{ATTEMPT_KEY_LEN, attempt_key, producer_key},
    proto::{
        CreateStreamRequest, Producer, WorkflowProducer, WorkflowTaskAttempt,
        producer::Kind as ProducerKind, sdk::StreamRef,
    },
    record::StoreLimits,
};
use tokio::sync::Notify;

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

/// Keeps an append parked on a Store hold from timing out as an unanswered try.
fn long_try_deadline(runtimes: StreamRuntimes) -> StreamRuntimes {
    let settings = StreamSettings::builder()
        .try_deadline(Duration::from_secs(600))
        .build();
    runtimes.with_settings(settings).unwrap()
}

fn count_of(history: &History, event_type: EventType) -> usize {
    history
        .events
        .iter()
        .filter(|event| event.event_type() == event_type)
        .count()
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

/// A Stream marker from History.
#[derive(Debug, PartialEq)]
enum Marker {
    Flush(StreamFlushMarkerData),
    Append(StreamAppendMarkerData),
}

/// Returns the Stream markers of each completed Workflow Task in `history`, in event order.
fn markers_by_task(history: &History) -> Vec<Vec<Marker>> {
    let mut tasks: Vec<Vec<Marker>> = vec![];
    for event in &history.events {
        match &event.attributes {
            Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => tasks.push(vec![]),
            Some(Attributes::MarkerRecordedEventAttributes(marker)) => {
                let data = &marker.details["data"].payloads[0];
                let marker = match marker.marker_name.as_str() {
                    STREAM_FLUSH_MARKER_NAME => {
                        Marker::Flush(StreamFlushMarkerData::from_json_payload(data).unwrap())
                    }
                    STREAM_APPEND_MARKER_NAME => {
                        Marker::Append(StreamAppendMarkerData::from_json_payload(data).unwrap())
                    }
                    _ => continue,
                };
                tasks.last_mut().unwrap().push(marker);
            }
            _ => {}
        }
    }
    tasks
}

/// The append marker that records each of `streams` as (Stream id, mark), in [`STORE`].
fn append_marker(streams: &[(&str, u32)]) -> Marker {
    let streams = streams
        .iter()
        .map(|(id, appended_through)| StreamAppendProgress {
            stream_id: id.to_string(),
            store: STORE.to_string(),
            appended_through: *appended_through,
        });
    Marker::Append(StreamAppendMarkerData {
        streams: streams.collect(),
    })
}

fn flush_markers(history: &History) -> Vec<StreamFlushMarkerData> {
    let markers = markers_by_task(history).into_iter().flatten();
    markers
        .filter_map(|marker| match marker {
            Marker::Flush(data) => Some(data),
            Marker::Append(_) => None,
        })
        .collect()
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

// Workflow code appends to three Streams in one activation without a Store name, so the appends
// go to the runtime registered under the empty name, and flushes each Stream. No append gives lang
// a job. Each Stream receives its Records in command order, with the Producer of the Workflow Task
// as the server recorded it. Each flush returns the offset of the last Record of its Stream, and
// the flush of a Stream that nobody created fails with the Store's refusal, and the flush of a
// Stream with no append returns no offset. A replay Worker with no Stream runtime then replays the
// server's History. It delivers the same results in the same activations from the flush markers,
// and fails changed Workflow code as nondeterministic.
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
    // Each flush has a marker with the index of the activation that delivered its result. The
    // flushes cover every append, so the completion has no append marker.
    let mut expected: Vec<(u32, u64)> = vec![];
    for (index, results) in live.iter().enumerate() {
        expected.extend(results.iter().map(|result| (result.seq, index as u64)));
    }
    let place = |data: &StreamFlushMarkerData| (data.seq, data.activation_index);
    let recorded: Vec<_> = flush_markers(&history).iter().map(place).collect();
    assert_eq!(recorded, expected);
    assert_eq!(markers_by_task(&history).into_iter().flatten().count(), 4);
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
    // The replay Worker has no Stream runtime, so a push in a replayed activation fails the run as
    // `Fatal`. A replay that reaches the end of History is evicted as `LangRequested`.
    let (replayed, evicted) = replay(init.clone()).await;
    assert_eq!(replayed, live);
    assert_eq!(evicted, Some(EvictionReason::LangRequested));
    // Changed Workflow code flushes Stream `t` or Stream `s` of another Store in place of flush 1,
    // or appends once more or once less to `s` before it, or flushes another Stream with no append
    // in place of flush 4, or sends no flush, or completes before the results.
    let mut other_stream = init.clone();
    other_stream[6] = flush(1, "t", "");
    let mut other_store = init.clone();
    other_store[6] = flush(1, "s", STORE);
    let mut one_append_more = init.clone();
    one_append_more.insert(6, append(7, "s", ""));
    let mut one_append_less = init.clone();
    one_append_less.remove(4);
    let mut other_empty_stream = init.clone();
    other_empty_stream[9] = flush(4, "v", "");
    let mut ends_early = init.clone();
    ends_early.push(complete());
    let changes = [
        other_stream,
        other_store,
        one_append_more,
        one_append_less,
        other_empty_stream,
        init[..6].to_vec(),
        ends_early,
    ];
    for changed in changes {
        let (_, evicted) = replay(changed.clone()).await;
        assert_eq!(evicted, Some(EvictionReason::Nondeterminism), "{changed:?}");
    }
}

// A flush completes only once the Store has every earlier Record of its Stream. The Store holds
// the first append, so the flush can have no result until the test releases it.
#[tokio::test]
async fn a_flush_waits_for_every_earlier_record_of_its_stream() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold(Op::Append);
    let runtimes = long_try_deadline(runtimes);
    let mut starter = CoreWfStarter::new("flush_waits_for_records");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let run = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let commands = vec![
            append(1, "s", STORE),
            append(2, "s", STORE),
            flush(1, "s", STORE),
        ];
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion).await.unwrap();
        assert!(matches!(
            init.jobs[0].variant,
            Some(Job::InitializeWorkflow(_))
        ));
        let release = async {
            store.wait_until(|store| store.pending_calls() == 1).await;
            store.release();
            std::future::pending::<()>().await
        };
        let resolved = tokio::select! {
            resolved = core.poll_workflow_activation() => resolved.unwrap(),
            () = release => unreachable!(),
        };
        // The result reached lang only after the Store wrote both Records.
        let records = store.records("s");
        assert_eq!(records.len(), 2);
        let offset = records[1].offset.clone();
        assert_eq!(flush_results(&resolved), [flushed(1, offset)]);
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), vec![complete()]);
        core.complete_workflow_activation(completion).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();
}

// A flush fails with the first refusal among the appends of its Stream since the previous flush,
// here one that the implicit flush of an earlier activation saw first, and the next flush
// succeeds. A refused append doesn't stop the later ones, so the next flush returns the offset of
// the last Record written. This holds for a refusal of the check before the push and for one of
// the Store, and a refusal of the Store comes first when the check refuses a later append. A flush
// of a Stream that the task wrote nothing to returns no offset, also in a later task. A replay
// with no Store gives the same results.
#[tokio::test]
async fn a_flush_returns_the_first_refusal_or_the_last_offset_of_its_task() {
    let (store, runtimes) = store(&["s", "t"]).await;
    let mut starter = CoreWfStarter::new("flush_refusal_and_offset");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(60));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    // Appends 2 and 6 have no Record, so the check before the push refuses them.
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
                store.fail(Op::Append, refused, 1);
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
        flushed(4, vec![]),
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

// A refusal that no flush of its Workflow Task reports fails the task when it would complete, also
// the completion that ends the Workflow. The flush in that activation has its result dropped, so
// it reports nothing. The server retries the task, which fails again while the Store still refuses
// the append, and completes once the refusal is gone.
#[tokio::test]
async fn a_refusal_that_no_flush_reports_fails_the_task_until_it_is_gone() {
    let (store, runtimes) = store(&[]).await;
    let mut starter = CoreWfStarter::new("unreported_refusal");
    // Core reports only the failure of the first attempt, so the server times the second out.
    starter.workflow_options.task_timeout = Some(Duration::from_secs(2));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let drive = async {
        let mut evictions = 0;
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let commands = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) => {
                    vec![
                        append(1, "late", STORE),
                        flush(1, "late", STORE),
                        complete(),
                    ]
                }
                Some(Job::RemoveFromCache(_)) => {
                    evictions += 1;
                    // The run is evicted after each failed attempt, and once after it completes.
                    if evictions == 2 {
                        create(&store, "late").await;
                    }
                    vec![]
                }
                other => panic!("unexpected job {other:?}"),
            };
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if evictions == 3 {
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
    let message = format!(
        "StreamAppendRefused: The Store \"{STORE}\" refused an append to Stream \"late\", and no \
         FlushStream result reported it: STREAM_ERROR_REASON_NOT_FOUND: Nobody created the Stream"
    );
    assert_eq!(failed.failure.as_ref().unwrap().message, message);
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
    assert_eq!(bodies(&store, "late"), [1]);
}

// A flush marker records the last append to its Stream before the flush, so a Workflow Task that
// flushes every append has no append marker. A task with an append that no marker covers yet has
// exactly one append marker, which records how far each such Stream is settled, whatever the
// number of appends. The completion that ends the Workflow has none.
#[tokio::test]
async fn each_task_records_its_appends_in_its_flush_markers_or_one_append_marker() {
    let (store, runtimes) = store(&["s", "t"]).await;
    let mut starter = CoreWfStarter::new("append_markers");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let drive = async {
        let mut signals = 0;
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let (commands, signal) = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) => {
                    (vec![append(1, "s", STORE), flush(1, "s", STORE)], false)
                }
                Some(Job::ResolveStreamFlush(_)) => (vec![], true),
                Some(Job::SignalWorkflow(_)) => {
                    signals += 1;
                    match signals {
                        1 => {
                            let appends = vec![
                                append(2, "s", STORE),
                                append(3, "t", STORE),
                                append(4, "s", STORE),
                            ];
                            (appends, true)
                        }
                        2 => {
                            let commands = vec![
                                append(5, "s", STORE),
                                flush(2, "s", STORE),
                                append(6, "t", STORE),
                            ];
                            (commands, false)
                        }
                        _ => (vec![append(7, "s", STORE), complete()], false),
                    }
                }
                other => panic!("unexpected job {other:?}"),
            };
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
        // The last completion waits for append 7. Core evicts the run once it has reported it.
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
    let flush = |seq, appended_through, last: u32| {
        let records = store.records("s");
        let offset = records
            .iter()
            .rev()
            .find(|record| record.body.as_ref().unwrap().data == last.to_be_bytes());
        Marker::Flush(StreamFlushMarkerData {
            seq,
            stream_id: "s".to_string(),
            store: STORE.to_string(),
            activation_index: 1,
            activation_sub_index: 0,
            result: Some(stream_flush_marker_data::Result::Flushed(
                StreamFlushOffset {
                    last_offset: offset.unwrap().offset.clone(),
                },
            )),
            appended_through,
        })
    };
    let expected = vec![
        vec![flush(1, 1, 1)],
        vec![append_marker(&[("s", 4), ("t", 3)])],
        vec![flush(2, 5, 5), append_marker(&[("t", 6)])],
        vec![],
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
    /// resolves at once.
    CancelRunning,
    /// Flush 1 resolves, and the activation schedules and cancels a `WaitCancellationCompleted`
    /// Local Activity, which is still queued, so it resolves at once.
    CancelQueued,
}

// Local Activity and flush results that arrive while an activation is outstanding go to the next
// activation in arrival order. The commands of the outstanding activation are applied first, so a
// cancelled Local Activity resolves before them. Each marker records the position of its result,
// so a replay with no Store delivers the same activations.
#[rstest::rstest]
#[case::interleave(LocalResults::Interleave)]
#[case::cancel_running(LocalResults::CancelRunning)]
#[case::cancel_queued(LocalResults::CancelQueued)]
#[tokio::test]
async fn local_activity_and_flush_results_keep_their_order(#[case] results: LocalResults) {
    let (store, runtimes) = store(&["s", "t", "u"]).await;
    store.hold_stream("t");
    store.hold_stream("u");
    let runtimes = long_try_deadline(runtimes);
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
            (Some(Job::InitializeWorkflow(_)), LocalResults::CancelQueued) => {
                [flushed_append(1, "t"), flushed_append(2, "s")].concat()
            }
            _ if activation.jobs.len() > 1 => vec![complete()],
            (_, LocalResults::Interleave) => vec![],
            (_, LocalResults::CancelRunning) => vec![cancel()],
            (_, LocalResults::CancelQueued) => vec![local_activity(1, wait), cancel()],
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
            LocalResults::CancelQueued => 0,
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
        // Consumers run on this test's current-thread runtime. A consumer forwards the answer of a
        // flush in the same poll that writes the Record before it, so the answer is on its way to
        // the run before the wait returns.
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
            vec![(1, 1, 0), (2, 2, 2), (3, 2, 0)],
            vec![(2, Some(2), Some(1)), (1, Some(2), Some(3))],
        ),
        LocalResults::CancelRunning | LocalResults::CancelQueued => (
            vec![vec!["init"], vec!["flush 2"], vec!["local 1", "flush 1"]],
            vec![(2, 1, 0), (1, 2, 1)],
            vec![(1, Some(2), Some(0))],
        ),
    };
    assert_eq!(live, activations);
    // Each flush marker records its activation and position, in the order of delivery.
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

// An Update that arrives while no Workflow Task is open gets a task of its own. Its handler's flush
// resolves in that task, so the flush marker goes between the Update's acceptance and its result.
// A replay with no Store delivers the same activations.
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

// An append's `seq` is part of its request id, so the Store would take a second append with the
// same `seq` for a resend of the first. A repeated `seq`, an invalid Stream id, or a Store that the
// Worker has no runtime for fails the Workflow Task, and nothing of that task reaches the Store.
// The Worker has a runtime only for the Store `mem`.
#[rstest::rstest]
#[case::append_seq_twice(
    vec![append(1, "s", STORE), append(1, "s", STORE)],
    "Stream append has seq 1, and it must be greater than 1"
)]
#[case::append_no_stream_id(vec![append(1, "", STORE)], "Stream append 1 is invalid")]
#[case::append_no_runtime(
    vec![append(1, "s", "other")],
    "no Stream runtime for the Store `other`"
)]
#[case::append_no_default_runtime(
    vec![append(1, "s", "")],
    "needs a Stream runtime under the empty name"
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

/// Why the Store doesn't answer while the first Workflow Task is open.
#[derive(Clone, Copy, Debug)]
enum Outage {
    /// Every try returns `StoreUnavailable`.
    Fails,
    /// The Store's tokio task panics, so the consumer ends with no answer.
    Panics,
    /// No try receives an answer before its deadline.
    NeverAnswers,
    /// As `Fails`, on a Worker with no Local Activity manager, which then runs the heartbeat timer
    /// itself.
    FailsWithNoLocalActivityManager,
    /// As `Fails`, with the append in the activation that completes the Workflow.
    FailsWithTheLastCommand,
}

// A Store outage at the Workflow Task heartbeat fails the task instead of completing it, since a
// completion would only force a new task and add events to History while the Store is down. That
// holds for the completion that ends the Workflow too. The server retries the task, and the retry
// writes the append as its own attempt.
#[rstest::rstest]
#[case::fails(Outage::Fails)]
#[case::panics(Outage::Panics)]
#[case::never_answers(Outage::NeverAnswers)]
#[case::fails_with_no_local_activity_manager(Outage::FailsWithNoLocalActivityManager)]
#[case::fails_with_the_last_command(Outage::FailsWithTheLastCommand)]
#[tokio::test]
async fn a_store_outage_fails_the_task_at_its_heartbeat(#[case] outage: Outage) {
    let (store, runtimes) = store(&["s"]).await;
    let down = || StreamError::store_unavailable("The Store is down");
    match outage {
        Outage::Fails
        | Outage::FailsWithNoLocalActivityManager
        | Outage::FailsWithTheLastCommand => store.fail(Op::Append, down(), usize::MAX),
        Outage::Panics => store.panic_once(Op::Append),
        Outage::NeverAnswers => store.hold(Op::Append),
    }
    let settings = StreamSettings::builder()
        .retry_initial_interval(Duration::from_millis(10))
        .retry_max_interval(Duration::from_millis(20))
        .try_deadline(Duration::from_millis(50))
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("store_outage_at_heartbeat");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    if let Outage::FailsWithNoLocalActivityManager = outage {
        starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    }
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let last = matches!(outage, Outage::FailsWithTheLastCommand);
    let drive = async {
        let mut tries = None;
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let commands = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) if last => {
                    vec![append(1, "s", STORE), complete()]
                }
                Some(Job::InitializeWorkflow(_)) => {
                    vec![append(1, "s", STORE), flush(1, "s", STORE)]
                }
                // Core stopped the consumer of the failed attempt before it reported the failure,
                // so that attempt sends no more tries.
                Some(Job::RemoveFromCache(_)) if tries.is_none() => {
                    tries = Some(store.requests().len());
                    store.fail(Op::Append, down(), 0);
                    store.release();
                    vec![]
                }
                Some(Job::RemoveFromCache(_)) => vec![],
                Some(Job::ResolveStreamFlush(result)) => {
                    assert!(matches!(
                        result.status,
                        Some(resolve_stream_flush::Status::Flushed(_))
                    ));
                    vec![complete()]
                }
                other => panic!("unexpected job {other:?}"),
            };
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if let Some(tries) = tries
                && store.records("s").len() == 1
            {
                let history = starter.get_history().await;
                if count_of(&history, EventType::WorkflowExecutionCompleted) == 1 {
                    break tries;
                }
            }
        }
    };
    let tries = tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    let history = starter.get_history().await;
    let append = format!("append of Stream \"s\" on Store \"{STORE}\": stream_store_unavailable");
    let message = match outage {
        Outage::Fails
        | Outage::FailsWithNoLocalActivityManager
        | Outage::FailsWithTheLastCommand => format!("{append}: The Store is down"),
        Outage::Panics => {
            format!("The consumer of Stream \"s\" on Store \"{STORE}\" ended with no answer")
        }
        Outage::NeverAnswers => format!("{append}: The Store gave no answer in 50ms"),
    };
    let failure = (
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
        format!("StreamStoreUnavailable: {message}"),
    );
    // The first Workflow Task fails with no completion before it, and its retry completes the
    // Workflow.
    let task_ends: Vec<_> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => {
                let message = failed.failure.as_ref().unwrap().message.clone();
                Some(Err((failed.cause(), message)))
            }
            Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => Some(Ok(())),
            _ => None,
        })
        .collect();
    assert_eq!(task_ends, [Err(failure), Ok(())]);

    let requests = store.requests();
    assert_eq!(requests.len(), tries + 1, "{requests:?}");
    let failed = &requests[..tries];
    match outage {
        Outage::Panics => assert_eq!(tries, 1),
        // Each try of the failed attempt resends the same request.
        _ => assert!(tries > 1 && failed.iter().all(|request| *request == failed[0])),
    }
    // The retry of the task writes as the attempt that History gives it, with a new request id.
    let attempt_of = |request: &StoreRequest| {
        let StoreRequest::Append(append, request_id) = request;
        let Some(ProducerKind::Workflow(producer)) = append.producer.clone().unwrap().kind else {
            panic!("{append:?} has no Workflow Producer");
        };
        (producer.attempt.unwrap().attempt, request_id.clone())
    };
    let (first_attempt, first_id) = attempt_of(&requests[0]);
    let (retry_attempt, retry_id) = attempt_of(&requests[tries]);
    assert_ne!(first_id, retry_id);
    let attempts: Vec<_> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskScheduledEventAttributes(task)) => Some(task.attempt),
            _ => None,
        })
        .collect();
    assert_eq!([first_attempt, retry_attempt], attempts[..]);
    // The completion that ends the Workflow has no append marker, since no task follows it.
    let markers = markers_by_task(&history).into_iter().flatten().count();
    assert_eq!(markers, usize::from(!last));
}

// A Store that is slow but not down makes the Workflow Task complete at its heartbeat, as a running
// Local Activity does, and the appends go on. Each completion at the heartbeat has an append
// marker. The flush result is delivered in a later Workflow Task, and the Store has each Record
// once and in order. Workflow code can issue more appends in one task than the Store answers
// before the heartbeat, and the run still finishes.
#[rstest::rstest]
#[case::two(2)]
#[case::many(600)]
#[tokio::test]
async fn a_slow_store_makes_the_task_complete_at_its_heartbeat(#[case] appends: u32) {
    let (store, runtimes) = store(&["s"]).await;
    store.hold(Op::Append);
    let runtimes = long_try_deadline(runtimes);
    let mut starter = CoreWfStarter::new("slow_store_at_heartbeat");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let workflow_id = starter.get_wf_id().to_string();
    let run = async {
        let init = core.poll_workflow_activation().await.unwrap();
        assert!(matches!(
            init.jobs[0].variant,
            Some(Job::InitializeWorkflow(_))
        ));
        let mut commands: Vec<_> = (1..=appends).map(|seq| append(seq, "s", STORE)).collect();
        commands.push(flush(1, "s", STORE));
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion).await.unwrap();
        // The Store answers only once the task has completed at its heartbeat.
        let release = async {
            wait_for_events(&client, &workflow_id, EventType::WorkflowTaskCompleted, 1).await;
            store.release();
            std::future::pending::<()>().await
        };
        let resolved = tokio::select! {
            resolved = core.poll_workflow_activation() => resolved.unwrap(),
            () = release => unreachable!(),
        };
        let last = store.records("s").last().unwrap().offset.clone();
        assert_eq!(flush_results(&resolved), [flushed(1, last)]);
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), vec![complete()]);
        core.complete_workflow_activation(completion).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), (1..=appends).collect::<Vec<_>>());
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    // Each task before the last completed at its heartbeat with nothing settled, and the last
    // records the flush.
    let tasks = markers_by_task(&history);
    let (last, heartbeats) = tasks.split_last().unwrap();
    assert!(!heartbeats.is_empty());
    for markers in heartbeats {
        assert_eq!(markers, &[append_marker(&[("s", 0)])]);
    }
    let [Marker::Flush(flush)] = &last[..] else {
        panic!("{tasks:?}");
    };
    assert_eq!((flush.seq, flush.appended_through), (1, appends));
}

// The command that ends the Workflow waits for the appends before it. A completion at the
// heartbeat would send that command first, so while the Store is slow the heartbeat fails the
// task, with no completion. The retry writes the append as its own attempt, and its completion
// ends the Workflow once the Store has the Record. A replay with no Store gives the same
// activations.
#[tokio::test]
async fn the_last_command_fails_its_task_at_the_heartbeat_while_its_appends_wait() {
    let (store, runtimes) = store(&["s"]).await;
    store.hold(Op::Append);
    let runtimes = long_try_deadline(runtimes);
    let mut starter = CoreWfStarter::new("last_command_at_heartbeat");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE), complete()],
            other => panic!("unexpected job {other:?}"),
        }
    };
    let evicted = async |core: &Worker| {
        let evicted = core.poll_workflow_activation().await.unwrap();
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        let completion = WorkflowActivationCompletion::empty(evicted.run_id);
        core.complete_workflow_activation(completion).await.unwrap();
    };
    let run = async {
        for attempt in 1..=2 {
            let init = core.poll_workflow_activation().await.unwrap();
            let completion =
                WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&init));
            core.complete_workflow_activation(completion).await.unwrap();
            // Core evicts the run after the heartbeat fails the first attempt, and after the
            // retry ends the Workflow.
            evicted(&core).await;
            if attempt == 1 {
                store.release();
            }
        }
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (history, replayed, evicted)
    };
    let (history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(bodies(&store, "s"), [1]);
    let types: Vec<_> = history
        .events
        .iter()
        .map(|event| event.event_type())
        .collect();
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskFailed,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
    let Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) = &history.events[3].attributes
    else {
        panic!("{history:?}");
    };
    let message = "StreamStoreUnavailable: The Store didn't answer the appends before the command \
                   that ends the Workflow by the Workflow Task heartbeat";
    assert_eq!(failed.failure.as_ref().unwrap().message, message);
    // The first attempt's request ended with its consumer, and the retry sent its own.
    let requests = store.requests();
    let [
        StoreRequest::Append(_, first),
        StoreRequest::Append(_, retry),
    ] = &requests[..]
    else {
        panic!("{requests:?}");
    };
    assert_ne!(first, retry);
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, [["init"]]);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

/// What happens to append 1, which takes the only request slot of Store `slow`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum FirstAppend {
    /// The Store holds it until the test releases it.
    Held,
    /// Its first try fails, and it waits to retry.
    Retrying,
}

// Core's consumer of each queue writes one append at a time, and each Store has its own request
// limit, so a slow Store holds up only its own appends. Store `slow` has one request slot, and
// Store `fast` has the Worker's two. Both have the Streams `s` and `t`.
#[rstest::rstest]
#[case::held(FirstAppend::Held)]
#[case::retrying(FirstAppend::Retrying)]
#[tokio::test]
async fn stores_keep_their_own_queues_and_request_limits(#[case] first: FirstAppend) {
    let (slow, fast) = (
        Arc::new(MemoryStore::default()),
        Arc::new(MemoryStore::default()),
    );
    for store in [&slow, &fast] {
        for id in ["s", "t"] {
            create(store, id).await;
        }
    }
    let retrying = first == FirstAppend::Retrying;
    if retrying {
        slow.fail(Op::Append, StreamError::store_unavailable("down"), 1);
    } else {
        slow.hold(Op::Append);
    }
    let runtime = |store: &Arc<MemoryStore>| {
        Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()))
    };
    // Append 1 waits about 3 seconds to retry, long after append 2 is written and long before the
    // heartbeat. No held call times out.
    let settings = |slots| {
        StreamSettings::builder()
            .retry_initial_interval(Duration::from_secs(3))
            .retry_max_interval(Duration::from_secs(3))
            .try_deadline(Duration::from_secs(600))
            .max_concurrent_requests(slots)
            .build()
    };
    let runtimes = [
        ("slow".to_string(), runtime(&slow)),
        ("fast".to_string(), runtime(&fast)),
    ];
    let runtimes = StreamRuntimes::new(runtimes)
        .unwrap()
        .with_settings(settings(2))
        .unwrap()
        .with_store_settings("slow", settings(1))
        .unwrap();
    let mut starter = CoreWfStarter::new("stores_keep_their_own_queues");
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
                ];
                if !retrying {
                    commands.extend([append(3, "s", "fast"), flush(3, "s", "fast")]);
                }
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
            match first {
                // Append 2 waits for the slot that append 1 holds, and append 3 to Stream `s` of
                // `fast` doesn't wait for append 1 to Stream `s` of `slow`.
                FirstAppend::Held if seqs.contains(&3) => {
                    assert_eq!(slow.requests().len(), 1);
                    assert_eq!(resolved, [3]);
                    slow.release();
                }
                // Append 1 gave its slot back while it waits to retry, so append 2 was written.
                FirstAppend::Retrying if seqs.contains(&1) => {
                    assert_eq!(slow.requests().len(), 2);
                    assert_eq!(resolved, [1]);
                }
                _ => {}
            }
            let done = resolved.len() == if retrying { 2 } else { 3 };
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
    let fast_s = if retrying { vec![] } else { vec![3] };
    assert_eq!(written, [vec![1], vec![2], fast_s]);
    if retrying {
        // The retry of append 1 comes after append 2 and resends the same request.
        let requests = slow.requests();
        let ids: Vec<_> = requests
            .iter()
            .map(|StoreRequest::Append(append, _)| append.stream_id.as_str())
            .collect();
        assert_eq!(ids, ["s", "t", "s"]);
        assert_eq!(requests[0], requests[2]);
    }
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
}

// The command that ends the Workflow waits like any other completion: the server sees the
// completion only once the Store has every Record of the task, also of the appends in the same
// activation. A flush result that Workflow code hasn't received then is dropped, with no job and
// no marker. The completion has no append marker, since no task follows it. A replay with no Store
// gives the same activations.
#[tokio::test]
async fn the_last_command_waits_for_the_appends_before_it() {
    let (store, runtimes) = store(&["a", "before", "after"]).await;
    store.hold_stream("before");
    store.hold_stream("after");
    let runtimes = long_try_deadline(runtimes);
    let mut starter = CoreWfStarter::new("last_command_waits");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    // Append 3 comes after the last command, and Core moves the last command to the end.
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![append(1, "a", STORE), flush(1, "a", STORE)],
            Some(Job::ResolveStreamFlush(_)) => vec![
                append(2, "before", STORE),
                flush(2, "before", STORE),
                complete(),
                append(3, "after", STORE),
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
        store.wait_until(|store| store.pending_calls() == 2).await;
        // The Store holds appends 2 and 3, so Core hasn't reported the completion.
        let history = starter.get_history().await;
        assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 0);
        store.release_stream("before");
        store.release_stream("after");
        // Core evicts the run once it has reported the completion.
        let evicted = core.poll_workflow_activation().await.unwrap();
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        let completion = WorkflowActivationCompletion::empty(run_id.clone());
        core.complete_workflow_activation(completion).await.unwrap();
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (live, history, replayed, evicted)
    };
    let (live, history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    assert_eq!(live, [vec!["init"], vec!["flush 1"]]);
    let written = [
        bodies(&store, "a"),
        bodies(&store, "before"),
        bodies(&store, "after"),
    ];
    assert_eq!(written, [[1], [2], [3]]);
    // The only completion records flush 1, and neither flush 2 nor an append marker.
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
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, completion);
    let seqs: Vec<_> = flush_markers(&history)
        .iter()
        .map(|data| data.seq)
        .collect();
    assert_eq!(seqs, [1]);
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    assert_eq!(replayed, live);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// The Store loses the answer to append 1, so Core's consumer resends it with the same Producer and
// request id, and the Store keeps a single Record. Later a Workflow Task fails after append 2, and
// its retry writes append 2 again as a later attempt of the same Producer, so readers can tell the
// first copy comes from the failed attempt.
#[tokio::test]
async fn workflow_task_producers_resend_one_request_and_replace_only_failed_attempts() {
    let (store, runtimes) = store(&["s"]).await;
    let settings = StreamSettings::builder()
        .retry_initial_interval(Duration::from_millis(10))
        .retry_max_interval(Duration::from_millis(20))
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("workflow_task_producers");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(30));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    store.lose_answers(Op::Append, 1);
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
    let writes: Vec<_> = store
        .requests()
        .into_iter()
        .filter_map(|r| match r {
            StoreRequest::Append(req, id)
                if req.records[0].body.as_ref().unwrap().data == 1u32.to_be_bytes() =>
            {
                Some((req.producer.unwrap(), id))
            }
            _ => None,
        })
        .collect();
    // Both requests for append 1 have the same Producer and request id.
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0], writes[1]);

    let records = store.records("s");
    let mut latest: HashMap<Vec<u8>, [u8; ATTEMPT_KEY_LEN]> = HashMap::new();
    let mut keys = vec![];
    for record in &records {
        let producer = record.producer.as_ref().unwrap();
        let key = producer_key(producer).unwrap();
        let attempt = attempt_key(producer.kind.as_ref());
        latest
            .entry(key.clone())
            .and_modify(|newest: &mut _| *newest = (*newest).max(attempt))
            .or_insert(attempt);
        keys.push((key, attempt));
    }
    // The Records are append 1, and append 2 from both the failed attempt and its retry.
    assert_eq!(bodies(&store, "s"), [1, 2, 2]);
    assert_ne!(keys[0].0, keys[1].0);
    assert_eq!(keys[1].0, keys[2].0);
    assert!(keys[1].1 < keys[2].1);
    let visible: Vec<_> = keys
        .iter()
        .enumerate()
        .filter_map(|(i, (key, attempt))| (latest[key] == *attempt).then_some(i))
        .collect();
    assert_eq!(visible, [0, 2]);
    // Each request id belongs to a single attempt, so the Store can't take the retry's append 2 for
    // a resend of the failed attempt's.
    let mut attempts = HashMap::new();
    for StoreRequest::Append(request, request_id) in store.requests() {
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

// The Store holds the append until its Workflow Task has completed at the heartbeat. Then the
// Store writes the Record and the Worker loses the answer, and the run is evicted. The append
// marker of the heartbeat completion leaves the append above the mark, so the run that replaces
// this one pushes it again. The first request took its Producer attempt and request id from the
// poll of that task, and the replay takes them from the task's events in History. The Store keeps
// a single Record only if the two requests are equal, so only if the server wrote the events with
// the values it gave in the poll.
#[rstest::rstest]
#[case::first_attempt(IssuedIn::FirstAttempt)]
#[case::retry(IssuedIn::Retry)]
#[case::later_task(IssuedIn::LaterTask)]
#[case::update_only(IssuedIn::UpdateOnly)]
#[tokio::test]
async fn a_resend_after_its_task_completed_equals_the_first_request(#[case] issued_in: IssuedIn) {
    let (store, runtimes) = store(&["s"]).await;
    store.hold(Op::Append);
    // The long backoff and try deadline leave the resend to the replay.
    let settings = StreamSettings::builder()
        .retry_initial_interval(Duration::from_secs(30))
        .retry_max_interval(Duration::from_secs(30))
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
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
                    // The server delivers the signal only after the task that was open when it
                    // arrived, so the append's task has completed. The replay delivers the signal
                    // again.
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
                    Job::RemoveFromCache(_) => store.lose_answers(Op::Append, 0),
                    _ => panic!("unexpected job {job:?}"),
                }
            }
            if lose_answer {
                released = true;
                store.lose_answers(Op::Append, usize::MAX);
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
            // Once the first task is done, no task is open, so the Update gets a task that has
            // nothing else.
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

    let requests = store.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    assert_eq!(store.records("s").len(), 1);
    // The first request has the values of the poll, which must also be those of the task's events.
    // Two requests that are wrong in the same way would still be equal.
    let StoreRequest::Append(request, _) = &requests[0];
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

// While appends run, Workflow Tasks complete at their heartbeat or when lang answers a query, and
// each of these completions has an append marker, also when the marks didn't change. So a chunked
// replay keeps each task apart from the next one. The flush of Stream `s` is delivered in task 1,
// and the flushes of `t` and `u` in task 4, once the Store answers them. A replay with no Store
// delivers the same activations.
#[tokio::test]
async fn completions_while_appends_run_replay_as_the_first_run() {
    let (store, runtimes) = store(&["s", "t", "u"]).await;
    for id in ["t", "u"] {
        store.hold_stream(id);
    }
    let runtimes = long_try_deadline(runtimes);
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
                append(2, "u", STORE),
                append(3, "s", STORE),
                flush(1, "s", STORE),
            ],
            Some(Job::QueryWorkflow(query)) => vec![
                QueryResult {
                    query_id: query.query_id.clone(),
                    variant: Some(
                        QuerySuccess {
                            response: Some(Payload::default()),
                        }
                        .into(),
                    ),
                }
                .into(),
            ],
            Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => {
                vec![flush(2, "t", STORE), flush(3, "u", STORE)]
            }
            Some(Job::ResolveStreamFlush(result)) if result.seq == 3 => vec![complete()],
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
                let commands = workflow(&activation);
                let completion =
                    WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
                core.complete_workflow_activation(completion).await.unwrap();
                match &activation.jobs[0].variant {
                    // The appends to `t` and `u` keep task 1 open, so the signal goes to task 2.
                    Some(Job::InitializeWorkflow(_)) => {
                        let options = WorkflowSignalOptions::default();
                        handle
                            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                            .await
                            .unwrap();
                    }
                    Some(Job::SignalWorkflow(_)) => signaled.notify_one(),
                    Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => {
                        store.release_stream("u");
                    }
                    Some(Job::ResolveStreamFlush(result)) if result.seq == 3 => break,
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
            // Core reported task 3 with the answer, so the result of flush 2 goes to task 4.
            store.release_stream("t");
        };
        tokio::join!(drive, query);
        let history = starter.get_history().await;
        let (replayed, evicted) = replay_with_no_store(&history, &workflow).await;
        (live, history, replayed, evicted)
    };
    let (live, history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    let expected = [
        ["init"],
        ["flush 1"],
        ["signal"],
        ["query"],
        ["flush 2"],
        ["flush 3"],
    ];
    assert_eq!(live, expected);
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
        EventType::MarkerRecorded,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionSignaled,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
    let unsettled = append_marker(&[("t", 0), ("u", 0)]);
    let tasks: Vec<Vec<_>> = markers_by_task(&history)
        .into_iter()
        .map(|markers| {
            markers
                .into_iter()
                .map(|marker| match marker {
                    Marker::Flush(data) => Some(data.seq),
                    append => {
                        assert_eq!(append, unsettled);
                        None
                    }
                })
                .collect()
        })
        .collect();
    let expected = [
        vec![Some(1), None],
        vec![None],
        vec![None],
        vec![Some(2), Some(3)],
    ];
    assert_eq!(tasks, expected);
    // Each append reaches the Store once, with its own request id.
    let ids: HashSet<String> = store
        .requests()
        .into_iter()
        .map(|StoreRequest::Append(_, id)| id)
        .collect();
    assert_eq!((store.requests().len(), ids.len()), (3, 3));
    // History has no query, so the replay has no query activation.
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    let without_query: Vec<_> = live.into_iter().filter(|jobs| jobs != &["query"]).collect();
    assert_eq!(replayed, without_query);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// A Store that takes its queues writes the appends that are ready together, in one request. The
// order of the Records is the order of the appends, and the flush has its answer. When the run is
// evicted with a flush unanswered, Core stops the Store's consumer, so the append that the Store
// holds isn't written for that run. The eviction completes the Workflow Task with a forced new
// task, and the run that replaces this one pushes the append again with the same request.
#[tokio::test]
async fn a_store_that_takes_the_queue_keeps_its_order_and_stops_with_the_run() {
    let inner = Arc::new(MemoryStore::default());
    create(&inner, "s").await;
    let store = Arc::new(BatchingStore {
        inner: inner.clone(),
    });
    let runtime = Arc::new(StreamRuntime::new(store, StoreLimits::default()));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]).unwrap();
    let mut starter = CoreWfStarter::new("store_takes_the_queue");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let drive = async {
        let mut evicted = false;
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
                    let [StoreRequest::Append(batch, _)] = &requests[..] else {
                        panic!("{requests:?}");
                    };
                    assert_eq!(batch.records.len(), 3);
                    let last = inner.records("s")[2].offset.clone();
                    assert_eq!(flush_results(&activation), [flushed(1, last)]);
                    (vec![], true, false)
                }
                Some(Job::SignalWorkflow(_)) if !evicted => {
                    inner.hold(Op::Append);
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
                inner.wait_until(|store| store.pending_calls() == 1).await;
                core.request_workflow_eviction(&run_id);
                let evicted = core.poll_workflow_activation().await.unwrap();
                assert!(matches!(
                    evicted.jobs[0].variant,
                    Some(Job::RemoveFromCache(_))
                ));
                // The held call ended with its consumer.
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
    tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();
    assert_eq!(bodies(&inner, "s"), [1, 2, 3, 4]);
    let requests = inner.requests();
    let [.., held, pushed_again] = &requests[..] else {
        panic!("{requests:?}");
    };
    assert_eq!(held, pushed_again);
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskTimedOut), 0);
}

// With no cache, Core evicts a run after each completion, and a new task of the run replays it.
// The second Workflow's first task arrives while the first Workflow's flush waits for the Store.
// An eviction of a run with unanswered appends completes its task with a forced new task, and the
// replay pushes the appends again. Both Workflows, which append and flush in several Workflow
// Tasks, finish with no Workflow Task timed out.
#[tokio::test]
async fn two_workflows_with_no_cache_finish() {
    let (store, runtimes) = store(&[]).await;
    let mut starter = CoreWfStarter::new("streams_with_no_cache");
    starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = runtimes.clone();
        config.max_cached_workflows = 0;
    });
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let first = starter.start_wf().await;
    create(&store, &first).await;
    store.hold_stream(&first);
    let ids = [
        starter.get_wf_id().to_string(),
        format!("{}-second", starter.get_wf_id()),
    ];
    let history_of = |id: &str| {
        let handle = client.get_workflow_handle::<UntypedWorkflow>(id);
        async move {
            let history = handle.fetch_history(Default::default());
            History {
                events: history.into_events().await.unwrap(),
            }
        }
    };
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let run_id = &activation.run_id;
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => {
                vec![append(1, run_id, STORE), flush(1, run_id, STORE)]
            }
            Some(Job::ResolveStreamFlush(result)) if result.seq == 1 => vec![
                StartTimer {
                    seq: 1,
                    start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                }
                .into(),
            ],
            Some(Job::FireTimer(_)) => vec![append(2, run_id, STORE), flush(2, run_id, STORE)],
            Some(Job::ResolveStreamFlush(_)) => vec![complete()],
            Some(Job::RemoveFromCache(_)) => vec![],
            other => panic!("unexpected job {other:?}"),
        }
    };
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let completion = WorkflowActivationCompletion::from_cmds(first.clone(), workflow(&init));
        core.complete_workflow_activation(completion).await.unwrap();
        let second = starter.start_wf_with_id(ids[1].clone()).await;
        create(&store, &second).await;
        // The server records the first task of the second Workflow as started once Core has taken
        // it, while the first Workflow's flush waits for the Store.
        wait_for_events(&client, &ids[1], EventType::WorkflowTaskStarted, 1).await;
        store.release_stream(&first);
        let mut finished = HashSet::new();
        while finished.len() < 2 {
            let activation = core.poll_workflow_activation().await.unwrap();
            let run_id = activation.run_id.clone();
            match activation.jobs[0].variant.as_ref() {
                Some(Job::ResolveStreamFlush(result)) if result.seq == 2 => {
                    finished.insert(run_id.clone());
                }
                _ => {}
            }
            let completion = WorkflowActivationCompletion::from_cmds(run_id, workflow(&activation));
            core.complete_workflow_activation(completion).await.unwrap();
        }
        second
    };
    let second = tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();
    for run_id in [&first, &second] {
        assert_eq!(bodies(&store, run_id), [1, 2]);
    }
    for id in &ids {
        let history = history_of(id).await;
        assert_eq!(
            count_of(&history, EventType::WorkflowTaskTimedOut),
            0,
            "{id}"
        );
    }
}
