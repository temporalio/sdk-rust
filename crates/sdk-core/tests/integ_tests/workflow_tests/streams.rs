//! Workflow Stream append tests against a dev server. A real server writes the History and counts
//! the Workflow Task attempts, so these tests check Producer attempts and replay against what it
//! actually records.

mod reads;

use crate::common::{
    CoreWfStarter, init_core_replay_preloaded, init_integ_telem, integ_worker_config,
};
use futures_util::stream;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use temporalio_client::{
    UntypedQuery, UntypedSignal, UntypedUpdate, UntypedWorkflow, WorkflowExecuteUpdateOptions,
    WorkflowQueryOptions, WorkflowSignalOptions,
};
use temporalio_common::{
    data_converters::RawValue,
    protos::{
        constants::{LOCAL_ACTIVITY_MARKER_NAME, STREAM_APPEND_MARKER_NAME},
        coresdk::{
            ActivityTaskCompletion, FromJsonPayloadExt,
            activity_result::ActivityExecutionResult,
            activity_task::activity_task,
            common::extract_local_activity_marker_data,
            external_data::{
                StreamAppendMarkerData, StreamAppendOffsets, StreamAppendResult,
                stream_append_result,
            },
            workflow_activation::{
                RemoveFromCache, ResolveStreamAppend, StreamAppended, WorkflowActivation,
                remove_from_cache::EvictionReason, resolve_stream_append, resolve_stream_read,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{
                ActivityCancellationType, AppendToStream, CompleteWorkflowExecution, QueryResult,
                QuerySuccess, ReadStream, RequestCancelLocalActivity, ScheduleLocalActivity,
                UpdateResponse, update_response, workflow_command::Variant as Command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::Payload,
            enums::v1::{EventType, WorkflowTaskFailedCause},
            failure::v1::failure::FailureInfo,
            history::v1::{History, history_event::Attributes},
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_sdk_core::{
    StreamRuntimes, StreamSettings, Worker, init_replay_worker, prost_dur,
    replay::{HistoryForReplay, ReplayWorkerInput},
    test_help::stream_store::{MemoryStore, Op, Request as StoreRequest},
};
use temporalio_streams::{
    StreamError, StreamRuntime, StreamStore,
    attempt::{ATTEMPT_KEY_LEN, attempt_key, producer_key},
    proto::{
        AppendRecordsRequest, CreateStreamRequest, Producer, WorkflowProducer, WorkflowTaskAttempt,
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
        stream: Some(StreamRef {
            id: id.to_string(),
            store: store.to_string(),
        }),
        bodies: vec![Payload::from(seq.to_be_bytes().to_vec())],
    }
    .into()
}

/// Returns a Store holding an empty Stream `s`, and Worker runtimes backed by it.
async fn store() -> (Arc<MemoryStore>, StreamRuntimes) {
    let store = Arc::new(MemoryStore::default());
    let create = CreateStreamRequest {
        stream_id: "s".to_string(),
        ..Default::default()
    };
    store.create_stream(&create, "s").await.unwrap();
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]).unwrap();
    (store, runtimes)
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
}

fn count_of(history: &History, event_type: EventType) -> usize {
    history
        .events
        .iter()
        .filter(|event| event.event_type() == event_type)
        .count()
}

// The run is evicted after the Store writes append 2 but before the Worker sees the response. The
// replay resends append 2 with the same Producer and request id, so the Store keeps a single
// Record for it. Later a Workflow Task fails after append 3, and its retry writes append 3 again as
// a later attempt of the same Producer, so readers can tell the first copy comes from the failed
// attempt.
#[tokio::test]
async fn workflow_task_producers_survive_eviction_and_replace_only_failed_attempts() {
    let (store, runtimes) = store().await;
    // The long retry backoff keeps append 2 unanswered until the test evicts the run.
    let settings = StreamSettings::builder()
        .retry_initial_interval(Duration::from_secs(30))
        .retry_max_interval(Duration::from_secs(30))
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("workflow_task_producers");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(30));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let (mut evicted, mut failed, mut signaled) = (false, false, false);
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let mut commands = vec![];
            let mut lose_response = false;
            let mut fail_task = false;
            let mut done = false;
            let mut signal = false;
            for job in activation
                .jobs
                .iter()
                .filter_map(|job| job.variant.as_ref())
            {
                match job {
                    Job::InitializeWorkflow(_) => commands.push(append(1, "s", STORE)),
                    Job::ResolveStreamAppend(result) => {
                        assert!(matches!(
                            result.status,
                            Some(resolve_stream_append::Status::Appended(_))
                        ));
                        match result.seq {
                            1 => {
                                lose_response = !evicted;
                                if lose_response {
                                    store.lose_answers(Op::Append, usize::MAX);
                                }
                                commands.push(append(2, "s", STORE));
                            }
                            // A Signal starts the next Workflow Task once this one completes. The
                            // retry of the failed task replays this result and sends none.
                            2 => signal = !signaled,
                            3 if !failed => {
                                fail_task = true;
                                failed = true;
                            }
                            3 => {
                                commands.push(complete());
                                done = true;
                            }
                            _ => panic!("unexpected append {}", result.seq),
                        }
                    }
                    Job::SignalWorkflow(_) => commands.push(append(3, "s", STORE)),
                    Job::RemoveFromCache(_) => {
                        store.lose_answers(Op::Append, 0);
                        evicted = true;
                    }
                    _ => panic!("unexpected job {job:?}"),
                }
            }
            let completion = if fail_task {
                WorkflowActivationCompletion::fail(run_id.clone(), "retry the writer".into(), None)
            } else {
                WorkflowActivationCompletion::from_cmds(run_id.clone(), commands)
            };
            core.complete_workflow_activation(completion).await.unwrap();
            if lose_response {
                // Evict after the Store writes append 2 but before the Worker has the response.
                store
                    .wait_until(|store| store.records("s").len() >= 2)
                    .await;
                core.request_workflow_eviction(&run_id);
            }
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
                if req.records[0].body.as_ref().unwrap().data == 2u32.to_be_bytes() =>
            {
                Some((req.producer.unwrap(), id))
            }
            _ => None,
        })
        .collect();
    // Both requests for append 2 have the same Producer and request id.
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
    // The Records are append 1, append 2, and append 3 from both the failed attempt and its retry.
    assert_eq!(records.len(), 4);
    assert_eq!(keys[0], keys[1]);
    assert_ne!(keys[1].0, keys[2].0);
    assert_eq!(keys[2].0, keys[3].0);
    assert!(keys[2].1 < keys[3].1);
    let visible: Vec<_> = keys
        .iter()
        .enumerate()
        .filter_map(|(i, (key, attempt))| (latest[key] == *attempt).then_some(i))
        .collect();
    assert_eq!(visible, [0, 1, 3]);
    // Each request id belongs to a single attempt, so the Store can't take the retry's append 3 for
    // a resend of the failed attempt's.
    let mut attempts = HashMap::new();
    for (request, request_id) in store.appends() {
        let attempt = attempt_key(request.producer.unwrap().kind.as_ref());
        assert_eq!(*attempts.entry(request_id).or_insert(attempt), attempt);
    }
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 1);
}

/// The Workflow for [`appends_keep_their_order_and_replay_with_no_store`]. Its first activation
/// sends `init`, and it completes once `seen` counts six append results.
fn six_appends(activation: &WorkflowActivation, seen: &mut u32, init: &[Command]) -> Vec<Command> {
    let mut commands = vec![];
    for job in activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref())
    {
        match job {
            Job::InitializeWorkflow(_) => commands.extend_from_slice(init),
            Job::ResolveStreamAppend(_) => *seen += 1,
            other => panic!("unexpected job {other:?}"),
        }
    }
    if *seen == 6 {
        commands.push(complete());
    }
    commands
}

fn append_results(activation: &WorkflowActivation) -> Vec<ResolveStreamAppend> {
    let jobs = activation.jobs.iter().filter_map(|job| job.variant.clone());
    jobs.filter_map(|job| match job {
        Job::ResolveStreamAppend(result) => Some(result),
        _ => None,
    })
    .collect()
}

/// Runs [`six_appends`] on `worker` until the run is evicted or the Worker shuts down. Returns
/// each activation's append results and the eviction reason, if any.
async fn drive_six_appends(
    worker: &Worker,
    init: &[Command],
) -> (Vec<Vec<ResolveStreamAppend>>, Option<EvictionReason>) {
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
        results.push(append_results(&activation));
        let commands = six_appends(&activation, &mut seen, init);
        let completion = WorkflowActivationCompletion::from_cmds(run_id, commands);
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
    }
    (results, None)
}

// Workflow code sends appends to three Streams in one activation without a Store name, so they go
// to the runtime registered under the empty name. Each Stream receives its Records in command
// order, with the Producer of the Workflow Task as the server recorded it, and the append to a
// Stream that nobody created resolves with the Store's failure. A replay Worker with no Stream
// runtime then replays the server's History. It delivers the same results in the same activations
// from the Stream markers, and fails changed Workflow code as nondeterministic.
#[tokio::test]
async fn appends_keep_their_order_and_replay_with_no_store() {
    let store = Arc::new(MemoryStore::default());
    for id in ["s", "t"] {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(&create, id).await.unwrap();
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
    let init: Vec<_> = (1..=6).map(|seq| append(seq, stream_of(seq), "")).collect();
    let drive = drive_six_appends(&core, &init);
    let (live, _) = tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    let seqs = |id: &str| -> Vec<Vec<u8>> {
        let records = store.records(id).into_iter();
        records.map(|record| record.body.unwrap().data).collect()
    };
    let body = |seq: u32| seq.to_be_bytes().to_vec();
    assert_eq!(seqs("s"), [body(1), body(3), body(5)]);
    assert_eq!(seqs("t"), [body(2), body(4)]);
    let records = [store.records("s"), store.records("t")].concat();
    let offset_of = |seq: u32| {
        let mut records = records.iter();
        let record = records.find(|record| record.body.as_ref().unwrap().data == body(seq));
        record.map(|record| &record.offset)
    };
    let results = live.concat();
    assert_eq!(results.len(), 6, "{live:?}");
    for result in &results {
        match &result.status {
            Some(resolve_stream_append::Status::Appended(offsets)) => {
                let offset = offset_of(result.seq);
                assert_eq!(Some(&offsets.first_offset), offset, "{result:?}");
                assert_eq!(Some(&offsets.last_offset), offset, "{result:?}");
            }
            Some(resolve_stream_append::Status::Failed(failure)) => {
                assert_eq!(result.seq, 6);
                let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
                    panic!("{failure:?}");
                };
                assert_eq!(info.r#type, "stream_not_found");
                assert!(info.non_retryable);
            }
            None => panic!("{result:?}"),
        }
    }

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
    for record in &records {
        assert_eq!(record.producer.as_ref(), Some(&producer));
    }
    // Each activation that delivers results records them in a Stream marker, with the index of the
    // activation in its Workflow Task. The marker goes before the activation's commands, so the
    // completion of the Workflow comes after every marker.
    let events: Vec<(EventType, BTreeSet<(u32, u64)>)> = history
        .events
        .iter()
        .map(|event| match &event.attributes {
            Some(Attributes::MarkerRecordedEventAttributes(marker)) => {
                let data = &marker.details["data"].payloads[0];
                let data = StreamAppendMarkerData::from_json_payload(data).unwrap();
                let entries = data.appends.iter();
                let entries = entries.map(|entry| (entry.seq, entry.activation_index));
                (event.event_type(), entries.collect())
            }
            _ => (event.event_type(), BTreeSet::new()),
        })
        .collect();
    let mut expected = vec![
        (EventType::WorkflowExecutionStarted, BTreeSet::new()),
        (EventType::WorkflowTaskScheduled, BTreeSet::new()),
        (EventType::WorkflowTaskStarted, BTreeSet::new()),
        (EventType::WorkflowTaskCompleted, BTreeSet::new()),
    ];
    for (index, results) in live.iter().enumerate().skip(1) {
        let entries = results.iter().map(|result| (result.seq, index as u64));
        expected.push((EventType::MarkerRecorded, entries.collect()));
    }
    expected.push((EventType::WorkflowExecutionCompleted, BTreeSet::new()));
    assert_eq!(events, expected);

    let replay = |init: Vec<Command>| {
        let history = HistoryForReplay::new(history.clone(), "fake".to_owned());
        async move {
            let worker = init_core_replay_preloaded("stream_append_order_replay", [history]);
            let replay = drive_six_appends(&worker, &init);
            tokio::time::timeout(Duration::from_secs(60), replay)
                .await
                .unwrap()
        }
    };
    // The replay Worker has no Stream runtime, so a Store call in a replayed activation fails
    // the run as `Fatal`. A replay that reaches the end of History is evicted as `LangRequested`.
    let (replayed, evicted) = replay(init.clone()).await;
    assert_eq!(replayed, live);
    assert_eq!(evicted, Some(EvictionReason::LangRequested));
    // Changed Workflow code sends append 3 to Stream `t`, or to Stream `s` of another Store, or
    // sends no append, or completes before the results.
    let mut other_stream = init.clone();
    other_stream[2] = append(3, "t", "");
    let mut other_store = init.clone();
    other_store[2] = append(3, "s", STORE);
    let mut ends_early = init.clone();
    ends_early.push(complete());
    for changed in [other_stream, other_store, vec![complete()], ends_early] {
        let (_, evicted) = replay(changed.clone()).await;
        assert_eq!(evicted, Some(EvictionReason::Nondeterminism), "{changed:?}");
    }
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
// Store writes the Record and the Worker loses the answer, and the run is evicted. The first
// request took its Producer attempt and request id from the poll of that task. The replay takes
// them from the task's events in History. The Store keeps a single Record only if the two requests
// are equal, so only if the server wrote the events with the values it gave in the poll.
#[rstest::rstest]
#[case::first_attempt(IssuedIn::FirstAttempt)]
#[case::retry(IssuedIn::Retry)]
#[case::later_task(IssuedIn::LaterTask)]
#[case::update_only(IssuedIn::UpdateOnly)]
#[tokio::test]
async fn a_resend_after_its_task_completed_equals_the_first_request(#[case] issued_in: IssuedIn) {
    let (store, runtimes) = store().await;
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
                match job {
                    Job::InitializeWorkflow(_) => match issued_in {
                        IssuedIn::FirstAttempt => commands.push(append(1, "s", STORE)),
                        IssuedIn::Retry if !failed => (failed, fail) = (true, true),
                        IssuedIn::Retry => commands.push(append(1, "s", STORE)),
                        IssuedIn::LaterTask | IssuedIn::UpdateOnly => {}
                    },
                    Job::SignalWorkflow(signal) if signal.signal_name == "later" => {
                        commands.push(append(1, "s", STORE));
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
                        commands.push(append(1, "s", STORE));
                    }
                    // The server delivers the signal only after the task that was open when it
                    // arrived, so the append's task has completed. The replay delivers the signal
                    // again.
                    Job::SignalWorkflow(_) => lose_answer = !released,
                    Job::ResolveStreamAppend(result) => {
                        assert!(matches!(
                            result.status,
                            Some(resolve_stream_append::Status::Appended(_))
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

    let requests = store.appends();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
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

/// Summarizes each job of `activation` as `init`, `append 3`, `read 1 of 2` with the page's Record
/// count and ` cut` if the read time cut it, `local 2`, `signal` or `query`.
fn summary(activation: &WorkflowActivation) -> Vec<String> {
    let jobs = activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref());
    jobs.map(|job| match job {
        Job::InitializeWorkflow(_) => "init".to_string(),
        Job::ResolveStreamAppend(append) => format!("append {}", append.seq),
        Job::ResolveStreamRead(read) => match &read.status {
            Some(resolve_stream_read::Status::Page(page)) => {
                let cut = if page.wait_cut { " cut" } else { "" };
                format!("read {} of {}{cut}", read.seq, page.records.len())
            }
            _ => format!("read {} failed", read.seq),
        },
        Job::ResolveActivity(local) => format!("local {}", local.seq),
        Job::SignalWorkflow(_) => "signal".to_string(),
        Job::QueryWorkflow(_) => "query".to_string(),
        other => panic!("unexpected job {other:?}"),
    })
    .collect()
}

/// Returns the data of each Stream marker in `history`, in event order.
fn stream_markers(history: &History) -> Vec<StreamAppendMarkerData> {
    let markers = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::MarkerRecordedEventAttributes(marker))
                if marker.marker_name == STREAM_APPEND_MARKER_NAME =>
            {
                Some(&marker.details["data"].payloads[0])
            }
            _ => None,
        });
    markers
        .map(|data| StreamAppendMarkerData::from_json_payload(data).unwrap())
        .collect()
}

/// Replays `history` on a Worker with no Stream runtime, and completes each activation with the
/// commands of `workflow`. Returns the activations before the eviction, and its reason.
async fn replay_with_no_store(
    history: &History,
    workflow: impl Fn(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<WorkflowActivation>, EvictionReason) {
    let (activations, eviction) = replay(history, None, workflow).await;
    (activations, eviction.reason())
}

/// Replays `history` on a replay Worker with the Stream runtimes `runtimes`, if any, and returns
/// each activation and the eviction that ends the replay.
async fn replay(
    history: &History,
    runtimes: Option<StreamRuntimes>,
    workflow: impl Fn(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<WorkflowActivation>, RemoveFromCache) {
    init_integ_telem();
    let mut config = integ_worker_config("stream_replay");
    if let Some(runtimes) = runtimes {
        config.stream_runtimes = runtimes;
    }
    let history = HistoryForReplay::new(history.clone(), "fake".to_owned());
    let input = ReplayWorkerInput::new(config, stream::iter([history]));
    let worker = init_replay_worker(input).expect("Replay worker must init properly");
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
            return (activations, eviction.clone());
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

/// How the results in [`local_activity_and_append_results_keep_their_order`] reach the run while
/// the activation of the first append result is outstanding.
#[derive(Clone, Copy, Debug, PartialEq)]
enum LocalResults {
    /// Append 3, Local Activity 2, append 2 and Local Activity 1 resolve in that order.
    Interleave,
    /// Append 1 resolves, and the activation cancels a running `TryCancel` Local Activity, which
    /// resolves at once.
    CancelRunning,
    /// Append 1 resolves, and the activation schedules and cancels a `WaitCancellationCompleted`
    /// Local Activity, which is still queued, so it resolves at once.
    CancelQueued,
    /// Append 1 resolves, then read 1 receives its page, then Local Activity 1 resolves.
    ReadFirst,
    /// Append 2 resolves, then read 1, Local Activity 1 and append 1. Reads and appends count their
    /// seqs apart, so read 1 and append 1 each keep their own place.
    ReadAndAppendWithOneSeq,
    /// Append 1 resolves, then the read time ends the call of read 1, which is waiting for a
    /// Record, then Local Activity 1 resolves.
    CutReadFirst,
    /// As `CutReadFirst`, with Local Activity 1 resolving before the read time ends.
    CutReadLast,
    /// Append 1 resolves, then read 1 receives its page, append 2 resolves, and the read time ends
    /// the call of read 2.
    PageAppendAndCut,
}

// Local Activity and Stream results that arrive while an activation is outstanding go to the next
// activation in arrival order. The commands of the outstanding activation are applied first, so a
// cancelled Local Activity resolves before them. A read result is the answer of the read's Store
// call, also when the read time ends the call, so it keeps its place in that order too. Each marker
// records the position of its result, so a replay delivers the same activations. Replaying appends
// needs no Store.
#[rstest::rstest]
#[case::interleave(LocalResults::Interleave)]
#[case::cancel_running(LocalResults::CancelRunning)]
#[case::cancel_queued(LocalResults::CancelQueued)]
#[case::read_first(LocalResults::ReadFirst)]
#[case::read_and_append_with_one_seq(LocalResults::ReadAndAppendWithOneSeq)]
#[case::cut_read_first(LocalResults::CutReadFirst)]
#[case::cut_read_last(LocalResults::CutReadLast)]
#[case::page_append_and_cut(LocalResults::PageAppendAndCut)]
#[tokio::test]
async fn local_activity_and_append_results_keep_their_order(#[case] results: LocalResults) {
    let (store, runtimes) = store().await;
    for id in ["t", "u", "w"] {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(&create, id).await.unwrap();
    }
    let cut = matches!(
        results,
        LocalResults::CutReadFirst | LocalResults::CutReadLast | LocalResults::PageAppendAndCut
    );
    let has_reads = cut
        || matches!(
            results,
            LocalResults::ReadFirst | LocalResults::ReadAndAppendWithOneSeq
        );
    // Stream `s` has one Record for read 1, and `w` stays empty.
    if matches!(
        results,
        LocalResults::ReadFirst
            | LocalResults::ReadAndAppendWithOneSeq
            | LocalResults::PageAppendAndCut
    ) {
        reads::fill(&store, 1).await;
    }
    let held: &[&str] = match results {
        LocalResults::Interleave | LocalResults::CancelRunning | LocalResults::CancelQueued => {
            &["t", "u"]
        }
        LocalResults::ReadFirst => &[],
        LocalResults::ReadAndAppendWithOneSeq => &["t"],
        LocalResults::CutReadFirst | LocalResults::CutReadLast => &["w"],
        LocalResults::PageAppendAndCut => &["s", "t", "w"],
    };
    for id in held {
        store.hold_stream(id);
    }
    // A read of a Record answers at once, so the gate keeps it until the activation of the first
    // append result is outstanding.
    store.gate_reads(has_reads && !cut);
    let runtimes = if cut {
        runtimes.with_read_time(Duration::from_millis(500)).unwrap()
    } else {
        runtimes
    };
    let replay_runtimes = has_reads.then(|| runtimes.clone());
    let mut starter = CoreWfStarter::new("local_activity_and_append_order");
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
    let read = |seq: u32, id: &str, wait: u64| -> Command {
        ReadStream {
            seq,
            stream: Some(StreamRef {
                id: id.to_string(),
                store: STORE.to_string(),
            }),
            wait: Some(prost_dur!(from_secs(wait))),
            ..Default::default()
        }
        .into()
    };
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let (try_cancel, wait) = (
            ActivityCancellationType::TryCancel,
            ActivityCancellationType::WaitCancellationCompleted,
        );
        let cancel = || RequestCancelLocalActivity { seq: 1 }.into();
        match (&activation.jobs[0].variant, results) {
            (Some(Job::InitializeWorkflow(_)), LocalResults::Interleave) => vec![
                local_activity(1, try_cancel),
                local_activity(2, try_cancel),
                append(1, "s", STORE),
                append(2, "t", STORE),
                append(3, "u", STORE),
            ],
            (Some(Job::InitializeWorkflow(_)), LocalResults::CancelRunning) => {
                vec![
                    local_activity(1, try_cancel),
                    append(1, "t", STORE),
                    append(2, "s", STORE),
                ]
            }
            (Some(Job::InitializeWorkflow(_)), LocalResults::CancelQueued) => {
                vec![append(1, "t", STORE), append(2, "s", STORE)]
            }
            (Some(Job::InitializeWorkflow(_)), LocalResults::ReadFirst) => vec![
                local_activity(1, try_cancel),
                append(1, "u", STORE),
                read(1, "s", 0),
            ],
            (Some(Job::InitializeWorkflow(_)), LocalResults::ReadAndAppendWithOneSeq) => vec![
                local_activity(1, try_cancel),
                append(1, "t", STORE),
                append(2, "u", STORE),
                read(1, "s", 0),
            ],
            (
                Some(Job::InitializeWorkflow(_)),
                LocalResults::CutReadFirst | LocalResults::CutReadLast,
            ) => vec![
                local_activity(1, try_cancel),
                append(1, "u", STORE),
                read(1, "w", 30),
            ],
            (Some(Job::InitializeWorkflow(_)), LocalResults::PageAppendAndCut) => vec![
                append(1, "u", STORE),
                read(1, "s", 60),
                read(2, "w", 60),
                append(2, "t", STORE),
            ],
            _ if activation.jobs.len() > 1 => vec![complete()],
            (_, LocalResults::CancelRunning) => vec![cancel()],
            (_, LocalResults::CancelQueued) => vec![local_activity(1, wait), cancel()],
            _ => vec![],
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
            LocalResults::CancelQueued | LocalResults::PageAppendAndCut => 0,
            _ => 1,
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
        // Store calls run on this test's current-thread runtime. So a Store task sends its result
        // in the same poll that writes the Record or lets its read leave the Store, and the result
        // is on its way to the run before the wait returns.
        let appended = |id: &'static str| {
            store.release_stream(id);
            store.wait_until(move |store| !store.records(id).is_empty())
        };
        // The read time ends the call of the held read, which then leaves the Store.
        let read_time_over = || async {
            store.wait_until(|store| !store.reads().is_empty()).await;
            store.wait_until(|store| store.pending_calls() == 0).await;
        };
        match results {
            LocalResults::Interleave => {
                appended("u").await;
                core.complete_activity_task(done("2")).await.unwrap();
                appended("t").await;
                core.complete_activity_task(done("1")).await.unwrap();
            }
            LocalResults::CancelRunning | LocalResults::CancelQueued => appended("t").await,
            LocalResults::ReadFirst | LocalResults::ReadAndAppendWithOneSeq => {
                store.wait_until(|store| !store.reads().is_empty()).await;
                store.let_go(0..store.requests().len());
                store.wait_until(|store| store.reads_let_go() == 1).await;
                core.complete_activity_task(done("1")).await.unwrap();
                if results == LocalResults::ReadAndAppendWithOneSeq {
                    appended("t").await;
                }
            }
            LocalResults::CutReadFirst => {
                read_time_over().await;
                core.complete_activity_task(done("1")).await.unwrap();
            }
            LocalResults::CutReadLast => {
                core.complete_activity_task(done("1")).await.unwrap();
                read_time_over().await;
            }
            LocalResults::PageAppendAndCut => {
                store.wait_until(|store| store.pending_calls() == 3).await;
                store.release_stream("s");
                store.wait_until(|store| store.pending_calls() == 2).await;
                appended("t").await;
                store.wait_until(|store| store.pending_calls() == 0).await;
            }
        }
        store.gate_reads(false);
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
        let (replayed, evicted) = replay(&history, replay_runtimes, &workflow).await;
        (live, history, replayed, evicted.reason())
    };
    let (live, history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();

    let (activations, appends, reads, locals) = match results {
        LocalResults::Interleave => (
            vec![
                vec!["init"],
                vec!["append 1"],
                vec!["append 3", "local 2", "append 2", "local 1"],
            ],
            vec![vec![(1, 1, 0)], vec![(2, 2, 2), (3, 2, 0)]],
            vec![],
            vec![(2, Some(2), Some(1)), (1, Some(2), Some(3))],
        ),
        LocalResults::CancelRunning | LocalResults::CancelQueued => (
            vec![vec!["init"], vec!["append 2"], vec!["local 1", "append 1"]],
            vec![vec![(2, 1, 0)], vec![(1, 2, 1)]],
            vec![],
            vec![(1, Some(2), Some(0))],
        ),
        LocalResults::ReadFirst => (
            vec![
                vec!["init"],
                vec!["append 1"],
                vec!["read 1 of 1", "local 1"],
            ],
            vec![vec![(1, 1, 0)]],
            vec![vec![(1, 2, 0)]],
            vec![(1, Some(2), Some(1))],
        ),
        LocalResults::ReadAndAppendWithOneSeq => (
            vec![
                vec!["init"],
                vec!["append 2"],
                vec!["read 1 of 1", "local 1", "append 1"],
            ],
            vec![vec![(2, 1, 0)], vec![(1, 2, 2)]],
            vec![vec![(1, 2, 0)]],
            vec![(1, Some(2), Some(1))],
        ),
        LocalResults::CutReadFirst => (
            vec![
                vec!["init"],
                vec!["append 1"],
                vec!["read 1 of 0 cut", "local 1"],
            ],
            vec![vec![(1, 1, 0)]],
            vec![vec![(1, 2, 0)]],
            vec![(1, Some(2), Some(1))],
        ),
        LocalResults::CutReadLast => (
            vec![
                vec!["init"],
                vec!["append 1"],
                vec!["local 1", "read 1 of 0 cut"],
            ],
            vec![vec![(1, 1, 0)]],
            vec![vec![(1, 2, 1)]],
            vec![(1, Some(2), Some(0))],
        ),
        LocalResults::PageAppendAndCut => (
            vec![
                vec!["init"],
                vec!["append 1"],
                vec!["read 1 of 1", "append 2", "read 2 of 0 cut"],
            ],
            vec![vec![(1, 1, 0)], vec![(2, 2, 1)]],
            vec![vec![(1, 2, 0), (2, 2, 2)]],
            vec![],
        ),
    };
    assert_eq!(live, activations);
    // A Stream marker lists its results by seq, each with its activation and position.
    let place = |entry: &StreamAppendResult| {
        (
            entry.seq,
            entry.activation_index,
            entry.activation_sub_index,
        )
    };
    let markers = stream_markers(&history);
    let recorded: Vec<Vec<_>> = markers
        .iter()
        .map(|marker| marker.appends.iter().map(place).collect())
        .collect();
    assert_eq!(recorded, appends);
    let recorded: Vec<Vec<_>> = reads::read_markers(&history)
        .iter()
        .map(|(_, marker)| {
            let entries = marker.reads.iter();
            entries
                .map(|entry| {
                    (
                        entry.seq,
                        entry.activation_index,
                        entry.activation_sub_index,
                    )
                })
                .collect()
        })
        .collect();
    assert_eq!(recorded, reads);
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

// An Update that arrives while no Workflow Task is open gets a task of its own. Its handler's
// append resolves in that task, so the result's marker goes between the Update's acceptance and
// its result. A replay with no Store delivers the same activations.
#[tokio::test]
async fn an_update_handlers_append_replays_as_its_first_run() {
    let (store, runtimes) = store().await;
    let mut starter = CoreWfStarter::new("update_handlers_append");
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
    let offsets = StreamAppendOffsets {
        first_offset: offset.clone(),
        last_offset: offset.clone(),
    };
    assert!(matches!(live[1][..], [Job::DoUpdate(_)]), "{live:?}");
    let result = ResolveStreamAppend {
        seq: 1,
        status: Some(resolve_stream_append::Status::Appended(StreamAppended {
            first_offset: offset.clone(),
            last_offset: offset,
        })),
    };
    assert_eq!(live[2], [Job::ResolveStreamAppend(result)]);
    // The Update's task accepts it, records the result of its append, and completes it.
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
    let entry = StreamAppendResult {
        seq: 1,
        stream_id: "s".to_string(),
        store: STORE.to_string(),
        activation_index: 1,
        activation_sub_index: 0,
        result: Some(stream_append_result::Result::Appended(offsets)),
    };
    let marker = StreamAppendMarkerData {
        appends: vec![entry],
    };
    assert_eq!(stream_markers(&history), [marker]);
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

// While appends run, Workflow Tasks complete at their heartbeat or when lang answers a query. A
// completion with no other event gets an empty Stream marker, so a chunked replay keeps its task
// apart from the next one. Task 1 has the marker of append 3, so it needs none. A replay with no
// Store delivers the same activations.
#[tokio::test]
async fn completions_while_appends_run_replay_as_the_first_run() {
    let (store, runtimes) = store().await;
    for id in ["t", "u"] {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(&create, id).await.unwrap();
        store.hold_stream(id);
    }
    // The long try deadline keeps a held append from counting as an outage at the heartbeat.
    let settings = StreamSettings::builder()
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("completions_while_appends_run");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                vec![
                    append(1, "t", STORE),
                    append(2, "u", STORE),
                    append(3, "s", STORE),
                ]
            }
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
            Some(Job::ResolveStreamAppend(result)) if result.seq == 2 => vec![complete()],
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
                    Some(Job::ResolveStreamAppend(result)) if result.seq == 1 => {
                        store.release_stream("u");
                    }
                    Some(Job::ResolveStreamAppend(result)) if result.seq == 2 => break,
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
            // Core reported task 3 with the answer, so the result of append 1 goes to task 4.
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
        ["append 3"],
        ["signal"],
        ["query"],
        ["append 1"],
        ["append 2"],
    ];
    assert_eq!(live, expected);
    // Each completion is followed by its Stream markers: append 3 in task 1, an empty marker in
    // tasks 2 and 3, and one marker for each result in task 4.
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
    let place = |entry: &StreamAppendResult| (entry.seq, entry.activation_index);
    let markers = stream_markers(&history);
    let recorded: Vec<Vec<_>> = markers
        .iter()
        .map(|marker| marker.appends.iter().map(place).collect())
        .collect();
    assert_eq!(
        recorded,
        [vec![(3, 1)], vec![], vec![], vec![(1, 0)], vec![(2, 1)]]
    );
    // Each append reaches the Store once, with its own request id.
    let ids: HashSet<String> = store.appends().into_iter().map(|(_, id)| id).collect();
    assert_eq!((store.requests().len(), ids.len()), (3, 3));
    // History has no query, so the replay has no query activation.
    let replayed: Vec<_> = replayed.iter().map(summary).collect();
    let without_query: Vec<_> = live.into_iter().filter(|jobs| jobs != &["query"]).collect();
    assert_eq!(replayed, without_query);
    assert_eq!(evicted, EvictionReason::LangRequested);
}

// An append's `seq` is part of its request id, so the Store would take a second append with the
// same `seq` for a resend of the first. A repeated `seq`, an invalid Stream id, or a Store that the
// Worker has no runtime for fails the Workflow Task, and no append of that task reaches the Store.
// The Worker has a runtime only for the Store `mem`.
#[rstest::rstest]
#[case::seq_twice(
    vec![append(1, "s", STORE), append(1, "s", STORE)],
    "seq 1, and it must be greater than 1"
)]
#[case::no_stream_id(vec![append(1, "", STORE)], "Stream append 1 is invalid")]
#[case::no_runtime(vec![append(1, "s", "other")], "no Stream runtime for the Store `other`")]
#[case::no_default_runtime(
    vec![append(1, "s", "")],
    "needs a Stream runtime under the empty name"
)]
#[tokio::test]
async fn an_append_that_is_not_valid_fails_its_workflow_task(
    #[case] commands: Vec<Command>,
    #[case] message: &str,
) {
    let (store, runtimes) = store().await;
    let mut starter = CoreWfStarter::new("append_not_valid");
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

/// How the Store fails while the first Workflow Task is open.
#[derive(Clone, Copy, Debug)]
enum Outage {
    /// Every try returns `StoreUnavailable`.
    Fails,
    /// The Store's tokio task panics, so the call ends with no result.
    Panics,
    /// No try receives an answer before its deadline.
    NeverAnswers,
    /// As `Fails`, on a Worker with no Local Activity manager, which then runs the heartbeat timer
    /// itself.
    FailsWithNoLocalActivityManager,
}

// A Store outage that lasts until the Workflow Task heartbeat fails the task instead of completing
// it, since a forced new task would only add events to History while the Store is down. The server
// retries the task, and the retry writes the append as its own attempt.
#[rstest::rstest]
#[case::fails(Outage::Fails)]
#[case::panics(Outage::Panics)]
#[case::never_answers(Outage::NeverAnswers)]
#[case::fails_with_no_local_activity_manager(Outage::FailsWithNoLocalActivityManager)]
#[tokio::test]
async fn a_store_outage_fails_the_task_at_its_heartbeat(#[case] outage: Outage) {
    let (store, runtimes) = store().await;
    let down = || StreamError::store_unavailable("The Store is down");
    match outage {
        Outage::Fails | Outage::FailsWithNoLocalActivityManager => {
            store.fail(Op::Append, down(), usize::MAX)
        }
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
    let drive = async {
        let (mut tries, mut done) = (None, false);
        while !done {
            let activation = core.poll_workflow_activation().await.unwrap();
            let mut commands = vec![];
            for job in activation
                .jobs
                .iter()
                .filter_map(|job| job.variant.as_ref())
            {
                match job {
                    Job::InitializeWorkflow(_) => commands.push(append(1, "s", STORE)),
                    // Core stopped the calls of the failed attempt before it reported the failure,
                    // so that attempt sends no more tries.
                    Job::RemoveFromCache(_) => {
                        tries = Some(store.requests().len());
                        store.fail(Op::Append, down(), 0);
                        store.release();
                    }
                    Job::ResolveStreamAppend(result) if tries.is_some() => {
                        assert!(matches!(
                            result.status,
                            Some(resolve_stream_append::Status::Appended(_))
                        ));
                        commands.push(complete());
                        done = true;
                    }
                    _ => panic!("unexpected job {job:?}"),
                }
            }
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
        }
        tries.unwrap()
    };
    let tries = tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    let history = starter.get_history().await;
    let call = format!("append of Stream \"s\" on Store \"{STORE}\": stream_store_unavailable");
    let message = match outage {
        Outage::Fails | Outage::FailsWithNoLocalActivityManager => {
            format!("{call}: The Store is down")
        }
        Outage::Panics => "A Stream Store task ended without a result".to_string(),
        Outage::NeverAnswers => format!("{call}: The Store gave no answer in 50ms"),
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

    let requests = store.appends();
    assert_eq!(requests.len(), tries + 1, "{requests:?}");
    let failed = &requests[..tries];
    match outage {
        Outage::Panics => assert_eq!(tries, 1),
        // Each try of the failed attempt resends the same request.
        _ => assert!(tries > 1 && failed.iter().all(|request| *request == failed[0])),
    }
    // The retry of the task writes as the attempt that History gives it, with a new request id.
    let attempt_of = |(append, request_id): &(AppendRecordsRequest, String)| {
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
}

/// What happens to append 1, which takes the only request slot of Store `slow`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum FirstAppend {
    /// The Store holds it until the test releases it.
    Held,
    /// Its first try fails, and it waits to retry.
    Retrying,
    /// The Store holds it, and the test evicts the run.
    Evicted,
}

// Each Store has its own queue for a Stream id and its own request limit, so a slow Store holds up
// only its own calls. Store `slow` has one request slot, Store `fast` has the Worker's two, and
// both have the Streams `s` and `t`.
#[rstest::rstest]
#[case::held(FirstAppend::Held)]
#[case::retrying(FirstAppend::Retrying)]
#[case::evicted(FirstAppend::Evicted)]
#[tokio::test]
async fn stores_keep_their_own_queues_and_request_limits(#[case] first: FirstAppend) {
    let (slow, fast) = (
        Arc::new(MemoryStore::default()),
        Arc::new(MemoryStore::default()),
    );
    for store in [&slow, &fast] {
        for id in ["s", "t"] {
            let create = CreateStreamRequest {
                stream_id: id.to_string(),
                ..Default::default()
            };
            store.create_stream(&create, id).await.unwrap();
        }
    }
    let retrying = first == FirstAppend::Retrying;
    if retrying {
        slow.fail(Op::Append, StreamError::store_unavailable("down"), 1);
        fast.hold_stream("t");
    } else {
        slow.hold(Op::Append);
    }
    let runtime = |store: &Arc<MemoryStore>| {
        Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()))
    };
    // Append 1 waits about 3 seconds to retry, long after append 2 receives its result and long
    // before the heartbeat. No held call times out.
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
    // The heartbeat completes the task while append 4 runs.
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let appends = if retrying { 4 } else { 3 };
    let drive = async {
        let (mut resolved, mut evicted) = (Vec::<u32>::new(), false);
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let mut commands = vec![];
            let mut seqs = vec![];
            for job in activation
                .jobs
                .iter()
                .filter_map(|job| job.variant.as_ref())
            {
                match job {
                    Job::InitializeWorkflow(_) => {
                        commands.push(append(1, "s", "slow"));
                        commands.push(append(2, "t", "slow"));
                        commands.push(append(3, "s", "fast"));
                        if retrying {
                            commands.push(append(4, "t", "fast"));
                        }
                    }
                    Job::ResolveStreamAppend(result) => {
                        assert!(matches!(
                            result.status,
                            Some(resolve_stream_append::Status::Appended(_))
                        ));
                        seqs.push(result.seq);
                    }
                    Job::SignalWorkflow(_) => fast.release_stream("t"),
                    Job::RemoveFromCache(_) if first == FirstAppend::Evicted => resolved.clear(),
                    _ => panic!("unexpected job {job:?}"),
                }
            }
            resolved.extend(&seqs);
            let mut evict = false;
            let mut signal = false;
            match first {
                // Append 2 waits for the slot that append 1 holds, and append 3 to Stream `s` of
                // `fast` doesn't wait for append 1 to Stream `s` of `slow`.
                FirstAppend::Held | FirstAppend::Evicted if seqs.contains(&3) && !evicted => {
                    assert_eq!(slow.requests().len(), 1);
                    if first == FirstAppend::Held {
                        slow.release();
                    } else {
                        evict = true;
                    }
                }
                // Append 1 gave its slot back while it waits to retry. Its outage fails the task
                // only at the heartbeat, so completing this activation fails nothing.
                FirstAppend::Retrying if seqs.contains(&2) => {
                    assert_eq!(slow.requests().len(), 2);
                }
                FirstAppend::Retrying if seqs.contains(&1) => signal = true,
                _ => {}
            }
            let done = resolved.len() == appends;
            if done {
                commands.push(complete());
            }
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if evicted && seqs.contains(&3) {
                // The new run resends appends 1 and 2. The cancelled call of append 1 gave the
                // only slot back, so one of the resends reaches the Store and the other waits for
                // the slot. The count of requests is not checked, because it is higher if Core
                // replaced the run more than once.
                slow.wait_until(|store| store.requests().len() > 1 && store.pending_calls() == 1)
                    .await;
                slow.release();
            }
            if evict {
                evicted = true;
                core.request_workflow_eviction(&run_id);
            }
            if signal {
                // Append 4 keeps the task open, so the Signal comes in the task that the heartbeat
                // starts. The outage of append 1 ended with its call, so the heartbeat completes
                // the task instead of failing it.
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

    let bodies = |store: &MemoryStore, id| -> Vec<Vec<u8>> {
        let records = store.records(id).into_iter();
        records.map(|record| record.body.unwrap().data).collect()
    };
    let body = |seq: u32| vec![seq.to_be_bytes().to_vec()];
    let written = [
        bodies(&slow, "s"),
        bodies(&slow, "t"),
        bodies(&fast, "s"),
        bodies(&fast, "t"),
    ];
    let fourth = if retrying { body(4) } else { vec![] };
    assert_eq!(written, [body(1), body(2), body(3), fourth]);
    if retrying {
        // The retry of append 1 comes after append 2 and resends the same request.
        let requests = slow.appends();
        let ids: Vec<_> = requests
            .iter()
            .map(|(append, _)| append.stream_id.as_str())
            .collect();
        assert_eq!(ids, ["s", "t", "s"]);
        assert_eq!(requests[0], requests[2]);
    }
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
}

// When Workflow code sends its last command, the run keeps the results that Workflow code received
// and drops every append with no result. It cancels the running calls, never starts the queued ones
// or those sent with the last command, and drops the results that the Store sent while the last
// activation was outstanding.
#[tokio::test]
async fn the_last_command_drops_each_append_with_no_result() {
    let ids = [
        "taken",
        "answered",
        "running",
        "later_taken",
        "later_answered",
        "later_running",
        "before_terminal",
        "after_terminal",
    ];
    let store = Arc::new(MemoryStore::default());
    for id in ids {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(&create, id).await.unwrap();
        store.hold_stream(id);
    }
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    // A held call doesn't time out.
    let settings = StreamSettings::builder()
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)])
        .unwrap()
        .with_settings(settings)
        .unwrap();
    let mut starter = CoreWfStarter::new("last_command_drops_appends");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    // Append 4 waits for append 3 to the same Stream.
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![
                append(1, "taken", STORE),
                append(2, "answered", STORE),
                append(3, "running", STORE),
                append(4, "running", STORE),
            ],
            Some(Job::ResolveStreamAppend(result)) if result.seq == 1 => vec![
                append(5, "later_taken", STORE),
                append(6, "later_answered", STORE),
                append(7, "later_running", STORE),
            ],
            Some(Job::ResolveStreamAppend(result)) if result.seq == 5 => vec![
                append(8, "before_terminal", STORE),
                complete(),
                append(9, "after_terminal", STORE),
            ],
            other => panic!("unexpected job {other:?}"),
        }
    };
    let drive = async {
        let mut live = vec![];
        let mut activation = core.poll_workflow_activation().await.unwrap();
        for (requests, taken) in [(3, "taken"), (6, "later_taken")] {
            live.push(append_results(&activation));
            let commands = workflow(&activation);
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            store
                .wait_until(|store| store.requests().len() == requests)
                .await;
            store.release_stream(taken);
            activation = core.poll_workflow_activation().await.unwrap();
        }
        live.push(append_results(&activation));
        // The Store answers appends 2 and 6 while Workflow code holds the activation that sends
        // the last command.
        for id in ["answered", "later_answered"] {
            store.release_stream(id);
            store
                .wait_until(|store| !store.records(id).is_empty())
                .await;
        }
        let commands = workflow(&activation);
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion).await.unwrap();
        // Core cancelled the calls of appends 3 and 7 before it reported the completion. Store
        // calls run on this test's current-thread runtime, which drops the cancelled calls before
        // the call above returns. The eviction after the report would cancel them too, so a later
        // check would pass without the cancel.
        assert_eq!(store.pending_calls(), 0);
        // Core evicts the run once it has reported the completion.
        let evicted = core.poll_workflow_activation().await.unwrap();
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        let completion = WorkflowActivationCompletion::empty(run_id.clone());
        core.complete_workflow_activation(completion).await.unwrap();
        live
    };
    let all = async {
        let live = drive.await;
        let history = starter.get_history().await;
        // A replay Worker with no Stream runtime.
        let replay = HistoryForReplay::new(history.clone(), "fake".to_owned());
        let worker = init_core_replay_preloaded("last_command_drops_appends_replay", [replay]);
        let (mut replayed, mut evicted) = (vec![], None);
        while let Ok(activation) = worker.poll_workflow_activation().await {
            let run_id = activation.run_id.clone();
            if let [job] = &activation.jobs[..]
                && let Some(Job::RemoveFromCache(eviction)) = &job.variant
            {
                evicted = Some(eviction.reason());
                let completion = WorkflowActivationCompletion::empty(run_id);
                let _ = worker.complete_workflow_activation(completion).await;
                break;
            }
            replayed.push(append_results(&activation));
            let completion = WorkflowActivationCompletion::from_cmds(run_id, workflow(&activation));
            worker
                .complete_workflow_activation(completion)
                .await
                .unwrap();
        }
        (live, history, replayed, evicted)
    };
    let (live, history, replayed, evicted) = tokio::time::timeout(Duration::from_secs(60), all)
        .await
        .unwrap();

    // Each append reached the Store at most once, and none of those that the last command found
    // queued or sent with it did.
    let mut called: Vec<_> = store
        .appends()
        .into_iter()
        .map(|(append, _)| append.stream_id)
        .collect();
    called.sort();
    let expected = [
        "answered",
        "later_answered",
        "later_running",
        "later_taken",
        "running",
        "taken",
    ];
    assert_eq!(called, expected);
    let written: Vec<_> = ids
        .into_iter()
        .filter(|id| !store.records(id).is_empty())
        .collect();
    assert_eq!(
        written,
        ["taken", "answered", "later_taken", "later_answered"]
    );

    // The only Workflow Task completion records appends 1 and 5 in the activations that delivered
    // them, before the last command.
    let completed = history
        .events
        .iter()
        .position(|event| event.event_type() == EventType::WorkflowTaskCompleted)
        .unwrap();
    let types: Vec<_> = history.events[completed + 1..]
        .iter()
        .map(|event| event.event_type())
        .collect();
    let marker = EventType::MarkerRecorded;
    assert_eq!(
        types,
        [marker, marker, EventType::WorkflowExecutionCompleted]
    );
    let recorded: Vec<Vec<(u32, u64)>> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::MarkerRecordedEventAttributes(marker)) => {
                let data = &marker.details["data"].payloads[0];
                let data = StreamAppendMarkerData::from_json_payload(data).unwrap();
                let entries = data.appends.iter();
                Some(
                    entries
                        .map(|entry| (entry.seq, entry.activation_index))
                        .collect(),
                )
            }
            _ => None,
        })
        .collect();
    assert_eq!(recorded, [[(1, 1)], [(5, 2)]]);

    // The replay gives the same activations and reaches the end of History.
    assert_eq!(replayed, live);
    assert_eq!(evicted, Some(EvictionReason::LangRequested));
}
