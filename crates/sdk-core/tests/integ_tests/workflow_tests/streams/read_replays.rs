//! Workflow Stream reads that a replay delivers from History, against a dev server. History holds
//! no Records, so a replay reads them from the Store again.

use super::{STORE, append, complete, replay, store};
use crate::common::CoreWfStarter;
use prost::Message;
use std::{collections::HashSet, sync::Arc, time::Duration};
use temporalio_client::{
    UntypedQuery, UntypedSignal, UntypedWorkflow, WorkflowQueryOptions, WorkflowSignalOptions,
    WorkflowTerminateOptions,
};
use temporalio_common::{
    data_converters::RawValue,
    protos::{
        constants::STREAM_READ_MARKER_NAME,
        coresdk::{
            FromJsonPayloadExt,
            external_data::StreamReadMarkerData,
            workflow_activation::{
                WorkflowActivation, remove_from_cache::EvictionReason, resolve_stream_read,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{ReadStream, StartTimer, workflow_command::Variant as Command},
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::Payload,
            enums::v1::{EventType, WorkflowTaskFailedCause},
            failure::v1::failure::FailureInfo,
            history::v1::{History, history_event::Attributes},
        },
    },
};
use temporalio_sdk_core::{
    StreamRuntimes, StreamSettings, Worker, WorkflowErrorType, prost_dur,
    test_help::{
        WorkerExt,
        stream_store::{MemoryStore, Op},
    },
};
use temporalio_streams::{
    StreamError, StreamRuntime, StreamStore,
    proto::{
        AppendRecord, AppendRecordsRequest, ClientProducer, CreateStreamRequest, Producer,
        producer::Kind, sdk::StreamRef,
    },
    record::{StoreLimits, field_len},
};

/// Creates Stream `id` and appends `count` Records to it as a client, each with a body of `size`
/// bytes that all hold its index.
async fn fill(store: &MemoryStore, id: &str, count: usize, size: usize) {
    let create = CreateStreamRequest {
        stream_id: id.to_string(),
        ..Default::default()
    };
    store.create_stream(&create, id).await.unwrap();
    let producer = Producer {
        kind: Some(Kind::Client(ClientProducer {
            namespace: "default".to_string(),
            id: "test".to_string(),
        })),
    };
    let records = (0..count)
        .map(|at| AppendRecord {
            body: Some(Payload::from(vec![at as u8; size])),
        })
        .collect();
    let fill = AppendRecordsRequest {
        stream_id: id.to_string(),
        producer: Some(producer),
        records,
    };
    store.append_records(&fill, "").await.unwrap();
}

/// Returns the read of one Record of Stream `id` in the Store `store` after `after_offset`, with
/// no wait.
fn read(seq: u32, id: &str, store: &str, after_offset: &[u8]) -> ReadStream {
    ReadStream {
        seq,
        stream: Some(StreamRef {
            id: id.to_string(),
            store: store.to_string(),
        }),
        after_offset: after_offset.to_vec(),
        max_records: 1,
        ..Default::default()
    }
}

/// Returns each job of `activation` as text, with a page's Record count.
fn jobs_of(activation: &WorkflowActivation) -> Vec<String> {
    activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref())
        .map(|job| match job {
            Job::ResolveStreamRead(read) => match &read.status {
                Some(resolve_stream_read::Status::Page(page)) => {
                    format!("read {} of {}", read.seq, page.records.len())
                }
                _ => format!("read {} failed", read.seq),
            },
            other => format!("{other:?}")
                .split(['(', ' '])
                .next()
                .unwrap()
                .to_string(),
        })
        .collect()
}

/// Returns the data of each read marker in `history`, in event order.
fn read_markers(history: &History) -> Vec<StreamReadMarkerData> {
    history
        .events
        .iter()
        .filter_map(|event| match event.attributes.as_ref()? {
            Attributes::MarkerRecordedEventAttributes(marker)
                if marker.marker_name == STREAM_READ_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                Some(StreamReadMarkerData::from_json_payload(data).unwrap())
            }
            _ => None,
        })
        .collect()
}

/// Completes each activation of `core` with the commands of `workflow` until they complete the
/// Workflow, and returns the activations.
async fn run_to_completion(
    core: &Worker,
    workflow: impl Fn(&WorkflowActivation) -> Vec<Command>,
) -> Vec<WorkflowActivation> {
    let mut activations = vec![];
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let commands = workflow(&activation);
            let ends = commands
                .iter()
                .any(|command| matches!(command, Command::CompleteWorkflowExecution(_)));
            let run_id = activation.run_id.clone();
            activations.push(activation);
            let completion = WorkflowActivationCompletion::from_cmds(run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The Workflow didn't complete");
    activations
}

/// Completes each activation of `core` with the commands of `workflow` until a run leaves the
/// cache, and returns the jobs of each activation, with the eviction's reason. With `evict_after`,
/// evicts the run once that many activations are complete.
async fn run_until_evicted(
    core: &Worker,
    workflow: impl Fn(&WorkflowActivation) -> Vec<Command>,
    evict_after: Option<usize>,
) -> (Vec<Vec<String>>, EvictionReason) {
    let mut jobs = vec![];
    loop {
        let activation = core.poll_workflow_activation().await.unwrap();
        let run_id = activation.run_id.clone();
        if let Some(Job::RemoveFromCache(eviction)) = &activation.jobs[0].variant {
            let completion = WorkflowActivationCompletion::empty(run_id);
            core.complete_workflow_activation(completion).await.unwrap();
            return (jobs, eviction.reason());
        }
        jobs.push(jobs_of(&activation));
        let completion =
            WorkflowActivationCompletion::from_cmds(run_id.clone(), workflow(&activation));
        core.complete_workflow_activation(completion).await.unwrap();
        if evict_after == Some(jobs.len()) {
            core.request_workflow_eviction(&run_id);
        }
    }
}

/// Replays `history` on a replay Worker with the Stores of `runtimes`, if any, and returns the
/// jobs of each activation, with the reason and message of the eviction that ends the replay.
async fn replay_jobs(
    history: &History,
    runtimes: Option<&StreamRuntimes>,
    workflow: impl Fn(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<Vec<String>>, EvictionReason, String) {
    let replay = replay(history, runtimes.cloned(), workflow);
    let (activations, eviction) = tokio::time::timeout(Duration::from_secs(20), replay)
        .await
        .expect("The replay never ended");
    let jobs = activations.iter().map(jobs_of).collect();
    (jobs, eviction.reason(), eviction.message)
}

// A read command that names a Store the Worker has no runtime for, or has a negative page size, a
// wait out of range or an offset longer than a Store accepts, fails the Workflow Task, and the read
// never reaches the Store. The Worker has a runtime only for the Store `mem`.
#[rstest::rstest]
#[case::no_runtime(read(1, "s", "other", &[]), "no Stream runtime for the Store `other`")]
#[case::no_default_runtime(read(1, "s", "", &[]), "needs a Stream runtime under the empty name")]
#[case::negative_max_records(
    ReadStream { max_records: -1, ..read(1, "s", STORE, &[]) },
    "The `max_records` of the read is -1, which is negative"
)]
#[case::negative_max_bytes(
    ReadStream { max_bytes: -1, ..read(1, "s", STORE, &[]) },
    "The `max_bytes` of the read is -1, which is negative"
)]
#[case::negative_wait(
    ReadStream {
        wait: Some(prost_types::Duration { seconds: -1, nanos: 0 }),
        ..read(1, "s", STORE, &[])
    },
    "The wait of the read has -1 seconds and 0 nanoseconds"
)]
#[case::wait_nanos_out_of_range(
    ReadStream {
        wait: Some(prost_types::Duration { seconds: 0, nanos: 1_000_000_000 }),
        ..read(1, "s", STORE, &[])
    },
    "The wait of the read has 0 seconds and 1000000000 nanoseconds"
)]
#[case::offset_too_long(
    read(1, "s", STORE, &[0; 1025]),
    "The offset has 1025 bytes, more than 1024"
)]
#[tokio::test]
async fn a_read_that_is_not_valid_fails_its_workflow_task(
    #[case] command: ReadStream,
    #[case] message: &str,
) {
    let (store, runtimes) = store().await;
    let mut starter = CoreWfStarter::new("read_not_valid");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let drive = async {
        let mut evicted = false;
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let (commands, done) = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) if !evicted => {
                    (vec![command.clone().into()], false)
                }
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

/// What replayed Workflow code reads differently from the first run.
#[derive(Clone, Copy, Debug)]
enum Change {
    Offset,
    Stream,
    Store,
}

// History records the page of each read, and a replay reads its Records from the Store that the
// marker names. Read 1 starts with a timer, so its page waits for the next Workflow Task, and a
// replay finds read 1's marker after Workflow code issues the read. Read 2's marker is in the task
// that issues it, so a replay finds the marker first. Workflow code that reads another offset,
// Stream or Store than History has fails the replay as nondeterministic, in either order. Both
// reads have no Store name, so they read from the runtime under the empty name.
#[tokio::test]
async fn a_replay_delivers_each_recorded_page_and_fails_a_changed_read() {
    let store = Arc::new(MemoryStore::default());
    fill(&store, "s", 2, 1).await;
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    let runtimes = StreamRuntimes::new([(String::new(), runtime)]).unwrap();
    let mut starter = CoreWfStarter::new("a_replay_delivers_each_recorded_page");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let records = store.records("s");
    let reads = |changed: Option<(u32, Change)>| {
        let other_offset = records[1].offset.clone();
        move |activation: &WorkflowActivation| -> Vec<Command> {
            let read = |seq: u32, after_offset: &[u8]| -> Command {
                let mut read = read(seq, "s", "", after_offset);
                match changed {
                    Some((at, Change::Offset)) if at == seq => {
                        read.after_offset.clone_from(&other_offset);
                    }
                    Some((at, Change::Stream)) if at == seq => {
                        read.stream.as_mut().unwrap().id = "t".to_string();
                    }
                    Some((at, Change::Store)) if at == seq => {
                        read.stream.as_mut().unwrap().store = STORE.to_string();
                    }
                    _ => {}
                }
                read.into()
            };
            match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) => {
                    let timer = StartTimer {
                        seq: 1,
                        start_to_fire_timeout: Some(prost_dur!(from_secs(3600))),
                    };
                    vec![read(1, &[]), timer.into()]
                }
                Some(Job::ResolveStreamRead(result)) if result.seq == 1 => {
                    let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
                        panic!("{result:?}");
                    };
                    vec![read(2, &page.records[0].offset)]
                }
                Some(Job::ResolveStreamRead(_)) => vec![complete()],
                other => panic!("unexpected job {other:?}"),
            }
        }
    };
    let live = run_to_completion(&core, reads(None)).await;

    let pages: Vec<_> = live
        .iter()
        .flat_map(|activation| &activation.jobs)
        .filter_map(|job| match &job.variant {
            Some(Job::ResolveStreamRead(result)) => match &result.status {
                Some(resolve_stream_read::Status::Page(page)) => Some(page.records.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(pages, [records[..1].to_vec(), records[1..].to_vec()]);
    // Task 1 forces task 2, which records both pages.
    let history = starter.get_history().await;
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
        EventType::TimerStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
    let stores: Vec<String> = read_markers(&history)
        .into_iter()
        .flat_map(|marker| marker.reads)
        .map(|entry| entry.store)
        .collect();
    assert_eq!(stores, ["", ""]);

    let live: Vec<_> = live.iter().map(jobs_of).collect();
    let (replayed, reason, message) = replay_jobs(&history, Some(&runtimes), reads(None)).await;
    assert_eq!(
        (replayed, reason),
        (live, EvictionReason::LangRequested),
        "{message}"
    );
    let mut changed = vec![];
    for seq in [1, 2] {
        for change in [Change::Offset, Change::Stream, Change::Store] {
            let workflow = reads(Some((seq, change)));
            let (_, reason, _) = replay_jobs(&history, Some(&runtimes), workflow).await;
            changed.push((seq, change, reason));
        }
    }
    let nondeterministic =
        |(_, _, reason): &(u32, Change, EvictionReason)| *reason == EvictionReason::Nondeterminism;
    assert!(changed.iter().all(nondeterministic), "{changed:?}");
}

// The Store call of read 1 failed, so its marker holds the failure and no Records. A replay Worker
// with no Stream runtime delivers the failure from History.
#[tokio::test]
async fn a_failed_read_replays_on_a_worker_with_no_stream_runtime() {
    let (store, runtimes) = store().await;
    let mut starter = CoreWfStarter::new("a_failed_read_replays");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    // Nobody created Stream `missing`.
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, "missing", STORE, &[]).into()],
            _ => vec![complete()],
        }
    };
    let live: Vec<_> = run_to_completion(&core, workflow)
        .await
        .iter()
        .map(jobs_of)
        .collect();
    assert_eq!(live, [vec!["InitializeWorkflow"], vec!["read 1 failed"]]);
    assert_eq!(store.reads().len(), 1);

    let history = starter.get_history().await;
    let (replayed, reason, message) = replay_jobs(&history, None, workflow).await;
    assert_eq!(
        (replayed, reason),
        (live, EvictionReason::LangRequested),
        "{message}"
    );
}

// The Worker fails the Workflow for nondeterminism. Replayed Workflow code completes the Workflow
// and no longer sends append 1, so Core finds the append's Stream marker with no call, and the
// Workflow fails with Core's error instead of completing.
#[tokio::test]
async fn a_stream_marker_with_no_call_fails_the_workflow() {
    let (store, runtimes) = store().await;
    let mut starter = CoreWfStarter::new("a_stream_marker_with_no_call");
    starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = runtimes.clone();
        config.workflow_failure_errors = HashSet::from([WorkflowErrorType::Nondeterminism]);
    });
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let appends = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
        _ => vec![],
    };
    let run = async {
        let (live, _) = run_until_evicted(&core, appends, Some(2)).await;
        // The Signal starts a Workflow Task for a run that isn't cached, so it replays.
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
            .await
            .unwrap();
        let replay = run_until_evicted(&core, |_| vec![complete()], None).await;
        (live, replay)
    };
    let (live, replay) = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("The replay never ended");
    assert_eq!(
        live,
        [vec!["InitializeWorkflow"], vec!["ResolveStreamAppend"]]
    );
    assert_eq!(
        replay,
        (
            vec![vec!["InitializeWorkflow".to_string()]],
            EvictionReason::Nondeterminism
        )
    );

    let history = starter.get_history().await;
    let last = history.events.last().unwrap();
    let Some(Attributes::WorkflowExecutionFailedEventAttributes(failed)) = &last.attributes else {
        panic!("{history:?}");
    };
    let message = &failed.failure.as_ref().unwrap().message;
    assert!(message.contains("Nondeterminism"), "{message}");
    let failures = history
        .events
        .iter()
        .filter(|event| event.event_type() == EventType::WorkflowTaskFailed)
        .count();
    assert_eq!(failures, 0);
    assert_eq!(store.records("s").len(), 1);
}

/// Why a replay can't read the Records of the read marker in History.
#[derive(Clone, Copy, Debug, PartialEq)]
enum NoRecords {
    /// The Stream is gone.
    Gone,
    /// The Stream is gone, and the Worker fails the Workflow only for nondeterminism.
    GoneWithTheNondeterminismOptIn,
    /// The Stream is gone, and the replay is for a query.
    GoneForAQuery,
    /// The Store is unavailable.
    StoreDown,
    /// The Workflow Task goes to another Worker, which has no runtime for the Store.
    NoRuntime,
}

// A replay reads each read marker's Records from the Store again. Missing Records fail the
// Workflow on a Workflow Task's first attempt if the Worker opts in with
// `WorkflowErrorType::StreamReplay`. An unavailable Store, or a Worker with no runtime for it,
// fails only the task, since another Worker may still read the Records. A query gets the failure
// as its answer.
#[rstest::rstest]
#[case::gone(NoRecords::Gone)]
#[case::gone_with_the_nondeterminism_opt_in(NoRecords::GoneWithTheNondeterminismOptIn)]
#[case::gone_for_a_query(NoRecords::GoneForAQuery)]
#[case::store_down(NoRecords::StoreDown)]
#[case::no_runtime(NoRecords::NoRuntime)]
#[tokio::test]
async fn a_replay_with_no_records_fails_by_the_replay_rule(#[case] no_records: NoRecords) {
    let (store, runtimes) = store().await;
    fill(&store, "s", 3, 1).await;
    let opt_in = HashSet::from([match no_records {
        NoRecords::GoneWithTheNondeterminismOptIn => WorkflowErrorType::Nondeterminism,
        _ => WorkflowErrorType::StreamReplay,
    }]);
    // A replay gives up on an unavailable Store 3 seconds after its first failed try.
    let settings = StreamSettings::builder()
        .retry_initial_interval(Duration::from_millis(10))
        .retry_max_interval(Duration::from_millis(20))
        .try_deadline(Duration::from_millis(50))
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("a_replay_with_no_records");
    let of_worker = opt_in.clone();
    starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = runtimes.clone();
        config.workflow_failure_errors = of_worker.clone();
    });
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    // Workflow code reads the 3 Records of `s` in one page, and then waits.
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                vec![
                    ReadStream {
                        max_records: 3,
                        ..read(1, "s", STORE, &[])
                    }
                    .into(),
                ]
            }
            _ => vec![],
        }
    };
    let run = async {
        let (live, _) = run_until_evicted(&core, workflow, Some(2)).await;
        let before = starter.get_history().await;
        match no_records {
            NoRecords::StoreDown => {
                let down = StreamError::store_unavailable("The Store is down");
                store.fail(Op::Read, down, usize::MAX);
            }
            NoRecords::NoRuntime => {}
            _ => store.forget("s"),
        }
        let worker = if no_records == NoRecords::NoRuntime {
            // Once the first Worker shuts down, the server sends the next task to the second.
            core.drain_pollers_and_shutdown_ref().await;
            let other = Arc::new(MemoryStore::default());
            let runtime = Arc::new(StreamRuntime::new(other, StoreLimits::default()));
            let runtimes = StreamRuntimes::new([("other".to_string(), runtime)]).unwrap();
            let mut second = starter.clone_no_worker();
            second.set_core_cfg_mutator(move |config| {
                config.stream_runtimes = runtimes.clone();
                config.workflow_failure_errors = opt_in.clone();
            });
            second.get_core_worker().await
        } else {
            core.clone()
        };
        let replay = run_until_evicted(&worker, workflow, None);
        let (replayed, answer) = if no_records == NoRecords::GoneForAQuery {
            // No Workflow Task is open, so the server sends the query on its own.
            let query = UntypedQuery::<UntypedWorkflow>::new("q");
            let query = handle.query(query, RawValue::empty(), WorkflowQueryOptions::default());
            let ((replayed, _), answer) = tokio::join!(replay, query);
            (replayed, Some(answer))
        } else {
            let options = WorkflowSignalOptions::default();
            handle
                .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                .await
                .unwrap();
            (replay.await.0, None)
        };
        (live, before, replayed, answer)
    };
    let (live, before, replayed, answer) = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("The replay never ended");
    assert_eq!(live, [vec!["InitializeWorkflow"], vec!["read 1 of 3"]]);
    // The replay fails when Workflow code issues read 1.
    assert_eq!(replayed, [vec!["InitializeWorkflow"]]);

    let history = starter.get_history().await;
    let reason = match no_records {
        NoRecords::StoreDown => "The Store is unavailable",
        NoRecords::NoRuntime => "This Worker has no Stream runtime",
        _ => "The Store doesn't have the 3 Records",
    };
    let new_events = &history.events[before.events.len()..];
    match no_records {
        NoRecords::Gone => {
            let [.., last] = new_events else {
                panic!("{history:?}");
            };
            let Some(Attributes::WorkflowExecutionFailedEventAttributes(failed)) = &last.attributes
            else {
                panic!("{history:?}");
            };
            let failure = failed.failure.as_ref().unwrap();
            let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
                panic!("{failure:?}");
            };
            assert_eq!(info.r#type, "StreamReplayError");
            assert!(failure.message.contains(reason), "{failure:?}");
        }
        NoRecords::GoneForAQuery => {
            let answer = format!("{:?}", answer.unwrap().unwrap_err());
            assert!(answer.contains(reason), "{answer}");
            assert_eq!(new_events, []);
        }
        _ => {
            let failures: Vec<_> = new_events
                .iter()
                .filter_map(|event| match &event.attributes {
                    Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed),
                    Some(Attributes::WorkflowExecutionFailedEventAttributes(_)) => {
                        panic!("{history:?}")
                    }
                    _ => None,
                })
                .collect();
            let [failed] = &failures[..] else {
                panic!("{history:?}");
            };
            let message = &failed.failure.as_ref().unwrap().message;
            assert!(message.contains(reason), "{message}");
        }
    }
    if no_records != NoRecords::Gone {
        handle
            .terminate(WorkflowTerminateOptions::default())
            .await
            .unwrap();
    }
}

/// How the Store keeps the replay of Workflow A from reading its first part.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Unanswered {
    /// The Store holds the read.
    Held,
    /// The read blocks its thread.
    BlocksItsThread,
}

// A replay reads its Records in a task of its own, outside the stage that each poll and History
// fetch passes through, which handles one at a time here. So a Store that doesn't answer, or keeps
// its thread, holds up only the Workflow whose replay reads it. Workflow A reads the 3 Records of
// `s` and waits, and the test evicts it, so a Signal makes it replay. Workflow B has no Stream
// call.
#[rstest::rstest]
#[case::held(Unanswered::Held)]
#[case::blocks_its_thread(Unanswered::BlocksItsThread)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_waiting_for_its_store_holds_up_no_other_workflow(#[case] unanswered: Unanswered) {
    let (store, runtimes) = store().await;
    fill(&store, "s", 3, 1).await;
    // A held read must not count as an unanswered try.
    let settings = StreamSettings::builder()
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("a_replay_waiting_for_its_store");
    starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = runtimes.clone();
        config.fetching_concurrency = 1;
    });
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let b = format!("{}_b", starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(init)) if init.workflow_id == b => vec![complete()],
            Some(Job::InitializeWorkflow(_)) => {
                vec![
                    ReadStream {
                        max_records: 3,
                        ..read(1, "s", STORE, &[])
                    }
                    .into(),
                ]
            }
            Some(Job::SignalWorkflow(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let signal = || async {
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
            .await
            .unwrap();
    };
    let complete_b = |activation: WorkflowActivation| {
        let completion =
            WorkflowActivationCompletion::from_cmds(activation.run_id, vec![complete()]);
        core.complete_workflow_activation(completion)
    };
    let run = async {
        run_until_evicted(&core, workflow, Some(2)).await;
        let reads = store.reads().len();
        match unanswered {
            Unanswered::Held => {
                store.hold(Op::Read);
                signal().await;
                store.wait_until(|store| store.reads().len() > reads).await;
                starter.start_wf_with_id(b.clone()).await;
                let init = core.poll_workflow_activation().await.unwrap();
                let Some(Job::InitializeWorkflow(started)) = &init.jobs[0].variant else {
                    panic!("{init:?}");
                };
                assert_eq!(started.workflow_id, b);
                assert_eq!(store.pending_calls(), 1);
                complete_b(init).await.unwrap();
                store.release();
            }
            Unanswered::BlocksItsThread => {
                starter.start_wf_with_id(b.clone()).await;
                let init = core.poll_workflow_activation().await.unwrap();
                store.block_reads();
                signal().await;
                store.wait_until(|store| store.blocked_reads() == 1).await;
                let completed =
                    tokio::time::timeout(Duration::from_secs(10), complete_b(init)).await;
                store.unblock();
                completed
                    .expect("The completion waited for the Store")
                    .unwrap();
            }
        }
        // B leaves the cache once it completes, and A replays to the Signal.
        let mut replayed = vec![];
        while replayed.last() != Some(&vec!["SignalWorkflow".to_string()]) {
            replayed.extend(run_until_evicted(&core, workflow, None).await.0);
        }
        replayed
    };
    let replayed = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("A replay or the Workflow without a Stream call is stuck");
    assert_eq!(
        replayed,
        [
            vec!["InitializeWorkflow"],
            vec!["read 1 of 3"],
            vec!["SignalWorkflow"]
        ]
    );
}

/// What happens while a replay reads the Records of three 7 MiB pages.
#[derive(Clone, Copy, Debug, PartialEq)]
enum LargeReplay {
    /// Nothing, so the replay gives the jobs of the first run.
    Unchanged,
    /// The Store panics on the read of the second part.
    PanicInALaterPart,
    /// The Store panics on the read of the first part, before the run exists.
    PanicInTheFirstPart,
    /// The Store holds the read of the second part.
    LaterPartHeld,
    /// The Stream is gone once the replay has read the first part.
    GoneInALaterPart,
    /// Replayed Workflow code completes its first activation with no command, which Core finds
    /// nondeterministic when it applies the second Workflow Task.
    NondeterminismFoundByCore,
    /// Replayed Workflow code fails its first activation as nondeterministic.
    NondeterminismReportedByLang,
}

// A Workflow Task delivers at most 16 MiB of Records, so of three 7 MiB pages the first task
// delivers two. The third waits, forces the next task and comes first in it. A replay reads
// History's Records in parts of the same budget. The first part holds both markers of the first
// task, which the replay finds together. The replay reads the second part when it applies the
// second task, once Workflow code completes its first activation. A failed or held read of that
// part fails or holds only the replay's task, and Workflow code that fails its first activation
// leaves the part unread. The Records stay in the Store and in this process, and the server sees
// only the markers.
#[rstest::rstest]
#[case::unchanged(LargeReplay::Unchanged)]
#[case::panic_in_a_later_part(LargeReplay::PanicInALaterPart)]
#[case::panic_in_the_first_part(LargeReplay::PanicInTheFirstPart)]
#[case::later_part_held(LargeReplay::LaterPartHeld)]
#[case::gone_in_a_later_part(LargeReplay::GoneInALaterPart)]
#[case::nondeterminism_found_by_core(LargeReplay::NondeterminismFoundByCore)]
#[case::nondeterminism_reported_by_lang(LargeReplay::NondeterminismReportedByLang)]
#[tokio::test]
async fn a_replay_reads_large_records_in_parts(#[case] case: LargeReplay) {
    let store = Arc::new(MemoryStore::default());
    fill(&store, "s", 3, 7 << 20).await;
    let records = store.records("s");
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::UNBOUNDED));
    // A held read must not count as an unanswered try.
    let settings = StreamSettings::builder()
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)])
        .unwrap()
        .with_settings(settings)
        .unwrap();
    let opt_in = match case {
        LargeReplay::NondeterminismFoundByCore | LargeReplay::NondeterminismReportedByLang => {
            HashSet::from([WorkflowErrorType::Nondeterminism])
        }
        LargeReplay::GoneInALaterPart => HashSet::from([WorkflowErrorType::StreamReplay]),
        _ => HashSet::new(),
    };
    let mut starter = CoreWfStarter::new("a_replay_reads_large_records");
    starter.set_core_cfg_mutator(move |config| {
        config.stream_runtimes = runtimes.clone();
        config.workflow_failure_errors = opt_in.clone();
        config.fetching_concurrency = 1;
    });
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let b = format!("{}_b", starter.get_wf_id());
    // Workflow code reads `s` one Record at a time with no wait, and completes on a Signal.
    let last = records[2].offset.clone();
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(init)) if init.workflow_id == b => vec![complete()],
            Some(Job::InitializeWorkflow(_)) => vec![read(1, "s", STORE, &[]).into()],
            Some(Job::ResolveStreamRead(result)) => {
                let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
                    panic!("read {} failed", result.seq);
                };
                let offset = &page.records[0].offset;
                if *offset == last {
                    vec![]
                } else {
                    vec![read(result.seq + 1, "s", STORE, offset).into()]
                }
            }
            Some(Job::SignalWorkflow(_)) => vec![complete()],
            other => panic!("unexpected job {other:?}"),
        }
    };
    let run = async {
        let (live, _) = run_until_evicted(&core, workflow, Some(4)).await;
        let first_run = starter.get_history().await;
        let reads = store.reads().len();
        if case == LargeReplay::PanicInTheFirstPart {
            store.panic_once(Op::Read);
        }
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
            .await
            .unwrap();
        // The jobs of each replay of the run, and the reason each one left the cache.
        let (mut replays, mut evictions) = (vec![vec![]], vec![]);
        let mut first_part = 0;
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let id = activation.run_id.clone();
            if let Some(Job::RemoveFromCache(eviction)) = &activation.jobs[0].variant {
                let completion = WorkflowActivationCompletion::empty(id.clone());
                core.complete_workflow_activation(completion).await.unwrap();
                if id != run_id {
                    continue;
                }
                evictions.push(eviction.reason());
                if eviction.reason() != EvictionReason::PaginationOrHistoryFetch {
                    break;
                }
                replays.push(vec![]);
                continue;
            }
            let jobs = jobs_of(&activation);
            let first = replays.len() == 1;
            let replayed_init = first && jobs == ["InitializeWorkflow"];
            if replayed_init {
                first_part = store.reads().len();
                match case {
                    LargeReplay::PanicInALaterPart => store.panic_once(Op::Read),
                    LargeReplay::LaterPartHeld => store.hold(Op::Read),
                    LargeReplay::GoneInALaterPart => store.forget("s"),
                    _ => {}
                }
            }
            let completion = match case {
                LargeReplay::NondeterminismFoundByCore if replayed_init => {
                    WorkflowActivationCompletion::empty(id)
                }
                LargeReplay::NondeterminismReportedByLang if replayed_init => {
                    let cause = Some(WorkflowTaskFailedCause::NonDeterministicError);
                    WorkflowActivationCompletion::fail(id, Default::default(), cause)
                }
                _ => WorkflowActivationCompletion::from_cmds(id, workflow(&activation)),
            };
            let waits_for_the_second_part = case == LargeReplay::LaterPartHeld && replayed_init;
            replays.last_mut().unwrap().push(jobs);
            if !waits_for_the_second_part {
                core.complete_workflow_activation(completion).await.unwrap();
                continue;
            }
            // Workflow B gets its activation while the Store holds the read of A's second part.
            let mut waiting = Box::pin(core.complete_workflow_activation(completion));
            assert!(futures_util::poll!(&mut waiting).is_pending());
            store
                .wait_until(|store| store.reads().len() > first_part)
                .await;
            starter.start_wf_with_id(b.clone()).await;
            let init = core.poll_workflow_activation().await.unwrap();
            assert_eq!(jobs_of(&init), ["InitializeWorkflow"]);
            assert_eq!(store.pending_calls(), 1);
            let completion = WorkflowActivationCompletion::from_cmds(init.run_id, vec![complete()]);
            core.complete_workflow_activation(completion).await.unwrap();
            store.release();
            waiting.await.unwrap();
        }
        (live, first_run, reads, replays, evictions)
    };
    let (live, first_run, reads, replays, evictions) =
        tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .expect("The replay never ended");

    // Task 1 delivers two pages and forces task 2, whose first activation delivers the third.
    assert_eq!(
        live,
        [
            vec!["InitializeWorkflow"],
            vec!["read 1 of 1"],
            vec!["read 2 of 1"],
            vec!["read 3 of 1"]
        ]
    );
    let types: Vec<EventType> = first_run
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
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
    ];
    assert_eq!(types, expected);
    let places: Vec<Vec<(u32, u64)>> = read_markers(&first_run)
        .iter()
        .map(|marker| {
            let entries = marker.reads.iter();
            entries
                .map(|entry| (entry.seq, entry.activation_index))
                .collect()
        })
        .collect();
    assert_eq!(places, [[(1, 1)], [(2, 2)], [(3, 0)]]);

    let signaled = vec!["SignalWorkflow".to_string()];
    let whole = [live.clone(), vec![signaled]].concat();
    let first_task = live[..3].to_vec();
    let init = vec![vec!["InitializeWorkflow".to_string()]];
    let expected = match case {
        LargeReplay::Unchanged | LargeReplay::PanicInTheFirstPart | LargeReplay::LaterPartHeld => {
            vec![whole]
        }
        LargeReplay::PanicInALaterPart => vec![init, whole],
        LargeReplay::GoneInALaterPart => vec![first_task],
        LargeReplay::NondeterminismFoundByCore | LargeReplay::NondeterminismReportedByLang => {
            vec![init]
        }
    };
    assert_eq!(replays, expected, "{evictions:?}");
    if case == LargeReplay::PanicInALaterPart {
        assert_eq!(evictions[0], EvictionReason::PaginationOrHistoryFetch);
    }
    let history = starter.get_history().await;
    let failures: Vec<&str> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => {
                Some(failed.failure.as_ref().unwrap().message.as_str())
            }
            _ => None,
        })
        .collect();
    let panics = matches!(
        case,
        LargeReplay::PanicInALaterPart | LargeReplay::PanicInTheFirstPart
    );
    match &failures[..] {
        [message] if panics => assert!(message.contains("test Store panic"), "{message}"),
        [] if !panics => {}
        _ => panic!("{failures:?}"),
    }
    let last = &history.events.last().unwrap().attributes;
    match case {
        LargeReplay::GoneInALaterPart => {
            let Some(Attributes::WorkflowExecutionFailedEventAttributes(failed)) = last else {
                panic!("{last:?}");
            };
            let failure_info = &failed.failure.as_ref().unwrap().failure_info;
            let Some(FailureInfo::ApplicationFailureInfo(info)) = failure_info else {
                panic!("{failure_info:?}");
            };
            assert_eq!(info.r#type, "StreamReplayError");
        }
        LargeReplay::NondeterminismFoundByCore | LargeReplay::NondeterminismReportedByLang => {
            let Some(Attributes::WorkflowExecutionFailedEventAttributes(failed)) = last else {
                panic!("{last:?}");
            };
            // Only Core's own error has a message, and Core finds it while it applies the second
            // task, which needs the second part.
            let found_by_core = case == LargeReplay::NondeterminismFoundByCore;
            let message = &failed.failure.as_ref().unwrap().message;
            assert_eq!(!message.is_empty(), found_by_core, "{message}");
            let second_part = store.reads()[reads..]
                .iter()
                .any(|read| read.after_offset == records[1].offset);
            assert_eq!(second_part, found_by_core);
        }
        _ => assert!(
            matches!(
                last,
                Some(Attributes::WorkflowExecutionCompletedEventAttributes(_))
            ),
            "{last:?}"
        ),
    }
}

// A Workflow Task delivers at most 16 MiB of Records. A Record of exactly that size reaches
// Workflow code, and one byte more fails the read with `stream_unsupported`. A replay with the same
// Store delivers the same result.
#[rstest::rstest]
#[tokio::test]
async fn a_read_delivers_a_record_up_to_the_byte_limit_of_a_task(#[values(0, 1)] over: usize) {
    let limit = 16 * 1024 * 1024;
    // The framing of a Record depends on its size, its Producer and its offset, so it's measured
    // on a Record of the limit's size in another Store.
    let sample = MemoryStore::default();
    fill(&sample, "s", 1, limit).await;
    let framing = field_len(sample.records("s")[0].encoded_len()) - limit;
    drop(sample);
    let store = Arc::new(MemoryStore::default());
    fill(&store, "s", 1, limit + over - framing).await;
    let stored = store.records("s");
    assert_eq!(field_len(stored[0].encoded_len()), limit + over);
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::UNBOUNDED));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]).unwrap();
    let mut starter = CoreWfStarter::new("a_read_delivers_a_record_up_to_the_byte_limit");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, "s", STORE, &[]).into()],
            _ => vec![complete()],
        }
    };
    let results = |activations: &[WorkflowActivation]| -> Vec<resolve_stream_read::Status> {
        let jobs = activations.iter().flat_map(|activation| &activation.jobs);
        jobs.filter_map(|job| match &job.variant {
            Some(Job::ResolveStreamRead(result)) => result.status.clone(),
            _ => None,
        })
        .collect()
    };
    let live = results(&run_to_completion(&core, workflow).await);
    match (over, &live[..]) {
        (0, [resolve_stream_read::Status::Page(page)]) => assert!(page.records == stored),
        (1, [resolve_stream_read::Status::Failed(failure)]) => {
            assert!(
                failure
                    .message
                    .contains("16777216-byte Workflow Task limit"),
                "{failure:?}"
            );
            let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
                panic!("{failure:?}");
            };
            assert_eq!(info.r#type, "stream_unsupported");
        }
        _ => panic!("The read must have one result"),
    }

    let history = starter.get_history().await;
    let replay = replay(&history, Some(runtimes), workflow);
    let (replayed, eviction) = tokio::time::timeout(Duration::from_secs(20), replay)
        .await
        .expect("The replay never ended");
    assert!(
        results(&replayed) == live,
        "The replay changed the result: {:?}",
        replayed.iter().map(jobs_of).collect::<Vec<_>>()
    );
    assert_eq!(eviction.reason(), EvictionReason::LangRequested);
}
