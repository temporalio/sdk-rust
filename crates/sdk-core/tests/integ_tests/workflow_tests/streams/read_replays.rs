//! Workflow Stream reads that a replay delivers from History, against a dev server. History holds
//! no Records, so a replay reads them from the Store again.

use super::{STORE, append, complete, replay, store};
use crate::common::CoreWfStarter;
use std::{collections::HashSet, sync::Arc, time::Duration};
use temporalio_client::{UntypedSignal, UntypedWorkflow, WorkflowSignalOptions};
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
            history::v1::{History, history_event::Attributes},
        },
    },
};
use temporalio_sdk_core::{
    StreamRuntimes, Worker, WorkflowErrorType, prost_dur, test_help::stream_store::MemoryStore,
};
use temporalio_streams::{
    StreamRuntime, StreamStore,
    proto::{
        AppendRecord, AppendRecordsRequest, ClientProducer, CreateStreamRequest, Producer,
        producer::Kind, sdk::StreamRef,
    },
    record::StoreLimits,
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
    let run_id = starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let drive = async {
        let mut jobs = vec![];
        let mut replaying = false;
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            jobs.push(jobs_of(&activation));
            let commands = match &activation.jobs[0].variant {
                Some(Job::InitializeWorkflow(_)) if replaying => vec![complete()],
                Some(Job::InitializeWorkflow(_)) => vec![append(1, "s", STORE)],
                _ => vec![],
            };
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            match &activation.jobs[0].variant {
                Some(Job::ResolveStreamAppend(_)) => core.request_workflow_eviction(&run_id),
                // The Signal starts a Workflow Task for a run that isn't cached, so it replays.
                Some(Job::RemoveFromCache(_)) if !replaying => {
                    replaying = true;
                    let options = WorkflowSignalOptions::default();
                    handle
                        .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                        .await
                        .unwrap();
                }
                // Core evicts the run once it has reported the failure.
                Some(Job::RemoveFromCache(_)) => return jobs,
                _ => {}
            }
        }
    };
    let jobs = tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The replay never ended");
    assert_eq!(
        jobs,
        [
            vec!["InitializeWorkflow"],
            vec!["ResolveStreamAppend"],
            vec!["RemoveFromCache"],
            vec!["InitializeWorkflow"],
            vec!["RemoveFromCache"],
        ]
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
