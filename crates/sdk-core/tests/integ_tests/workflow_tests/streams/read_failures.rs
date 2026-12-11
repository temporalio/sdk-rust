//! Workflow Stream reads against a dev server at the limits of a Workflow Task: Store failures that
//! fail the task, the read time, the read budgets, the heartbeat, and a task that never completed.

use super::{HEARTBEAT_TASK_TIMEOUT, STORE, append, complete, count_of, replay, store};
use crate::common::CoreWfStarter;
use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};
use temporalio_client::{UntypedSignal, UntypedWorkflow, WorkflowSignalOptions};
use temporalio_common::{
    data_converters::RawValue,
    protos::{
        constants::{STREAM_APPEND_MARKER_NAME, STREAM_READ_MARKER_NAME},
        coresdk::{
            ActivityTaskCompletion, FromJsonPayloadExt,
            activity_result::ActivityExecutionResult,
            activity_task::activity_task,
            external_data::{StreamReadMarkerData, stream_read_result},
            workflow_activation::{
                WorkflowActivation, remove_from_cache::EvictionReason, resolve_stream_read,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{
                ReadStream, ScheduleLocalActivity, workflow_command::Variant as Command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::{Payload, RetryPolicy},
            enums::v1::{EventType, WorkflowTaskFailedCause},
            history::v1::{History, history_event::Attributes},
        },
    },
};
use temporalio_sdk_core::{
    StreamSettings, prost_dur,
    test_help::stream_store::{MemoryStore, Op},
};
use temporalio_streams::{
    StreamError, StreamStore,
    proto::{
        AppendRecord, AppendRecordsRequest, ClientProducer, CreateStreamRequest, Producer,
        producer::Kind, sdk::StreamRef,
    },
};

/// Appends `count` Records to Stream `s` as a client, each with its index as its body.
async fn fill(store: &MemoryStore, count: usize) {
    let producer = Producer {
        kind: Some(Kind::Client(ClientProducer {
            namespace: "default".to_string(),
            id: "test".to_string(),
        })),
    };
    let records = (0..count)
        .map(|at| AppendRecord {
            body: Some(Payload::from(at.to_be_bytes().to_vec())),
        })
        .collect();
    let fill = AppendRecordsRequest {
        stream_id: "s".to_string(),
        producer: Some(producer),
        records,
    };
    store.append_records(&fill, "").await.unwrap();
}

/// Returns read `seq` of one Record of Stream `id` after `after_offset`, which waits up to `wait`
/// for a Record.
fn read(seq: u32, id: &str, after_offset: &[u8], wait: Duration) -> Command {
    ReadStream {
        seq,
        stream: Some(StreamRef {
            id: id.to_string(),
            store: STORE.to_string(),
        }),
        after_offset: after_offset.to_vec(),
        max_records: 1,
        wait: (!wait.is_zero()).then(|| wait.try_into().unwrap()),
        ..Default::default()
    }
    .into()
}

type TaskEnd = Result<(), (WorkflowTaskFailedCause, String)>;

/// Returns the attempt of each Workflow Task in `history` that ended, with its failure if it
/// failed.
fn task_ends(history: &History) -> Vec<(i32, TaskEnd)> {
    let mut attempt = 0;
    let mut ends = vec![];
    for event in &history.events {
        match &event.attributes {
            Some(Attributes::WorkflowTaskScheduledEventAttributes(task)) => attempt = task.attempt,
            Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => {
                ends.push((attempt, Ok(())))
            }
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => {
                let message = failed.failure.as_ref().unwrap().message.clone();
                ends.push((attempt, Err((failed.cause(), message))));
            }
            _ => {}
        }
    }
    ends
}

/// Returns each read marker in `history` with the event id of the completion that recorded it and
/// the size of the marker's data.
fn read_markers(history: &History) -> Vec<(i64, usize, StreamReadMarkerData)> {
    let markers = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::MarkerRecordedEventAttributes(marker))
                if marker.marker_name == STREAM_READ_MARKER_NAME =>
            {
                Some(marker)
            }
            _ => None,
        });
    markers
        .map(|marker| {
            let data = &marker.details["data"].payloads[0];
            let reads = StreamReadMarkerData::from_json_payload(data).unwrap();
            (
                marker.workflow_task_completed_event_id,
                data.data.len(),
                reads,
            )
        })
        .collect()
}

fn job_names(activation: &WorkflowActivation) -> Vec<String> {
    let jobs = activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref());
    jobs.map(|job| format!("{job:?}").split('(').next().unwrap().to_string())
        .collect()
}

/// How the Store fails the reads of the first Workflow Task.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// Every try of read 1 fails until the read time ends.
    Outage,
    /// The Store answers read 1 and holds every later request. Read 2 has no wait, so when the
    /// read time ends it asks the Store once more, and that call receives no answer in time.
    NoAnswer,
    /// The Store's tokio task panics on read 1, so its call never ends.
    Panic,
}

// A read whose Store call ends in an outage fails the Workflow Task that started the call, and so
// does a read whose Store task died, at the task's heartbeat. Workflow code never receives the
// outage, and the task's commands never reach History. The server retries the task, and its
// retry reads the Stream to its end.
#[rstest::rstest]
#[case::outage(Fault::Outage)]
#[case::no_answer(Fault::NoAnswer)]
#[case::panic(Fault::Panic)]
#[tokio::test]
async fn a_read_outage_fails_its_workflow_task(#[case] fault: Fault) {
    let (store, runtimes) = store().await;
    // Read 1 takes one of two Records, so the Store has more after its page.
    fill(&store, 2).await;
    let down = || StreamError::store_unavailable("The Store is down");
    match fault {
        Fault::Outage => store.fail(Op::Read, down(), usize::MAX),
        Fault::NoAnswer => {
            store.hold(Op::Read);
            store.pass(Op::Read, 1);
        }
        Fault::Panic => store.panic_once(Op::Read),
    }
    let runtimes = runtimes.with_read_time(Duration::from_millis(200)).unwrap();
    let mut starter = CoreWfStarter::new("a_read_outage_fails_its_workflow_task");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let mut commands = vec![];
            for job in activation
                .jobs
                .iter()
                .filter_map(|job| job.variant.as_ref())
            {
                match job {
                    Job::InitializeWorkflow(_) => {
                        commands.push(read(1, "s", &[], Duration::from_secs(60)));
                    }
                    Job::ResolveStreamRead(result) => {
                        let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
                            panic!("{result:?}");
                        };
                        commands.push(match page.records.last() {
                            Some(last) => read(result.seq + 1, "s", &last.offset, Duration::ZERO),
                            None => complete(),
                        });
                    }
                    Job::RemoveFromCache(_) => {
                        store.fail(Op::Read, down(), 0);
                        store.release();
                    }
                    _ => panic!("unexpected job {job:?}"),
                }
            }
            let ends = matches!(commands[..], [Command::CompleteWorkflowExecution(_)]);
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    let read_of_s = format!("read of Stream \"s\" on Store \"{STORE}\": stream_store_unavailable");
    let message = match fault {
        Fault::Outage => format!("{read_of_s}: The Store is down"),
        Fault::NoAnswer => format!("{read_of_s}: The Store gave no answer in 1s"),
        Fault::Panic => "A Stream Store task ended without a result".to_string(),
    };
    let failure = (
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
        format!("StreamStoreUnavailable: {message}"),
    );
    let history = starter.get_history().await;
    assert_eq!(task_ends(&history), [(1, Err(failure)), (2, Ok(()))]);
}

// A read asks the Store to wait for a Record only for a share of the read time it has left, so a
// Store that keeps to that wait answers before the read time ends. Workflow code then receives an
// empty page marked `wait_cut`, and can read again from the same offset.
#[tokio::test]
async fn a_read_waits_on_the_store_only_within_its_read_time() {
    let (store, runtimes) = store().await;
    let read_time = Duration::from_millis(200);
    let runtimes = runtimes.with_read_time(read_time).unwrap();
    let mut starter = CoreWfStarter::new("a_read_waits_on_the_store_only_within_its_read_time");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let respond = |commands: Vec<Command>| {
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion)
    };
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&init), ["InitializeWorkflow"]);
        respond(vec![read(1, "s", &[], Duration::from_secs(60))])
            .await
            .unwrap();
        let cut = core.poll_workflow_activation().await.unwrap();
        let [ref job] = cut.jobs[..] else {
            panic!("{cut:?}");
        };
        let Some(Job::ResolveStreamRead(result)) = &job.variant else {
            panic!("{cut:?}");
        };
        let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
            panic!("{result:?}");
        };
        assert!(page.records.is_empty() && page.wait_cut, "{result:?}");
        respond(vec![complete()]).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(20), drive)
        .await
        .unwrap();
    let waits: Vec<Duration> = store
        .reads()
        .iter()
        .map(|read| read.wait.unwrap().try_into().unwrap())
        .collect();
    let [wait] = waits[..] else {
        panic!("{waits:?}");
    };
    assert!(!wait.is_zero() && wait < read_time, "{wait:?}");
}

// History can end in a Workflow Task that never completed, as it does while Workflow code holds
// the task's activation. The machines treat that task as live, but a replay Worker must still not
// call the Store for its reads and appends. The eviction at the end of the replay could cancel such
// a call before it reaches the Store, so the test also checks that no Stream result reaches
// Workflow code.
#[tokio::test]
async fn a_replay_worker_makes_no_store_call_in_a_task_that_never_completed() {
    let (store, runtimes) = store().await;
    let mut starter = CoreWfStarter::new("a_replay_worker_makes_no_store_call");
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let handle = starter
        .get_core_client()
        .await
        .get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let respond = |commands: Vec<Command>| {
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion)
    };
    let drive = async {
        core.poll_workflow_activation().await.unwrap();
        respond(vec![]).await.unwrap();
        let options = WorkflowSignalOptions::default();
        handle
            .signal(UntypedSignal::new("go"), RawValue::empty(), options)
            .await
            .unwrap();
        let signaled = core.poll_workflow_activation().await.unwrap();
        let history = starter.get_history().await;
        respond(vec![complete()]).await.unwrap();
        (signaled, history)
    };
    let (signaled, history) = tokio::time::timeout(Duration::from_secs(20), drive)
        .await
        .unwrap();
    assert_eq!(job_names(&signaled), ["SignalWorkflow"]);
    let last = history.events.last().map(|event| event.event_type());
    assert_eq!(last, Some(EventType::WorkflowTaskStarted));

    let workflow = |activation: &WorkflowActivation| match activation.jobs[0].variant {
        Some(Job::SignalWorkflow(_)) => {
            vec![read(1, "s", &[], Duration::ZERO), append(1, "s", STORE)]
        }
        _ => vec![],
    };
    let replay = replay(&history, Some(runtimes), workflow);
    let (activations, eviction) = tokio::time::timeout(Duration::from_secs(20), replay)
        .await
        .unwrap();
    let jobs: Vec<Vec<String>> = activations.iter().map(job_names).collect();
    assert_eq!(jobs, [["InitializeWorkflow"], ["SignalWorkflow"]]);
    assert_eq!(
        eviction.reason(),
        EvictionReason::LangRequested,
        "{eviction:?}"
    );
    let requests = store.requests();
    assert!(requests.is_empty(), "{requests:?}");
}

// Read 1 has no wait, and the Store holds its first try past the read time, so the read asks the
// Store once more. That call returns an outage while Workflow code holds an activation. So the
// completion of that activation fails the Workflow Task, and append 2 in that completion never
// reaches the Store. The retry would write it again as a new attempt.
#[tokio::test]
async fn a_completion_that_fails_at_a_read_outage_starts_no_store_call() {
    let (store, runtimes) = store().await;
    for id in ["w", "b", "c"] {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(&create, id).await.unwrap();
    }
    store.hold(Op::Read);
    let runtimes = runtimes.with_read_time(Duration::from_millis(200)).unwrap();
    let mut starter = CoreWfStarter::new("a_completion_that_fails_at_a_read_outage");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let down = || StreamError::store_unavailable("The Store is down");
    let respond = |commands: Vec<Command>| {
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion)
    };
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&init), ["InitializeWorkflow"]);
        respond(vec![
            read(1, "s", &[], Duration::ZERO),
            read(2, "w", &[], Duration::from_secs(60)),
            append(1, "c", STORE),
        ])
        .await
        .unwrap();
        let held = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&held), ["ResolveStreamAppend"]);
        // The third read request is read 1's call after the read time. By then the call of read 2
        // ended.
        store
            .wait_until(|store| store.reads().len() == 3 && store.pending_calls() == 1)
            .await;
        store.fail(Op::Read, down(), usize::MAX);
        store.release();
        // The call hands over its answer in the same poll in which its request leaves the Store,
        // and the run applies local inputs in order. So the outage is ahead of the completion.
        store.wait_until(|store| store.pending_calls() == 0).await;
        respond(vec![append(2, "b", STORE)]).await.unwrap();
        let evicted = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&evicted), ["RemoveFromCache"]);
        store.fail(Op::Read, down(), 0);
        respond(vec![]).await.unwrap();
        let retry = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&retry), ["InitializeWorkflow"]);
        respond(vec![complete()]).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .unwrap();

    let failure = (
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
        format!(
            "StreamStoreUnavailable: read of Stream \"s\" on Store \"{STORE}\": \
             stream_store_unavailable: The Store is down"
        ),
    );
    let history = starter.get_history().await;
    assert_eq!(task_ends(&history), [(1, Err(failure)), (2, Ok(()))]);
    let appended: Vec<String> = store
        .appends()
        .into_iter()
        .map(|(append, _)| append.stream_id)
        .collect();
    assert_eq!(appended, ["c"]);
}

// A Workflow Task delivers at most 256 read results, and a read past that budget starts in the next
// task. Workflow code reads an empty Stream in a loop with no wait and no other work, so after the
// first task's results only the held-back read is unfinished. The completion must still ask for the
// next task, or the read would never run.
#[tokio::test]
async fn a_read_that_the_result_budget_holds_back_runs_in_the_next_task() {
    const BUDGET: u32 = 256;
    let (_, runtimes) = store().await;
    let mut starter = CoreWfStarter::new("a_read_that_the_result_budget_holds_back");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let jobs = activation
            .jobs
            .iter()
            .filter_map(|job| job.variant.as_ref());
        jobs.filter_map(|job| match job {
            Job::InitializeWorkflow(_) => Some(read(1, "s", &[], Duration::ZERO)),
            Job::ResolveStreamRead(result) if result.seq > BUDGET => Some(complete()),
            Job::ResolveStreamRead(result) => Some(read(result.seq + 1, "s", &[], Duration::ZERO)),
            _ => None,
        })
        .collect()
    };
    let mut live = vec![];
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            live.push(job_names(&activation));
            let commands = workflow(&activation);
            let ends = matches!(commands[..], [Command::CompleteWorkflowExecution(_)]);
            let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .unwrap();
    let history = starter.get_history().await;
    let mut tasks: BTreeMap<i64, Vec<u32>> = BTreeMap::new();
    for (completed, _, marker) in read_markers(&history) {
        let seqs = marker.reads.iter().map(|entry| entry.seq);
        tasks.entry(completed).or_default().extend(seqs);
    }
    let tasks: Vec<Vec<u32>> = tasks.into_values().collect();
    assert_eq!(tasks, [(1..=BUDGET).collect(), vec![BUDGET + 1]]);

    let (replayed, _) = replay(&history, Some(runtimes), workflow).await;
    let replayed: Vec<Vec<String>> = replayed.iter().map(job_names).collect();
    assert_eq!(replayed, live);
}

// A read marker holds at most 1 MiB of results, half the server's limit on a marker's details.
// The results of one activation that don't fit wait for the next activation. Here the Store fails
// each read with a long message, and all the failures arrive while Workflow code holds an
// activation, so they wait for the same activation.
#[tokio::test]
async fn read_results_past_the_marker_bound_wait_for_the_next_activation() {
    const READS: usize = 120;
    let (store, runtimes) = store().await;
    let create = CreateStreamRequest {
        stream_id: "a".to_string(),
        ..Default::default()
    };
    store.create_stream(&create, "a").await.unwrap();
    store.hold(Op::Read);
    // A read holds its Store slot while the Store holds it, and append 1 needs one too.
    let settings = StreamSettings::builder()
        .max_concurrent_requests(READS + 1)
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("read_results_past_the_marker_bound");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let respond = |commands: Vec<Command>| {
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion)
    };
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&init), ["InitializeWorkflow"]);
        let reads = (1..=READS as u32).map(|seq| read(seq, "s", &[], Duration::ZERO));
        respond(reads.chain([append(1, "a", STORE)]).collect())
            .await
            .unwrap();
        let held = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&held), ["ResolveStreamAppend"]);
        store.wait_until(|store| store.reads().len() == READS).await;
        // JSON writes this control character as six bytes, so each failure takes about 24 KiB of
        // a marker.
        let message = "\u{1}".repeat(4096);
        store.fail(Op::Read, StreamError::invalid_argument(message), usize::MAX);
        store.release();
        store.wait_until(|store| store.pending_calls() == 0).await;
        respond(vec![]).await.unwrap();
        let mut failed = 0;
        while failed < READS {
            let activation = core.poll_workflow_activation().await.unwrap();
            failed += job_names(&activation)
                .iter()
                .filter(|job| *job == "ResolveStreamRead")
                .count();
            let commands = if failed < READS {
                vec![]
            } else {
                vec![complete()]
            };
            respond(commands).await.unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .unwrap();
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowExecutionCompleted), 1);
    let markers = read_markers(&history);
    let sizes: Vec<usize> = markers.iter().map(|(_, size, _)| *size).collect();
    assert!(sizes.len() > 1, "{sizes:?}");
    assert!(sizes.iter().all(|size| *size <= 1024 * 1024), "{sizes:?}");
    let failures = markers
        .iter()
        .flat_map(|(_, _, marker)| &marker.reads)
        .filter(|entry| matches!(entry.result, Some(stream_read_result::Result::Failure(_))))
        .count();
    assert_eq!(failures, READS);
}

/// Local Activity `seq` times out after 90% of [`HEARTBEAT_TASK_TIMEOUT`], between the heartbeat of
/// its Workflow Task and the server's timeout of the task, and isn't retried. Core then sends lang
/// its cancel, the only sign outside the run that the heartbeat fired.
fn heartbeat_witness(seq: u32) -> Command {
    ScheduleLocalActivity {
        seq,
        activity_id: seq.to_string(),
        activity_type: "la".to_string(),
        start_to_close_timeout: Some((HEARTBEAT_TASK_TIMEOUT * 9 / 10).try_into().unwrap()),
        retry_policy: Some(RetryPolicy {
            maximum_attempts: 1,
            ..Default::default()
        }),
        ..Default::default()
    }
    .into()
}

// A Workflow Task that completes at its heartbeat with a read waiting for a Record, and with no
// other event, gets one read marker with no results. Without it, a replay with chunking on would
// merge the task into the next one. With a read time of 1 ns every read starts as a check, so
// read 1 finds the Stream empty and waits for the next task, and Local Activity 1 holds the task
// open to its heartbeat.
#[tokio::test]
async fn a_heartbeat_completion_with_a_waiting_read_has_one_empty_read_marker() {
    let (_, runtimes) = store().await;
    let runtimes = runtimes.with_read_time(Duration::from_nanos(1)).unwrap();
    let mut starter = CoreWfStarter::new("a_heartbeat_completion_with_a_waiting_read");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| match activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![
            heartbeat_witness(1),
            read(1, "s", &[], Duration::from_secs(60)),
        ],
        _ => vec![complete()],
    };
    let respond = |commands: Vec<Command>| {
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion)
    };
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        respond(workflow(&init)).await.unwrap();
        let witness = async {
            let start = core.poll_activity_task().await.unwrap();
            assert!(matches!(
                start.variant,
                Some(activity_task::Variant::Start(_))
            ));
            let cancel = core.poll_activity_task().await.unwrap();
            assert!(matches!(
                cancel.variant,
                Some(activity_task::Variant::Cancel(_))
            ));
            let cancelled = ActivityTaskCompletion {
                task_token: cancel.task_token,
                result: Some(ActivityExecutionResult::cancel_from_details(None)),
            };
            core.complete_activity_task(cancelled).await.unwrap();
        };
        // Core completes a task at its heartbeat on its own, while lang polls for an activation.
        let (resolved, ()) = tokio::join!(core.poll_workflow_activation(), witness);
        let resolved = resolved.unwrap();
        respond(workflow(&resolved)).await.unwrap();
        [job_names(&init), job_names(&resolved)]
    };
    let live = tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .unwrap();
    assert_eq!(live, [["InitializeWorkflow"], ["ResolveActivity"]]);
    let history = starter.get_history().await;
    let first = history
        .events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskCompletedEventAttributes(completed)) => {
                Some((event.event_id, completed))
            }
            _ => None,
        });
    let (completed, attributes) = first.expect("A Workflow Task completed");
    // Flag 5 is `DisableWorkflowTaskChunking`, which only some builds of Core adopt.
    let chunking_off = attributes
        .sdk_metadata
        .as_ref()
        .is_some_and(|metadata| metadata.core_used_flags.contains(&5));
    let markers: Vec<(i64, StreamReadMarkerData)> = read_markers(&history)
        .into_iter()
        .map(|(completion, _, marker)| (completion, marker))
        .collect();
    if chunking_off {
        assert_eq!(markers, []);
    } else {
        assert_eq!(markers, [(completed, StreamReadMarkerData::default())]);
    }
    let (replayed, _) = replay(&history, Some(runtimes), workflow).await;
    let replayed: Vec<Vec<String>> = replayed.iter().map(job_names).collect();
    assert_eq!(replayed, live);
}

/// What reaches the run while Workflow code holds an activation across the heartbeat in
/// [`a_read_after_the_heartbeat_waits_for_the_next_task`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum AfterTheHeartbeat {
    /// Workflow code issues read 1 in its completion of the activation.
    ReadIssued,
    /// Append 1's result and then read 1's page arrive while Workflow code holds the activation.
    PageArrived,
}

// Once the heartbeat fires, no read starts or delivers its result until the next Workflow Task,
// so a read doesn't hold up the completion. Workflow code holds the activation of Local Activity 1
// across the heartbeat. A read that it issues in its completion starts only in the next task,
// which the completion asks for. A page that arrived while it held the activation waits for the
// next task too, while an append result is delivered at once. The page arrived before anything of
// the next task, so it goes first there.
#[rstest::rstest]
#[case::read_issued(AfterTheHeartbeat::ReadIssued)]
#[case::page_arrived(AfterTheHeartbeat::PageArrived)]
#[tokio::test]
async fn a_read_after_the_heartbeat_waits_for_the_next_task(#[case] after: AfterTheHeartbeat) {
    let (store, runtimes) = store().await;
    fill(&store, 1).await;
    let create = CreateStreamRequest {
        stream_id: "a".to_string(),
        ..Default::default()
    };
    store.create_stream(&create, "a").await.unwrap();
    store.hold_stream("s");
    store.hold_stream("a");
    let mut starter = CoreWfStarter::new("a_read_after_the_heartbeat");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let respond = |commands: Vec<Command>| {
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion)
    };
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&init), ["InitializeWorkflow"]);
        let local = ScheduleLocalActivity {
            seq: 1,
            activity_id: "1".to_string(),
            activity_type: "la".to_string(),
            start_to_close_timeout: Some(prost_dur!(from_secs(60))),
            ..Default::default()
        };
        let mut commands = vec![local.into(), heartbeat_witness(2)];
        if after == AfterTheHeartbeat::PageArrived {
            commands.extend([append(1, "a", STORE), read(1, "s", &[], Duration::ZERO)]);
        }
        respond(commands).await.unwrap();
        let mut tokens = HashMap::new();
        for _ in 0..2 {
            let task = core.poll_activity_task().await.unwrap();
            let Some(activity_task::Variant::Start(start)) = &task.variant else {
                panic!("{task:?}");
            };
            tokens.insert(start.activity_id.clone(), task.task_token);
        }
        let done = ActivityTaskCompletion {
            task_token: tokens["1"].clone(),
            result: Some(ActivityExecutionResult::ok(vec![1].into())),
        };
        core.complete_activity_task(done).await.unwrap();
        let held = core.poll_workflow_activation().await.unwrap();
        assert_eq!(job_names(&held), ["ResolveActivity"]);
        if after == AfterTheHeartbeat::PageArrived {
            // Store calls run on this test's runtime, so each call hands over its answer in the
            // poll in which it leaves the Store. The page then comes after the append result.
            store.release_stream("a");
            store.wait_until(|store| store.pending_calls() == 1).await;
            store.release_stream("s");
            store.wait_until(|store| store.pending_calls() == 0).await;
        }
        let cancel = core.poll_activity_task().await.unwrap();
        assert_eq!(cancel.task_token, tokens["2"]);
        assert!(matches!(
            cancel.variant,
            Some(activity_task::Variant::Cancel(_))
        ));
        let cancelled = ActivityTaskCompletion {
            task_token: cancel.task_token,
            result: Some(ActivityExecutionResult::cancel_from_details(None)),
        };
        core.complete_activity_task(cancelled).await.unwrap();
        if after == AfterTheHeartbeat::ReadIssued {
            store.release_stream("s");
            respond(vec![read(1, "s", &[], Duration::ZERO)])
                .await
                .unwrap();
        } else {
            respond(vec![]).await.unwrap();
        }
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let read = job_names(&activation).contains(&"ResolveStreamRead".to_string());
            respond(if read { vec![complete()] } else { vec![] })
                .await
                .unwrap();
            if read {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .unwrap();
    let history = starter.get_history().await;
    let completions: Vec<i64> = history
        .events
        .iter()
        .filter(|event| event.event_type() == EventType::WorkflowTaskCompleted)
        .map(|event| event.event_id)
        .collect();
    let markers: Vec<(&str, i64)> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::MarkerRecordedEventAttributes(marker)) => {
                let name = match marker.marker_name.as_str() {
                    STREAM_APPEND_MARKER_NAME => "append",
                    STREAM_READ_MARKER_NAME => "read",
                    _ => return None,
                };
                Some((name, marker.workflow_task_completed_event_id))
            }
            _ => None,
        })
        .collect();
    let [first, second] = completions[..] else {
        panic!("The Workflow didn't take two Workflow Tasks: {markers:?}");
    };
    match after {
        AfterTheHeartbeat::ReadIssued => assert_eq!(markers, [("read", second)]),
        AfterTheHeartbeat::PageArrived => {
            assert_eq!(markers, [("append", first), ("read", second)]);
            let (_, _, read) = &read_markers(&history)[0];
            assert_eq!(read.reads[0].activation_sub_index, 0);
        }
    }
}
