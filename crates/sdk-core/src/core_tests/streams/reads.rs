//! Tests for Workflow Stream reads that need a whole Worker on a mock server, such as completing a
//! Workflow Task while a read is still running, or replaying History.
//!
//! The terms are those of `streams::calls` and `streams::replay`. The read time of a Workflow Task
//! is 250 ms here (see `start`), and its end is the read limit. A check is one Store call with no
//! wait: a read gets one before its task completes, and every read that starts after the read
//! limit is one. A part is what a replay reads from the Store in one go.

use super::*;
use crate::{
    test_help::NAMESPACE,
    worker::{WorkflowErrorType, streams::peeked_read_marker},
};
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::collections::{HashSet, VecDeque};
use temporalio_common::protos::{
    constants::{LOCAL_ACTIVITY_MARKER_NAME, PATCH_MARKER_NAME, STREAM_READ_MARKER_NAME},
    coresdk::{
        ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        common::extract_local_activity_marker_data,
        external_data::{
            StreamReadMarkerData, StreamReadPage, StreamReadResult, stream_read_result,
        },
        workflow_activation::{FireTimer, ResolveStreamRead, StreamPage, resolve_stream_read},
        workflow_commands::{SetPatchMarker, UpsertWorkflowSearchAttributes},
        workflow_completion::workflow_activation_completion::Status,
    },
    temporal::api::{
        common::v1::{RetryPolicy, SearchAttributes},
        failure::v1::failure::FailureInfo,
    },
};
use temporalio_streams::{
    proto::{AppendRecord, AppendRecordsRequest, ClientProducer, ReadRecordsRequest, StreamRecord},
    record::field_len,
};

/// Returns the seq of every result in each Stream marker of `completion`, with its position among
/// the Stream and Local Activity results of its activation.
fn positions(completion: &WorkflowTaskCompletion) -> Vec<Vec<(u32, u32)>> {
    let positions = |marker: &StreamAppendMarkerData| {
        marker
            .appends
            .iter()
            .map(|entry| (entry.seq, entry.activation_sub_index))
            .collect()
    };
    markers(completion).iter().map(positions).collect()
}

/// Returns the seq and result position of each Local Activity marker in `completion`, in order.
fn local_positions(completion: &WorkflowTaskCompletion) -> Vec<(u32, Option<u32>)> {
    completion
        .commands
        .iter()
        .filter_map(|command| match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker))
                if marker.marker_name == LOCAL_ACTIVITY_MARKER_NAME =>
            {
                let data = extract_local_activity_marker_data(&marker.details).unwrap();
                Some((data.seq, data.activation_sub_index))
            }
            _ => None,
        })
        .collect()
}

fn client() -> Option<Producer> {
    Some(Producer {
        kind: Some(ProducerKind::Client(ClientProducer {
            namespace: NAMESPACE.to_string(),
            id: "test".to_string(),
        })),
    })
}

/// Appends `count` Records to the Stream `id` as a client, each with its index in the Stream as its
/// data.
async fn fill(store: &MemoryStore, id: &str, count: usize) {
    let had = store.records(id).len();
    let records = (had..had + count)
        .map(|at| AppendRecord {
            body: Some(Payload {
                data: vec![at as u8],
                ..Default::default()
            }),
        })
        .collect();
    let append = AppendRecordsRequest {
        stream_id: id.to_string(),
        producer: client(),
        records,
    };
    store.append_records(&append, "").await.unwrap();
}

/// Appends a Record whose body has `size` bytes to the Stream `id` as a client.
async fn append_sized(store: &MemoryStore, id: &str, size: usize) {
    let body = Payload {
        data: vec![0; size],
        ..Default::default()
    };
    let append = AppendRecordsRequest {
        stream_id: id.to_string(),
        producer: client(),
        records: vec![AppendRecord { body: Some(body) }],
    };
    store.append_records(&append, "").await.unwrap();
}

/// A read of Stream `id` after `after_offset` that asks the Store to wait up to `wait` for a
/// Record.
fn read(seq: u32, id: &str, after_offset: &[u8], wait: Duration) -> ReadStream {
    ReadStream {
        seq,
        stream: Some(stream(id)),
        after_offset: after_offset.to_vec(),
        wait: Some(wait.try_into().unwrap()),
        ..Default::default()
    }
}

/// Returns the data of each read marker in `completion`, in order.
fn read_markers(completion: &WorkflowTaskCompletion) -> Vec<StreamReadMarkerData> {
    completion
        .commands
        .iter()
        .filter_map(|command| match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker))
                if marker.marker_name == STREAM_READ_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                Some(StreamReadMarkerData::from_json_payload(data).unwrap())
            }
            _ => None,
        })
        .collect()
}

fn jobs_of(activation: &WorkflowActivation) -> Vec<Job> {
    activation
        .jobs
        .iter()
        .map(|job| job.variant.clone().unwrap())
        .collect()
}

/// Returns the results of reads in `activation`.
fn results(activation: &WorkflowActivation) -> impl Iterator<Item = &ResolveStreamRead> {
    activation.jobs.iter().filter_map(|job| match &job.variant {
        Some(Job::ResolveStreamRead(read)) => Some(read),
        _ => None,
    })
}

fn page_of(read: &ResolveStreamRead) -> Option<&StreamPage> {
    match &read.status {
        Some(resolve_stream_read::Status::Page(page)) => Some(page),
        _ => None,
    }
}

/// Returns `read` as a command whose page holds at most `max_records` Records.
fn paged(read: ReadStream, max_records: usize) -> Command {
    ReadStream {
        max_records: max_records as i32,
        ..read
    }
    .into()
}

/// Returns the read of Stream `s` that continues from the page of `read`, with the next seq and no
/// wait, or `None` if the read failed or its page is empty, which is where Workflow code stops.
fn next_read(read: &ResolveStreamRead) -> Option<ReadStream> {
    let last = page_of(read)?.records.last()?;
    Some(self::read(read.seq + 1, "s", &last.offset, Duration::ZERO))
}

/// Returns true if `activation` has the result of a read after which Workflow code stops reading.
fn ends(activation: &WorkflowActivation) -> bool {
    results(activation).any(|read| next_read(read).is_none())
}

/// The Records of each page in `jobs`, in order.
fn records_of(jobs: &[Vec<Job>]) -> Vec<StreamRecord> {
    jobs.iter()
        .flatten()
        .filter_map(|job| match job {
            Job::ResolveStreamRead(read) => page_of(read),
            _ => None,
        })
        .flat_map(|page| page.records.clone())
        .collect()
}

/// Returns the seq of each result in each read marker of `completion`, with its position among
/// the Stream and Local Activity results of its activation.
fn read_positions(completion: &WorkflowTaskCompletion) -> Vec<Vec<(u32, u32)>> {
    let positions = |marker: &StreamReadMarkerData| {
        marker
            .reads
            .iter()
            .map(|entry| (entry.seq, entry.activation_sub_index))
            .collect()
    };
    read_markers(completion).iter().map(positions).collect()
}

// A read result that arrives before a Local Activity result is delivered first, as an append
// result is in `results_interleave_in_the_order_that_they_arrive`. Both arrive while an activation
// is outstanding, so they share the next one. Replay, with chunking on or off, matches.
#[rstest::rstest]
#[case::with_chunking(true)]
#[case::with_no_chunking(false)]
#[tokio::test]
async fn a_read_result_that_arrives_first_goes_first(#[case] chunking: bool) {
    let store = store(&["a", "s"]).await;
    fill(&store, "s", 1).await;
    store.gate_reads(true);
    let mut opts = StartOpts::new(&store);
    opts.chunking_off = !chunking;
    let run = start(history(Duration::from_secs(60)), opts);
    let worker = &run.worker;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![
            local_activity(1),
            append(1, "a"),
            read(1, "s", &[], Duration::ZERO).into(),
        ],
        _ if activation.jobs.len() == 2 => vec![complete()],
        _ => vec![],
    };
    let mut live = vec![];
    let init = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&init));
    let completion = WorkflowActivationCompletion::from_cmds(init.run_id.clone(), workflow(&init));
    worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    let local = worker.poll_activity_task().await.unwrap();
    // The Store answers the append immediately, while the Local Activity and the gated read are
    // still unfinished.
    let first = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&first));
    // Both results must arrive before this activation completes. The run takes inputs in queue
    // order, and the Store answers as soon as the read passes the gate, so the read result is
    // queued first.
    let deadline = Instant::now() + Duration::from_secs(30);
    while store.reads().is_empty() {
        assert!(
            Instant::now() < deadline,
            "The read never reached the Store"
        );
        tokio::task::yield_now().await;
    }
    store.let_go(0..store.requests().len());
    while store.reads_let_go() == 0 {
        assert!(Instant::now() < deadline, "The read never passed the gate");
        tokio::task::yield_now().await;
    }
    let result = ActivityTaskCompletion {
        task_token: local.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    worker.complete_activity_task(result).await.unwrap();
    let completion = WorkflowActivationCompletion::from_cmds(first.run_id.clone(), vec![]);
    worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    live.extend(run.drive(workflow).await);
    run.worker.drain_pollers_and_shutdown_ref().await;
    store.gate_reads(false);

    let live = with_events(&live);
    assert_eq!(live[..2], [vec!["InitializeWorkflow"], vec!["append 1"]]);
    let [read, local] = &live[2][..] else {
        panic!("{live:?}");
    };
    assert!(read.starts_with("read 1 1 "), "{live:?}");
    assert_eq!(local, "local 1");
    let sent = run.sent();
    let indexes: Vec<u64> = read_markers(&sent[0])
        .iter()
        .flat_map(|marker| marker.reads.iter().map(|read| read.activation_index))
        .collect();
    assert_eq!(indexes, [2]);
    assert_eq!(read_positions(&sent[0]), [[(1, 0)]]);
    assert_eq!(local_positions(&sent[0]), [(1, Some(1))]);
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

// The read time cuts a read, and Local Activity 1 finishes, while the same activation is
// outstanding. Both inputs are held until it completes and then applied in arrival order, so the
// cut read goes before Local Activity 1 only if the read time ended first. Replay matches.
#[rstest::rstest]
#[case::read_time_first(true)]
#[case::local_activity_first(false)]
#[tokio::test]
async fn a_read_that_the_read_time_cuts_keeps_the_order_of_the_inputs(
    #[case] read_time_first: bool,
) {
    let store = store(&["a", "s"]).await;
    // The Store holds the read, so only the read time ends it.
    store.hold(Op::Read);
    // Wide enough that the Local Activity reliably finishes first in the second case.
    let read_time = Duration::from_secs(2);
    let mut opts = StartOpts::new(&store);
    opts.configure = Box::new(move |wc| {
        set_read_time(wc, Some(read_time));
    });
    let run = start(history(Duration::from_secs(60)), opts);
    let worker = &run.worker;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![
            local_activity(1),
            append(1, "a"),
            read(1, "s", &[], Duration::from_secs(30)).into(),
        ],
        _ if activation.jobs.len() == 2 => vec![complete()],
        _ => vec![],
    };
    let mut live = vec![];
    let init = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&init));
    respond(worker, &init, workflow).await;
    let local = worker.poll_activity_task().await.unwrap();
    // The Store answers the append immediately. This activation stays outstanding while the read
    // time ends and the Local Activity finishes.
    let first = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&first));
    let finished = ActivityTaskCompletion {
        task_token: local.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    // The end of the read time stops the held read's call, which then leaves the Store.
    let read_time_over = || async {
        store.wait_until(|store| !store.reads().is_empty()).await;
        store.wait_until(|store| store.pending_calls() == 0).await;
    };
    if read_time_first {
        read_time_over().await;
        worker.complete_activity_task(finished).await.unwrap();
    } else {
        worker.complete_activity_task(finished).await.unwrap();
        read_time_over().await;
    }
    respond(worker, &first, workflow).await;
    live.extend(run.drive(workflow).await);
    run.worker.drain_pollers_and_shutdown_ref().await;
    store.release();

    let live = with_events(&live);
    let (cut, local) = ("read 1 0 []".to_string(), "local 1".to_string());
    let last = if read_time_first {
        vec![cut, local]
    } else {
        vec![local, cut]
    };
    let expected = [
        vec!["InitializeWorkflow".to_string()],
        vec!["append 1".to_string()],
        last,
    ];
    assert_eq!(live, expected);
    let (read, local) = if read_time_first { (0, 1) } else { (1, 0) };
    assert_eq!(read_positions(&run.sent()[0]), [[(1, read)]]);
    assert_eq!(local_positions(&run.sent()[0]), [(1, Some(local))]);
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

// Reads and appends have separate seqs, so read 1 and append 1 are distinct calls with their own
// positions. Read 1, Local Activity 1 and append 1 arrive in that order while one activation is
// outstanding, and keep it. Replay, with chunking on or off, matches.
#[rstest::rstest]
#[case::with_chunking(true)]
#[case::with_no_chunking(false)]
#[tokio::test]
async fn a_read_and_an_append_with_the_same_seq_each_get_their_own_place(#[case] chunking: bool) {
    let store = store(&["a", "b", "s"]).await;
    fill(&store, "s", 1).await;
    store.hold_stream("a");
    store.gate_reads(true);
    let mut opts = StartOpts::new(&store);
    opts.chunking_off = !chunking;
    let run = start(history(Duration::from_secs(60)), opts);
    let worker = &run.worker;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![
            local_activity(1),
            append(1, "a"),
            append(2, "b"),
            read(1, "s", &[], Duration::ZERO).into(),
        ],
        _ if activation.jobs.len() == 3 => vec![complete()],
        _ => vec![],
    };
    let mut live = vec![];
    let init = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&init));
    respond(worker, &init, workflow).await;
    let local = worker.poll_activity_task().await.unwrap();
    // The Store answers append 2 immediately, holds append 1, and keeps the read at its gate.
    let first = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&first));
    store.wait_until(|store| !store.reads().is_empty()).await;
    store.let_go(0..store.requests().len());
    store.wait_until(|store| store.reads_let_go() > 0).await;
    let result = ActivityTaskCompletion {
        task_token: local.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    worker.complete_activity_task(result).await.unwrap();
    store.release_stream("a");
    store
        .wait_until(|store| !store.records("a").is_empty())
        .await;
    respond(worker, &first, workflow).await;
    live.extend(run.drive(workflow).await);
    run.worker.drain_pollers_and_shutdown_ref().await;
    store.gate_reads(false);

    let live = with_events(&live);
    let page = format!("read 1 1 {:?}", store.records("s")[0].offset);
    let expected = [
        vec!["InitializeWorkflow".to_string()],
        vec!["append 2".to_string()],
        vec![page, "local 1".to_string(), "append 1".to_string()],
    ];
    assert_eq!(live, expected);
    let sent = run.sent();
    assert_eq!(positions(&sent[0]), [[(2, 0)], [(1, 2)]]);
    assert_eq!(read_positions(&sent[0]), [[(1, 0)]]);
    assert_eq!(local_positions(&sent[0]), [(1, Some(1))]);
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

// The command that ends a Workflow drops every unfinished read, as it does unfinished appends and
// running Local Activities. Read 1 is waiting in the Store, read 2 is answered while the last
// activation is outstanding (so the answer is applied only after the last command), and read 3 is
// sent with the last command. None of them resolves, the completion has no read marker and doesn't
// force a new Workflow Task, and read 3 never reaches the Store.
#[tokio::test]
async fn the_last_command_of_a_workflow_drops_each_read_with_no_result() {
    let store = store(&["a", "running", "answered", "with_the_command"]).await;
    fill(&store, "answered", 1).await;
    store.gate_reads(true);
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let worker = &run.worker;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![
            read(1, "running", &[], Duration::from_secs(30)).into(),
            read(2, "answered", &[], Duration::ZERO).into(),
            append(1, "a"),
        ],
        Some(Job::ResolveStreamAppend(_)) => vec![
            read(3, "with_the_command", &[], Duration::ZERO).into(),
            complete(),
        ],
        job => panic!("Unexpected activation {job:?}"),
    };
    let mut live = vec![];
    let init = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&init));
    respond(worker, &init, workflow).await;
    let last = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&last));
    store.wait_until(|store| store.reads().len() == 2).await;
    let answered = store
        .requests()
        .iter()
        .position(|request| matches!(request, Request::Read(read) if read.stream_id == "answered"))
        .unwrap();
    store.let_go(answered..answered + 1);
    store.wait_until(|store| store.reads_let_go() == 1).await;
    respond(worker, &last, workflow).await;
    assert_eq!(run.drive(|_| vec![]).await, Vec::<Vec<Job>>::new());
    store.gate_reads(false);
    store.let_go(0..store.requests().len());
    run.worker.drain_pollers_and_shutdown_ref().await;

    let sent = run.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(read_markers(&sent[0]), []);
    assert_eq!(
        command_types(&sent[0]),
        [
            CommandType::RecordMarker,
            CommandType::CompleteWorkflowExecution
        ]
    );
    assert!(!sent[0].force_create_new_workflow_task);
    let mut reached: Vec<String> = store
        .reads()
        .into_iter()
        .map(|read| read.stream_id)
        .collect();
    reached.sort();
    assert_eq!(reached, ["answered", "running"]);
    let requests = store.requests().len();
    assert_eq!(with_events(&run.replay(workflow).await), with_events(&live));
    assert_eq!(store.requests().len(), requests);
}

/// Why a read is unanswered in its first Workflow Task.
#[derive(Clone, Copy, Debug, PartialEq)]
enum NoAnswer {
    /// The Store holds the read.
    StoreHolds,
    /// The Stream is empty when Workflow code starts the read along with a timer, and the Record is
    /// appended after the task completes.
    WithATimer,
}

// An unanswered read with a wait resolves at the read limit with an empty page and `wait_cut` set.
// A Workflow Task with a command for the server, such as a timer, waits for only one check of such
// a read, not its answer. An empty check ends the read for this task, so the completion doesn't
// force a new one, and the read starts again in the task the timer creates.
#[rstest::rstest]
#[case(NoAnswer::StoreHolds)]
#[case(NoAnswer::WithATimer)]
#[tokio::test]
async fn a_read_with_no_answer_ends_at_its_limit_or_in_the_next_task(#[case] case: NoAnswer) {
    let store = store(&["s"]).await;
    if case == NoAnswer::StoreHolds {
        fill(&store, "s", 1).await;
        store.hold(Op::Read);
    }
    let mut opts = StartOpts::new(&store);
    opts.eager = Some(Box::new(|completion, t| {
        let types = command_types(completion);
        if !types.contains(&CommandType::StartTimer) {
            return None;
        }
        fire_last_timer(t);
        Some(next_task(t))
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                let mut commands = vec![read(1, "s", &[], Duration::from_secs(60)).into()];
                if case == NoAnswer::WithATimer {
                    commands.push(timer(1));
                }
                commands
            }
            Some(Job::FireTimer(_)) => vec![],
            _ => vec![complete()],
        }
    };
    let comes = async {
        if case == NoAnswer::WithATimer {
            store.wait_until(|_| !run.sent().is_empty()).await;
            fill(&store, "s", 1).await;
        }
    };
    // Each Workflow Task heartbeats at 48 s, so a read that holds its task open until then trips
    // this timeout.
    let drive = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow));
    let (live, ()) = tokio::join!(drive, comes);
    let live = live.expect("A read held its task to its heartbeat");
    assert_eq!(
        live.len(),
        2 + usize::from(case == NoAnswer::WithATimer),
        "{live:?}"
    );
    let [Job::ResolveStreamRead(result)] = &live[live.len() - 1][..] else {
        panic!("{live:?}");
    };
    let page = page_of(result).unwrap();
    let sent = run.sent();
    match case {
        NoAnswer::StoreHolds => {
            assert!(page.records.is_empty());
            assert!(page.wait_cut);
            assert_eq!(sent.len(), 1);
            // The Store's wait leaves room for the answer before the read limit at 250 ms.
            let wait: Duration = store.reads()[0].wait.unwrap().try_into().unwrap();
            assert!(
                wait > Duration::ZERO && wait < Duration::from_millis(250),
                "{wait:?}"
            );
        }
        NoAnswer::WithATimer => {
            // The task completes immediately, before the read reaches the Store, so the check is
            // the read's first Store call. It finds no Record, so the read continues in the next
            // task, and the completion doesn't force one.
            assert_eq!(command_types(&sent[0]), [CommandType::StartTimer]);
            assert!(!sent[0].force_create_new_workflow_task);
            let waits: Vec<bool> = store
                .reads()
                .iter()
                .map(|read| read.wait.is_some())
                .collect();
            assert_eq!(waits, [false, true]);
            assert_eq!(page.records, store.records("s"));
            assert!(!page.wait_cut);
            let [marker] = &read_markers(&sent[1])[..] else {
                panic!("{sent:?}");
            };
            assert_eq!(marker.reads[0].activation_index, 1);
            assert_eq!(sent.len(), 2);
        }
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    store.release();
    assert_eq!(run.replay(workflow).await, live);
}

// A Store outage fails a read's Workflow Task, as it does an append's. Here every try fails until
// the read limit, so Workflow code never sees `StoreUnavailable`, History records no read failure,
// and no completion is sent.
// `a_read_outage_after_a_cut_page_fails_the_task_and_forces_no_task` covers an outage at a check.
#[tokio::test]
async fn a_read_outage_at_the_read_limit_fails_the_task() {
    let store = store(&["s"]).await;
    fill(&store, "s", 1).await;
    let down = StreamError::store_unavailable("The Store is down");
    store.fail(Op::Read, down, usize::MAX);
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                vec![read(1, "s", &[], Duration::from_secs(60)).into()]
            }
            _ => vec![complete()],
        }
    };
    let (_, sequence) = drive_for(&run, Duration::from_secs(5), workflow).await;
    let failed = run.failed.lock().clone();
    let [(cause, message)] = &failed[..] else {
        panic!("{sequence}");
    };
    assert_eq!(
        *cause,
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    );
    let expected = format!(
        "StreamStoreUnavailable: read of Stream \"s\" on Store \"{STORE}\": \
         stream_store_unavailable: The Store is down"
    );
    assert_eq!(*message, expected, "{sequence}");
    assert!(run.sent().is_empty(), "{sequence}");
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A read outage also fails the Workflow Task at its heartbeat, due at 80 % of the Workflow Task
// timeout (1.6 s here), while a Local Activity that never completes holds the task open. Read 1
// has no wait, so the read limit doesn't end it, and the Store holds its first try past that limit
// so the outage check there finds no failed try. Every later try fails. The read limit stops the
// call of read 2, which waits, so the Store sees when the limit is past.
#[tokio::test]
async fn a_read_outage_at_the_heartbeat_fails_the_task() {
    let store = store(&["s", "w"]).await;
    store.hold(Op::Read);
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    let run = start(history(Duration::from_secs(2)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![
                local_activity(1),
                read(1, "s", &[], Duration::ZERO).into(),
                read(2, "w", &[], Duration::from_secs(60)).into(),
            ],
            _ => vec![],
        }
    };
    let outage = async {
        store.wait_until(|store| store.reads().len() == 2).await;
        store.wait_until(|store| store.pending_calls() == 1).await;
        let down = StreamError::store_unavailable("The Store is down");
        store.fail(Op::Read, down, usize::MAX);
        store.release();
    };
    let drive = tokio::time::timeout(Duration::from_secs(10), run.drive(workflow));
    let (driven, ()) = tokio::join!(drive, outage);
    driven.expect("The outage never failed the task");
    let expected = format!(
        "StreamStoreUnavailable: read of Stream \"s\" on Store \"{STORE}\": \
         stream_store_unavailable: The Store is down"
    );
    let failed = run.failed.lock().clone();
    assert_eq!(
        failed,
        [(
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            expected
        )]
    );
    // A heartbeat that let the task go on would send a completion, and the next task would fail at
    // its read limit with the same message.
    assert!(run.sent().is_empty(), "{:?}", run.sent());
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// The heartbeat comes while Workflow code holds an activation and read 1 waits out an outage on
// Stream "s". So the completion of that activation fails the Workflow Task, and append 3 in that
// completion must not reach the Store. The retry would write it again as a new attempt. The Store
// holds the read's first try past the read limit, as in the test above.
#[tokio::test]
async fn a_completion_that_fails_at_a_read_outage_starts_no_store_call() {
    let store = store(&["s", "w", "b", "c"]).await;
    store.hold(Op::Read);
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = Box::new(fast_tries);
    let run = start(history(Duration::from_secs(2)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let first: Workflow = |_| {
        let waits = read(2, "w", &[], Duration::from_secs(60));
        vec![
            read(1, "s", &[], Duration::ZERO).into(),
            waits.into(),
            append(2, "c"),
        ]
    };
    respond(&run.worker, &init, first).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&resolved, 2), "{resolved:?}");
    store.wait_until(|store| store.reads().len() == 2).await;
    store.wait_until(|store| store.pending_calls() == 1).await;
    let down = StreamError::store_unavailable("The Store is down");
    store.fail(Op::Read, down, usize::MAX);
    store.release();
    // The heartbeat is due 1.6 s into the Workflow Task. The read limit came at 250 ms, and read 1
    // waits at least 8 ms before its second try and 16 ms before each later one, so its 120th try
    // comes after the heartbeat.
    store
        .wait_until(|store| store.reads().len() >= 2 + 120)
        .await;
    respond(&run.worker, &resolved, |_| vec![append(3, "b")]).await;
    let driven = tokio::time::timeout(Duration::from_secs(10), run.drive(|_| vec![])).await;
    assert!(driven.expect("The run was never evicted").is_empty());
    let expected = format!(
        "StreamStoreUnavailable: read of Stream \"s\" on Store \"{STORE}\": \
         stream_store_unavailable: The Store is down"
    );
    let failed = run.failed.lock().clone();
    assert_eq!(
        failed,
        [(
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            expected
        )]
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(calls_at(&store), ["c"]);
}

// The tokio task of read 1 dies, so the next completion fails the Workflow Task before it starts
// append 4. Core evicts the run only after it reports the failure. Until then an answer to append 3
// could start append 4 as the failed attempt, and the retry would write its Records again. So the
// run cancels append 3 before the report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_completion_that_fails_at_a_dead_read_starts_no_store_call() {
    let store = store(&["s", "a", "b", "c"]).await;
    store.panic_once(Op::Read);
    store.hold_stream("a");
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = Box::new(long_try_deadline);
    // The hook blocks the report. Stream "a" stays held, so the call of append 3 can only end by
    // a cancel.
    opts.on_fail = |store| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while store.pending_calls() > 0 {
            assert!(Instant::now() < deadline, "The run didn't cancel its call");
            std::thread::yield_now();
        }
    };
    let run = start(history(Duration::from_secs(60)), opts);
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let first: Workflow = |_| {
        let read = read(1, "s", &[], Duration::from_secs(60));
        vec![read.into(), append(2, "c"), append(3, "a")]
    };
    respond(&run.worker, &init, first).await;
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert!(resolves_append(&resolved, 2), "{resolved:?}");
    // The read's task panics as the Store records its request, and the Store drops the read's call
    // as the task ends. Only append 3 is left, held on Stream "a". The drop sends no change to
    // `wait_until`, so this loop checks the count itself.
    let read_sent = |store: &MemoryStore| {
        store
            .requests()
            .iter()
            .any(|request| matches!(request, Request::Read(_)))
    };
    let parked = async {
        while !(read_sent(&store) && calls_at(&store) == ["a", "c"] && store.pending_calls() == 1) {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), parked)
        .await
        .expect("The read's task never ended");
    respond(&run.worker, &resolved, |_| vec![append(4, "b")]).await;
    let driven = tokio::time::timeout(Duration::from_secs(10), run.drive(|_| vec![])).await;
    assert!(driven.expect("The run was never evicted").is_empty());
    let failed = run.failed.lock().clone();
    assert_eq!(
        failed,
        [(
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            "StreamStoreUnavailable: A Stream Store task ended without a result".to_string()
        )]
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(calls_at(&store), ["a", "c"]);
    assert_eq!(store.records("a"), []);
}

// Only the Store can say that a Stream has no Record past the offset of a read with no wait, so the
// read limit doesn't end such a read while its try is waiting, though past the limit the read no
// longer holds the task open. The read gets a check before the task completes, and the completion
// records its answer. Here the Store answers after the read limit.
#[tokio::test]
async fn a_read_with_no_wait_gets_the_answer_of_the_store() {
    let store = store(&["s"]).await;
    fill(&store, "s", 2).await;
    store.hold(Op::Read);
    let mut opts = StartOpts::new(&store);
    opts.configure =
        Box::new(|wc| change_settings(wc, |s| s.try_deadline = Duration::from_millis(300)));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, "s", &[], Duration::ZERO).into()],
            _ => vec![complete()],
        }
    };
    // The check comes after the read limit, as the read's second request.
    let release = async {
        store.wait_until(|store| store.reads().len() == 2).await;
        store.release();
    };
    let drive = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow));
    let (live, ()) = tokio::join!(drive, release);
    let live = live.expect("The read never ended");
    let sent = run.sent();
    // The first task passed its read limit with no command, and the check before its completion
    // returned the page.
    let types = [
        CommandType::RecordMarker,
        CommandType::CompleteWorkflowExecution,
    ];
    assert_eq!(command_types(&sent[0]), types);
    let [marker] = &read_markers(&sent[0])[..] else {
        panic!("{sent:?}");
    };
    assert_eq!(recorded_page(&marker.reads[0]).unwrap().record_count, 2);
    let waits: Vec<bool> = store
        .reads()
        .iter()
        .map(|read| read.wait.is_some())
        .collect();
    assert_eq!(waits, [false, false]);
    assert_eq!(run.failed.lock().clone(), []);
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.replay(workflow).await, live);
}

/// How History reaches a Worker that doesn't have the run cached.
#[derive(Clone, Copy, Debug)]
enum Path {
    /// The poll response holds the whole History.
    FullHistory,
    /// The poll response holds only the last Workflow Task, so the History is fetched from the
    /// start.
    CacheMiss,
    /// The poll response holds the whole History, but a replay part holds one marker's Records, so
    /// the second read's Records arrive while a completion is waiting for them.
    InALaterPart,
}

/// Fires the timer most recently started in `t`.
fn fire_last_timer(t: &mut TestHistoryBuilder) {
    let events = t.get_full_history_info().unwrap().into_events();
    let started = events
        .iter()
        .rev()
        .find_map(|event| match &event.attributes {
            Some(history_event::Attributes::TimerStartedEventAttributes(timer)) => {
                Some((event.event_id, timer.timer_id.clone()))
            }
            _ => None,
        });
    let (started, id) = started.unwrap();
    t.add_timer_fired(started, id);
}

/// Returns a History in which the first Workflow Task started timer 1, the timer fired, and the
/// second task started.
fn after_timer_1() -> TestHistoryBuilder {
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let started = t.add_timer_started("1".to_string());
    t.add_timer_fired(started, "1".to_string());
    t.add_workflow_task_scheduled_and_started();
    t
}

/// What a replay finds when it reads the Records of a read marker again.
#[derive(Clone, Copy, Debug)]
enum Replay {
    /// The Stream is gone.
    Gone,
    /// The Stream is gone, and the Worker fails the Workflow only for nondeterminism.
    GoneWithTheNondeterminismOptIn,
    /// The Stream is gone, and the Workflow Task is on its second attempt.
    GoneOnALaterAttempt,
    /// The Stream is gone, and the replay is for a query.
    GoneForAQuery,
    /// The Store is unavailable.
    StoreDown,
    /// The Worker has no runtime for the Store.
    NoRuntime,
}

fn fails_workflow(wc: &mut WorkerConfig) {
    wc.workflow_failure_errors = HashSet::from([WorkflowErrorType::StreamReplay]);
}

fn fails_workflow_for_nondeterminism(wc: &mut WorkerConfig) {
    wc.workflow_failure_errors = HashSet::from([WorkflowErrorType::Nondeterminism]);
}

fn fails_workflow_with_its_store_down(wc: &mut WorkerConfig) {
    fails_workflow(wc);
    fast_tries(wc);
    wc.stream_runtimes.read_bounds.replay_retry_bound = Duration::from_millis(100);
}

fn fails_workflow_with_no_runtime(wc: &mut WorkerConfig) {
    fails_workflow(wc);
    wc.stream_runtimes = StreamRuntimes::default();
}

fn fails_workflow_with_parts_of_one_marker(wc: &mut WorkerConfig) {
    fails_workflow(wc);
    wc.stream_runtimes.read_bounds.max_task_record_bytes = 1;
}

/// Reads Stream `r` in Workflow Task 2 and Stream `s` in task 4, with a timer in each task, and
/// completes after timer 4.
fn read_in_the_second_and_fourth_tasks(activation: &WorkflowActivation) -> Vec<Command> {
    let got = |seq| results(activation).any(|read| read.seq == seq);
    let read = |seq, id| vec![read(seq, id, &[], Duration::ZERO).into()];
    match &activation.jobs[0].variant {
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::InitializeWorkflow(_)) => vec![timer(1)],
        Some(Job::FireTimer(fired)) if fired.seq == 1 => read(1, "r"),
        Some(Job::FireTimer(fired)) if fired.seq == 2 => vec![timer(3)],
        Some(Job::FireTimer(fired)) if fired.seq == 3 => read(2, "s"),
        Some(Job::FireTimer(_)) => vec![complete()],
        _ if got(1) => vec![timer(2)],
        _ if got(2) => vec![timer(4)],
        _ => vec![],
    }
}

// Replay reads each read marker's Records from the Store again and checks their digest. Missing
// Records fail the Workflow on a Workflow Task's first attempt if the Worker opts in with
// `WorkflowErrorType::StreamReplay`. An unavailable Store, or a Worker with no runtime for it,
// fails only the task, since another Worker may still read the Records. A query gets the failure
// as its answer.
#[rstest::rstest]
#[case(Path::FullHistory, Replay::Gone)]
#[case(Path::InALaterPart, Replay::Gone)]
#[case(Path::FullHistory, Replay::GoneWithTheNondeterminismOptIn)]
#[case(Path::FullHistory, Replay::GoneOnALaterAttempt)]
#[case(Path::FullHistory, Replay::GoneForAQuery)]
#[case(Path::CacheMiss, Replay::StoreDown)]
#[case(Path::FullHistory, Replay::NoRuntime)]
#[tokio::test]
async fn the_replay_rule_holds_on_each_history_path(#[case] path: Path, #[case] replay: Replay) {
    let store = store(&["r", "s"]).await;
    fill(&store, "r", 2).await;
    fill(&store, "s", 3).await;
    // The first run reads in two Workers. Each one replays the History so far, in which the timers
    // fired, and then reads in its last Workflow Task.
    let mut t = after_timer_1();
    for seq in [1, 2] {
        let first = start(t, StartOpts::new(&store));
        loop {
            let activation = first.worker.poll_workflow_activation().await.unwrap();
            respond(
                &first.worker,
                &activation,
                read_in_the_second_and_fourth_tasks,
            )
            .await;
            if results(&activation).any(|read| read.seq == seq) {
                break;
            }
        }
        first.worker.drain_pollers_and_shutdown_ref().await;
        t = first.history.lock().clone();
        fire_last_timer(&mut t);
        if seq == 1 {
            t.add_full_wf_task();
            let started = t.add_timer_started("3".to_string());
            t.add_timer_fired(started, "3".to_string());
            t.add_workflow_task_scheduled_and_started();
        }
    }
    // The server schedules a second attempt after the first one fails.
    if matches!(replay, Replay::GoneOnALaterAttempt) {
        t.add_workflow_task_scheduled_and_started();
        let cause = WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;
        t.add_workflow_task_failed_with_failure(cause, Default::default());
    }
    let mut whole = next_task(&mut t);
    let mut opts = StartOpts::new(&store);
    match replay {
        Replay::Gone | Replay::GoneWithTheNondeterminismOptIn | Replay::GoneForAQuery => {
            store.forget("s");
        }
        // The mock poller assigns the attempt of its responses, so this task is sent on a channel.
        Replay::GoneOnALaterAttempt => {
            store.forget("s");
            whole.attempt = 2;
            let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
            tasks.send(whole.clone()).unwrap();
            opts.tasks = Some(receiver);
        }
        Replay::StoreDown => store.fail(
            Op::Read,
            StreamError::store_unavailable("The Store is down"),
            usize::MAX,
        ),
        Replay::NoRuntime => {}
    }
    let is_query = matches!(replay, Replay::GoneForAQuery);
    if is_query {
        // The server gave out the query before timer 4 fired.
        whole = query_before(&whole, t.current_event_id() - 3);
        opts.legacy_queries = 1;
    }
    let events = whole.history.clone().unwrap().events;
    opts.responses = vec![ResponseType::Raw(match path {
        Path::CacheMiss => {
            opts.pages = vec![page(&events)];
            let tasks = t.get_full_history_info().unwrap().wf_task_count();
            hist_to_poll_resp(&t, "fake_wf_id", ResponseType::OneTask(tasks)).resp
        }
        Path::FullHistory | Path::InALaterPart => whole,
    })];
    opts.served = None;
    let configure: fn(&mut WorkerConfig) = match (path, replay) {
        (Path::InALaterPart, _) => fails_workflow_with_parts_of_one_marker,
        (_, Replay::GoneWithTheNondeterminismOptIn) => fails_workflow_for_nondeterminism,
        (_, Replay::StoreDown) => fails_workflow_with_its_store_down,
        (_, Replay::NoRuntime) => fails_workflow_with_no_runtime,
        _ => fails_workflow,
    };
    opts.configure = Box::new(configure);
    let fails_the_workflow = matches!(replay, Replay::Gone);
    let reports_nothing = is_query || matches!(replay, Replay::GoneOnALaterAttempt);
    let reason = match replay {
        Replay::StoreDown => "The Store is unavailable",
        Replay::NoRuntime => "This Worker has no Stream runtime",
        _ => "The Store doesn't have the 3 Records",
    };
    opts.fails = usize::from(!fails_the_workflow && !reports_nothing);
    let second = start(t, opts);
    second.drive(read_in_the_second_and_fourth_tasks).await;
    second.worker.drain_pollers_and_shutdown_ref().await;
    let failed = second.failed.lock().clone();
    let answers = second.answers.lock().clone();
    if reports_nothing {
        assert!(failed.is_empty() && second.sent().is_empty());
        let failed_with_the_reason =
            |(_, failure): &Answer| failure.as_ref().is_some_and(|m| m.contains(reason));
        assert!(answers.iter().all(failed_with_the_reason), "{answers:?}");
        assert_eq!(answers.len(), usize::from(is_query));
    } else if fails_the_workflow {
        assert_eq!(failed, []);
        let sent = second.sent();
        let commands = &sent.last().unwrap().commands;
        let attributes = commands
            .last()
            .and_then(|command| command.attributes.as_ref());
        let Some(Attributes::FailWorkflowExecutionCommandAttributes(fail)) = attributes else {
            panic!("{commands:?}");
        };
        let info = fail.failure.as_ref().and_then(|f| f.failure_info.as_ref());
        assert!(
            matches!(info, Some(FailureInfo::ApplicationFailureInfo(info))
                if info.r#type == "StreamReplayError"),
            "{fail:?}"
        );
    } else {
        assert!(second.sent().is_empty());
        let [(cause, message)] = &failed[..] else {
            panic!("{failed:?}");
        };
        assert_eq!(
            *cause,
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
        );
        assert!(message.contains(reason), "{message}");
    }
}

/// Answers each completion that sets `force_create_new_workflow_task` with the next Workflow Task,
/// and one that starts a page timer but not timer 1 with a Signal and the next task. The Signal is
/// needed because a completion doesn't force a new task for a read with no known Record.
fn page_server() -> Eager {
    Box::new(|completion, t| {
        if completion.force_create_new_workflow_task {
            return Some(next_task(t));
        }
        let timers: Vec<&str> = completion
            .commands
            .iter()
            .filter_map(|command| match &command.attributes {
                Some(Attributes::StartTimerCommandAttributes(timer)) => Some(&*timer.timer_id),
                _ => None,
            })
            .collect();
        // A completion that also starts timer 1 ends the reads, and the test fires timer 1.
        let signals = timers.iter().any(|id| *id != "1") && !timers.contains(&"1");
        signals.then(|| {
            t.add_we_signaled("page", vec![]);
            next_task(t)
        })
    })
}

/// Returns true if `activation` fires a timer other than a page timer. A page timer's seq is a
/// Record offset, far above the seq of any other timer.
fn fires_a_last_timer(activation: &WorkflowActivation) -> bool {
    activation
        .jobs
        .iter()
        .any(|job| matches!(&job.variant, Some(Job::FireTimer(fired)) if fired.seq < 1 << 20))
}

/// Returns the timer for the page whose last Record is at offset `seq`. It's longer than the timers
/// a test fires, since the server fires timers of equal length in the order they started.
fn page_timer(seq: u32) -> Command {
    let timer = StartTimer {
        seq,
        start_to_fire_timeout: Some(Duration::from_secs(3600).try_into().unwrap()),
    };
    timer.into()
}

/// Returns Workflow code that reads Stream `s` in pages of `page_records` Records. On each page it
/// starts a timer and the next read, so the Workflow Task completes while that read is still
/// running and each task delivers one page. After an empty page it starts timer 1, and it completes
/// when timer 1 fires.
fn read_with_a_timer_at_each_page(
    page_records: usize,
) -> impl Fn(&WorkflowActivation) -> Vec<Command> + Copy {
    // The offset of a page's last Record gives its timer a unique seq.
    let seq = |offset: &[u8]| u64::from_be_bytes(offset.try_into().unwrap());
    move |activation| match &activation.jobs[0].variant {
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::InitializeWorkflow(_)) => {
            vec![paged(read(1, "s", &[], Duration::ZERO), page_records)]
        }
        _ if fires_a_last_timer(activation) => vec![complete()],
        _ => results(activation)
            .flat_map(|result| match next_read(result) {
                Some(next) => vec![
                    page_timer(seq(&next.after_offset) as u32),
                    paged(next, page_records),
                ],
                None => vec![timer(1)],
            })
            .collect(),
    }
}

/// Runs `read_with_a_timer_at_each_page` until a read returns an empty page. Returns the jobs of
/// each activation, the run's History with timer 1 fired and the next Workflow Task added, and that
/// task with the whole History.
async fn first_run_with_a_timer_at_each_page(
    store: &Arc<MemoryStore>,
    page_records: usize,
) -> (
    Vec<Vec<Job>>,
    TestHistoryBuilder,
    PollWorkflowTaskQueueResponse,
) {
    let mut opts = StartOpts::new(store);
    opts.eager = Some(page_server());
    let first = start(history(Duration::from_secs(60)), opts);
    let workflow = read_with_a_timer_at_each_page(page_records);
    let mut live = vec![];
    loop {
        let activation = first.worker.poll_workflow_activation().await.unwrap();
        live.push(jobs_of(&activation));
        respond(&first.worker, &activation, workflow).await;
        if ends(&activation) {
            break;
        }
    }
    first.worker.drain_pollers_and_shutdown_ref().await;
    let mut t = first.history.lock().clone();
    fire_last_timer(&mut t);
    let whole = next_task(&mut t);
    (live, t, whole)
}

/// Completes `activation` if it only evicts its run, and returns true if it did.
async fn evicted(worker: &Worker, activation: &WorkflowActivation) -> bool {
    let evicts = activation.is_only_eviction();
    if evicts {
        let empty = WorkflowActivationCompletion::empty(activation.run_id.clone());
        let _ = worker.complete_workflow_activation(empty).await;
    }
    evicts
}

fn recorded_page(entry: &StreamReadResult) -> Option<&StreamReadPage> {
    match &entry.result {
        Some(stream_read_result::Result::Page(page)) => Some(page),
        _ => None,
    }
}

/// Returns the encoded size of the Stream `s` Records that each read marker in `t` covers, keyed
/// by the offset the marker's read starts after. Markers with no Record are left out.
fn markers_of(t: &TestHistoryBuilder, store: &MemoryStore) -> HashMap<Vec<u8>, usize> {
    let records = store.records("s");
    let events = t.get_full_history_info().unwrap().into_events();
    events
        .iter()
        .filter_map(|event| peeked_read_marker(event)?.ok())
        .map(|marker| {
            let entry = &marker.reads[0];
            let count = recorded_page(entry).map_or(0, |page| page.record_count);
            let bytes = records
                .iter()
                .filter(|record| record.offset > entry.after_offset)
                .take(count as usize)
                .map(prost::Message::encoded_len)
                .sum();
            (entry.after_offset.clone(), bytes)
        })
        .filter(|(_, bytes)| *bytes > 0)
        .collect()
}

/// Replays `t` from the poll response `task` on a Worker set up by `configure`, running the
/// Workflow code that read it in pages of `page_records`. Returns the jobs of each activation and
/// the Store reads the replay made before each one.
async fn replay_with_reads(
    store: &Arc<MemoryStore>,
    t: &TestHistoryBuilder,
    task: PollWorkflowTaskQueueResponse,
    page_records: usize,
    configure: impl FnOnce(&mut WorkerConfig) + 'static,
) -> (Vec<Vec<Job>>, Vec<Vec<ReadRecordsRequest>>) {
    let mut opts = StartOpts::new(store);
    opts.responses = vec![ResponseType::Raw(task)];
    opts.configure = Box::new(configure);
    let run = start(t.clone(), opts);
    let (mut jobs, mut reads, mut seen) = (vec![], vec![], store.reads().len());
    while let Ok(activation) = run.worker.poll_workflow_activation().await {
        let all = store.reads();
        reads.push(all[seen..].to_vec());
        seen = all.len();
        if evicted(&run.worker, &activation).await {
            break;
        }
        jobs.push(jobs_of(&activation));
        let workflow = read_with_a_timer_at_each_page(page_records);
        respond(&run.worker, &activation, workflow).await;
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    (jobs, reads)
}

// A replay reads History's Records from the Store again in parts, and reads the next part only
// after Workflow code has received the previous one (except for a marker the machines peeked ahead
// of its activation), so it never holds the Records of more than two parts.
// `a_replay_read_gives_the_records_or_its_cause` in `replay.rs` covers which markers a part takes.
#[tokio::test]
async fn a_replay_holds_at_most_two_parts_of_records() {
    const PART: usize = 64 << 10;
    let mut most_parts = 0;
    for seed in 0..8 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        let store = store(&["s"]).await;
        // Each Workflow Task of the first run delivers one page, so each read marker covers one
        // page.
        let page_records = rng.random_range(1..=8);
        for _ in 0..page_records * rng.random_range(5..=40) {
            let size = match rng.random_bool(0.7) {
                true => rng.random_range(1..=2 << 10),
                false => rng.random_range(2 << 10..=24 << 10),
            };
            append_sized(&store, "s", size).await;
        }
        let (live, t, whole) = first_run_with_a_timer_at_each_page(&store, page_records).await;
        let bytes_after = markers_of(&t, &store);
        let parts_of_64_kib =
            |wc: &mut WorkerConfig| wc.stream_runtimes.read_bounds.max_task_record_bytes = PART;
        let (jobs, reads) =
            replay_with_reads(&store, &t, whole, page_records, parts_of_64_kib).await;
        assert_eq!(jobs[..live.len()], live[..], "seed {seed}");
        let fired = vec![Job::FireTimer(FireTimer { seq: 1 })];
        assert_eq!(jobs[live.len()..], [fired], "seed {seed}");
        most_parts = most_parts.max(reads.iter().filter(|part| !part.is_empty()).count());
        // The bytes the replay has read, and those Workflow code has received, before each
        // activation.
        let size = |record: &StreamRecord| prost::Message::encoded_len(record);
        let (mut read, mut given, mut last_two) = (0, 0, [0, 0]);
        for (part, jobs) in reads.iter().zip(&jobs) {
            if !part.is_empty() {
                // The lookup panics if the replay reads after an offset where no marker starts.
                let bytes: usize = part
                    .iter()
                    .map(|read| bytes_after[&read.after_offset])
                    .sum();
                last_two = [last_two[1], bytes];
                read += bytes;
            }
            let held = read - given;
            assert!(held <= last_two[0] + last_two[1], "seed {seed}: {held}");
            given += records_of(std::slice::from_ref(jobs))
                .iter()
                .map(size)
                .sum::<usize>();
        }
    }
    assert!(most_parts > 3, "{most_parts}");
}

/// What Workflow code does on a page, besides starting the timer that lets its Workflow Task
/// complete.
#[derive(Clone, Copy, Debug)]
enum AtAPage {
    Nothing,
    Patch,
    Append,
    LocalActivity,
}

impl AtAPage {
    /// Returns what the Workflow code of `seed` does on the page whose last Record is at offset
    /// `seq`. It's deterministic, so the first run and each replay agree.
    fn of(seed: u64, seq: u32) -> Self {
        let mut rng = StdRng::seed_from_u64(seed << 32 | u64::from(seq));
        [
            Self::Nothing,
            Self::Patch,
            Self::Append,
            Self::LocalActivity,
        ][rng.random_range(0..4)]
    }
}

/// What the first run of a seed does. The seed decides all of it, and the first run lets one
/// result in at a time, so two runs of a seed write the same History.
#[derive(Clone, Debug)]
struct Plan {
    /// The Workflow waits for a Signal in its second Workflow Task before it reads, so its first
    /// task completes with no command.
    waits_for_a_signal: bool,
    /// What Workflow code does on each page, keyed by the offset of the page's last Record.
    at_pages: HashMap<u32, AtAPage>,
}

/// Returns the Workflow code of `plan`. It reads Stream `s` as `read_with_a_timer_at_each_page`
/// does, one page per Workflow Task, and on each page also does what the plan says. On a page with
/// a Local Activity, the timer and the next read wait for the Activity's result, which would
/// otherwise end the next task's wait for the read.
fn reads_with_peeked_results(
    plan: Plan,
    page_records: usize,
) -> impl FnMut(&WorkflowActivation) -> Vec<Command> {
    let mut notified = HashSet::new();
    let mut deferred: Option<ReadStream> = None;
    move |activation| {
        for job in &activation.jobs {
            if let Some(Job::NotifyHasPatch(patch)) = &job.variant {
                notified.insert(patch.patch_id.clone());
            }
        }
        let mut commands = vec![];
        for job in &activation.jobs {
            match &job.variant {
                Some(Job::InitializeWorkflow(_)) if !plan.waits_for_a_signal => {
                    commands.push(paged(read(1, "s", &[], Duration::ZERO), page_records));
                }
                Some(Job::SignalWorkflow(_)) => {
                    commands.push(paged(read(1, "s", &[], Duration::ZERO), page_records));
                }
                Some(Job::ResolveActivity(_)) => {
                    if let Some(next) = deferred.take() {
                        let seq = u64::from_be_bytes(next.after_offset[..].try_into().unwrap());
                        commands.push(page_timer(seq as u32));
                        commands.push(paged(next, page_records));
                    }
                }
                Some(Job::FireTimer(_)) => commands.push(complete()),
                Some(Job::ResolveStreamRead(result)) => {
                    let Some(next) = next_read(result) else {
                        commands.push(timer(1));
                        continue;
                    };
                    let seq = u64::from_be_bytes(next.after_offset[..].try_into().unwrap()) as u32;
                    let at_page = plan.at_pages[&seq];
                    match at_page {
                        AtAPage::LocalActivity => deferred = Some(next),
                        _ => {
                            commands.push(page_timer(seq));
                            commands.push(paged(next, page_records));
                        }
                    }
                    match at_page {
                        AtAPage::Nothing => {}
                        // Like lang, a replay patches only once History has notified it.
                        AtAPage::Patch => {
                            let patch_id = format!("p{seq}");
                            if !activation.is_replaying || notified.contains(&patch_id) {
                                let deprecated = false;
                                commands.push(
                                    SetPatchMarker {
                                        patch_id,
                                        deprecated,
                                    }
                                    .into(),
                                );
                            }
                        }
                        AtAPage::Append => commands.push(append(seq, "a")),
                        AtAPage::LocalActivity => commands.push(local_activity(seq)),
                    }
                }
                _ => {}
            }
        }
        commands
    }
}

/// Returns the jobs of each activation as text, to compare a replay with its first run. It leaves
/// out patch notifications, which only a replay receives, and the flag asking lang to validate an
/// Update, which only a live run sets.
fn job_names(jobs: &[Vec<Job>]) -> Vec<Vec<String>> {
    let name = |job: &Job| match job {
        Job::NotifyHasPatch(_) => None,
        Job::DoUpdate(update) => {
            let mut update = update.clone();
            update.run_validator = false;
            Some(format!("{:?}", Job::DoUpdate(update)))
        }
        other => Some(format!("{other:?}")),
    };
    jobs.iter()
        .map(|jobs| jobs.iter().filter_map(name).collect())
        .collect()
}

/// Runs the Workflow of `plan` until its read ends, with chunking on or off, and returns the jobs
/// of each activation and the History with timer 1 fired. The Signal a Workflow may wait for is
/// already in the History of its first poll.
///
/// Pages, append results and Local Activity results would otherwise race, so the run lets in one
/// at a time: it lets the Store answer a read, or completes a Local Activity, only when nothing
/// else is outstanding.
async fn first_run_with_peeked_results(
    plan: &Plan,
    store: &Arc<MemoryStore>,
    page_records: usize,
    chunking: bool,
) -> (Vec<Vec<Job>>, TestHistoryBuilder) {
    let mut opts = StartOpts::new(store);
    opts.chunking_off = !chunking;
    // With the default read time (half the Workflow Task timeout), only the Store and Local
    // Activities end a wait, so each page gets its own task.
    opts.configure = Box::new(|wc| set_read_time(wc, None));
    // The server answers each completion with the next task, except the one that starts timer 1.
    opts.eager = Some(Box::new(move |completion, t| {
        let ends = completion.commands.iter().any(|command| {
            matches!(&command.attributes,
                Some(Attributes::StartTimerCommandAttributes(timer)) if timer.timer_id == "1")
        });
        (!ends).then(|| next_task(t))
    }));
    let mut t = history(Duration::from_secs(60));
    if plan.waits_for_a_signal {
        t.add_workflow_task_completed();
        t.add_we_signaled("go", vec![]);
        t.add_workflow_task_scheduled_and_started();
    }
    store.hold(Op::Read);
    let run = start(t, opts);
    let mut workflow = reads_with_peeked_results(plan.clone(), page_records);
    let mut live = vec![];
    let mut flags = 0;
    // Unfinished appends, Local Activities not yet completed, and whether a read is waiting on the
    // Store.
    let (mut appends, mut local_activities, mut reading) = (0, 0, false);
    loop {
        let activation = run.worker.poll_workflow_activation().await.unwrap();
        live.push(jobs_of(&activation));
        let commands = workflow(&activation);
        let ended = ends(&activation);
        for job in &live[live.len() - 1] {
            if let Job::ResolveStreamAppend(_) = job {
                appends -= 1;
            }
        }
        for command in &commands {
            match command {
                Command::ReadStream(_) => reading = true,
                Command::AppendToStream(_) => appends += 1,
                Command::ScheduleLocalActivity(_) => local_activities += 1,
                _ => {}
            }
        }
        let mut completion =
            WorkflowActivationCompletion::from_cmds(activation.run_id.clone(), commands);
        // Each page uses a new lang flag, so each completion carries a flag the earlier ones lack.
        if results(&activation).next().is_some()
            && let Some(Status::Successful(success)) = completion.status.as_mut()
        {
            flags += 1;
            success.used_internal_flags.push(flags);
        }
        run.worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
        if ended {
            break;
        }
        // The Store answers an append immediately.
        if appends > 0 {
            continue;
        }
        if local_activities > 0 {
            local_activities -= 1;
            let task = run.worker.poll_activity_task().await.unwrap();
            let completion = ActivityTaskCompletion {
                task_token: task.task_token,
                result: Some(ActivityExecutionResult::ok(Payload::default())),
            };
            run.worker.complete_activity_task(completion).await.unwrap();
        } else if reading {
            // A read the completion stopped doesn't use up the pass, so the read that continues
            // gets it.
            reading = false;
            store.pass(Op::Read, 1);
        }
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    store.release();
    let mut t = run.history.lock().clone();
    fire_last_timer(&mut t);
    (live, t)
}

/// Returns what the machines peek in the completion at event `completed` of `events`.
fn peeked_in(events: &[HistoryEvent], completed: i64) -> Vec<&'static str> {
    let completion = events
        .iter()
        .skip_while(|event| event.event_id <= completed)
        .take_while(|event| event.event_type() != EventType::WorkflowTaskScheduled);
    completion
        .filter_map(|event| match &event.attributes {
            Some(history_event::Attributes::MarkerRecordedEventAttributes(marker)) => {
                match marker.marker_name.as_str() {
                    LOCAL_ACTIVITY_MARKER_NAME => Some("local activity"),
                    PATCH_MARKER_NAME => Some("patch"),
                    STREAM_READ_MARKER_NAME => Some("stream"),
                    _ => None,
                }
            }
            Some(history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(_)) => {
                Some("update")
            }
            _ => None,
        })
        .collect()
}

/// Returns the recorded bytes of each read marker in `events` that has Records, with the event id
/// of the completion that holds it.
fn recorded_markers(events: &[HistoryEvent]) -> Vec<(u64, i64)> {
    let mut completed = 0;
    events
        .iter()
        .filter_map(|event| {
            if event.event_type() == EventType::WorkflowTaskCompleted {
                completed = event.event_id;
            }
            let marker = peeked_read_marker(event)?.ok()?;
            let pages = marker.reads.iter().filter_map(recorded_page);
            let recorded = pages.map(|page| page.record_bytes).sum();
            Some((recorded, completed))
        })
        .filter(|(recorded, _)| *recorded > 0)
        .collect()
}

type Poll = (
    PollWorkflowTaskQueueResponse,
    Vec<GetWorkflowExecutionHistoryResponse>,
);

fn poll_for_last_task(
    t: &TestHistoryBuilder,
    whole: PollWorkflowTaskQueueResponse,
    path: Path,
) -> Poll {
    match path {
        Path::CacheMiss => {
            let events = whole.history.unwrap().events;
            let tasks = t.get_full_history_info().unwrap().wf_task_count();
            let sticky = hist_to_poll_resp(t, "fake_wf_id", ResponseType::OneTask(tasks)).resp;
            (sticky, vec![page(&events)])
        }
        Path::FullHistory | Path::InALaterPart => (whole, vec![]),
    }
}

/// What a replay delivered to Workflow code.
#[derive(Debug, PartialEq)]
struct Replayed {
    /// The jobs of each activation, by name.
    jobs: Vec<Vec<String>>,
    /// The lang flags of each activation.
    flags: Vec<Vec<u32>>,
}

async fn replay_with_bound(
    store: &Arc<MemoryStore>,
    t: &TestHistoryBuilder,
    (task, pages): &Poll,
    bound: usize,
    label: String,
    mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> Replayed {
    let mut opts = StartOpts::new(store);
    opts.responses = vec![ResponseType::Raw(task.clone())];
    opts.pages = pages.clone();
    opts.configure =
        Box::new(move |wc| wc.stream_runtimes.read_bounds.max_task_record_bytes = bound);
    opts.label = label.clone();
    let replay = start(t.clone(), opts);
    let mut flags = vec![];
    let flagged = |activation: &WorkflowActivation| {
        flags.push(activation.available_internal_flags.clone());
        workflow(activation)
    };
    let jobs = tokio::time::timeout(Duration::from_secs(30), replay.drive(flagged))
        .await
        .unwrap_or_else(|_| panic!("{label}: the replay hung"));
    replay.worker.drain_pollers_and_shutdown_ref().await;
    Replayed {
        jobs: job_names(&jobs),
        flags,
    }
}

// Neither the bound on a replay's parts nor Workflow Task chunking changes any activation's jobs.
// The seeds end the first part after the first, a middle or the next-to-last marker, put a patch, a
// Local Activity or an append in that marker's completion, and run with chunking on or off.
#[tokio::test]
async fn a_replay_gives_the_jobs_of_the_first_run_in_both_chunking_modes() {
    let (mut positions, mut peeked) = (HashMap::new(), HashMap::new());
    let mut chunked_after_no_command = 0;
    for seed in 0..40 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        let store = store(&["s", "a"]).await;
        let page_records = rng.random_range(1..=3);
        // At least four pages, so that the first part can end after the first, a middle or the
        // next-to-last marker.
        fill(&store, "s", rng.random_range(3 * page_records + 1..=20)).await;
        let records = store.records("s");
        let pages: Vec<u32> = records
            .chunks(page_records)
            .map(|page| u64::from_be_bytes(page[page.len() - 1].offset[..].try_into().unwrap()))
            .map(|seq| seq as u32)
            .collect();
        // The seed picks the last marker of the first part (the marker of page `last`) and what
        // its completion holds.
        let kind = seed as usize % 3;
        let last = match (seed / 3) % 3 {
            0 => 1,
            1 => rng.random_range(2..pages.len() - 1),
            _ => pages.len() - 1,
        };
        let mut at_pages: HashMap<u32, AtAPage> = pages
            .iter()
            .map(|seq| (*seq, AtAPage::of(seed, *seq)))
            .collect();
        let at = [AtAPage::Patch, AtAPage::LocalActivity, AtAPage::Append][kind];
        at_pages.insert(pages[last - 1], at);
        let plan = Plan {
            waits_for_a_signal: seed % 2 == 1,
            at_pages,
        };
        let chunking = (seed / 2) % 2 == 0;
        let first_run = first_run_with_peeked_results(&plan, &store, page_records, chunking);
        let (live, mut t) = first_run.await;
        let whole = next_task(&mut t);
        let events = whole.history.clone().unwrap().events;
        let markers = recorded_markers(&events);
        assert_eq!(markers.len(), pages.len(), "seed {seed}: {markers:?}");
        // The first part takes the markers up to `last`, and the replay waits for the next one.
        let bound = markers[..last]
            .iter()
            .map(|(recorded, _)| recorded)
            .sum::<u64>() as usize;
        let position = match last {
            1 => "after the first marker",
            _ if last == markers.len() - 1 => "before the last marker",
            _ => "after a middle marker",
        };
        *positions.entry(position).or_insert(0) += 1;
        for kind in peeked_in(&events, markers[last - 1].1) {
            *peeked.entry(kind).or_insert(0) += 1;
        }
        // Count the replays with chunking on that wait for the second part after a Workflow Task
        // with no command event.
        let completions: Vec<i64> = events
            .iter()
            .filter(|event| event.event_type() == EventType::WorkflowTaskCompleted)
            .map(|event| event.event_id)
            .collect();
        let unread = completions
            .iter()
            .position(|id| *id == markers[last].1)
            .unwrap();
        let no_command = unread >= 2
            && events
                .iter()
                .skip_while(|event| event.event_id <= completions[unread - 2])
                .take_while(|event| event.event_type() != EventType::WorkflowTaskScheduled)
                .all(|event| !event.is_command_event());
        if chunking && no_command {
            chunked_after_no_command += 1;
        }
        let path = match rng.random_bool(0.5) {
            true => Path::FullHistory,
            false => Path::CacheMiss,
        };
        let poll = poll_for_last_task(&t, whole, path);
        let mut replays = vec![];
        for bound in [usize::MAX, bound] {
            let label = format!("seed {seed}, bound {bound}");
            let workflow = reads_with_peeked_results(plan.clone(), page_records);
            replays.push(replay_with_bound(&store, &t, &poll, bound, label, workflow).await);
        }
        let [in_one_part, in_parts] = [&replays[0], &replays[1]];
        assert_eq!(in_parts, in_one_part, "seed {seed}");
        let fired = vec![Job::FireTimer(FireTimer { seq: 1 })];
        let first_run = [live, vec![fired]].concat();
        assert_eq!(in_parts.jobs, job_names(&first_run), "seed {seed}");
    }
    // The seeds cover every position, every kind of peeked result in the completion before the
    // wait, and a chunked replay that waits after a task with no command.
    assert_eq!(positions.len(), 3, "{positions:?}");
    assert_eq!(peeked.len(), 3, "{peeked:?}");
    assert!(chunked_after_no_command > 0);
}

// The server sends a long History in pages: the poll response holds the first page and the rest
// are fetched, or on a cache miss all of them are fetched from the start. A marker in a later page
// also holds only its count and digest, so the replay must read its Records.
#[tokio::test]
async fn a_replay_reads_the_records_of_a_marker_in_a_later_page_of_history() {
    let store = store(&["s"]).await;
    fill(&store, "s", 6).await;
    // Each Workflow Task reads one Record, so each marker covers a one-Record page.
    let (live, t, whole) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let first_run = [live, vec![vec![Job::FireTimer(FireTimer { seq: 1 })]]].concat();
    let events = whole.history.clone().unwrap().events;
    let markers = recorded_markers(&events).len();
    // A History page ends before the completion of task 2 or task 4. The server writes a
    // completion in a later batch than the task's started event, and a page holds whole batches.
    let completions: Vec<usize> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| event.event_type() == EventType::WorkflowTaskCompleted)
        .map(|(at, _)| at)
        .collect();
    let (at, later) = (completions[1], completions[3]);
    assert!(recorded_markers(&events[later..]).len() >= 2);
    let continued = |events: &[HistoryEvent]| GetWorkflowExecutionHistoryResponse {
        next_page_token: vec![1],
        ..page(events)
    };
    let mut polled = whole.clone();
    polled.history = Some(History {
        events: events[..at].to_vec(),
    });
    polled.next_page_token = vec![1];
    let (sticky, _) = poll_for_last_task(&t, whole, Path::CacheMiss);
    let fetched_from_the_start = vec![continued(&events[..later]), page(&events[later..])];
    let fetched_after_the_poll = vec![continued(&events[at..later]), page(&events[later..])];
    let layouts = [
        ("two pages", sticky, fetched_from_the_start),
        ("three pages", polled, fetched_after_the_poll),
    ];
    let workflow = read_with_a_timer_at_each_page(1);
    for (label, task, pages) in layouts {
        let before = store.reads().len();
        let poll = (task, pages);
        let replayed =
            replay_with_bound(&store, &t, &poll, usize::MAX, label.to_string(), workflow).await;
        assert_eq!(replayed.jobs, job_names(&first_run), "{label}");
        // The replay read the Records of each marker from the Store once.
        assert_eq!(store.reads().len() - before, markers, "{label}");
    }
}

// The server reads a query's state and its History separately, so the History can include Workflow
// Tasks newer than the snapshot. The replay for the query must read those tasks' markers too.
#[rstest::rstest]
#[case::one_part(usize::MAX)]
#[case::bounded_parts(1)]
#[tokio::test]
async fn a_query_reads_markers_from_history_newer_than_its_snapshot(#[case] bound: usize) {
    let store = store(&["s"]).await;
    fill(&store, "s", 6).await;
    let (live, t, whole) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let mut query = query_before(&whole, t.current_event_id() - 3);
    let events = query.history.as_ref().unwrap().events.clone();
    let markers = recorded_markers(&events).len();
    let completions: Vec<usize> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| event.event_type() == EventType::WorkflowTaskCompleted)
        .map(|(at, _)| at)
        .collect();
    let (first, second) = (completions[1], completions[3]);
    query.previous_started_event_id = 3;
    query.history = Some(History {
        events: events[..first].to_vec(),
    });
    query.next_page_token = vec![1];
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(query)];
    opts.legacy_queries = 1;
    opts.served = None;
    opts.configure =
        Box::new(move |wc| wc.stream_runtimes.read_bounds.max_task_record_bytes = bound);
    opts.pages = vec![
        GetWorkflowExecutionHistoryResponse {
            next_page_token: vec![1],
            ..page(&events[first..second])
        },
        page(&events[second..]),
    ];
    let before = store.reads().len();
    let replay = start(t, opts);
    let mut jobs = vec![];
    let drive = async {
        loop {
            let activation = replay.worker.poll_workflow_activation().await.unwrap();
            if evicted(&replay.worker, &activation).await {
                break;
            }
            let is_query = matches!(activation.jobs[0].variant, Some(Job::QueryWorkflow(_)));
            if !is_query {
                if jobs.is_empty() {
                    assert!(store.reads().len() - before < markers);
                }
                jobs.push(jobs_of(&activation));
            }
            respond(
                &replay.worker,
                &activation,
                read_with_a_timer_at_each_page(1),
            )
            .await;
            if is_query {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The query did not finish");
    replay.worker.drain_pollers_and_shutdown_ref().await;
    let answers = replay.answers.lock().clone();
    assert!(matches!(answers.as_slice(), [(_, None)]), "{answers:?}");
    assert_eq!(job_names(&jobs), job_names(&live));
    assert_eq!(store.reads().len() - before, markers);
}

/// What the Workflow Task after the first page holds.
#[derive(Clone, Copy, Debug)]
enum NoJob {
    /// A Signal, at which Workflow code upserts a search attribute. History keeps chunking on.
    Upsert,
    /// No event, with chunking off.
    EmptyUnchunked,
}

/// Returns Workflow code that reads Stream `s` one Record at a time. On the first page it appends
/// to Stream `a` and continues reading once the append resolves. On a Signal it upserts a search
/// attribute. It ends as `read_with_a_timer_at_each_page` does, with timer 1.
fn reads_and_upserts() -> impl FnMut(&WorkflowActivation) -> Vec<Command> {
    let mut after_first = None;
    move |activation| {
        let mut commands = vec![];
        for job in &activation.jobs {
            match &job.variant {
                Some(Job::InitializeWorkflow(_)) => {
                    commands.push(paged(read(1, "s", &[], Duration::ZERO), 1));
                }
                Some(Job::SignalWorkflow(_)) => {
                    let fields = HashMap::from([("k".to_string(), Payload::default())]);
                    let search_attributes = Some(SearchAttributes {
                        indexed_fields: fields,
                    });
                    commands.push(UpsertWorkflowSearchAttributes { search_attributes }.into());
                }
                Some(Job::ResolveStreamRead(result)) => match next_read(result) {
                    Some(next) if result.seq == 1 => {
                        after_first = Some(next);
                        commands.push(append(1, "a"));
                    }
                    Some(next) => commands.push(paged(next, 1)),
                    None => commands.push(timer(1)),
                },
                Some(Job::ResolveStreamAppend(_)) => {
                    commands.extend(after_first.take().map(|next| paged(next, 1)));
                }
                Some(Job::FireTimer(_)) => commands.push(complete()),
                _ => {}
            }
        }
        commands
    }
}

// A replay reads its Records in parts, and a completion waits for the part the next Workflow Task
// needs. A task with no job for Workflow code has no activation to complete, so the completion
// before it waits instead. Here the first page's append is unfinished until task 4, so tasks 2 and
// 3 complete at their heartbeat, and task 3 has no job.
#[rstest::rstest]
#[case::upsert(NoJob::Upsert)]
#[case::empty(NoJob::EmptyUnchunked)]
#[tokio::test]
async fn a_replay_goes_on_after_a_task_with_no_job_before_the_next_part(#[case] no_job: NoJob) {
    let store = store(&["s", "a"]).await;
    fill(&store, "s", 2).await;
    store.hold(Op::Append);
    let mut opts = StartOpts::new(&store);
    opts.chunking_off = matches!(no_job, NoJob::EmptyUnchunked);
    let held = store.clone();
    opts.served = Some(Box::new(move |number, t| {
        if number == 1 && matches!(no_job, NoJob::Upsert) {
            t.add_we_signaled("go", vec![]);
        }
        if number == 3 {
            held.release();
        }
        Some(next_task(t))
    }));
    let run = start(history(Duration::from_secs(1)), opts);
    let mut workflow = reads_and_upserts();
    loop {
        let activation = run.worker.poll_workflow_activation().await.unwrap();
        let ended = ends(&activation);
        let commands = workflow(&activation);
        let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
        run.worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
        if ended {
            break;
        }
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent.lock().clone();
    // At each heartbeat the append is still unfinished, so the completion has an append marker
    // with no entry.
    let (task_2, task_3) = match no_job {
        NoJob::Upsert => (
            vec![
                CommandType::UpsertWorkflowSearchAttributes,
                CommandType::RecordMarker,
            ],
            vec![CommandType::RecordMarker],
        ),
        NoJob::EmptyUnchunked => (
            vec![CommandType::RecordMarker],
            vec![CommandType::RecordMarker],
        ),
    };
    assert_eq!(command_types(&sent[1]), task_2);
    assert_eq!(command_types(&sent[2]), task_3);
    let mut t = run.history.lock().clone();
    fire_last_timer(&mut t);
    let whole = next_task(&mut t);
    // The first read marker is a part of its own, and the next one comes after the two tasks with
    // no page.
    let markers = recorded_markers(&whole.history.as_ref().unwrap().events);
    assert_eq!(markers.len(), 2, "{markers:?}");
    let poll = (whole, vec![]);
    let mut replays = vec![];
    for bound in [usize::MAX, markers[0].0 as usize] {
        let label = format!("{no_job:?} bound {bound}");
        replays.push(replay_with_bound(&store, &t, &poll, bound, label, reads_and_upserts()).await);
    }
    assert_eq!(replays[0], replays[1]);
}

// A Store panic while a replay reads a later part fails the Workflow Task and evicts the run, which
// releases the completion waiting for that part.
#[tokio::test]
async fn a_replay_read_panic_releases_the_completion_waiting_for_its_page() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let (_, t, whole) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(whole)];
    opts.fails = 1;
    opts.configure = Box::new(|wc| wc.stream_runtimes.read_bounds.max_task_record_bytes = 1);
    let replay = start(t, opts);
    let workflow = read_with_a_timer_at_each_page(1);
    let drive = drive_until_evicted(&replay.worker, |activation| {
        // Initialization already holds the first page, so its completion waits for the next one.
        store.panic_once(Op::Read);
        workflow(activation)
    });
    let (jobs, reason) = tokio::time::timeout(Duration::from_secs(10), drive)
        .await
        .expect("The completion still waits for the failed replay read");
    assert_eq!(jobs.len(), 1);
    assert_eq!(reason, Some(EvictionReason::PaginationOrHistoryFetch));
    let failed = replay.failed.lock().clone();
    let [(cause, message)] = failed.as_slice() else {
        panic!("Expected a failure of the replaying task, got {failed:?}");
    };
    assert_eq!(
        *cause,
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    );
    assert!(message.contains("test Store panic"), "{message}");
    replay.worker.drain_pollers_and_shutdown_ref().await;
}

#[derive(Clone, Copy, Debug)]
enum Nondeterminism {
    FoundByCore,
    ReportedByLang,
}

// When lang fails the Workflow during a replay, the next Workflow Task isn't applied, so the
// completion waits for no Records. Nondeterminism that Core finds itself only shows up while
// applying the next task, which needs the next part.
#[rstest::rstest]
#[case::found_by_core(Nondeterminism::FoundByCore)]
#[case::reported_by_lang(Nondeterminism::ReportedByLang)]
#[tokio::test]
async fn a_replay_fails_the_workflow_with_the_next_part_unread(
    #[case] nondeterminism: Nondeterminism,
) {
    let store = store(&["s"]).await;
    fill(&store, "s", 4).await;
    let (_, t, whole) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let mut runs = vec![];
    // With parts of one marker, the first completion of the replay waits for the second part.
    for bound in [usize::MAX, 1] {
        let mut opts = StartOpts::new(&store);
        opts.responses = vec![ResponseType::Raw(whole.clone())];
        let label = format!("{nondeterminism:?} bound {bound}");
        opts.label = label.clone();
        opts.configure = Box::new(move |wc| {
            fails_workflow_for_nondeterminism(wc);
            wc.stream_runtimes.read_bounds.max_task_record_bytes = bound;
        });
        let reads = store.reads().len();
        let replay = start(t.clone(), opts);
        let mut jobs = vec![];
        let drive = async {
            while let Ok(activation) = replay.worker.poll_workflow_activation().await {
                let run_id = activation.run_id.clone();
                if evicted(&replay.worker, &activation).await {
                    break;
                }
                jobs.push(jobs_of(&activation));
                let first = matches!(activation.jobs[0].variant, Some(Job::InitializeWorkflow(_)));
                let commands = read_with_a_timer_at_each_page(1)(&activation);
                let completion = match nondeterminism {
                    Nondeterminism::FoundByCore if first => {
                        WorkflowActivationCompletion::empty(run_id)
                    }
                    Nondeterminism::FoundByCore => {
                        WorkflowActivationCompletion::from_cmds(run_id, commands)
                    }
                    _ if first => {
                        let cause = Some(WorkflowTaskFailedCause::NonDeterministicError);
                        WorkflowActivationCompletion::fail(run_id, Default::default(), cause)
                    }
                    _ => WorkflowActivationCompletion::from_cmds(run_id, commands),
                };
                replay
                    .worker
                    .complete_workflow_activation(completion)
                    .await
                    .unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(30), drive)
            .await
            .unwrap_or_else(|_| panic!("{label}: the replay hung"));
        replay.worker.drain_pollers_and_shutdown_ref().await;
        let sent: Vec<Vec<CommandType>> = replay.sent().iter().map(command_types).collect();
        runs.push((job_names(&jobs), sent, store.reads().len() - reads));
        let message = replay
            .sent()
            .iter()
            .flat_map(|sent| &sent.commands)
            .find_map(|command| match command.attributes.as_ref()? {
                Attributes::FailWorkflowExecutionCommandAttributes(fail) => {
                    Some(fail.failure.as_ref()?.message.clone())
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("{label}: the Workflow didn't fail"));
        // After lang's failure the next task isn't applied, so the Workflow fails with lang's
        // error, which, unlike Core's own, has no message.
        let applied_next_task = !message.is_empty();
        let applies_next_task = matches!(nondeterminism, Nondeterminism::FoundByCore);
        assert_eq!(applied_next_task, applies_next_task, "{label}: {message}");
    }
    let fails_the_workflow = vec![vec![CommandType::FailWorkflowExecution]];
    assert_eq!(runs[0].1, fails_the_workflow);
    assert_eq!(runs[1].0, runs[0].0);
    assert_eq!(runs[1].1, fails_the_workflow);
    // Core finds the error while applying the next task, which needed the second part.
    let reads = match nondeterminism {
        Nondeterminism::FoundByCore => [4, 2],
        Nondeterminism::ReportedByLang => [4, 1],
    };
    assert_eq!([runs[0].2, runs[1].2], reads);
}

/// A Workflow Task or query on its way to a run, with the indexes of its first reads among the
/// Store's requests.
struct InFlight {
    reads: std::ops::Range<usize>,
    /// The activation outstanding when the task comes back, or `None` if it comes back only after
    /// every earlier task has its result.
    at: Option<usize>,
}

// Each Workflow Task or query for an uncached run reads the first part of the run's Records before
// the run exists. The first task to come back creates the run, and the others meet it while it
// replays or later. Every task still gets its result, and every run replays the first run's jobs.
#[tokio::test]
async fn two_tasks_of_a_run_that_is_not_cached_each_get_their_result() {
    let (mut during_a_replay, mut ahead_during_a_replay, mut read_again) = (0, 0, 0);
    for seed in 0..200 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        let store = store(&["s"]).await;
        let page_records = rng.random_range(1..=3);
        fill(&store, "s", page_records * rng.random_range(2..=6)).await;
        let (live, mut t, _) = first_run_with_a_timer_at_each_page(&store, page_records).await;
        // Another Worker took timer 1's task and started timer 2. The server hands out a query
        // before a timer fires, while no Workflow Task is pending.
        let before_timer_1 = t.current_event_id() - 3;
        t.add_workflow_task_completed();
        let started = t.add_timer_started("2".to_string());
        let before_timer_2 = t.current_event_id();
        t.add_timer_fired(started, "2".to_string());
        let last = next_task(&mut t);
        let markers = recorded_markers(&last.history.as_ref().unwrap().events);
        // The first part holds the Records of one, some or all markers.
        let first_part = rng.random_range(1..=markers.len());
        let bound = markers[..first_part]
            .iter()
            .map(|(recorded, _)| recorded)
            .sum::<u64>() as usize;
        // The last Workflow Task and one or two queries, or two or three queries. One query may
        // predate timer 1, so a run it creates hasn't seen that timer's task. Each task is paired
        // with the number of activations its replay produces.
        let has_workflow_task = rng.random_bool(0.6);
        let queries = rng.random_range(2..=3) - usize::from(has_workflow_task);
        let has_early_query = rng.random_bool(0.3);
        let mut tasks: Vec<(PollWorkflowTaskQueueResponse, usize)> = (0..queries)
            .map(|query| match has_early_query && query == 0 {
                true => (query_before(&last, before_timer_1), live.len() + 1),
                false => (query_before(&last, before_timer_2), live.len() + 2),
            })
            .collect();
        if has_workflow_task {
            tasks.push((last.clone(), live.len() + 2));
        }
        // The seed picks the order in which the tasks' first reads end, and which activation of
        // the first task is outstanding when each other task comes back.
        for last in (1..tasks.len()).rev() {
            tasks.swap(last, rng.random_range(0..=last));
        }
        let activations_of_first = tasks[0].1;
        let mut at: Vec<Option<usize>> = (1..tasks.len())
            .map(|_| {
                rng.random_bool(0.6)
                    .then(|| rng.random_range(0..activations_of_first))
            })
            .collect();
        at.sort_by_key(|at| at.unwrap_or(usize::MAX));
        // A task with History the run hasn't seen evicts the run, which still answers the query
        // it's replaying for.
        let seen_by_first = tasks[0].0.previous_started_event_id;
        let is_ahead = |(task, _): &(PollWorkflowTaskQueueResponse, usize)| {
            task.previous_started_event_id > seen_by_first
        };
        let replays_at = |at: &Option<usize>| at.is_some_and(|at| at + 1 < activations_of_first);
        ahead_during_a_replay += tasks[1..]
            .iter()
            .zip(&at)
            .filter(|(task, at)| is_ahead(task) && replays_at(at))
            .count();
        during_a_replay += at.iter().flatten().count();

        store.gate_reads(true);
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let mut opts = StartOpts::new(&store);
        opts.tasks = Some(receiver);
        opts.served = None;
        // A Worker has one task slot per cached run, and up to three tasks arrive.
        opts.cache = 3;
        opts.legacy_queries = queries;
        opts.label = format!("seed {seed}");
        opts.configure = Box::new(move |wc| {
            wc.stream_runtimes.read_bounds.max_task_record_bytes = bound;
            // Each first part reads all its markers concurrently.
            wc.stream_runtimes.read_bounds.replay_concurrency = 64;
            // A read waiting at the gate must not count as an unanswered try.
            change_settings(wc, |s| s.try_deadline = Duration::from_secs(600));
        });
        let run = start(t.clone(), opts);
        // Tasks are taken only once lang polls for an activation.
        let mut first = Box::pin(run.worker.poll_workflow_activation());
        assert!(futures_util::poll!(&mut first).is_pending());
        let mut first = Some(first);
        let mut in_flight = VecDeque::new();
        let (count, before) = (tasks.len(), store.reads().len());
        let at = iter::once(None).chain(at);
        for ((task, _), at) in tasks.into_iter().zip(at) {
            let from = store.requests().len();
            let reads = from..from + first_part;
            sender.send(task).unwrap();
            store
                .wait_until(|store| store.requests().len() == reads.end)
                .await;
            in_flight.push_back(InFlight { reads, at });
        }
        store.gate_reads(false);

        // The jobs of each activation of each run, and the tasks that came back.
        let mut runs = vec![vec![]];
        let (mut back, mut activations) = (0, 0);
        let results = |run: &Run| run.answers.lock().len() + run.sent().len();
        loop {
            if results(&run) == back {
                let Some(next) = in_flight.pop_front() else {
                    break;
                };
                store.let_go(next.reads);
                back += 1;
            }
            let poll = async {
                match first.take() {
                    Some(first) => first.await,
                    None => run.worker.poll_workflow_activation().await,
                }
            };
            let activation = (tokio::time::timeout(Duration::from_secs(30), poll).await)
                .unwrap_or_else(|_| panic!("seed {seed}: a task got no activation"))
                .unwrap();
            if evicted(&run.worker, &activation).await {
                runs.push(vec![]);
                continue;
            }
            // A task that comes back now meets the run before this activation completes.
            let is_due = |next: &InFlight| next.at.is_some_and(|at| at <= activations);
            while in_flight.front().is_some_and(is_due) {
                let next = in_flight.pop_front().unwrap();
                let passed = store.reads_let_go() + next.reads.len();
                store.let_go(next.reads);
                store
                    .wait_until(|store| store.reads_let_go() == passed)
                    .await;
                back += 1;
            }
            activations += 1;
            runs.last_mut().unwrap().push(jobs_of(&activation));
            respond(&run.worker, &activation, |activation| {
                match &activation.jobs[0].variant {
                    Some(Job::FireTimer(fired)) if fired.seq == 1 => vec![timer(2)],
                    _ => read_with_a_timer_at_each_page(page_records)(activation),
                }
            })
            .await;
        }
        let answers = run.answers.lock().clone();
        assert_eq!(answers.len(), queries, "seed {seed}");
        let failed = answers.iter().any(|(_, failure)| failure.is_some());
        assert!(!failed, "seed {seed}: {answers:?}");
        assert_eq!(run.failed.lock().clone(), [], "seed {seed}");
        let completes = vec![CommandType::CompleteWorkflowExecution];
        let sent: Vec<Vec<CommandType>> = run.sent().iter().map(command_types).collect();
        assert_eq!(
            sent,
            vec![completes; usize::from(has_workflow_task)],
            "seed {seed}"
        );
        let fired = |seq| vec![Job::FireTimer(FireTimer { seq })];
        let first_run = [live, vec![fired(1), fired(2)]].concat();
        let is_query = |jobs: &&Vec<Job>| matches!(jobs[..], [Job::QueryWorkflow(_)]);
        for jobs in &runs {
            let replayed: Vec<&Vec<Job>> = jobs.iter().filter(|jobs| !is_query(jobs)).collect();
            let of_first_run: Vec<&Vec<Job>> = first_run.iter().take(replayed.len()).collect();
            assert_eq!(replayed, of_first_run, "seed {seed}");
        }
        // A task that meets a run drops the Records it read, so if that run left the cache before
        // taking the task, the task reads its first part again to create the next run.
        let reads = store.reads();
        let first_parts = reads[before..]
            .iter()
            .filter(|read| read.after_offset.is_empty());
        read_again += first_parts.count() - count;
        // The Worker must still serve another run, which shows no Core thread panicked.
        let other = history(Duration::from_secs(60));
        sender.send(task_of(&other)).unwrap();
        loop {
            let activation = run.worker.poll_workflow_activation().await.unwrap();
            let run_id = activation.run_id.clone();
            let init = matches!(activation.jobs[0].variant, Some(Job::InitializeWorkflow(_)));
            let completion = WorkflowActivationCompletion::empty(run_id);
            let _ = run.worker.complete_workflow_activation(completion).await;
            if init {
                break;
            }
        }
        run.worker.drain_pollers_and_shutdown_ref().await;
    }
    // Some tasks met a run that was still replaying, some evicted it, and some created the next
    // run.
    assert!(
        during_a_replay > 0 && ahead_during_a_replay > 0 && read_again > 0,
        "{during_a_replay} {ahead_during_a_replay} {read_again}"
    );
}

/// The replay read that the Store leaves unanswered.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Unanswered {
    /// The first part, which a Workflow Task reads before its run exists.
    TheFirstPart,
    /// A later part, which a completion of the run is waiting for.
    ALaterPart,
}

// A replay reads its Records outside the stage every poll passes through, which handles one poll or
// History fetch at a time here, so an unresponsive Store holds up only the Workflows that read it.
#[rstest::rstest]
#[case(Unanswered::TheFirstPart)]
#[case(Unanswered::ALaterPart)]
#[tokio::test]
async fn a_poll_passes_while_a_replay_waits_for_a_store(#[case] unanswered: Unanswered) {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let (_, t, whole) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let reads = store.reads().len();
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.served = None;
    opts.cache = 2;
    opts.configure = Box::new(|wc| {
        wc.stream_runtimes.read_bounds.max_task_record_bytes = 1;
        // A read the Store holds must not count as an unanswered try.
        change_settings(wc, |s| s.try_deadline = Duration::from_secs(600));
    });
    let run = start(t, opts);
    let workflow = read_with_a_timer_at_each_page(1);
    tasks.send(whole).unwrap();
    let mut next = Box::pin(run.worker.poll_workflow_activation());
    let mut waiting = None;
    if unanswered == Unanswered::TheFirstPart {
        store.hold(Op::Read);
        assert!(futures_util::poll!(&mut next).is_pending());
    } else {
        // The completion of the first activation waits for the second part.
        let init = next.await.unwrap();
        store.hold(Op::Read);
        let commands = workflow(&init);
        let completion = WorkflowActivationCompletion::from_cmds(init.run_id, commands);
        let mut completion = Box::pin(run.worker.complete_workflow_activation(completion));
        assert!(futures_util::poll!(&mut completion).is_pending());
        waiting = Some(completion);
        next = Box::pin(run.worker.poll_workflow_activation());
    }
    store.wait_until(|store| store.reads().len() > reads).await;
    // A Workflow with no Stream call still gets its Workflow Task.
    let other = history(Duration::from_secs(60));
    tasks.send(task_of(&other)).unwrap();
    let activation = tokio::time::timeout(Duration::from_secs(30), next)
        .await
        .expect("The poll waited for the Store")
        .unwrap();
    assert_eq!(activation.run_id, other.get_orig_run_id());
    let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, vec![complete()]);
    run.worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    // Once the Store answers, the replay runs to the end.
    store.release();
    if let Some(completion) = waiting {
        completion.await.unwrap();
    }
    while run.sent().len() < 2 {
        let activation = run.worker.poll_workflow_activation().await.unwrap();
        respond(&run.worker, &activation, workflow).await;
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// During a replay, a completion can wait for the Records of its own Workflow Task. A failed History
// fetch for another task of the same run, here a query, doesn't fail that completion, so its task
// continues.
#[tokio::test]
async fn a_failed_fetch_of_another_task_fails_no_completion_that_waits_for_records() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let (_, t, whole) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let reads = store.reads().len();
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.served = None;
    opts.failed_fetches = 1;
    opts.configure = Box::new(|wc| {
        wc.stream_runtimes.read_bounds.max_task_record_bytes = 1;
        // A read the Store holds must not count as an unanswered try.
        change_settings(wc, |s| s.try_deadline = Duration::from_secs(600));
    });
    let mut run = start(t, opts);
    let workflow = read_with_a_timer_at_each_page(1);
    tasks.send(whole.clone()).unwrap();
    // The completion of the first activation waits for the second part.
    let init = run.worker.poll_workflow_activation().await.unwrap();
    store.hold(Op::Read);
    let commands = workflow(&init);
    let completion = WorkflowActivationCompletion::from_cmds(init.run_id, commands);
    let mut completion = Box::pin(run.worker.complete_workflow_activation(completion));
    assert!(futures_util::poll!(&mut completion).is_pending());
    store.wait_until(|store| store.reads().len() > reads).await;
    // The server hands out a query for the run, as it does after the Workflow is terminated. The
    // query holds the first page of its History, and fetching the next page fails.
    let mut query = query_before(&whole, i64::MAX);
    query.history.as_mut().unwrap().events.truncate(2);
    query.next_page_token = vec![1];
    tasks.send(query).unwrap();
    drop(tasks);
    run.all_taken.take().unwrap().await.unwrap();
    store.release();
    completion.await.unwrap();
    // The replay runs to the end of the task, which completes, and then the run leaves the cache.
    // The query is dropped, since the server refuses a Workflow Task failure for its token.
    run.drive(workflow).await;
    assert_eq!(run.sent().len(), 1);
    assert_eq!(run.failed.lock().clone(), []);
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A replay reads its Records on the Worker's runtime, as a live call does, so a Store read that
// blocks its thread doesn't hold up completions of other Workflows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_that_keeps_its_thread_in_a_replay_holds_up_no_other_workflow() {
    let store = store(&["s"]).await;
    fill(&store, "s", 1).await;
    let (_, t, whole) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.served = None;
    opts.cache = 2;
    let run = start(t, opts);
    // The other Workflow has an activation outstanding when the replay starts reading.
    let other = history(Duration::from_secs(60));
    tasks.send(task_of(&other)).unwrap();
    let activation = run.worker.poll_workflow_activation().await.unwrap();
    store.block_reads();
    tasks.send(whole).unwrap();
    store.wait_until(|store| store.blocked_reads() == 1).await;
    let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, vec![complete()]);
    let completed = run.worker.complete_workflow_activation(completion);
    let completed = tokio::time::timeout(Duration::from_secs(30), completed).await;
    store.unblock();
    completed
        .expect("The completion waited for the Store")
        .unwrap();
    while run.sent().len() < 2 {
        let activation = run.worker.poll_workflow_activation().await.unwrap();
        respond(&run.worker, &activation, read_with_a_timer_at_each_page(1)).await;
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

/// Returns Workflow code that reads two pages of one Record of Stream `s` in its first Workflow
/// Task, starts timer 1 at the second page, and completes once timer 1 fires.
fn two_pages_then_a_timer(activation: &WorkflowActivation) -> Vec<Command> {
    if let Some(Job::InitializeWorkflow(_)) = &activation.jobs[0].variant {
        return vec![paged(read(1, "s", &[], Duration::ZERO), 1)];
    }
    if fires_a_last_timer(activation) {
        return vec![complete()];
    }
    results(activation)
        .filter_map(|result| match result.seq {
            1 => Some(paged(next_read(result)?, 1)),
            _ => page_of(result).map(|_| timer(1)),
        })
        .collect()
}

// The first Workflow Task of a replay peeks every read marker of a whole completion, so the first
// part must hold a whole task's Records. Here `max_task_record_bytes` lets a task deliver only one
// Record, so the second page waits for the next task and its marker goes in the next completion.
// The replay reads in parts of the same bound.
#[tokio::test]
async fn a_replay_reads_each_marker_that_the_first_look_ahead_peeks() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let bound = store
        .records("s")
        .iter()
        .map(|record| field_len(prost::Message::encoded_len(record)))
        .max()
        .unwrap();
    let mut opts = StartOpts::new(&store);
    opts.configure =
        Box::new(move |wc| wc.stream_runtimes.read_bounds.max_task_record_bytes = bound);
    let first = start(history(Duration::from_secs(60)), opts);
    let mut live = vec![];
    for _ in 0..3 {
        let activation = first.worker.poll_workflow_activation().await.unwrap();
        live.push(jobs_of(&activation));
        respond(&first.worker, &activation, two_pages_then_a_timer).await;
    }
    first.worker.drain_pollers_and_shutdown_ref().await;
    let mut t = first.history.lock().clone();
    fire_last_timer(&mut t);
    let whole = next_task(&mut t);
    let markers = recorded_markers(&whole.history.as_ref().unwrap().events);
    assert_eq!(markers.len(), 2, "{markers:?}");
    assert_ne!(markers[0].1, markers[1].1, "{markers:?}");
    let label = format!(
        "read markers {markers:?} (recorded bytes, completion), tasks and parts of {bound} bytes"
    );
    let replayed = replay_with_bound(
        &store,
        &t,
        &(whole, vec![]),
        bound,
        label.clone(),
        two_pages_then_a_timer,
    )
    .await;
    let first_run = [live, vec![vec![Job::FireTimer(FireTimer { seq: 1 })]]].concat();
    assert_eq!(replayed.jobs, job_names(&first_run), "{label}");
}

/// Describes each completion in `sent` by its command types and whether it forced a new Workflow
/// Task, for failure messages.
fn completions(sent: &[WorkflowTaskCompletion]) -> Vec<String> {
    sent.iter()
        .map(|sent| {
            let forced = sent.force_create_new_workflow_task;
            format!("{:?} forced {forced}", command_types(sent))
        })
        .collect()
}

/// Drives `run` with `workflow` until the run leaves the cache or `limit` passes. Returns whether
/// the run left the cache, and a failure message listing the jobs of each activation, each
/// completion, the History events and the number of Store reads.
async fn drive_for(
    run: &Run,
    limit: Duration,
    workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> (bool, String) {
    drive_for_or_until(run, limit, std::future::pending(), workflow).await
}

/// As [`drive_for`], but also stops once `until` resolves.
async fn drive_for_or_until(
    run: &Run,
    limit: Duration,
    until: impl Future<Output = ()>,
    mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> (bool, String) {
    let seen = std::cell::RefCell::new(vec![]);
    let watched = |activation: &WorkflowActivation| {
        let jobs: Vec<String> = activation
            .jobs
            .iter()
            .filter_map(|job| job.variant.as_ref().map(summary))
            .collect();
        seen.borrow_mut().push(jobs);
        workflow(activation)
    };
    let drive = async {
        tokio::select! {
            _ = run.drive(watched) => true,
            () = until => false,
        }
    };
    let left = tokio::time::timeout(limit, drive).await.unwrap_or(false);
    let completions = completions(&run.sent());
    let events: Vec<EventType> = run
        .history
        .lock()
        .get_full_history_info()
        .unwrap()
        .into_events()
        .iter()
        .map(HistoryEvent::event_type)
        .collect();
    let failed = run.failed.lock().clone();
    let sequence = format!(
        "activations {:?}, completions {completions:?}, failed tasks {failed:?}, History \
         {events:?}, {} reads of the Store",
        seen.borrow(),
        run.store.reads().len()
    );
    (left, sequence)
}

/// Returns the number of Records in the read result pages of `activation`, or `None` if it has no
/// page.
fn records_in(activation: &WorkflowActivation) -> Option<usize> {
    results(activation)
        .filter_map(page_of)
        .map(|page| page.records.len())
        .reduce(|sum, count| sum + count)
}

// A read sent alongside a command doesn't hold its Workflow Task open, so the task can complete
// while the read is unfinished. No later event arrives for the Workflow here, so the read must
// still deliver its page in a later task.
#[tokio::test]
async fn a_read_with_an_upsert_in_the_first_task_gets_its_page() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                let fields = HashMap::from([("k".to_string(), Payload::default())]);
                let search_attributes = Some(SearchAttributes {
                    indexed_fields: fields,
                });
                vec![
                    UpsertWorkflowSearchAttributes { search_attributes }.into(),
                    read(1, "s", &[], Duration::ZERO).into(),
                ]
            }
            _ if records_in(activation).is_some() => vec![complete()],
            _ => vec![],
        }
    };
    let (left, sequence) = drive_for(&run, Duration::from_secs(3), workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(left, "The read got no page: {sequence}");
}

// An Update handler's read also gets its page with no later event, as in
// `a_read_with_an_upsert_in_the_first_task_gets_its_page`, though accepting the Update sends the
// server a message rather than a command. The handler must receive its page and complete the
// Update.
#[tokio::test]
async fn a_read_of_an_update_handler_gets_its_page() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    t.add_timer_started("1".to_string());
    let mut update = next_task(&mut t);
    update.add_update_request("u", 6);
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(update)];
    let run = start(t, opts);
    let mut instance = None;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![timer(1)],
            Some(Job::DoUpdate(update)) => {
                instance = Some(update.protocol_instance_id.clone());
                let accepted = update_response::Response::Accepted(());
                vec![
                    update_response(activation, accepted),
                    read(1, "s", &[], Duration::ZERO).into(),
                ]
            }
            _ if records_in(activation).is_some() => {
                let completed = UpdateResponse {
                    protocol_instance_id: instance.clone().unwrap_or_default(),
                    response: Some(update_response::Response::Completed(Payload::default())),
                };
                vec![completed.into(), complete()]
            }
            _ => vec![],
        }
    };
    let (left, sequence) = drive_for(&run, Duration::from_secs(3), workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(left, "The Update handler got no page: {sequence}");
}

// Workflow code drains a Stream. Its last page arrives before the read limit but lang answers it
// after the limit, so the next read is a check. With no wait, the check's empty page ends the drain
// in the same task. With a wait, an empty page would make Workflow code read again immediately, so
// the read waits for the next task instead, and the completion doesn't force one. Read 1 waits on
// a held Stream, so the read limit stops its call, which tells the test that the limit is past.
#[rstest::rstest]
#[case::with_no_wait(Duration::ZERO)]
#[case::with_a_wait(Duration::from_secs(60))]
#[tokio::test]
async fn a_drain_that_crosses_the_read_limit_ends_with_no_wait(#[case] wait: Duration) {
    let store = store(&["s", "w"]).await;
    fill(&store, "s", 2).await;
    store.hold_stream("w");
    // Notified by a completion after which Core has nothing more to deliver: it asks for no new
    // Workflow Task and doesn't end the Workflow.
    let settled = Arc::new(Notify::new());
    let mut opts = StartOpts::new(&store);
    let notify = settled.clone();
    opts.eager = Some(Box::new(move |completion, t| {
        let forced = completion.force_create_new_workflow_task;
        let types = command_types(completion);
        if !forced && !types.contains(&CommandType::CompleteWorkflowExecution) {
            notify.notify_one();
        }
        (forced && completion.return_new_workflow_task).then(|| next_task(t))
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![
                read(1, "w", &[], Duration::from_secs(60)).into(),
                read(2, "s", &[], wait).into(),
            ],
            _ => results(activation)
                .filter(|result| result.seq != 1)
                .filter_map(|result| {
                    let page = page_of(result)?;
                    Some(match page.records.last() {
                        None => complete(),
                        Some(last) => read(result.seq + 1, "s", &last.offset, wait).into(),
                    })
                })
                .collect(),
        }
    };
    let mut seen: Vec<Vec<String>> = vec![];
    let mut ended = false;
    // The cut of read 1 takes one activation of its own.
    for _ in 0..5 {
        let poll = run.worker.poll_workflow_activation();
        let next = async {
            tokio::select! {
                activation = poll => activation.ok(),
                () = settled.notified() => None,
            }
        };
        let next = tokio::time::timeout(Duration::from_secs(30), next).await;
        let Some(activation) = next.expect("The run never settled") else {
            break;
        };
        if evicted(&run.worker, &activation).await {
            ended = true;
            break;
        }
        let jobs: Vec<String> = activation
            .jobs
            .iter()
            .filter_map(|job| job.variant.as_ref().map(summary))
            .collect();
        // Lang answers this page after the read limit.
        if records_in(&activation).is_some_and(|count| count > 0) {
            store
                .wait_until(|store| store.reads().iter().any(|read| read.stream_id == "w"))
                .await;
            store.wait_until(|store| store.pending_calls() == 0).await;
        }
        seen.push(jobs);
        respond(&run.worker, &activation, workflow).await;
    }
    let sent = run.sent();
    let completions = completions(&sent);
    let waits: Vec<bool> = store
        .reads()
        .iter()
        .filter(|read| read.stream_id == "s")
        .map(|read| read.wait.is_some())
        .collect();
    run.worker.drain_pollers_and_shutdown_ref().await;
    let first_page = seen
        .get(1)
        .is_some_and(|jobs| jobs.iter().any(|job| job.starts_with("read 2 2 ")));
    assert!(
        first_page,
        "The first page didn't come in the first task: {seen:?}"
    );
    let outcome = format!(
        "activations {seen:?}, completions {completions:?}, waits of the reads of the Store \
         {waits:?}"
    );
    // The read after the limit asks the Store not to wait.
    assert_eq!(waits, [!wait.is_zero(), false], "{outcome}");
    if wait.is_zero() {
        assert!(ended, "The drain got no last page: {outcome}");
    } else {
        assert!(!ended, "{outcome}");
        let [completion] = &sent[..] else {
            panic!("{outcome}");
        };
        assert!(!completion.force_create_new_workflow_task, "{outcome}");
        let entries: Vec<u32> = read_markers(completion)
            .iter()
            .flat_map(|marker| marker.reads.iter().map(|entry| entry.seq))
            .filter(|seq| *seq != 1)
            .collect();
        assert_eq!(entries, [2], "{outcome}");
    }
}

/// Returns the number of read entries in the read markers of `completion`, and whether any of them
/// is a failure.
fn read_entries(completion: &WorkflowTaskCompletion) -> (usize, bool) {
    let entries: Vec<StreamReadResult> = read_markers(completion)
        .into_iter()
        .flat_map(|marker| marker.reads)
        .collect();
    let failed = entries
        .iter()
        .any(|entry| matches!(entry.result, Some(stream_read_result::Result::Failure(_))));
    (entries.len(), failed)
}

// Workflow code drains a Stream one Record at a time. The first page is trimmed while the Store has
// more Records, and then the Store stops answering. The outage fails the Workflow Task, as in
// `a_read_outage_at_the_read_limit_fails_the_task`, rather than completing a task with an empty
// marker and forcing a new one each time the read time runs out while the read retries.
#[tokio::test]
async fn a_read_outage_after_a_cut_page_fails_the_task_and_forces_no_task() {
    let store = store(&["s"]).await;
    fill(&store, "s", 4).await;
    // The Store answers the first read only.
    store.hold(Op::Read);
    store.pass(Op::Read, 1);
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure =
        Box::new(|wc| change_settings(wc, |s| s.try_deadline = Duration::from_secs(1)));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        if let Some(Job::InitializeWorkflow(_)) = &activation.jobs[0].variant {
            return vec![paged(read(1, "s", &[], Duration::ZERO), 1)];
        }
        results(activation)
            .map(|result| match next_read(result) {
                Some(next) => paged(next, 1),
                None => complete(),
            })
            .collect()
    };
    // About eight read limits of 250 ms.
    let (_, sequence) = drive_for(&run, Duration::from_millis(2500), workflow).await;
    let sent = run.sent();
    let forced_empty = sent
        .iter()
        .filter(|completion| {
            completion.force_create_new_workflow_task
                && command_types(completion) == [CommandType::RecordMarker]
                && read_entries(completion).0 == 0
        })
        .count();
    let recorded_failure = sent.iter().any(|completion| read_entries(completion).1);
    let failed = run.failed.lock().clone();
    let outcome = format!(
        "{forced_empty} forced completions with an empty read marker, a read marker with a \
         failure: {recorded_failure}, failed tasks {failed:?}. {sequence}"
    );
    assert!(forced_empty == 0 && !recorded_failure, "{outcome}");
    let [(cause, message)] = &failed[..] else {
        panic!("{outcome}");
    };
    assert_eq!(
        *cause,
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    );
    // The task fails at the check before the completion, which went unanswered past its deadline
    // (`read_check_deadline`).
    let expected = format!(
        "StreamStoreUnavailable: read of Stream \"s\" on Store \"{STORE}\": \
         stream_store_unavailable: The Store gave no answer in 1s"
    );
    assert_eq!(*message, expected, "{outcome}");
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A Workflow Task delivers at most `max_task_read_results` read results (2 here), and a read past
// that budget starts in the next task. Workflow code reads an empty Stream in a no-wait loop with
// no other work, so after the first task's results only the held-back read is unfinished. The
// completion must still force the next task, and a replay produces the same jobs.
#[tokio::test]
async fn a_read_that_the_result_budget_holds_back_forces_the_next_task() {
    const BOUND: u32 = 2;
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.configure =
        Box::new(|wc| wc.stream_runtimes.read_bounds.max_task_read_results = BOUND as usize);
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, "s", &[], Duration::ZERO).into()],
            _ if results(activation).any(|result| result.seq > BOUND) => vec![complete()],
            _ => results(activation)
                .map(|result| read(result.seq + 1, "s", &[], Duration::ZERO).into())
                .collect(),
        }
    };
    let live = tokio::time::timeout(Duration::from_secs(10), run.drive(workflow)).await;
    let sent = run.sent();
    let completions = completions(&sent);
    let live = live.unwrap_or_else(|_| panic!("The Workflow didn't complete: {completions:?}"));
    let seqs = |completion: &WorkflowTaskCompletion| -> Vec<u32> {
        read_markers(completion)
            .iter()
            .flat_map(|marker| marker.reads.iter().map(|entry| entry.seq))
            .collect()
    };
    let [first, second] = &sent[..] else {
        panic!("{completions:?}");
    };
    assert_eq!(seqs(first), (1..=BOUND).collect::<Vec<u32>>());
    assert!(first.force_create_new_workflow_task, "{completions:?}");
    assert_eq!(seqs(second), [BOUND + 1]);
    assert!(!second.force_create_new_workflow_task, "{completions:?}");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.replay(workflow).await, live);
}

/// Returns Workflow code that reads Stream `s` with `read` in its first Workflow Task. On a page
/// with Records it starts timer 1 and continues reading with `read`, and it completes on the next
/// page.
fn reads_on_with_a_timer(
    read: impl Fn(u32, &[u8]) -> ReadStream + Copy,
) -> impl Fn(&WorkflowActivation) -> Vec<Command> + Copy {
    move |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![read(1, &[]).into()],
        _ => results(activation)
            .filter_map(|result| {
                let page = page_of(result)?;
                Some(match (result.seq, page.records.last()) {
                    (1, Some(last)) => vec![timer(1), read(2, &last.offset).into()],
                    _ => vec![complete()],
                })
            })
            .flatten()
            .collect(),
    }
}

// The runtime trims a page at its `max_bytes` while the Store has more Records, so the read from
// the end of that page has Records to deliver, and the completion with the timer forces a new
// Workflow Task. That task's first activation delivers the next page.
#[tokio::test]
async fn a_page_cut_by_bytes_with_more_records_forces_the_next_task() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let one = store
        .records("s")
        .iter()
        .map(|record| field_len(prost::Message::encoded_len(record)))
        .max()
        .unwrap();
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let workflow = reads_on_with_a_timer(move |seq, after_offset| ReadStream {
        max_bytes: one as i64,
        ..read(seq, "s", after_offset, Duration::ZERO)
    });
    let live = run.drive(workflow).await;
    let sent = run.sent();
    assert!(sent[0].force_create_new_workflow_task, "{sent:?}");
    let names: Vec<Vec<String>> = live
        .iter()
        .map(|jobs| jobs.iter().map(summary).collect())
        .collect();
    assert!(names[1][0].starts_with("read 1 1 "), "{names:?}");
    assert!(names[2][0].starts_with("read 2 1 "), "{names:?}");
    assert_eq!(names.len(), 3, "{names:?}");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.replay(workflow).await, live);
}

// A Workflow Task delivers at most `max_task_record_bytes` of Records, and a page over that budget
// waits for the next task. The completion forces that task, and its first activation delivers the
// page.
#[tokio::test]
async fn a_held_page_forces_the_next_task_and_comes_first_in_it() {
    let store = store(&["a", "b"]).await;
    fill(&store, "a", 1).await;
    fill(&store, "b", 1).await;
    let one = store
        .records("a")
        .iter()
        .chain(&store.records("b"))
        .map(|record| field_len(prost::Message::encoded_len(record)))
        .max()
        .unwrap();
    let mut opts = StartOpts::new(&store);
    opts.configure = Box::new(move |wc| wc.stream_runtimes.read_bounds.max_task_record_bytes = one);
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![
                read(1, "a", &[], Duration::ZERO).into(),
                read(2, "b", &[], Duration::ZERO).into(),
            ],
            _ if results(activation).any(|result| result.seq == 2) => vec![complete()],
            _ => vec![timer(1)],
        }
    };
    let live = run.drive(workflow).await;
    let names: Vec<Vec<String>> = live
        .iter()
        .map(|jobs| jobs.iter().map(summary).collect())
        .collect();
    let sent = run.sent();
    assert!(sent[0].force_create_new_workflow_task, "{names:?}");
    assert!(
        command_types(&sent[0]).contains(&CommandType::StartTimer),
        "{names:?}"
    );
    assert!(names[1][0].starts_with("read 1 1 "), "{names:?}");
    assert_eq!(names[2].len(), 1, "{names:?}");
    assert!(names[2][0].starts_with("read 2 1 "), "{names:?}");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.replay(workflow).await, live);
}

// A read with a wait on a Stream that never receives a Record never makes a completion force a new
// Workflow Task. Before each completion with a timer the read gets a check, which finds no Record,
// so the read starts again in the task the timer creates.
#[tokio::test]
async fn a_read_of_an_idle_stream_forces_no_task_over_several_tasks() {
    const TASKS: usize = 4;
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.eager = Some(Box::new(|completion, t| {
        let starts_a_timer = command_types(completion).contains(&CommandType::StartTimer);
        starts_a_timer.then(|| {
            fire_last_timer(t);
            next_task(t)
        })
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                vec![read(1, "s", &[], Duration::from_secs(60)).into(), timer(1)]
            }
            Some(Job::FireTimer(fired)) if (fired.seq as usize) < TASKS => {
                vec![timer(fired.seq + 1)]
            }
            _ => vec![complete()],
        }
    };
    let (left, sequence) = drive_for(&run, Duration::from_secs(5), workflow).await;
    assert!(left, "{sequence}");
    let sent = run.sent();
    assert_eq!(sent.len(), TASKS + 1, "{sequence}");
    let forced = sent
        .iter()
        .filter(|c| c.force_create_new_workflow_task)
        .count();
    assert_eq!(forced, 0, "{sequence}");
    let checks = store
        .reads()
        .iter()
        .filter(|read| read.wait.is_none())
        .count();
    assert_eq!(checks, TASKS, "{sequence}");
    assert!(
        sent.iter().all(|c| read_markers(c).is_empty()),
        "{sequence}"
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A completion with a query answer always forces a new Workflow Task. An unfinished read in that
// task leaves one read marker with no entry, so a replay with chunking on doesn't merge the task
// into the next one.
#[tokio::test]
async fn a_forced_completion_with_an_open_read_and_no_result_has_one_empty_marker() {
    let store = store(&["s"]).await;
    let t = history(Duration::from_secs(60));
    let mut task = hist_to_poll_resp(&t, "fake_wf_id", ResponseType::AllHistory).resp;
    let question = WorkflowQuery {
        query_type: "q".to_string(),
        ..Default::default()
    };
    task.queries.insert("q1".to_string(), question);
    let mut opts = StartOpts::new(&store);
    opts.responses = vec![ResponseType::Raw(task)];
    // The server sends no other task, so nothing follows the first completion.
    let completed = Arc::new(Notify::new());
    let notify = completed.clone();
    opts.eager = Some(Box::new(move |_, _| {
        notify.notify_one();
        None
    }));
    let run = start(t, opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                vec![read(1, "s", &[], Duration::from_secs(60)).into()]
            }
            Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
            _ => vec![],
        }
    };
    let limit = Duration::from_secs(30);
    let (_, sequence) = drive_for_or_until(&run, limit, completed.notified(), workflow).await;
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sequence}");
    };
    assert!(completion.force_create_new_workflow_task, "{sequence}");
    assert_eq!(completion.query_responses.len(), 1, "{sequence}");
    assert_eq!(
        command_types(completion),
        [CommandType::RecordMarker],
        "{sequence}"
    );
    assert_eq!(
        read_markers(completion),
        [StreamReadMarkerData::default()],
        "{sequence}"
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A replay starts no live read, so the read time counts from the end of the replay, and the read
// in the live task waits on the Store for most of it. `ReadLimit`'s own test pins that the time
// counts from the end of the replay and not from the start of the task.
#[tokio::test]
async fn the_read_limit_counts_from_the_end_of_the_replay() {
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(after_timer_1(), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![timer(1)],
            Some(Job::FireTimer(_)) => vec![read(1, "s", &[], Duration::from_secs(60)).into()],
            _ => vec![complete()],
        }
    };
    let replayed = run.worker.poll_workflow_activation().await.unwrap();
    assert!(replayed.is_replaying);
    respond(&run.worker, &replayed, workflow).await;
    let live = run.worker.poll_workflow_activation().await.unwrap();
    assert!(!live.is_replaying);
    respond(&run.worker, &live, workflow).await;
    let cut = run.worker.poll_workflow_activation().await.unwrap();
    let [Job::ResolveStreamRead(result)] = &jobs_of(&cut)[..] else {
        panic!("{cut:?}");
    };
    assert!(page_of(result).unwrap().wait_cut);
    respond(&run.worker, &cut, workflow).await;
    let waits: Vec<Option<Duration>> = store
        .reads()
        .iter()
        .map(|read| read.wait.map(|wait| wait.try_into().unwrap()))
        .collect();
    let [Some(wait)] = waits[..] else {
        panic!("{waits:?}");
    };
    assert!(
        wait > Duration::from_millis(150) && wait < Duration::from_millis(250),
        "{wait:?}"
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A Worker's replays read Records for at most `REPLAY_READ_RUNS` runs at a time, which bounds the
// Records the Worker holds for them. The test overrides that bound.
#[rstest::rstest]
#[case::one_run_at_a_time(1)]
#[case::two_runs_at_a_time(2)]
#[tokio::test]
async fn the_replays_of_a_worker_read_for_a_bounded_number_of_runs(#[case] runs: usize) {
    let store = store(&["s"]).await;
    fill(&store, "s", 1).await;
    let (_, t, first) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let (_, _, second) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let reads = store.reads().len();
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.served = None;
    opts.cache = 2;
    opts.configure = Box::new(move |wc| wc.stream_runtimes.read_bounds.replay_read_runs = runs);
    let run = start(t, opts);
    store.hold(Op::Read);
    tasks.send(first).unwrap();
    tasks.send(second).unwrap();
    drop(tasks);
    // A poll drives the replays, so the test watches the Store while a poll is pending. The Store
    // holds the replay reads until as many as the bound allows have come.
    let watch = async {
        store
            .wait_until(|store| store.reads().len() == reads + runs)
            .await;
        store.release();
    };
    let ((), activation) = tokio::join!(watch, run.worker.poll_workflow_activation());
    let mut activation = Some(activation.unwrap());
    let mut completed = HashSet::new();
    while completed.len() < 2 {
        let activation = match activation.take() {
            Some(activation) => activation,
            None => run.worker.poll_workflow_activation().await.unwrap(),
        };
        if fires_a_last_timer(&activation) {
            completed.insert(activation.run_id.clone());
        }
        respond(&run.worker, &activation, read_with_a_timer_at_each_page(1)).await;
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(store.most_pending_calls(), runs);
}

// A read with no Store name goes to the runtime under the empty name. Its marker records the empty
// name, and a replay reads from that runtime.
#[tokio::test]
async fn a_read_with_no_store_name_reads_the_store_under_the_empty_name_and_replays_from_it() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let mut opts = StartOpts::new(&store);
    opts.configure = Box::new(the_store_under_the_empty_name);
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                let mut nameless = read(1, "s", &[], Duration::ZERO);
                nameless.stream.as_mut().unwrap().store.clear();
                vec![nameless.into()]
            }
            _ => vec![complete()],
        }
    };
    let live = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(records_of(&live), store.records("s"));
    let stores: Vec<String> = run
        .sent()
        .iter()
        .flat_map(read_markers)
        .flat_map(|marker| marker.reads.into_iter().map(|entry| entry.store))
        .collect();
    assert_eq!(stores, [""]);
    let mut opts = StartOpts::new(&store);
    opts.replay = true;
    opts.configure = Box::new(the_store_under_the_empty_name);
    let replay = start(run.history.lock().clone(), opts);
    let (replayed, evicted) = drive_until_evicted(&replay.worker, workflow).await;
    assert_eq!(evicted, Some(EvictionReason::LangRequested), "{replayed:?}");
    assert_eq!(replayed, live);
    replay.worker.drain_pollers_and_shutdown_ref().await;
}

// A Workflow Task delivers at most 16 MiB of Records. A Record of exactly that size reaches
// Workflow code, and one byte more fails the read with `stream_unsupported`. Replay matches.
#[rstest::rstest]
#[tokio::test]
async fn workflow_reads_respect_the_hard_record_byte_limit(#[values(0, 1)] over: usize) {
    fn statuses(jobs: &[Vec<Job>]) -> Vec<&resolve_stream_read::Status> {
        jobs.iter()
            .flatten()
            .filter_map(|job| match job {
                Job::ResolveStreamRead(read) => read.status.as_ref(),
                _ => None,
            })
            .collect()
    }
    let store = store(&["s"]).await;
    let limit = 16 * 1024 * 1024;
    // At this size the payload lengths use four-byte varints. Measure the framing with
    // the same Producer and offset width the Store will return.
    let sample = StreamRecord {
        offset: vec![0; 8],
        producer: client(),
        body: Some(Payload {
            data: vec![0; limit],
            ..Default::default()
        }),
    };
    let overhead = field_len(sample.encoded_len()) - limit;
    drop(sample);
    append_sized(&store, "s", limit + over - overhead).await;
    let stored = store.records("s");
    assert_eq!(field_len(stored[0].encoded_len()), limit + over);
    let configure = || {
        let mut opts = StartOpts::new(&store);
        let store = store.clone();
        opts.configure = Box::new(move |wc| {
            let runtime = StreamRuntime::new(store, StoreLimits::UNBOUNDED);
            wc.stream_runtimes =
                StreamRuntimes::new([(STORE.to_string(), Arc::new(runtime))]).unwrap();
        });
        opts
    };
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![read(1, "s", &[], Duration::ZERO).into()],
        _ => vec![complete()],
    };
    let run = start(history(Duration::from_secs(60)), configure());
    let jobs = run.drive(workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let results = statuses(&jobs);
    match (over, results.as_slice()) {
        (0, [resolve_stream_read::Status::Page(page)]) => assert_eq!(page.records, stored),
        (1, [resolve_stream_read::Status::Failed(error)]) => {
            assert!(error.message.contains("16777216-byte Workflow Task limit"));
            assert!(format!("{:?}", error.failure_info).contains("stream_unsupported"));
        }
        _ => panic!("the task must deliver exactly one read result"),
    }
    let mut opts = configure();
    opts.replay = true;
    let replay = start(run.history.lock().clone(), opts);
    let replay_jobs = replay.drive(workflow).await;
    replay.worker.drain_pollers_and_shutdown_ref().await;
    let replay_results = statuses(&replay_jobs);
    assert!(replay_results == results, "replay changed the read result");
}

// A heartbeat that fires while lang holds an activation closes the Workflow Task to reads. A read
// Workflow code issues in reply can't start then, so the completion must ask for the next Workflow
// Task, which delivers the read's page.
//
// Nothing outside the run sees the heartbeat fire. Local Activity 2 times out 1 s into the
// Workflow Task, after the heartbeat at 800 ms, and Core then sends lang a cancel for it. So lang
// holds the activation until that cancel comes.
#[tokio::test]
async fn a_read_issued_after_a_heartbeat_gets_its_page_in_the_next_task() {
    let store = store(&["s"]).await;
    fill(&store, "s", 1).await;
    let started = Instant::now();
    let run = start(history(Duration::from_secs(1)), StartOpts::new(&store));
    let worker = &run.worker;
    let init = worker.poll_workflow_activation().await.unwrap();
    respond(worker, &init, |_| {
        let Command::ScheduleLocalActivity(mut timing_out) = local_activity(2) else {
            unreachable!("The helper schedules a Local Activity");
        };
        timing_out.start_to_close_timeout = Some(Duration::from_secs(1).try_into().unwrap());
        timing_out.retry_policy = Some(RetryPolicy {
            maximum_attempts: 1,
            ..Default::default()
        });
        vec![local_activity(1), timing_out.into()]
    })
    .await;
    let mut tasks = vec![];
    for _ in 0..2 {
        tasks.push(worker.poll_activity_task().await.unwrap());
    }
    let local = tasks
        .into_iter()
        .find(|task| matches!(&task.variant, Some(activity_task::Variant::Start(start)) if start.activity_id == "1"))
        .expect("Local Activity 1 started");
    let finished = ActivityTaskCompletion {
        task_token: local.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    worker.complete_activity_task(finished).await.unwrap();
    let resolved = worker.poll_workflow_activation().await.unwrap();
    // The heartbeat is due 800 ms into the Workflow Task.
    let heartbeat = started + Duration::from_millis(800);
    assert!(
        Instant::now() < heartbeat,
        "The heartbeat came before the activation"
    );
    let cancel = worker.poll_activity_task().await.unwrap();
    assert!(
        matches!(cancel.variant, Some(activity_task::Variant::Cancel(_))),
        "{cancel:?}"
    );
    let cancelled = ActivityTaskCompletion {
        task_token: cancel.task_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    };
    worker.complete_activity_task(cancelled).await.unwrap();
    respond(worker, &resolved, |_| {
        vec![read(1, "s", &[], Duration::ZERO).into()]
    })
    .await;
    let workflow: Workflow = |activation| match &activation.jobs[0].variant {
        Some(Job::ResolveStreamRead(_)) => vec![complete()],
        _ => vec![],
    };
    let drive = tokio::time::timeout(Duration::from_secs(10), run.drive(workflow));
    let live = drive.await.expect("The read never got its page");
    run.worker.drain_pollers_and_shutdown_ref().await;
    let sent = run.sent();
    // Had the heartbeat not closed the task, the read would have run in the first one.
    assert_eq!(sent.len(), 2);
    assert!(sent[0].force_create_new_workflow_task);
    assert_eq!(read_markers(&sent[0]), []);
    let pages: Vec<usize> = live
        .iter()
        .flatten()
        .filter_map(|job| match job {
            Job::ResolveStreamRead(read) => page_of(read).map(|page| page.records.len()),
            _ => None,
        })
        .collect();
    assert_eq!(pages, [1]);
}

// Replaying Workflow code that reads from another offset than History has is a nondeterminism
// error.
#[tokio::test]
async fn a_replayed_read_from_another_offset_is_a_nondeterminism_error() {
    let store = store(&["s"]).await;
    fill(&store, "s", 2).await;
    let reader = |after_offset: Vec<u8>| {
        move |activation: &WorkflowActivation| match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                vec![read(1, "s", &after_offset, Duration::ZERO).into()]
            }
            _ => vec![complete()],
        }
    };
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    run.drive(reader(vec![])).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    let mut opts = StartOpts::new(&store);
    opts.replay = true;
    let replay = start(run.history.lock().clone(), opts);
    let offset = store.records("s")[0].offset.clone();
    let (_, evicted) = drive_until_evicted(&replay.worker, reader(offset)).await;
    replay.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(evicted, Some(EvictionReason::Nondeterminism));
}
