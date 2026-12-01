//! The Stream reads of Workflow code, through a Worker on a mock server. These tests need the real
//! machinery of a Worker, such as the completion of a task while a read runs, or a replay.
//! Workflow code starts each page after the last Record it received.

use super::*;
use std::collections::HashSet;
use temporalio_common::protos::{
    constants::STREAM_READ_MARKER_NAME,
    coresdk::{
        ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        external_data::{
            StreamReadMarkerData, StreamReadPage, StreamReadResult, stream_read_result,
        },
        workflow_activation::{ResolveStreamRead, StreamPage, resolve_stream_read},
        workflow_commands::{self, UpsertWorkflowSearchAttributes},
    },
    temporal::api::common::v1::SearchAttributes,
};
use temporalio_streams::{
    proto::{AppendRecord, AppendRecordsRequest, ClientProducer, StreamRecord},
    record::field_len,
};

fn client() -> Option<Producer> {
    Some(Producer {
        kind: Some(ProducerKind::Client(ClientProducer {
            namespace: NAMESPACE.to_string(),
            id: "test".to_string(),
        })),
    })
}

/// Appends `count` Records to the Stream `id` as a client. The data of each is its place in the
/// Stream.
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
    store.append_records(append, String::new()).await.unwrap();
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
    store.append_records(append, String::new()).await.unwrap();
}

/// Returns the read of the page of the Stream `id` after `after_offset`, which waits `wait` for a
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

/// Returns the data of each read marker of `completion`, in order.
fn read_markers(completion: &WorkflowTaskCompletion) -> Vec<StreamReadMarkerData> {
    (completion.commands.iter())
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
    (activation.jobs.iter())
        .map(|job| job.variant.clone().unwrap())
        .collect()
}

/// Returns the results of reads in `activation`.
fn results(activation: &WorkflowActivation) -> impl Iterator<Item = &ResolveStreamRead> {
    (activation.jobs.iter()).filter_map(|job| match &job.variant {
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

/// Returns the read that goes on after the page of `read`, with the next seq. Returns `None` if
/// the read gave no Record, or the last one of its Stream, so Workflow code stops reading.
fn next_read(read: &ResolveStreamRead, wait: Duration) -> Option<ReadStream> {
    let last = page_of(read)?.records.last()?;
    Some(self::read(read.seq + 1, "s", &last.offset, wait))
}

/// Returns true if `activation` has the result of a read after which Workflow code stops reading.
fn ends(activation: &WorkflowActivation) -> bool {
    results(activation).any(|read| next_read(read, Duration::ZERO).is_none())
}

/// Returns the Records that each page of `jobs` gave, in order.
fn records_of(jobs: &[Vec<Job>]) -> Vec<StreamRecord> {
    (jobs.iter().flatten())
        .filter_map(|job| match job {
            Job::ResolveStreamRead(read) => page_of(read),
            _ => None,
        })
        .flat_map(|page| page.records.clone())
        .collect()
}

// A read result and a Local Activity result that arrive while one activation is outstanding go in
// the next activation with one index. The read result goes first, as an append result does, and a
// replay with chunking on or off gives the same activations.
#[tokio::test]
async fn a_read_result_goes_before_a_local_activity_result_of_its_activation() {
    let store = store(&["a", "s"]).await;
    fill(&store, "s", 1).await;
    store.gate_reads(true);
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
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
    // The append answers at once. The Local Activity and the gated read have no result yet.
    let first = worker.poll_workflow_activation().await.unwrap();
    live.push(jobs_of(&first));
    // Both results must arrive before that activation completes. Each input reaches the run in the
    // order that it was sent, and the Store sends its answer as soon as the read passes the gate.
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
    let indexes: Vec<u64> = (read_markers(&sent[0]).iter())
        .flat_map(|marker| marker.reads.iter().map(|read| read.activation_index))
        .collect();
    assert_eq!(indexes, [2]);
    assert_eq!(with_events(&run.replay(workflow).await), live);
}

/// What keeps a read from an answer.
#[derive(Clone, Copy, Debug, PartialEq)]
enum NoAnswer {
    /// The Store holds the read.
    StoreHolds,
    /// The Stream has no Record when Workflow code starts a timer with the read. The Record comes
    /// once the task completed.
    WithATimer,
}

// At the read limit of its task, a read with no answer gives a page with no Record that ends at
// its `after_offset`, with `wait_cut`. A command for the server waits for one check of a read with
// a wait. A check with no Record parks the read, so the task completes with no new task, and the
// read starts again in the next task, which the timer makes.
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
            wait_until(|| !run.sent().is_empty()).await;
            fill(&store, "s", 1).await;
        }
    };
    // The heartbeat of each task is at 48 s.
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
            let wait: Duration = (store.reads()[0].wait).unwrap().try_into().unwrap();
            assert!(
                wait > Duration::ZERO && wait < Duration::from_millis(250),
                "{wait:?}"
            );
        }
        NoAnswer::WithATimer => {
            // The task completes at once, so the check takes the place of the read that it
            // didn't send yet. It parks the read, and the completion asks for no new task.
            assert_eq!(command_types(&sent[0]), [CommandType::StartTimer]);
            assert!(!sent[0].force_create_new_workflow_task);
            let waits: Vec<bool> = (store.reads().iter())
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

/// Where a read meets a Store in an outage.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Outage {
    /// Each try fails with `StoreUnavailable`, and the read limit comes.
    AtTheReadLimit,
    /// The Store holds each read, and the check before the completion of a timer gets no answer
    /// by its deadline.
    AtACheck,
}

// A read marker has the same 1 MiB bound as an append marker. Each failed read has a Store message
// of 4 KiB, so about 247 results fill one marker. The read result budget of the task is raised
// above the reads of the case over the bound, which has enough for several markers.
#[rstest::rstest]
#[case::under_the_bound(240, false)]
#[case::over_the_bound(1200, true)]
#[tokio::test]
async fn a_read_marker_over_1_mib_fails_its_task(#[case] reads: u32, #[case] over: bool) {
    const BOUND: usize = 1024 * 1024;
    let store = store(&[]).await;
    let refused = StreamError::invalid_argument("x".repeat(4096));
    store.fail(Op::Read, refused, usize::MAX);
    let mut opts = StartOpts::new(&store);
    opts.fails = usize::from(over);
    opts.configure = Box::new(|wc| wc.stream_runtimes.settings.max_task_read_results = 2000);
    let run = start(history(Duration::from_secs(60)), opts);
    let mut results = 0;
    let workflow = |activation: &WorkflowActivation| {
        let mut commands: Vec<Command> = vec![];
        for job in &activation.jobs {
            match &job.variant {
                Some(Job::InitializeWorkflow(_)) => {
                    let read = |seq: u32| ReadStream {
                        seq,
                        stream: Some(stream(&format!("s{seq}"))),
                        ..Default::default()
                    };
                    commands.extend((1..=reads).map(|seq| read(seq).into()));
                }
                Some(Job::ResolveStreamRead(_)) => results += 1,
                _ => {}
            }
        }
        if results == reads {
            commands.push(complete());
        }
        commands
    };
    let driven = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow)).await;
    driven.expect("The run never ended");
    let failed = run.failed.lock().clone();
    let sizes: Vec<usize> = run.sent().iter().flat_map(marker_sizes).collect();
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
        // The task that the marker failed sent no completion.
        assert_eq!(sizes, Vec::<usize>::new());
    } else {
        assert_eq!(failed, []);
        assert_eq!(results, reads);
        let entries: usize = (run.sent().iter().flat_map(read_markers))
            .map(|marker| marker.reads.len())
            .sum();
        assert_eq!(entries, reads as usize);
        assert!(sizes.iter().all(|size| *size <= BOUND), "{sizes:?}");
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A read outage fails the task as an append outage does, at the read limit and at a check. So
// Workflow code gets no `StoreUnavailable`, History keeps no failure of the read, and the task
// asks for no new task.
#[rstest::rstest]
#[case(Outage::AtTheReadLimit)]
#[case(Outage::AtACheck)]
#[tokio::test]
async fn a_read_outage_at_a_decision_point_fails_the_task(#[case] case: Outage) {
    let store = store(&["s"]).await;
    fill(&store, "s", 1).await;
    match case {
        Outage::AtTheReadLimit => {
            let down = StreamError::store_unavailable("The Store is down");
            store.fail(Op::Read, down, usize::MAX);
        }
        Outage::AtACheck => store.hold(Op::Read),
    }
    let mut opts = StartOpts::new(&store);
    opts.fails = 1;
    opts.configure = Box::new(|wc| {
        wc.stream_runtimes.settings.read_check_deadline = Duration::from_millis(200);
    });
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                let mut commands = vec![read(1, "s", &[], Duration::from_secs(60)).into()];
                if case == Outage::AtACheck {
                    commands.push(timer(1));
                }
                commands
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
    let error = match case {
        Outage::AtTheReadLimit => "The Store is down",
        Outage::AtACheck => "The Store gave no answer in 200ms",
    };
    let expected = format!(
        "StreamStoreUnavailable: read of Stream \"s\" on Store \"{STORE}\": \
         stream_store_unavailable: {error}"
    );
    assert_eq!(*message, expected, "{sequence}");
    assert!(run.sent().is_empty(), "{sequence}");
    run.worker.drain_pollers_and_shutdown_ref().await;
}

/// What a Store does with a read that doesn't wait.
#[derive(Clone, Copy, Debug, PartialEq)]
enum NoWait {
    /// The Store answers after the read limit of the task.
    AnswersLate,
    /// The Store never answers, and each try ends at a try deadline before the read limit.
    NeverAnswers,
}

// Only the Store can say that a Stream has no Record after the offset of a read that doesn't
// wait. So the read limit doesn't end such a read while its try waits for the answer. The read
// then holds the task no longer, and before the completion stops it, it gets a check, whose answer
// the task gives. A read whose last try failed fails the task at the read limit.
#[rstest::rstest]
#[case(NoWait::AnswersLate)]
#[case(NoWait::NeverAnswers)]
#[tokio::test]
async fn a_read_with_no_wait_gets_the_answer_of_the_store(#[case] case: NoWait) {
    let store = store(&["s"]).await;
    fill(&store, "s", 2).await;
    store.hold(Op::Read);
    let mut opts = StartOpts::new(&store);
    opts.fails = usize::from(case == NoWait::NeverAnswers);
    opts.configure = Box::new(move |wc| {
        wc.stream_runtimes.settings.try_deadline = match case {
            NoWait::AnswersLate => Duration::from_millis(300),
            NoWait::NeverAnswers => Duration::from_millis(100),
        };
    });
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, "s", &[], Duration::ZERO).into()],
            _ => vec![complete()],
        }
    };
    let (live, sequence) = match case {
        NoWait::AnswersLate => {
            let release = async {
                tokio::time::sleep(Duration::from_millis(400)).await;
                store.release();
            };
            let drive = tokio::time::timeout(Duration::from_secs(30), run.drive(workflow));
            let (live, ()) = tokio::join!(drive, release);
            (live.expect("The read never ended"), String::new())
        }
        NoWait::NeverAnswers => (
            vec![],
            drive_for(&run, Duration::from_secs(5), workflow).await.1,
        ),
    };
    let sent = run.sent();
    let failed = run.failed.lock().clone();
    match case {
        NoWait::AnswersLate => {
            // The first task passed its read limit with no command, and the check before its
            // completion got the page.
            assert_eq!(
                command_types(&sent[0]),
                [
                    CommandType::RecordMarker,
                    CommandType::CompleteWorkflowExecution
                ],
                "{sequence}"
            );
            let [marker] = &read_markers(&sent[0])[..] else {
                panic!("{sequence}");
            };
            let page = recorded_page(&marker.reads[0]).unwrap();
            assert_eq!(page.record_count, 2, "{sequence}");
            let waits: Vec<bool> = (store.reads().iter())
                .map(|read| read.wait.is_some())
                .collect();
            assert_eq!(waits, [false, false], "{sequence}");
            assert_eq!(failed, [], "{sequence}");
        }
        NoWait::NeverAnswers => {
            let [(_, message)] = &failed[..] else {
                panic!("{sequence}");
            };
            assert!(
                message.ends_with("stream_store_unavailable: The Store gave no answer in 100ms"),
                "{message}"
            );
            assert!(sent.is_empty(), "{sequence}");
        }
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
    store.release();
    if case == NoWait::AnswersLate {
        assert_eq!(run.replay(workflow).await, live);
    }
}

/// Fires the timer that the History of `t` started last.
fn fire_last_timer(t: &mut TestHistoryBuilder) {
    let events = t.get_full_history_info().unwrap().into_events();
    let started = (events.iter().rev()).find_map(|event| match &event.attributes {
        Some(history_event::Attributes::TimerStartedEventAttributes(timer)) => {
            Some((event.event_id, timer.timer_id.clone()))
        }
        _ => None,
    });
    let (started, id) = started.unwrap();
    t.add_timer_fired(started, id);
}

/// Answers a forced completion with the next task. Answers one that starts a timer other than
/// timer 1 with the firing of that timer and the next task, since Core asks for no new task for a
/// read that it knows of no Record for.
fn page_server() -> Eager {
    Box::new(|completion, t| {
        if completion.force_create_new_workflow_task {
            return Some(next_task(t));
        }
        let timers: Vec<&str> = (completion.commands.iter())
            .filter_map(|command| match &command.attributes {
                Some(Attributes::StartTimerCommandAttributes(timer)) => Some(&*timer.timer_id),
                _ => None,
            })
            .collect();
        // A completion that also starts timer 1 ends the reads, and the test fires timer 1.
        let fires = timers.iter().any(|id| *id != "1") && !timers.contains(&"1");
        fires.then(|| {
            fire_last_timer(t);
            next_task(t)
        })
    })
}

/// Returns true if `activation` fires a timer that isn't the timer of a page. A page timer has the
/// offset of a Record as its seq, which is far above the seq of each other timer.
fn fires_a_last_timer(activation: &WorkflowActivation) -> bool {
    (activation.jobs.iter())
        .any(|job| matches!(&job.variant, Some(Job::FireTimer(fired)) if fired.seq < 1 << 20))
}

/// Returns Workflow code that reads Stream `s` in pages of `page_records` Records. At each page it
/// starts a timer and the next read, so the task completes while that read runs, and each task
/// gives one page. Once a read gives no Record it starts timer 1, and it completes once timer 1
/// fires.
fn read_with_a_timer_at_each_page(
    page_records: usize,
) -> impl Fn(&WorkflowActivation) -> Vec<Command> + Copy {
    // The offset of a page's last Record gives its timer a seq of its own.
    let seq = |offset: &[u8]| u64::from_be_bytes(offset.try_into().unwrap());
    let page = move |read: ReadStream| -> Command {
        ReadStream {
            max_records: page_records as i32,
            ..read
        }
        .into()
    };
    move |activation| match &activation.jobs[0].variant {
        Some(Job::QueryWorkflow(_)) => answer(activation).into_iter().collect(),
        Some(Job::InitializeWorkflow(_)) => vec![page(read(1, "s", &[], Duration::ZERO))],
        _ if fires_a_last_timer(activation) => vec![complete()],
        _ => (results(activation))
            .flat_map(|result| match next_read(result, Duration::ZERO) {
                Some(next) => vec![timer(seq(&next.after_offset) as u32), page(next)],
                None => vec![timer(1)],
            })
            .collect(),
    }
}

/// Runs `read_with_a_timer_at_each_page` until a read gives no Record. Returns the jobs of each
/// activation, and the History that the run wrote, to which it adds the firing of timer 1 and the
/// next task. The next task comes last, with the whole History.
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

/// Turns workflow task chunking on or off for the replay of `t`, by the flags of its first
/// completion. The other flags of that completion stay.
fn set_chunking(t: &mut TestHistoryBuilder, chunking: bool) {
    let flag = CoreInternalFlags::DisableWorkflowTaskChunking as u32;
    let first = (t.get_full_history_info().unwrap().into_events().iter())
        .find_map(|event| match &event.attributes {
            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(a)) => {
                a.sdk_metadata.clone()
            }
            _ => None,
        })
        .unwrap_or_default();
    let core: Vec<CoreInternalFlags> = CoreInternalFlags::all_except_too_high()
        .filter(|known| {
            let known = *known as u32;
            match known == flag {
                true => !chunking,
                false => first.core_used_flags.contains(&known),
            }
        })
        .collect();
    t.set_flags_first_wft(&core, &first.lang_used_flags);
}

/// Why a replay never joins a task to the next one.
#[derive(Clone, Copy, Debug, PartialEq)]
enum NeverJoined {
    /// History has the flag that turns chunking off.
    ChunkingOff,
    /// The task has a command event.
    WithACommand,
}

// A replay joins a forced task with no command event to the next task only with chunking on. So a
// forced completion with an open call and no result records no marker with no entry when its task
// has a command event, or when History turns chunking off.
#[rstest::rstest]
#[case(NeverJoined::ChunkingOff)]
#[case(NeverJoined::WithACommand)]
#[tokio::test]
async fn a_forced_completion_records_pending_writes_even_when_replay_keeps_the_task_boundary(
    #[case] case: NeverJoined,
) {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let started = t.add_timer_started("1".to_string());
    t.add_timer_fired(started, "1".to_string());
    t.add_workflow_task_scheduled_and_started();
    set_chunking(&mut t, case == NeverJoined::WithACommand);
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(t, opts);
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![timer(1)],
            _ if case == NeverJoined::WithACommand => vec![append(1, "s"), timer(2)],
            _ => vec![append(1, "s")],
        }
    };
    let replayed = run.worker.poll_workflow_activation().await.unwrap();
    respond(&run.worker, &replayed, workflow).await;
    let fired = run.worker.poll_workflow_activation().await.unwrap();
    store.hold(Op::Append);
    respond(&run.worker, &fired, workflow).await;
    run.worker.request_workflow_eviction(&fired.run_id);
    assert_eq!(run.drive(|_| vec![]).await.len(), 0);
    let sent = run.sent();
    let [last] = &sent[..] else {
        panic!("{sent:?}");
    };
    assert!(last.force_create_new_workflow_task);
    let types = match case {
        NeverJoined::ChunkingOff => vec![CommandType::RecordMarker],
        NeverJoined::WithACommand => vec![CommandType::StartTimer, CommandType::RecordMarker],
    };
    assert_eq!(command_types(last), types);
    let origin = super::markers(last)[0].pending_origin.unwrap();
    assert_eq!(origin.workflow_task_id, 3);
    run.worker.drain_pollers_and_shutdown_ref().await;
    store.release();
}

// A replay reads its Records on the Worker's runtime, as a live call does. So a Store whose read
// keeps its thread holds up no completion of another Workflow.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_that_keeps_its_thread_in_a_replay_holds_up_no_other_workflow() {
    let store = store(&["s"]).await;
    fill(&store, "s", 1).await;
    let (_, t, whole) = first_run_with_a_timer_at_each_page(&store, 1).await;
    let reads = store.reads().len();
    let (tasks, receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut opts = StartOpts::new(&store);
    opts.tasks = Some(receiver);
    opts.served = None;
    opts.cache = 2;
    let run = start(t, opts);
    // The other Workflow has an activation out when the replay starts to read.
    let other = history(Duration::from_secs(60));
    tasks.send(task_of(&other)).unwrap();
    let activation = run.worker.poll_workflow_activation().await.unwrap();
    store.block_reads();
    tasks.send(whole).unwrap();
    wait_until(|| store.reads().len() > reads).await;
    let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, vec![complete()]);
    let completed = run.worker.complete_workflow_activation(completion);
    let completed = tokio::time::timeout(Duration::from_secs(30), completed).await;
    store.unblock();
    (completed.expect("The completion waited for the Store")).unwrap();
    while run.sent().len() < 2 {
        let activation = run.worker.poll_workflow_activation().await.unwrap();
        respond(&run.worker, &activation, read_with_a_timer_at_each_page(1)).await;
    }
    run.worker.drain_pollers_and_shutdown_ref().await;
}

/// Drives `run` with `workflow` until the run leaves the cache or `limit` passes. Returns true if
/// the run left the cache, and the sequence of the run for a failure message: the jobs of each
/// activation, each completion, the events of History and the reads that the Store got.
async fn drive_for(
    run: &Run,
    limit: Duration,
    mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> (bool, String) {
    let seen = std::cell::RefCell::new(vec![]);
    let watched = |activation: &WorkflowActivation| {
        let jobs: Vec<String> = (activation.jobs.iter())
            .filter_map(|job| job.variant.as_ref().map(summary))
            .collect();
        seen.borrow_mut().push(jobs);
        workflow(activation)
    };
    let left = tokio::time::timeout(limit, run.drive(watched))
        .await
        .is_ok();
    let completions: Vec<String> = (run.sent().iter())
        .map(|sent| {
            let forced = sent.force_create_new_workflow_task;
            format!("{:?} forced {forced}", command_types(sent))
        })
        .collect();
    let events: Vec<EventType> = (run.history.lock().get_full_history_info().unwrap())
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

/// Returns the number of Records in the pages of read results of `activation`.
fn records_in(activation: &WorkflowActivation) -> Option<usize> {
    results(activation)
        .filter_map(page_of)
        .map(|page| page.records.len())
        .reduce(|sum, count| sum + count)
}

// A read in the same completion as a command doesn't hold the task. Here no later event comes for
// the Workflow, so the Records of the Stream must still reach the read.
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

// Workflow code waits for a Signal with a timeout. At the Signal it cancels the timer and reads in
// the same activation, so the completion has a command and the read doesn't hold the task. No
// later event comes, so the Records of the Stream must still reach the read.
#[tokio::test]
async fn a_read_with_a_timer_cancel_at_a_signal_gets_its_page() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let mut opts = StartOpts::new(&store);
    opts.eager = Some(Box::new(|completion, t| {
        if completion.force_create_new_workflow_task {
            return Some(next_task(t));
        }
        let starts_the_timer = command_types(completion).contains(&CommandType::StartTimer);
        starts_the_timer.then(|| {
            t.add_we_signaled("go", vec![]);
            next_task(t)
        })
    }));
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![timer(1)],
            Some(Job::SignalWorkflow(_)) => vec![
                workflow_commands::CancelTimer { seq: 1 }.into(),
                read(1, "s", &[], Duration::ZERO).into(),
            ],
            _ if records_in(activation).is_some() => vec![complete()],
            _ => vec![],
        }
    };
    let (left, sequence) = drive_for(&run, Duration::from_secs(3), workflow).await;
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(left, "The read got no page: {sequence}");
}

// An Update handler reads a Stream. The acceptance is a message for the server, so the read
// doesn't hold the task. No later event comes, so the handler must still get its page, and the
// Update must complete.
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

// Workflow code drains a Stream. Its last page comes before the read limit of the task, and lang
// answers after the limit with the next read, which is a check. With no wait the check's empty
// page ends the drain in the same task. With a wait an empty page would make Workflow code read
// again at once, so the check parks the read until the next task, and the completion asks for no
// new task.
#[rstest::rstest]
#[case::with_no_wait(Duration::ZERO)]
#[case::with_a_wait(Duration::from_secs(60))]
#[tokio::test]
async fn a_drain_that_crosses_the_read_limit_ends_with_no_wait(#[case] wait: Duration) {
    let store = store(&["s"]).await;
    fill(&store, "s", 2).await;
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, "s", &[], wait).into()],
            _ => (results(activation))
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
    for _ in 0..4 {
        let poll = run.worker.poll_workflow_activation();
        let Ok(Ok(activation)) = tokio::time::timeout(Duration::from_secs(3), poll).await else {
            break;
        };
        if evicted(&run.worker, &activation).await {
            ended = true;
            break;
        }
        let jobs: Vec<String> = (activation.jobs.iter())
            .filter_map(|job| job.variant.as_ref().map(summary))
            .collect();
        // The harness sets a read time of 250 ms, so lang answers the page after the limit.
        if records_in(&activation).is_some_and(|count| count > 0) {
            tokio::time::sleep(Duration::from_millis(600)).await;
        }
        seen.push(jobs);
        respond(&run.worker, &activation, workflow).await;
    }
    let sent = run.sent();
    let completions: Vec<String> = (sent.iter())
        .map(|sent| {
            let forced = sent.force_create_new_workflow_task;
            format!("{:?} forced {forced}", command_types(sent))
        })
        .collect();
    let waits: Vec<bool> = (store.reads().iter())
        .map(|read| read.wait.is_some())
        .collect();
    run.worker.drain_pollers_and_shutdown_ref().await;
    let first_page = seen
        .get(1)
        .is_some_and(|jobs| jobs.iter().any(|job| job.starts_with("read 1 2 ")));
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
        let entries: Vec<usize> = (read_markers(completion).iter())
            .map(|marker| marker.reads.len())
            .collect();
        assert_eq!(entries, [1], "{outcome}");
    }
}

/// Returns the read entries of the read markers of `completion`, and whether one of them has a
/// failure.
fn read_entries(completion: &WorkflowTaskCompletion) -> (usize, bool) {
    let entries: Vec<StreamReadResult> = (read_markers(completion).into_iter())
        .flat_map(|marker| marker.reads)
        .collect();
    let failed = (entries.iter())
        .any(|entry| matches!(entry.result, Some(stream_read_result::Result::Failure(_))));
    (entries.len(), failed)
}

// Workflow code drains a Stream one Record at a time. The runtime cut the first page while the
// Store had more, and then the Store gives no answer. A read outage fails the task as an append
// outage does, so Core must not make a new task with an empty marker at each read limit while the
// read tries again.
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
        Box::new(|wc| wc.stream_runtimes.settings.try_deadline = Duration::from_secs(1));
    let run = start(history(Duration::from_secs(60)), opts);
    let one = |seq, after_offset: &[u8]| -> Command {
        ReadStream {
            max_records: 1,
            ..read(seq, "s", after_offset, Duration::ZERO)
        }
        .into()
    };
    let workflow = move |activation: &WorkflowActivation| -> Vec<Command> {
        if let Some(Job::InitializeWorkflow(_)) = &activation.jobs[0].variant {
            return vec![one(1, &[])];
        }
        (results(activation))
            .map(
                |result| match page_of(result).and_then(|page| page.records.last()) {
                    Some(last) => one(result.seq + 1, &last.offset),
                    None => complete(),
                },
            )
            .collect()
    };
    // About eight read limits of 250 ms.
    let (_, sequence) = drive_for(&run, Duration::from_millis(2500), workflow).await;
    let sent = run.sent();
    let forced_empty = (sent.iter())
        .filter(|completion| {
            completion.force_create_new_workflow_task
                && command_types(completion) == [CommandType::RecordMarker]
                && read_entries(completion).0 == 0
        })
        .count();
    let recorded_failure = sent.iter().any(|completion| read_entries(completion).1);
    let failed = run.failed.lock().len();
    let outcome = format!(
        "{forced_empty} forced completions with an empty read marker, a read marker with a \
         failure: {recorded_failure}, {failed} failed tasks. {sequence}"
    );
    assert!(
        forced_empty == 0 && !recorded_failure && failed == 1,
        "{outcome}"
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A read with a wait is open when the Store goes down. A read outage fails the task as an append
// outage does, so Workflow code must get no `StoreUnavailable`, and History must keep no failure
// of the read.
#[tokio::test]
async fn a_read_outage_during_a_wait_fails_the_task() {
    let store = store(&["s"]).await;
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
            _ if results(activation).next().is_some() => vec![complete()],
            _ => vec![],
        }
    };
    let (_, sequence) = drive_for(&run, Duration::from_secs(2), workflow).await;
    let sent = run.sent();
    let recorded_failure = sent.iter().any(|completion| read_entries(completion).1);
    let failed = run.failed.lock().clone();
    let outage = failed
        .iter()
        .any(|(_, message)| message.starts_with("StreamStoreUnavailable:"));
    assert!(
        !recorded_failure && outage,
        "a read marker with a failure: {recorded_failure}, a task failed for the outage: \
         {outage}. {sequence}"
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A Local Activity holds the task, and Workflow code reads an empty Stream in a loop with no wait.
// Each read gets a page with no Record at once, so a budget bounds the read results of the task,
// as the Record budget bounds its bytes. The read that the budget keeps back makes the completion
// with the timer ask for the next task, and starts when that task opens.
#[tokio::test]
async fn the_read_results_of_one_task_have_a_bound() {
    const BOUND: usize = 2;
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.configure = Box::new(|wc| wc.stream_runtimes.settings.max_task_read_results = BOUND);
    let run = start(history(Duration::from_secs(60)), opts);
    let budget_reached = tokio::sync::Notify::new();
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        if results(activation).any(|result| result.seq == BOUND as u32) {
            budget_reached.notify_one();
        }
        let resolved = (activation.jobs.iter())
            .any(|job| matches!(job.variant, Some(Job::ResolveActivity(_))));
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => {
                vec![local_activity(1), read(1, "s", &[], Duration::ZERO).into()]
            }
            _ if resolved => vec![timer(1)],
            _ if results(activation).any(|result| result.seq > BOUND as u32) => vec![complete()],
            _ => (results(activation))
                .map(|result| read(result.seq + 1, "s", &[], Duration::ZERO).into())
                .collect(),
        }
    };
    let local_activity_ends = async {
        let task = run.worker.poll_activity_task().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), budget_reached.notified())
            .await
            .expect("The reads did not reach the result budget");
        let completion = ActivityTaskCompletion {
            task_token: task.task_token,
            result: Some(ActivityExecutionResult::ok(Payload::default())),
        };
        run.worker.complete_activity_task(completion).await.unwrap();
    };
    let ((left, sequence), ()) = tokio::join!(
        drive_for(&run, Duration::from_secs(10), workflow),
        local_activity_ends
    );
    let sent = run.sent();
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert!(left, "The Workflow didn't complete: {sequence}");
    let seqs = |completion: &WorkflowTaskCompletion| -> Vec<u32> {
        (read_markers(completion).iter())
            .flat_map(|marker| marker.reads.iter().map(|entry| entry.seq))
            .collect()
    };
    let first: Vec<u32> = (1..=BOUND as u32).collect();
    assert_eq!(seqs(&sent[0]), first, "{sequence}");
    assert!(command_types(&sent[0]).contains(&CommandType::StartTimer));
    assert!(sent[0].force_create_new_workflow_task, "{sequence}");
    assert_eq!(seqs(&sent[1]), [BOUND as u32 + 1], "{sequence}");
    assert_eq!(sent.len(), 2, "{sequence}");
}

// A Workflow reads an empty Stream in a loop with no wait, and has no other work. After the read
// results of its first task, only the read that the budget keeps back is open. It still gets the
// next task with no other event, and a replay gives the same jobs.
#[tokio::test]
async fn a_read_that_the_result_budget_holds_back_forces_the_next_task() {
    const BOUND: u32 = 2;
    let store = store(&["s"]).await;
    let mut opts = StartOpts::new(&store);
    opts.configure =
        Box::new(|wc| wc.stream_runtimes.settings.max_task_read_results = BOUND as usize);
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, "s", &[], Duration::ZERO).into()],
            _ if results(activation).any(|result| result.seq > BOUND) => vec![complete()],
            _ => (results(activation))
                .map(|result| read(result.seq + 1, "s", &[], Duration::ZERO).into())
                .collect(),
        }
    };
    let live = tokio::time::timeout(Duration::from_secs(10), run.drive(workflow)).await;
    let sent = run.sent();
    let completions: Vec<String> = (sent.iter())
        .map(|sent| {
            let forced = sent.force_create_new_workflow_task;
            format!("{:?} forced {forced}", command_types(sent))
        })
        .collect();
    let live = live.unwrap_or_else(|_| panic!("The Workflow didn't complete: {completions:?}"));
    let seqs = |completion: &WorkflowTaskCompletion| -> Vec<u32> {
        (read_markers(completion).iter())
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

/// Returns Workflow code that reads Stream `s` with `read` in its first task. At a page with
/// Records it starts timer 1 and reads on with `read`, and it completes at the next page.
fn reads_on_with_a_timer(
    read: impl Fn(u32, &[u8]) -> ReadStream + Copy,
) -> impl Fn(&WorkflowActivation) -> Vec<Command> + Copy {
    move |activation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => vec![read(1, &[]).into()],
        _ => (results(activation))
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

// The runtime cuts a page by its bytes while the Store has more. The read from its end then has
// Records, so the completion with the timer asks for a new task, whose first activation gives the
// next page.
#[tokio::test]
async fn a_page_cut_by_bytes_with_more_records_forces_the_next_task() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let one = (store.records("s").iter())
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
    let names: Vec<Vec<String>> = (live.iter())
        .map(|jobs| jobs.iter().map(summary).collect())
        .collect();
    assert!(names[1][0].starts_with("read 1 1 "), "{names:?}");
    assert!(names[2][0].starts_with("read 2 1 "), "{names:?}");
    assert_eq!(names.len(), 3, "{names:?}");
    run.worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(run.replay(workflow).await, live);
}

// A page at its `max_records` with no Record after it tells Core that the Stream has no more. So
// a read from its end with a wait gets a check with no Record, and the completion with the timer
// asks for no new task.
#[tokio::test]
async fn a_full_page_with_nothing_after_it_forces_no_task() {
    let store = store(&["s"]).await;
    fill(&store, "s", 2).await;
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(history(Duration::from_secs(60)), opts);
    let workflow = reads_on_with_a_timer(|seq, after_offset| ReadStream {
        max_records: 2,
        ..read(seq, "s", after_offset, Duration::from_secs(60))
    });
    let (_, sequence) = drive_for(&run, Duration::from_secs(2), workflow).await;
    let sent = run.sent();
    let [completion] = &sent[..] else {
        panic!("{sequence}");
    };
    assert!(!completion.force_create_new_workflow_task, "{sequence}");
    // The runtime asked for one Record more than the page, and the Store had none.
    let asked: Vec<(i32, bool)> = (store.reads().iter())
        .map(|read| (read.max_records, read.wait.is_some()))
        .collect();
    assert_eq!(asked, [(3, true), (3, false)], "{sequence}");
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A page over the Record budget of its task waits for the next task. The completion asks for that
// task, and its first activation gives the page.
#[tokio::test]
async fn a_held_page_forces_the_next_task_and_comes_first_in_it() {
    let store = store(&["a", "b"]).await;
    fill(&store, "a", 1).await;
    fill(&store, "b", 1).await;
    let one = (store.records("a").iter().chain(&store.records("b")))
        .map(|record| field_len(prost::Message::encoded_len(record)))
        .max()
        .unwrap();
    let mut opts = StartOpts::new(&store);
    opts.configure = Box::new(move |wc| wc.stream_runtimes.settings.max_task_record_bytes = one);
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
    let names: Vec<Vec<String>> = (live.iter())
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

// A read with a wait on a Stream that gets no Record never makes a new task. At each completion
// with a timer its check gets no Record, so the read starts again in the task that the timer
// makes.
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
    let checks = (store.reads().iter())
        .filter(|read| read.wait.is_none())
        .count();
    assert_eq!(checks, TASKS, "{sequence}");
    assert!(
        sent.iter().all(|c| read_markers(c).is_empty()),
        "{sequence}"
    );
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A query answer asks for a new task whatever the reads say. A read with no result in the task
// then leaves one read marker with no entry, so a replay with chunking on doesn't join the task to
// the next one.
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
    opts.served = None;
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
    let (_, sequence) = drive_for(&run, Duration::from_secs(2), workflow).await;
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

// A replay reads nothing in the read time of its task, so the read limit counts from the end of the
// replay. Here Workflow code takes longer than the read time of 250 ms to replay the first task,
// and the read of the live task still waits for the Store.
#[tokio::test]
async fn the_read_limit_counts_from_the_end_of_the_replay() {
    let store = store(&["s"]).await;
    let mut t = history(Duration::from_secs(60));
    t.add_workflow_task_completed();
    let started = t.add_timer_started("1".to_string());
    t.add_timer_fired(started, "1".to_string());
    t.add_workflow_task_scheduled_and_started();
    let mut opts = StartOpts::new(&store);
    opts.served = None;
    let run = start(t, opts);
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match &activation.jobs[0].variant {
            Some(Job::InitializeWorkflow(_)) => vec![timer(1)],
            Some(Job::FireTimer(_)) => vec![read(1, "s", &[], Duration::from_secs(60)).into()],
            _ => vec![complete()],
        }
    };
    let replayed = run.worker.poll_workflow_activation().await.unwrap();
    assert!(replayed.is_replaying);
    tokio::time::sleep(Duration::from_millis(400)).await;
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
    let waits: Vec<Option<Duration>> = (store.reads().iter())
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

// The replays of a Worker read their Records from the Stores for at most `REPLAY_READ_RUNS` runs
// at a time, which bounds the Records that the Worker holds for them. The test sets other bounds.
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
    opts.configure = Box::new(move |wc| wc.stream_runtimes.settings.replay_read_runs = runs);
    let run = start(t, opts);
    store.hold(Op::Read);
    tasks.send(first).unwrap();
    tasks.send(second).unwrap();
    drop(tasks);
    // A poll drives the replays, so the test watches the Store while one waits.
    let watch = async {
        wait_until(|| store.reads().len() > reads).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let reading = store.reads().len() - reads;
        store.release();
        reading
    };
    let (reading, activation) = tokio::join!(watch, run.worker.poll_workflow_activation());
    assert_eq!(reading, runs);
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
}

#[tokio::test]
async fn a_read_with_no_store_name_reads_the_only_store_and_replays_from_it() {
    let store = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let run = start(history(Duration::from_secs(60)), StartOpts::new(&store));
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
    let stores: Vec<String> = (run.sent().iter())
        .flat_map(read_markers)
        .flat_map(|marker| marker.reads.into_iter().map(|entry| entry.store))
        .collect();
    assert_eq!(stores, [STORE]);
    assert_eq!(run.replay(workflow).await, live);
}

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
    let stores: Vec<String> = (run.sent().iter())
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

#[rstest::rstest]
#[tokio::test]
async fn workflow_reads_respect_the_hard_record_byte_limit(#[values(0, 1)] over: usize) {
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
            wc.stream_runtimes = StreamRuntimes::new([(STORE.to_string(), Arc::new(runtime))]);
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
    let results: Vec<_> = jobs
        .iter()
        .flatten()
        .filter_map(|job| match job {
            Job::ResolveStreamRead(read) => read.status.as_ref(),
            _ => None,
        })
        .collect();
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
    let replay_results: Vec<_> = replay_jobs
        .iter()
        .flatten()
        .filter_map(|job| match job {
            Job::ResolveStreamRead(read) => read.status.as_ref(),
            _ => None,
        })
        .collect();
    assert!(replay_results == results, "replay changed the read result");
}
