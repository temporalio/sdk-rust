//! The Stream reads of Workflow code, through a Worker on a mock server. These tests need the real
//! machinery of a Worker, such as the completion of a task while a read runs, or a replay.
//! Workflow code starts each page after the last Record it received.

use super::*;
use temporalio_common::protos::{
    constants::STREAM_READ_MARKER_NAME,
    coresdk::{
        ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        external_data::{StreamReadMarkerData, StreamReadResult, stream_read_result},
        workflow_activation::{ResolveStreamRead, StreamPage, resolve_stream_read},
        workflow_commands::{self, UpsertWorkflowSearchAttributes},
    },
    temporal::api::common::v1::SearchAttributes,
};
use temporalio_streams::proto::{AppendRecord, AppendRecordsRequest, ClientProducer};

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

/// Completes `activation` if it only evicts its run, and returns true if it did.
async fn evicted(worker: &Worker, activation: &WorkflowActivation) -> bool {
    let evicts = activation.is_only_eviction();
    if evicts {
        let empty = WorkflowActivationCompletion::empty(activation.run_id.clone());
        let _ = worker.complete_workflow_activation(empty).await;
    }
    evicts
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
