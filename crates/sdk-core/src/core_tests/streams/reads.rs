//! The Stream reads of Workflow code, through a Worker on a mock server. These tests need the real
//! machinery of a Worker, such as the completion of a task while a read runs, or a replay.
//! Workflow code starts each page after the last Record it received.

use super::*;
use temporalio_common::protos::{
    constants::STREAM_READ_MARKER_NAME,
    coresdk::{
        external_data::StreamReadMarkerData,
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
