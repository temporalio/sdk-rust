//! Workflow Stream reads against a dev server, so the server writes and pages the History.

use super::{STORE, append, complete, count_of, replay, store};
use crate::common::CoreWfStarter;
use prost::Message;
use std::{collections::HashMap, time::Duration};
use temporalio_client::{
    NamespacedClient, UntypedQuery, UntypedSignal, UntypedUpdate, UntypedWorkflow,
    WorkflowExecuteUpdateOptions, WorkflowQueryOptions, WorkflowSignalOptions,
    grpc::WorkflowService,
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
            workflow_commands::{
                ModifyWorkflowProperties, QueryResult, QuerySuccess, ReadStream, StartTimer,
                UpdateResponse, update_response, workflow_command::Variant as Command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::{Memo, Payload, WorkflowExecution},
            enums::v1::EventType,
            history::v1::{History, history_event::Attributes},
            workflowservice::v1::GetWorkflowExecutionHistoryRequest,
        },
    },
};
use temporalio_sdk_core::{
    StreamRuntimes, StreamSettings, prost_dur,
    test_help::stream_store::{MemoryStore, Op, Request as StoreRequest},
};
use temporalio_streams::{
    StreamStore,
    proto::{
        AppendRecord, AppendRecordsRequest, ClientProducer, CreateStreamRequest, Producer,
        producer::Kind, sdk::StreamRef,
    },
    record::field_len,
};
use tokio::sync::Notify;

/// Appends `count` Records to Stream `id` as a client, each with its index as its body.
pub(super) async fn fill(store: &MemoryStore, id: &str, count: usize) {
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
        stream_id: id.to_string(),
        producer: Some(producer),
        records,
    };
    store.append_records(&fill, "").await.unwrap();
}

/// Returns the read of one Record of `s` after `after_offset`, with no wait.
fn read(seq: u32, after_offset: &[u8]) -> Command {
    ReadStream {
        seq,
        stream: Some(StreamRef {
            id: "s".to_string(),
            store: STORE.to_string(),
        }),
        after_offset: after_offset.to_vec(),
        max_records: 1,
        ..Default::default()
    }
    .into()
}

/// Returns the read of Stream `id` from its start that waits up to `wait` for a Record.
pub(super) fn read_of(seq: u32, id: &str, wait: Duration) -> Command {
    ReadStream {
        seq,
        stream: Some(StreamRef {
            id: id.to_string(),
            store: STORE.to_string(),
        }),
        wait: Some(wait.try_into().unwrap()),
        ..Default::default()
    }
    .into()
}

/// Returns each job of `activation` as text, with a page's Record count and ` cut` if the read time
/// cut it.
fn jobs_of(activation: &WorkflowActivation) -> Vec<String> {
    activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref())
        .map(|job| match job {
            Job::ResolveStreamRead(read) => match &read.status {
                Some(resolve_stream_read::Status::Page(page)) => {
                    let cut = if page.wait_cut { " cut" } else { "" };
                    format!("read {} of {}{cut}", read.seq, page.records.len())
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

/// The number of Records a replay of a paged History reads.
const PAGED_RECORDS: usize = 400;

/// Returns the next commands of a Workflow that reads `s` one Record at a time, starting a timer
/// on each page that never fires in the test. The timer is a command, so each page gets its own
/// Workflow Task and History batch. On the Stream's last Record, recognized by its body, it starts
/// timer 1, and it completes on a Signal.
fn drain_a_page_in_each_task(activation: &WorkflowActivation) -> Vec<Command> {
    let last = (PAGED_RECORDS - 1).to_be_bytes().to_vec();
    let mut commands = vec![];
    for job in activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref())
    {
        match job {
            Job::InitializeWorkflow(_) => commands.push(read(1, &[])),
            Job::ResolveStreamRead(result) => {
                let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
                    continue;
                };
                let ends = page
                    .records
                    .iter()
                    .any(|record| record.body.as_ref().is_some_and(|body| body.data == last));
                let timer = StartTimer {
                    seq: if ends { 1 } else { 1000 + result.seq },
                    start_to_fire_timeout: Some(prost_dur!(from_secs(3600))),
                };
                commands.push(timer.into());
                if !ends && let Some(last) = page.records.last() {
                    commands.push(read(result.seq + 1, &last.offset));
                }
            }
            Job::SignalWorkflow(_) => commands.push(complete()),
            _ => {}
        }
    }
    commands
}

/// Returns the data of each read marker in `history`, with the marker's event id.
pub(super) fn read_markers(history: &History) -> Vec<(i64, StreamReadMarkerData)> {
    history
        .events
        .iter()
        .filter_map(|event| match event.attributes.as_ref()? {
            Attributes::MarkerRecordedEventAttributes(marker)
                if marker.marker_name == STREAM_READ_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                Some((
                    event.event_id,
                    StreamReadMarkerData::from_json_payload(data).unwrap(),
                ))
            }
            _ => None,
        })
        .collect()
}

// A run evicted from the cache replays a long History that the server pages, and reads each read
// marker's Records from the Store again.
#[tokio::test]
async fn a_replay_of_a_paged_history_gives_each_page_of_the_first_run() {
    let (store, runtimes) = store().await;
    fill(&store, "s", PAGED_RECORDS).await;
    let mut starter = CoreWfStarter::new("a_replay_of_a_paged_history");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(30));
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let handle = starter
        .get_core_client()
        .await
        .get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    // The first run drains the Stream, and the run is evicted once it starts timer 1. Then a
    // Signal gives the Workflow a new Workflow Task, which replays the History.
    let (mut lives, mut evictions) = (vec![vec![]], vec![]);
    let mut reads_before_the_replay = 0;
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let run_id = activation.run_id.clone();
            if let Some(Job::RemoveFromCache(evict)) =
                activation.jobs.first().and_then(|job| job.variant.as_ref())
            {
                evictions.push(evict.message.clone());
                reads_before_the_replay = store.reads().len();
                lives.push(vec![]);
                let evicted = WorkflowActivationCompletion::empty(run_id);
                core.complete_workflow_activation(evicted).await.unwrap();
                continue;
            }
            lives.last_mut().unwrap().push(jobs_of(&activation));
            let commands = drain_a_page_in_each_task(&activation);
            let starts_timer = commands
                .iter()
                .any(|command| matches!(command, Command::StartTimer(timer) if timer.seq == 1));
            let ends = commands
                .iter()
                .any(|command| matches!(command, Command::CompleteWorkflowExecution(_)));
            let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
            if starts_timer && evictions.is_empty() {
                core.request_workflow_eviction(&run_id);
                let options = WorkflowSignalOptions::default();
                handle
                    .signal(UntypedSignal::new("go"), RawValue::empty(), options)
                    .await
                    .unwrap();
            }
        }
    };
    let finished = tokio::time::timeout(Duration::from_secs(120), drive)
        .await
        .is_ok();
    let history = starter.get_history().await;
    // The test only means something if the server pages the History.
    let mut client = starter.get_core_client().await;
    let request = GetWorkflowExecutionHistoryRequest {
        namespace: client.namespace(),
        execution: Some(WorkflowExecution {
            workflow_id: starter.get_wf_id().to_string(),
            run_id,
        }),
        ..Default::default()
    };
    let first_page =
        WorkflowService::get_workflow_execution_history(&mut client, tonic::Request::new(request))
            .await
            .unwrap()
            .into_inner();
    let first_page_events = first_page.history.map_or(0, |history| history.events.len());
    assert!(
        !first_page.next_page_token.is_empty(),
        "The server gave all {} events in one page",
        history.events.len()
    );
    let markers = read_markers(&history).len();
    let first = lives[0].clone();
    let replayed = lives.get(1).cloned().unwrap_or_default();
    let signaled = vec!["SignalWorkflow".to_string()];
    let label = format!(
        "History has {} events in pages of {first_page_events}, and {markers} read markers. \
         Evictions {evictions:?}. The first run had {} activations, and the replay {}. The Store \
         got {} reads",
        history.events.len(),
        first.len(),
        replayed.len(),
        store.reads().len()
    );
    assert!(finished, "The Workflow didn't complete. {label}");
    assert_eq!(replayed, [first, vec![signaled]].concat(), "{label}");
    // Each marker has one page, and the replay read its Records from the Store once.
    let replay_reads = store.reads().len() - reads_before_the_replay;
    assert_eq!(replay_reads, markers, "{label}");
}

// A read sent alongside a command doesn't hold its Workflow Task open. With no later event for the
// Workflow, the Stream's Records must still reach the read.
#[tokio::test]
async fn a_read_with_a_memo_upsert_in_the_first_task_gets_its_page() {
    let (store, runtimes) = store().await;
    fill(&store, "s", 3).await;
    let mut starter = CoreWfStarter::new("a_read_with_a_memo_upsert");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let mut seen = vec![];
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let run_id = activation.run_id.clone();
            seen.push(jobs_of(&activation));
            let commands: Vec<Command> = match activation.jobs[0].variant.as_ref() {
                Some(Job::InitializeWorkflow(_)) => {
                    let fields = HashMap::from([("k".to_string(), Payload::from(vec![1]))]);
                    let memo = ModifyWorkflowProperties {
                        upserted_memo: Some(Memo { fields }),
                    };
                    vec![memo.into(), read(1, &[])]
                }
                _ => {
                    let result = activation.jobs.iter().find_map(|job| match &job.variant {
                        Some(Job::ResolveStreamRead(result)) => Some(result),
                        _ => None,
                    });
                    if let Some(result) = result {
                        assert_eq!(result.seq, 1);
                        let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
                            panic!("The read failed. {result:?}");
                        };
                        assert_eq!(page.records.as_slice(), &store.records("s")[..1]);
                        vec![complete()]
                    } else {
                        vec![]
                    }
                }
            };
            let ends = matches!(commands[..], [Command::CompleteWorkflowExecution(_)]);
            let completion = WorkflowActivationCompletion::from_cmds(run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
        }
    };
    let finished = tokio::time::timeout(Duration::from_secs(20), drive)
        .await
        .is_ok();
    let history = starter.get_history().await;
    let events: Vec<EventType> = history.events.iter().map(|e| e.event_type()).collect();
    assert!(
        finished,
        "The read got no page in 20 s: activations {seen:?}, History {events:?}, {} reads of the \
         Store",
        store.reads().len()
    );
}

// A read holds its Store slot while the Store holds its request, also during the read's wait, and
// gives the slot back once its call ends with the read time. With one slot, append 1 reaches the
// Store only then. The read receives a cut page, so Workflow code carries on in the same Workflow
// Task.
#[tokio::test]
async fn a_waiting_read_holds_its_store_slot_until_its_read_time_ends() {
    let (store, runtimes) = store().await;
    let create = CreateStreamRequest {
        stream_id: "w".to_string(),
        ..Default::default()
    };
    store.create_stream(&create, "w").await.unwrap();
    store.hold_stream("w");
    // Only the read time can end the held read's call, not its try deadline.
    let settings = StreamSettings::builder()
        .max_concurrent_requests(1)
        .try_deadline(Duration::from_secs(600))
        .build();
    let read_time = Duration::from_millis(200);
    let runtimes = runtimes
        .with_settings(settings)
        .unwrap()
        .with_read_time(read_time)
        .unwrap();
    let mut starter = CoreWfStarter::new("a_waiting_read_holds_its_store_slot");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let mut seen = vec![];
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let jobs = jobs_of(&activation);
            let mut commands = vec![];
            if jobs[0] == "InitializeWorkflow" {
                let waits = read_of(1, "w", Duration::from_secs(60));
                commands = vec![waits, append(1, "s", STORE)];
            }
            seen.extend(jobs);
            let ends = seen.iter().any(|job| job.starts_with("read 1 "))
                && seen.iter().any(|job| job == "ResolveStreamAppend");
            if ends {
                commands = vec![complete()];
            }
            let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The append never ran");
    assert!(seen.iter().any(|job| job == "read 1 of 0 cut"), "{seen:?}");
    // The Store is asked to wait for less than the read time, so an answer at the end of the wait
    // still arrives in time.
    let requests = store.requests();
    let [StoreRequest::Read(read), StoreRequest::Append(..)] = &requests[..] else {
        panic!("{requests:?}");
    };
    let wait: Duration = read.wait.unwrap().try_into().unwrap();
    assert!(wait > Duration::ZERO && wait < read_time, "{wait:?}");
    assert_eq!(store.most_pending_calls(), 1);
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 1);
}

// A check holds its Store slot until the Store answers, as any read does. With one slot, read 2
// starts after the read time, so it runs as a check, and append 1 waits for the check's answer.
#[tokio::test]
async fn a_check_holds_its_store_slot_until_the_store_answers() {
    let (store, runtimes) = store().await;
    for id in ["w", "h"] {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(&create, id).await.unwrap();
        store.hold_stream(id);
    }
    // Only the read time can end the held read's call, not its try deadline.
    let settings = StreamSettings::builder()
        .max_concurrent_requests(1)
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = runtimes
        .with_settings(settings)
        .unwrap()
        .with_read_time(Duration::from_millis(200))
        .unwrap();
    let mut starter = CoreWfStarter::new("a_check_holds_its_store_slot");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let mut seen = vec![];
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let commands = vec![read_of(1, "w", Duration::from_secs(60))];
        let completion = WorkflowActivationCompletion::from_cmds(init.run_id, commands);
        core.complete_workflow_activation(completion).await.unwrap();
        let cut = core.poll_workflow_activation().await.unwrap();
        seen.extend(jobs_of(&cut));
        let commands = vec![read_of(2, "h", Duration::ZERO), append(1, "s", STORE)];
        let completion = WorkflowActivationCompletion::from_cmds(cut.run_id, commands);
        core.complete_workflow_activation(completion).await.unwrap();
        store
            .wait_until(|store| store.reads().iter().any(|read| read.stream_id == "h"))
            .await;
        store.release_stream("h");
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            seen.extend(jobs_of(&activation));
            let ends = seen.iter().any(|job| job == "ResolveStreamAppend");
            let commands = if ends { vec![complete()] } else { vec![] };
            let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The append never ran");
    let requests: Vec<String> = store
        .requests()
        .into_iter()
        .map(|request| match request {
            StoreRequest::Read(read) => read.stream_id,
            StoreRequest::Append(append, _) => append.stream_id,
        })
        .collect();
    assert_eq!(seen[..2], ["read 1 of 0 cut", "read 2 of 0"], "{seen:?}");
    assert_eq!(requests, ["w", "h", "s"]);
    assert_eq!(store.most_pending_calls(), 1);
}

// A read that waits for a Store slot asks the Store to wait only for what is left of its wait.
// With one slot, the first try of append 1 holds the slot until its try deadline, so read 1 asks
// the Store to wait at least that much less than its command does.
#[tokio::test]
async fn a_read_that_waits_for_a_store_slot_asks_for_only_the_wait_it_has_left() {
    let (store, runtimes) = store().await;
    let create = CreateStreamRequest {
        stream_id: "a".to_string(),
        ..Default::default()
    };
    store.create_stream(&create, "a").await.unwrap();
    store.hold_stream("a");
    let try_deadline = Duration::from_millis(500);
    let settings = StreamSettings::builder()
        .max_concurrent_requests(1)
        .try_deadline(try_deadline)
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("a_read_that_waits_for_a_store_slot");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let wait = Duration::from_secs(2);
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        // Calls start in command order, so the append takes the slot first.
        let commands = vec![append(1, "a", STORE), read_of(1, "s", wait)];
        let completion = WorkflowActivationCompletion::from_cmds(init.run_id, commands);
        core.complete_workflow_activation(completion).await.unwrap();
        store.wait_until(|store| !store.reads().is_empty()).await;
        fill(&store, "s", 1).await;
        let page = core.poll_workflow_activation().await.unwrap();
        let completion =
            WorkflowActivationCompletion::from_cmds(page.run_id.clone(), vec![complete()]);
        core.complete_workflow_activation(completion).await.unwrap();
        jobs_of(&page)
    };
    let page = tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The read never ended");
    assert_eq!(page, ["read 1 of 1"]);
    let asked: Duration = store.reads()[0].wait.unwrap().try_into().unwrap();
    assert!(
        asked > Duration::ZERO && asked <= wait - try_deadline,
        "{asked:?}"
    );
}

// Only the Store can say that a Stream has no Record after an offset, so the read time never cuts
// a read with no wait. When the read time ends while the Store holds the read's try, the read asks
// the Store once more, and Workflow code receives that answer.
#[tokio::test]
async fn a_read_with_no_wait_receives_the_answer_of_the_store() {
    let (store, runtimes) = store().await;
    fill(&store, "s", 2).await;
    store.hold(Op::Read);
    // Only the read time can end the held try, not its try deadline.
    let settings = StreamSettings::builder()
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = runtimes
        .with_settings(settings)
        .unwrap()
        .with_read_time(Duration::from_millis(200))
        .unwrap();
    let mut starter = CoreWfStarter::new("a_read_with_no_wait_receives_the_answer");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![read_of(1, "s", Duration::ZERO)],
            _ => vec![complete()],
        }
    };
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let completion =
            WorkflowActivationCompletion::from_cmds(init.run_id.clone(), workflow(&init));
        core.complete_workflow_activation(completion).await.unwrap();
        // The second request is the one that the read makes when the read time ends.
        store.wait_until(|store| store.reads().len() == 2).await;
        store.release();
        let page = core.poll_workflow_activation().await.unwrap();
        let completion =
            WorkflowActivationCompletion::from_cmds(page.run_id.clone(), workflow(&page));
        core.complete_workflow_activation(completion).await.unwrap();
        vec![jobs_of(&init), jobs_of(&page)]
    };
    let live = tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The read never ended");
    assert_eq!(live[1], ["read 1 of 2"]);
    let waits: Vec<bool> = store
        .reads()
        .iter()
        .map(|read| read.wait.is_some())
        .collect();
    assert_eq!(waits, [false, false]);
    let history = starter.get_history().await;
    let types: Vec<EventType> = history.events.iter().map(|e| e.event_type()).collect();
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
    let (replayed, reason, message) = replay_jobs(&history, &runtimes, workflow).await;
    assert_eq!(
        (replayed, reason),
        (live, EvictionReason::LangRequested),
        "{message}"
    );
}

/// What Stream `s` receives in [`a_read_parked_by_its_check_forces_no_workflow_task`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum Parked {
    /// A Record, while Workflow code holds the activation of timer 1.
    RecordAtTimer1,
    /// No Record over two timers.
    NoRecord,
}

// A read with a wait doesn't hold a Workflow Task that has a command for the server, such as a
// timer. The task completes after one check of the read, and a check that finds no Record parks
// the read until the next task opens, so the completion forces no new task. The read starts again
// in the task of each timer, and receives a Record appended then.
#[rstest::rstest]
#[case::record_at_timer_1(Parked::RecordAtTimer1)]
#[case::no_record(Parked::NoRecord)]
#[tokio::test]
async fn a_read_parked_by_its_check_forces_no_workflow_task(#[case] parked: Parked) {
    let (store, runtimes) = store().await;
    let mut starter = CoreWfStarter::new("a_read_parked_by_its_check");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let timers = match parked {
        Parked::RecordAtTimer1 => 1,
        Parked::NoRecord => 2,
    };
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let timer = |seq: u32| -> Command {
            StartTimer {
                seq,
                start_to_fire_timeout: Some(prost_dur!(from_millis(100))),
            }
            .into()
        };
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => {
                vec![read_of(1, "s", Duration::from_secs(60)), timer(1)]
            }
            Some(Job::FireTimer(fired)) if fired.seq < timers => vec![timer(fired.seq + 1)],
            Some(Job::FireTimer(_)) if parked == Parked::RecordAtTimer1 => vec![],
            _ => vec![complete()],
        }
    };
    let drive = async {
        let mut live = vec![];
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            live.push(jobs_of(&activation));
            if parked == Parked::RecordAtTimer1
                && matches!(activation.jobs[0].variant, Some(Job::FireTimer(_)))
            {
                fill(&store, "s", 1).await;
            }
            let commands = workflow(&activation);
            let ends = matches!(commands[..], [Command::CompleteWorkflowExecution(_)]);
            let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return live;
            }
        }
    };
    let live = tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The Workflow didn't complete");
    // Each task but the last completes with a timer and no read marker, and none forces the next.
    let history = starter.get_history().await;
    let types: Vec<EventType> = history.events.iter().map(|e| e.event_type()).collect();
    let mut expected = vec![
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
    ];
    for _ in 0..timers {
        expected.extend([
            EventType::TimerStarted,
            EventType::TimerFired,
            EventType::WorkflowTaskScheduled,
            EventType::WorkflowTaskStarted,
            EventType::WorkflowTaskCompleted,
        ]);
    }
    if parked == Parked::RecordAtTimer1 {
        expected.push(EventType::MarkerRecorded);
    }
    expected.push(EventType::WorkflowExecutionCompleted);
    assert_eq!(types, expected, "{live:?}");
    // Each task with a timer has one check, the read's first Store call in that task.
    let waits: Vec<bool> = store
        .reads()
        .iter()
        .map(|read| read.wait.is_some())
        .collect();
    let checks = waits.iter().filter(|waits| !**waits).count();
    assert_eq!(checks, timers as usize, "{waits:?}");
    if parked == Parked::RecordAtTimer1 {
        assert_eq!(waits, [false, true]);
        assert_eq!(live[2], ["read 1 of 1"]);
        let markers = read_markers(&history);
        let [(_, marker)] = &markers[..] else {
            panic!("{markers:?}");
        };
        assert_eq!(marker.reads[0].activation_index, 1);
    }
    let (replayed, reason, message) = replay_jobs(&history, &runtimes, workflow).await;
    assert_eq!(
        (replayed, reason),
        (live, EvictionReason::LangRequested),
        "{message}"
    );
}

// The runtime cuts a page at its `max_bytes` while the Store has more Records, so a read from the
// end of that page has Records to deliver. The completion with timer 1 then forces a new Workflow
// Task, whose first activation delivers the next page.
#[tokio::test]
async fn a_page_cut_by_bytes_forces_the_next_workflow_task() {
    let (store, runtimes) = store().await;
    fill(&store, "s", 3).await;
    let one = store
        .records("s")
        .iter()
        .map(|record| field_len(record.encoded_len()))
        .max()
        .unwrap();
    let mut starter = CoreWfStarter::new("a_page_cut_by_bytes");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let read = |seq: u32, after_offset: &[u8]| -> Command {
        ReadStream {
            seq,
            stream: Some(StreamRef {
                id: "s".to_string(),
                store: STORE.to_string(),
            }),
            after_offset: after_offset.to_vec(),
            max_bytes: one as i64,
            ..Default::default()
        }
        .into()
    };
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, &[])],
            Some(Job::ResolveStreamRead(result)) if result.seq == 1 => {
                let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
                    panic!("The read failed. {result:?}");
                };
                let timer = StartTimer {
                    seq: 1,
                    start_to_fire_timeout: Some(prost_dur!(from_secs(3600))),
                };
                vec![timer.into(), read(2, &page.records[0].offset)]
            }
            _ => vec![complete()],
        }
    };
    let drive = async {
        let mut live = vec![];
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            live.push(jobs_of(&activation));
            let commands = workflow(&activation);
            let ends = matches!(commands[..], [Command::CompleteWorkflowExecution(_)]);
            let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return live;
            }
        }
    };
    let live = tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The second page never came");
    assert_eq!(
        live,
        [
            vec!["InitializeWorkflow".to_string()],
            vec!["read 1 of 1".to_string()],
            vec!["read 2 of 1".to_string()],
        ]
    );
    // The timer never fires, so the second task is the one the first completion forced.
    let history = starter.get_history().await;
    let types: Vec<EventType> = history.events.iter().map(|e| e.event_type()).collect();
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::TimerStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
    let (replayed, reason, message) = replay_jobs(&history, &runtimes, workflow).await;
    assert_eq!(
        (replayed, reason),
        (live, EvictionReason::LangRequested),
        "{message}"
    );
}

// Workflow code drains Stream `s`. Its page arrives before the read time ends, and Workflow code
// answers it after that, so the next read runs as a check. With no wait, the check's empty page
// ends the drain in the same Workflow Task. With a wait, an empty page would make Workflow code
// read again at once, so the check parks the read until the next task instead, and the completion
// forces none. Read 1 waits on a held Stream, so its call ends with the read time, which tells the
// test that the read time is over.
#[rstest::rstest]
#[case::no_wait(Duration::ZERO)]
#[case::a_wait(Duration::from_secs(60))]
#[tokio::test]
async fn a_drain_that_crosses_the_read_time_ends_in_its_task_only_with_no_wait(
    #[case] wait: Duration,
) {
    let (store, runtimes) = store().await;
    let create = CreateStreamRequest {
        stream_id: "w".to_string(),
        ..Default::default()
    };
    store.create_stream(&create, "w").await.unwrap();
    store.hold_stream("w");
    fill(&store, "s", 2).await;
    let runtimes = runtimes.with_read_time(Duration::from_millis(200)).unwrap();
    let mut starter = CoreWfStarter::new("a_drain_that_crosses_the_read_time");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    starter.start_wf().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        let mut commands = vec![];
        for job in activation
            .jobs
            .iter()
            .filter_map(|job| job.variant.as_ref())
        {
            match job {
                Job::InitializeWorkflow(_) => {
                    commands.extend([
                        read_of(1, "w", Duration::from_secs(60)),
                        read_of(2, "s", wait),
                    ]);
                }
                Job::ResolveStreamRead(result) if result.seq != 1 => {
                    let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
                        panic!("The read failed. {result:?}");
                    };
                    let Some(last) = page.records.last() else {
                        commands.push(complete());
                        continue;
                    };
                    let next = ReadStream {
                        seq: result.seq + 1,
                        stream: Some(StreamRef {
                            id: "s".to_string(),
                            store: STORE.to_string(),
                        }),
                        after_offset: last.offset.clone(),
                        wait: Some(wait.try_into().unwrap()),
                        ..Default::default()
                    };
                    commands.push(next.into());
                }
                Job::QueryWorkflow(query) => {
                    let answer = QueryResult {
                        query_id: query.query_id.clone(),
                        variant: Some(
                            QuerySuccess {
                                response: Some(Payload::default()),
                            }
                            .into(),
                        ),
                    };
                    commands.push(answer.into());
                }
                _ => {}
            }
        }
        commands
    };
    // Notified once Workflow code received the cut page of read 1.
    let cut = Notify::new();
    let drive = async {
        let mut live = vec![];
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let jobs = jobs_of(&activation);
            if jobs.iter().any(|job| job.starts_with("read 2 ")) {
                store
                    .wait_until(|store| {
                        store.reads().iter().any(|read| read.stream_id == "w")
                            && store.pending_calls() == 0
                    })
                    .await;
            }
            let commands = workflow(&activation);
            let ends = matches!(commands[..], [Command::CompleteWorkflowExecution(_)])
                || jobs[0] == "QueryWorkflow";
            if jobs.iter().any(|job| job == "read 1 of 0 cut") {
                cut.notify_one();
            }
            live.push(jobs);
            let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return live;
            }
        }
    };
    // Nothing wakes a parked read, so the drain with a wait stops at the cut page. A query sent
    // then reaches the Workflow only once its task has completed, so History is final when lang
    // receives the query.
    let query = async {
        if wait.is_zero() {
            return;
        }
        cut.notified().await;
        let query = UntypedQuery::<UntypedWorkflow>::new("q");
        let options = WorkflowQueryOptions::default();
        handle
            .query(query, RawValue::empty(), options)
            .await
            .unwrap();
    };
    let (live, ()) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(drive, query)
    })
    .await
    .expect("The drain never ended");
    let waits: Vec<bool> = store
        .reads()
        .iter()
        .filter(|read| read.stream_id == "s")
        .map(|read| read.wait.is_some())
        .collect();
    // The read after the read time asks the Store not to wait.
    assert_eq!(waits, [!wait.is_zero(), false], "{live:?}");
    // One Workflow Task, whose completion forces no other. Each activation with read results has
    // its own marker.
    let history = starter.get_history().await;
    let types: Vec<EventType> = history
        .events
        .iter()
        .map(|event| event.event_type())
        .filter(|event_type| *event_type != EventType::MarkerRecorded)
        .collect();
    let mut expected = vec![
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
    ];
    if wait.is_zero() {
        expected.push(EventType::WorkflowExecutionCompleted);
    }
    assert_eq!(types, expected, "{live:?}");
    let seqs: Vec<u32> = read_markers(&history)
        .iter()
        .flat_map(|(_, marker)| marker.reads.iter().map(|entry| entry.seq))
        .collect();
    let drained: &[u32] = if wait.is_zero() { &[1, 2, 3] } else { &[1, 2] };
    let mut sorted = seqs.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, drained, "{seqs:?}");
}

// An Update handler's read gets its page with no later event for the Workflow, as in
// `a_read_with_a_memo_upsert_in_the_first_task_gets_its_page`, though accepting the Update sends
// the server a message, not a command.
#[tokio::test]
async fn an_update_handlers_read_gets_its_page() {
    let (store, runtimes) = store().await;
    fill(&store, "s", 3).await;
    let mut starter = CoreWfStarter::new("an_update_handlers_read");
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
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => {
                let timer = StartTimer {
                    seq: 1,
                    start_to_fire_timeout: Some(prost_dur!(from_secs(3600))),
                };
                vec![timer.into()]
            }
            Some(Job::DoUpdate(_)) => {
                vec![
                    respond(update_response::Response::Accepted(())),
                    read(1, &[]),
                ]
            }
            _ => vec![
                respond(update_response::Response::Completed(Payload::default())),
                complete(),
            ],
        }
    };
    let run = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let mut live = vec![jobs_of(&init)];
        let completion =
            WorkflowActivationCompletion::from_cmds(init.run_id.clone(), workflow(&init));
        core.complete_workflow_activation(completion).await.unwrap();
        let mut options = WorkflowExecuteUpdateOptions::default();
        options.update_id = Some("u".to_string());
        let update = UntypedUpdate::<UntypedWorkflow>::new("u");
        let update = handle.execute_update(update, RawValue::empty(), options);
        let drive = async {
            for _ in 0..2 {
                let activation = core.poll_workflow_activation().await.unwrap();
                live.push(jobs_of(&activation));
                let completion = WorkflowActivationCompletion::from_cmds(
                    activation.run_id.clone(),
                    workflow(&activation),
                );
                core.complete_workflow_activation(completion).await.unwrap();
            }
        };
        let (updated, ()) = tokio::join!(update, drive);
        updated.unwrap();
        live
    };
    let live = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("The Update handler received no page");
    assert_eq!(
        live[1..],
        [
            vec!["DoUpdate".to_string()],
            vec!["read 1 of 1".to_string()]
        ]
    );
}

/// Replays `history` on a replay Worker with the Stores of `runtimes`, and returns the jobs of
/// each activation, with the reason and message of the eviction that ends the replay.
async fn replay_jobs(
    history: &History,
    runtimes: &StreamRuntimes,
    workflow: impl Fn(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<Vec<String>>, EvictionReason, String) {
    let replay = replay(history, Some(runtimes.clone()), workflow);
    let (activations, eviction) = tokio::time::timeout(Duration::from_secs(20), replay)
        .await
        .expect("The replay never ended");
    let jobs = activations.iter().map(jobs_of).collect();
    (jobs, eviction.reason(), eviction.message)
}

// History has a read marker for read 1, and the replayed Workflow code never issues read 1. As
// for an append that changed Workflow code no longer makes, the replay fails the run as
// nondeterministic. The replay Worker has the Store, so it can read the marker's Records again,
// and the unchanged Workflow code replays to the end of History.
#[tokio::test]
async fn a_recorded_read_that_workflow_code_never_issues_is_nondeterministic() {
    let (store, runtimes) = store().await;
    fill(&store, "s", 2).await;
    let mut starter = CoreWfStarter::new("a_recorded_read_never_issued");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    // Workflow code reads one Record of `s`, and completes on the page.
    let reads = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![read(1, &[])],
            Some(Job::ResolveStreamRead(_)) => vec![complete()],
            _ => vec![],
        }
    };
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let commands = reads(&activation);
            let ends = matches!(commands[..], [Command::CompleteWorkflowExecution(_)]);
            let completion = WorkflowActivationCompletion::from_cmds(activation.run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), drive)
        .await
        .expect("The Workflow didn't complete");
    let history = starter.get_history().await;
    assert_eq!(read_markers(&history).len(), 1, "{history:?}");

    let (replayed, reason, message) = replay_jobs(&history, &runtimes, reads).await;
    assert_eq!(
        (replayed, reason),
        (
            vec![
                vec!["InitializeWorkflow".to_string()],
                vec!["read 1 of 1".to_string()]
            ],
            EvictionReason::LangRequested
        ),
        "{message}"
    );
    // Changed Workflow code completes at once, or issues nothing.
    let completes = |_: &WorkflowActivation| vec![complete()];
    let issues_nothing = |_: &WorkflowActivation| vec![];
    for (label, changed) in [
        (
            "completes",
            &completes as &dyn Fn(&WorkflowActivation) -> Vec<Command>,
        ),
        ("issues nothing", &issues_nothing),
    ] {
        let (replayed, reason, message) = replay_jobs(&history, &runtimes, changed).await;
        assert_eq!(
            reason,
            EvictionReason::Nondeterminism,
            "{label}: {replayed:?} {message}"
        );
    }
}

// When Workflow code sends its last command, the run drops every read with no result, as it does
// the appends. The Store task of read 1 panicked, read 2 is waiting in the Store, the answer of
// read 3 arrives while the last activation is outstanding, and read 4 is sent with the last
// command. None of them fails the Workflow Task or reaches History, the run cancels the call of
// read 2, and read 4 never reaches the Store.
#[tokio::test]
async fn the_last_command_drops_each_read_with_no_result() {
    let (store, runtimes) = store().await;
    for id in ["dead", "running", "answered", "a"] {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        store.create_stream(&create, id).await.unwrap();
    }
    fill(&store, "answered", 1).await;
    for id in ["running", "answered", "a"] {
        store.hold_stream(id);
    }
    // Store calls start in command order, so the panic hits read 1.
    store.panic_once(Op::Read);
    // A held call doesn't time out.
    let settings = StreamSettings::builder()
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("last_command_drops_reads");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let workflow = |activation: &WorkflowActivation| -> Vec<Command> {
        match activation.jobs[0].variant.as_ref() {
            Some(Job::InitializeWorkflow(_)) => vec![
                read_of(1, "dead", Duration::from_secs(60)),
                read_of(2, "running", Duration::from_secs(30)),
                read_of(3, "answered", Duration::ZERO),
                append(1, "a", STORE),
            ],
            Some(Job::ResolveStreamAppend(_)) => {
                vec![read_of(4, "with_the_command", Duration::ZERO), complete()]
            }
            other => panic!("unexpected job {other:?}"),
        }
    };
    let drive = async {
        let mut live = vec![];
        let init = core.poll_workflow_activation().await.unwrap();
        live.push(jobs_of(&init));
        let completion =
            WorkflowActivationCompletion::from_cmds(init.run_id.clone(), workflow(&init));
        core.complete_workflow_activation(completion).await.unwrap();
        // The panicked call left the Store, and the Store holds the other three.
        store
            .wait_until(|store| store.reads().len() == 3 && store.pending_calls() == 3)
            .await;
        store.release_stream("a");
        let last = core.poll_workflow_activation().await.unwrap();
        live.push(jobs_of(&last));
        store.release_stream("answered");
        store.wait_until(|store| store.pending_calls() == 1).await;
        let completion =
            WorkflowActivationCompletion::from_cmds(last.run_id.clone(), workflow(&last));
        core.complete_workflow_activation(completion).await.unwrap();
        // Core cancelled the call of read 2 before it reported the completion. Store calls run on
        // this test's current-thread runtime, which drops the cancelled call before the call above
        // returns. The eviction after the report would cancel it too, so a later check would pass
        // without the cancel.
        assert_eq!(store.pending_calls(), 0);
        // Core reports a Workflow Task completion before the call above returns, unless local
        // work holds the task open. So History already ends with this completion.
        let history = starter.get_history().await;
        let evicted = core.poll_workflow_activation().await.unwrap();
        let eviction = matches!(evicted.jobs[0].variant, Some(Job::RemoveFromCache(_)));
        assert!(eviction, "{evicted:?}");
        let completion = WorkflowActivationCompletion::empty(evicted.run_id);
        core.complete_workflow_activation(completion).await.unwrap();
        (live, history)
    };
    let (live, history) = tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The run never completed");

    let types: Vec<EventType> = history.events.iter().map(|e| e.event_type()).collect();
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
    assert_eq!(read_markers(&history), []);
    let mut reached: Vec<String> = store
        .reads()
        .into_iter()
        .map(|read| read.stream_id)
        .collect();
    reached.sort();
    assert_eq!(reached, ["answered", "dead", "running"]);
    // A replay delivers the same activations and asks the Store for nothing.
    let requests = store.requests().len();
    let (replayed, reason, message) = replay_jobs(&history, &runtimes, workflow).await;
    assert_eq!(
        (replayed, reason),
        (live, EvictionReason::LangRequested),
        "{message}"
    );
    assert_eq!(store.requests().len(), requests);
}
