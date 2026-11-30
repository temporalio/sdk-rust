//! The Stream reads of Workflow code against a dev server, which writes and pages the History.

use crate::common::CoreWfStarter;
use std::{collections::HashMap, sync::Arc, time::Duration};
use temporalio_client::{NamespacedClient, grpc::WorkflowService};
use temporalio_common::protos::{
    constants::STREAM_READ_MARKER_NAME,
    coresdk::{
        FromJsonPayloadExt,
        external_data::{StreamReadMarkerData, stream_read_result},
        workflow_activation::{
            WorkflowActivation, resolve_stream_append, resolve_stream_read,
            workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            AppendToStream, CompleteWorkflowExecution, ModifyWorkflowProperties, ReadStream,
            StartTimer, workflow_command::Variant as Command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        common::v1::{Memo, Payload, WorkflowExecution},
        enums::v1::{EventType, WorkflowTaskFailedCause},
        history::v1::{History, history_event::Attributes},
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{
            GetWorkflowExecutionHistoryRequest, PollWorkflowTaskQueueRequest,
            PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest,
            RespondWorkflowTaskFailedRequest, SignalWorkflowExecutionRequest,
        },
    },
};
use temporalio_sdk_core::{
    StreamRuntimes, prost_dur,
    test_help::stream_store::{MemoryStore, Op, Request as StoreRequest},
};
use temporalio_streams::{
    StreamRuntime, StreamStore,
    attempt::{ATTEMPT_KEY_LEN, attempt_key, producer_key},
    proto::{
        AppendRecord, AppendRecordsRequest, ClientProducer, CreateStreamRequest, Producer,
        ReadRecordsRequest, WorkflowProducer, WorkflowTaskAttempt, producer::Kind, sdk::StreamRef,
    },
    record::StoreLimits,
};

pub(crate) const STORE: &str = "mem";

pub(crate) fn stream() -> StreamRef {
    StreamRef {
        id: "s".to_string(),
        store: STORE.to_string(),
    }
}

/// Returns a Store with the Stream `s` of `count` Records, and its runtime for a Worker.
pub(crate) async fn store(count: usize) -> (Arc<MemoryStore>, StreamRuntimes) {
    let store = Arc::new(MemoryStore::default());
    let create = CreateStreamRequest {
        stream_id: "s".to_string(),
        ..Default::default()
    };
    store.create_stream(create, "s".to_string()).await.unwrap();
    let producer = Producer {
        kind: Some(Kind::Client(ClientProducer {
            namespace: "default".to_string(),
            id: "test".to_string(),
        })),
    };
    // A batch has at most 1000 Records.
    for start in (0..count).step_by(1000) {
        let records = (start..count.min(start + 1000))
            .map(|at| AppendRecord {
                body: Some(Payload::from(at.to_be_bytes().to_vec())),
            })
            .collect();
        let fill = AppendRecordsRequest {
            stream_id: "s".to_string(),
            producer: Some(producer.clone()),
            records,
        };
        store.append_records(fill, String::new()).await.unwrap();
    }
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]);
    (store, runtimes)
}

/// Returns the read of one Record of `s` after `after_offset`, with no wait.
fn read(seq: u32, after_offset: &[u8]) -> Command {
    ReadStream {
        seq,
        stream: Some(stream()),
        after_offset: after_offset.to_vec(),
        max_records: 1,
        ..Default::default()
    }
    .into()
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
}

/// Returns each job of `activation` as text, with the number of Records of a page.
fn jobs_of(activation: &WorkflowActivation) -> Vec<String> {
    (activation.jobs.iter())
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

/// Returns the next commands of a Workflow that drains `s` one Record at a time. It starts timer 1
/// once a read gives no Record or fails, and completes once the timer fires.
fn drain(activation: &WorkflowActivation) -> Vec<Command> {
    let mut commands = vec![];
    for job in activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.as_ref())
    {
        match job {
            Job::InitializeWorkflow(_) => commands.push(read(1, &[])),
            Job::ResolveStreamRead(result) => {
                if let Some(resolve_stream_read::Status::Page(page)) = &result.status
                    && let Some(last) = page.records.last()
                {
                    commands.push(read(result.seq + 1, &last.offset));
                } else {
                    commands.push(
                        StartTimer {
                            seq: 1,
                            start_to_fire_timeout: Some(prost_dur!(from_secs(1))),
                        }
                        .into(),
                    );
                }
            }
            Job::FireTimer(_) => commands.push(complete()),
            _ => {}
        }
    }
    commands
}

/// The Records of the Stream that a replay of a paged History reads.
const PAGED_RECORDS: usize = 400;

/// Returns the next commands of a Workflow that reads `s` one Record at a time, with a timer at
/// each page that never fires in the test. The timer is a command, so each page has a Workflow
/// Task and a batch of History of its own. At the last Record of the Stream, which the data of
/// the Record tells, it starts timer 1, and it completes once timer 1 fires.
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
                let ends = (page.records.iter())
                    .any(|record| record.body.as_ref().is_some_and(|body| body.data == last));
                let (seq, wait) = match ends {
                    true => (1, 1),
                    false => (1000 + result.seq, 3600),
                };
                let timer = StartTimer {
                    seq,
                    start_to_fire_timeout: Some(prost_dur!(from_secs(wait))),
                };
                commands.push(timer.into());
                if !ends && let Some(last) = page.records.last() {
                    commands.push(read(result.seq + 1, &last.offset));
                }
            }
            Job::FireTimer(fired) if fired.seq == 1 => commands.push(complete()),
            _ => {}
        }
    }
    commands
}

/// Returns the entries of each read marker of `history`, and the event id of the marker.
fn read_markers(history: &History) -> Vec<(i64, StreamReadMarkerData)> {
    (history.events.iter())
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

// A run that leaves the cache replays a long History, which the server pages, and reads the
// Records of each read marker from the Store again.
#[tokio::test]
async fn a_replay_of_a_paged_history_gives_each_page_of_the_first_run() {
    let (store, runtimes) = store(PAGED_RECORDS).await;
    let mut starter = CoreWfStarter::new("a_replay_of_a_paged_history");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(30));
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    // The first run drains the Stream, and the run leaves the cache once timer 1 is out.
    let (mut lives, mut evictions) = (vec![vec![]], vec![]);
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let run_id = activation.run_id.clone();
            if let Some(Job::RemoveFromCache(evict)) =
                activation.jobs.first().and_then(|job| job.variant.as_ref())
            {
                evictions.push(evict.message.clone());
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
            }
        }
    };
    let finished = tokio::time::timeout(Duration::from_secs(120), drive)
        .await
        .is_ok();
    let history = starter.get_history().await;
    // The server gives the History in pages.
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
    let fired = vec!["FireTimer".to_string()];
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
    assert_eq!(replayed, [first, vec![fired]].concat(), "{label}");
}

// A read in the same completion as a command doesn't hold the task. With no later event for the
// Workflow, the Records of the Stream must still reach the read.
#[tokio::test]
async fn a_read_with_a_memo_upsert_in_the_first_task_gets_its_page() {
    let (store, runtimes) = store(3).await;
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

// Workflow code drains a Stream one Record at a time. The runtime cut the first page while the
// Store had more, and then the Store gives no answer. A read outage fails the task as an append
// outage does, so Core must not make a new task with an empty marker at each read limit, and
// History must keep no failure of the read.
#[tokio::test]
async fn a_read_outage_after_a_cut_page_fails_the_task_on_the_server() {
    let (store, mut runtimes) = store(4).await;
    runtimes.settings.read_time = Some(Duration::from_millis(250));
    runtimes.settings.try_deadline = Duration::from_secs(2);
    // The Store answers the first read only.
    store.hold(Op::Read);
    store.pass(Op::Read, 1);
    let mut starter = CoreWfStarter::new("a_read_outage_after_a_cut_page");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let mut seen = vec![];
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let run_id = activation.run_id.clone();
            if activation.is_only_eviction() {
                seen.push(vec!["eviction".to_string()]);
                let evicted = WorkflowActivationCompletion::empty(run_id);
                core.complete_workflow_activation(evicted).await.unwrap();
                continue;
            }
            seen.push(jobs_of(&activation));
            // The Workflow completes at a failed read in place of the timer.
            let commands: Vec<Command> = (drain(&activation).into_iter())
                .map(|command| match command {
                    Command::StartTimer(_) => complete(),
                    other => other,
                })
                .collect();
            let ends = matches!(commands[..], [Command::CompleteWorkflowExecution(_)]);
            let completion = WorkflowActivationCompletion::from_cmds(run_id, commands);
            core.complete_workflow_activation(completion).await.unwrap();
            if ends {
                return;
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(5), drive).await;
    let history = starter.get_history().await;
    let markers = read_markers(&history);
    let empty = markers
        .iter()
        .filter(|(_, data)| data.reads.is_empty())
        .count();
    let recorded_failure = (markers.iter().flat_map(|(_, data)| &data.reads))
        .any(|entry| matches!(entry.result, Some(stream_read_result::Result::Failure(_))));
    let failed_tasks = (history.events.iter())
        .filter(|event| event.event_type() == EventType::WorkflowTaskFailed)
        .count();
    let events: Vec<EventType> = history.events.iter().map(|e| e.event_type()).collect();
    assert!(
        empty == 0 && !recorded_failure && failed_tasks > 0,
        "{empty} read markers with no entry, a read marker with a failure: {recorded_failure}, \
         {failed_tasks} failed tasks. Activations {seen:?}, History {events:?}"
    );
}

/// Returns the number of each type of event in `history`.
fn count_of(history: &History, event_type: EventType) -> usize {
    (history.events.iter())
        .filter(|event| event.event_type() == event_type)
        .count()
}

// A read with a wait on a Stream with no Record gets a check before each completion with a timer.
// The check gets no Record, so the read starts again in the task that the timer makes, and the
// Worker asks the server for no other task.
#[tokio::test]
async fn a_read_of_an_idle_stream_makes_no_task_on_the_server() {
    let (store, runtimes) = store(0).await;
    let mut starter = CoreWfStarter::new("a_read_of_an_idle_stream");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let timer = |seq| -> Command {
        StartTimer {
            seq,
            start_to_fire_timeout: Some(prost_dur!(from_millis(500))),
        }
        .into()
    };
    let mut seen = vec![];
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let run_id = activation.run_id.clone();
            seen.push(jobs_of(&activation));
            let commands: Vec<Command> = match activation.jobs[0].variant.as_ref() {
                Some(Job::InitializeWorkflow(_)) => {
                    let read = ReadStream {
                        seq: 1,
                        stream: Some(stream()),
                        wait: Some(prost_dur!(from_secs(60))),
                        ..Default::default()
                    };
                    vec![read.into(), timer(1)]
                }
                Some(Job::FireTimer(fired)) if fired.seq < 3 => vec![timer(fired.seq + 1)],
                _ => vec![complete()],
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
    let label = format!(
        "activations {seen:?}, History {events:?}, {} reads of the Store",
        store.reads().len()
    );
    assert!(finished, "{label}");
    // The first task and the task of each timer.
    assert_eq!(
        count_of(&history, EventType::WorkflowTaskCompleted),
        4,
        "{label}"
    );
    assert_eq!(read_markers(&history), [], "{label}");
}

// Workflow code drains a Stream with no wait, and answers its last page after the read limit of
// the task. The next read is a check, and its page with no Record ends the drain in the same task.
#[tokio::test]
async fn a_drain_that_crosses_the_read_limit_ends_in_its_task_on_the_server() {
    let (store, mut runtimes) = store(2).await;
    runtimes.settings.read_time = Some(Duration::from_millis(250));
    let mut starter = CoreWfStarter::new("a_drain_that_crosses_the_read_limit");
    let of_worker = runtimes.clone();
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = of_worker.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let mut seen = vec![];
    let mut page_sizes = vec![];
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let run_id = activation.run_id.clone();
            let jobs = jobs_of(&activation);
            for job in &activation.jobs {
                if let Some(Job::ResolveStreamRead(result)) = &job.variant {
                    let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
                        panic!("The read failed. {result:?}");
                    };
                    page_sizes.push(page.records.len());
                    if result.seq == 2 {
                        tokio::time::sleep(Duration::from_millis(600)).await;
                    }
                }
            }
            seen.push(jobs);
            // The Workflow completes at the page with no Record in place of the timer.
            let commands: Vec<Command> = (drain(&activation).into_iter())
                .map(|command| match command {
                    Command::StartTimer(_) => complete(),
                    other => other,
                })
                .collect();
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
    let label = format!(
        "activations {seen:?}, History {events:?}, {} reads of the Store",
        store.reads().len()
    );
    assert!(finished, "{label}");
    assert_eq!(page_sizes, [1, 1, 0], "{label}");
    assert_eq!(
        count_of(&history, EventType::WorkflowTaskCompleted),
        1,
        "{label}"
    );
    let entries: usize = (read_markers(&history).iter())
        .map(|(_, data)| data.reads.len())
        .sum();
    assert_eq!(entries, 3, "{label}");
}

#[tokio::test]
async fn workflow_task_producers_survive_eviction_and_replace_only_failed_attempts() {
    let (store, mut runtimes) = store(0).await;
    // Keep the lost response outstanding until the test evicts the worker.
    runtimes.settings.retry_initial_interval = Duration::from_secs(30);
    runtimes.settings.retry_max_interval = Duration::from_secs(30);
    let mut starter = CoreWfStarter::new("workflow_task_producers");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(30));
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let append = |seq: u32| -> Command {
        AppendToStream {
            seq,
            stream: Some(stream()),
            bodies: vec![Payload::from(seq.to_be_bytes().to_vec())],
        }
        .into()
    };
    let mut evicted = false;
    let mut failed = false;
    let drive = async {
        loop {
            let activation = core.poll_workflow_activation().await.unwrap();
            let mut commands = vec![];
            let mut lose_response = false;
            let mut fail_task = false;
            let mut done = false;
            for job in activation
                .jobs
                .iter()
                .filter_map(|job| job.variant.as_ref())
            {
                match job {
                    Job::InitializeWorkflow(_) => commands.push(append(1)),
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
                                commands.push(append(2));
                            }
                            2 => commands.push(
                                StartTimer {
                                    seq: 1,
                                    start_to_fire_timeout: Some(prost_dur!(from_millis(1))),
                                }
                                .into(),
                            ),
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
                    Job::FireTimer(_) => commands.push(append(3)),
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
                // Evict after the Store commits append 2 but before the worker receives its offset.
                let after_offset = store.records("s")[0].offset.clone();
                let page = store
                    .read_records(ReadRecordsRequest {
                        stream_id: "s".into(),
                        after_offset,
                        max_records: 1,
                        wait: Some(prost_dur!(from_secs(10))),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                assert_eq!(page.records.len(), 1);
                core.request_workflow_eviction(&run_id);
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
    let history = starter.get_history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 1);
}

#[tokio::test]
async fn workflow_task_attempt_order_survives_a_transient_attempt_counter_reset() {
    let mut starter = CoreWfStarter::new("stream_transient_task_attempt_reset");
    let mut client = starter.get_core_client().await;
    let run_id = starter.start_wf().await;
    let namespace = client.namespace();
    let poll = PollWorkflowTaskQueueRequest {
        namespace: namespace.clone(),
        task_queue: Some(TaskQueue {
            name: starter.get_task_queue().to_string(),
            ..Default::default()
        }),
        identity: "stream-test".to_string(),
        ..Default::default()
    };
    let poll_task = |mut client: temporalio_client::Client| {
        let poll = poll.clone();
        async move {
            WorkflowService::poll_workflow_task_queue(&mut client, tonic::Request::new(poll))
                .await
                .unwrap()
                .into_inner()
        }
    };
    let first = poll_task(client.clone()).await;
    WorkflowService::respond_workflow_task_completed(
        &mut client,
        tonic::Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: namespace.clone(),
            task_token: first.task_token,
            force_create_new_workflow_task: true,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let fail_task = |mut client: temporalio_client::Client, task_token| {
        let request = RespondWorkflowTaskFailedRequest {
            namespace: namespace.clone(),
            task_token,
            cause: WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure.into(),
            ..Default::default()
        };
        async move {
            WorkflowService::respond_workflow_task_failed(
                &mut client,
                tonic::Request::new(request),
            )
            .await
            .unwrap();
        }
    };
    let second = poll_task(client.clone()).await;
    fail_task(client.clone(), second.task_token).await;
    let transient = poll_task(client.clone()).await;
    assert_eq!(transient.attempt, 2);
    // Flushing a buffered signal converts the transient retry to a normal task.
    WorkflowService::signal_workflow_execution(
        &mut client,
        tonic::Request::new(SignalWorkflowExecutionRequest {
            namespace: namespace.clone(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: starter.get_wf_id().to_string(),
                run_id,
            }),
            signal_name: "advance-history".to_string(),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    fail_task(client.clone(), transient.task_token.clone()).await;
    let normal = poll_task(client.clone()).await;
    assert_eq!(normal.attempt, 1);
    assert_eq!(transient.previous_started_event_id, first.started_event_id);
    assert_eq!(normal.previous_started_event_id, first.started_event_id);
    assert!(normal.started_event_id > transient.started_event_id);
    let order = |task: PollWorkflowTaskQueueResponse| {
        let workflow = task.workflow_execution.unwrap();
        let producer = Producer {
            kind: Some(Kind::Workflow(WorkflowProducer {
                namespace: namespace.clone(),
                workflow_id: workflow.workflow_id,
                run_id: workflow.run_id,
                workflow_task_id: task.previous_started_event_id,
                attempt: Some(WorkflowTaskAttempt {
                    started_event_id: task.started_event_id,
                    attempt: task.attempt,
                    started_time: task.started_time,
                }),
            })),
        };
        (
            producer_key(&producer).unwrap(),
            attempt_key(producer.kind.as_ref()),
        )
    };
    let before = order(transient);
    let after = order(normal);
    assert_eq!(before.0, after.0);
    assert!(before.1 < after.1);
}
