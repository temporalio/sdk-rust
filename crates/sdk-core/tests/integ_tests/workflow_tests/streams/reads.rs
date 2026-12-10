//! Workflow Stream reads against a dev server, so the server writes and pages the History.

use super::{STORE, append, complete, replay, store};
use crate::common::CoreWfStarter;
use std::{collections::HashMap, time::Duration};
use temporalio_client::{
    NamespacedClient, UntypedSignal, UntypedWorkflow, WorkflowSignalOptions, grpc::WorkflowService,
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
                ModifyWorkflowProperties, ReadStream, StartTimer,
                workflow_command::Variant as Command,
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
    test_help::stream_store::{MemoryStore, Request as StoreRequest},
};
use temporalio_streams::{
    StreamStore,
    proto::{
        AppendRecord, AppendRecordsRequest, ClientProducer, CreateStreamRequest, Producer,
        producer::Kind, sdk::StreamRef,
    },
};

/// Appends `count` Records to Stream `s` as a client, each with its index as its body.
pub(super) async fn fill(store: &MemoryStore, count: usize) {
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
    fill(&store, PAGED_RECORDS).await;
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
}

// A read sent alongside a command doesn't hold its Workflow Task open. With no later event for the
// Workflow, the Stream's Records must still reach the read.
#[tokio::test]
async fn a_read_with_a_memo_upsert_in_the_first_task_gets_its_page() {
    let (store, runtimes) = store().await;
    fill(&store, 3).await;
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
// Store only then.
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
    let runtimes = runtimes
        .with_settings(settings)
        .unwrap()
        .with_read_time(Duration::from_millis(200))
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
                let waits = ReadStream {
                    seq: 1,
                    stream: Some(StreamRef {
                        id: "w".to_string(),
                        store: STORE.to_string(),
                    }),
                    wait: Some(prost_dur!(from_secs(60))),
                    ..Default::default()
                };
                commands = vec![waits.into(), append(1, "s", STORE)];
            }
            seen.extend(jobs);
            let ends = ["read 1 of 0", "ResolveStreamAppend"]
                .iter()
                .all(|job| seen.iter().any(|seen| seen == job));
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
    // The read reached the Store before its read limit, so it asked the Store to wait.
    let requests = store.requests();
    assert!(
        matches!(
            &requests[..],
            [StoreRequest::Read(read), StoreRequest::Append(..)] if read.wait.is_some()
        ),
        "{requests:?}"
    );
    assert_eq!(store.most_pending_calls(), 1);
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
    fill(&store, 2).await;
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
