//! The Stream reads of Workflow code against a dev server, which writes and pages the History.

use super::{complete, store, stream};
use crate::common::CoreWfStarter;
use std::{collections::HashMap, time::Duration};
use temporalio_client::{NamespacedClient, grpc::WorkflowService};
use temporalio_common::protos::{
    constants::STREAM_READ_MARKER_NAME,
    coresdk::{
        FromJsonPayloadExt,
        external_data::StreamReadMarkerData,
        workflow_activation::{
            WorkflowActivation, resolve_stream_read, workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            ModifyWorkflowProperties, ReadStream, StartTimer, workflow_command::Variant as Command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        common::v1::{Memo, Payload, WorkflowExecution},
        enums::v1::EventType,
        history::v1::{History, history_event::Attributes},
        workflowservice::v1::GetWorkflowExecutionHistoryRequest,
    },
};
use temporalio_sdk_core::{prost_dur, test_help::stream_store::MemoryStore};
use temporalio_streams::{
    StreamStore,
    proto::{AppendRecord, AppendRecordsRequest, ClientProducer, Producer, producer::Kind},
};

/// Appends `count` Records to the Stream `s`, as a client does. The body of each Record is its
/// index.
pub(crate) async fn fill(store: &MemoryStore, count: usize) {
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
    store.append_records(fill, String::new()).await.unwrap();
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
    let (store, runtimes) = store().await;
    fill(&store, PAGED_RECORDS).await;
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
