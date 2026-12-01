//! Tests of the Stream calls of Workflow code on a dev server. The server writes the History and
//! gives out the Workflow Tasks, so these tests check the Producer and attempt rules against the
//! attempts that a real server counts.

pub(crate) mod reads;

use crate::common::CoreWfStarter;
use std::{collections::HashMap, sync::Arc, time::Duration};
use temporalio_client::{NamespacedClient, grpc::WorkflowService};
use temporalio_common::protos::{
    coresdk::{
        workflow_activation::{resolve_stream_append, workflow_activation_job::Variant as Job},
        workflow_commands::{
            AppendToStream, CompleteWorkflowExecution, StartTimer,
            workflow_command::Variant as Command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        common::v1::{Payload, WorkflowExecution},
        enums::v1::{EventType, WorkflowTaskFailedCause},
        history::v1::History,
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{
            PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
            RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskFailedRequest,
            SignalWorkflowExecutionRequest,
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
        CreateStreamRequest, Producer, WorkflowProducer, WorkflowTaskAttempt, producer::Kind,
        sdk::StreamRef,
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

/// Returns a Store with the empty Stream `s`, and its runtime for a Worker.
pub(crate) async fn store() -> (Arc<MemoryStore>, StreamRuntimes) {
    let store = Arc::new(MemoryStore::default());
    let create = CreateStreamRequest {
        stream_id: "s".to_string(),
        ..Default::default()
    };
    store.create_stream(create, "s".to_string()).await.unwrap();
    let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
    let runtimes = StreamRuntimes::new([(STORE.to_string(), runtime)]);
    (store, runtimes)
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
}

/// Returns the number of each type of event in `history`.
fn count_of(history: &History, event_type: EventType) -> usize {
    (history.events.iter())
        .filter(|event| event.event_type() == event_type)
        .count()
}

// The Worker evicts a run after the Store wrote append 2 and before Core got the answer. The
// replay sends append 2 again with the same Producer and the same request id, so the Store keeps
// one Record for it. Later a Workflow Task fails after append 3. Its retry writes append 3 again
// as a later attempt of the same Producer, so a reader can tell that the first Record is from the
// failed attempt.
#[tokio::test]
async fn workflow_task_producers_survive_eviction_and_replace_only_failed_attempts() {
    let (store, mut runtimes) = store().await;
    // The long retry wait keeps append 2 with no answer until the test evicts the run.
    runtimes
        .settings
        .set_retry_intervals(Duration::from_secs(30), Duration::from_secs(30));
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
                // The eviction comes after the Store wrote append 2, and before Core has its
                // answer.
                while store.records("s").len() < 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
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
    // Both requests of append 2 have the same Producer and request id.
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
    // The Records are append 1, append 2, and append 3 of the failed attempt and of its retry.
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

// The server counts the attempts of a Workflow Task that fails. A Signal between two attempts
// makes the next attempt a normal task, and the count starts at 1 again. That task has a later
// started event than the attempt before it, so its Producer attempt still sorts after that one.
// If it sorted before, a Store that fences would refuse its writes.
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
    // The Signal makes the server write the retry as a normal Workflow Task.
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
