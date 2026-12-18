use crate::{
    PollError, Worker, init_replay_worker,
    replay::{HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder},
    test_help::{
        MocksHolder, ResponseType, WorkerExt, hist_to_poll_resp, mock_worker, query_ok,
        schedule_local_activity_cmd, start_timer_cmd, test_worker_cfg,
    },
    worker::client::mocks::mock_worker_client,
};
use futures_util::stream;
use std::time::Duration;
use temporalio_common::protos::{
    coresdk::{
        ActivityTaskCompletion,
        activity_result::{ActivityExecutionResult, activity_resolution},
        activity_task::activity_task,
        common::NamespacedWorkflowExecution,
        workflow_activation::{
            WorkflowActivation, remove_from_cache::EvictionReason,
            workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            ActivityCancellationType, CompleteWorkflowExecution, SignalExternalWorkflowExecution,
            signal_external_workflow_execution::Target, workflow_command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        command::v1::command::Attributes::{
            CompleteWorkflowExecutionCommandAttributes as CompleteWorkflow,
            RecordMarkerCommandAttributes as RecordMarker,
            SignalExternalWorkflowExecutionCommandAttributes as SignalExternal,
            StartTimerCommandAttributes as StartTimer,
        },
        common::v1::Payload,
        history::v1::MarkerRecordedEventAttributes,
        query::v1::WorkflowQuery,
    },
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;

fn workflow(activation: &WorkflowActivation) -> Vec<workflow_command::Variant> {
    let mut commands = vec![];
    for job in &activation.jobs {
        match job.variant.as_ref().unwrap() {
            Job::InitializeWorkflow(_) => {
                commands.push(start_timer_cmd(1, Duration::from_secs(1)));
            }
            Job::FireTimer(_) => {
                commands.push(schedule_local_activity_cmd(
                    1,
                    "1",
                    ActivityCancellationType::TryCancel,
                    Duration::from_secs(60),
                ));
                commands.push(
                    SignalExternalWorkflowExecution {
                        seq: 1,
                        target: Some(Target::WorkflowExecution(NamespacedWorkflowExecution {
                            namespace: "default".to_owned(),
                            workflow_id: "signal-target".to_owned(),
                            run_id: String::new(),
                        })),
                        signal_name: "wake".to_owned(),
                        ..Default::default()
                    }
                    .into(),
                );
            }
            Job::ResolveActivity(_) => {
                commands.push(CompleteWorkflowExecution { result: None }.into());
            }
            Job::QueryWorkflow(q) => {
                commands.push(query_ok(q.query_id.clone(), "answer"));
            }
            Job::ResolveSignalExternalWorkflow(_) | Job::RemoveFromCache(_) => {}
            unexpected => panic!("Unexpected activation job: {unexpected:?}"),
        }
    }
    commands
}

fn resolved_result(activation: &WorkflowActivation) -> Option<&[u8]> {
    activation.jobs.iter().find_map(|j| match &j.variant {
        Some(Job::ResolveActivity(r)) => match r.result.as_ref()?.status.as_ref()? {
            activity_resolution::Status::Completed(ok) => Some(ok.result.as_ref()?.data.as_slice()),
            other => panic!("Expected a completed local activity, got {other:?}"),
        },
        _ => None,
    })
}

/// The local activity requested in WFT 8 is still queued, never polled, when its run is evicted.
/// The rebuilt run replays to WFT 13 without a marker, so it requests the same seq again. Only that
/// request may reach lang, and its result is what the run must record. Without the eviction, the
/// request from WFT 8 is the one that runs.
#[rstest::rstest]
#[case::evicted_before_polled(true)]
#[case::kept_in_cache(false)]
#[tokio::test]
async fn local_activity_queued_before_eviction_runs_only_for_rebuilt_run(#[case] evict: bool) {
    let mut history = TestHistoryBuilder::default();
    history.add_wfe_started_with_wft_timeout(Duration::from_secs(1));
    history.add_workflow_task_scheduled_and_started();
    let (tasks, next_tasks) = mpsc::unbounded_channel();
    let task = |history: &TestHistoryBuilder| {
        hist_to_poll_resp(history, "la-eviction", ResponseType::AllHistory).resp
    };
    tasks.send(task(&history)).unwrap();
    let (completion_tx, mut completions) = mpsc::unbounded_channel();
    let mut client = mock_worker_client();
    client
        .expect_complete_workflow_task()
        .returning(move |completion, _| {
            completion_tx.send(completion).unwrap();
            Ok(Default::default())
        });
    let mut next_completion = async || {
        let completion = completions.recv().await.unwrap();
        (
            completion.force_create_new_workflow_task,
            completion
                .commands
                .into_iter()
                .map(|c| c.attributes.unwrap()),
        )
    };
    let mut mock = MocksHolder::from_wft_stream(client, UnboundedReceiverStream::new(next_tasks));
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);
    let complete = async |worker: &Worker, activation: &WorkflowActivation| {
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                activation.run_id.clone(),
                workflow(activation),
            ))
            .await
            .unwrap();
    };

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id.clone();
    complete(&core, &activation).await;
    let (_, mut commands) = next_completion().await;
    let (Some(StartTimer(timer)), None) = (commands.next(), commands.next()) else {
        panic!("Expected just a timer command");
    };
    history.add_workflow_task_completed();
    let timer_event = history.add_timer_started(timer.timer_id.clone());
    history.add_timer_fired(timer_event, timer.timer_id.clone());
    history.add_workflow_task_scheduled_and_started();
    let original_wft = history.current_event_id();
    // Answering the attached query makes Core report this task without waiting on the local
    // activity, so the run gets past WFT 8 while the activity is never polled.
    let mut queried_task = task(&history);
    queried_task.queries.insert(
        "q".to_owned(),
        WorkflowQuery {
            query_type: "query-type".to_owned(),
            ..Default::default()
        },
    );
    tasks.send(queried_task).unwrap();
    for _ in 0..2 {
        complete(&core, &core.poll_workflow_activation().await.unwrap()).await;
    }
    let (force_new_task, mut commands) = next_completion().await;
    assert!(force_new_task);
    let (Some(SignalExternal(signal)), None) = (commands.next(), commands.next()) else {
        panic!("Expected just an external signal command");
    };
    history.add_workflow_task_completed();
    let initiated_id = history.add_signal_wf(
        signal.signal_name,
        signal.execution.unwrap().workflow_id,
        "",
    );
    history.add_workflow_task_scheduled();
    history.add_external_signal_completed(initiated_id);

    if evict {
        core.request_workflow_eviction(&run_id);
        let eviction = core.poll_workflow_activation().await.unwrap();
        assert_eq!(eviction.run_id, run_id);
        assert_eq!(
            eviction.eviction_reason(),
            Some(EvictionReason::LangRequested)
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
            .await
            .unwrap();
    }
    history.add_workflow_task_started();
    let next_wft = history.current_event_id();
    tasks.send(task(&history)).unwrap();
    let mut rebuilt = false;
    loop {
        let activation = core.poll_workflow_activation().await.unwrap();
        assert_eq!(activation.run_id, run_id);
        rebuilt |= activation
            .jobs
            .iter()
            .any(|j| matches!(j.variant, Some(Job::InitializeWorkflow(_))));
        let acked = activation
            .jobs
            .iter()
            .any(|j| matches!(j.variant, Some(Job::ResolveSignalExternalWorkflow(_))));
        complete(&core, &activation).await;
        if acked {
            break;
        }
    }
    assert_eq!(rebuilt, evict);

    let requested_in = if evict { next_wft } else { original_wft };
    let result = format!("from-WFT{requested_in}").into_bytes();
    let la = core.poll_activity_task().await.unwrap();
    let Some(activity_task::Variant::Start(start)) = &la.variant else {
        panic!("Expected a local activity start, got {la:?}");
    };
    assert_eq!(start.activity_id, "1");
    assert_eq!(start.workflow_execution.as_ref().unwrap().run_id, run_id);
    assert_eq!(
        start.workflow_task.as_ref().unwrap().started_event_id,
        requested_in,
        "local activity dispatched for the wrong workflow task: {la:?}"
    );
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: la.task_token,
        result: Some(ActivityExecutionResult::ok(Payload {
            data: result.clone(),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    assert_eq!(resolved_result(&activation), Some(result.as_slice()));
    complete(&core, &activation).await;
    let (_, mut commands) = next_completion().await;
    let (Some(RecordMarker(marker)), Some(CompleteWorkflow(_)), None) =
        (commands.next(), commands.next(), commands.next())
    else {
        panic!("Expected the local activity marker and workflow completion");
    };
    assert_eq!(marker.details["result"].payloads[0].data, result);
    history.add_workflow_task_completed();
    history.add(MarkerRecordedEventAttributes {
        marker_name: marker.marker_name,
        details: marker.details,
        header: marker.header,
        failure: marker.failure,
        workflow_task_completed_event_id: history.current_event_id(),
    });
    history.add_workflow_execution_completed();
    // Shutdown fails if any other local activity start is still waiting to be polled
    core.drain_pollers_and_shutdown().await;

    let replay = init_replay_worker(ReplayWorkerInput::new(
        test_worker_cfg().build().unwrap(),
        stream::iter([HistoryForReplay::from(history)]),
    ))
    .unwrap();
    let mut resolved_on_replay = false;
    loop {
        let activation = match replay.poll_workflow_activation().await {
            Ok(activation) => activation,
            Err(PollError::ShutDown) => break,
            Err(e) => panic!("Replay poll failed: {e:?}"),
        };
        assert_ne!(
            activation.eviction_reason(),
            Some(EvictionReason::Nondeterminism),
            "Replay diverged: {activation:?}"
        );
        if let Some(replayed_result) = resolved_result(&activation) {
            assert_eq!(replayed_result, result.as_slice());
            resolved_on_replay = true;
        }
        complete(&replay, &activation).await;
    }
    assert!(resolved_on_replay);
}
