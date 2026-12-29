use crate::{
    LocalExecutionOptions,
    replay::{DEFAULT_WORKFLOW_TYPE, TestHistoryBuilder},
    test_help::{
        MockPollCfg, ResponseType, WorkerExt, build_mock_pollers, hist_to_poll_resp, mock_worker,
        start_timer_cmd,
    },
    worker::client::mocks::mock_worker_client,
};
use std::time::{Duration, SystemTime};
use temporalio_common::protos::{
    coresdk::{
        workflow_activation::{FireTimer, WorkflowActivationJob, workflow_activation_job},
        workflow_commands::{CancelTimer, CompleteWorkflowExecution, StartTimer, workflow_command},
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        enums::v1::{CommandType, EventType},
        history::v1::{TimerCanceledEventAttributes, WorkflowTaskCompletedEventAttributes},
        sdk::v1::{
            WorkflowTaskCompletedMetadata,
            workflow_task_completed_metadata::LocalExecutionActivation,
        },
    },
};

#[tokio::test]
async fn local_execution_replays_timer_canceled_in_the_task_which_started_it() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();
    let completed_id = t.add(WorkflowTaskCompletedEventAttributes {
        scheduled_event_id: 2,
        started_event_id: 3,
        sdk_metadata: Some(WorkflowTaskCompletedMetadata {
            local_execution_activations: vec![LocalExecutionActivation {
                workflow_time: Some(Default::default()),
                event_ids: vec![7],
            }],
            ..Default::default()
        }),
        ..Default::default()
    });
    let canceled_timer = t.add_timer_started("1".to_string());
    let fired_timer = t.add_timer_started("2".to_string());
    for started in [canceled_timer, fired_timer] {
        t.modify_event(started, |e| {
            if let Some(
                temporalio_common::protos::temporal::api::history::v1::history_event::Attributes::TimerStartedEventAttributes(a),
            ) = &mut e.attributes
            {
                a.workflow_task_completed_event_id = completed_id;
            }
        });
    }
    t.add_timer_fired(fired_timer, "2".to_string());
    t.add(TimerCanceledEventAttributes {
        timer_id: "1".to_string(),
        started_event_id: canceled_timer,
        workflow_task_completed_event_id: completed_id,
        ..Default::default()
    });
    t.add_workflow_execution_completed();

    let mock = MockPollCfg::from_resp_batches(
        DEFAULT_WORKFLOW_TYPE,
        t,
        [ResponseType::AllHistory],
        mock_worker_client(),
    );
    let core = mock_worker(build_mock_pollers(mock));

    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            start_timer_cmd(1, Duration::from_secs(10)),
            start_timer_cmd(2, Duration::from_secs(1)),
        ],
    ))
    .await
    .unwrap();

    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(FireTimer {
                seq: 2
            })),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            CancelTimer { seq: 1 }.into(),
            CompleteWorkflowExecution { result: None }.into(),
        ],
    ))
    .await
    .unwrap();

    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(evict)),
        }] => assert!(!evict.message.contains("Nondeterminism"), "{}", evict.message)
    );
}

#[tokio::test]
async fn local_execution_reports_cancel_of_a_timer_armed_in_an_earlier_activation() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();

    let mut poll = hist_to_poll_resp(&t, DEFAULT_WORKFLOW_TYPE, ResponseType::AllHistory);
    poll.started_time = Some(SystemTime::now().into());
    poll.local_workflow_execution = true;
    let mut mock = MockPollCfg::from_resp_batches(
        DEFAULT_WORKFLOW_TYPE,
        t,
        [ResponseType::Raw(poll.resp)],
        mock_worker_client(),
    );
    mock.completion_mock_fn = Some(Box::new(|completion| {
        let commands: Vec<_> = completion
            .commands
            .iter()
            .map(|c| c.command_type())
            .collect();
        assert_eq!(
            commands,
            [
                CommandType::LocalExecutionTimerStarted,
                CommandType::LocalExecutionTimerStarted,
                CommandType::LocalExecutionTimerFired,
                CommandType::LocalExecutionTimerCanceled,
                CommandType::CompleteWorkflowExecution,
            ]
        );
        Ok(Default::default())
    }));
    let mut mock = build_mock_pollers(mock);
    mock.worker_cfg(|wc| {
        wc.workflow_types_to_local_execution_options.insert(
            DEFAULT_WORKFLOW_TYPE.to_string(),
            LocalExecutionOptions::default(),
        );
    });
    let core = mock_worker(mock);

    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            armable_timer(1, Duration::from_secs(5)),
            armable_timer(2, Duration::from_millis(10)),
        ],
    ))
    .await
    .unwrap();

    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            CancelTimer { seq: 1 }.into(),
            CompleteWorkflowExecution { result: None }.into(),
        ],
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

fn armable_timer(seq: u32, duration: Duration) -> workflow_command::Variant {
    StartTimer {
        seq,
        start_to_fire_timeout: Some(duration.try_into().unwrap()),
        allow_local_execution: true,
    }
    .into()
}
