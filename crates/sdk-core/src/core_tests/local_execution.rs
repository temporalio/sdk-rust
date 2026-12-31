use crate::{
    LocalExecutionOptions,
    replay::{DEFAULT_WORKFLOW_TYPE, TestHistoryBuilder, default_wes_attribs},
    test_help::{
        MockPollCfg, ResponseType, WorkerExt, build_mock_pollers, hist_to_poll_resp, mock_worker,
        schedule_local_activity_cmd, start_timer_cmd,
    },
    worker::client::mocks::mock_worker_client,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};
use temporalio_common::protos::{
    TaskToken,
    coresdk::{
        ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        common::VersioningIntent,
        workflow_activation::{
            FireTimer, ResolveActivity, WorkflowActivationJob, remove_from_cache::EvictionReason,
            workflow_activation_job,
        },
        workflow_commands::{
            ActivityCancellationType, CancelTimer, CompleteWorkflowExecution, ScheduleActivity,
            StartTimer, workflow_command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        common::v1::{ActivityType, Priority},
        enums::v1::{CommandType, EventType, WorkflowTaskFailedCause},
        history::v1::{
            ActivityTaskScheduledEventAttributes, TimerCanceledEventAttributes,
            TimerStartedEventAttributes, WorkflowExecutionStartedEventAttributes,
            WorkflowTaskCompletedEventAttributes, history_event::Attributes,
        },
        sdk::v1::{
            WorkflowTaskCompletedMetadata,
            workflow_task_completed_metadata::LocalExecutionActivation,
        },
    },
};

#[rstest::rstest]
#[case::priority("priority", "Activity priority or fairness")]
#[case::fairness("fairness", "Activity priority or fairness")]
#[case::compatible_version("compatible", "an explicit Activity versioning intent")]
#[case::default_version("default", "an explicit Activity versioning intent")]
#[case::different_queue(
    "queue",
    "an Activity Task Queue different from the Workflow Task Queue"
)]
#[tokio::test]
async fn local_execution_conflict_fails_workflow_task(
    #[case] setting: &str,
    #[case] option: &'static str,
) {
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_workflow_task_scheduled_and_started();
    let mut client = mock_worker_client();
    client.expect_complete_workflow_task().never();
    client
        .expect_fail_workflow_task()
        .once()
        .returning(move |_, cause, failure| {
            assert_eq!(cause, WorkflowTaskFailedCause::BadLocalExecutionAttributes);
            assert!(failure.unwrap().message.contains(option));
            Ok(Default::default())
        });
    let mock = MockPollCfg::from_resp_batches(
        DEFAULT_WORKFLOW_TYPE,
        history,
        [ResponseType::AllHistory],
        client,
    );
    let core = mock_worker(build_mock_pollers(mock));
    let task = core.poll_workflow_activation().await.unwrap();
    let mut invalid = local_execution_activity(2);
    match setting {
        "priority" => {
            invalid.priority = Some(Priority {
                priority_key: 1,
                ..Default::default()
            })
        }
        "fairness" => {
            invalid.priority = Some(Priority {
                fairness_key: "tenant".into(),
                ..Default::default()
            })
        }
        "compatible" => invalid.versioning_intent = VersioningIntent::Compatible.into(),
        "default" => invalid.versioning_intent = VersioningIntent::Default.into(),
        "queue" => invalid.task_queue = "different-queue".into(),
        _ => unreachable!(),
    }
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![local_execution_activity(1).into(), invalid.into()],
    ))
    .await
    .unwrap();

    let eviction = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn local_execution_preserves_ordinary_dispatch_without_a_conflict() {
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_workflow_task_scheduled_and_started();
    let mut mock = MockPollCfg::from_resp_batches(
        DEFAULT_WORKFLOW_TYPE,
        history,
        [ResponseType::AllHistory],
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
                CommandType::ScheduleActivityTask,
                CommandType::ScheduleActivityTask,
                CommandType::CompleteWorkflowExecution,
            ]
        );
        Ok(Default::default())
    }));
    let core = mock_worker(build_mock_pollers(mock));
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            local_execution_activity(1).into(),
            ScheduleActivity {
                allow_local_execution: false,
                priority: Some(Priority {
                    priority_key: 1,
                    ..Default::default()
                }),
                ..local_execution_activity(2)
            }
            .into(),
            CompleteWorkflowExecution { result: None }.into(),
        ],
    ))
    .await
    .unwrap();

    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn local_execution_activity_ignores_inherited_priority_and_fairness() {
    let mut history = TestHistoryBuilder::default();
    history.add(WorkflowExecutionStartedEventAttributes {
        priority: Some(Priority {
            priority_key: 1,
            fairness_key: "tenant".into(),
            ..Default::default()
        }),
        ..default_wes_attribs()
    });
    history.add_workflow_task_scheduled_and_started();
    let mut mock = offered_local_execution_mock(history);
    mock.activity_responses = Some(vec![]);
    mock.completion_mock_fn = Some(Box::new(|completion| {
        assert_eq!(
            completion
                .commands
                .iter()
                .map(|c| c.command_type())
                .collect::<Vec<_>>(),
            [
                CommandType::LocalExecutionActivityScheduled,
                CommandType::LocalExecutionActivityResolved,
                CommandType::CompleteWorkflowExecution,
            ]
        );
        Ok(Default::default())
    }));
    let core = mock_worker(build_mock_pollers(mock));

    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        task.run_id,
        local_execution_activity(1).into(),
    ))
    .await
    .unwrap();
    let activity = tokio::time::timeout(Duration::from_secs(5), core.poll_activity_task())
        .await
        .expect("the opted-in Activity should start without a server Activity poll")
        .unwrap();
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: activity.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    })
    .await
    .unwrap();
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity {
                    seq: 1,
                    is_local: false,
                    ..
                }
            )),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        task.run_id,
        CompleteWorkflowExecution { result: None }.into(),
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

fn local_execution_activity(seq: u32) -> ScheduleActivity {
    ScheduleActivity {
        seq,
        activity_id: seq.to_string(),
        activity_type: "test_activity".into(),
        start_to_close_timeout: Some(Duration::from_secs(5).try_into().unwrap()),
        allow_local_execution: true,
        ..Default::default()
    }
}

#[rstest::rstest]
#[case::local_activity_first(true)]
#[case::local_execution_first(false)]
#[tokio::test]
async fn local_activity_and_local_execution_race(#[case] local_activity_first: bool) {
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_workflow_task_scheduled_and_started();
    let mut live = offered_local_execution_mock(history.clone());
    let winner_order = [local_activity_first, !local_activity_first];
    live.activity_responses = Some(vec![]);
    live.num_expected_completions = Some(1.into());
    live.completion_mock_fn = Some(Box::new(move |completion| {
        let results = completion
            .commands
            .iter()
            .filter_map(|c| match c.command_type() {
                CommandType::RecordMarker => Some(true),
                CommandType::LocalExecutionActivityResolved if c.activation_index == Some(0) => {
                    Some(false)
                }
                _ => None,
            });
        assert!(results.eq(winner_order));
        Ok(Default::default())
    }));

    history.add_workflow_task_completed();
    let completed = history.last_event().unwrap();
    let Some(Attributes::WorkflowTaskCompletedEventAttributes(attrs)) = &mut completed.attributes
    else {
        unreachable!();
    };
    attrs.started_event_id = 3;
    attrs.sdk_metadata = Some(WorkflowTaskCompletedMetadata {
        local_execution_activations: vec![LocalExecutionActivation {
            workflow_time: Some((SystemTime::now() + Duration::from_secs(1)).into()),
        }],
        ..Default::default()
    });
    let completed_id = completed.event_id;
    let scheduled = history.add(ActivityTaskScheduledEventAttributes {
        activity_id: "1".into(),
        activity_type: Some(ActivityType {
            name: local_execution_activity(1).activity_type,
        }),
        workflow_task_completed_event_id: completed_id,
        ..Default::default()
    });
    for (index, local_activity) in winner_order.into_iter().enumerate() {
        if local_activity {
            history.add_local_activity_marker(2, "2", Some(vec![1].into()), None, |marker| {
                marker.activation_index = Some(index as u64 + 1);
            });
        } else {
            let started = history.add_activity_task_started(scheduled);
            history.add_activity_task_completed(scheduled, started, vec![1].into());
            history.last_event().unwrap().activation_index = Some(0);
        }
    }
    history.add_workflow_execution_completed();
    let mut replay = MockPollCfg::from_resps(history, [ResponseType::AllHistory]);
    replay.num_expected_completions = Some(0.into());

    for (replaying, mock) in [(false, live), (true, replay)] {
        let core = mock_worker(build_mock_pollers(mock));
        tokio::time::timeout(Duration::from_secs(5), async {
            let task = core.poll_workflow_activation().await.unwrap();
            core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                task.run_id,
                vec![
                    schedule_local_activity_cmd(
                        2,
                        "2",
                        ActivityCancellationType::TryCancel,
                        Duration::from_secs(5),
                    ),
                    local_execution_activity(1).into(),
                ],
            ))
            .await
            .unwrap();
            let mut tokens = [None, None];
            if !replaying {
                for _ in 0..2 {
                    let token =
                        TaskToken::from(core.poll_activity_task().await.unwrap().task_token);
                    let index = usize::from(token.is_local_activity_task());
                    tokens[index] = Some(token.into_inner());
                }
            }
            for (index, local_activity) in winner_order.into_iter().enumerate() {
                if !replaying {
                    core.complete_activity_task(ActivityTaskCompletion {
                        task_token: tokens[usize::from(local_activity)].take().unwrap(),
                        result: Some(ActivityExecutionResult::ok(vec![1].into())),
                    })
                    .await
                    .unwrap();
                }
                let task = core.poll_workflow_activation().await.unwrap();
                assert_matches!(task.jobs.as_slice(), [WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::ResolveActivity(result)),
                }] if result.is_local == local_activity);
                let completion = if index == 0 {
                    WorkflowActivationCompletion::empty(task.run_id)
                } else {
                    WorkflowActivationCompletion::from_cmd(
                        task.run_id,
                        CompleteWorkflowExecution { result: None }.into(),
                    )
                };
                core.complete_workflow_activation(completion).await.unwrap();
            }
            if replaying {
                let task = core.poll_workflow_activation().await.unwrap();
                assert_matches!(task.jobs.as_slice(), [WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::RemoveFromCache(evict)),
                }] if evict.reason() != EvictionReason::Nondeterminism);
                core.complete_workflow_activation(WorkflowActivationCompletion::empty(task.run_id))
                    .await
                    .unwrap();
            }
        })
        .await
        .expect("both Activities should resolve within the same Workflow Task");
        core.drain_pollers_and_shutdown().await;
    }
}

#[tokio::test]
async fn local_execution_replays_timer_canceled_in_the_task_which_started_it() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();
    let first_time = SystemTime::now() + Duration::from_secs(1);
    let second_time = first_time + Duration::from_secs(1);
    let completed_id = t.add(WorkflowTaskCompletedEventAttributes {
        scheduled_event_id: 2,
        started_event_id: 3,
        sdk_metadata: Some(WorkflowTaskCompletedMetadata {
            local_execution_activations: vec![
                LocalExecutionActivation {
                    workflow_time: Some(first_time.into()),
                },
                LocalExecutionActivation {
                    workflow_time: Some(second_time.into()),
                },
            ],
            ..Default::default()
        }),
        ..Default::default()
    });
    let [canceled_timer, first_timer, second_timer] = ["1", "2", "3"].map(|id| {
        t.add(TimerStartedEventAttributes {
            timer_id: id.to_string(),
            workflow_task_completed_event_id: completed_id,
            ..Default::default()
        })
    });
    t.add_timer_fired(second_timer, "3".to_string());
    t.last_event().unwrap().activation_index = Some(0);
    t.add_timer_fired(first_timer, "2".to_string());
    t.last_event().unwrap().activation_index = Some(0);
    t.add(TimerCanceledEventAttributes {
        timer_id: "1".to_string(),
        started_event_id: canceled_timer,
        workflow_task_completed_event_id: completed_id,
        ..Default::default()
    });
    let last_timer = t.add(TimerStartedEventAttributes {
        timer_id: "4".to_string(),
        workflow_task_completed_event_id: completed_id,
        ..Default::default()
    });
    t.add_timer_fired(last_timer, "4".to_string());
    t.last_event().unwrap().activation_index = Some(1);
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
            start_timer_cmd(3, Duration::from_secs(1)),
        ],
    ))
    .await
    .unwrap();

    let task = core.poll_workflow_activation().await.unwrap();
    assert_eq!(task.timestamp, Some(first_time.into()));
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::FireTimer(FireTimer {
                    seq: 3
                })),
            },
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::FireTimer(FireTimer {
                    seq: 2
                })),
            }
        ]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            CancelTimer { seq: 1 }.into(),
            start_timer_cmd(4, Duration::from_secs(1)),
        ],
    ))
    .await
    .unwrap();

    let task = core.poll_workflow_activation().await.unwrap();
    assert_eq!(task.timestamp, Some(second_time.into()));
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(FireTimer {
                seq: 4
            })),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![CompleteWorkflowExecution { result: None }.into()],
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

    let mut mock = offered_local_execution_mock(t);
    mock.completion_mock_fn = Some(Box::new(|completion| {
        let commands: Vec<_> = completion
            .commands
            .iter()
            .map(|c| (c.command_type(), c.activation_index))
            .collect();
        assert_eq!(
            commands,
            [
                (CommandType::LocalExecutionTimerStarted, None),
                (CommandType::LocalExecutionTimerStarted, None),
                (CommandType::LocalExecutionTimerFired, Some(0)),
                (CommandType::LocalExecutionTimerCanceled, None),
                (CommandType::CompleteWorkflowExecution, None),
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

#[tokio::test]
async fn local_execution_checkpoints_before_evicting_a_waiting_run() {
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_workflow_task_scheduled_and_started();
    let mut mock = offered_local_execution_mock(history);
    let checkpointed = Arc::new(AtomicBool::new(false));
    let reported = checkpointed.clone();
    mock.num_expected_completions = Some(1.into());
    mock.completion_mock_fn = Some(Box::new(move |completion| {
        assert_matches!(completion.commands.as_slice(), [command]
            if command.command_type() == CommandType::LocalExecutionTimerStarted);
        reported.store(true, Ordering::Release);
        Ok(Default::default())
    }));
    let core = mock_worker(build_mock_pollers(mock));

    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        &task.run_id,
        armable_timer(1, Duration::from_secs(60)),
    ))
    .await
    .unwrap();
    assert!(!checkpointed.load(Ordering::Acquire));

    core.request_wf_eviction(
        &task.run_id,
        "evict waiting run",
        EvictionReason::LangRequested,
    );
    let eviction = tokio::time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
        .await
        .expect("the local timer should be handed off without waiting for it to fire")
        .unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
        }]
    );
    assert!(checkpointed.load(Ordering::Acquire));
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    core.drain_pollers_and_shutdown().await;
}

fn offered_local_execution_mock(history: TestHistoryBuilder) -> MockPollCfg {
    let mut poll = hist_to_poll_resp(&history, DEFAULT_WORKFLOW_TYPE, ResponseType::AllHistory);
    poll.started_time = Some(SystemTime::now().into());
    poll.local_workflow_execution = true;
    MockPollCfg::from_resp_batches(
        DEFAULT_WORKFLOW_TYPE,
        history,
        [ResponseType::Raw(poll.resp)],
        mock_worker_client(),
    )
}

fn armable_timer(seq: u32, duration: Duration) -> workflow_command::Variant {
    StartTimer {
        seq,
        start_to_fire_timeout: Some(duration.try_into().unwrap()),
        allow_local_execution: true,
    }
    .into()
}
