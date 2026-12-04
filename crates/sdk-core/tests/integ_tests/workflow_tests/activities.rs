use crate::{
    common::{
        ActivationAssertionsInterceptor, CLI_VERSION_OVERRIDE_ENV_VAR, CoreWfStarter,
        FailOnNondeterminismInterceptor, INTEG_CLIENT_IDENTITY, WorkflowHandleExt,
        activity_functions::StdActivities, eventually, init_core_and_create_wf,
        init_core_replay_preloaded, init_integ_telem,
    },
    shared_tests,
};
use anyhow::anyhow;
use assert_matches::assert_matches;
use futures_util::FutureExt;
use std::{
    env,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use temporalio_client::{
    ActivityIdentifier, UntypedWorkflow, WorkflowExecuteUpdateOptions, WorkflowGetResultOptions,
    WorkflowSignalOptions, WorkflowStartOptions, WorkflowTerminateOptions,
};

use temporalio_common::{
    UntypedActivity,
    data_converters::RawValue,
    error::{ApplicationFailure, IncomingError},
    protos::{
        coresdk::{
            ActivityHeartbeat, ActivityTaskCompletion, AsJsonPayloadExt, IntoCompletion,
            activity_result::{
                self, ActivityExecutionResult, ActivityResolution, activity_resolution as act_res,
            },
            activity_task::activity_task as act_task,
            workflow_activation::{
                FireTimer, ResolveActivity, WorkflowActivationJob, workflow_activation_job,
            },
            workflow_commands::{
                ActivityCancellationType, RequestCancelActivity, ScheduleActivity, StartTimer,
                workflow_command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::{ActivityType, Payload, RetryPolicy},
            enums::v1::{
                CommandType, EventType, RetryState as ProtoRetryState, WorkflowTaskFailedCause,
            },
            failure::v1::{ActivityFailureInfo, Failure, failure::FailureInfo},
            history::v1::history_event::Attributes::{self, WorkflowTaskFailedEventAttributes},
            sdk::v1::UserMetadata,
        },
    },
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityExecutionError, ActivityOptions, CancellableFuture, ChildWorkflowOptions,
    LocalActivityOptions, MemoValue, RetryState, SyncWorkflowContext, TimeoutType, TimerOptions,
    WorkflowContext, WorkflowContextView, WorkflowResult,
    activities::{ActivityContext, ActivityError},
    interceptors::{
        ActivityInboundInterceptor, ExecuteActivityInput, ExecuteActivityOutput,
        ExecuteActivityResult, Next,
    },
    runtime::{AutoscalingOptions, PollerBehavior},
};
use temporalio_sdk_core::{
    CoreRuntime, RuntimeOptions, prost_dur,
    replay::{
        DEFAULT_ACTIVITY_TYPE, DEFAULT_WORKFLOW_TYPE, HistoryForReplay, TestHistoryBuilder,
        canned_histories,
    },
    test_help::{
        MockPollCfg, ResponseType, WorkerExt, WorkerTestHelpers, mock_worker_client,
        schedule_activity_cmd,
    },
};
use tokio::{
    join,
    sync::{Notify, Semaphore},
    time::sleep,
};
use tracing::warn;

#[workflow]
#[derive(Default)]
pub(crate) struct OneActivityWorkflow;

#[workflow_methods]
impl OneActivityWorkflow {
    #[run]
    pub(crate) async fn run(
        ctx: &mut WorkflowContext<Self>,
        input: String,
    ) -> WorkflowResult<String> {
        let r = ctx
            .execute_activity(
                StdActivities::echo,
                input,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
            )
            .await?;
        Ok(r)
    }
}

#[workflow]
#[derive(Default)]
struct TwoSpeculativeActivities;

#[workflow_methods]
impl TwoSpeculativeActivities {
    #[run(name = "two_speculative_activities")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let first = ctx
            .execute_activity(
                StdActivities::echo,
                "first".to_owned(),
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                    .try_execute_locally(true)
                    .build(),
            )
            .await?;
        let second = ctx
            .execute_activity(
                StdActivities::echo,
                first,
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                    .try_execute_locally(true)
                    .build(),
            )
            .await?;
        assert_eq!(second, "first");
        Ok(())
    }
}

#[tokio::test]
async fn ordinary_activities_complete_before_one_workflow_task_commit() {
    check_ordinary_activities_complete_before_one_workflow_task_commit(false).await;
}

#[tokio::test]
async fn ordinary_activities_complete_before_one_workflow_task_commit_without_cache() {
    tokio::time::timeout(
        Duration::from_secs(12),
        check_ordinary_activities_complete_before_one_workflow_task_commit(true),
    )
    .await
    .unwrap();
}

async fn check_ordinary_activities_complete_before_one_workflow_task_commit(without_cache: bool) {
    let wf_name = "two_speculative_activities";
    let mut starter = CoreWfStarter::new(wf_name);
    if without_cache {
        starter.sdk_config.max_cached_workflows = 0;
        starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    }
    starter
        .sdk_config
        .register_activities(StdActivities)
        .register_workflow::<TwoSpeculativeActivities>()
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = starter.start_with_worker(wf_name, &mut worker).await;
    worker.run_until_done().await.unwrap();

    let history = starter.get_history().await;
    let event_types: Vec<_> = history
        .events
        .iter()
        .map(|event| event.event_type())
        .collect();
    assert!(!event_types.iter().any(|kind| matches!(
        kind,
        EventType::WorkflowTaskFailed | EventType::WorkflowTaskTimedOut
    )));
    assert_eq!(
        event_types
            .iter()
            .filter(|event| **event == EventType::WorkflowTaskStarted)
            .count(),
        1
    );
    assert_eq!(
        event_types
            .iter()
            .filter(|event| **event == EventType::ActivityTaskScheduled)
            .count(),
        2
    );
    assert_eq!(
        event_types
            .iter()
            .filter(|event| **event == EventType::ActivityTaskStarted)
            .count(),
        2
    );
    assert_eq!(
        event_types
            .iter()
            .filter(|event| **event == EventType::ActivityTaskCompleted)
            .count(),
        2
    );
    assert!(
        handle
            .fetch_history_and_replay(&mut worker)
            .await
            .unwrap()
            .is_some()
    );
}

#[workflow]
#[derive(Default)]
struct ActivityTimerActivityWorkflow;

#[workflow_methods]
impl ActivityTimerActivityWorkflow {
    #[run(name = "activity_timer_activity")]
    async fn run(
        ctx: &mut WorkflowContext<Self>,
        speculative_timers: bool,
    ) -> WorkflowResult<String> {
        let mut value = String::new();
        let activity_options = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
            .try_execute_locally(true)
            .build();
        for burst in ['a', 'b', 'c'] {
            for step in ['1', '2'] {
                value.push(burst);
                value.push(step);
                value = ctx
                    .execute_activity(StdActivities::echo, value, activity_options.clone())
                    .await?;
            }
            if burst != 'c' {
                ctx.timer(
                    TimerOptions::builder(Duration::from_millis(2200))
                        .try_execute_locally(speculative_timers)
                        .build(),
                )
                .await;
            }
        }
        Ok(value)
    }
}

#[rstest::rstest]
#[case::speculative_timers(true)]
#[case::server_timers(false)]
#[tokio::test]
async fn leased_activity_bursts_between_timers_replay(#[case] speculative_timers: bool) {
    let runtime = CoreRuntime::new_assume_tokio(
        RuntimeOptions::builder()
            .heartbeat_interval(Some(Duration::from_secs(1)))
            .build()
            .unwrap(),
    )
    .unwrap();
    let mut starter = CoreWfStarter::new_with_runtime("leased_activity_bursts", runtime);
    starter.workflow_options.use_workflow_task_lease = true;
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    starter.sdk_config.max_workflow_task_lease_duration = Some(Duration::from_secs(30));
    starter
        .sdk_config
        .register_activities(StdActivities)
        .register_workflow::<ActivityTimerActivityWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;
    worker.wait_for_workflow_task_leases().await;
    let handle = worker
        .submit_workflow(
            ActivityTimerActivityWorkflow::run,
            speculative_timers,
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(15),
        worker.run_until_done_intercepted(Some(FailOnNondeterminismInterceptor {})),
    )
    .await
    .unwrap()
    .unwrap();

    let events = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let mut expected = vec![EventType::WorkflowExecutionStarted];
    for burst in 0..3 {
        if burst == 0 || !speculative_timers {
            expected.extend([
                EventType::WorkflowTaskScheduled,
                EventType::WorkflowTaskStarted,
            ]);
        }
        for _ in 0..2 {
            expected.extend([
                EventType::ActivityTaskScheduled,
                EventType::ActivityTaskStarted,
                EventType::ActivityTaskCompleted,
            ]);
        }
        if burst < 2 {
            expected.push(EventType::TimerStarted);
            if !speculative_timers {
                expected.push(EventType::WorkflowTaskCompleted);
            }
            expected.push(EventType::TimerFired);
        }
    }
    expected.extend([
        EventType::WorkflowTaskCompleted,
        EventType::WorkflowExecutionCompleted,
    ]);
    assert_eq!(
        events
            .iter()
            .map(|event| event.event_type())
            .collect::<Vec<_>>(),
        expected,
    );
    let result = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(result, "a1a2b1b2c1c2");
    assert_eq!(
        handle.fetch_history_and_replay(&mut worker).await.unwrap(),
        Some(result.as_json_payload().unwrap()),
    );
}

#[workflow]
#[derive(Default)]
struct SpeculativeActivityWithCommands;

#[workflow_methods]
impl SpeculativeActivityWithCommands {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, start_child: bool) -> WorkflowResult<String> {
        let options = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
            .try_execute_locally(true)
            .build();
        if !start_child {
            assert!(ctx.patched("before-first-activity"));
        }
        let first = ctx
            .execute_activity(StdActivities::echo, "first".to_owned(), options.clone())
            .await?;
        let child = if start_child {
            Some(ctx.start_child_workflow(
                SpeculationBoundaryChild::run,
                (),
                ChildWorkflowOptions::default(),
            ))
        } else {
            ctx.upsert_memo([("activity_result", Some(MemoValue::new(first.clone())))])?;
            assert!(ctx.patched("before-second-activity"));
            None
        };
        let result = ctx
            .execute_activity(StdActivities::echo, first, options)
            .await?;
        if let Some(child) = child {
            child.await.expect("child should start").result().await?;
        } else {
            ctx.upsert_memo([("final_result", Some(MemoValue::new(result.clone())))])?;
        }
        Ok(result)
    }
}

#[workflow]
#[derive(Default)]
struct SpeculationBoundaryChild;

#[workflow_methods]
impl SpeculationBoundaryChild {
    #[run]
    async fn run(_ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        Ok(())
    }
}

#[rstest::rstest]
#[case::metadata_keeps_task_open(false, false, [true, true])]
#[case::child_start_completes_task(true, false, [true, true])]
#[case::omit_only_speculative_input(true, true, [false, true])]
#[tokio::test]
async fn leased_activity_command_boundary(
    #[case] start_child: bool,
    #[case] omit_inputs: bool,
    #[case] expected_inputs: [bool; 2],
) {
    let runtime = CoreRuntime::new_assume_tokio(
        RuntimeOptions::builder()
            .heartbeat_interval(Some(Duration::from_secs(1)))
            .build()
            .unwrap(),
    )
    .unwrap();
    let mut starter = CoreWfStarter::new_with_runtime("leased_activity_command_boundary", runtime);
    starter.workflow_options.use_workflow_task_lease = true;
    starter.sdk_config.max_workflow_task_lease_duration = Some(Duration::from_secs(30));
    if omit_inputs {
        starter
            .sdk_config
            .omit_completed_speculative_activity_inputs = true;
    }
    starter
        .sdk_config
        .register_activities(StdActivities)
        .register_workflow::<SpeculativeActivityWithCommands>()
        .unwrap()
        .register_workflow::<SpeculationBoundaryChild>()
        .unwrap();
    let mut worker = starter.worker().await;
    worker.wait_for_workflow_task_leases().await;
    let handle = worker
        .submit_workflow(
            SpeculativeActivityWithCommands::run,
            start_child,
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(15),
        worker.run_until_done_intercepted(Some(FailOnNondeterminismInterceptor {})),
    )
    .await
    .unwrap()
    .unwrap();

    let history = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let scheduled_inputs: Vec<_> = history
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) => {
                Some(attrs.input.is_some())
            }
            _ => None,
        })
        .collect();
    assert_eq!(scheduled_inputs, expected_inputs);
    let events: Vec<_> = history
        .iter()
        .map(|event| event.event_type())
        .filter(|event| {
            matches!(
                event,
                EventType::ActivityTaskScheduled
                    | EventType::ActivityTaskStarted
                    | EventType::ActivityTaskCompleted
                    | EventType::WorkflowTaskCompleted
                    | EventType::WorkflowTaskFailed
                    | EventType::WorkflowTaskTimedOut
                    | EventType::MarkerRecorded
                    | EventType::UpsertWorkflowSearchAttributes
                    | EventType::WorkflowPropertiesModified
                    | EventType::StartChildWorkflowExecutionInitiated
            )
        })
        .collect();
    if start_child {
        // Both the child start and the second Activity are dispatched by the Server.
        assert!(
            events.starts_with(&[
                EventType::ActivityTaskScheduled,
                EventType::ActivityTaskStarted,
                EventType::ActivityTaskCompleted,
                EventType::WorkflowTaskCompleted,
                EventType::StartChildWorkflowExecutionInitiated,
                EventType::ActivityTaskScheduled,
            ]),
            "{events:?}"
        );
        assert!(!events.iter().any(|event| matches!(
            event,
            EventType::WorkflowTaskFailed | EventType::WorkflowTaskTimedOut
        )));
        assert_eq!(
            history
                .iter()
                .map(|event| event.event_type())
                .filter(|event| matches!(
                    event,
                    EventType::StartChildWorkflowExecutionInitiated
                        | EventType::ChildWorkflowExecutionStarted
                        | EventType::ChildWorkflowExecutionCompleted
                ))
                .collect::<Vec<_>>(),
            [
                EventType::StartChildWorkflowExecutionInitiated,
                EventType::ChildWorkflowExecutionStarted,
                EventType::ChildWorkflowExecutionCompleted,
            ]
        );
    } else {
        assert_eq!(
            events,
            [
                EventType::MarkerRecorded,
                EventType::UpsertWorkflowSearchAttributes,
                EventType::ActivityTaskScheduled,
                EventType::ActivityTaskStarted,
                EventType::ActivityTaskCompleted,
                EventType::WorkflowPropertiesModified,
                EventType::MarkerRecorded,
                EventType::UpsertWorkflowSearchAttributes,
                EventType::ActivityTaskScheduled,
                EventType::ActivityTaskStarted,
                EventType::ActivityTaskCompleted,
                EventType::WorkflowPropertiesModified,
                EventType::WorkflowTaskCompleted,
            ]
        );
    }
    let result = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(result, "first");
    assert_eq!(
        handle.fetch_history_and_replay(&mut worker).await.unwrap(),
        Some(result.as_json_payload().unwrap()),
    );
}

#[workflow]
#[derive(Default)]
struct SerialLocalAndSpeculativeWorkflow;

#[workflow_methods]
impl SerialLocalAndSpeculativeWorkflow {
    #[run]
    async fn run(
        ctx: &mut WorkflowContext<Self>,
        speculative_timer: bool,
    ) -> WorkflowResult<String> {
        let value = ctx
            .execute_local_activity(
                StdActivities::echo,
                "local".to_owned(),
                LocalActivityOptions::default(),
            )
            .await?;
        let value = ctx
            .execute_activity(
                StdActivities::echo,
                format!("{value}-activity"),
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                    .try_execute_locally(true)
                    .build(),
            )
            .await?;
        let value = ctx
            .execute_local_activity(
                StdActivities::echo,
                format!("{value}-local"),
                LocalActivityOptions::default(),
            )
            .await?;
        ctx.timer(
            TimerOptions::builder(Duration::from_millis(20))
                .try_execute_locally(speculative_timer)
                .build(),
        )
        .await;
        Ok(value)
    }
}

#[rstest::rstest]
#[case::speculative_timer(true)]
#[case::server_timer(false)]
#[tokio::test]
async fn serial_local_and_speculative_work(#[case] speculative_timer: bool) {
    let mut starter = CoreWfStarter::new("serial_local_and_speculative_work");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(10));
    starter
        .sdk_config
        .register_activities(StdActivities)
        .register_workflow::<SerialLocalAndSpeculativeWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            SerialLocalAndSpeculativeWorkflow::run,
            speculative_timer,
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(15),
        worker.run_until_done_intercepted(Some(FailOnNondeterminismInterceptor {})),
    )
    .await
    .unwrap()
    .unwrap();

    let events = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let mut expected = vec![
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::MarkerRecorded,
        EventType::ActivityTaskScheduled,
        EventType::ActivityTaskStarted,
        EventType::ActivityTaskCompleted,
        EventType::MarkerRecorded,
        EventType::TimerStarted,
    ];
    if speculative_timer {
        expected.push(EventType::TimerFired);
    } else {
        expected.extend([
            EventType::WorkflowTaskCompleted,
            EventType::TimerFired,
            EventType::WorkflowTaskScheduled,
            EventType::WorkflowTaskStarted,
        ]);
    }
    expected.extend([
        EventType::WorkflowTaskCompleted,
        EventType::WorkflowExecutionCompleted,
    ]);
    assert_eq!(
        events
            .iter()
            .map(|event| event.event_type())
            .collect::<Vec<_>>(),
        expected
    );
    let result = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(result, "local-activity-local");
    assert_eq!(
        handle.fetch_history_and_replay(&mut worker).await.unwrap(),
        Some(result.as_json_payload().unwrap()),
    );
}

struct HeldSpeculativeActivity {
    started: Arc<Notify>,
    release: Arc<Notify>,
    cancelled: Arc<Notify>,
    executions: Arc<std::sync::atomic::AtomicUsize>,
}

#[activities]
impl HeldSpeculativeActivity {
    #[activity]
    async fn held(self: Arc<Self>, ctx: ActivityContext) -> Result<(), ActivityError> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        ctx.record_heartbeat("before handoff").await?;
        self.started.notify_one();
        tokio::select! {
            _ = self.release.notified() => {}
            _ = ctx.cancelled() => {
                self.cancelled.notify_one();
                return Err(ActivityError::cancelled());
            }
        }
        ctx.record_heartbeat("after handoff").await?;
        Ok(())
    }
}

#[workflow]
#[derive(Default)]
struct HandoffSpeculativeActivity {
    signal_seen: bool,
}

#[workflow_methods]
impl HandoffSpeculativeActivity {
    #[run(name = "handoff_speculative_activity")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<bool> {
        ctx.execute_activity(
            HeldSpeculativeActivity::held,
            (),
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
                .try_execute_locally(true)
                .build(),
        )
        .await?;
        Ok(ctx.state(|state| state.signal_seen))
    }

    #[signal]
    fn wake(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.signal_seen = true;
    }

    #[query]
    fn ready(&self, _ctx: &WorkflowContextView) -> bool {
        true
    }

    #[update]
    fn update_ready(&mut self, _ctx: &mut SyncWorkflowContext<Self>) -> bool {
        true
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LeasedTaskTrigger {
    Duration,
    Events,
    Signal,
    Query,
    Update,
    Termination,
    WorkflowTimeout,
    NoOptIn,
}

#[tokio::test]
async fn workflow_task_lease_duration_extends_original_timeout() {
    check_workflow_task_lease(LeasedTaskTrigger::Duration).await;
}

#[tokio::test]
async fn workflow_task_lease_event_limit_wins_over_duration() {
    check_workflow_task_lease(LeasedTaskTrigger::Events).await;
}

#[tokio::test]
async fn workflow_task_lease_signal_requests_commit() {
    check_workflow_task_lease(LeasedTaskTrigger::Signal).await;
}

#[tokio::test]
async fn workflow_task_lease_query_requests_commit() {
    check_workflow_task_lease(LeasedTaskTrigger::Query).await;
}

#[tokio::test]
async fn workflow_task_lease_update_requests_commit() {
    check_workflow_task_lease(LeasedTaskTrigger::Update).await;
}

#[tokio::test]
async fn workflow_task_lease_termination_discards_speculative_work() {
    check_workflow_task_lease(LeasedTaskTrigger::Termination).await;
}

#[tokio::test]
async fn workflow_task_lease_workflow_timeout_discards_speculative_work() {
    check_workflow_task_lease(LeasedTaskTrigger::WorkflowTimeout).await;
}

#[tokio::test]
async fn workflow_task_lease_preserves_timeout_for_workflows_without_opt_in() {
    check_workflow_task_lease(LeasedTaskTrigger::NoOptIn).await;
}

async fn check_workflow_task_lease(trigger: LeasedTaskTrigger) {
    let runtime = CoreRuntime::new_assume_tokio(
        RuntimeOptions::builder()
            .heartbeat_interval(Some(Duration::from_secs(1)))
            .build()
            .unwrap(),
    )
    .unwrap();
    let mut starter = CoreWfStarter::new_with_runtime("workflow_task_lease", runtime);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    starter.workflow_options.use_workflow_task_lease = trigger != LeasedTaskTrigger::NoOptIn;
    if trigger == LeasedTaskTrigger::WorkflowTimeout {
        starter.workflow_options.run_timeout = Some(Duration::from_secs(4));
    }
    starter.sdk_config.max_workflow_task_lease_duration =
        Some(if trigger == LeasedTaskTrigger::Duration {
            Duration::from_secs(4)
        } else {
            Duration::from_secs(30)
        });
    starter.sdk_config.max_workflow_task_lease_events = match trigger {
        LeasedTaskTrigger::Duration => Some(100),
        LeasedTaskTrigger::Events => Some(1),
        _ => None,
    };
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let cancelled = Arc::new(Notify::new());
    let executions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    starter
        .sdk_config
        .register_activities(HeldSpeculativeActivity {
            started: started.clone(),
            release: release.clone(),
            cancelled: cancelled.clone(),
            executions: executions.clone(),
        })
        .register_workflow::<HandoffSpeculativeActivity>()
        .unwrap();
    let mut worker = starter.worker().await;
    worker.wait_for_workflow_task_leases().await;
    let client = starter.get_core_client().await;
    let handle = client
        .start_workflow(
            HandoffSpeculativeActivity::run,
            (),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    let shutdown = worker.inner_mut().shutdown_handle();
    let driver = async {
        started.notified().await;
        match trigger {
            LeasedTaskTrigger::Duration => {
                // Observe the still-open task after the original server timeout would have fired.
                sleep(Duration::from_secs(2)).await;
                let events = handle
                    .fetch_history(Default::default())
                    .into_events()
                    .await
                    .unwrap();
                assert!(!events.iter().any(|event| matches!(
                    event.event_type(),
                    EventType::WorkflowTaskCompleted | EventType::WorkflowTaskTimedOut
                )));
            }
            LeasedTaskTrigger::Events | LeasedTaskTrigger::NoOptIn => {}
            LeasedTaskTrigger::Signal => {
                handle
                    .signal(HandoffSpeculativeActivity::wake, (), Default::default())
                    .await
                    .unwrap();
            }
            LeasedTaskTrigger::Query => {
                assert!(
                    tokio::time::timeout(
                        Duration::from_secs(8),
                        handle.query(HandoffSpeculativeActivity::ready, (), Default::default())
                    )
                    .await
                    .unwrap()
                    .unwrap()
                );
            }
            LeasedTaskTrigger::Update => {
                assert!(
                    tokio::time::timeout(
                        Duration::from_secs(8),
                        handle.execute_update(
                            HandoffSpeculativeActivity::update_ready,
                            (),
                            WorkflowExecuteUpdateOptions::default(),
                        ),
                    )
                    .await
                    .unwrap()
                    .unwrap()
                );
            }
            LeasedTaskTrigger::Termination | LeasedTaskTrigger::WorkflowTimeout => {
                if trigger == LeasedTaskTrigger::Termination {
                    handle
                        .terminate(WorkflowTerminateOptions::default())
                        .await
                        .unwrap();
                }
                tokio::time::timeout(Duration::from_secs(8), cancelled.notified())
                    .await
                    .unwrap();
                let events = handle
                    .fetch_history(Default::default())
                    .into_events()
                    .await
                    .unwrap();
                assert!(
                    !events
                        .iter()
                        .any(|event| event.event_type() == EventType::ActivityTaskScheduled)
                );
                let expected = if trigger == LeasedTaskTrigger::Termination {
                    EventType::WorkflowExecutionTerminated
                } else {
                    EventType::WorkflowExecutionTimedOut
                };
                assert_eq!(events.last().unwrap().event_type(), expected);
                shutdown();
                return;
            }
        }
        eventually(
            || async {
                let events = handle
                    .fetch_history(Default::default())
                    .into_events()
                    .await?;
                if events
                    .iter()
                    .any(|event| event.event_type() == EventType::WorkflowTaskCompleted)
                {
                    Ok(())
                } else {
                    Err(anyhow!("leased task has not committed"))
                }
            },
            Duration::from_secs(8),
        )
        .await
        .unwrap();
        release.notify_one();
        assert_eq!(
            handle
                .get_result(WorkflowGetResultOptions::default())
                .await
                .unwrap(),
            trigger == LeasedTaskTrigger::Signal
        );
        shutdown();
    };
    let ((), result) = tokio::time::timeout(Duration::from_secs(20), async {
        join!(driver, worker.inner_mut().run())
    })
    .await
    .expect("leased workflow did not finish");
    result.unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let events = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let force_closed = matches!(
        trigger,
        LeasedTaskTrigger::Termination | LeasedTaskTrigger::WorkflowTimeout
    );
    assert!(
        !events
            .iter()
            .any(|event| event.event_type() == EventType::WorkflowTaskTimedOut)
    );
    assert_eq!(
        events
            .iter()
            .filter_map(|event| match &event.attributes {
                Some(WorkflowTaskFailedEventAttributes(attrs)) => Some(attrs.cause()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        if force_closed {
            vec![WorkflowTaskFailedCause::ForceCloseCommand]
        } else {
            vec![]
        },
    );
    let expected = match trigger {
        LeasedTaskTrigger::Termination | LeasedTaskTrigger::WorkflowTimeout => None,
        _ => Some(
            (trigger == LeasedTaskTrigger::Signal)
                .as_json_payload()
                .unwrap(),
        ),
    };
    assert_eq!(
        handle.fetch_history_and_replay(&mut worker).await.unwrap(),
        expected
    );
    assert_eq!(executions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn running_speculative_activity_continues_after_checkpoint() {
    let wf_name = "handoff_speculative_activity";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(3));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let executions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    starter
        .sdk_config
        .register_activities(HeldSpeculativeActivity {
            started: started.clone(),
            release: release.clone(),
            cancelled: Arc::new(Notify::new()),
            executions: executions.clone(),
        })
        .register_workflow::<HandoffSpeculativeActivity>()
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = starter.start_with_worker(wf_name, &mut worker).await;
    let driver = async {
        started.notified().await;
        eventually(
            || async {
                let events = handle
                    .fetch_history(Default::default())
                    .into_events()
                    .await?;
                if events
                    .iter()
                    .any(|event| event.event_type() == EventType::WorkflowTaskCompleted)
                {
                    Ok(())
                } else {
                    Err(anyhow!(
                        "workflow task has not flushed the running activity"
                    ))
                }
            },
            Duration::from_secs(15),
        )
        .await
        .unwrap();
        release.notify_one();
    };
    let ((), worker_result) = join!(driver, worker.run_until_done());
    worker_result.unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let history = starter.get_history().await;
    assert!(
        history
            .events
            .iter()
            .any(|event| event.event_type() == EventType::WorkflowExecutionCompleted)
    );
    assert!(
        !history
            .events
            .iter()
            .any(|event| event.event_type() == EventType::WorkflowTaskFailed)
    );
    assert_eq!(
        history
            .events
            .iter()
            .filter(|event| event.event_type() == EventType::ActivityTaskScheduled)
            .count(),
        1
    );
    assert_eq!(
        history
            .events
            .iter()
            .filter(|event| event.event_type() == EventType::ActivityTaskStarted)
            .count(),
        1
    );
    assert_eq!(
        history
            .events
            .iter()
            .filter(|event| event.event_type() == EventType::ActivityTaskCompleted)
            .count(),
        1
    );
    assert!(
        handle
            .fetch_history_and_replay(&mut worker)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(executions.load(Ordering::SeqCst), 1);
}

struct CancelAfterHandoffActivity {
    started: Arc<Notify>,
    cancel_committed: Option<Arc<Notify>>,
}

#[activities]
impl CancelAfterHandoffActivity {
    #[activity]
    async fn held(self: Arc<Self>, ctx: ActivityContext) -> Result<(), ActivityError> {
        if self.cancel_committed.is_some() {
            ctx.record_heartbeat("before handoff").await?;
        }
        self.started.notify_one();
        if let Some(cancel_committed) = &self.cancel_committed {
            cancel_committed.notified().await;
            ctx.record_heartbeat("after cancel request").await?;
        }
        ctx.cancelled().await;
        Err(ActivityError::cancelled())
    }
}

#[workflow]
#[derive(Default)]
struct CancelAfterHandoff {
    cancel: bool,
}

#[workflow_methods]
impl CancelAfterHandoff {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let activity = ctx.execute_activity(
            CancelAfterHandoffActivity::held,
            (),
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(20))
                .try_execute_locally(true)
                .cancellation_type(ActivityCancellationType::WaitCancellationCompleted)
                .build(),
        );
        ctx.wait_condition(|state| state.cancel).await?;
        activity.cancel();
        assert_matches!(activity.await, Err(ActivityExecutionError::Cancelled(_)));
        Ok(())
    }

    #[signal]
    fn stop(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.cancel = true;
    }
}

#[rstest::rstest]
#[case::heartbeat(false)]
#[case::push(true)]
#[tokio::test]
async fn speculative_activity_can_be_canceled_on_a_later_workflow_task(#[case] push: bool) {
    let mut starter = if push {
        let runtime = CoreRuntime::new_assume_tokio(
            RuntimeOptions::builder()
                .heartbeat_interval(Some(Duration::from_secs(1)))
                .build()
                .unwrap(),
        )
        .unwrap();
        let mut starter =
            CoreWfStarter::new_with_runtime("push_cancel_after_activity_handoff", runtime);
        starter.sdk_config.max_workflow_task_lease_duration = Some(Duration::from_secs(15));
        starter
    } else {
        CoreWfStarter::new("cancel_after_activity_handoff")
    };
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    let started = Arc::new(Notify::new());
    let cancel_committed = (!push).then(|| Arc::new(Notify::new()));
    starter
        .sdk_config
        .register_activities(CancelAfterHandoffActivity {
            started: started.clone(),
            cancel_committed: cancel_committed.clone(),
        })
        .register_workflow::<CancelAfterHandoff>()
        .unwrap();
    let mut worker = starter.worker().await;
    if push {
        worker.wait_for_workflow_task_leases().await;
    }
    let handle = worker
        .submit_workflow(
            CancelAfterHandoff::run,
            (),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    let driver = async {
        started.notified().await;
        for expected in [
            EventType::WorkflowTaskCompleted,
            EventType::ActivityTaskCancelRequested,
        ] {
            eventually(
                || async {
                    let events = handle
                        .fetch_history(Default::default())
                        .into_events()
                        .await?;
                    if events.iter().any(|event| event.event_type() == expected) {
                        Ok(())
                    } else {
                        Err(anyhow!("waiting for {expected:?}"))
                    }
                },
                Duration::from_secs(5),
            )
            .await?;
            if expected == EventType::WorkflowTaskCompleted {
                let description = handle.describe(Default::default()).await?;
                let [pending] = description.raw_description.pending_activities.as_slice() else {
                    panic!("expected one adopted activity");
                };
                assert_eq!(pending.heartbeat_details.is_some(), !push);
                if !push {
                    assert!(pending.last_heartbeat_time.is_some());
                }
                handle
                    .signal(CancelAfterHandoff::stop, (), Default::default())
                    .await?;
            }
        }
        if let Some(cancel_committed) = cancel_committed {
            cancel_committed.notify_one();
        }
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(12), async {
        tokio::try_join!(
            driver,
            worker.run_until_done_intercepted(Some(FailOnNondeterminismInterceptor {}))
        )
    })
    .await
    .unwrap()
    .unwrap();
    handle.get_result(Default::default()).await.unwrap();
    let events = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .map(|event| event.event_type())
            .filter(|kind| matches!(
                kind,
                EventType::WorkflowTaskFailed
                    | EventType::WorkflowTaskTimedOut
                    | EventType::ActivityTaskScheduled
                    | EventType::ActivityTaskStarted
                    | EventType::ActivityTaskCancelRequested
                    | EventType::ActivityTaskCanceled
            ))
            .collect::<Vec<_>>(),
        [
            EventType::ActivityTaskScheduled,
            EventType::ActivityTaskCancelRequested,
            EventType::ActivityTaskStarted,
            EventType::ActivityTaskCanceled,
        ]
    );
    assert!(
        handle
            .fetch_history_and_replay(&mut worker)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn speculative_activity_result_waits_for_winner_commands() {
    check_result_during_speculative_activation(false).await;
}

#[tokio::test]
async fn speculative_activity_result_racing_checkpoint_is_reported_once() {
    check_result_during_speculative_activation(true).await;
}

async fn check_result_during_speculative_activation(checkpoint: bool) {
    let mut starter = init_core_and_create_wf("result_during_speculative_activation").await;
    let core = starter.get_core_worker().await;
    let first_activation = core.poll_workflow_activation().await.unwrap();
    let run_id = first_activation.run_id;
    let schedule = |seq: u32| {
        ScheduleActivity {
            seq,
            activity_id: seq.to_string(),
            activity_type: DEFAULT_ACTIVITY_TYPE.to_string(),
            task_queue: starter.get_task_queue().to_string(),
            start_to_close_timeout: Some(prost_dur!(from_secs(10))),
            cancellation_type: ActivityCancellationType::WaitCancellationCompleted as i32,
            try_execute_locally: true,
            ..Default::default()
        }
        .into()
    };
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        run_id.clone(),
        vec![schedule(1), schedule(2)],
    ))
    .await
    .unwrap();
    let winner = core.poll_activity_task().await.unwrap();
    let loser = core.poll_activity_task().await.unwrap();
    assert!(
        temporalio_common::protos::TaskToken::from(winner.task_token.clone())
            .is_speculative_activity_task()
    );
    assert!(
        temporalio_common::protos::TaskToken::from(loser.task_token.clone())
            .is_speculative_activity_task()
    );
    let complete_activity = |task_token| ActivityTaskCompletion {
        task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    };
    core.complete_activity_task(complete_activity(winner.task_token))
        .await
        .unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity { seq: 1, .. }
            ))
        }]
    );

    // Poll once to deliver the result before sending commands from the winner's activation.
    let mut late_result =
        std::pin::pin!(core.complete_activity_task(complete_activity(loser.task_token)));
    assert!(futures_util::poll!(&mut late_result).is_pending());
    let command: workflow_command::Variant = if checkpoint {
        StartTimer {
            seq: 0,
            start_to_fire_timeout: Some(prost_dur!(from_secs(60))),
            try_execute_locally: false,
        }
        .into()
    } else {
        RequestCancelActivity { seq: 2 }.into()
    };
    let (activation_result, activity_result) = join!(
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            run_id.clone(),
            vec![command.clone()],
        )),
        late_result
    );
    activation_result.unwrap();
    activity_result.unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity {
                    seq: 2,
                    result: Some(ActivityResolution {
                        status: Some(act_res::Status::Completed(_))
                    }),
                    ..
                }
            ))
        }]
    );
    core.complete_execution(&run_id).await;
    core.handle_eviction().await;
    core.drain_pollers_and_shutdown_ref().await;

    let history = starter.get_history().await;
    let actual: Vec<_> = history
        .events
        .iter()
        .map(|event| event.event_type())
        .filter(|event| {
            matches!(
                event,
                EventType::ActivityTaskCompleted
                    | EventType::ActivityTaskCancelRequested
                    | EventType::WorkflowTaskCompleted
                    | EventType::WorkflowTaskFailed
                    | EventType::WorkflowTaskTimedOut
            )
        })
        .collect();
    let mut expected = vec![EventType::ActivityTaskCompleted];
    expected.push(if checkpoint {
        EventType::WorkflowTaskCompleted
    } else {
        EventType::ActivityTaskCancelRequested
    });
    expected.extend([
        EventType::ActivityTaskCompleted,
        EventType::WorkflowTaskCompleted,
    ]);
    assert_eq!(actual, expected);

    let replay = init_core_replay_preloaded(
        starter.get_task_queue(),
        [HistoryForReplay::new(
            history.events,
            starter.get_wf_id().to_owned(),
        )],
    );
    let initial = replay.poll_workflow_activation().await.unwrap();
    replay
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            initial.run_id.clone(),
            vec![schedule(1), schedule(2)],
        ))
        .await
        .unwrap();
    let winner = replay.poll_workflow_activation().await.unwrap();
    assert_matches!(
        winner.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity { seq: 1, .. }
            ))
        }]
    );
    replay
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            winner.run_id.clone(),
            vec![command],
        ))
        .await
        .unwrap();
    let loser = replay.poll_workflow_activation().await.unwrap();
    assert_matches!(
        loser.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity {
                    seq: 2,
                    result: Some(ActivityResolution {
                        status: Some(act_res::Status::Completed(_))
                    }),
                    ..
                }
            ))
        }]
    );
    replay.complete_execution(&loser.run_id).await;
    let eviction = replay.poll_workflow_activation().await.unwrap();
    assert_eq!(eviction.eviction_reason(), Some(temporalio_common::protos::coresdk::workflow_activation::remove_from_cache::EvictionReason::LangRequested));
    replay
        .complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    replay.drain_pollers_and_shutdown_ref().await;
}

#[rstest::rstest]
#[case::running(true)]
#[case::queued(false)]
#[tokio::test]
async fn closing_workflow_discards_unfinished_speculative_activity(#[case] running: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut starter = init_core_and_create_wf("close_with_speculative_activity").await;
        let core = starter.get_core_worker().await;
        let initial = core.poll_workflow_activation().await.unwrap();
        let schedule = |seq: u32| {
            ScheduleActivity {
                seq,
                activity_id: seq.to_string(),
                activity_type: DEFAULT_ACTIVITY_TYPE.to_string(),
                task_queue: starter.get_task_queue().to_string(),
                start_to_close_timeout: Some(prost_dur!(from_secs(60))),
                try_execute_locally: true,
                ..Default::default()
            }
            .into()
        };
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            initial.run_id.clone(),
            vec![schedule(1), schedule(2)],
        ))
        .await
        .unwrap();
        let winner = core.poll_activity_task().await.unwrap();
        assert_matches!(
            winner.variant,
            Some(act_task::Variant::Start(start)) if start.activity_id == "1"
        );
        assert!(
            temporalio_common::protos::TaskToken::from(winner.task_token.clone())
                .is_speculative_activity_task()
        );
        let loser = if running {
            let task = core.poll_activity_task().await.unwrap();
            assert_matches!(
                task.variant,
                Some(act_task::Variant::Start(start)) if start.activity_id == "2"
            );
            Some(task.task_token)
        } else {
            None
        };
        core.complete_activity_task(ActivityTaskCompletion {
            task_token: winner.task_token,
            result: Some(ActivityExecutionResult::ok(vec![1].into())),
        })
        .await
        .unwrap();
        let resolved = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            resolved.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity { seq: 1, .. }
                ))
            }]
        );
        core.complete_execution(&resolved.run_id).await;
        core.handle_eviction().await;

        if let Some(token) = loser {
            let cancel = core.poll_activity_task().await.unwrap();
            assert_eq!(cancel.task_token, token);
            assert_matches!(cancel.variant, Some(act_task::Variant::Cancel(_)));
            core.complete_activity_task(ActivityTaskCompletion {
                task_token: token,
                result: Some(ActivityExecutionResult::cancel_from_details(None)),
            })
            .await
            .unwrap();
        }
        core.drain_pollers_and_shutdown_ref().await;

        let event_types: Vec<_> = starter
            .get_history()
            .await
            .events
            .iter()
            .map(|event| event.event_type())
            .collect();
        assert_eq!(
            event_types,
            [
                EventType::WorkflowExecutionStarted,
                EventType::WorkflowTaskScheduled,
                EventType::WorkflowTaskStarted,
                EventType::ActivityTaskScheduled,
                EventType::ActivityTaskScheduled,
                EventType::ActivityTaskStarted,
                EventType::ActivityTaskCompleted,
                EventType::WorkflowTaskCompleted,
                EventType::WorkflowExecutionCompleted,
            ]
        );
    })
    .await
    .expect("workflow did not close and release its speculative activities");
}

struct SpeculativeActivityRace {
    loser_started: Notify,
    loser_may_finish: Option<Arc<Notify>>,
    loser_completes: bool,
    executions: Arc<std::sync::atomic::AtomicUsize>,
}

#[activities]
impl SpeculativeActivityRace {
    #[activity]
    async fn race(self: Arc<Self>, ctx: ActivityContext, wins: bool) -> Result<(), ActivityError> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        if wins {
            self.loser_started.notified().await;
            Ok(())
        } else {
            self.loser_started.notify_one();
            ctx.cancelled().await;
            if let Some(gate) = &self.loser_may_finish {
                gate.notified().await;
            }
            if self.loser_completes {
                Ok(())
            } else {
                Err(ActivityError::cancelled())
            }
        }
    }
}

#[workflow]
#[derive(Default)]
struct CancelSpeculativeLoser;

#[workflow_methods]
impl CancelSpeculativeLoser {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, loser_completes: bool) -> WorkflowResult<()> {
        let options = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
            .try_execute_locally(true)
            .cancellation_type(ActivityCancellationType::WaitCancellationCompleted)
            .build();
        let winner = ctx.execute_activity(SpeculativeActivityRace::race, true, options.clone());
        let loser = ctx.execute_activity(SpeculativeActivityRace::race, false, options);
        winner.await?;
        loser.cancel();
        assert_eq!(loser.await.is_ok(), loser_completes);
        Ok(())
    }
}

#[tokio::test]
async fn speculative_activity_race_cancels_loser_in_same_workflow_task() {
    check_speculative_activity_race(false, false).await;
}

#[tokio::test]
async fn speculative_activity_race_records_a_late_success_instead_of_cancellation() {
    check_speculative_activity_race(false, true).await;
}

#[tokio::test]
async fn speculative_activity_race_hands_off_loser_with_cancellation_pending() {
    check_speculative_activity_race(true, false).await;
}

async fn check_speculative_activity_race(handoff: bool, loser_completes: bool) {
    let wf_name = "speculative_activity_race";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(3));
    let loser_may_finish = handoff.then(|| Arc::new(Notify::new()));
    let executions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    starter
        .sdk_config
        .register_activities(SpeculativeActivityRace {
            loser_started: Notify::new(),
            loser_may_finish: loser_may_finish.clone(),
            loser_completes,
            executions: executions.clone(),
        })
        .register_workflow::<CancelSpeculativeLoser>()
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            CancelSpeculativeLoser::run,
            loser_completes,
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    let driver = async {
        if let Some(gate) = loser_may_finish {
            eventually(
                || async {
                    let events = handle
                        .fetch_history(Default::default())
                        .into_events()
                        .await?;
                    if events
                        .iter()
                        .any(|event| event.event_type() == EventType::ActivityTaskCancelRequested)
                    {
                        Ok(())
                    } else {
                        Err(anyhow!("cancel request has not been committed"))
                    }
                },
                Duration::from_secs(8),
            )
            .await
            .unwrap();
            gate.notify_one();
        }
    };
    tokio::try_join!(
        async {
            driver.await;
            Ok(())
        },
        worker.run_until_done_intercepted(Some(FailOnNondeterminismInterceptor {})),
    )
    .unwrap();
    handle.get_result(Default::default()).await.unwrap();
    let events = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let recorded: Vec<_> = events
        .iter()
        .map(|event| event.event_type())
        .filter(|event| {
            matches!(
                event,
                EventType::ActivityTaskCompleted
                    | EventType::ActivityTaskCancelRequested
                    | EventType::ActivityTaskCanceled
                    | EventType::WorkflowTaskCompleted
                    | EventType::WorkflowTaskFailed
            )
        })
        .collect();
    let expected = if handoff {
        vec![
            EventType::ActivityTaskCompleted,
            EventType::ActivityTaskCancelRequested,
            EventType::WorkflowTaskCompleted,
            EventType::ActivityTaskCanceled,
            EventType::WorkflowTaskCompleted,
        ]
    } else {
        vec![
            EventType::ActivityTaskCompleted,
            EventType::ActivityTaskCancelRequested,
            if loser_completes {
                EventType::ActivityTaskCompleted
            } else {
                EventType::ActivityTaskCanceled
            },
            EventType::WorkflowTaskCompleted,
        ]
    };
    assert_eq!(recorded, expected);
    assert_eq!(executions.load(Ordering::SeqCst), 2);
    assert!(
        handle
            .fetch_history_and_replay(&mut worker)
            .await
            .unwrap()
            .is_some(),
        "replay did not reach workflow completion"
    );
}

struct FailFirstSpeculativeActivity {
    executions: Arc<std::sync::atomic::AtomicUsize>,
}

#[activities]
impl FailFirstSpeculativeActivity {
    #[activity]
    async fn fail_first(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: String,
    ) -> Result<(), ActivityError> {
        assert_eq!(input, "retry input");
        if self.executions.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(anyhow!("retry locally").into())
        } else {
            Ok(())
        }
    }
}

#[workflow]
#[derive(Default)]
struct RetrySpeculativeActivity;

#[workflow_methods]
impl RetrySpeculativeActivity {
    #[run(name = "retry_speculative_activity")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        execute_retry_speculative_activity(ctx, 25).await
    }
}

#[workflow]
#[derive(Default)]
struct HandoffRetrySpeculativeActivity;

#[workflow_methods]
impl HandoffRetrySpeculativeActivity {
    #[run(name = "handoff_retry_speculative_activity")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        execute_retry_speculative_activity(ctx, 3000).await
    }
}

async fn execute_retry_speculative_activity<W: Send + Sync + 'static>(
    ctx: &mut WorkflowContext<W>,
    retry_delay_ms: u64,
) -> WorkflowResult<()> {
    ctx.execute_activity(
        FailFirstSpeculativeActivity::fail_first,
        "retry input".to_owned(),
        ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
            .retry_policy(RetryPolicy {
                initial_interval: Some(prost_dur!(from_millis(retry_delay_ms))),
                maximum_attempts: 2,
                ..Default::default()
            })
            .try_execute_locally(true)
            .build(),
    )
    .await?;
    Ok(())
}

async fn run_retry_speculative_activity(retry_delay_ms: u64, task_timeout: Duration) {
    let wf_name = if retry_delay_ms == 25 {
        "retry_speculative_activity"
    } else {
        "handoff_retry_speculative_activity"
    };
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.task_timeout = Some(task_timeout);
    starter
        .sdk_config
        .omit_completed_speculative_activity_inputs = true;
    let executions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    starter
        .sdk_config
        .register_activities(FailFirstSpeculativeActivity {
            executions: executions.clone(),
        })
        .register_workflow::<RetrySpeculativeActivity>()
        .unwrap()
        .register_workflow::<HandoffRetrySpeculativeActivity>()
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = starter.start_with_worker(wf_name, &mut worker).await;
    worker.run_until_done().await.unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 2);
    let history = starter.get_history().await;
    assert!(
        history
            .events
            .iter()
            .any(|event| event.event_type() == EventType::WorkflowExecutionCompleted)
    );
    assert!(
        !history
            .events
            .iter()
            .any(|event| event.event_type() == EventType::WorkflowTaskFailed)
    );
    let scheduled_inputs: Vec<_> = history
        .events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) => {
                Some(attrs.input.is_some())
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        scheduled_inputs,
        [wf_name == "handoff_retry_speculative_activity"]
    );
    assert_eq!(
        history
            .events
            .iter()
            .filter(|event| event.event_type() == EventType::ActivityTaskStarted)
            .count(),
        1
    );
    assert_eq!(
        history
            .events
            .iter()
            .filter(|event| event.event_type() == EventType::ActivityTaskCompleted)
            .count(),
        1
    );
    assert!(
        handle
            .fetch_history_and_replay(&mut worker)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(executions.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn speculative_activity_retries_within_one_workflow_task() {
    run_retry_speculative_activity(25, Duration::from_secs(3)).await;
}

#[tokio::test]
async fn speculative_activity_retry_hands_off_to_server() {
    run_retry_speculative_activity(3000, Duration::from_secs(2)).await;
}

struct HeldRetrySpeculativeActivity {
    retry_started: Arc<Notify>,
    release: Arc<Notify>,
    executions: Arc<std::sync::atomic::AtomicUsize>,
}

#[activities]
impl HeldRetrySpeculativeActivity {
    #[activity]
    async fn fail_then_hold(self: Arc<Self>, _ctx: ActivityContext) -> Result<(), ActivityError> {
        if self.executions.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(anyhow!("retry locally").into())
        } else {
            self.retry_started.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }
}

#[workflow]
#[derive(Default)]
struct RunningRetrySpeculativeActivity;

#[workflow_methods]
impl RunningRetrySpeculativeActivity {
    #[run(name = "running_retry_speculative_activity")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.execute_activity(
            HeldRetrySpeculativeActivity::fail_then_hold,
            (),
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
                .retry_policy(RetryPolicy {
                    initial_interval: Some(prost_dur!(from_millis(25))),
                    maximum_attempts: 2,
                    ..Default::default()
                })
                .try_execute_locally(true)
                .build(),
        )
        .await?;
        Ok(())
    }
}

#[tokio::test]
async fn speculative_activity_retried_on_worker_finishes_after_checkpoint() {
    let wf_name = "running_retry_speculative_activity";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(2));
    let retry_started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let executions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    starter
        .sdk_config
        .register_activities(HeldRetrySpeculativeActivity {
            retry_started: retry_started.clone(),
            release: release.clone(),
            executions: executions.clone(),
        })
        .register_workflow::<RunningRetrySpeculativeActivity>()
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = starter.start_with_worker(wf_name, &mut worker).await;
    let driver = async {
        retry_started.notified().await;
        eventually(
            || async {
                let events = handle
                    .fetch_history(Default::default())
                    .into_events()
                    .await?;
                if events
                    .iter()
                    .any(|event| event.event_type() == EventType::WorkflowTaskCompleted)
                {
                    Ok(())
                } else {
                    Err(anyhow!("workflow task has not flushed the running retry"))
                }
            },
            Duration::from_secs(15),
        )
        .await
        .unwrap();
        release.notify_one();
    };
    let ((), worker_result) = join!(driver, worker.run_until_done());
    worker_result.unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 2);
    let history = starter.get_history().await;
    let types: Vec<_> = history
        .events
        .iter()
        .map(|event| event.event_type())
        .collect();
    assert_eq!(
        types
            .iter()
            .filter(|event| **event == EventType::ActivityTaskScheduled)
            .count(),
        1
    );
    assert_eq!(
        types
            .iter()
            .filter(|event| **event == EventType::ActivityTaskStarted)
            .count(),
        1
    );
    assert_eq!(
        types
            .iter()
            .filter(|event| **event == EventType::ActivityTaskCompleted)
            .count(),
        1
    );
    assert_eq!(
        types
            .iter()
            .filter(|event| **event == EventType::WorkflowTaskFailed)
            .count(),
        0
    );
    let workflow_task_completed = types
        .iter()
        .position(|event| *event == EventType::WorkflowTaskCompleted)
        .unwrap();
    let activity_completed = types
        .iter()
        .position(|event| *event == EventType::ActivityTaskCompleted)
        .unwrap();
    assert!(workflow_task_completed < activity_completed);
    assert!(types.contains(&EventType::WorkflowExecutionCompleted));
    assert!(
        handle
            .fetch_history_and_replay(&mut worker)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(executions.load(Ordering::SeqCst), 2);
}

struct RejectActivity;

#[activities]
impl RejectActivity {
    #[activity]
    async fn reject(_ctx: ActivityContext, non_retryable: bool) -> Result<(), ActivityError> {
        Err(ActivityError::application(
            ApplicationFailure::builder(anyhow!("rejected"))
                .type_name("Rejected".to_owned())
                .non_retryable(non_retryable)
                .build(),
        ))
    }
}

#[workflow]
#[derive(Default)]
struct TerminalActivityRetry;

#[workflow_methods]
impl TerminalActivityRetry {
    #[run]
    async fn run(
        ctx: &mut WorkflowContext<Self>,
        (speculative, non_retryable, error_type, delay_ms): (bool, bool, String, u64),
    ) -> WorkflowResult<()> {
        let result = ctx
            .execute_activity(
                RejectActivity::reject,
                non_retryable,
                ActivityOptions::with_schedule_to_close_timeout(Duration::from_secs(2))
                    .retry_policy(RetryPolicy {
                        initial_interval: Some(prost_dur!(from_millis(delay_ms))),
                        maximum_attempts: 2,
                        non_retryable_error_types: vec![error_type],
                        ..Default::default()
                    })
                    .try_execute_locally(speculative)
                    .build(),
            )
            .await;
        assert!(result.is_err());
        Ok(())
    }
}

#[rstest::rstest]
#[case::explicit_non_retryable(true, "Different", 25, 1, ProtoRetryState::NonRetryableFailure)]
#[case::exact_type_match(false, "Rejected", 25, 1, ProtoRetryState::NonRetryableFailure)]
#[case::different_case_retries(false, "rejected", 25, 2, ProtoRetryState::MaximumAttemptsReached)]
#[case::backoff_exceeds_schedule_to_close(false, "Different", 3_000, 1, ProtoRetryState::Timeout)]
#[tokio::test]
async fn speculative_activity_retry_matches_server(
    #[case] non_retryable: bool,
    #[case] error_type: &str,
    #[case] delay_ms: u64,
    #[case] expected_attempt: i32,
    #[case] expected_state: ProtoRetryState,
) {
    for speculative in [false, true] {
        let mut starter = CoreWfStarter::new("speculative_activity_retry_matches_server");
        // A retry exceeding Schedule-to-Close would fit in the Workflow Task budget.
        starter.workflow_options.task_timeout = Some(Duration::from_secs(10));
        starter
            .sdk_config
            .register_activities(RejectActivity)
            .register_workflow::<TerminalActivityRetry>()
            .unwrap();
        let mut worker = starter.worker().await;
        let handle = worker
            .submit_workflow(
                TerminalActivityRetry::run,
                (speculative, non_retryable, error_type.to_owned(), delay_ms),
                starter.workflow_options.clone(),
            )
            .await
            .unwrap();
        worker.run_until_done().await.unwrap();

        let history = starter.get_history().await;
        let first_checkpoint = history
            .events
            .iter()
            .find(|event| event.event_type() == EventType::WorkflowTaskCompleted)
            .unwrap()
            .event_id;
        let mut attempts = Vec::new();
        let mut failures = Vec::new();
        for event in history.events {
            match event.attributes {
                Some(Attributes::ActivityTaskStartedEventAttributes(attrs)) => {
                    attempts.push(attrs.attempt);
                }
                Some(Attributes::ActivityTaskFailedEventAttributes(attrs)) => {
                    failures.push((attrs.retry_state(), event.event_id < first_checkpoint));
                }
                _ => {}
            }
        }
        assert_eq!(attempts, [expected_attempt], "speculative={speculative}");
        assert_eq!(failures, [(expected_state, speculative)]);
        if speculative {
            assert!(
                handle
                    .fetch_history_and_replay(&mut worker)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }
}

#[workflow]
#[derive(Default)]
struct OneLocalActivityWorkflow;

#[workflow_methods]
impl OneLocalActivityWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let r = ctx
            .execute_local_activity(StdActivities::echo, input, LocalActivityOptions::default())
            .await?;
        Ok(r)
    }
}

#[workflow]
#[derive(Default)]
struct UntypedActivityWorkflow;

#[workflow_methods]
impl UntypedActivityWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let raw_input = RawValue::from_value(&input, ctx.payload_converter());
        let raw_output = ctx
            .execute_activity(
                UntypedActivity::new("StdActivities::echo"),
                raw_input,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
            )
            .await?;
        Ok(raw_output.to_value(ctx.payload_converter()))
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ActivityInterceptorPhase {
    Before,
    After,
}

#[derive(Debug, PartialEq, Eq)]
struct ActivityInterceptorRecord {
    interceptor: &'static str,
    phase: ActivityInterceptorPhase,
    activity_type: String,
    workflow_type: Option<String>,
    is_local: bool,
    input: Option<String>,
    output: Option<String>,
    status: Option<&'static str>,
}

#[derive(Default)]
struct ActivityInterceptorRecords {
    records: Mutex<Vec<ActivityInterceptorRecord>>,
}

struct RecordingActivityInboundInterceptor {
    interceptor: &'static str,
    records: Arc<ActivityInterceptorRecords>,
}

impl ActivityInboundInterceptor for RecordingActivityInboundInterceptor {
    fn execute_activity<'a>(
        &'a self,
        input: ExecuteActivityInput,
        next: Next<'a, ExecuteActivityInput, ExecuteActivityOutput<'a>>,
    ) -> ExecuteActivityOutput<'a> {
        async move {
            let info = input.activity_info();
            let activity_type = info.activity_type.clone();
            let workflow_type = info.workflow_type.clone();
            let is_local = info.is_local;
            self.records
                .records
                .lock()
                .unwrap()
                .push(ActivityInterceptorRecord {
                    interceptor: self.interceptor,
                    phase: ActivityInterceptorPhase::Before,
                    activity_type: activity_type.clone(),
                    workflow_type: workflow_type.clone(),
                    is_local,
                    input: input.args_ref::<String>().cloned(),
                    output: None,
                    status: None,
                });
            let result = next.run(input).await;
            self.records
                .records
                .lock()
                .unwrap()
                .push(ActivityInterceptorRecord {
                    interceptor: self.interceptor,
                    phase: ActivityInterceptorPhase::After,
                    activity_type,
                    workflow_type,
                    is_local,
                    input: None,
                    output: result
                        .as_ref()
                        .ok()
                        .and_then(|output| output.downcast_ref::<String>())
                        .cloned(),
                    status: Some(activity_execution_result_status(&result)),
                });
            result
        }
        .boxed()
    }
}

fn activity_execution_result_status(result: &ExecuteActivityResult) -> &'static str {
    match result {
        Ok(_) => "completed",
        Err(ActivityError::Application(_)) => "failed",
        Err(ActivityError::Cancelled { .. }) => "cancelled",
        Err(ActivityError::WillCompleteAsync) => "will_complete_async",
        Err(_) => "unknown",
    }
}

#[workflow]
#[derive(Default)]
struct MultiArgActivityWorkflow;

#[workflow_methods]
impl MultiArgActivityWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let r = ctx
            .execute_activity(
                StdActivities::concat,
                (input, " world".to_string()),
                ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
            )
            .await?;
        Ok(r)
    }
}

static FAIL_ACTIVITY_INPUT_SERIALIZATION_ONCE: AtomicBool = AtomicBool::new(true);

#[derive(serde::Deserialize)]
struct FailOnceActivityInput;

impl serde::Serialize for FailOnceActivityInput {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if FAIL_ACTIVITY_INPUT_SERIALIZATION_ONCE.swap(false, Ordering::SeqCst) {
            return Err(serde::ser::Error::custom(
                "intentional activity input serialization failure",
            ));
        }
        serializer.serialize_unit_struct("FailOnceActivityInput")
    }
}

struct PayloadConversionActivities;

#[activities]
impl PayloadConversionActivities {
    #[activity]
    async fn fail_once_input(
        _ctx: ActivityContext,
        _input: FailOnceActivityInput,
    ) -> Result<(), ActivityError> {
        Ok(())
    }
}

#[workflow]
#[derive(Default)]
struct PropagatedActivityInputConversionFailureWorkflow;

#[workflow_methods]
impl PropagatedActivityInputConversionFailureWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.execute_activity(
            PayloadConversionActivities::fail_once_input,
            FailOnceActivityInput,
            ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
        )
        .await?;
        Ok(())
    }
}

#[workflow]
#[derive(Default)]
struct CaughtActivityInputConversionFailureWorkflow;

#[workflow_methods]
impl CaughtActivityInputConversionFailureWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let result = ctx
            .execute_activity(
                PayloadConversionActivities::fail_once_input,
                FailOnceActivityInput,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
            )
            .await;
        match result {
            Err(ActivityExecutionError::Serialization(_error)) => (),
            other => panic!("expected a serialization error, got {other:?}"),
        }
        Ok(())
    }
}

#[tokio::test]
async fn multi_arg_activity() {
    let wf_name = MultiArgActivityWorkflow::name();
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<MultiArgActivityWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    let input = "hello".to_string();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            MultiArgActivityWorkflow::run,
            input,
            WorkflowStartOptions::new(task_queue, wf_name.to_owned()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    let r = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(r, "hello world");
}

#[tokio::test]
async fn propagated_activity_input_conversion_failure_fails_workflow_task() {
    FAIL_ACTIVITY_INPUT_SERIALIZATION_ONCE.store(true, Ordering::SeqCst);
    let wf_name = PropagatedActivityInputConversionFailureWorkflow::name();
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_activities(PayloadConversionActivities);
    starter
        .sdk_config
        .register_workflow::<PropagatedActivityInputConversionFailureWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            PropagatedActivityInputConversionFailureWorkflow::run,
            (),
            WorkflowStartOptions::new(task_queue, wf_name.to_owned()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    handle.get_result(Default::default()).await.unwrap();

    let history = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let workflow_task_failures: Vec<_> = history
        .iter()
        .filter(|event| event.event_type() == EventType::WorkflowTaskFailed)
        .collect();
    assert_eq!(workflow_task_failures.len(), 1);
    let Some(WorkflowTaskFailedEventAttributes(attributes)) =
        workflow_task_failures[0].attributes.as_ref()
    else {
        panic!("expected workflow task failed attributes");
    };
    let failure = attributes
        .failure
        .as_ref()
        .expect("workflow task failure should include a failure");
    assert!(
        failure
            .message
            .contains("intentional activity input serialization failure")
    );
}

#[tokio::test]
async fn activity_input_conversion_failure_can_be_caught() {
    let wf_name = CaughtActivityInputConversionFailureWorkflow::name();
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_workflow::<CaughtActivityInputConversionFailureWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            CaughtActivityInputConversionFailureWorkflow::run,
            (),
            WorkflowStartOptions::new(task_queue, wf_name.to_owned()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    handle.get_result(Default::default()).await.unwrap();
}

#[tokio::test]
async fn one_activity_only() {
    let wf_name = OneActivityWorkflow::name();
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<OneActivityWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    let input = "hello from input!".to_string();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            OneActivityWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(task_queue, wf_name.to_owned()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    let r = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(r, input);
}

#[tokio::test]
async fn untyped_activity_only() {
    let wf_name = UntypedActivityWorkflow::name();
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<UntypedActivityWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    let input = "hello from raw input!".to_string();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            UntypedActivityWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(task_queue, wf_name.to_owned()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    let r = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(r, input);
}

#[tokio::test]
async fn activity_interceptor_wraps_activity_execution() {
    let wf_name = OneActivityWorkflow::name();
    let mut starter = CoreWfStarter::new("activity_interceptor_wraps_activity_execution");
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<OneActivityWorkflow>()
        .unwrap();
    let records = Arc::new(ActivityInterceptorRecords::default());
    starter
        .sdk_config
        .activity_inbound_interceptor(RecordingActivityInboundInterceptor {
            interceptor: "outer",
            records: records.clone(),
        });
    starter
        .sdk_config
        .activity_inbound_interceptor(RecordingActivityInboundInterceptor {
            interceptor: "inner",
            records: records.clone(),
        });
    let mut worker = starter.worker().await;

    let input = "hello from input!".to_string();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            OneActivityWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    let r = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(r, input);

    assert_eq!(
        records.records.lock().unwrap().as_slice(),
        &[
            ActivityInterceptorRecord {
                interceptor: "outer",
                phase: ActivityInterceptorPhase::Before,
                activity_type: "StdActivities::echo".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: false,
                input: Some(input.clone()),
                output: None,
                status: None,
            },
            ActivityInterceptorRecord {
                interceptor: "inner",
                phase: ActivityInterceptorPhase::Before,
                activity_type: "StdActivities::echo".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: false,
                input: Some(input.clone()),
                output: None,
                status: None,
            },
            ActivityInterceptorRecord {
                interceptor: "inner",
                phase: ActivityInterceptorPhase::After,
                activity_type: "StdActivities::echo".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: false,
                input: None,
                output: Some(input.clone()),
                status: Some("completed"),
            },
            ActivityInterceptorRecord {
                interceptor: "outer",
                phase: ActivityInterceptorPhase::After,
                activity_type: "StdActivities::echo".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: false,
                input: None,
                output: Some(input.clone()),
                status: Some("completed"),
            },
        ]
    );
}

#[tokio::test]
async fn activity_interceptor_wraps_local_activity_execution() {
    let wf_name = OneLocalActivityWorkflow::name();
    let mut starter = CoreWfStarter::new("activity_interceptor_wraps_local_activity_execution");
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<OneLocalActivityWorkflow>()
        .unwrap();
    let records = Arc::new(ActivityInterceptorRecords::default());
    starter
        .sdk_config
        .activity_inbound_interceptor(RecordingActivityInboundInterceptor {
            interceptor: "local",
            records: records.clone(),
        });
    let mut worker = starter.worker().await;

    let input = "hello from local input!".to_string();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            OneLocalActivityWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    let r = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(r, input);

    assert_eq!(
        records.records.lock().unwrap().as_slice(),
        &[
            ActivityInterceptorRecord {
                interceptor: "local",
                phase: ActivityInterceptorPhase::Before,
                activity_type: "StdActivities::echo".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: true,
                input: Some(input.clone()),
                output: None,
                status: None,
            },
            ActivityInterceptorRecord {
                interceptor: "local",
                phase: ActivityInterceptorPhase::After,
                activity_type: "StdActivities::echo".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: true,
                input: None,
                output: Some(input.clone()),
                status: Some("completed"),
            },
        ]
    );
}

struct MutatingActivityInboundInterceptor;

impl ActivityInboundInterceptor for MutatingActivityInboundInterceptor {
    fn execute_activity<'a>(
        &'a self,
        mut input: ExecuteActivityInput,
        next: Next<'a, ExecuteActivityInput, ExecuteActivityOutput<'a>>,
    ) -> ExecuteActivityOutput<'a> {
        if let Some(input) = input.args_mut::<String>() {
            input.push_str(" mutated");
        }
        next.run(input)
    }
}

#[tokio::test]
async fn activity_inbound_interceptor_can_mutate_activity_input() {
    let mut starter = CoreWfStarter::new("activity_inbound_interceptor_can_mutate_activity_input");
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<OneActivityWorkflow>()
        .unwrap();
    starter
        .sdk_config
        .activity_inbound_interceptor(MutatingActivityInboundInterceptor);
    let mut worker = starter.worker().await;

    let input = "hello from input!".to_string();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            OneActivityWorkflow::run,
            input,
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    let r = handle.get_result(Default::default()).await.unwrap();
    assert_eq!(r, "hello from input! mutated");
}

#[tokio::test]
async fn activity_interceptor_observes_activity_error() {
    struct FailingActivities;

    #[activities]
    impl FailingActivities {
        #[activity]
        async fn fail(_ctx: ActivityContext, input: String) -> Result<String, ActivityError> {
            Err(anyhow!("failed input: {input}").into())
        }
    }

    #[workflow]
    #[derive(Default)]
    struct ActivityFailureWorkflow;

    #[workflow_methods]
    impl ActivityFailureWorkflow {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<()> {
            let result: Result<String, ActivityExecutionError> = ctx
                .execute_activity(
                    FailingActivities::fail,
                    input,
                    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                        .retry_policy(RetryPolicy {
                            maximum_attempts: 1,
                            ..Default::default()
                        })
                        .build(),
                )
                .await;
            assert!(result.is_err());
            Ok(())
        }
    }

    let wf_name = ActivityFailureWorkflow::name();
    let mut starter = CoreWfStarter::new("activity_interceptor_observes_activity_error");
    starter.sdk_config.register_activities(FailingActivities);
    starter
        .sdk_config
        .register_workflow::<ActivityFailureWorkflow>()
        .unwrap();
    let records = Arc::new(ActivityInterceptorRecords::default());
    starter
        .sdk_config
        .activity_inbound_interceptor(RecordingActivityInboundInterceptor {
            interceptor: "failure",
            records: records.clone(),
        });
    let mut worker = starter.worker().await;

    let input = "bad input".to_string();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            ActivityFailureWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    handle.get_result(Default::default()).await.unwrap();

    assert_eq!(
        records.records.lock().unwrap().as_slice(),
        &[
            ActivityInterceptorRecord {
                interceptor: "failure",
                phase: ActivityInterceptorPhase::Before,
                activity_type: "FailingActivities::fail".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: false,
                input: Some(input),
                output: None,
                status: None,
            },
            ActivityInterceptorRecord {
                interceptor: "failure",
                phase: ActivityInterceptorPhase::After,
                activity_type: "FailingActivities::fail".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: false,
                input: None,
                output: None,
                status: Some("failed"),
            },
        ]
    );
}

#[tokio::test]
async fn activity_interceptor_observes_activity_panic() {
    struct PanickingActivities;

    #[activities]
    impl PanickingActivities {
        #[activity]
        async fn panic_activity(
            _ctx: ActivityContext,
            input: String,
        ) -> Result<String, ActivityError> {
            panic!("panic input: {input}");
        }
    }

    #[workflow]
    #[derive(Default)]
    struct ActivityPanicWorkflow;

    #[workflow_methods]
    impl ActivityPanicWorkflow {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<()> {
            let result: Result<String, ActivityExecutionError> = ctx
                .execute_activity(
                    PanickingActivities::panic_activity,
                    input,
                    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                        .retry_policy(RetryPolicy {
                            maximum_attempts: 1,
                            ..Default::default()
                        })
                        .build(),
                )
                .await;
            assert!(result.is_err());
            Ok(())
        }
    }

    let wf_name = ActivityPanicWorkflow::name();
    let mut starter = CoreWfStarter::new("activity_interceptor_observes_activity_panic");
    starter.sdk_config.register_activities(PanickingActivities);
    starter
        .sdk_config
        .register_workflow::<ActivityPanicWorkflow>()
        .unwrap();
    let records = Arc::new(ActivityInterceptorRecords::default());
    starter
        .sdk_config
        .activity_inbound_interceptor(RecordingActivityInboundInterceptor {
            interceptor: "panic",
            records: records.clone(),
        });
    let mut worker = starter.worker().await;

    let input = "panic input".to_string();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            ActivityPanicWorkflow::run,
            input.clone(),
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    handle.get_result(Default::default()).await.unwrap();

    assert_eq!(
        records.records.lock().unwrap().as_slice(),
        &[
            ActivityInterceptorRecord {
                interceptor: "panic",
                phase: ActivityInterceptorPhase::Before,
                activity_type: "PanickingActivities::panic_activity".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: false,
                input: Some(input),
                output: None,
                status: None,
            },
            ActivityInterceptorRecord {
                interceptor: "panic",
                phase: ActivityInterceptorPhase::After,
                activity_type: "PanickingActivities::panic_activity".to_owned(),
                workflow_type: Some(wf_name.to_owned()),
                is_local: false,
                input: None,
                output: None,
                status: Some("failed"),
            },
        ]
    );
}

#[tokio::test]
async fn activity_panics_are_retryable() {
    struct PanicOnceActivities;

    #[activities]
    impl PanicOnceActivities {
        #[activity]
        async fn panic_once(self: Arc<Self>, ctx: ActivityContext) -> Result<u32, ActivityError> {
            let _ = self;
            if ctx.info().attempt == 1 {
                panic!("panic once");
            }
            Ok(ctx.info().attempt)
        }
    }

    #[workflow]
    #[derive(Default)]
    struct ActivityPanicRetryWorkflow;

    #[workflow_methods]
    impl ActivityPanicRetryWorkflow {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<u32> {
            let result = ctx
                .execute_activity(
                    PanicOnceActivities::panic_once,
                    (),
                    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                        .retry_policy(RetryPolicy {
                            maximum_attempts: 2,
                            ..Default::default()
                        })
                        .build(),
                )
                .await?;
            Ok(result)
        }
    }

    let wf_name = ActivityPanicRetryWorkflow::name();
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(PanicOnceActivities);
    starter
        .sdk_config
        .register_workflow::<ActivityPanicRetryWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            ActivityPanicRetryWorkflow::run,
            (),
            WorkflowStartOptions::new(task_queue, wf_name.to_owned()).build(),
        )
        .await
        .unwrap();

    worker.run_until_done().await.unwrap();
    assert_eq!(handle.get_result(Default::default()).await.unwrap(), 2);
}

#[tokio::test]
async fn unregistered_activity_type_fails_activity_task_not_worker() {
    const MISSING_ACTIVITY_TYPE: &str = "missing_activity";

    struct MissingActivities;

    #[activities]
    impl MissingActivities {
        #[activity(name = MISSING_ACTIVITY_TYPE)]
        async fn missing(_ctx: ActivityContext) -> Result<(), ActivityError> {
            Ok(())
        }
    }

    #[workflow]
    #[derive(Default)]
    struct MissingActivityWorkflow;

    #[workflow_methods]
    impl MissingActivityWorkflow {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<Option<(String, String)>> {
            let result = ctx
                .execute_activity(
                    MissingActivities::missing,
                    (),
                    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                        .retry_policy(RetryPolicy {
                            maximum_attempts: 1,
                            ..Default::default()
                        })
                        .build(),
                )
                .await;
            let Err(ActivityExecutionError::Failed(failure)) = result else {
                return Ok(None);
            };
            let Some(IncomingError::Application(app_failure)) = failure.cause() else {
                return Ok(None);
            };
            Ok(Some((
                app_failure.to_string(),
                app_failure.type_name().unwrap_or_default().to_string(),
            )))
        }
    }

    let wf_name = MissingActivityWorkflow::name();
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<MissingActivityWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            MissingActivityWorkflow::run,
            (),
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
        .unwrap();

    worker.run_until_done().await.unwrap();
    let (message, error_type) = handle
        .get_result(Default::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(error_type, "NotFoundError");
    assert_eq!(
        message,
        format!(
            "Activity {MISSING_ACTIVITY_TYPE} is not registered on this worker, available activities: StdActivities::always_fail, StdActivities::concat, StdActivities::echo, StdActivities::no_op, default_act_type, delay",
        ),
    );
}

#[tokio::test]
async fn activity_workflow() {
    let mut starter = init_core_and_create_wf("activity_workflow").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity
    core.complete_workflow_activation(
        schedule_activity_cmd(
            0,
            task_q,
            activity_id,
            ActivityCancellationType::TryCancel,
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled with correct parameters
    let task = core.poll_activity_task().await.unwrap();
    assert_matches!(
        task.variant,
        Some(act_task::Variant::Start(start_activity)) => {
            assert_eq!(start_activity.activity_type, DEFAULT_ACTIVITY_TYPE.to_string());
            // Workflow-scheduled activities have no activity run ID
            assert!(start_activity.run_id.is_empty());
        }
    );
    let response_payload = Payload {
        data: b"hello ".to_vec(),
        metadata: Default::default(),
        external_payloads: Default::default(),
    };
    // Complete activity successfully.
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: task.task_token,
        result: Some(ActivityExecutionResult::ok(response_payload.clone())),
    })
    .await
    .unwrap();
    // Poll workflow task and verify that activity has succeeded.
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {seq, result: Some(ActivityResolution{
                      status: Some(
                        act_res::Status::Completed(activity_result::Success{result: Some(r)})),
                        ..
                    }), ..}
                )),
            },
        ] => {
            assert_eq!(*seq, 0);
            assert_eq!(r, &response_payload);
        }
    );
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn activity_non_retryable_failure() {
    let mut starter = init_core_and_create_wf("activity_non_retryable_failure").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity
    core.complete_workflow_activation(
        schedule_activity_cmd(
            0,
            task_q,
            activity_id,
            ActivityCancellationType::TryCancel,
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled
    let task = core.poll_activity_task().await.unwrap();
    assert_matches!(task.variant, Some(act_task::Variant::Start(_)));
    // Fail activity with non-retryable error
    let failure = Failure::application_failure("activity failed".to_string(), true);
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: task.task_token,
        result: Some(ActivityExecutionResult::fail(failure.clone())),
    })
    .await
    .unwrap();
    // Poll workflow task and verify that activity has failed.
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {seq, result: Some(ActivityResolution{
                    status: Some(act_res::Status::Failed(activity_result::Failure{
                        failure: Some(f), ..
                    }))}),..}
                )),
            },
        ] => {
            assert_eq!(*seq, 0);
            assert_eq!(f, &Failure{
                message: "Activity task failed".to_owned(),
                cause: Some(Box::new(failure)),
                failure_info: Some(FailureInfo::ActivityFailureInfo(ActivityFailureInfo{
                    activity_id: "act-1".to_owned(),
                    activity_type: Some(ActivityType {
                        name: DEFAULT_ACTIVITY_TYPE.to_owned(),
                    }),
                    scheduled_event_id: 5,
                    started_event_id: 6,
                    identity: INTEG_CLIENT_IDENTITY.to_owned(),
                    retry_state: ProtoRetryState::NonRetryableFailure as i32,
                })),
                ..Default::default()
            });
        }
    );
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn activity_non_retryable_failure_with_error() {
    let mut starter = init_core_and_create_wf("activity_non_retryable_failure").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity
    core.complete_workflow_activation(
        schedule_activity_cmd(
            0,
            task_q,
            activity_id,
            ActivityCancellationType::TryCancel,
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled
    let task = core.poll_activity_task().await.unwrap();
    assert_matches!(task.variant, Some(act_task::Variant::Start(_)));
    // Fail activity with non-retryable error
    let failure = Failure::application_failure_from_error(anyhow!("activity failed"), true);
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: task.task_token,
        result: Some(ActivityExecutionResult::fail(failure.clone())),
    })
    .await
    .unwrap();
    // Poll workflow task and verify that activity has failed.
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {seq, result: Some(ActivityResolution{
                    status: Some(act_res::Status::Failed(activity_result::Failure{
                        failure: Some(f), ..
                    }))}),..}
                )),
            },
        ] => {
            assert_eq!(*seq, 0);
            assert_eq!(f, &Failure{
                message: "Activity task failed".to_owned(),
                cause: Some(Box::new(failure)),
                failure_info: Some(FailureInfo::ActivityFailureInfo(ActivityFailureInfo{
                    activity_id: "act-1".to_owned(),
                    activity_type: Some(ActivityType {
                        name: DEFAULT_ACTIVITY_TYPE.to_owned(),
                    }),
                    scheduled_event_id: 5,
                    started_event_id: 6,
                    identity: INTEG_CLIENT_IDENTITY.to_owned(),
                    retry_state: ProtoRetryState::NonRetryableFailure as i32,
                })),
                ..Default::default()
            });
        }
    );
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn workflow_observes_non_retryable_activity() {
    let mut starter = CoreWfStarter::new("workflow-observes-non-retryable-activity-failure");
    starter
        .sdk_config
        .register_activities(NonRetryableActivityErrorActivities);
    starter
        .sdk_config
        .register_workflow::<NonRetryableActivityFailureWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    #[workflow]
    #[derive(Default)]
    struct NonRetryableActivityFailureWorkflow;

    #[workflow_methods]
    impl NonRetryableActivityFailureWorkflow {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            let err = ctx
                .execute_activity(
                    NonRetryableActivityErrorActivities::fail_non_retryable,
                    (),
                    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                        .activity_id("non-retryable-act".to_owned())
                        .retry_policy(RetryPolicy {
                            maximum_attempts: 3,
                            ..Default::default()
                        })
                        .build(),
                )
                .await
                .unwrap_err();

            let ActivityExecutionError::Failed(fail_err) = err else {
                panic!("expected activity failure, got {err:?}");
            };
            assert_eq!(fail_err.activity_id(), "non-retryable-act");
            assert_eq!(
                fail_err.activity_type(),
                Some(NonRetryableActivityErrorActivities::fail_non_retryable.name())
            );
            assert_eq!(fail_err.retry_state(), RetryState::NonRetryableFailure);

            let Some(IncomingError::Application(app_err)) = fail_err.cause() else {
                panic!("expected application failure cause, got {fail_err:?}");
            };
            assert!(app_err.is_non_retryable());
            assert_eq!(app_err.to_string(), "non-retryable activity failure");
            assert!(app_err.failure().is_some());
            Ok(())
        }
    }

    struct NonRetryableActivityErrorActivities;

    #[activities]
    impl NonRetryableActivityErrorActivities {
        #[activity]
        async fn fail_non_retryable(_ctx: ActivityContext) -> Result<(), ActivityError> {
            Err(ActivityError::application(
                ApplicationFailure::non_retryable(anyhow!("non-retryable activity failure")),
            ))
        }
    }

    let task_queue = starter.get_task_queue().to_owned();
    worker
        .submit_workflow(
            NonRetryableActivityFailureWorkflow::run,
            (),
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
}

#[tokio::test]
async fn activity_retry() {
    let mut starter = init_core_and_create_wf("activity_retry").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity
    core.complete_workflow_activation(
        schedule_activity_cmd(
            0,
            task_q,
            activity_id,
            ActivityCancellationType::TryCancel,
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity 1st time
    let task = core.poll_activity_task().await.unwrap();
    assert_matches!(task.variant, Some(act_task::Variant::Start(_)));
    // Fail activity with retryable error
    let failure = Failure::application_failure("activity failed".to_string(), false);
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: task.task_token,
        result: Some(ActivityExecutionResult::fail(failure)),
    })
    .await
    .unwrap();
    // Poll 2nd time
    let task = core.poll_activity_task().await.unwrap();
    assert_matches!(task.variant, Some(act_task::Variant::Start(_)));
    // Complete activity successfully
    let response_payload = Payload {
        data: b"hello ".to_vec(),
        metadata: Default::default(),
        external_payloads: Default::default(),
    };
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: task.task_token,
        result: Some(ActivityExecutionResult::ok(response_payload.clone())),
    })
    .await
    .unwrap();
    // Poll workflow task and verify activity has succeeded.
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {seq, result: Some(ActivityResolution{
                    status: Some(act_res::Status::Completed(activity_result::Success{result: Some(r)}))}),..}
                )),
            },
        ] => {
            assert_eq!(*seq, 0);
            assert_eq!(r, &response_payload);
        }
    );
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn activity_cancellation_try_cancel() {
    let mut starter = init_core_and_create_wf("activity_cancellation_try_cancel").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity and a timer that fires immediately
    core.complete_workflow_activation(
        vec![
            schedule_activity_cmd(
                0,
                task_q,
                activity_id,
                ActivityCancellationType::TryCancel,
                Duration::from_secs(60),
                Duration::from_secs(60),
            ),
            StartTimer {
                seq: 1,
                start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                try_execute_locally: false,
            }
            .into(),
        ]
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled, we don't expect to complete it in this
    // test as activity is try-cancelled.
    let activity_task = core.poll_activity_task().await.unwrap();
    assert_matches!(activity_task.variant, Some(act_task::Variant::Start(_)));
    // Poll workflow task and verify that activity has failed.
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::FireTimer(
                    FireTimer { seq }
                )),
            },
        ] => {
            assert_eq!(*seq, 1);
        }
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![RequestCancelActivity { seq: 0 }.into()],
    ))
    .await
    .unwrap();
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn activity_cancellation_plus_complete_doesnt_double_resolve() {
    let mut starter =
        init_core_and_create_wf("activity_cancellation_plus_complete_doesnt_double_resolve").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity and a timer that fires immediately
    core.complete_workflow_activation(
        vec![
            schedule_activity_cmd(
                0,
                task_q,
                activity_id,
                ActivityCancellationType::TryCancel,
                Duration::from_secs(60),
                Duration::from_secs(60),
            ),
            StartTimer {
                seq: 1,
                start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                try_execute_locally: false,
            }
            .into(),
        ]
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    let activity_task = core.poll_activity_task().await.unwrap();
    assert_matches!(activity_task.variant, Some(act_task::Variant::Start(_)));
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![RequestCancelActivity { seq: 0 }.into()],
    ))
    .await
    .unwrap();
    let task = core.poll_workflow_activation().await.unwrap();
    // Should get cancel task
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity {
                    result: Some(ActivityResolution {
                        status: Some(act_res::Status::Cancelled(_))
                    }),
                    ..
                }
            )),
        }]
    );
    // We need to complete the wf task to send the activity cancel command to the server, so start
    // another short timer
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            StartTimer {
                seq: 2,
                start_to_fire_timeout: Some(prost_dur!(from_millis(100))),
                try_execute_locally: false,
            }
            .into(),
        ],
    ))
    .await
    .unwrap();
    // Now say the activity completes anyways
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: activity_task.task_token,
        result: Some(ActivityExecutionResult::ok([1].into())),
    })
    .await
    .unwrap();
    // Ensure we do not get a wakeup with the activity being resolved completed, and instead get
    // the timer fired event (also wait for timer to fire)
    sleep(Duration::from_secs(1)).await;
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(_)),
        }]
    );
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn started_activity_timeout() {
    let mut starter = init_core_and_create_wf("started_activity_timeout").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity that times out in 1 second.
    core.complete_workflow_activation(
        schedule_activity_cmd(
            0,
            task_q,
            activity_id,
            ActivityCancellationType::TryCancel,
            Duration::from_secs(1),
            Duration::from_secs(60),
        )
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled, we don't expect to complete it in this
    // test as activity is timed out after 1 second.
    let activity_task = core.poll_activity_task().await.unwrap();
    assert_matches!(activity_task.variant, Some(act_task::Variant::Start(_)));
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {
                        seq,
                        result: Some(ActivityResolution{
                            status: Some(
                                act_res::Status::Failed(
                                    activity_result::Failure{failure: Some(_), ..}
                                )
                            ),
                            ..
                        }), ..
                    }
                )),
            },
        ] => {
            assert_eq!(*seq, 0);
        }
    );
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn activity_cancellation_wait_cancellation_completed() {
    let mut starter =
        init_core_and_create_wf("activity_cancellation_wait_cancellation_completed").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity and a timer that fires immediately
    core.complete_workflow_activation(
        vec![
            schedule_activity_cmd(
                0,
                task_q,
                activity_id,
                ActivityCancellationType::WaitCancellationCompleted,
                Duration::from_secs(60),
                Duration::from_secs(60),
            ),
            StartTimer {
                seq: 1,
                start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                try_execute_locally: false,
            }
            .into(),
        ]
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled, we don't expect to complete it in this
    // test as activity is wait-cancelled.
    let activity_task = core.poll_activity_task().await.unwrap();
    assert_matches!(activity_task.variant, Some(act_task::Variant::Start(_)));
    // Poll workflow task and verify that activity has failed.
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::FireTimer(
                    FireTimer { seq }
                )),
            },
        ] => {
            assert_eq!(*seq, 1);
        }
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![RequestCancelActivity { seq: 0 }.into()],
    ))
    .await
    .unwrap();
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: activity_task.task_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn activity_cancellation_abandon() {
    let mut starter = init_core_and_create_wf("activity_cancellation_abandon").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity and a timer that fires immediately
    core.complete_workflow_activation(
        vec![
            schedule_activity_cmd(
                0,
                task_q,
                activity_id,
                ActivityCancellationType::Abandon,
                Duration::from_secs(60),
                Duration::from_secs(60),
            ),
            StartTimer {
                seq: 1,
                start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                try_execute_locally: false,
            }
            .into(),
        ]
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled, we don't expect to complete it in this
    // test as activity is abandoned.
    let activity_task = core.poll_activity_task().await.unwrap();
    assert_matches!(activity_task.variant, Some(act_task::Variant::Start(_)));
    // Poll workflow task and verify that activity has failed.
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::FireTimer(
                    FireTimer { seq }
                )),
            },
        ] => {
            assert_eq!(*seq, 1);
        }
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![RequestCancelActivity { seq: 0 }.into()],
    ))
    .await
    .unwrap();
    // Poll workflow task expecting that activation has been created by the state machine
    // immediately after the cancellation request.
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn async_activity_completion_workflow() {
    let mut starter = init_core_and_create_wf("async_activity_workflow").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity
    core.complete_workflow_activation(
        schedule_activity_cmd(
            0,
            task_q,
            activity_id,
            ActivityCancellationType::TryCancel,
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .into_completion(task.run_id),
    )
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled
    let task = core.poll_activity_task().await.unwrap();
    assert_matches!(task.variant, Some(act_task::Variant::Start(_)));
    let response_payload = Payload {
        data: b"hello ".to_vec(),
        metadata: Default::default(),
        external_payloads: Default::default(),
    };
    // Complete activity asynchronously.
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: task.task_token.clone(),
        result: Some(ActivityExecutionResult::will_complete_async()),
    })
    .await
    .unwrap();
    starter
        .get_core_client()
        .await
        .get_async_activity_handle(ActivityIdentifier::TaskToken(task.task_token.into()))
        .complete(
            Some(RawValue::new(vec![response_payload.clone()])),
            Default::default(),
        )
        .await
        .unwrap();

    // Poll workflow task and verify that activity has succeeded.
    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {seq, result: Some(ActivityResolution {
                    status: Some(act_res::Status::Completed(activity_result::Success{result: Some(r)})),
                     ..}), ..}
                )),
            },
        ] => {
            assert_eq!(*seq, 0);
            assert_eq!(r, &response_payload);
        }
    );
    core.complete_execution(&task.run_id).await;
}

#[tokio::test]
async fn activity_cancelled_after_heartbeat_times_out() {
    let mut starter = init_core_and_create_wf("activity_cancelled_after_heartbeat_times_out").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue().to_string();
    let activity_id = "act-1";
    let task = core.poll_workflow_activation().await.unwrap();
    // Complete workflow task and schedule activity
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        task.run_id,
        ScheduleActivity {
            seq: 0,
            activity_id: activity_id.to_string(),
            activity_type: "dontcare".to_string(),
            task_queue: task_q.clone(),
            schedule_to_close_timeout: Some(prost_dur!(from_secs(10))),
            heartbeat_timeout: Some(prost_dur!(from_secs(1))),
            retry_policy: Some(RetryPolicy {
                maximum_attempts: 2,
                initial_interval: Some(prost_dur!(from_secs(5))),
                ..Default::default()
            }),
            ..Default::default()
        }
        .into(),
    ))
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled
    let task = core.poll_activity_task().await.unwrap();
    assert_matches!(task.variant, Some(act_task::Variant::Start(_)));
    // Delay the heartbeat
    sleep(Duration::from_secs(2)).await;
    core.record_activity_heartbeat(ActivityHeartbeat {
        task_token: task.task_token.clone(),
        details: vec![],
    });

    // Verify activity got cancelled
    let cancel_task = core.poll_activity_task().await.unwrap();
    assert_matches!(cancel_task.variant, Some(act_task::Variant::Cancel(_)));
    assert_eq!(cancel_task.task_token, task.task_token.clone());

    // Complete activity with cancelled result
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: task.task_token.clone(),
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();

    // Verify shutdown completes
    core.drain_pollers_and_shutdown_ref().await;
    // Cleanup just in case
    starter
        .get_core_client()
        .await
        .get_workflow_handle::<UntypedWorkflow>(task_q)
        .terminate(WorkflowTerminateOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn activity_failure_includes_latest_heartbeat_on_retry() {
    let mut starter =
        init_core_and_create_wf("activity_failure_includes_latest_heartbeat_on_retry").await;
    let core = starter.get_core_worker().await;
    let task_q = starter.get_task_queue().to_string();
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        task.run_id,
        ScheduleActivity {
            seq: 0,
            activity_id: "act-1".to_string(),
            activity_type: "dontcare".to_string(),
            task_queue: task_q.clone(),
            schedule_to_close_timeout: Some(prost_dur!(from_secs(60))),
            heartbeat_timeout: Some(prost_dur!(from_secs(10))),
            retry_policy: Some(RetryPolicy {
                maximum_attempts: 2,
                initial_interval: Some(prost_dur!(from_millis(10))),
                ..Default::default()
            }),
            ..Default::default()
        }
        .into(),
    ))
    .await
    .unwrap();
    // Poll activity and verify that it's been scheduled
    let task = core.poll_activity_task().await.unwrap();
    assert_matches!(task.variant, Some(act_task::Variant::Start(_)));
    // heartbeat 1 (will send immediately)
    core.record_activity_heartbeat(ActivityHeartbeat {
        task_token: task.task_token.clone(),
        details: vec!["one".into()],
    });
    // heartbeat 2 (would be throttled if not flushed)
    core.record_activity_heartbeat(ActivityHeartbeat {
        task_token: task.task_token.clone(),
        details: vec!["two".into()],
    });
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: task.task_token,
        result: Some(ActivityExecutionResult::fail(Failure::application_failure(
            "activity failed".to_string(),
            false,
        ))),
    })
    .await
    .unwrap();

    let retry = core.poll_activity_task().await.unwrap();
    let retry_task_token = retry.task_token;
    let retry_start =
        assert_matches!(retry.variant, Some(act_task::Variant::Start(start)) => start);
    assert_eq!(retry_start.heartbeat_details, ["two".into()]);
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: retry_task_token,
        result: Some(ActivityExecutionResult::ok("done".into())),
    })
    .await
    .unwrap();

    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity {
                    result: Some(ActivityResolution {
                        status: Some(act_res::Status::Completed(_)),
                        ..
                    }),
                    ..
                }
            )),
        }]
    );
    core.complete_execution(&task.run_id).await;
    core.handle_eviction().await;
    core.drain_pollers_and_shutdown_ref().await;
}

#[workflow]
#[derive(Default)]
struct OneActivityAbandonCancelledBeforeStarted;

#[workflow_methods]
impl OneActivityAbandonCancelledBeforeStarted {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let act_fut = ctx.execute_activity(
            StdActivities::delay,
            Duration::from_secs(2),
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                .cancellation_type(ActivityCancellationType::Abandon)
                .build(),
        );
        act_fut.cancel();
        let _ = act_fut.await;
        Ok(())
    }
}

#[tokio::test]
async fn one_activity_abandon_cancelled_before_started() {
    let wf_name = "one_activity_abandon_cancelled_before_started";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<OneActivityAbandonCancelledBeforeStarted>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            OneActivityAbandonCancelledBeforeStarted::run,
            (),
            WorkflowStartOptions::new(task_queue, wf_name).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    handle.get_result(Default::default()).await.unwrap();
}

#[workflow]
#[derive(Default)]
struct OneActivityAbandonCancelledAfterComplete;

#[workflow_methods]
impl OneActivityAbandonCancelledAfterComplete {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let act_fut = ctx.execute_activity(
            StdActivities::delay,
            Duration::from_secs(2),
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                .cancellation_type(ActivityCancellationType::Abandon)
                .build(),
        );
        ctx.timer(Duration::from_secs(1)).await;
        act_fut.cancel();
        ctx.timer(Duration::from_secs(3)).await;
        let _ = act_fut.await;
        Ok(())
    }
}

#[tokio::test]
async fn one_activity_abandon_cancelled_after_complete() {
    let wf_name = "one_activity_abandon_cancelled_after_complete";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<OneActivityAbandonCancelledAfterComplete>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            OneActivityAbandonCancelledAfterComplete::run,
            (),
            WorkflowStartOptions::new(task_queue, wf_name).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    handle.get_result(Default::default()).await.unwrap();
}

struct FailWhenReleasedActivities {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[activities]
impl FailWhenReleasedActivities {
    #[activity]
    async fn fail_when_released(
        self: Arc<Self>,
        _ctx: ActivityContext,
    ) -> Result<(), ActivityError> {
        self.started.notify_one();
        self.release.notified().await;
        Err(ActivityError::application(
            ApplicationFailure::non_retryable(anyhow!("failed after being abandoned")),
        ))
    }
}

#[workflow]
#[derive(Default)]
struct OneActivityAbandonCancelledThenFails {
    abandon: bool,
    finish: bool,
}

#[workflow_methods]
impl OneActivityAbandonCancelledThenFails {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let act_fut = ctx.execute_activity(
            FailWhenReleasedActivities::fail_when_released,
            (),
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(60))
                .cancellation_type(ActivityCancellationType::Abandon)
                .build(),
        );
        ctx.wait_condition(|s| s.abandon).await?;
        act_fut.cancel();
        let err = act_fut.await.unwrap_err();
        assert_matches!(err, ActivityExecutionError::Cancelled(_));
        // Stay open so the activity's failure is recorded after it was abandoned.
        ctx.wait_condition(|s| s.finish).await?;
        Ok(())
    }

    #[update]
    fn abandon(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.abandon = true;
    }

    #[signal]
    fn finish(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.finish = true;
    }
}

#[tokio::test]
async fn one_activity_abandon_cancelled_then_fails() {
    let wf_name = "one_activity_abandon_cancelled_then_fails";
    let mut starter = CoreWfStarter::new(wf_name);
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    starter
        .sdk_config
        .register_activities(FailWhenReleasedActivities {
            started: started.clone(),
            release: release.clone(),
        });
    starter
        .sdk_config
        .register_workflow::<OneActivityAbandonCancelledThenFails>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            OneActivityAbandonCancelledThenFails::run,
            (),
            WorkflowStartOptions::new(task_queue, wf_name).build(),
        )
        .await
        .unwrap();

    let driver = async {
        // The activity must be scheduled before it is abandoned, or it never reaches the server.
        started.notified().await;
        // Updates complete with the workflow task that handled them, so the activity has been
        // abandoned by the time this returns.
        handle
            .execute_update(
                OneActivityAbandonCancelledThenFails::abandon,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await
            .unwrap();
        release.notify_one();

        let events = eventually(
            || async {
                let events = handle
                    .fetch_history(Default::default())
                    .into_events()
                    .await?;
                let processed_failure = events
                    .iter()
                    .skip_while(|e| e.event_type() != EventType::ActivityTaskFailed)
                    .any(|e| {
                        matches!(
                            e.event_type(),
                            EventType::WorkflowTaskCompleted | EventType::WorkflowTaskFailed
                        )
                    });
                if processed_failure {
                    Ok(events)
                } else {
                    Err(anyhow!("abandoned activity's failure not processed yet"))
                }
            },
            Duration::from_secs(30),
        )
        .await
        .unwrap();
        assert!(
            !events
                .iter()
                .any(|e| e.event_type() == EventType::WorkflowTaskFailed),
            "abandoned activity's failure failed a workflow task: {events:?}"
        );

        handle
            .signal(
                OneActivityAbandonCancelledThenFails::finish,
                (),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
    };
    let (_, worker_res) = join!(driver, worker.run_until_done());
    worker_res.unwrap();
    handle.get_result(Default::default()).await.unwrap();
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
}

#[tokio::test]
async fn graceful_shutdown() {
    let wf_name = "graceful_shutdown";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.graceful_shutdown_period = Some(Duration::from_millis(500));

    let acts_started = Arc::new(Semaphore::const_new(0));
    let acts_done = Arc::new(Semaphore::const_new(0));

    struct SleeperActivities {
        acts_started: Arc<Semaphore>,
        acts_done: Arc<Semaphore>,
    }
    #[activities]
    impl SleeperActivities {
        #[activity]
        async fn sleeper(
            self: Arc<Self>,
            ctx: ActivityContext,
            _: String,
        ) -> Result<(), ActivityError> {
            self.acts_started.add_permits(1);
            // just wait to be cancelled
            ctx.cancelled().await;
            self.acts_done.add_permits(1);
            Err(ActivityError::cancelled())
        }
    }

    starter.sdk_config.register_activities(SleeperActivities {
        acts_started: acts_started.clone(),
        acts_done: acts_done.clone(),
    });
    starter
        .sdk_config
        .register_workflow::<GracefulShutdownWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;
    let client = starter.get_core_client().await;

    #[workflow]
    #[derive(Default)]
    struct GracefulShutdownWorkflow;

    #[workflow_methods]
    impl GracefulShutdownWorkflow {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            let act_futs = (1..=10).map(|_| {
                ctx.execute_activity(
                    SleeperActivities::sleeper,
                    "hi".to_string(),
                    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                        .retry_policy(RetryPolicy {
                            maximum_attempts: 1,
                            ..Default::default()
                        })
                        .cancellation_type(ActivityCancellationType::WaitCancellationCompleted)
                        .build(),
                )
            });
            temporalio_sdk::workflows::join_all(act_futs).await;
            Ok(())
        }
    }

    let task_queue = starter.get_task_queue().to_owned();
    worker
        .submit_workflow(
            GracefulShutdownWorkflow::run,
            (),
            WorkflowStartOptions::new(task_queue, wf_name).build(),
        )
        .await
        .unwrap();

    let handle = worker.inner_mut().shutdown_handle();
    let shutdowner = async {
        // Wait for all acts to be started before initiating shutdown
        let _ = acts_started.acquire_many(10).await;
        handle();
        // Kill workflow once all acts are cancelled. This also ensures we actually see all the
        // cancels, otherwise run_until_done will hang since the workflow won't complete.
        let _ = acts_done.acquire_many(10).await;
        client
            .get_workflow_handle::<UntypedWorkflow>(wf_name.to_owned())
            .terminate(WorkflowTerminateOptions::default())
            .await
            .unwrap();
    };
    let runner = async {
        worker.run_until_done().await.unwrap();
    };
    join!(shutdowner, runner);
}

#[tokio::test]
async fn activity_can_be_cancelled_by_local_timeout() {
    let wf_name = "activity_can_be_cancelled_by_local_timeout";
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .set_core_cfg_mutator(|m| m.local_timeout_buffer_for_activities = Duration::from_secs(0));

    let was_cancelled = Arc::new(AtomicBool::new(false));

    struct CancellableEchoActivities {
        was_cancelled: Arc<AtomicBool>,
    }
    #[activities]
    impl CancellableEchoActivities {
        #[activity]
        async fn cancellable_echo(
            self: Arc<Self>,
            ctx: ActivityContext,
            echo_me: String,
        ) -> Result<String, ActivityError> {
            // Doesn't heartbeat
            ctx.cancelled().await;
            self.was_cancelled.store(true, Ordering::Relaxed);
            Ok(echo_me)
        }
    }

    starter
        .sdk_config
        .register_activities(CancellableEchoActivities {
            was_cancelled: was_cancelled.clone(),
        });
    starter
        .sdk_config
        .register_workflow::<ActivityLocalTimeoutWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    #[workflow]
    #[derive(Default)]
    struct ActivityLocalTimeoutWorkflow;

    #[workflow_methods]
    impl ActivityLocalTimeoutWorkflow {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            let res = ctx
                .execute_activity(
                    CancellableEchoActivities::cancellable_echo,
                    "hi!".to_string(),
                    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(1))
                        .retry_policy(RetryPolicy {
                            maximum_attempts: 1,
                            ..Default::default()
                        })
                        .build(),
                )
                .await;
            let err = res.unwrap_err();
            let ActivityExecutionError::Failed(fail_err) = err else {
                panic!("expected activity failure, got {err:?}");
            };
            assert_eq!(fail_err.retry_state(), RetryState::MaximumAttemptsReached);
            let Some(timeout) = fail_err.as_timeout() else {
                panic!("expected timeout cause, got {fail_err:?}");
            };
            assert_eq!(timeout.timeout_type(), TimeoutType::StartToClose);
            assert_eq!(
                fail_err.activity_type(),
                Some(CancellableEchoActivities::cancellable_echo.name())
            );
            Ok(())
        }
    }

    let task_queue = starter.get_task_queue().to_owned();
    worker
        .submit_workflow(
            ActivityLocalTimeoutWorkflow::run,
            (),
            WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    assert!(was_cancelled.load(Ordering::Relaxed));
}

#[tokio::test]
#[ignore] // Runs forever, used to manually attempt to repro spurious activity completion rpc errs
// Unfortunately there is no way to unit test this as tonic doesn't publicly expose the necessary
// machinery to construct the right kind of error.
async fn long_activity_timeout_repro() {
    let wf_name = "long_activity_timeout_repro";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.workflow_task_poller_behavior = Some(PollerBehavior::Autoscaling(
        AutoscalingOptions::builder()
            .minimum(1)
            .maximum(10)
            .initial(5)
            .build(),
    ));
    starter.sdk_config.activity_task_poller_behavior = Some(PollerBehavior::Autoscaling(
        AutoscalingOptions::builder()
            .minimum(1)
            .maximum(10)
            .initial(5)
            .build(),
    ));
    starter
        .set_core_cfg_mutator(|m| m.local_timeout_buffer_for_activities = Duration::from_secs(0));
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<LongActivityTimeoutReproWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;

    #[workflow]
    #[derive(Default)]
    struct LongActivityTimeoutReproWorkflow;

    #[workflow_methods]
    impl LongActivityTimeoutReproWorkflow {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            let mut iter = 1;
            loop {
                let res = ctx
                    .execute_activity(
                        StdActivities::echo,
                        "hi!".to_string(),
                        ActivityOptions::with_start_to_close_timeout(Duration::from_secs(1))
                            .retry_policy(RetryPolicy {
                                maximum_attempts: 1,
                                ..Default::default()
                            })
                            .build(),
                    )
                    .await;
                assert!(res.is_ok());
                ctx.timer(Duration::from_secs(60 * 3)).await;
                iter += 1;
                if iter > 5000 {
                    ctx.continue_as_new((), Default::default())?;
                }
            }
        }
    }

    starter.start_with_worker(wf_name, &mut worker).await;
    worker.run_until_done().await.unwrap();
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn pass_activity_summary_to_metadata() {
    let t = canned_histories::single_activity("1");
    let mut mock_cfg = MockPollCfg::from_hist_builder(t);
    let wf_id = mock_cfg.hists[0].wf_id.clone();
    let wf_type = DEFAULT_WORKFLOW_TYPE;
    let expected_user_metadata = Some(UserMetadata {
        summary: Some("activity summary".as_json_payload().unwrap()),
        details: None,
    });
    mock_cfg.completion_asserts_from_expectations(|mut asserts| {
        asserts
            .then(move |wft| {
                assert_eq!(wft.commands.len(), 1);
                assert_eq!(
                    wft.commands[0].command_type(),
                    CommandType::ScheduleActivityTask
                );
                assert_eq!(wft.commands[0].user_metadata, expected_user_metadata)
            })
            .then(move |wft| {
                assert_eq!(wft.commands.len(), 1);
                assert_eq!(
                    wft.commands[0].command_type(),
                    CommandType::CompleteWorkflowExecution
                );
            });
    });

    #[workflow]
    #[derive(Default)]
    struct ActivitySummaryWorkflow;

    #[workflow_methods]
    impl ActivitySummaryWorkflow {
        #[run(name = DEFAULT_WORKFLOW_TYPE)]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.execute_activity(
                StdActivities::default,
                (),
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                    .summary("activity summary".to_string())
                    .build(),
            )
            .await?;
            Ok(())
        }
    }

    let mut worker = crate::common::mock_sdk_cfg_with_options(
        mock_cfg,
        |_| {},
        |options| {
            options
                .register_workflow::<ActivitySummaryWorkflow>()
                .unwrap();
        },
    );
    let task_queue = worker.inner_mut().task_queue().to_owned();
    worker
        .submit_wf(
            wf_type.to_owned(),
            vec![],
            WorkflowStartOptions::new(task_queue, wf_id.to_owned()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[rstest(hist_batches, case::incremental(&[1, 2, 3, 4]), case::replay(&[4]))]
#[tokio::test]
async fn abandoned_activities_ignore_start_and_complete(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let wf_type = DEFAULT_WORKFLOW_TYPE;
    let activity_id = "1";

    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    let act_scheduled_event_id = t.add_activity_task_scheduled(activity_id);
    let timer_started_event_id = t.add_by_type(EventType::TimerStarted);
    t.add_timer_fired(timer_started_event_id, "1".to_string());
    t.add_full_wf_task();
    let timer_started_event_id = t.add_by_type(EventType::TimerStarted);
    let act_started_event_id = t.add_activity_task_started(act_scheduled_event_id);
    t.add_activity_task_completed(
        act_scheduled_event_id,
        act_started_event_id,
        Default::default(),
    );
    t.add_full_wf_task();
    t.add_timer_fired(timer_started_event_id, "2".to_string());
    t.add_full_wf_task();
    t.add_workflow_execution_completed();
    let mock = mock_worker_client();
    #[workflow]
    #[derive(Default)]
    struct AbandonedActivitiesWorkflow;

    #[workflow_methods]
    impl AbandonedActivitiesWorkflow {
        #[run(name = DEFAULT_WORKFLOW_TYPE)]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            let act_fut = ctx.execute_activity(
                StdActivities::default,
                (),
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                    .cancellation_type(ActivityCancellationType::Abandon)
                    .build(),
            );
            ctx.timer(Duration::from_secs(1)).await;
            act_fut.cancel();
            ctx.timer(Duration::from_secs(3)).await;
            let err = act_fut.await.unwrap_err();
            let ActivityExecutionError::Cancelled(cancel_err) = err else {
                panic!("expected cancelled error, got {err:?}");
            };
            assert!(cancel_err.raw_details().is_none());
            assert!(
                cancel_err.cause().is_none(),
                "expected cancel to be end of cause chain, but found another: {:?}",
                cancel_err.cause()
            );
            Ok(())
        }
    }

    let mut worker = crate::common::mock_sdk_cfg_with_options(
        MockPollCfg::from_resp_batches(wfid, t, hist_batches, mock),
        |_| {},
        |options| {
            options
                .register_workflow::<AbandonedActivitiesWorkflow>()
                .unwrap();
        },
    );
    let task_queue = worker.inner_mut().task_queue().to_owned();
    worker
        .submit_wf(
            wf_type,
            vec![],
            WorkflowStartOptions::new(task_queue, wfid).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct ImmediateActivityCancelationWorkflow;

#[workflow_methods]
impl ImmediateActivityCancelationWorkflow {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let cancel_activity_future = ctx.execute_activity(
            StdActivities::default,
            (),
            ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
        );
        cancel_activity_future.cancel();
        let err = cancel_activity_future.await.unwrap_err();
        let ActivityExecutionError::Cancelled(cancel_err) = err else {
            panic!("expected cancelled error, got {err:?}");
        };
        assert!(cancel_err.raw_details().is_none());
        assert!(cancel_err.cause().is_none());
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn immediate_activity_cancelation() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();
    let mut aai = ActivationAssertionsInterceptor::default();
    aai.then(|a| {
        assert_matches!(
            a.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
            }]
        )
    });

    aai.then(|a| {
        assert_matches!(
            a.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {
                        result: Some(ActivityResolution {
                            status: Some(act_res::Status::Cancelled(_))
                        }),
                        ..
                    }
                )),
            },]
        )
    });

    let mut worker = crate::common::build_fake_sdk_intercepted_with_options(
        MockPollCfg::from_resps(t, [ResponseType::AllHistory]),
        aai,
        |options| {
            options
                .register_workflow::<ImmediateActivityCancelationWorkflow>()
                .unwrap();
        },
    );

    worker.run().await.unwrap();
}

/// Verifies that activity cancellation is delivered via the nexus worker command channel
/// even when the activity does not heartbeat, with and without eager dispatch.
#[rstest::rstest]
#[case::no_eager(true)]
#[case::eager(false)]
#[tokio::test]
async fn activity_cancel_delivered_without_heartbeat(#[case] disable_eager: bool) {
    // Cancellation of activities through Worker Commands was added in Server v1.32.0-158.0,
    // but the case for eager activities was initially broken. It got fixed in
    // temporalio/temporal#10634, which was released in Server v1.32.0-159.0.
    //
    // At this time, there is no release of the Temporal CLI that bundles Server
    // v1.32.0-159.0. We're pinned on CLI "v1.7.4-standalone-nexus-operations" which
    // bundles Server v1.32.0-158.0, and therefore has the broken support for eager
    // activity cancellation. That results in the eager activity cancelation test
    // failing in CI and local tests against the CLI Dev Server.
    //
    // FIXME: Remove once we're pinned on a CLI that bundles Server >v1.32.0-159.0.
    const CLI_WITHOUT_EAGER_CANCEL_FIX: &str = "v1.7.4-standalone-nexus-operations";
    if !disable_eager
        && env::var(CLI_VERSION_OVERRIDE_ENV_VAR).is_ok_and(|v| v == CLI_WITHOUT_EAGER_CANCEL_FIX)
    {
        // The skip message would go unlogged as no telemetry has been initialized yet.
        init_integ_telem();
        warn!("Skipping test: eager activity cancel requires server >= v1.32.0-159.0");
        return;
    }
    shared_tests::activity_cancel_delivered_without_heartbeat(disable_eager).await
}
