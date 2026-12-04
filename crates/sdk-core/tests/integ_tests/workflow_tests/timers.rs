use crate::common::{
    CoreWfStarter, FailOnNondeterminismInterceptor, WorkflowHandleExt,
    activity_functions::StdActivities, eventually, init_core_and_create_wf,
};
use anyhow::anyhow;
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{future::Future, pin::Pin, time::Duration};
use temporalio_client::WorkflowStartOptions;
use temporalio_common::protos::{
    coresdk::{
        workflow_commands::{CancelTimer, CompleteWorkflowExecution, StartTimer},
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        enums::v1::{CommandType, EventType, WorkflowTaskFailedCause},
        failure::v1::Failure,
    },
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{
    CancellableFuture, SyncWorkflowContext, TimerOptions, WorkflowContext, WorkflowResult,
};
use temporalio_sdk_core::{
    CoreRuntime, RuntimeOptions, prost_dur,
    replay::{DEFAULT_WORKFLOW_TYPE, TestHistoryBuilder, canned_histories},
    test_help::{MockPollCfg, WorkerExt, WorkerTestHelpers, start_timer_cmd},
};

#[workflow]
#[derive(Default)]
pub(crate) struct TimerWf;

#[workflow_methods]
impl TimerWf {
    #[run(name = "timer_wf_new")]
    pub(crate) async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.timer(Duration::from_secs(1)).await;
        Ok(())
    }
}

#[tokio::test]
async fn timer_workflow_workflow_driver() {
    let wf_name = "timer_wf_new";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_workflow::<TimerWf>().unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let workflow_id = starter.get_task_queue().to_owned();
    worker
        .submit_workflow(
            TimerWf::run,
            (),
            WorkflowStartOptions::new(task_queue, workflow_id).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
}

#[tokio::test]
async fn timer_workflow_manual() {
    let mut starter = init_core_and_create_wf("timer_workflow").await;
    let core = starter.get_core_worker().await;
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            StartTimer {
                seq: 0,
                start_to_fire_timeout: Some(prost_dur!(from_secs(1))),
                try_execute_locally: false,
            }
            .into(),
        ],
    ))
    .await
    .unwrap();
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_execution(&task.run_id).await;
    core.handle_eviction().await;
    core.drain_pollers_and_shutdown_ref().await;
}

#[tokio::test]
async fn speculative_timer_fires_in_one_workflow_task() {
    let mut starter = init_core_and_create_wf("speculative_timer_fires_in_one_workflow_task").await;
    let core = starter.get_core_worker().await;
    let task = core.poll_workflow_activation().await.unwrap();
    let run_id = task.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        run_id.clone(),
        vec![
            StartTimer {
                seq: 0,
                start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                try_execute_locally: true,
            }
            .into(),
        ],
    ))
    .await
    .unwrap();

    let task = core.poll_workflow_activation().await.unwrap();
    assert_eq!(task.run_id, run_id);
    assert!(task.jobs.iter().any(|job| matches!(
        job.variant,
        Some(temporalio_common::protos::coresdk::workflow_activation::workflow_activation_job::Variant::FireTimer(_))
    )));
    core.complete_execution(&task.run_id).await;
    core.handle_eviction().await;
    core.drain_pollers_and_shutdown_ref().await;

    let history = starter.get_history().await;
    let event_types: Vec<_> = history
        .events
        .iter()
        .map(|event| event.event_type())
        .collect();
    let started = event_types
        .iter()
        .position(|event| *event == EventType::WorkflowTaskStarted)
        .unwrap();
    let timer_started = event_types
        .iter()
        .position(|event| *event == EventType::TimerStarted)
        .unwrap();
    let timer_fired = event_types
        .iter()
        .position(|event| *event == EventType::TimerFired)
        .unwrap();
    let task_completed = event_types
        .iter()
        .position(|event| *event == EventType::WorkflowTaskCompleted)
        .unwrap();
    assert!(started < timer_started && timer_started < timer_fired && timer_fired < task_completed);
    assert_eq!(
        event_types
            .iter()
            .filter(|event| **event == EventType::WorkflowTaskStarted)
            .count(),
        1
    );
    let start_time = history.events[timer_started].event_time.unwrap();
    let fired_time = history.events[timer_fired].event_time.unwrap();
    assert!(
        fired_time.seconds > start_time.seconds
            || (fired_time.seconds == start_time.seconds && fired_time.nanos >= start_time.nanos)
    );
}

#[workflow]
#[derive(Default)]
struct HandoffSpeculativeTimer {
    cancel: bool,
}

#[workflow_methods]
impl HandoffSpeculativeTimer {
    #[run]
    async fn run(
        ctx: &mut WorkflowContext<Self>,
        cancel_after_checkpoint: bool,
    ) -> WorkflowResult<()> {
        let timer = ctx.timer(
            TimerOptions::builder(Duration::from_secs(if cancel_after_checkpoint {
                30
            } else {
                1
            }))
            .try_execute_locally(true)
            .build(),
        );
        if cancel_after_checkpoint {
            ctx.wait_condition(|state| state.cancel).await?;
            timer.cancel();
        }
        timer.await;
        Ok(())
    }

    #[signal]
    fn stop(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.cancel = true;
    }
}

#[tokio::test]
async fn workflow_task_lease_hands_pending_timer_to_server() {
    check_pending_timer_handoff(false, false).await;
}

#[tokio::test]
async fn workflow_task_lease_can_cancel_timer_after_handoff() {
    check_pending_timer_handoff(true, false).await;
}

#[tokio::test]
async fn workflow_task_lease_can_cancel_timer_after_replacing_worker() {
    check_pending_timer_handoff(true, true).await;
}

async fn check_pending_timer_handoff(cancel_after_checkpoint: bool, replace_worker: bool) {
    let runtime = CoreRuntime::new_assume_tokio(
        RuntimeOptions::builder()
            .heartbeat_interval(Some(Duration::from_secs(1)))
            .build()
            .unwrap(),
    )
    .unwrap();
    let mut starter = CoreWfStarter::new_with_runtime("handoff_speculative_timer", runtime);
    starter.workflow_options.use_workflow_task_lease = true;
    starter.workflow_options.task_timeout = Some(Duration::from_secs(3));
    starter.sdk_config.max_workflow_task_lease_events = Some(1);
    starter.sdk_config.max_cached_workflows = if replace_worker { 0 } else { 10 };
    starter
        .sdk_config
        .register_activities(StdActivities)
        .register_workflow::<HandoffSpeculativeTimer>()
        .unwrap();
    let mut worker = starter.worker().await;
    worker.wait_for_workflow_task_leases().await;
    let handle = worker
        .submit_workflow(
            HandoffSpeculativeTimer::run,
            cancel_after_checkpoint,
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    let wait_for_checkpoint = || async {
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
                    Err(anyhow!("timer's Workflow Task has not checkpointed"))
                }
            },
            Duration::from_secs(5),
        )
        .await
    };
    if replace_worker {
        worker.set_worker_interceptor(FailOnNondeterminismInterceptor {});
        let stop = worker.inner_mut().shutdown_handle();
        tokio::time::timeout(Duration::from_secs(12), async {
            tokio::try_join!(
                async {
                    wait_for_checkpoint().await?;
                    stop();
                    Ok(())
                },
                async { worker.inner_mut().run().await.map_err(anyhow::Error::from) },
            )
        })
        .await
        .expect("first worker did not checkpoint and shut down")
        .unwrap();
        worker = starter.clone_no_worker().worker().await;
        worker.expect_workflow_completion(
            handle.info().workflow_id.clone(),
            handle.info().run_id.clone(),
        );
    }
    let driver = async {
        if cancel_after_checkpoint {
            if !replace_worker {
                wait_for_checkpoint().await?;
            }
            handle
                .signal(HandoffSpeculativeTimer::stop, (), Default::default())
                .await?;
        }
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(15), async {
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
    let mut expected = vec![
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::TimerStarted,
        EventType::WorkflowTaskCompleted,
        if cancel_after_checkpoint {
            EventType::WorkflowExecutionSignaled
        } else {
            EventType::TimerFired
        },
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
    ];
    if cancel_after_checkpoint {
        expected.push(EventType::TimerCanceled);
    }
    expected.push(EventType::WorkflowExecutionCompleted);
    assert_eq!(
        events
            .iter()
            .map(|event| event.event_type())
            .collect::<Vec<_>>(),
        expected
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
struct CloseWithPendingSpeculativeTimer;

#[workflow_methods]
impl CloseWithPendingSpeculativeTimer {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let _pending = ctx.timer(
            TimerOptions::builder(Duration::from_secs(3))
                .try_execute_locally(true)
                .build(),
        );
        ctx.timer(
            TimerOptions::builder(Duration::from_millis(25))
                .try_execute_locally(true)
                .build(),
        )
        .await;
        Ok(())
    }
}

#[tokio::test]
async fn close_with_pending_speculative_timer_replays() {
    let mut starter = CoreWfStarter::new("close_with_pending_speculative_timer");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(10));
    starter
        .sdk_config
        .register_workflow::<CloseWithPendingSpeculativeTimer>()
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            CloseWithPendingSpeculativeTimer::run,
            (),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), worker.run_until_done())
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
            .collect::<Vec<_>>(),
        [
            EventType::WorkflowExecutionStarted,
            EventType::WorkflowTaskScheduled,
            EventType::WorkflowTaskStarted,
            EventType::TimerStarted,
            EventType::TimerStarted,
            EventType::TimerFired,
            EventType::WorkflowTaskCompleted,
            EventType::WorkflowExecutionCompleted,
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

#[workflow]
#[derive(Default)]
struct SequentialSpeculativeTimersWf;

#[workflow_methods]
impl SequentialSpeculativeTimersWf {
    #[run(name = "sequential_speculative_timers")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        for _ in 0..2 {
            ctx.timer(
                TimerOptions::builder(Duration::from_millis(25))
                    .try_execute_locally(true)
                    .build(),
            )
            .await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn sequential_speculative_timers_use_one_workflow_task() {
    let wf_name = "sequential_speculative_timers";
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_workflow::<SequentialSpeculativeTimersWf>()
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
            .filter(|event| **event == EventType::TimerStarted)
            .count(),
        2
    );
    assert_eq!(
        event_types
            .iter()
            .filter(|event| **event == EventType::TimerFired)
            .count(),
        2
    );
    let first_start = event_types
        .iter()
        .position(|event| *event == EventType::TimerStarted)
        .unwrap();
    let first_fire = event_types
        .iter()
        .position(|event| *event == EventType::TimerFired)
        .unwrap();
    let second_start = event_types
        .iter()
        .rposition(|event| *event == EventType::TimerStarted)
        .unwrap();
    let second_fire = event_types
        .iter()
        .rposition(|event| *event == EventType::TimerFired)
        .unwrap();
    assert!(first_start < first_fire && first_fire < second_start && second_start < second_fire);
    let first_start_time = history.events[first_start].event_time.unwrap();
    let second_start_time = history.events[second_start].event_time.unwrap();
    assert!(
        second_start_time.seconds > first_start_time.seconds
            || (second_start_time.seconds == first_start_time.seconds
                && second_start_time.nanos > first_start_time.nanos)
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
async fn timer_cancel_workflow() {
    let mut starter = init_core_and_create_wf("timer_cancel_workflow").await;
    let core = starter.get_core_worker().await;
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            StartTimer {
                seq: 0,
                start_to_fire_timeout: Some(prost_dur!(from_millis(50))),
                try_execute_locally: false,
            }
            .into(),
            StartTimer {
                seq: 1,
                start_to_fire_timeout: Some(prost_dur!(from_secs(10))),
                try_execute_locally: false,
            }
            .into(),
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
}

#[tokio::test]
async fn timer_immediate_cancel_workflow() {
    let mut starter = init_core_and_create_wf("timer_immediate_cancel_workflow").await;
    let core = starter.get_core_worker().await;
    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        task.run_id,
        vec![
            start_timer_cmd(0, Duration::from_secs(1)),
            CancelTimer { seq: 0 }.into(),
            CompleteWorkflowExecution { result: None }.into(),
        ],
    ))
    .await
    .unwrap();
}

#[workflow]
#[derive(Default)]
struct ParallelTimerWf;

#[workflow_methods]
impl ParallelTimerWf {
    #[run(name = "parallel_timers")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let t1 = ctx.timer(Duration::from_secs(1));
        let t2 = ctx.timer(Duration::from_secs(1));
        let _ = temporalio_sdk::workflows::join!(t1, t2);
        Ok(())
    }
}

#[tokio::test]
async fn parallel_timers() {
    let wf_name = "parallel_timers";
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_workflow::<ParallelTimerWf>()
        .unwrap();
    let mut worker = starter.worker().await;

    starter.start_with_worker(wf_name, &mut worker).await;
    worker.run_until_done().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct CancelAlreadyFiredTimerWf;

#[workflow_methods]
impl CancelAlreadyFiredTimerWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let mut t1 = ctx.timer(Duration::from_secs(1));
        let mut t2 = ctx.timer(Duration::from_secs(1));
        temporalio_sdk::workflows::select! {
            _ = t1 => {}
            _ = t2 => {}
        }
        t2.cancel();
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn cancel_unpolled_timer_after_both_timers_fire_same_activation() {
    let mut t = canned_histories::parallel_timer("1", "2");
    t.add_workflow_task_completed();
    t.add_workflow_execution_completed();

    let mut worker =
        crate::common::build_fake_sdk_with_options(MockPollCfg::from_hist_builder(t), |options| {
            options
                .register_workflow::<CancelAlreadyFiredTimerWf>()
                .unwrap();
        });
    worker.run().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct HappyTimerWf;

#[workflow_methods]
impl HappyTimerWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.timer(Duration::from_secs(5)).await;
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn test_fire_happy_path_inc() {
    let t = canned_histories::single_timer("1");
    let mut mock_cfg = MockPollCfg::from_hist_builder(t);
    mock_cfg.completion_asserts_from_expectations(|mut asserts| {
        asserts
            .then(move |wft| {
                assert_eq!(wft.commands.len(), 1);
                assert_eq!(wft.commands[0].command_type(), CommandType::StartTimer);
            })
            .then(move |wft| {
                assert_eq!(wft.commands.len(), 1);
                assert_eq!(
                    wft.commands[0].command_type(),
                    CommandType::CompleteWorkflowExecution
                );
            });
    });

    let mut worker = crate::common::build_fake_sdk_with_options(mock_cfg, |options| {
        options.register_workflow::<HappyTimerWf>().unwrap();
    });
    worker.run().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct MismatchedTimerWf;

#[workflow_methods]
impl MismatchedTimerWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.timer(Duration::from_secs(5)).await;
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn mismatched_timer_ids_errors() {
    let t = canned_histories::single_timer("badid");
    let mut mock_cfg = MockPollCfg::from_hist_builder(t);
    mock_cfg.num_expected_fails = 1;
    mock_cfg.expect_fail_wft_matcher = Box::new(move |_, cause, f| {
        matches!(cause, WorkflowTaskFailedCause::NonDeterministicError)
            && matches!(f, Some(Failure {message, .. })
        if message.contains("Timer fired event did not have expected timer id 1"))
    });
    let mut worker = crate::common::build_fake_sdk_with_options(mock_cfg, |options| {
        options.register_workflow::<MismatchedTimerWf>().unwrap();
    });
    worker.run().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct CancelTimerWf;

#[workflow_methods]
impl CancelTimerWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let cancel_timer_fut = ctx.timer(Duration::from_secs(500));
        ctx.timer(Duration::from_secs(5)).await;
        cancel_timer_fut.cancel();
        cancel_timer_fut.await;
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn incremental_cancellation() {
    let t = canned_histories::cancel_timer("2", "1");
    let mut mock_cfg = MockPollCfg::from_hist_builder(t);
    mock_cfg.completion_asserts_from_expectations(|mut asserts| {
        asserts
            .then(move |wft| {
                assert_eq!(wft.commands.len(), 2);
                assert_eq!(wft.commands[0].command_type(), CommandType::StartTimer);
                assert_eq!(wft.commands[1].command_type(), CommandType::StartTimer);
            })
            .then(move |wft| {
                assert_eq!(wft.commands.len(), 2);
                assert_eq!(wft.commands[0].command_type(), CommandType::CancelTimer);
                assert_eq!(
                    wft.commands[1].command_type(),
                    CommandType::CompleteWorkflowExecution
                );
            });
    });

    let mut worker = crate::common::build_fake_sdk_with_options(mock_cfg, |options| {
        options.register_workflow::<CancelTimerWf>().unwrap();
    });
    worker.run().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct CancelBeforeSentWf;

#[workflow_methods]
impl CancelBeforeSentWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let cancel_timer_fut = ctx.timer(Duration::from_secs(500));
        cancel_timer_fut.cancel();
        cancel_timer_fut.await;
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn cancel_before_sent_to_server() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();
    let mut mock_cfg = MockPollCfg::from_hist_builder(t);
    mock_cfg.completion_asserts_from_expectations(|mut asserts| {
        asserts.then(move |wft| {
            assert_eq!(wft.commands.len(), 1);
            assert_matches!(
                wft.commands[0].command_type(),
                CommandType::CompleteWorkflowExecution
            );
        });
    });
    let mut worker = crate::common::build_fake_sdk_with_options(mock_cfg, |options| {
        options.register_workflow::<CancelBeforeSentWf>().unwrap();
    });
    worker.run().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct WaitConditionWakerWf {
    done: bool,
}

#[workflow_methods]
impl WaitConditionWakerWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let mut futs: FuturesUnordered<Pin<Box<dyn Future<Output = ()>>>> = FuturesUnordered::new();

        // Future 1: await timer, then set flag via state_mut
        let ctx1 = ctx.clone();
        futs.push(Box::pin(async move {
            ctx1.timer(Duration::from_millis(500)).await;
            ctx1.state_mut(|s| s.done = true);
        }));

        // Future 2: wait_condition on the flag (waker-dependent inside FuturesUnordered)
        let ctx2 = ctx.clone();
        futs.push(Box::pin(async move {
            ctx2.wait_condition(|s| s.done)
                .await
                .expect("workflow was not cancelled");
        }));

        // Drive both to completion
        while futs.next().await.is_some() {}
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn wait_condition_waker_in_futures_unordered() {
    let t = canned_histories::single_timer_wf_completes("1");
    let mock_cfg = MockPollCfg::from_hist_builder(t);
    let mut worker = crate::common::build_fake_sdk_with_options(mock_cfg, |options| {
        // FuturesUnordered uses internal wakers that forward wake calls outside the
        // SdkWakeGuard scope.
        options.detect_nondeterministic_futures = false;
        options.register_workflow::<WaitConditionWakerWf>().unwrap();
    });
    worker.run().await.unwrap();
}
