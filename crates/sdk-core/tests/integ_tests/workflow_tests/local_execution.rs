use crate::common::{CoreWfStarter, eventually};
use assert_matches::assert_matches;
use parking_lot::Mutex;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};
use temporalio_client::WorkflowHistory;
use temporalio_common::{
    Priority,
    protos::{
        constants::LOCAL_ACTIVITY_MARKER_NAME,
        coresdk::{FromJsonPayloadExt, common::extract_local_activity_marker_details},
        temporal::api::{
            common::v1::RetryPolicy,
            enums::v1::{EventType, PendingActivityState, WorkflowTaskFailedCause},
            failure::v1::failure::FailureInfo,
            history::v1::history_event::Attributes,
        },
    },
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityCancellationType, ActivityExecutionError, ActivityOptions, CancellableFuture,
    LocalActivityOptions, LocalExecutionOptions, MemoValue, TimerOptions, WorkflowContext,
    WorkflowRegistrationOptions, WorkflowResult,
    activities::{ActivityContext, ActivityError},
    workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions},
};
use tokio::sync::Notify;

struct Arithmetic;

#[activities]
impl Arithmetic {
    #[activity]
    async fn increment(_: ActivityContext, input: u32) -> Result<u32, ActivityError> {
        Ok(input + 1)
    }
}

#[workflow]
#[derive(Default)]
struct ConflictingLocalExecutionOptions;

#[workflow_methods]
impl ConflictingLocalExecutionOptions {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.execute_activity(
            Arithmetic::increment,
            0_u32,
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                .allow_local_execution(true)
                .priority(Priority::builder().fairness_key("tenant").build())
                .build(),
        )
        .await?;
        Ok(())
    }
}

#[tokio::test]
async fn local_execution_rejects_priority_by_failing_the_workflow_task() {
    let mut starter = CoreWfStarter::new("local_execution_rejects_priority");
    starter
        .sdk_config
        .register_activities(Arithmetic)
        .register_workflow_with_options::<ConflictingLocalExecutionOptions>(
            WorkflowRegistrationOptions::builder()
                .local_execution(LocalExecutionOptions::default())
                .build(),
        )
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            ConflictingLocalExecutionOptions::run,
            (),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    let shutdown = worker.inner_mut().shutdown_handle();
    let (worker_result, observed_failure) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(worker.inner_mut().run(), async {
            let result = eventually(
                || async {
                    let events = handle.fetch_history(Default::default()).into_events().await?;
                    anyhow::ensure!(events.iter().any(|e| matches!(
                        &e.attributes,
                        Some(Attributes::WorkflowTaskFailedEventAttributes(a))
                            if a.cause() == WorkflowTaskFailedCause::BadLocalExecutionAttributes
                                && a.failure.as_ref().is_some_and(|f|
                                f.message.contains("Local Execution cannot be used with Activity priority or fairness"))
                    )));
                    Ok::<_, anyhow::Error>(())
                },
                Duration::from_secs(10),
            )
            .await;
            shutdown();
            result
        })
    })
    .await
    .unwrap();
    worker_result.unwrap();
    observed_failure.unwrap();
    let events = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|e| e.event_type() == EventType::ActivityTaskScheduled)
    );
}

#[workflow]
#[derive(Default)]
struct ActivityCompletionWithStartChain;

#[workflow_methods]
impl ActivityCompletionWithStartChain {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, options: (bool, bool)) -> WorkflowResult<u32> {
        let (force_fallback, poll_first) = options;
        let value = ctx
            .execute_activity(
                Arithmetic::increment,
                0_u32,
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                    .allow_local_execution(true)
                    .build(),
            )
            .await?;
        let ordinary = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5)).build();
        let first = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
            .do_not_eagerly_execute(poll_first)
            .build();
        let value = ctx
            .execute_activity(Arithmetic::increment, value, first)
            .await?;
        let value = ctx
            .execute_activity(Arithmetic::increment, value, ordinary)
            .await?;
        if force_fallback {
            ctx.patched("continuation-fallback");
        }
        Ok(value)
    }
}

#[rstest::rstest]
#[case::both_features(true, false, false, 2)]
#[case::polled_activity(true, false, true, 2)]
#[case::fallback(true, true, false, 1)]
#[case::opt_out(false, false, false, 0)]
#[tokio::test]
#[ignore = "Requires a server with Local Execution and Activity CompletionWithStart enabled"]
async fn local_execution_with_activity_completion_with_start(
    #[case] opt_in: bool,
    #[case] force_fallback: bool,
    #[case] poll_first: bool,
    #[case] expected_continuations: usize,
) {
    let mut starter = CoreWfStarter::new("local_execution_with_activity_completion_with_start");
    starter.sdk_config.activity_completion_with_start = opt_in;
    starter
        .sdk_config
        .register_activities(Arithmetic)
        .register_workflow_with_options::<ActivityCompletionWithStartChain>(
            WorkflowRegistrationOptions::builder()
                .local_execution(LocalExecutionOptions::builder().build())
                .build(),
        )
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            ActivityCompletionWithStartChain::run,
            (force_fallback, poll_first),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), worker.run_until_done())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(handle.get_result(Default::default()).await.unwrap(), 3);
    let saved = handle
        .fetch_history(Default::default())
        .to_json()
        .await
        .unwrap();
    let events = WorkflowHistory::from_json(&saved)
        .unwrap()
        .into_events()
        .await
        .unwrap();
    let completion_indexes: Vec<_> = events
        .iter()
        .filter(|event| event.event_type() == EventType::ActivityTaskCompleted)
        .map(|event| event.activation_index)
        .collect();
    assert_eq!(completion_indexes, [Some(0), None, None]);
    let starts: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.attributes {
            Some(Attributes::WorkflowTaskStartedEventAttributes(a)) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 3);
    assert_eq!(
        starts
            .iter()
            .filter(|a| !a.local_workflow_execution)
            .count(),
        expected_continuations
    );

    let replayer = WorkflowReplayer::new(
        WorkflowReplayerOptions::new()
            .register_workflow::<ActivityCompletionWithStartChain>()
            .unwrap()
            .build(),
    )
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        replayer.replay_workflow(WorkflowHistory::from_json(&saved).unwrap()),
    )
    .await
    .unwrap()
    .unwrap();
}

#[workflow]
#[derive(Default)]
struct LocalExecutionChain;

#[workflow_methods]
impl LocalExecutionChain {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<u32> {
        let activity = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
            .allow_local_execution(true)
            .build();
        let timer = TimerOptions::builder(Duration::from_millis(10))
            .allow_local_execution(true)
            .build();
        let first = ctx
            .execute_activity(Arithmetic::increment, 0_u32, activity.clone())
            .await?;
        if ctx.patched("settle-after-first-activity") {
            ctx.timer(timer.clone()).await;
        }
        let second = ctx
            .execute_activity(Arithmetic::increment, first, activity.clone())
            .await?;
        ctx.timer(timer).await;
        Ok(ctx
            .execute_activity(Arithmetic::increment, second, activity)
            .await?)
    }
}

#[tokio::test]
#[ignore = "Requires a server with history.enableLocalTimersAndActivities enabled"]
async fn local_execution_chain_replays() {
    let mut starter = CoreWfStarter::new("local_execution_chain_replays");
    starter
        .sdk_config
        .register_activities(Arithmetic)
        .register_workflow_with_options::<LocalExecutionChain>(
            WorkflowRegistrationOptions::builder()
                .local_execution(
                    LocalExecutionOptions::builder()
                        .omit_completed_activity_inputs(true)
                        .build(),
                )
                .build(),
        )
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            LocalExecutionChain::run,
            (),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), worker.run_until_done())
        .await
        .expect("local execution chain did not finish")
        .unwrap();
    assert_eq!(handle.get_result(Default::default()).await.unwrap(), 3);

    // Replay from serialized history using a new worker with only the workflow registered.
    let saved_history = handle
        .fetch_history(Default::default())
        .to_json()
        .await
        .unwrap();
    let events = WorkflowHistory::from_json(&saved_history)
        .unwrap()
        .into_events()
        .await
        .unwrap();
    let completions: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskCompletedEventAttributes(completed)) => Some(completed),
            _ => None,
        })
        .collect();
    assert_eq!(
        completions.len(),
        1,
        "the whole chain must fit in one Workflow Task"
    );
    let activations = &completions[0]
        .sdk_metadata
        .as_ref()
        .unwrap()
        .local_execution_activations;
    assert_eq!(activations.len(), 5);
    assert!(activations.iter().all(|a| a.workflow_time.is_some()));
    assert_eq!(
        events
            .iter()
            .filter_map(|e| e.activation_index.map(|index| (index, e.event_type())))
            .collect::<Vec<_>>(),
        [
            (0, EventType::ActivityTaskCompleted),
            (1, EventType::TimerFired),
            (2, EventType::ActivityTaskCompleted),
            (3, EventType::TimerFired),
            (4, EventType::ActivityTaskCompleted)
        ],
    );
    let patch = events
        .iter()
        .position(|e| e.event_type() == EventType::MarkerRecorded)
        .unwrap();
    assert_eq!(
        events[patch - 1].event_type(),
        EventType::ActivityTaskCompleted
    );
    let first_timer = events
        .iter()
        .position(|e| e.event_type() == EventType::TimerStarted)
        .unwrap();
    assert!(patch < first_timer);
    let activity_schedules: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(a)) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(activity_schedules.len(), 3);
    assert!(activity_schedules.iter().all(|a| a.input.is_none()));

    let replayer = WorkflowReplayer::new(
        WorkflowReplayerOptions::new()
            .register_workflow::<LocalExecutionChain>()
            .unwrap()
            .build(),
    )
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        replayer.replay_workflow(WorkflowHistory::from_json(&saved_history).unwrap()),
    )
    .await
    .expect("local execution chain replay did not finish")
    .unwrap();
}

#[workflow]
#[derive(Default)]
struct MixedLocalExecution;

#[workflow_methods]
impl MixedLocalExecution {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<(u32, u32, u32)> {
        let regular_options = |id: &str| {
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                .activity_id(id)
                .allow_local_execution(true)
                .build()
        };
        let first = ctx
            .execute_activity(Arithmetic::increment, 10_u32, regular_options("regular-a"))
            .await?;
        let local = ctx
            .execute_local_activity(
                Arithmetic::increment,
                20_u32,
                LocalActivityOptions::builder()
                    .activity_id("local".to_owned())
                    .start_to_close_timeout(Duration::from_secs(5))
                    .build(),
            )
            .await?;
        let last = ctx
            .execute_activity(Arithmetic::increment, 30_u32, regular_options("regular-b"))
            .await?;
        Ok((first, local, last))
    }
}

#[tokio::test]
#[ignore = "Requires a server with history.enableLocalTimersAndActivities enabled"]
async fn local_execution_with_local_activity_replays() {
    let mut starter = CoreWfStarter::new("local_execution_with_local_activity_replays");
    starter
        .sdk_config
        .register_activities(Arithmetic)
        .register_workflow_with_options::<MixedLocalExecution>(
            WorkflowRegistrationOptions::builder()
                .local_execution(LocalExecutionOptions::builder().build())
                .build(),
        )
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            MixedLocalExecution::run,
            (),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), worker.run_until_done())
        .await
        .expect("mixed local execution workflow did not finish")
        .unwrap();
    assert_eq!(
        handle.get_result(Default::default()).await.unwrap(),
        (11, 21, 31)
    );

    let saved_history = handle
        .fetch_history(Default::default())
        .to_json()
        .await
        .unwrap();
    let events = WorkflowHistory::from_json(&saved_history)
        .unwrap()
        .into_events()
        .await
        .unwrap();
    let mut scheduled = Vec::new();
    let mut started = Vec::new();
    let mut completed = Vec::new();
    let mut local_activity_markers = Vec::new();
    let mut local_execution_results = Vec::new();
    let mut latest_completed_task = None;
    for event in &events {
        if event.activation_index.is_some() {
            local_execution_results.push((event.event_id, latest_completed_task.unwrap()));
        }
        match &event.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) => {
                scheduled.push((event.event_id, attrs.activity_id.as_str()));
            }
            Some(Attributes::ActivityTaskStartedEventAttributes(attrs)) => {
                started.push((event.event_id, attrs.scheduled_event_id));
            }
            Some(Attributes::ActivityTaskCompletedEventAttributes(attrs)) => {
                completed.push((event.event_id, attrs));
            }
            Some(Attributes::MarkerRecordedEventAttributes(attrs))
                if attrs.marker_name == LOCAL_ACTIVITY_MARKER_NAME =>
            {
                local_activity_markers.push((event.event_id, attrs));
            }
            Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => {
                latest_completed_task = Some(event.event_id);
            }
            _ => {}
        }
    }

    let [(schedule_a, "regular-a"), (schedule_b, "regular-b")] = scheduled.as_slice() else {
        panic!("expected only A and B to be regularly scheduled, got {scheduled:?}");
    };
    let [(start_a, scheduled_a), (start_b, scheduled_b)] = started.as_slice() else {
        panic!("expected two regular Activity starts, got {started:?}");
    };
    assert_eq!((scheduled_a, scheduled_b), (schedule_a, schedule_b));
    let [(completed_a, result_a), (completed_b, result_b)] = completed.as_slice() else {
        panic!("expected two regular Activity completions, got {completed:?}");
    };
    for (result, schedule, start, expected) in [
        (result_a, *schedule_a, *start_a, 11),
        (result_b, *schedule_b, *start_b, 31),
    ] {
        assert_eq!(result.scheduled_event_id, schedule);
        assert_eq!(result.started_event_id, start);
        let [payload] = result.result.as_ref().unwrap().payloads.as_slice() else {
            panic!("expected a single payload for Activity scheduled at {schedule}");
        };
        assert_eq!(u32::from_json_payload(payload).unwrap(), expected);
    }

    let [(marker_id, marker)] = local_activity_markers.as_slice() else {
        panic!("expected one Local Activity marker, got {local_activity_markers:?}");
    };
    let (data, result) = extract_local_activity_marker_details(&mut marker.details.clone());
    assert_eq!(data.unwrap().activity_id, "local");
    assert!(marker.failure.is_none());
    assert_eq!(u32::from_json_payload(&result.unwrap()).unwrap(), 21);
    assert!(completed_a < marker_id && marker_id < schedule_b);
    let local_execution_task = |event_id| {
        local_execution_results
            .iter()
            .find_map(|&(result_id, task_id)| (result_id == event_id).then_some(task_id))
    };
    let task_a =
        local_execution_task(*completed_a).expect("A must complete through Local Execution");
    let task_b =
        local_execution_task(*completed_b).expect("B must complete through Local Execution");
    assert_eq!(
        task_a, task_b,
        "a Local Activity must not force a checkpoint"
    );
    assert!(
        local_execution_task(*marker_id).is_none(),
        "the Local Activity marker must not be a Local Execution result"
    );

    let replayer = WorkflowReplayer::new(
        WorkflowReplayerOptions::new()
            .register_workflow::<MixedLocalExecution>()
            .unwrap()
            .build(),
    )
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        replayer.replay_workflow(WorkflowHistory::from_json(&saved_history).unwrap()),
    )
    .await
    .expect("mixed local execution replay did not finish")
    .unwrap();
}

#[derive(Clone, Default)]
struct GatedActivity {
    started: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<AtomicUsize>,
    fail_first: bool,
}

#[activities]
impl GatedActivity {
    #[activity]
    async fn wait_for_release(
        self: Arc<Self>,
        ctx: ActivityContext,
        value: u32,
    ) -> Result<u32, ActivityError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_first && ctx.info().attempt == 1 {
            return Err(anyhow::anyhow!("retry before handoff").into());
        }
        self.started.notify_one();
        self.release.notified().await;
        Ok(value)
    }
}

#[workflow]
#[derive(Default)]
struct LocalExecutionHandoffWorkflow;

#[workflow_methods]
impl LocalExecutionHandoffWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<u32> {
        let activity = ctx.execute_activity(
            GatedActivity::wait_for_release,
            42_u32,
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(15))
                .allow_local_execution(true)
                .retry_policy(RetryPolicy {
                    initial_interval: Some(Duration::from_millis(10).try_into().unwrap()),
                    maximum_attempts: 2,
                    ..Default::default()
                })
                .build(),
        );
        let timer = ctx.timer(
            TimerOptions::builder(Duration::from_secs(2))
                .allow_local_execution(true)
                .build(),
        );
        let (value, _) = tokio::join!(activity, timer);
        Ok(value?)
    }
}

#[rstest::rstest]
#[case::first_attempt(false, 1)]
#[case::retry(true, 2)]
#[tokio::test]
#[ignore = "Requires a server with history.enableLocalTimersAndActivities enabled"]
async fn local_execution_hands_off_running_activity_and_armed_timer(
    #[case] fail_first: bool,
    #[case] attempt: i32,
) {
    let mut starter =
        CoreWfStarter::new("local_execution_hands_off_running_activity_and_armed_timer");
    let activity = GatedActivity {
        fail_first,
        ..Default::default()
    };
    starter
        .sdk_config
        .register_activities(activity.clone())
        .register_workflow_with_options::<LocalExecutionHandoffWorkflow>(
            WorkflowRegistrationOptions::builder()
                .local_execution(
                    LocalExecutionOptions::builder()
                        .max_local_execution_time(Duration::from_secs(1))
                        .omit_completed_activity_inputs(true)
                        .build(),
                )
                .build(),
        )
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            LocalExecutionHandoffWorkflow::run,
            (),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::try_join!(worker.run_until_done(), async {
            tokio::time::timeout(Duration::from_secs(5), activity.started.notified()).await?;
            // The Activity stays blocked until the server has registered its already-running attempt.
            eventually(
                || async {
                    let desc = handle.describe(Default::default()).await?;
                    anyhow::ensure!(desc.raw_description.pending_activities.iter().any(|p| {
                        p.state == PendingActivityState::Started as i32 && p.attempt == attempt
                    }));
                    Ok::<_, anyhow::Error>(())
                },
                Duration::from_secs(5),
            )
            .await?;
            activity.release.notify_one();
            Ok::<_, anyhow::Error>(())
        })
    })
    .await
    .expect("local execution handoff did not finish")
    .unwrap();
    assert_eq!(handle.get_result(Default::default()).await.unwrap(), 42);
    assert_eq!(activity.calls.load(Ordering::Relaxed), attempt as usize);
    let history = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let checkpoint = history
        .iter()
        .find(|e| e.event_type() == EventType::WorkflowTaskCompleted)
        .unwrap();
    let started_activity = history
        .iter()
        .find(|e| e.event_type() == EventType::ActivityTaskStarted)
        .unwrap();
    assert_matches!(
        &started_activity.attributes,
        Some(Attributes::ActivityTaskStartedEventAttributes(a)) if a.attempt == attempt
    );
    let (started_timer, timer_attrs) = history
        .iter()
        .find_map(|e| match &e.attributes {
            Some(Attributes::TimerStartedEventAttributes(a)) => Some((e, a)),
            _ => None,
        })
        .unwrap();
    let checkpoint_time = SystemTime::try_from(checkpoint.event_time.unwrap()).unwrap();
    for started in [started_activity, started_timer] {
        assert!(SystemTime::try_from(started.event_time.unwrap()).unwrap() < checkpoint_time);
    }
    assert_eq!(
        timer_attrs.workflow_task_completed_event_id,
        checkpoint.event_id
    );
    let fired_timer = history
        .iter()
        .find(|e| {
            matches!(&e.attributes, Some(Attributes::TimerFiredEventAttributes(a))
                if a.started_event_id == started_timer.event_id)
        })
        .expect("the handed-off timer must fire");
    assert_eq!(
        fired_timer.activation_index, None,
        "the handed-off timer must not fire in the checkpoint that armed it"
    );
    assert!(history.iter().any(|e| matches!(
        &e.attributes, Some(Attributes::ActivityTaskScheduledEventAttributes(a)) if a.input.is_some()
    )));
}

#[workflow]
#[derive(Default)]
struct LocalExecutionBufferingWorkflow;

#[workflow_methods]
impl LocalExecutionBufferingWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<u32> {
        let result = ctx
            .execute_activity(
                Arithmetic::increment,
                0_u32,
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
                    .allow_local_execution(true)
                    .build(),
            )
            .await?;
        ctx.upsert_memo([("incremented", Some(MemoValue::new(result)))])?;
        ctx.timer(
            TimerOptions::builder(Duration::from_millis(10))
                .allow_local_execution(true)
                .build(),
        )
        .await;
        Ok(result)
    }
}

#[tokio::test]
#[ignore = "Requires a server with history.enableLocalTimersAndActivities enabled"]
async fn local_execution_buffering_policy_controls_timer_checkpoint() {
    // At timer start the estimate is five: Activity schedule + start and completion + memo + timer start.
    for (case, options, fires_locally) in [
        ("default", LocalExecutionOptions::builder().build(), true),
        (
            "disable_buffering",
            LocalExecutionOptions::builder()
                .disable_command_buffering(true)
                .build(),
            false,
        ),
        (
            "at_event_threshold",
            LocalExecutionOptions::builder()
                .max_buffered_events(5)
                .build(),
            false,
        ),
        (
            "below_event_threshold",
            LocalExecutionOptions::builder()
                .max_buffered_events(6)
                .build(),
            true,
        ),
    ] {
        let mut starter = CoreWfStarter::new(&format!("local_execution_buffering_{case}"));
        starter
            .sdk_config
            .register_activities(Arithmetic)
            .register_workflow_with_options::<LocalExecutionBufferingWorkflow>(
                WorkflowRegistrationOptions::builder()
                    .local_execution(options)
                    .build(),
            )
            .unwrap();
        let mut worker = starter.worker().await;
        let handle = worker
            .submit_workflow(
                LocalExecutionBufferingWorkflow::run,
                (),
                starter.workflow_options.clone(),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), worker.run_until_done())
            .await
            .unwrap_or_else(|_| panic!("{case}: buffering workflow did not finish"))
            .unwrap();
        assert_eq!(
            handle.get_result(Default::default()).await.unwrap(),
            1,
            "{case}"
        );

        let history = handle
            .fetch_history(Default::default())
            .into_events()
            .await
            .unwrap();
        let mut checkpoint = None;
        let mut activity_result_id = None;
        let mut memo_task_id = None;
        let mut timer_start = None;
        let mut timer_fire = None;
        let mut completion_task_id = None;
        for event in &history {
            match &event.attributes {
                Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => {
                    checkpoint.get_or_insert(event.event_id);
                }
                Some(Attributes::ActivityTaskCompletedEventAttributes(_)) => {
                    activity_result_id = Some(event.event_id);
                }
                Some(Attributes::WorkflowPropertiesModifiedEventAttributes(a)) => {
                    memo_task_id = Some(a.workflow_task_completed_event_id);
                }
                Some(Attributes::TimerStartedEventAttributes(a)) => {
                    timer_start = Some((event.event_id, a.workflow_task_completed_event_id));
                }
                Some(Attributes::TimerFiredEventAttributes(a)) => {
                    timer_fire = Some((event.event_id, a.started_event_id));
                }
                Some(Attributes::WorkflowExecutionCompletedEventAttributes(a)) => {
                    completion_task_id = Some(a.workflow_task_completed_event_id);
                }
                _ => {}
            }
        }
        let checkpoint_id = checkpoint.unwrap();
        let (timer_id, timer_task_id) = timer_start.unwrap();
        let (fired_id, fired_start_id) = timer_fire.unwrap();
        let completed_by = completion_task_id.unwrap();
        assert_eq!(memo_task_id, Some(checkpoint_id), "{case}: memo checkpoint");
        assert_eq!(timer_task_id, checkpoint_id, "{case}: timer checkpoint");
        assert_eq!(
            fired_start_id, timer_id,
            "{case}: timer fire must link to its start"
        );
        let mut expected_local_outcomes = vec![activity_result_id.unwrap()];
        if fires_locally {
            expected_local_outcomes.push(fired_id);
            assert_eq!(
                completed_by, checkpoint_id,
                "{case}: workflow should complete locally"
            );
        } else {
            assert!(
                checkpoint_id < fired_id && fired_id < completed_by,
                "{case}: a later Workflow Task should receive the timer fire and complete the workflow"
            );
        }
        assert_eq!(
            history
                .iter()
                .filter(|e| e.event_id > checkpoint_id)
                .take_while(|e| e.event_type() != EventType::WorkflowTaskCompleted)
                .filter(|e| e.activation_index.is_some())
                .map(|e| e.event_id)
                .collect::<Vec<_>>(),
            expected_local_outcomes,
            "{case}: local outcomes in the first checkpoint"
        );
    }
}

const FIRST_ATTEMPT_FAILURE: &str = "retry after first attempt ran through Local Execution";

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
enum LocalExecutionFailure {
    Application,
    PersistentApplication,
    OversizedResult,
    OversizedHeartbeat,
    StartToClose,
}

#[derive(Default)]
struct RetryingActivity {
    calls: Arc<Mutex<Vec<(u32, SystemTime)>>>,
}

#[activities]
impl RetryingActivity {
    #[activity]
    async fn succeed_on_retry(
        self: Arc<Self>,
        ctx: ActivityContext,
        failure: LocalExecutionFailure,
    ) -> Result<String, ActivityError> {
        let info = ctx.info();
        self.calls
            .lock()
            .push((info.attempt, info.started_time.unwrap()));
        if info.attempt == 1 || matches!(failure, LocalExecutionFailure::PersistentApplication) {
            match failure {
                LocalExecutionFailure::Application
                | LocalExecutionFailure::PersistentApplication => {
                    return Err(anyhow::anyhow!(FIRST_ATTEMPT_FAILURE).into());
                }
                LocalExecutionFailure::OversizedResult => return Ok("x".repeat(3 * 1024 * 1024)),
                LocalExecutionFailure::OversizedHeartbeat => {
                    ctx.record_heartbeat("x".repeat(3 * 1024 * 1024)).await?;
                    ctx.cancelled().await;
                }
                LocalExecutionFailure::StartToClose => ctx.cancelled().await,
            }
        }
        Ok(info.attempt.to_string())
    }
}

#[workflow]
#[derive(Default)]
struct LocalExecutionRetryWorkflow;

#[workflow_methods]
impl LocalExecutionRetryWorkflow {
    #[run]
    async fn run(
        ctx: &mut WorkflowContext<Self>,
        (failure, retry_delay_ms, maximum_attempts): (LocalExecutionFailure, u64, i32),
    ) -> WorkflowResult<String> {
        let attempt_timeout = if matches!(failure, LocalExecutionFailure::StartToClose) {
            Duration::from_millis(100)
        } else {
            Duration::from_secs(5)
        };
        Ok(ctx
            .execute_activity(
                RetryingActivity::succeed_on_retry,
                failure,
                ActivityOptions::with_start_to_close_timeout(attempt_timeout)
                    .allow_local_execution(true)
                    .retry_policy(RetryPolicy {
                        initial_interval: Some(
                            Duration::from_millis(retry_delay_ms).try_into().unwrap(),
                        ),
                        maximum_attempts,
                        ..Default::default()
                    })
                    .build(),
            )
            .await?)
    }
}

#[rstest::rstest]
#[case::exhausted_attempts(
    LocalExecutionFailure::PersistentApplication,
    2,
    EventType::ActivityTaskFailed
)]
#[case::timed_out(
    LocalExecutionFailure::StartToClose,
    1,
    EventType::ActivityTaskTimedOut
)]
#[tokio::test]
#[ignore = "Requires a server with history.enableLocalWorkflowExecution enabled"]
async fn local_execution_reports_terminal_outcome_and_replays(
    #[case] failure: LocalExecutionFailure,
    #[case] maximum_attempts: i32,
    #[case] event_type: EventType,
) {
    let mut starter = CoreWfStarter::new("local_execution_reports_terminal_outcome_and_replays");
    starter
        .sdk_config
        .register_activities(RetryingActivity::default())
        .register_workflow_with_options::<LocalExecutionRetryWorkflow>(
            WorkflowRegistrationOptions::builder()
                .local_execution(LocalExecutionOptions::builder().build())
                .build(),
        )
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            LocalExecutionRetryWorkflow::run,
            (failure, 100, maximum_attempts),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), worker.run_until_done())
        .await
        .unwrap()
        .unwrap();
    assert!(handle.get_result(Default::default()).await.is_err());

    let history = handle
        .fetch_history(Default::default())
        .to_json()
        .await
        .unwrap();
    let events = WorkflowHistory::from_json(&history)
        .unwrap()
        .into_events()
        .await
        .unwrap();
    let outcome = events
        .iter()
        .find(|event| event.event_type() == event_type)
        .unwrap();
    assert_eq!(outcome.activation_index, Some(0));
    let (activity_failure, expected_source) = match &outcome.attributes {
        Some(Attributes::ActivityTaskTimedOutEventAttributes(a)) => (&a.failure, "SDK"),
        Some(Attributes::ActivityTaskFailedEventAttributes(a)) => (&a.failure, ""),
        _ => panic!("expected a terminal Activity failure"),
    };
    assert_eq!(activity_failure.as_ref().unwrap().source, expected_source);
    let workflow_failure = events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(Attributes::WorkflowExecutionFailedEventAttributes(a)) => a.failure.as_ref(),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        workflow_failure.cause.as_ref().unwrap().source,
        expected_source,
    );
    assert!(events.iter().any(|event| matches!(
        &event.attributes,
        Some(Attributes::ActivityTaskStartedEventAttributes(a)) if a.attempt == maximum_attempts
    )));
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type() == EventType::WorkflowTaskCompleted)
            .count(),
        1
    );
    let replayer = WorkflowReplayer::new(
        WorkflowReplayerOptions::new()
            .register_workflow::<LocalExecutionRetryWorkflow>()
            .unwrap()
            .build(),
    )
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        replayer.replay_workflow(WorkflowHistory::from_json(&history).unwrap()),
    )
    .await
    .unwrap()
    .unwrap();
}

#[rstest::rstest]
#[case::application(LocalExecutionFailure::Application, 100, true)]
#[case::oversized_result(LocalExecutionFailure::OversizedResult, 100, true)]
#[case::oversized_heartbeat(LocalExecutionFailure::OversizedHeartbeat, 100, true)]
#[case::start_to_close_timeout(LocalExecutionFailure::StartToClose, 100, true)]
#[case::checkpoint_during_backoff(LocalExecutionFailure::Application, 1500, false)]
#[tokio::test]
#[ignore = "Requires a server with history.enableLocalTimersAndActivities enabled"]
async fn local_execution_retries_after_first_attempt_fails(
    #[case] failure: LocalExecutionFailure,
    #[case] retry_delay_ms: u64,
    #[case] retry_locally: bool,
) {
    let mut starter = CoreWfStarter::new("local_execution_retries_after_first_attempt_fails");
    let activity = RetryingActivity::default();
    let calls = activity.calls.clone();
    starter
        .sdk_config
        .register_activities(activity)
        .register_workflow_with_options::<LocalExecutionRetryWorkflow>(
            WorkflowRegistrationOptions::builder()
                .local_execution(
                    LocalExecutionOptions::builder()
                        .max_local_execution_time(Duration::from_secs(1))
                        .build(),
                )
                .build(),
        )
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            LocalExecutionRetryWorkflow::run,
            (failure, retry_delay_ms, 2),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), worker.run_until_done())
        .await
        .expect("workflow did not finish after retry")
        .unwrap();
    assert_eq!(handle.get_result(Default::default()).await.unwrap(), "2");

    let history = handle
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let mut schedules = Vec::new();
    let mut completions = Vec::new();
    for event in &history {
        match &event.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(attrs)) => {
                schedules.push((event.event_id, attrs.workflow_task_completed_event_id));
            }
            Some(Attributes::ActivityTaskCompletedEventAttributes(attrs)) => {
                completions.push((event, attrs));
            }
            _ => {}
        }
    }
    let [(scheduled_id, checkpoint_id)] = schedules.as_slice() else {
        panic!("expected one Activity schedule, got {schedules:?}");
    };
    let checkpoint = history
        .iter()
        .find(|e| e.event_id == *checkpoint_id)
        .unwrap();
    assert_eq!(checkpoint.event_type(), EventType::WorkflowTaskCompleted);

    // The first start can be transient, so use the start time the Activity itself observed.
    let calls = calls.lock();
    let [(1, first_start), (2, retry_start)] = calls.as_slice() else {
        panic!("expected Activity calls for attempts [1, 2], got {calls:?}");
    };
    let checkpoint_time = SystemTime::try_from(checkpoint.event_time.unwrap()).unwrap();
    assert!(
        *first_start < checkpoint_time,
        "attempt 1 must start before its scheduling Workflow Task completes"
    );
    assert_eq!(*retry_start < checkpoint_time, retry_locally);
    let [(event, completed)] = completions.as_slice() else {
        panic!("expected one successful Activity completion, got {completions:?}");
    };
    assert_eq!(event.activation_index, retry_locally.then_some(0));
    assert_eq!(completed.scheduled_event_id, *scheduled_id);
    let started = history
        .iter()
        .find(|e| e.event_id == completed.started_event_id)
        .unwrap();
    let Some(Attributes::ActivityTaskStartedEventAttributes(started)) = &started.attributes else {
        panic!("Activity completion does not reference a start");
    };
    assert_eq!(started.scheduled_event_id, *scheduled_id);
    assert_eq!(started.attempt, 2);
    let last_failure = started.last_failure.as_ref().unwrap();
    match failure {
        LocalExecutionFailure::Application | LocalExecutionFailure::PersistentApplication => {
            assert_eq!(last_failure.message, FIRST_ATTEMPT_FAILURE);
        }
        LocalExecutionFailure::StartToClose => assert_matches!(
            &last_failure.failure_info,
            Some(FailureInfo::TimeoutFailureInfo(info))
                if info.timeout_type() == temporalio_common::protos::temporal::api::enums::v1::TimeoutType::StartToClose
        ),
        LocalExecutionFailure::OversizedResult | LocalExecutionFailure::OversizedHeartbeat => {
            assert_eq!(last_failure.source, "SDK");
            assert!(matches!(
                last_failure.failure_info.as_ref(),
                Some(FailureInfo::ApplicationFailureInfo(info)) if info.r#type == "PayloadsTooLarge"
            ))
        }
    }
}

#[derive(Default)]
struct CancellableActivities {
    started: Notify,
    calls: Arc<AtomicUsize>,
}

#[activities]
impl CancellableActivities {
    #[activity]
    async fn wait_for_cancellation(
        self: Arc<Self>,
        ctx: ActivityContext,
    ) -> Result<(), ActivityError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.started.notify_one();
        ctx.cancelled().await;
        Err(ActivityError::cancelled())
    }

    #[activity]
    async fn wait_for_first_start(
        self: Arc<Self>,
        _: ActivityContext,
    ) -> Result<(), ActivityError> {
        tokio::time::timeout(Duration::from_secs(5), self.started.notified())
            .await
            .map_err(|_| anyhow::anyhow!("Activity did not start before the cancellation gate"))?;
        Ok(())
    }
}

#[workflow]
#[derive(Default)]
struct LocalExecutionCancellationWorkflow;

#[workflow_methods]
impl LocalExecutionCancellationWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let options = |id: &str| {
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
                .activity_id(id)
                .allow_local_execution(true)
                .retry_policy(RetryPolicy {
                    maximum_attempts: 1,
                    ..Default::default()
                })
                .cancellation_type(ActivityCancellationType::WaitCancellationCompleted)
                .build()
        };
        let running = ctx.execute_activity(
            CancellableActivities::wait_for_cancellation,
            (),
            options("running"),
        );
        // Resume from a local result so the request is made before the schedule is sent to server.
        ctx.execute_activity(
            CancellableActivities::wait_for_first_start,
            (),
            options("start-gate"),
        )
        .await?;
        running.cancel();
        assert!(matches!(
            running.await,
            Err(ActivityExecutionError::Cancelled(_))
        ));
        Ok(())
    }
}

#[tokio::test]
#[ignore = "Requires a server with history.enableLocalTimersAndActivities enabled"]
async fn local_execution_cancels_running_activity_in_same_task() {
    let mut starter = CoreWfStarter::new("local_execution_cancels_running_activity_in_same_task");
    let activities = CancellableActivities::default();
    let calls = activities.calls.clone();
    starter
        .sdk_config
        .register_activities(activities)
        .register_workflow_with_options::<LocalExecutionCancellationWorkflow>(
            WorkflowRegistrationOptions::builder()
                .local_execution(LocalExecutionOptions::builder().build())
                .build(),
        )
        .unwrap();
    let mut worker = starter.worker().await;
    let handle = worker
        .submit_workflow(
            LocalExecutionCancellationWorkflow::run,
            (),
            starter.workflow_options.clone(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), worker.run_until_done())
        .await
        .expect("workflow did not finish after cancellation")
        .unwrap();
    handle.get_result(Default::default()).await.unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let saved_history = handle
        .fetch_history(Default::default())
        .to_json()
        .await
        .unwrap();
    let events = WorkflowHistory::from_json(&saved_history)
        .unwrap()
        .into_events()
        .await
        .unwrap();
    let schedules: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.attributes {
            Some(Attributes::ActivityTaskScheduledEventAttributes(a))
                if a.activity_id == "running" =>
            {
                Some((e.event_id, a.workflow_task_completed_event_id))
            }
            _ => None,
        })
        .collect();
    let [(scheduled_id, checkpoint_id)] = schedules.as_slice() else {
        panic!("expected one schedule for the canceled Activity, got {schedules:?}");
    };
    let mut starts = Vec::new();
    let mut requests = Vec::new();
    let mut cancellations = Vec::new();
    for event in &events {
        match &event.attributes {
            Some(Attributes::ActivityTaskStartedEventAttributes(a))
                if a.scheduled_event_id == *scheduled_id =>
            {
                starts.push(event);
            }
            Some(Attributes::ActivityTaskCancelRequestedEventAttributes(a))
                if a.scheduled_event_id == *scheduled_id =>
            {
                requests.push((event.event_id, a.workflow_task_completed_event_id));
            }
            Some(Attributes::ActivityTaskCanceledEventAttributes(a))
                if a.scheduled_event_id == *scheduled_id =>
            {
                cancellations.push(a);
            }
            Some(Attributes::ActivityTaskCompletedEventAttributes(a))
                if a.scheduled_event_id == *scheduled_id =>
            {
                panic!("canceled Activity completed successfully");
            }
            _ => {}
        }
    }
    let [started] = starts.as_slice() else {
        panic!("expected one start for the canceled Activity, got {starts:?}");
    };
    let [(request_id, request_checkpoint_id)] = requests.as_slice() else {
        panic!("expected one cancellation request, got {requests:?}");
    };
    assert_eq!(
        request_checkpoint_id, checkpoint_id,
        "the schedule and cancellation request must come from the same Workflow Task"
    );
    let checkpoint = events
        .iter()
        .find(|e| e.event_id == *checkpoint_id)
        .unwrap();
    assert!(
        SystemTime::try_from(started.event_time.unwrap()).unwrap()
            < SystemTime::try_from(checkpoint.event_time.unwrap()).unwrap(),
        "the canceled Activity must have already started before the checkpoint"
    );
    let [canceled] = cancellations.as_slice() else {
        panic!("expected one Activity cancellation, got {cancellations:?}");
    };
    assert_eq!(canceled.started_event_id, started.event_id);
    assert_eq!(canceled.latest_cancel_requested_event_id, *request_id);

    let replayer = WorkflowReplayer::new(
        WorkflowReplayerOptions::new()
            .register_workflow::<LocalExecutionCancellationWorkflow>()
            .unwrap()
            .build(),
    )
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        replayer.replay_workflow(WorkflowHistory::from_json(&saved_history).unwrap()),
    )
    .await
    .expect("workflow replay did not finish")
    .unwrap();
}
