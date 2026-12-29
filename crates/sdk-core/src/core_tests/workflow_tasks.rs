use crate::{
    PollError, PollWorkflowOptions, Worker, WorkflowErrorType, advance_fut,
    internal_flags::CoreInternalFlags,
    job_assert,
    replay::{TestHistoryBuilder, canned_histories, default_act_sched, default_wes_attribs},
    test_help::{
        CounterRecordingMeter, FakeWfResponses, MockPollCfg, MocksHolder, ResponseType, WorkerExt,
        WorkerTestHelpers,
        WorkflowCachingPolicy::{self, AfterEveryReply, NonSticky},
        build_fake_worker, build_mock_pollers, build_multihist_mock_sg, fanout_tasks,
        gen_assert_and_fail, gen_assert_and_reply, hist_to_poll_resp, mock_worker, poll_and_reply,
        poll_and_reply_clears_outstanding_evicts, schedule_local_activity_cmd, single_hist_mock_sg,
        start_timer_cmd, test_worker_cfg,
    },
    worker::{
        PollerBehavior, SlotMarkUsedContext, SlotReleaseContext, SlotReservationContext,
        SlotSupplier, SlotSupplierPermit, TunerBuilder, WorkerVersioningStrategy, WorkflowSlotKind,
        client::mocks::{MockManualWorkerClient, mock_manual_worker_client, mock_worker_client},
    },
};
use futures_util::{FutureExt, StreamExt, stream};
use mockall::TimesRange;
use parking_lot::Mutex;
use rstest::{fixture, rstest};
use siphasher::sip::SipHasher13;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    hash::{Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        mpsc::sync_channel,
    },
    time::Duration,
};
use temporalio_client::MESSAGE_TOO_LARGE_KEY;
use temporalio_common::{
    payload_limits::{LimitClass, LimitSeverity, PayloadLimitViolation},
    protos::{
        coresdk::{
            ActivityTaskCompletion,
            activity_result::{
                self as ar, ActivityExecutionResult, ActivityResolution, activity_resolution,
            },
            activity_task::{ActivityCancelReason, Cancel, activity_task},
            common::{VersioningIntent, extract_local_activity_marker_details},
            workflow_activation::{
                FireTimer, InitializeWorkflow, ResolveActivity, UpdateRandomSeed,
                WorkflowActivation, WorkflowActivationJob, remove_from_cache::EvictionReason,
                workflow_activation_job,
            },
            workflow_commands::{
                ActivityCancellationType, CancelTimer, CompleteWorkflowExecution,
                ContinueAsNewWorkflowExecution, FailWorkflowExecution, RequestCancelActivity,
                RequestCancelLocalActivity, ScheduleActivity, ScheduleLocalActivity,
                SetPatchMarker, StartChildWorkflowExecution, UpdateResponse,
                update_response::Response, workflow_command,
            },
            workflow_completion::{self, WorkflowActivationCompletion},
        },
        temporal::api::{
            command::v1::command::Attributes,
            common::v1::{Payload, RetryPolicy},
            enums::v1::{
                CommandType, EventType, RetryState, VersioningBehavior as ProtoVersioningBehavior,
                WorkflowTaskFailedCause,
            },
            failure::v1::Failure,
            history::v1::{
                ActivityTaskFailedEventAttributes, ActivityTaskTimedOutEventAttributes, History,
                TimerFiredEventAttributes, WorkflowPropertiesModifiedExternallyEventAttributes,
                history_event,
            },
            workflowservice::v1::{
                GetWorkflowExecutionHistoryResponse, PollWorkflowTaskQueueResponse,
                RespondWorkflowTaskCompletedResponse,
            },
        },
    },
    worker::{VersioningBehavior, WorkerDeploymentOptions, WorkerTaskTypes},
};
use tokio::{
    join,
    sync::{Barrier, Notify, Semaphore, mpsc::unbounded_channel, oneshot},
    time,
};

#[fixture(hist_batches = &[])]
fn single_timer_setup(hist_batches: &'static [usize]) -> Worker {
    let wfid = "fake_wf_id";

    let t = canned_histories::single_timer("1");
    build_fake_worker(wfid, t, hist_batches)
}

#[fixture(hist_batches = &[])]
fn single_activity_setup(hist_batches: &'static [usize]) -> Worker {
    let wfid = "fake_wf_id";

    let t = canned_histories::single_activity("fake_activity");
    build_fake_worker(wfid, t, hist_batches)
}

#[fixture(hist_batches = &[])]
fn single_activity_failure_setup(hist_batches: &'static [usize]) -> Worker {
    let wfid = "fake_wf_id";

    let t = canned_histories::single_failed_activity("fake_activity");
    build_fake_worker(wfid, t, hist_batches)
}

#[rstest]
#[case::incremental(single_timer_setup(&[1, 2]), NonSticky)]
#[case::replay(single_timer_setup(&[2]), NonSticky)]
#[case::incremental_evict(single_timer_setup(&[1, 2]), AfterEveryReply)]
#[case::replay_evict(single_timer_setup(&[2]), AfterEveryReply)]
#[tokio::test]
async fn single_timer(#[case] worker: Worker, #[case] evict: WorkflowCachingPolicy) {
    poll_and_reply(
        &worker,
        evict,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![start_timer_cmd(1, Duration::from_secs(1))],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::FireTimer(_)),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[rstest(worker,
    case::incremental(single_activity_setup(&[1, 2])),
    case::incremental_activity_failure(single_activity_failure_setup(&[1, 2])),
    case::replay(single_activity_setup(&[2])),
    case::replay_activity_failure(single_activity_failure_setup(&[2]))
)]
#[tokio::test]
async fn single_activity_completion(worker: Worker) {
    poll_and_reply(
        &worker,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    ScheduleActivity {
                        activity_id: "fake_activity".to_string(),
                        ..default_act_sched()
                    }
                    .into(),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::ResolveActivity(_)),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn parallel_timer_test_across_wf_bridge(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let timer_1_id = 1;
    let timer_2_id = 2;

    let t = canned_histories::parallel_timer(
        timer_1_id.to_string().as_str(),
        timer_2_id.to_string().as_str(),
    );
    let core = build_fake_worker(wfid, t, hist_batches);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    start_timer_cmd(timer_1_id, Duration::from_secs(1)),
                    start_timer_cmd(timer_2_id, Duration::from_secs(1)),
                ],
            ),
            gen_assert_and_reply(
                &|res| {
                    assert_matches!(
                        res.jobs.as_slice(),
                        [
                            WorkflowActivationJob {
                                variant: Some(workflow_activation_job::Variant::FireTimer(
                                    FireTimer { seq: t1_id }
                                )),
                            },
                            WorkflowActivationJob {
                                variant: Some(workflow_activation_job::Variant::FireTimer(
                                    FireTimer { seq: t2_id }
                                )),
                            }
                        ] => {
                            assert_eq!(t1_id, &timer_1_id);
                            assert_eq!(t2_id, &timer_2_id);
                        }
                    );
                },
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn timer_cancel(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let timer_id = 1;
    let cancel_timer_id = 2;

    let t = canned_histories::cancel_timer(
        timer_id.to_string().as_str(),
        cancel_timer_id.to_string().as_str(),
    );
    let core = build_fake_worker(wfid, t, hist_batches);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    start_timer_cmd(cancel_timer_id, Duration::from_secs(1)),
                    start_timer_cmd(timer_id, Duration::from_secs(1)),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::FireTimer(_)),
                vec![
                    CancelTimer {
                        seq: cancel_timer_id,
                    }
                    .into(),
                    CompleteWorkflowExecution { result: None }.into(),
                ],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn scheduled_activity_cancellation_try_cancel(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_seq = 1;
    let activity_id = "fake_activity";
    let signal_id = "signal";

    let t = canned_histories::cancel_scheduled_activity(activity_id, signal_id);
    let core = build_fake_worker(wfid, t, hist_batches);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    ScheduleActivity {
                        seq: activity_seq,
                        activity_id: activity_id.to_string(),
                        cancellation_type: ActivityCancellationType::TryCancel as i32,
                        ..default_act_sched()
                    }
                    .into(),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::SignalWorkflow(_)),
                vec![RequestCancelActivity { seq: activity_seq }.into()],
            ),
            // Activity is getting resolved right away as we are in the TryCancel mode.
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::ResolveActivity(_)),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn scheduled_activity_timeout(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_seq = 1;
    let activity_id = "fake_activity";

    let t = canned_histories::scheduled_activity_timeout(activity_id);
    let core = build_fake_worker(wfid, t, hist_batches);
    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![ScheduleActivity {
                    seq: activity_seq,
                    activity_id: activity_id.to_string(),
                    ..default_act_sched()
                }
                    .into()],
            ),
            // Activity is getting resolved right away as it has been timed out.
            gen_assert_and_reply(
                &|res| {
                    assert_matches!(
                    res.jobs.as_slice(),
                    [
                        WorkflowActivationJob {
                            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                                ResolveActivity {
                                    seq,
                                    result: Some(ActivityResolution {
                                        status: Some(activity_resolution::Status::Failed(ar::Failure {
                                            failure: Some(failure), ..
                                        })),
                                    }), ..
                                }
                            )),
                        }
                    ] => {
                        assert_eq!(failure.message, "Activity task timed out".to_string());
                        assert_eq!(*seq, activity_seq);
                    }
                );
                },
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
        .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn started_activity_timeout(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_seq = 1;

    let t = canned_histories::started_activity_timeout(activity_seq.to_string().as_str());
    let core = build_fake_worker(wfid, t, hist_batches);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![ScheduleActivity {
                    seq: activity_seq,
                    activity_id: activity_seq.to_string(),
                    ..default_act_sched()
                }
                    .into()],
            ),
            // Activity is getting resolved right away as it has been timed out.
            gen_assert_and_reply(
                &|res| {
                    assert_matches!(
                    res.jobs.as_slice(),
                    [
                        WorkflowActivationJob {
                            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                                ResolveActivity {
                                    seq,
                                    result: Some(ActivityResolution {
                                        status: Some(activity_resolution::Status::Failed(ar::Failure {
                                            failure: Some(failure), ..
                                        })),
                                    }), ..
                                }
                            )),
                        }
                    ] => {
                        assert_eq!(failure.message, "Activity task timed out".to_string());
                        assert_eq!(*seq, activity_seq);
                    }
                );
                },
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
        .await;
}

#[rstest(hist_batches, case::incremental(&[1, 3]), case::replay(&[3]))]
#[tokio::test]
async fn cancelled_activity_timeout(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_seq = 0;
    let activity_id = "fake_activity";
    let signal_id = "signal";

    let t = canned_histories::scheduled_cancelled_activity_timeout(activity_id, signal_id);
    let core = build_fake_worker(wfid, t, hist_batches);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    ScheduleActivity {
                        seq: activity_seq,
                        activity_id: activity_id.to_string(),
                        ..default_act_sched()
                    }
                    .into(),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::SignalWorkflow(_)),
                vec![RequestCancelActivity { seq: activity_seq }.into()],
            ),
            // Activity is resolved right away as it has timed out.
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {
                        result: Some(ActivityResolution {
                            status: Some(activity_resolution::Status::Cancelled(..)),
                        }),
                        ..
                    }
                )),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn scheduled_activity_cancellation_abandon(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_id = 1;
    let signal_id = "signal";

    let t = canned_histories::cancel_scheduled_activity_abandon(
        activity_id.to_string().as_str(),
        signal_id,
    );
    let core = build_fake_worker(wfid, t, hist_batches);

    verify_activity_cancellation(&core, activity_id, ActivityCancellationType::Abandon).await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn started_activity_cancellation_abandon(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_id = 1;
    let signal_id = "signal";

    let t = canned_histories::cancel_started_activity_abandon(
        activity_id.to_string().as_str(),
        signal_id,
    );
    let core = build_fake_worker(wfid, t, hist_batches);

    verify_activity_cancellation(&core, activity_id, ActivityCancellationType::Abandon).await;
}

#[derive(Clone, Copy)]
enum LateActivityEvent {
    Started,
    Completed,
    Failed,
    TimedOut,
}

// The server keeps running an abandoned activity, so whatever eventually happens to it still lands
// in history after the workflow was told the activity was cancelled.
#[rstest]
#[case::scheduled_then_completed(false, &[LateActivityEvent::Started, LateActivityEvent::Completed])]
#[case::scheduled_then_failed(false, &[LateActivityEvent::Started, LateActivityEvent::Failed])]
#[case::scheduled_then_timed_out(false, &[LateActivityEvent::Started, LateActivityEvent::TimedOut])]
#[case::scheduled_then_timed_out_unstarted(false, &[LateActivityEvent::TimedOut])]
#[case::started_then_completed(true, &[LateActivityEvent::Completed])]
#[case::started_then_failed(true, &[LateActivityEvent::Failed])]
#[case::started_then_timed_out(true, &[LateActivityEvent::TimedOut])]
#[tokio::test]
async fn abandoned_activity_ignores_late_events(
    #[case] started_before_abandon: bool,
    #[case] late_events: &[LateActivityEvent],
    #[values(false, true)] replay: bool,
) {
    let activity_seq = 1;
    let timer_seq = 1;

    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    let scheduled_event_id = t.add_activity_task_scheduled(activity_seq.to_string());
    let mut started_event_id = if started_before_abandon {
        t.add_activity_task_started(scheduled_event_id)
    } else {
        0
    };
    t.add_we_signaled("abandon", vec![]);
    t.add_full_wf_task();
    let timer_started_event_id = t.add_timer_started(timer_seq.to_string());
    for event in late_events {
        match event {
            LateActivityEvent::Started => {
                started_event_id = t.add_activity_task_started(scheduled_event_id);
            }
            LateActivityEvent::Completed => {
                t.add_activity_task_completed(
                    scheduled_event_id,
                    started_event_id,
                    Default::default(),
                );
            }
            LateActivityEvent::Failed => {
                t.add(ActivityTaskFailedEventAttributes {
                    scheduled_event_id,
                    started_event_id,
                    failure: Some(Failure {
                        message: "failed after being abandoned".to_string(),
                        ..Default::default()
                    }),
                    retry_state: RetryState::MaximumAttemptsReached.into(),
                    ..Default::default()
                });
            }
            LateActivityEvent::TimedOut => {
                t.add(ActivityTaskTimedOutEventAttributes {
                    scheduled_event_id,
                    started_event_id,
                    retry_state: RetryState::Timeout.into(),
                    ..Default::default()
                });
            }
        }
    }
    t.add_full_wf_task();
    t.add_timer_fired(timer_started_event_id, timer_seq.to_string());
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let response_batches = if replay {
        vec![ResponseType::AllHistory]
    } else {
        vec![1.into(), 2.into(), 3.into(), 4.into()]
    };
    let core = build_fake_worker("fake_wf_id", t, response_batches);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    ScheduleActivity {
                        seq: activity_seq,
                        activity_id: activity_seq.to_string(),
                        cancellation_type: ActivityCancellationType::Abandon as i32,
                        ..default_act_sched()
                    }
                    .into(),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::SignalWorkflow(_)),
                vec![RequestCancelActivity { seq: activity_seq }.into()],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {
                        result: Some(ActivityResolution {
                            status: Some(activity_resolution::Status::Cancelled(..)),
                        }),
                        ..
                    }
                )),
                vec![start_timer_cmd(timer_seq, Duration::from_secs(1))],
            ),
            // The activity was already resolved as cancelled, so the late events must not resolve
            // it again.
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::FireTimer(_)),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 3]), case::replay(&[3]))]
#[tokio::test]
async fn scheduled_activity_cancellation_try_cancel_task_canceled(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_id = 1;
    let signal_id = "signal";

    let t = canned_histories::cancel_scheduled_activity_with_activity_task_cancel(
        activity_id.to_string().as_str(),
        signal_id,
    );
    let core = build_fake_worker(wfid, t, hist_batches);

    verify_activity_cancellation(&core, activity_id, ActivityCancellationType::TryCancel).await;
}

#[rstest(hist_batches, case::incremental(&[1, 3]), case::replay(&[3]))]
#[tokio::test]
async fn started_activity_cancellation_try_cancel_task_canceled(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_id = 1;
    let signal_id = "signal";

    let t = canned_histories::cancel_started_activity_with_activity_task_cancel(
        activity_id.to_string().as_str(),
        signal_id,
    );
    let core = build_fake_worker(wfid, t, hist_batches);

    verify_activity_cancellation(&core, activity_id, ActivityCancellationType::TryCancel).await;
}

/// Verification for try cancel & abandon histories
async fn verify_activity_cancellation(
    worker: &Worker,
    activity_seq: u32,
    cancel_type: ActivityCancellationType,
) {
    poll_and_reply(
        worker,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    ScheduleActivity {
                        seq: activity_seq,
                        activity_id: activity_seq.to_string(),
                        cancellation_type: cancel_type as i32,
                        ..default_act_sched()
                    }
                    .into(),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::SignalWorkflow(_)),
                vec![RequestCancelActivity { seq: activity_seq }.into()],
            ),
            // Activity should be resolved right away
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {
                        result: Some(ActivityResolution {
                            status: Some(activity_resolution::Status::Cancelled(..)),
                        }),
                        ..
                    }
                )),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2, 3, 4]), case::replay(&[4]))]
#[tokio::test]
async fn scheduled_activity_cancellation_wait_for_cancellation(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_id = 1;
    let signal_id = "signal";

    let t = canned_histories::cancel_scheduled_activity_with_signal_and_activity_task_cancel(
        activity_id.to_string().as_str(),
        signal_id,
    );
    let core = build_fake_worker(wfid, t, hist_batches);

    verify_activity_cancellation_wait_for_cancellation(activity_id, &core).await;
}

#[rstest(hist_batches, case::incremental(&[1, 2, 3, 4]), case::replay(&[4]))]
#[tokio::test]
async fn started_activity_cancellation_wait_for_cancellation(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let activity_id = 1;
    let signal_id = "signal";

    let t = canned_histories::cancel_started_activity_with_signal_and_activity_task_cancel(
        activity_id.to_string().as_str(),
        signal_id,
    );
    let core = build_fake_worker(wfid, t, hist_batches);

    verify_activity_cancellation_wait_for_cancellation(activity_id, &core).await;
}

async fn verify_activity_cancellation_wait_for_cancellation(activity_id: u32, worker: &Worker) {
    poll_and_reply(
        worker,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    ScheduleActivity {
                        seq: activity_id,
                        activity_id: activity_id.to_string(),
                        cancellation_type: ActivityCancellationType::WaitCancellationCompleted
                            as i32,
                        ..default_act_sched()
                    }
                    .into(),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::SignalWorkflow(_)),
                vec![RequestCancelActivity { seq: activity_id }.into()],
            ),
            // Making sure that activity is not resolved until it's cancelled.
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::SignalWorkflow(_)),
                vec![],
            ),
            // Now ActivityTaskCanceled has been processed and activity can be resolved.
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {
                        result: Some(ActivityResolution {
                            status: Some(activity_resolution::Status::Cancelled(..)),
                        }),
                        ..
                    }
                )),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn workflow_update_random_seed_on_workflow_reset() {
    let wfid = "fake_wf_id";
    let new_run_id = "86E39A5F-AE31-4626-BDFE-398EE072D156";
    let timer_1_id = 1;
    let randomness_seed_from_start = AtomicU64::new(0);
    let mut hasher = SipHasher13::new();
    new_run_id.hash(&mut hasher);
    let expected_reset_seed = hasher.finish();

    let t = canned_histories::workflow_fails_with_reset_after_timer(
        timer_1_id.to_string().as_str(),
        new_run_id,
    );
    let core = build_fake_worker(wfid, t, [2]);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &|res| {
                    assert_matches!(
                        res.jobs.as_slice(),
                        [WorkflowActivationJob {
                            variant: Some(workflow_activation_job::Variant::InitializeWorkflow(
                            InitializeWorkflow{randomness_seed, ..}
                            )),
                        }] => {
                        randomness_seed_from_start.store(*randomness_seed, Ordering::SeqCst);
                        }
                    );
                },
                vec![start_timer_cmd(timer_1_id, Duration::from_secs(1))],
            ),
            // The random seed update should always be the first job
            gen_assert_and_reply(
                &|res| {
                    assert_matches!(
                        res.jobs.as_slice(),
                        [WorkflowActivationJob {
                            variant: Some(workflow_activation_job::Variant::UpdateRandomSeed(
                                UpdateRandomSeed{randomness_seed})),
                        },
                            WorkflowActivationJob {
                            variant: Some(workflow_activation_job::Variant::FireTimer(_),),
                        },
                        ] => {
                            assert_ne!(randomness_seed_from_start.load(Ordering::SeqCst),
                                      *randomness_seed);
                            assert_eq!(*randomness_seed, expected_reset_seed);
                        }
                    );
                },
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn cancel_timer_before_sent_wf_bridge() {
    let wfid = "fake_wf_id";
    let cancel_timer_id = 1;

    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let core = build_fake_worker(wfid, t, [1]);

    poll_and_reply(
        &core,
        NonSticky,
        &[gen_assert_and_reply(
            &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
            vec![
                start_timer_cmd(cancel_timer_id, Duration::from_secs(1)),
                CancelTimer {
                    seq: cancel_timer_id,
                }
                .into(),
                CompleteWorkflowExecution { result: None }.into(),
            ],
        )],
    )
    .await;
}

#[rstest]
#[case::no_evict_inc(&[1, 2, 2], NonSticky)]
#[case::no_evict(&[2, 2], NonSticky)]
#[tokio::test]
async fn complete_activation_with_failure(
    #[case] batches: &'static [usize],
    #[case] evict: WorkflowCachingPolicy,
) {
    let wfid = "fake_wf_id";
    let timer_id = 1;

    let hist =
        canned_histories::workflow_fails_with_failure_after_timer(timer_id.to_string().as_str());
    let mock_sg = build_multihist_mock_sg(
        vec![FakeWfResponses {
            wf_id: wfid.to_string(),
            hist,
            response_batches: batches.iter().map(Into::into).collect(),
        }],
        true,
        1,
    );
    let core = mock_worker(mock_sg);

    poll_and_reply(
        &core,
        evict,
        &[
            gen_assert_and_reply(
                &|_| {},
                vec![start_timer_cmd(timer_id, Duration::from_secs(1))],
            ),
            gen_assert_and_fail(&|_| {}),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::FireTimer(_)),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
    core.drain_pollers_and_shutdown().await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn simple_timer_fail_wf_execution(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let timer_id = 1;

    let t = canned_histories::single_timer(timer_id.to_string().as_str());
    let core = build_fake_worker(wfid, t, hist_batches);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![start_timer_cmd(timer_id, Duration::from_secs(1))],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::FireTimer(_)),
                vec![
                    FailWorkflowExecution {
                        failure: Some(Failure {
                            message: "I'm ded".to_string(),
                            ..Default::default()
                        }),
                    }
                    .into(),
                ],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn signal_activation_has_originating_event_id() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_we_signaled("signal", vec![]);
    let signal_event_id = t.current_event_id();
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mock = MockPollCfg::from_resps(t, [ResponseType::AllHistory]);
    let mut mock = build_mock_pollers(mock);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(task.run_id))
        .await
        .unwrap();

    let task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::SignalWorkflow(signal)),
        }] => {
            assert_eq!(signal.originating_event_id, signal_event_id);
        }
    );
    core.complete_execution(&task.run_id).await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn two_signals(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";

    let t = canned_histories::two_signals("sig1", "sig2");
    let core = build_fake_worker(wfid, t, hist_batches);

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                // Task is completed with no commands
                vec![],
            ),
            gen_assert_and_reply(
                &job_assert!(
                    workflow_activation_job::Variant::SignalWorkflow(_),
                    workflow_activation_job::Variant::SignalWorkflow(_)
                ),
                vec![],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn workflow_failures_only_reported_once() {
    let wfid = "fake_wf_id";
    let timer_1 = 1;
    let timer_2 = 2;

    let hist = canned_histories::workflow_fails_with_failure_two_different_points(
        timer_1.to_string().as_str(),
        timer_2.to_string().as_str(),
    );
    let response_batches = vec![
        1, 2, // Start then first good reply
        2, 2, 2, // Poll for every failure
        // Poll again after evicting after second good reply, then two more fails
        3, 3, 3,
    ];
    let mocks = build_multihist_mock_sg(
        vec![FakeWfResponses {
            wf_id: wfid.to_string(),
            hist,
            response_batches: response_batches.into_iter().map(Into::into).collect(),
        }],
        true,
        // We should only call the server to say we failed twice (once after each success)
        2,
    );
    let omap = mocks.outstanding_task_map.clone();
    let core = mock_worker(mocks);

    poll_and_reply_clears_outstanding_evicts(
        &core,
        omap,
        NonSticky,
        &[
            gen_assert_and_reply(
                &|_| {},
                vec![start_timer_cmd(timer_1, Duration::from_secs(1))],
            ),
            // Fail a few times in a row (only one of which should be reported)
            gen_assert_and_fail(&|_| {}),
            gen_assert_and_fail(&|_| {}),
            gen_assert_and_fail(&|_| {}),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::FireTimer(_)),
                vec![start_timer_cmd(timer_2, Duration::from_secs(1))],
            ),
            // Again (a new fail should be reported here)
            gen_assert_and_fail(&|_| {}),
            gen_assert_and_fail(&|_| {}),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::FireTimer(_)),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[3]))]
#[tokio::test]
async fn activity_not_canceled_on_replay_repro(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let t = canned_histories::unsent_at_cancel_repro();
    let core = build_fake_worker(wfid, t, hist_batches);
    let activity_id = 1;

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                // Start timer and activity
                vec![
                    ScheduleActivity {
                        seq: activity_id,
                        activity_id: activity_id.to_string(),
                        cancellation_type: ActivityCancellationType::TryCancel as i32,
                        ..default_act_sched()
                    }
                    .into(),
                    start_timer_cmd(1, Duration::from_secs(1)),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::FireTimer(_)),
                vec![RequestCancelActivity { seq: activity_id }.into()],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {
                        result: Some(ActivityResolution {
                            status: Some(activity_resolution::Status::Cancelled(..)),
                        }),
                        ..
                    }
                )),
                vec![start_timer_cmd(2, Duration::from_secs(1))],
            ),
        ],
    )
    .await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[3]))]
#[tokio::test]
async fn activity_not_canceled_when_also_completed_repro(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let t = canned_histories::cancel_not_sent_when_also_complete_repro();
    let core = build_fake_worker(wfid, t, hist_batches);
    let activity_id = 1;

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    ScheduleActivity {
                        seq: activity_id,
                        activity_id: "act-1".to_string(),
                        cancellation_type: ActivityCancellationType::TryCancel as i32,
                        ..default_act_sched()
                    }
                    .into(),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::SignalWorkflow(_)),
                vec![
                    RequestCancelActivity { seq: activity_id }.into(),
                    start_timer_cmd(2, Duration::from_secs(1)),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::ResolveActivity(
                    ResolveActivity {
                        result: Some(ActivityResolution {
                            status: Some(activity_resolution::Status::Cancelled(..)),
                        }),
                        ..
                    }
                )),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn lots_of_workflows() {
    let total_wfs = 500;
    let hists = (0..total_wfs).map(|i| {
        let wf_id = format!("fake-wf-{i}");
        let hist = canned_histories::single_timer("1");
        FakeWfResponses {
            wf_id,
            hist,
            response_batches: vec![1.into(), 2.into()],
        }
    });
    let mut mock = build_multihist_mock_sg(hists, false, 0);
    mock.make_wft_stream_interminable();
    let worker = &mock_worker(mock);
    let completed_count = Arc::new(Semaphore::new(0));
    let killer = async {
        let _ = completed_count.acquire_many(total_wfs).await.unwrap();
        worker.initiate_shutdown();
    };
    let poller = fanout_tasks(5, |_| {
        let completed_count = completed_count.clone();
        async move {
            while let Ok(wft) = worker.poll_workflow_activation().await {
                let job = &wft.jobs[0];
                let reply = match job.variant {
                    Some(workflow_activation_job::Variant::InitializeWorkflow(_)) => {
                        start_timer_cmd(1, Duration::from_secs(1))
                    }
                    Some(workflow_activation_job::Variant::RemoveFromCache(_)) => {
                        worker
                            .complete_workflow_activation(WorkflowActivationCompletion::empty(
                                wft.run_id,
                            ))
                            .await
                            .unwrap();
                        continue;
                    }
                    _ => {
                        completed_count.add_permits(1);
                        CompleteWorkflowExecution { result: None }.into()
                    }
                };
                worker
                    .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
                        wft.run_id, reply,
                    ))
                    .await
                    .unwrap();
            }
        }
    });
    join!(killer, poller);
    worker.drain_pollers_and_shutdown_ref().await;
}

#[rstest(hist_batches, case::incremental(&[1, 2]), case::replay(&[2]))]
#[tokio::test]
async fn wft_timeout_repro(hist_batches: &'static [usize]) {
    let wfid = "fake_wf_id";
    let t = canned_histories::wft_timeout_repro();
    let core = build_fake_worker(wfid, t, hist_batches);
    let activity_id = 1;

    poll_and_reply(
        &core,
        NonSticky,
        &[
            gen_assert_and_reply(
                &job_assert!(workflow_activation_job::Variant::InitializeWorkflow(_)),
                vec![
                    ScheduleActivity {
                        seq: activity_id,
                        activity_id: activity_id.to_string(),
                        cancellation_type: ActivityCancellationType::TryCancel as i32,
                        ..default_act_sched()
                    }
                    .into(),
                ],
            ),
            gen_assert_and_reply(
                &job_assert!(
                    workflow_activation_job::Variant::SignalWorkflow(_),
                    workflow_activation_job::Variant::SignalWorkflow(_),
                    workflow_activation_job::Variant::ResolveActivity(ResolveActivity {
                        result: Some(ActivityResolution {
                            status: Some(activity_resolution::Status::Completed(..)),
                        }),
                        ..
                    })
                ),
                vec![CompleteWorkflowExecution { result: None }.into()],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn complete_after_eviction() {
    let wfid = "fake_wf_id";
    let t = canned_histories::single_timer("1");
    let mut mock = mock_worker_client();
    mock.expect_complete_workflow_task().times(0);
    let mock = single_hist_mock_sg(wfid, t, [2], mock, true);
    let core = mock_worker(mock);

    let activation = core.poll_workflow_activation().await.unwrap();
    // We just got start workflow, immediately evict
    core.request_workflow_eviction(&activation.run_id);
    // Since we got whole history, we must finish replay before eviction will appear
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        activation.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    let next_activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        next_activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(_)),
        },]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        next_activation.run_id,
        vec![CompleteWorkflowExecution { result: None }.into()],
    ))
    .await
    .unwrap();

    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn failed_completion_after_eviction_releases_outstanding_replay_activation() {
    let wfid = "fake_wf_id";
    let t = canned_histories::single_timer("1");
    let mut mock = mock_worker_client();
    mock.expect_complete_workflow_task().times(0);
    mock.expect_fail_workflow_task()
        .returning(|_, _, _| Ok(Default::default()))
        .times(1);
    let mut mock = single_hist_mock_sg(wfid, t, [2], mock, true);
    mock.make_wft_stream_interminable();
    mock.worker_cfg(|wc| wc.max_cached_workflows = 10);
    let core = mock_worker(mock);

    let activation = core.poll_workflow_activation().await.unwrap();
    core.request_workflow_eviction(&activation.run_id);
    core.complete_workflow_activation(WorkflowActivationCompletion::fail(
        activation.run_id,
        Failure::application_failure("Language Workflow state was lost".to_string(), true),
        None,
    ))
    .await
    .unwrap();

    // Failure marks the replay state as unusable, so pending replay jobs must not keep the requested eviction blocked.
    let eviction = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(job)),
        }] if job.reason == EvictionReason::LangFail as i32
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();

    core.shutdown().await;
}

#[tokio::test]
async fn sends_appropriate_sticky_task_queue_responses() {
    // This test verifies that when completions are sent with sticky queues enabled, that they
    // include the information that tells the server to enqueue the next task on a sticky queue.
    let wfid = "fake_wf_id";
    let t = canned_histories::single_timer("1");
    let mut mock = mock_worker_client();
    mock.expect_complete_workflow_task()
        .withf(|comp, _| comp.sticky_attributes.is_some())
        .times(1)
        .returning(|_, _| Ok(Default::default()));
    mock.expect_complete_workflow_task().times(0);
    let mut mock = single_hist_mock_sg(wfid, t, [1], mock, false);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 10);
    let core = mock_worker(mock);

    let activation = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        activation.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn completions_carry_workflow_resource_id() {
    let t = canned_histories::single_timer("1");
    let mut mock_cfg =
        MockPollCfg::from_resp_batches("resource-wf", t, [1, 2], mock_worker_client());
    mock_cfg.num_expected_completions = Some(2.into());
    mock_cfg.completion_asserts_from_expectations(|mut asserts| {
        asserts
            .then(|wft| assert_eq!(wft.resource_id, "workflow:resource-wf"))
            .then(|wft| assert_eq!(wft.resource_id, "workflow:resource-wf"));
    });
    let mut mock = build_mock_pollers(mock_cfg);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let activation = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        activation.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        activation.run_id,
        CompleteWorkflowExecution { result: None }.into(),
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn task_failures_carry_workflow_resource_id() {
    let t = canned_histories::single_timer("1");
    let mut mock_client = mock_worker_client();
    mock_client
        .expect_fail_workflow_task()
        .times(1)
        .returning(|task, _, _| {
            assert_eq!(task.resource_id, "workflow:resource-wf");
            Ok(Default::default())
        });
    let mock_cfg =
        MockPollCfg::from_resp_batches("resource-wf", t, [ResponseType::AllHistory], mock_client);
    let core = mock_worker(build_mock_pollers(mock_cfg));

    let activation = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::fail(
        activation.run_id,
        Failure {
            message: "Simulated workflow task failure".to_string(),
            ..Default::default()
        },
        None,
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn new_server_work_while_eviction_outstanding_doesnt_overwrite_activation() {
    let wfid = "fake_wf_id";
    let t = canned_histories::single_timer("1");
    let mock = single_hist_mock_sg(wfid, t, [1, 2], mock_worker_client(), false);
    let taskmap = mock.outstanding_task_map.clone().unwrap();
    let core = mock_worker(mock);

    // Poll for and complete first workflow task
    let activation = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        activation.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    let evict_act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        evict_act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
        }]
    );
    // Ensure mock has delivered both tasks
    assert!(taskmap.all_work_delivered());
    // Now we can complete the evict
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(evict_act.run_id))
        .await
        .unwrap();
    // The task buffered during eviction is applied and we start over
    let start_again = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        start_again.jobs[0].variant,
        Some(workflow_activation_job::Variant::InitializeWorkflow(_))
    );
}

#[tokio::test]
async fn buffered_work_drained_on_shutdown() {
    let wfid = "fake_wf_id";
    // Build a one-timer history where first task times out
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();
    // Need to build the first response before adding the timeout events b/c otherwise the history
    // builder will include them in the first task
    let resp_1 = hist_to_poll_resp(&t, wfid.to_owned(), 1.into()).resp;
    t.add_workflow_task_timed_out();
    t.add_full_wf_task();
    let timer_started_event_id = t.add_by_type(EventType::TimerStarted);
    t.add(history_event::Attributes::TimerFiredEventAttributes(
        TimerFiredEventAttributes {
            started_event_id: timer_started_event_id,
            timer_id: "1".to_string(),
        },
    ));
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut tasks = VecDeque::from(vec![resp_1]);
    // Extend the task list with the now timeout-included version of the task. We add a bunch of
    // them because the poll loop will spin while new tasks are available and it is buffering them
    tasks.extend(
        std::iter::repeat_with(|| hist_to_poll_resp(&t, wfid.to_owned(), 2.into()).resp).take(50),
    );
    let mut mock = mock_worker_client();
    mock.expect_complete_workflow_task()
        .returning(|_, _| Ok(RespondWorkflowTaskCompletedResponse::default()));
    let mut mock = MocksHolder::from_wft_stream(mock, stream::iter(tasks));
    // Cache on to avoid being super repetitive
    mock.worker_cfg(|wc| wc.max_cached_workflows = 10);
    let core = &mock_worker(mock);

    // Poll for first WFT
    let act1 = core.poll_workflow_activation().await.unwrap();
    let poll_fut = async move {
        // Now poll again, which will start spinning, and buffer the next WFT with timer fired in it
        // - it won't stop spinning until the first task is complete
        let t = core.poll_workflow_activation().await.unwrap();
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            t.run_id,
            vec![CompleteWorkflowExecution { result: None }.into()],
        ))
        .await
        .unwrap();
        core.drain_workflow_poller().await;
    };
    let complete_first = async move {
        // If the first complete is sent too fast, we may not have had a chance to buffer work.
        tokio::time::sleep(Duration::from_millis(50)).await;
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            act1.run_id,
            start_timer_cmd(1, Duration::from_secs(1)),
        ))
        .await
        .unwrap();
    };
    join!(poll_fut, complete_first, async {
        core.shutdown().await;
    });
}

#[tokio::test]
async fn fail_wft_then_recover() {
    let t = canned_histories::long_sequential_timers(1);
    let mut mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        // We need to deliver all of history twice because of eviction
        [ResponseType::AllHistory, ResponseType::AllHistory],
        mock_worker_client(),
    );
    mh.num_expected_fails = 1;
    mh.expect_fail_wft_matcher =
        Box::new(|_, cause, _| matches!(cause, WorkflowTaskFailedCause::NonDeterministicError));
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 2;
    });
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();
    // Start an activity instead of a timer, triggering nondeterminism error
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        act.run_id.clone(),
        vec![
            ScheduleActivity {
                activity_id: "fake_activity".to_string(),
                ..default_act_sched()
            }
            .into(),
        ],
    ))
    .await
    .unwrap();
    // We must handle an eviction now
    core.handle_eviction().await;

    // Workflow starting over, this time issue the right command
    let act = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        act.run_id,
        vec![start_timer_cmd(1, Duration::from_secs(1))],
    ))
    .await
    .unwrap();
    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(_)),
        },]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        act.run_id,
        vec![CompleteWorkflowExecution { result: None }.into()],
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

/// Runs the tasks of `mh` with `WorkflowErrorType::Nondeterminism` in `workflow_failure_errors`,
/// so nondeterminism fails the workflow rather than the task, and completes each activation with
/// `lang` until the run is evicted. Returns the type of each command of each completion, with the
/// message of its failure if any.
async fn run_failing_workflow_on_nondeterminism(
    mut mh: MockPollCfg,
    mut lang: impl FnMut(&WorkflowActivation) -> WorkflowActivationCompletion,
) -> Vec<Vec<(CommandType, Option<String>)>> {
    let sent = Arc::new(Mutex::new(vec![]));
    let kept = sent.clone();
    mh.completion_mock_fn = Some(Box::new(move |c| {
        let commands = c.commands.iter().map(|command| {
            let failure = match &command.attributes {
                Some(Attributes::FailWorkflowExecutionCommandAttributes(fail)) => {
                    fail.failure.as_ref().map(|failure| failure.message.clone())
                }
                _ => None,
            };
            (command.command_type(), failure)
        });
        kept.lock().push(commands.collect::<Vec<_>>());
        Ok(Default::default())
    }));
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 1;
        wc.workflow_failure_errors = HashSet::from([WorkflowErrorType::Nondeterminism]);
    });
    let core = mock_worker(mock);

    loop {
        let act = core.poll_workflow_activation().await.unwrap();
        if act.is_only_eviction() {
            core.complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
                .await
                .unwrap();
            break;
        }
        core.complete_workflow_activation(lang(&act)).await.unwrap();
    }
    core.drain_pollers_and_shutdown().await;
    sent.lock().clone()
}

/// Fails `act` with the nondeterminism error that lang found.
fn langs_nondeterminism_failure(act: &WorkflowActivation) -> WorkflowActivationCompletion {
    WorkflowActivationCompletion::fail(
        act.run_id.clone(),
        "changed".into(),
        Some(WorkflowTaskFailedCause::NonDeterministicError),
    )
}

/// Returns the completions that the server must get for lang's nondeterminism failure: one,
/// with only that fail command.
fn fails_with_langs_error() -> Vec<Vec<(CommandType, Option<String>)>> {
    let fail = (
        CommandType::FailWorkflowExecution,
        Some("changed".to_string()),
    );
    vec![vec![fail]]
}

/// The first event in history after the task that lang fails.
#[derive(Clone, Copy, Debug)]
enum EventAfterTheFailure {
    TimerStarted,
    LocalActivityMarker,
}

// Lang's error is the cause, so the workflow fails once, with that error. The events that follow
// must not fail the workflow again, activate lang again, or replace the cause.
#[rstest]
#[case::timer(EventAfterTheFailure::TimerStarted)]
#[case::local_activity_marker(EventAfterTheFailure::LocalActivityMarker)]
#[tokio::test]
async fn a_nondeterminism_failure_fails_the_workflow_once_with_langs_error(
    #[case] event: EventAfterTheFailure,
) {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    if let EventAfterTheFailure::LocalActivityMarker = event {
        t.add_local_activity_result_marker(1, "1", "done".into());
    }
    let started = t.add_timer_started("1".to_string());
    t.add_timer_fired(started, "1".to_string());
    t.add_workflow_task_scheduled_and_started();
    // All of history comes in one poll, so lang fails the first activation while replaying.
    let mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::AllHistory],
        mock_worker_client(),
    );
    let sent = run_failing_workflow_on_nondeterminism(mh, langs_nondeterminism_failure).await;
    assert_eq!(
        sent,
        fails_with_langs_error(),
        "Expected exactly one completion, containing only a FailWorkflowExecution with lang's error"
    );
}

// History already records the commands that a replayed task sent before lang failed it. Sending
// them again would start a second timer with the same id.
#[tokio::test]
async fn a_nondeterminism_failure_in_a_later_activation_of_a_replayed_task_sends_one_command() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    let started = t.add_timer_started("1".to_string());
    t.add_local_activity_result_marker(1, "1", "done".into());
    t.add_timer_fired(started, "1".to_string());
    t.add_workflow_task_scheduled_and_started();
    let mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::AllHistory],
        mock_worker_client(),
    );
    // The local activity resolves from its marker, so lang gets a second activation in task 1.
    let lang = |act: &WorkflowActivation| match &act.jobs[0].variant {
        Some(workflow_activation_job::Variant::InitializeWorkflow(_)) => {
            let commands = vec![
                start_timer_cmd(1, Duration::from_secs(1)),
                schedule_local_activity_cmd(
                    1,
                    "1",
                    ActivityCancellationType::TryCancel,
                    Duration::from_secs(60),
                ),
            ];
            WorkflowActivationCompletion::from_cmds(act.run_id.clone(), commands)
        }
        _ => langs_nondeterminism_failure(act),
    };
    let sent = run_failing_workflow_on_nondeterminism(mh, lang).await;
    assert_eq!(
        sent,
        fails_with_langs_error(),
        "Expected exactly one completion, containing only a FailWorkflowExecution with lang's error"
    );
}

#[rstest]
#[case::core(false)]
#[case::language(true)]
#[tokio::test]
async fn paginated_replay_forced_failure_does_not_request_history(#[case] language_failure: bool) {
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_full_wf_task();
    history.add_timer_started("1".to_owned());
    history.add_workflow_task_scheduled_and_started();
    let mut stale = hist_to_poll_resp(&history, "wfid", ResponseType::OneTask(2)).resp;
    stale.attempt = 1;
    history.add_workflow_task_timed_out();
    history.add_we_signaled("middle", vec![]);
    history.add_full_wf_task();
    history.add_we_signaled("later", vec![]);
    history.add_full_wf_task();
    let page_end = history.add_timer_started("3".to_owned());
    history.add_workflow_task_scheduled_and_started();
    let mut first_page: GetWorkflowExecutionHistoryResponse =
        history.get_full_history_info().unwrap().into();
    first_page
        .history
        .as_mut()
        .unwrap()
        .events
        .truncate(page_end.try_into().unwrap());
    first_page.next_page_token = vec![1];
    let mut client = mock_worker_client();
    client
        .expect_get_workflow_execution_history()
        .times(1)
        .return_once(move |_, _, _| Ok(first_page));
    client.expect_complete_workflow_task().times(1).returning(|request, _| {
        assert_matches!(request.commands.as_slice(), [command] if command.command_type() == CommandType::FailWorkflowExecution);
        Err(tonic::Status::not_found("stale task expired"))
    });
    let mut mocks =
        MocksHolder::from_wft_stream(client, stream::iter([stale]).chain(stream::pending()));
    mocks.worker_cfg(|config| {
        config
            .workflow_failure_errors
            .insert(WorkflowErrorType::Nondeterminism);
    });
    let core = mock_worker(mocks);
    let initial = core.poll_workflow_activation().await.unwrap();
    let completion = if language_failure {
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            initial.run_id,
            start_timer_cmd(1, Duration::from_secs(1)),
        ))
        .await
        .unwrap();
        let middle = core.poll_workflow_activation().await.unwrap();
        WorkflowActivationCompletion::fail(
            middle.run_id,
            Failure {
                message: "language nondeterminism".to_owned(),
                ..Default::default()
            },
            Some(WorkflowTaskFailedCause::NonDeterministicError),
        )
    } else {
        WorkflowActivationCompletion::from_cmd(
            initial.run_id,
            ScheduleActivity {
                activity_id: "wrong-command".to_owned(),
                ..default_act_sched()
            }
            .into(),
        )
    };
    time::timeout(
        Duration::from_secs(5),
        core.complete_workflow_activation(completion),
    )
    .await
    .expect("forced failure completion must not wait for history")
    .unwrap();
    core.handle_eviction().await;
    core.drain_pollers_and_shutdown().await;
}

// History has no event for the commands of a live task, so the server must get them with the
// failure.
#[tokio::test]
async fn a_nondeterminism_failure_in_a_later_activation_of_a_live_task_keeps_its_commands() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();
    let mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::AllHistory],
        mock_worker_client(),
    );
    // A cancel of an activity that Core never sent resolves at once, in a second activation.
    let lang = |act: &WorkflowActivation| match &act.jobs[0].variant {
        Some(workflow_activation_job::Variant::InitializeWorkflow(_)) => {
            let activity = ScheduleActivity {
                seq: 2,
                activity_id: "2".to_string(),
                cancellation_type: ActivityCancellationType::TryCancel as i32,
                ..default_act_sched()
            };
            let commands = vec![
                start_timer_cmd(1, Duration::from_secs(1)),
                activity.into(),
                RequestCancelActivity { seq: 2 }.into(),
            ];
            WorkflowActivationCompletion::from_cmds(act.run_id.clone(), commands)
        }
        _ => langs_nondeterminism_failure(act),
    };
    let sent = run_failing_workflow_on_nondeterminism(mh, lang).await;
    let timer = (CommandType::StartTimer, None);
    let fail = (
        CommandType::FailWorkflowExecution,
        Some("changed".to_string()),
    );
    assert_eq!(
        sent,
        [vec![timer, fail]],
        "Expected exactly one completion, containing the live task's StartTimer followed by a \
         FailWorkflowExecution with lang's error"
    );
}

#[tokio::test]
async fn default_wft_fail_cause_is_worker_unhandled() {
    let t = canned_histories::single_timer("1");
    let mut mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::AllHistory],
        mock_worker_client(),
    );
    mh.num_expected_fails = 1;
    mh.expect_fail_wft_matcher = Box::new(|_, cause, _| {
        matches!(
            cause,
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
        )
    });
    let mock = build_mock_pollers(mh);
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::fail(
        act.run_id,
        Failure {
            message: "Simulated workflow failure".to_string(),
            ..Default::default()
        },
        None,
    ))
    .await
    .unwrap();

    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn poll_response_triggers_wf_error() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    // Add this nonsense event here to make applying the poll response fail
    t.add_external_signal_completed(100);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::AllHistory],
        mock_worker_client(),
    );
    // Fail wft will be called when auto-failing.
    mh.num_expected_fails = 1;
    mh.expect_fail_wft_matcher = Box::new(move |_, cause, _| {
        matches!(cause, WorkflowTaskFailedCause::NonDeterministicError)
    });
    let mock = build_mock_pollers(mh);
    let core = mock_worker(mock);
    // Poll for first WFT, which is immediately an eviction
    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
        }]
    );
}

// Verifies we can handle multiple wft timeouts in a row if lang is being very slow in responding
#[tokio::test]
async fn lang_slower_than_wft_timeouts() {
    let wfid = "fake_wf_id";
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_timed_out();
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut mock = mock_worker_client();
    mock.expect_complete_workflow_task()
        .times(1)
        .returning(|_, _| Err(tonic::Status::not_found("Workflow task not found.")));
    mock.expect_complete_workflow_task()
        .times(1)
        .returning(|_, _| Ok(Default::default()));
    let mut mock = single_hist_mock_sg(wfid, t, [1, 1], mock, true);
    let tasksmap = mock.outstanding_task_map.clone().unwrap();
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 2;
    });
    let core = mock_worker(mock);

    // This completion runs into the workflow task not found error
    let wf_task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(wf_task.run_id))
        .await
        .unwrap();
    // It will get an eviction
    let wf_task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        wf_task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
        }]
    );
    // Before we complete, unlock the next task from the mock so that we'll see it get buffered.
    tasksmap.release_run(&wf_task.run_id);
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(wf_task.run_id))
        .await
        .unwrap();
    // The buffered WFT should be applied now
    let start_again = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        start_again.jobs[0].variant,
        Some(workflow_activation_job::Variant::InitializeWorkflow(_))
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        start_again.run_id,
        vec![CompleteWorkflowExecution { result: None }.into()],
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn la_resolution_after_wft_not_found_during_eviction() {
    let wfid = "fake_wf_id";
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_secs(1));
    t.add_workflow_task_scheduled_and_started();
    let first_wft = hist_to_poll_resp(&t, wfid.to_string(), ResponseType::AllHistory).resp;
    t.add_workflow_task_timed_out();
    t.add_workflow_task_scheduled_and_started();
    let second_wft = hist_to_poll_resp(&t, wfid.to_string(), ResponseType::AllHistory).resp;

    let mut mock_cfg = MockPollCfg::from_resp_batches(
        wfid,
        t,
        [ResponseType::Raw(first_wft), ResponseType::Raw(second_wft)],
        mock_worker_client(),
    );
    mock_cfg.make_poll_stream_interminable = true;
    let heartbeat_failed = Arc::new(Notify::new());
    let completion_heartbeat_failed = heartbeat_failed.clone();
    let mut first_completion = true;
    mock_cfg.completion_mock_fn = Some(Box::new(move |_| {
        if first_completion {
            first_completion = false;
            completion_heartbeat_failed.notify_one();
            Err(tonic::Status::not_found("Workflow task not found."))
        } else {
            Ok(Default::default())
        }
    }));
    let mut mock = build_mock_pollers(mock_cfg);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);
    let core = Arc::new(core);

    let activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
        }]
    );
    let run_id = activation.run_id.clone();
    let complete_core = core.clone();
    let complete_activation = tokio::spawn(async move {
        complete_core
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                run_id,
                vec![
                    schedule_local_activity_cmd(
                        1,
                        "1",
                        ActivityCancellationType::WaitCancellationCompleted,
                        Duration::from_secs(30),
                    ),
                    start_timer_cmd(1, Duration::from_millis(10)),
                ],
            ))
            .await
    });

    let act_task = time::timeout(Duration::from_millis(500), core.poll_activity_task())
        .await
        .unwrap()
        .unwrap();
    assert_matches!(
        &act_task.variant,
        Some(activity_task::Variant::Start(start)) if start.is_local
    );

    time::timeout(Duration::from_secs(5), complete_activation)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Waiting for the heartbeat failure keeps a pending poll from merely proving that the
    // heartbeat deadline has not elapsed yet. The mock notifies before Core handles NotFound,
    // so the workflow poll must still be driven before checking that eviction is withheld.
    let wf_poll = core.poll_workflow_activation();
    tokio::pin!(wf_poll);
    tokio::select! {
        eviction = &mut wf_poll => panic!("Eviction arrived before the LA cancellation: {eviction:?}"),
        failure = time::timeout(Duration::from_secs(5), heartbeat_failed.notified()) => {
            failure.unwrap();
        }
    }
    advance_fut!(wf_poll);

    let cancel = time::timeout(Duration::from_secs(5), core.poll_activity_task())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancel.task_token, act_task.task_token);
    assert_matches!(cancel.variant, Some(activity_task::Variant::Cancel(_)));
    let eviction = time::timeout(Duration::from_secs(5), wf_poll)
        .await
        .unwrap()
        .unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();

    let replay_activation = time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
        .await
        .unwrap()
        .unwrap();
    assert_matches!(
        replay_activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
        }]
    );

    core.complete_activity_task(ActivityTaskCompletion {
        task_token: act_task.task_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();

    // The stale LA completion should have been dropped by the LA manager when the
    // eviction activation completed, so it must not produce another activation.
    assert!(
        time::timeout(Duration::from_millis(500), core.poll_workflow_activation())
            .await
            .is_err()
    );

    core.complete_workflow_activation(WorkflowActivationCompletion::empty(
        replay_activation.run_id,
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown_ref().await;
}

fn la_cancel_mock_cfg() -> MockPollCfg {
    let mut t = TestHistoryBuilder::default();
    // Keep the LA heartbeat from firing mid-test and PollerDead from starting shutdown.
    t.add_wfe_started_with_wft_timeout(Duration::from_secs(60));
    t.add_workflow_task_scheduled_and_started();
    let mut mock_cfg = MockPollCfg::from_resp_batches("fake_wf_id", t, [1], mock_worker_client());
    mock_cfg.make_poll_stream_interminable = true;
    mock_cfg.num_expected_completions = Some(0.into());
    mock_cfg
}

fn la_cancel_test_worker(mock_cfg: MockPollCfg, max_outstanding_las: Option<usize>) -> Worker {
    let mut mock = build_mock_pollers(mock_cfg);
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 1;
        if let Some(max_outstanding_las) = max_outstanding_las {
            wc.max_outstanding_local_activities = Some(max_outstanding_las);
        }
    });
    mock_worker(mock)
}

fn la_cancel_test_cmd(
    seq: u32,
    cancellation_type: ActivityCancellationType,
) -> workflow_command::Variant {
    schedule_local_activity_cmd(
        seq,
        &seq.to_string(),
        cancellation_type,
        Duration::from_secs(60),
    )
}

#[tokio::test]
async fn la_cancel_delivered_before_eviction_activation() {
    let core = la_cancel_test_worker(la_cancel_mock_cfg(), None);

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        la_cancel_test_cmd(1, ActivityCancellationType::WaitCancellationCompleted),
    ))
    .await
    .unwrap();
    let la_start = core.poll_activity_task().await.unwrap();
    assert_matches!(
        la_start.variant,
        Some(activity_task::Variant::Start(ref start)) if start.is_local
    );

    core.request_workflow_eviction(&run_id);
    // GetStateInfo rides the stream's FIFO local channel, so once it answers the eviction
    // request has been processed
    assert_eq!(core.cached_workflows().await, 1);

    // The eviction must not reach lang until the LA's cancel has been polled
    let wf_poll = core.poll_workflow_activation();
    advance_fut!(wf_poll);

    let cancel = core.poll_activity_task().await.unwrap();
    assert_eq!(cancel.task_token, la_start.task_token);
    assert_matches!(
        cancel.variant,
        Some(activity_task::Variant::Cancel(Cancel { reason, .. }))
            if reason == ActivityCancelReason::Cancelled as i32
    );

    let eviction = wf_poll.await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::LangRequested as i32
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    // Lang reporting the cancel after the run is gone is untracked and must be accepted silently
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: cancel.task_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();
    assert_eq!(core.cached_workflows().await, 0);
    assert_eq!(core.outstanding_workflow_tasks().await, 0);
    core.drain_pollers_and_shutdown_ref().await;
}

#[rstest::rstest]
#[case::before_heartbeat_deadline(false)]
#[case::after_heartbeat_deadline(true)]
#[tokio::test]
async fn eviction_requested_during_activation_cancels_la_before_evicting(
    #[case] cross_heartbeat_deadline: bool,
) {
    let mut mock_cfg = la_cancel_mock_cfg();
    mock_cfg.num_expected_completions = Some(1.into());
    mock_cfg.completion_mock_fn = Some(Box::new(|c| {
        let [marker] = c.commands.as_slice() else {
            panic!(
                "Expected only the completed LA's marker, got {:?}",
                c.commands
            );
        };
        let Some(Attributes::RecordMarkerCommandAttributes(marker)) = &marker.attributes else {
            panic!("Expected LA marker, got {marker:?}");
        };
        assert!(marker.failure.is_none());
        let (metadata, result) = extract_local_activity_marker_details(&mut marker.details.clone());
        let metadata = metadata.unwrap();
        assert_eq!(metadata.seq, 1);
        assert_eq!(metadata.activity_id, "1");
        assert_eq!(metadata.activation_index, Some(1));
        assert_eq!(result, Some(vec![1].into()));
        assert!(c.force_create_new_workflow_task);
        Ok(Default::default())
    }));
    let core = la_cancel_test_worker(mock_cfg, None);

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        run_id.clone(),
        vec![
            la_cancel_test_cmd(1, ActivityCancellationType::WaitCancellationCompleted),
            la_cancel_test_cmd(2, ActivityCancellationType::WaitCancellationCompleted),
        ],
    ))
    .await
    .unwrap();
    let mut starts = HashMap::new();
    for _ in 0..2 {
        let task = core.poll_activity_task().await.unwrap();
        let Some(activity_task::Variant::Start(start)) = &task.variant else {
            panic!("Expected LA start, got {task:?}");
        };
        assert!(start.is_local);
        starts.insert(start.activity_id.clone(), task.task_token);
    }
    let completed_token = starts.remove("1").unwrap();
    let still_running_token = starts.remove("2").unwrap();

    core.complete_activity_task(ActivityTaskCompletion {
        task_token: completed_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    })
    .await
    .unwrap();
    let resolution_activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        resolution_activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity { seq: 1, .. }
            )),
        }]
    );

    // The eviction request is processed while the resolution activation is still outstanding.
    core.request_workflow_eviction(&run_id);
    assert_eq!(core.cached_workflows().await, 1);
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(
        resolution_activation.run_id,
    ))
    .await
    .unwrap();

    let wf_poll = core.poll_workflow_activation();
    advance_fut!(wf_poll);
    if cross_heartbeat_deadline {
        // Crossing the heartbeat deadline while cancellation is undelivered must not reopen
        // normal activation processing and allow an eviction-induced result into history.
        time::pause();
        time::advance(Duration::from_secs(50)).await;
        let heartbeat_poll = wf_poll.as_mut();
        advance_fut!(heartbeat_poll);
        time::resume();
    }
    let cancel = core.poll_activity_task().await.unwrap();
    assert_eq!(cancel.task_token, still_running_token);
    assert_matches!(cancel.variant, Some(activity_task::Variant::Cancel(_)));

    let eviction = wf_poll.await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::LangRequested as i32
    );
    // Cancellation can finish before lang acknowledges eviction. Its resolution must not
    // leak into the buffered completion or become another activation for this run.
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: cancel.task_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();
    assert_eq!(core.cached_workflows().await, 1);
    {
        let wf_poll = core.poll_workflow_activation();
        advance_fut!(wf_poll);
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
            .await
            .unwrap();
        assert_eq!(core.cached_workflows().await, 0);
        advance_fut!(wf_poll);
    }
    assert_eq!(core.outstanding_workflow_tasks().await, 0);
    core.drain_pollers_and_shutdown_ref().await;
}

#[tokio::test]
async fn abandoned_la_cancel_delivered_before_workflow_completion_eviction() {
    let mut mock_cfg = la_cancel_mock_cfg();
    mock_cfg.num_expected_completions = Some(1.into());
    mock_cfg.completion_mock_fn = Some(Box::new(|c| {
        // Workflow-side Abandon records a cancellation, but eviction must not add another marker.
        assert_matches!(
            c.commands.as_slice(),
            [completed_la, abandoned_la, complete]
                if completed_la.command_type() == CommandType::RecordMarker
                    && abandoned_la.command_type() == CommandType::RecordMarker
                    && complete.command_type() == CommandType::CompleteWorkflowExecution
        );
        Ok(Default::default())
    }));
    let core = la_cancel_test_worker(mock_cfg, None);

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        run_id.clone(),
        vec![
            la_cancel_test_cmd(1, ActivityCancellationType::Abandon),
            la_cancel_test_cmd(2, ActivityCancellationType::WaitCancellationCompleted),
        ],
    ))
    .await
    .unwrap();
    let mut starts = HashMap::new();
    for _ in 0..2 {
        let task = core.poll_activity_task().await.unwrap();
        let Some(activity_task::Variant::Start(start)) = &task.variant else {
            panic!("Expected LA start, got {task:?}");
        };
        assert!(start.is_local);
        starts.insert(start.activity_id.clone(), task.task_token);
    }
    let la1_token = starts.remove("1").unwrap();
    let la2_token = starts.remove("2").unwrap();

    core.complete_activity_task(ActivityTaskCompletion {
        task_token: la2_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    })
    .await
    .unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity { seq: 2, .. }
            )),
        }]
    );
    // Abandon lets workflow code finish without waiting for cancellation, so lang can still be
    // running the LA when workflow completion needs to evict the run.
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        RequestCancelLocalActivity { seq: 1 }.into(),
    ))
    .await
    .unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity {
                    seq: 1,
                    result: Some(ActivityResolution {
                        status: Some(activity_resolution::Status::Cancelled(_)),
                    }),
                    ..
                }
            )),
        }]
    );
    {
        let activity_poll = core.poll_activity_task();
        advance_fut!(activity_poll);
    }
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        CompleteWorkflowExecution { result: None }.into(),
    ))
    .await
    .unwrap();
    assert_eq!(core.cached_workflows().await, 1);

    // The workflow-completion eviction must wait for the abandoned LA's cancel to be polled
    let wf_poll = core.poll_workflow_activation();
    advance_fut!(wf_poll);

    let cancel = core.poll_activity_task().await.unwrap();
    assert_eq!(cancel.task_token, la1_token);
    assert_matches!(
        cancel.variant,
        Some(activity_task::Variant::Cancel(Cancel { reason, .. }))
            if reason == ActivityCancelReason::Cancelled as i32
    );

    let eviction = wf_poll.await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::WorkflowExecutionEnding as i32
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: cancel.task_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();
    assert_eq!(core.cached_workflows().await, 0);
    core.drain_pollers_and_shutdown_ref().await;
}

#[rstest]
#[case::cancelled(ActivityExecutionResult::cancel_from_details(None))]
#[case::success(ActivityExecutionResult::ok(vec![1].into()))]
#[case::retryable_failure(ActivityExecutionResult::fail("retry me".into()))]
#[tokio::test]
async fn la_results_during_withheld_eviction_do_not_surface(
    #[case] result: ActivityExecutionResult,
) {
    let core = la_cancel_test_worker(la_cancel_mock_cfg(), None);

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    let commands = (1..=2)
        .map(|seq| {
            ScheduleLocalActivity {
                seq,
                activity_id: seq.to_string(),
                activity_type: "test_act".to_string(),
                start_to_close_timeout: Some(Duration::from_secs(60).try_into().unwrap()),
                cancellation_type: ActivityCancellationType::WaitCancellationCompleted as i32,
                // A retryable failure would start another attempt without eviction cancellation.
                retry_policy: Some(RetryPolicy {
                    initial_interval: Some(Duration::from_millis(1).try_into().unwrap()),
                    backoff_coefficient: 1.0,
                    maximum_attempts: 5,
                    ..Default::default()
                }),
                ..Default::default()
            }
            .into()
        })
        .collect();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        run_id.clone(),
        commands,
    ))
    .await
    .unwrap();
    let mut start_tokens = HashSet::new();
    for _ in 0..2 {
        let task = core.poll_activity_task().await.unwrap();
        assert_matches!(
            task.variant,
            Some(activity_task::Variant::Start(ref start)) if start.is_local
        );
        start_tokens.insert(task.task_token);
    }

    core.request_workflow_eviction(&run_id);
    assert_eq!(core.cached_workflows().await, 1);

    // Lang reacts to the first cancel while the other LA's cancel is still queued, so the
    // eviction is still withheld when the result arrives
    let first_cancel = core.poll_activity_task().await.unwrap();
    assert!(start_tokens.remove(&first_cancel.task_token));
    assert_matches!(
        first_cancel.variant,
        Some(activity_task::Variant::Cancel(_))
    );
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: first_cancel.task_token,
        result: Some(result),
    })
    .await
    .unwrap();
    // GetStateInfo rides the stream's FIFO local channel, so once it answers the resolution has
    // been processed
    assert_eq!(core.cached_workflows().await, 1);
    // A result from an attempt cancelled by eviction must not reach workflow code.
    let wf_poll = core.poll_workflow_activation();
    advance_fut!(wf_poll);

    let second_cancel = core.poll_activity_task().await.unwrap();
    assert!(start_tokens.remove(&second_cancel.task_token));
    assert_matches!(
        second_cancel.variant,
        Some(activity_task::Variant::Cancel(_))
    );

    time::pause();
    {
        let activity_poll = core.poll_activity_task();
        advance_fut!(activity_poll);
        // Advance past the retry deadline while the run is still tracked; eviction
        // acknowledgement would otherwise remove a mistakenly scheduled retry.
        time::advance(Duration::from_millis(10)).await;
        advance_fut!(activity_poll);
    }
    time::resume();
    let eviction = wf_poll.await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::LangRequested as i32
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: second_cancel.task_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();
    assert_eq!(core.cached_workflows().await, 0);
    core.drain_pollers_and_shutdown_ref().await;
}

#[tokio::test]
async fn la_result_before_its_cancel_is_polled_releases_withheld_eviction() {
    let core = la_cancel_test_worker(la_cancel_mock_cfg(), None);

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        la_cancel_test_cmd(1, ActivityCancellationType::WaitCancellationCompleted),
    ))
    .await
    .unwrap();
    let la_start = core.poll_activity_task().await.unwrap();
    assert_matches!(
        la_start.variant,
        Some(activity_task::Variant::Start(ref start)) if start.is_local
    );

    core.request_workflow_eviction(&run_id);
    assert_eq!(core.cached_workflows().await, 1);

    // Lang finishes the LA before its activity poll reaches the cancel. The evicting run cannot
    // use the result, and with the attempt gone there is nothing left to deliver a cancel to, so
    // the eviction goes out instead of a resolution.
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: la_start.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    })
    .await
    .unwrap();
    let eviction = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::LangRequested as i32
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    assert_eq!(core.cached_workflows().await, 0);
    // Core's local-activity polling discards the stale cancellation without returning it to lang.
    // The drain helper verifies this implicitly by requiring the next activity poll to return
    // PollError::ShutDown.
    core.drain_pollers_and_shutdown().await;
}

#[rstest]
#[case::before_eviction_ack(false)]
#[case::after_eviction_ack(true)]
#[tokio::test]
async fn la_success_after_its_cancel_is_polled_does_not_surface(
    #[case] complete_after_eviction_ack: bool,
) {
    let core = la_cancel_test_worker(la_cancel_mock_cfg(), None);

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        la_cancel_test_cmd(1, ActivityCancellationType::WaitCancellationCompleted),
    ))
    .await
    .unwrap();
    let la_start = core.poll_activity_task().await.unwrap();
    assert_matches!(
        la_start.variant,
        Some(activity_task::Variant::Start(ref start)) if start.is_local
    );

    core.request_workflow_eviction(&run_id);
    assert_eq!(core.cached_workflows().await, 1);
    let wf_poll = core.poll_workflow_activation();
    advance_fut!(wf_poll);

    let cancel = core.poll_activity_task().await.unwrap();
    assert_eq!(cancel.task_token, la_start.task_token);
    assert_matches!(
        cancel.variant,
        Some(activity_task::Variant::Cancel(Cancel { reason, .. }))
            if reason == ActivityCancelReason::Cancelled as i32
    );
    let eviction = wf_poll.await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::LangRequested as i32
    );

    if complete_after_eviction_ack {
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(
            eviction.run_id.clone(),
        ))
        .await
        .unwrap();
        assert_eq!(core.cached_workflows().await, 0);
    }
    // A polled cancel can race with successful completion, even while lang still holds eviction.
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: la_start.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    })
    .await
    .unwrap();
    if !complete_after_eviction_ack {
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
            .await
            .unwrap();
    }
    // The FIFO state query makes the absence of a resolution observable after both messages.
    assert_eq!(core.cached_workflows().await, 0);
    {
        let wf_poll = core.poll_workflow_activation();
        advance_fut!(wf_poll);
    }
    assert_eq!(core.outstanding_workflow_tasks().await, 0);
    core.drain_pollers_and_shutdown_ref().await;
}

#[tokio::test]
async fn queued_la_cancelled_by_eviction_does_not_surface() {
    // A single slot keeps the second LA waiting for dispatch behind the first.
    let core = la_cancel_test_worker(la_cancel_mock_cfg(), Some(1));

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        run_id.clone(),
        vec![
            la_cancel_test_cmd(1, ActivityCancellationType::WaitCancellationCompleted),
            la_cancel_test_cmd(2, ActivityCancellationType::WaitCancellationCompleted),
        ],
    ))
    .await
    .unwrap();
    let la_start = core.poll_activity_task().await.unwrap();
    assert_matches!(
        la_start.variant,
        Some(activity_task::Variant::Start(ref start)) if start.is_local
    );

    core.request_workflow_eviction(&run_id);
    assert_eq!(core.cached_workflows().await, 1);
    // Cancelling resolved the never-dispatched LA on the spot. That cancellation must not become
    // an activation while the dispatched LA's cancel is still waiting to be polled.
    let wf_poll = core.poll_workflow_activation();
    advance_fut!(wf_poll);

    let cancel = core.poll_activity_task().await.unwrap();
    assert_eq!(cancel.task_token, la_start.task_token);
    assert_matches!(cancel.variant, Some(activity_task::Variant::Cancel(_)));

    let eviction = wf_poll.await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::LangRequested as i32
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: cancel.task_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();
    assert_eq!(core.cached_workflows().await, 0);
    core.drain_pollers_and_shutdown_ref().await;
}

#[tokio::test]
async fn backing_off_la_cancelled_by_eviction_does_not_surface() {
    let core = la_cancel_test_worker(la_cancel_mock_cfg(), None);

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        ScheduleLocalActivity {
            seq: 1,
            activity_id: "1".to_string(),
            activity_type: "test_act".to_string(),
            start_to_close_timeout: Some(Duration::from_secs(60).try_into().unwrap()),
            cancellation_type: ActivityCancellationType::WaitCancellationCompleted as i32,
            // Below the default local retry threshold, so the retry waits inside the worker.
            retry_policy: Some(RetryPolicy {
                initial_interval: Some(Duration::from_secs(30).try_into().unwrap()),
                backoff_coefficient: 1.0,
                maximum_attempts: 5,
                ..Default::default()
            }),
            ..Default::default()
        }
        .into(),
    ))
    .await
    .unwrap();
    let la_start = core.poll_activity_task().await.unwrap();
    assert_matches!(
        la_start.variant,
        Some(activity_task::Variant::Start(ref start)) if start.is_local
    );
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: la_start.task_token,
        result: Some(ActivityExecutionResult::fail("retry me".into())),
    })
    .await
    .unwrap();

    core.request_workflow_eviction(&run_id);
    assert_eq!(core.cached_workflows().await, 1);
    // Cancelling the backing-off attempt resolved it on the spot and nothing is left in flight, so
    // the eviction goes out at once; the cancellation must not precede it
    let eviction = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::LangRequested as i32
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    assert_eq!(core.cached_workflows().await, 0);
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn queued_la_cancelled_by_workflow_completion_does_not_surface() {
    let mut mock_cfg = la_cancel_mock_cfg();
    mock_cfg.num_expected_completions = Some(1.into());
    mock_cfg.completion_mock_fn = Some(Box::new(|c| {
        // Only the completed LA gets a marker; the cancelled one must not be recorded
        assert_matches!(
            c.commands.as_slice(),
            [marker, complete]
                if marker.command_type() == CommandType::RecordMarker
                    && complete.command_type() == CommandType::CompleteWorkflowExecution
        );
        Ok(Default::default())
    }));
    let core = la_cancel_test_worker(mock_cfg, Some(1));

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id;
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        run_id.clone(),
        vec![
            la_cancel_test_cmd(1, ActivityCancellationType::WaitCancellationCompleted),
            la_cancel_test_cmd(2, ActivityCancellationType::WaitCancellationCompleted),
        ],
    ))
    .await
    .unwrap();
    let la_start = core.poll_activity_task().await.unwrap();
    assert_matches!(
        la_start.variant,
        Some(activity_task::Variant::Start(ref start)) if start.is_local
    );
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: la_start.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    })
    .await
    .unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(_)),
        }]
    );
    // Completing with the other LA still waiting for a slot cancels it; the workflow is done, so
    // that cancellation has nothing to be delivered to
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        CompleteWorkflowExecution { result: None }.into(),
    ))
    .await
    .unwrap();
    let eviction = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason == EvictionReason::WorkflowExecutionEnding as i32
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    assert_eq!(core.cached_workflows().await, 0);
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn tries_cancel_of_completed_activity() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    let scheduled_event_id = t.add_activity_task_scheduled("1");
    t.add_we_signaled("sig", vec![]);
    let started_event_id = t.add_activity_task_started(scheduled_event_id);
    t.add_activity_task_completed(scheduled_event_id, started_event_id, Default::default());
    t.add_workflow_task_scheduled_and_started();

    let mock = mock_worker_client();
    let mut mock = single_hist_mock_sg("fake_wf_id", t, [1, 2], mock, true);
    mock.worker_cfg(|cfg| cfg.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let activation = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        activation.run_id,
        ScheduleActivity {
            seq: 1,
            activity_id: "1".to_string(),
            ..default_act_sched()
        }
        .into(),
    ))
    .await
    .unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        activation.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
            },
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(_)),
            }
        ]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        activation.run_id,
        vec![
            RequestCancelActivity { seq: 1 }.into(),
            CompleteWorkflowExecution { result: None }.into(),
        ],
    ))
    .await
    .unwrap();

    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn failing_wft_doesnt_eat_permit_forever() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();

    let mock = mock_worker_client();
    let mut mock = MockPollCfg::from_resp_batches("fake_wf_id", t, [1, 1, 1], mock);
    mock.num_expected_fails = 1;
    let mut mock = build_mock_pollers(mock);
    mock.worker_cfg(|cfg| {
        cfg.max_cached_workflows = 2;
        cfg.max_outstanding_workflow_tasks = Some(2);
    });
    let outstanding_mock_tasks = mock.outstanding_task_map.clone();
    let worker = mock_worker(mock);

    let mut run_id = "".to_string();
    // Fail twice, verifying a permit is not eaten. We cannot fail the same run more than twice in a
    // row because we purposefully time out rather than spamming.
    for _ in 1..=2 {
        let activation = worker.poll_workflow_activation().await.unwrap();
        run_id.clone_from(&activation.run_id);
        // Issue a nonsense completion that will trigger a WFT failure
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
                activation.run_id,
                RequestCancelActivity { seq: 1 }.into(),
            ))
            .await
            .unwrap();
        worker.handle_eviction().await;
    }
    assert_eq!(worker.outstanding_workflow_tasks().await, 0);
    // We should be "out of work" because the mock service thinks we didn't complete the last task,
    // which we didn't, because we don't spam failures. The real server would eventually time out
    // the task. Mock doesn't understand that, so the WFT permit is released because eventually a
    // new one will be generated. We manually clear the mock's outstanding task list so the next
    // poll will work.
    outstanding_mock_tasks.unwrap().release_run(&run_id);
    let activation = worker.poll_workflow_activation().await.unwrap();
    // There should be no change in permits, since this just unbuffered the buffered task
    assert_eq!(worker.available_wft_permits(), Some(1));
    worker
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            activation.run_id,
            CompleteWorkflowExecution { result: None }.into(),
        ))
        .await
        .unwrap();
    worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(worker.available_wft_permits(), Some(2));
}

#[tokio::test]
async fn cache_miss_will_fetch_history() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_we_signaled("sig", vec![]);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();
    let get_exec_resp: GetWorkflowExecutionHistoryResponse = t.get_history_info(2).unwrap().into();

    let mut mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::ToTaskNum(1), ResponseType::OneTask(2)],
        mock_worker_client(),
    );
    mh.mock_client
        .expect_get_workflow_execution_history()
        .times(1)
        .returning(move |_, _, _| Ok(get_exec_resp.clone()));
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|cfg| {
        cfg.max_cached_workflows = 1;
        // Also verifies tying the WFT permit to the fetch request doesn't get us stuck
        cfg.max_outstanding_workflow_tasks = Some(1);
    });
    let worker = mock_worker(mock);

    let activation = worker.poll_workflow_activation().await.unwrap();
    assert_eq!(activation.history_length, 3);
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
        }]
    );
    // Force an eviction (before complete matters, so that we will be sure the eviction is queued
    // up before the next fake WFT is unlocked)
    worker.request_wf_eviction(
        &activation.run_id,
        "whatever",
        EvictionReason::LangRequested,
    );
    worker
        .complete_workflow_activation(WorkflowActivationCompletion::empty(&activation.run_id))
        .await
        .unwrap();
    // Handle the eviction, and the restart
    for i in 1..=2 {
        let activation = worker.poll_workflow_activation().await.unwrap();
        assert_eq!(activation.history_length, 3);
        if i == 1 {
            assert_matches!(
                activation.jobs.as_slice(),
                [WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
                }]
            );
        } else {
            assert_matches!(
                activation.jobs.as_slice(),
                [WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
                }]
            );
        }
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::empty(activation.run_id))
            .await
            .unwrap();
    }
    let activation = worker.poll_workflow_activation().await.unwrap();
    assert_eq!(activation.history_length, 7);
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
        }]
    );
    worker
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            activation.run_id,
            CompleteWorkflowExecution { result: None }.into(),
        ))
        .await
        .unwrap();
    assert_eq!(worker.outstanding_workflow_tasks().await, 0);
    worker.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn history_byte_size_and_can_suggestion_in_activation() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_we_signaled("sig", vec![]);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();
    t.modify_event(7, |he| {
        if let Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(ref mut attrs)) =
            he.attributes
        {
            attrs.suggest_continue_as_new = true;
            attrs.suggest_continue_as_new_reasons = vec![1, 2, 3, 4]
        }
    });

    let mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::ToTaskNum(1), ResponseType::OneTask(2)],
        mock_worker_client(),
    );
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|cfg| cfg.max_cached_workflows = 1);
    let worker = mock_worker(mock);

    let activation = worker.poll_workflow_activation().await.unwrap();
    // Test builder always does num events * 10
    assert_eq!(activation.history_size_bytes, 30);
    assert!(!activation.continue_as_new_suggested);
    worker
        .complete_workflow_activation(WorkflowActivationCompletion::empty(activation.run_id))
        .await
        .unwrap();
    let activation = worker.poll_workflow_activation().await.unwrap();
    assert_eq!(activation.history_size_bytes, 70);
    assert!(activation.continue_as_new_suggested);
    assert_eq!(activation.suggest_continue_as_new_reasons, vec![1, 2, 3, 4])
}

/// This test verifies that WFTs which come as replies to completing a WFT are properly delivered
/// via activation polling.
#[tokio::test]
async fn tasks_from_completion_are_delivered() {
    let wfid = "fake_wf_id";
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_we_signaled("sig", vec![]);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut mock = mock_worker_client();
    let complete_resp = RespondWorkflowTaskCompletedResponse {
        workflow_task: Some(hist_to_poll_resp(&t, wfid.to_owned(), 2.into()).resp),
        activity_tasks: vec![],
        reset_history_event_id: 0,
    };
    mock.expect_complete_workflow_task()
        .times(1)
        .returning(move |_, _| Ok(complete_resp.clone()));
    mock.expect_complete_workflow_task()
        .times(1)
        .returning(|_, _| Ok(Default::default()));
    let mut mock = single_hist_mock_sg(wfid, t, [1], mock, true);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 2);
    let core = mock_worker(mock);

    let wf_task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(wf_task.run_id))
        .await
        .unwrap();
    let wf_task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        wf_task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
        },]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        wf_task.run_id,
        vec![CompleteWorkflowExecution { result: None }.into()],
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn pagination_works_with_tasks_from_completion() {
    let wfid = "fake_wf_id";
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_we_signaled("sig", vec![]);
    t.add_workflow_task_scheduled_and_started();

    let mut mock = mock_worker_client();
    let mut needs_pag_resp = hist_to_poll_resp(&t, wfid.to_owned(), ResponseType::OneTask(2)).resp;
    needs_pag_resp.next_page_token = vec![1];
    let complete_resp = RespondWorkflowTaskCompletedResponse {
        workflow_task: Some(needs_pag_resp),
        ..Default::default()
    };
    mock.expect_complete_workflow_task()
        .times(1)
        .returning(move |_, _| Ok(complete_resp.clone()));
    mock.expect_complete_workflow_task()
        .times(1)
        .returning(|_, _| Ok(Default::default()));

    let get_exec_resp: GetWorkflowExecutionHistoryResponse =
        t.get_full_history_info().unwrap().into();
    mock.expect_get_workflow_execution_history()
        .returning(move |_, _, _| Ok(get_exec_resp.clone()))
        .times(1);

    let mut mock = single_hist_mock_sg(wfid, t, [1], mock, true);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 2);
    let core = mock_worker(mock);

    let wf_task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(wf_task.run_id))
        .await
        .unwrap();
    let wf_task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        wf_task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
        },]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        wf_task.run_id,
        vec![CompleteWorkflowExecution { result: None }.into()],
    ))
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn poll_faster_than_complete_wont_overflow_cache() {
    // Make workflow tasks for 5 different runs
    let tasks: Vec<_> = (1..=5)
        .map(|i| FakeWfResponses {
            wf_id: format!("wf-{i}"),
            hist: canned_histories::single_timer("1"),
            response_batches: vec![ResponseType::ToTaskNum(1)],
        })
        .collect();
    let mut mock_client = mock_worker_client();
    mock_client
        .expect_complete_workflow_task()
        .times(3)
        .returning(|_, _| Ok(Default::default()));
    let mut mock_cfg = MockPollCfg::new(tasks, true, 0);
    mock_cfg.mock_client = mock_client;
    let mut mock = build_mock_pollers(mock_cfg);
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 3;
        wc.max_outstanding_workflow_tasks = Some(3);
    });
    let core = mock_worker(mock);
    // Poll 4 times, completing once, such that max tasks are never exceeded
    let p1 = core.poll_workflow_activation().await.unwrap();
    let p2 = core.poll_workflow_activation().await.unwrap();
    let p3 = core.poll_workflow_activation().await.unwrap();
    for (i, p_res) in [&p1, &p2, &p3].into_iter().enumerate() {
        assert_matches!(
            &p_res.jobs[0].variant,
            Some(workflow_activation_job::Variant::InitializeWorkflow(sw))
            if sw.workflow_id == format!("wf-{}", i + 1)
        );
    }
    // Complete first task to free a wft slot. Cache size is at 3
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        p1.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    // Now we're at cache limit. We will poll for a task, discover it is for a new run, issue
    // an eviction, and buffer the new run task. However, the run we're trying to evict has pending
    // activations! Thus, we must complete them first before this poll will unblock, and then it
    // will unblock with the eviciton.
    let p4 = core.poll_workflow_activation();
    // Make sure the task gets buffered before we start the complete, so the LRU list is in the
    // expected order and what we expect to evict will be evicted.
    advance_fut!(p4);
    let p4 = async {
        let p4 = p4.await.unwrap();
        assert_matches!(
            &p4.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
            }]
        );
        p4
    };
    let p2_pending_completer = async {
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            p2.run_id,
            start_timer_cmd(1, Duration::from_secs(1)),
        ))
        .await
        .unwrap();
    };
    let (p4, _) = join!(p4, p2_pending_completer);
    assert_eq!(core.cached_workflows().await, 3);

    // This poll should also block until the eviction is actually completed
    let blocking_poll = async {
        let res = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            &res.jobs[0].variant,
            Some(workflow_activation_job::Variant::InitializeWorkflow(sw))
            if sw.workflow_id == format!("wf-{}", 4)
        );
        res
    };
    let complete_evict = async {
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(p4.run_id))
            .await
            .unwrap();
    };

    let (_p5, _) = join!(blocking_poll, complete_evict);
    assert_eq!(core.cached_workflows().await, 3);
    // The next poll will get an buffer a task for a new run, and generate an eviction for p3 but
    // that eviction cannot be obtained until we complete the existing outstanding task.
    let p6 = async {
        let p6 = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            p6.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::RemoveFromCache(_)),
            }]
        );
        p6
    };
    let completer = async {
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            p3.run_id,
            start_timer_cmd(1, Duration::from_secs(1)),
        ))
        .await
        .unwrap();
    };
    let (p6, _) = join!(p6, completer);
    let complete_evict = async {
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(p6.run_id))
            .await
            .unwrap();
    };
    let blocking_poll = async {
        // This poll will also block until the last eviction goes through, and when it does it'll
        // produce the final start workflow task
        let res = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            &res.jobs[0].variant,
            Some(workflow_activation_job::Variant::InitializeWorkflow(sw))
            if sw.workflow_id == "wf-5"
        );
    };

    join!(blocking_poll, complete_evict);
    // p5 outstanding and final poll outstanding -- hence one permit available
    assert_eq!(core.available_wft_permits(), Some(1));
    assert_eq!(core.cached_workflows().await, 3);
}

#[tokio::test]
async fn eviction_waits_until_replay_finished() {
    let wfid = "fake_wf_id";
    let t = canned_histories::long_sequential_timers(3);
    let mock = mock_worker_client();
    let mock = single_hist_mock_sg(wfid, t, [3], mock, true);
    let core = mock_worker(mock);

    let activation = core.poll_workflow_activation().await.unwrap();
    assert_eq!(activation.history_length, 3);
    // Immediately request eviction after getting start workflow
    core.request_workflow_eviction(&activation.run_id);
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        activation.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    let t1_fired = core.poll_workflow_activation().await.unwrap();
    assert_eq!(t1_fired.history_length, 8);
    assert_matches!(
        t1_fired.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        t1_fired.run_id,
        start_timer_cmd(2, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    let t2_fired = core.poll_workflow_activation().await.unwrap();
    assert_eq!(t2_fired.history_length, 13);
    assert_matches!(
        t2_fired.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        t2_fired.run_id,
        vec![CompleteWorkflowExecution { result: None }.into()],
    ))
    .await
    .unwrap();

    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn autocompletes_wft_no_work() {
    let wfid = "fake_wf_id";
    let activity_id = "1";

    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    let scheduled_event_id = t.add_activity_task_scheduled(activity_id);
    t.add_full_wf_task();
    t.add_we_signaled("sig1", vec![]);
    t.add_full_wf_task();
    let started_event_id = t.add_activity_task_started(scheduled_event_id);
    t.add_activity_task_completed(scheduled_event_id, started_event_id, Default::default());
    t.add_full_wf_task();
    let mock = mock_worker_client();
    let mut mock = single_hist_mock_sg(wfid, t, [1, 2, 3, 4], mock, true);
    mock.worker_cfg(|w| w.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        act.run_id,
        ScheduleActivity {
            seq: 1,
            activity_id: activity_id.to_string(),
            cancellation_type: ActivityCancellationType::Abandon as i32,
            ..default_act_sched()
        }
        .into(),
    ))
    .await
    .unwrap();
    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        act.run_id,
        RequestCancelActivity { seq: 1 }.into(),
    ))
    .await
    .unwrap();
    let act = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
        .await
        .unwrap();
    // The last task will autocomplete, and thus this will return shutdown since there is no more
    // work
    assert_matches!(
        core.poll_workflow_activation().await.unwrap_err(),
        PollError::ShutDown
    );

    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn no_race_acquiring_permits() {
    let wfid = "fake_wf_id";
    let mut mock_client = mock_manual_worker_client();
    // We need to allow two polls to happen by triggering two processing events in the workflow
    // stream, but then delivering the actual tasks after that
    let task_barr: &'static Barrier = Box::leak(Box::new(Barrier::new(2)));
    mock_client
        .expect_poll_workflow_task()
        .times(2)
        .returning(move |_, _| {
            let t = canned_histories::single_timer("1");
            let poll_resp = hist_to_poll_resp(&t, wfid.to_owned(), 2.into()).resp;
            async move {
                task_barr.wait().await;
                Ok(poll_resp.clone())
            }
            .boxed()
        });
    mock_client
        .expect_poll_workflow_task()
        .returning(move |_, _| async move { Ok(Default::default()) }.boxed());
    mock_client
        .expect_complete_workflow_task()
        .returning(|_, _| async move { Ok(Default::default()) }.boxed());

    let worker = Worker::new_test(
        test_worker_cfg()
            .max_outstanding_workflow_tasks(2_usize)
            .max_cached_workflows(0_usize)
            .build()
            .unwrap(),
        mock_client,
    );

    // Two polls in a row, both of which will get stuck on the barrier and are only allowed to
    // proceed after a call which will cause the workflow stream to process an event. Without the
    // fix, this would've meant the stream though it was OK to poll twice, but once the tasks
    // are received, it would find there was only one permit.
    let poll_1_f = async {
        let r = worker.poll_workflow_activation().await.unwrap();
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
                r.run_id,
                start_timer_cmd(1, Duration::from_secs(1)),
            ))
            .await
            .unwrap();
    };
    let poll_2_f = async {
        let r = worker.poll_workflow_activation().await.unwrap();
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
                r.run_id,
                start_timer_cmd(1, Duration::from_secs(1)),
            ))
            .await
            .unwrap();
    };
    let other_f = async {
        worker.cached_workflows().await;
        task_barr.wait().await;
        worker.cached_workflows().await;
        task_barr.wait().await;
    };
    join!(poll_1_f, poll_2_f, other_f);
    // Deal with eviction due to cache being full
    worker.handle_eviction().await;
    let r = worker.poll_workflow_activation().await.unwrap();
    worker
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            r.run_id,
            start_timer_cmd(1, Duration::from_secs(1)),
        ))
        .await
        .unwrap();
    let r = worker.poll_workflow_activation().await.unwrap();
    worker.complete_execution(&r.run_id).await;
    worker.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn continue_as_new_preserves_some_values() {
    let wfid = "fake_wf_id";
    let memo = HashMap::<String, Payload>::from([("enchi".to_string(), b"cat".into())]).into();
    let search = HashMap::<String, Payload>::from([("noisy".to_string(), b"kitty".into())]).into();
    let retry_policy = RetryPolicy {
        backoff_coefficient: 13.37,
        ..Default::default()
    };
    let mut wes_attrs = default_wes_attribs();
    wes_attrs.memo = Some(memo);
    wes_attrs.search_attributes = Some(search);
    wes_attrs.retry_policy = Some(retry_policy);
    let mut mock_client = mock_worker_client();
    let t = {
        let mut t = TestHistoryBuilder::default();
        t.add(wes_attrs.clone());
        t.add_full_wf_task();
        t
    };
    mock_client
        .expect_complete_workflow_task()
        .returning(move |mut c, _| {
            let cmd = c.commands.pop().unwrap().attributes.unwrap();
            if let Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(a) = cmd {
                assert_eq!(a.workflow_type.unwrap().name, "meow");
                assert_eq!(a.memo, wes_attrs.memo);
                assert_eq!(a.search_attributes, wes_attrs.search_attributes);
                assert_eq!(a.retry_policy, wes_attrs.retry_policy);
            } else {
                panic!("Wrong attributes type");
            }
            Ok(Default::default())
        });
    let mock = single_hist_mock_sg(wfid, t, vec![ResponseType::AllHistory], mock_client, true);
    let worker = mock_worker(mock);
    let r = worker.poll_workflow_activation().await.unwrap();
    worker
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            r.run_id,
            ContinueAsNewWorkflowExecution {
                workflow_type: "meow".to_string(),
                ..Default::default()
            }
            .into(),
        ))
        .await
        .unwrap();
    worker.drain_pollers_and_shutdown().await;
}

#[rstest]
#[tokio::test]
async fn ignorable_events_are_ok(#[values(true, false)] attribs_unset: bool) {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    let id = t.add(WorkflowPropertiesModifiedExternallyEventAttributes::default());
    t.modify_event(id, |e| {
        e.worker_may_ignore = true;
        // Ignorable events are ignored if we can't interpret the proto of either the event attribs
        // or proto - otherwise (this is the _may_ part of may ignore), we'll still try to process
        // it. That processing may ultimately still choose to do nothing, if we want to _explicitly_
        // ignore it.
        if attribs_unset {
            e.attributes = None;
        } else {
            e.event_type = EventType::Unspecified as i32;
        }
    });
    t.add_workflow_task_scheduled_and_started();

    let mock = mock_worker_client();
    let mock = single_hist_mock_sg("wheee", t, [ResponseType::AllHistory], mock, true);
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs[0].variant,
        Some(workflow_activation_job::Variant::InitializeWorkflow(_))
    );
}

#[tokio::test]
async fn fetching_to_continue_replay_works() {
    let mut mock_client = mock_worker_client();
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_full_wf_task(); // ends 7
    let mut need_fetch_resp =
        hist_to_poll_resp(&t, "wfid".to_owned(), ResponseType::AllHistory).resp;
    need_fetch_resp.next_page_token = vec![1];

    t.add_full_wf_task();
    t.add_we_signaled("hi", vec![]); // Need to make there be two complete WFTs
    t.add_full_wf_task(); // end 14
    let mut fetch_resp: GetWorkflowExecutionHistoryResponse =
        t.get_full_history_info().unwrap().into();
    // And indicate that even *more* needs to be fetched after this, so we see a request for the
    // next page happen.
    fetch_resp.next_page_token = vec![2];

    let timer_started_event_id = t.add_by_type(EventType::TimerStarted);
    t.add_timer_fired(timer_started_event_id, "1".to_string());
    t.add_full_wf_task();
    let final_fetch_resp: GetWorkflowExecutionHistoryResponse =
        t.get_full_history_info().unwrap().into();

    let tasks = vec![
        ResponseType::ToTaskNum(1),
        ResponseType::Raw(need_fetch_resp),
    ];
    mock_client
        .expect_get_workflow_execution_history()
        .returning(move |_, _, _| Ok(fetch_resp.clone()))
        .times(1);
    mock_client
        .expect_get_workflow_execution_history()
        .returning(move |_, _, _| Ok(final_fetch_resp.clone()))
        .times(1);
    let mut mock = single_hist_mock_sg("wfid", t, tasks, mock_client, true);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 10);
    let core = mock_worker(mock);
    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs[0].variant,
        Some(workflow_activation_job::Variant::InitializeWorkflow(_))
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
        .await
        .unwrap();
    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        act.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::FireTimer(_)),
        }]
    );
}

#[rstest]
#[case::page_returned(false, false)]
#[case::fetch_failed(true, false)]
#[case::retry_still_replaying(false, true)]
#[tokio::test]
async fn ignores_reload_for_timed_out_task_after_retry_advances_cache(
    #[case] fetch_failed: bool,
    #[case] retry_still_replaying: bool,
) {
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_full_wf_task();
    history.add_we_signaled("before-timeout", vec![]);
    history.add_workflow_task_scheduled_and_started();
    let stale = hist_to_poll_resp(&history, "wfid", ResponseType::OneTask(2)).resp;
    history.add_workflow_task_timed_out();
    history.add_we_signaled("after-timeout", vec![]);
    history.add_workflow_task_scheduled_and_started();
    let retry = hist_to_poll_resp(&history, "wfid", ResponseType::ToTaskNum(2)).resp;
    history.add_workflow_task_completed();
    history.add_full_wf_task();
    history.add_we_signaled("from-reload", vec![]);
    history.add_full_wf_task();
    history.add_we_signaled("live-task", vec![]);
    let mut first_page: GetWorkflowExecutionHistoryResponse =
        history.get_full_history_info().unwrap().into();
    first_page.next_page_token = vec![1];
    history.add_workflow_task_scheduled_and_started();
    let live = hist_to_poll_resp(&history, "wfid", ResponseType::AllHistory).resp;

    let reload_started = Arc::new(Notify::new());
    let (release_reload, release_reload_rx) = oneshot::channel();
    let (poll_live, poll_live_rx) = oneshot::channel();
    let extra_page = Arc::new(Notify::new());
    let mut client = mock_manual_worker_client();
    client
        .expect_get_workflow_execution_history()
        .times(1)
        .withf(|_, _, token| token.is_empty())
        .return_once({
            let reload_started = reload_started.clone();
            move |_, _, _| {
                async move {
                    reload_started.notify_one();
                    release_reload_rx.await.unwrap();
                    if fetch_failed {
                        Err(tonic::Status::unavailable("history fetch failed"))
                    } else {
                        Ok(first_page)
                    }
                }
                .boxed()
            }
        });
    client
        .expect_get_workflow_execution_history()
        .withf(|_, _, token| !token.is_empty())
        .returning({
            let extra_page = extra_page.clone();
            move |_, _, _| {
                extra_page.notify_one();
                futures_util::future::pending().boxed()
            }
        });
    let retry_token = retry.task_token.clone();
    let live_token = live.task_token.clone();
    client
        .expect_complete_workflow_task()
        .times(2)
        .returning(move |request, _| {
            let token = request.task_token.into_inner();
            assert!(token == retry_token || token == live_token);
            async { Ok(Default::default()) }.boxed()
        });
    client.expect_fail_workflow_task().never();

    let polls = stream::iter([stale])
        .chain(stream::once(async move {
            reload_started.notified().await;
            retry
        }))
        .chain(stream::once(async move {
            poll_live_rx.await.unwrap();
            live
        }))
        .chain(stream::pending());
    let mut mocks = MocksHolder::from_wft_stream(client, polls);
    mocks.worker_cfg(|cfg| {
        cfg.max_cached_workflows = 2;
        cfg.max_outstanding_workflow_tasks = Some(2);
        cfg.fetching_concurrency = 2;
    });
    let core = mock_worker(mocks);
    time::timeout(Duration::from_secs(5), async {
        let reply_on_signal = |activation: &WorkflowActivation| {
            assert!(activation.jobs.iter().all(|j| {
                matches!(
                    j.variant,
                    Some(workflow_activation_job::Variant::SignalWorkflow(_))
                )
            }));
        };
        let discard_reload = async |release: oneshot::Sender<()>, free_slots| {
            assert_eq!(core.available_wft_permits(), Some(free_slots - 1));
            release.send(()).unwrap();
            // The stale reload must release its slot before the new task can mask the race.
            tokio::select! {
                _ = extra_page.notified() => panic!("the stale reload requested another history page"),
                activation = core.poll_workflow_activation() => {
                    panic!("the stale reload produced an activation: {activation:?}");
                }
                _ = async {
                    while core.available_wft_permits() != Some(free_slots) {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }
        };

        let init = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            init.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
            }]
        );
        let release_reload = if retry_still_replaying {
            discard_reload(release_reload, 1).await;
            None
        } else {
            Some(release_reload)
        };
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(init.run_id))
            .await
            .unwrap();
        poll_and_reply(
            &core,
            NonSticky,
            &[gen_assert_and_reply(&reply_on_signal, vec![])],
        )
        .await;
        if let Some(release) = release_reload {
            discard_reload(release, 2).await;
        }
        assert_eq!(core.cached_workflows().await, 1);
        poll_live.send(()).unwrap();
        poll_and_reply(
            &core,
            NonSticky,
            &[
                gen_assert_and_reply(&reply_on_signal, vec![]),
                gen_assert_and_reply(&reply_on_signal, vec![]),
            ],
        )
        .await;
    })
    .await
    .expect("the discarded reload must release its slot and leave the cached run usable");
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn fetching_error_evicts_wf() {
    let mut mock_client = mock_worker_client();
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_completed();
    let mut need_fetch_resp =
        hist_to_poll_resp(&t, "wfid".to_owned(), ResponseType::AllHistory).resp;
    need_fetch_resp.next_page_token = vec![1];
    let tasks = vec![
        ResponseType::ToTaskNum(1),
        ResponseType::Raw(need_fetch_resp),
    ];
    mock_client
        .expect_get_workflow_execution_history()
        .returning(move |_, _, _| Err(tonic::Status::not_found("Ahh broken")))
        .times(1);
    let mut mock = single_hist_mock_sg("wfid", t, tasks, mock_client, true);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 10);
    let core = mock_worker(mock);
    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs[0].variant,
        Some(workflow_activation_job::Variant::InitializeWorkflow(_))
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
        .await
        .unwrap();
    let evict_act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        evict_act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(r)),
        }] => r.message.contains("Fetching history failed")
    );
}

/// This test verifies that if we fail to fetch a page during a completion, that we don't get stuck
/// in the complete waiting for the completion to finish.
#[tokio::test]
async fn ensure_fetching_fail_during_complete_sends_task_failure() {
    let wfid = "fake_wf_id";
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task(); // started 3
    t.add_we_signaled("sig1", vec![]);
    t.add_full_wf_task(); // started 7

    // Need a command event after here so the paginator will know it has two complete WFTs and
    // processing can begin before needing to fetch again
    t.add_by_type(EventType::TimerStarted);
    t.add_full_wf_task(); // started 11
    t.add_workflow_execution_completed();

    let mut first_poll = hist_to_poll_resp(&t, wfid, ResponseType::OneTask(4)).resp;
    // History is partial so fetch will happen. We have to lie here and make up a previous started
    // which really makes no sense, otherwise the paginator eagerly fetches and will fail before we
    // ever start anything -- which is good -- but this test wants to make sure a fetching failure
    // during a completion is handled correctly. That may no longer actually be a thing that can
    // happen.
    first_poll.previous_started_event_id = 0;
    first_poll.started_event_id = 11;

    let mut next_page: GetWorkflowExecutionHistoryResponse =
        t.get_full_history_info().unwrap().into();
    let events = &mut next_page.history.as_mut().unwrap().events;
    let later_event = events.remove(9);
    events.truncate(9);
    next_page.next_page_token = vec![2];

    let mut mock = mock_worker_client();
    mock.expect_get_workflow_execution_history()
        .returning(move |_, _, token| {
            assert!(token.is_empty());
            Ok(next_page.clone())
        })
        .times(1);
    // Keep fetching after appending an event to the unread prefix.
    mock.expect_get_workflow_execution_history()
        .times(1)
        .return_once(move |_, _, token| {
            assert_eq!(token, [2]);
            Ok(GetWorkflowExecutionHistoryResponse {
                history: Some(History {
                    events: vec![later_event],
                }),
                next_page_token: vec![3],
                ..Default::default()
            })
        });
    mock.expect_get_workflow_execution_history()
        .returning(move |_, _, token| {
            assert_eq!(token, [3]);
            Err(tonic::Status::not_found("Ahh broken"))
        })
        .times(1);
    mock.expect_fail_workflow_task()
        .returning(|task, _, _| {
            assert_eq!(task.resource_id, "workflow:fake_wf_id");
            Ok(Default::default())
        })
        .times(1);

    let mut mock = single_hist_mock_sg(wfid, t, [ResponseType::Raw(first_poll)], mock, true);
    mock.make_wft_stream_interminable();
    mock.worker_cfg(|wc| wc.max_cached_workflows = 2);
    let core = mock_worker(mock);

    let wf_task = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(wf_task.run_id))
        .await
        .unwrap();

    let wf_task = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        wf_task.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(c)),
        }] if c.message.contains("Fetching history")
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(wf_task.run_id))
        .await
        .unwrap();

    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn lang_internal_flags() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.set_flags_first_wft(&[], &[1]);
    t.add_we_signaled("sig1", vec![]);
    t.add_full_wf_task();
    t.set_flags_last_wft(&[], &[2]);
    t.add_we_signaled("sig2", vec![]);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::ToTaskNum(2), ResponseType::AllHistory],
        mock_worker_client(),
    );
    mh.completion_mock_fn = Some(Box::new(|c| {
        assert_matches!(c.sdk_metadata.lang_used_flags.as_slice(), &[2]);
        Ok(Default::default())
    }));
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(act.available_internal_flags.as_slice(), [1]);
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
        .await
        .unwrap();

    let act = core.poll_workflow_activation().await.unwrap();
    let mut completion = WorkflowActivationCompletion::empty(act.run_id);
    completion.add_internal_flags(2);
    core.complete_workflow_activation(completion).await.unwrap();

    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(act.available_internal_flags.as_slice(), [1, 2]);
    core.complete_execution(&act.run_id).await;
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn lang_internal_flag_with_update() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.set_flags_last_wft(
        &[
            CoreInternalFlags::IdAndTypeDeterminismChecks,
            CoreInternalFlags::UpsertSearchAttributeOnPatch,
        ],
        &[1],
    );
    let updid = t.add_update_accepted("upd1", "upd");
    t.add_update_completed(updid);
    t.add_workflow_execution_completed();

    let mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::AllHistory],
        mock_worker_client(),
    );
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
            },
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::DoUpdate(_)),
            },
        ]
    );
    assert_matches!(act.available_internal_flags.as_slice(), [1]);
    let mut completion = WorkflowActivationCompletion::from_cmds(
        act.run_id,
        vec![
            UpdateResponse {
                protocol_instance_id: "upd1".to_string(),
                response: Some(Response::Accepted(())),
            }
            .into(),
            UpdateResponse {
                protocol_instance_id: "upd1".to_string(),
                response: Some(Response::Completed(Default::default())),
            }
            .into(),
            CompleteWorkflowExecution { result: None }.into(),
        ],
    );
    completion.add_internal_flags(1);
    core.complete_workflow_activation(completion).await.unwrap();
}

// Legacy flags are recorded eagerly; chunking mode is selected on the first completion.
#[tokio::test]
async fn core_internal_flags() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();

    let mut mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::ToTaskNum(1)],
        mock_worker_client(),
    );
    mh.completion_mock_fn = Some(Box::new(move |c| {
        let mut expected = HashSet::from([
            CoreInternalFlags::IdAndTypeDeterminismChecks as u32,
            CoreInternalFlags::UpsertSearchAttributeOnPatch as u32,
            CoreInternalFlags::MoveTerminalCommands as u32,
            CoreInternalFlags::NexusOperationDeterminismChecks as u32,
        ]);
        if cfg!(feature = "disable_workflow_task_chunking")
            && CoreInternalFlags::DisableWorkflowTaskChunking.allows_new_adoption()
        {
            expected.insert(CoreInternalFlags::DisableWorkflowTaskChunking as u32);
        }
        assert_eq!(
            c.sdk_metadata
                .core_used_flags
                .iter()
                .copied()
                .collect::<HashSet<_>>(),
            expected
        );
        Ok(Default::default())
    }));
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();
    core.complete_execution(&act.run_id).await;
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn post_terminal_commands_are_retained_when_not_replaying() {
    // History contains a non-terminal command (N) followed by the terminal
    // command (T). The test establishes that, when lang completes an activation
    // with [T, N], core emits commands [N, T].
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_timer_started("1".to_string());
    t.add_workflow_execution_completed();

    let commands_sent_by_lang = vec![
        CompleteWorkflowExecution { result: None }.into(),
        start_timer_cmd(1, Duration::from_secs(1)),
    ];
    let expected_command_types_emitted = Some(vec![
        CommandType::StartTimer,
        CommandType::CompleteWorkflowExecution,
    ]);
    _do_post_terminal_commands_test(
        commands_sent_by_lang,
        [ResponseType::ToTaskNum(1)],
        expected_command_types_emitted,
        t,
    )
    .await
}

#[tokio::test]
async fn post_terminal_commands_are_retained_when_replaying_and_flag_set() {
    // History contains a non-terminal command (N) followed by the terminal
    // command (T), with the MoveTerminalCommands flag set in the last WFT The
    // test establishes that, when core replays this history, it is consistent
    // with lang completing an activation with [T, N].
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_timer_started("1".to_string());
    t.add_workflow_execution_completed();
    t.set_flags_last_wft(&[CoreInternalFlags::MoveTerminalCommands], &[]);

    let commands_sent_by_lang = vec![
        CompleteWorkflowExecution { result: None }.into(),
        start_timer_cmd(1, Duration::from_secs(1)),
    ];

    _do_post_terminal_commands_test(commands_sent_by_lang, [ResponseType::AllHistory], None, t)
        .await
}

#[tokio::test]
async fn post_terminal_commands_are_not_retained_when_replaying_and_flag_not_set() {
    // History contains the terminal command (T) preceded immediately by
    // WFTCompleted, i.e. without any intervening non-terminal command (N), and
    // the MoveTerminalCommands flag is not set. The test establishes that when
    // core replays this history, it is consistent with lang completing an
    // activation with [T, N].
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let commands_sent_by_lang = vec![
        CompleteWorkflowExecution { result: None }.into(),
        start_timer_cmd(1, Duration::from_secs(1)),
    ];

    _do_post_terminal_commands_test(commands_sent_by_lang, [ResponseType::AllHistory], None, t)
        .await
}

async fn _do_post_terminal_commands_test(
    commands_sent_by_lang: Vec<workflow_command::Variant>,
    response_types: impl IntoIterator<Item = impl Into<ResponseType>>,
    expected_command_types: Option<Vec<CommandType>>,
    t: TestHistoryBuilder,
) {
    let mut mh =
        MockPollCfg::from_resp_batches("fake_wf_id", t, response_types, mock_worker_client());
    if let Some(expected_command_types) = expected_command_types {
        mh.num_expected_completions = Some(TimesRange::from(1));
        mh.completion_mock_fn = Some(Box::new(move |c| {
            let command_types: Vec<_> = c.commands.iter().map(|c| c.command_type()).collect();
            assert_eq!(command_types, expected_command_types);
            Ok(Default::default())
        }));
    } else {
        mh.num_expected_completions = Some(TimesRange::from(0));
    }
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();

    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        act.run_id,
        commands_sent_by_lang,
    ))
    .await
    .unwrap();

    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn jobless_replay_fetch_preserves_patch_lookahead() {
    let patch_id = "late-patch";
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_full_wf_task();
    // A recorded command keeps initialization separate from the jobless task.
    history.add_timer_started("1".to_owned());
    history.add_workflow_task_scheduled_and_started();
    let stale = hist_to_poll_resp(&history, "wfid", ResponseType::OneTask(2)).resp;
    history.add_workflow_task_timed_out();
    history.add_full_wf_task();
    history.add_we_signaled("after-page", vec![]);
    history.add_full_wf_task();
    // The marker follows the last task boundary retained in the first history update.
    history.add_has_change_marker(patch_id, false);
    let page_end = history.add_timer_started("2".to_owned());
    history.add_workflow_task_scheduled_and_started();

    let mut first_page: GetWorkflowExecutionHistoryResponse =
        history.get_full_history_info().unwrap().into();
    first_page.next_page_token = vec![1];
    let second_events = first_page
        .history
        .as_mut()
        .unwrap()
        .events
        .split_off(page_end.try_into().unwrap());

    let mut client = mock_worker_client();
    client
        .expect_get_workflow_execution_history()
        .times(1)
        .return_once(move |_, _, token| {
            assert!(token.is_empty());
            Ok(first_page)
        });
    client
        .expect_get_workflow_execution_history()
        .times(1)
        .return_once(move |_, _, token| {
            assert_eq!(token, [1]);
            Ok(GetWorkflowExecutionHistoryResponse {
                history: Some(History {
                    events: second_events,
                }),
                ..Default::default()
            })
        });
    client
        .expect_complete_workflow_task()
        .times(1)
        .returning(|_, _| Err(tonic::Status::not_found("stale task expired")));
    let core = mock_worker(MocksHolder::from_wft_stream(
        client,
        stream::iter([stale]).chain(stream::pending()),
    ));

    let initial = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        initial.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();

    let resumed = time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
        .await
        .expect("run A must resume replay after its fetch")
        .unwrap();
    assert!(resumed.is_replaying);
    assert_matches!(
        resumed.jobs.as_slice(),
        [
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::NotifyHasPatch(patch)),
            },
            WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::SignalWorkflow(signal)),
            },
        ] if patch.patch_id == patch_id && signal.signal_name == "after-page"
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        resumed.run_id,
        vec![
            SetPatchMarker {
                patch_id: patch_id.to_owned(),
                deprecated: false,
            }
            .into(),
            start_timer_cmd(2, Duration::from_secs(1)),
        ],
    ))
    .await
    .unwrap();
    core.handle_eviction().await;
    core.drain_pollers_and_shutdown().await;
}

const GATED_REPLAY_PATCH_ID: &str = "late-patch";

fn mock_gated_jobless_replay(
    client: &mut MockManualWorkerClient,
    workflow_id: &str,
    fetch_failed: bool,
) -> (
    PollWorkflowTaskQueueResponse,
    Arc<Notify>,
    oneshot::Sender<()>,
) {
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_full_wf_task();
    history.add_timer_started("1".to_owned());
    history.add_workflow_task_scheduled_and_started();
    let stale = hist_to_poll_resp(&history, workflow_id, ResponseType::OneTask(2)).resp;
    history.add_workflow_task_timed_out();
    history.add_full_wf_task();
    history.add_we_signaled("after-page", vec![]);
    history.add_full_wf_task();
    history.add_has_change_marker(GATED_REPLAY_PATCH_ID, false);
    let page_end = history.add_timer_started("2".to_owned());
    history.add_workflow_task_scheduled_and_started();

    let mut first_page: GetWorkflowExecutionHistoryResponse =
        history.get_full_history_info().unwrap().into();
    first_page.next_page_token = vec![1];
    let second_events = first_page
        .history
        .as_mut()
        .unwrap()
        .events
        .split_off(page_end.try_into().unwrap());

    let page_requested = Arc::new(Notify::new());
    let (release_page, release_page_rx) = oneshot::channel();
    let workflow_id = workflow_id.to_owned();
    let first_page_workflow_id = workflow_id.clone();
    client
        .expect_get_workflow_execution_history()
        .times(1)
        .withf(move |id, _, token| *id == first_page_workflow_id && token.is_empty())
        .return_once(move |_, _, _| async move { Ok(first_page) }.boxed());
    client
        .expect_get_workflow_execution_history()
        .times(1)
        .withf(move |id, _, token| *id == workflow_id && *token == [1])
        .return_once({
            let page_requested = page_requested.clone();
            move |_, _, _| {
                async move {
                    page_requested.notify_one();
                    release_page_rx
                        .await
                        .map_err(|_| tonic::Status::cancelled("test dropped the page gate"))?;
                    if fetch_failed {
                        return Err(tonic::Status::unavailable("history fetch failed"));
                    }
                    Ok(GetWorkflowExecutionHistoryResponse {
                        history: Some(History {
                            events: second_events,
                        }),
                        ..Default::default()
                    })
                }
                .boxed()
            }
        });

    (stale, page_requested, release_page)
}

#[rstest]
#[case::page_returned(false, false)]
#[case::fetch_failed(true, false)]
#[case::shutdown_page_returned(false, true)]
#[case::shutdown_fetch_failed(true, true)]
#[tokio::test]
async fn jobless_replay_fetch_does_not_hold_other_runs_activations(
    #[case] fetch_failed: bool,
    #[case] shutdown_during_fetch: bool,
) {
    let mut client = mock_manual_worker_client();
    let (stale, page_requested, release_page) =
        mock_gated_jobless_replay(&mut client, "wfid", fetch_failed);
    let replaying_run_id = stale.workflow_execution.as_ref().unwrap().run_id.clone();

    let mut other_history = TestHistoryBuilder::default();
    other_history.add_by_type(EventType::WorkflowExecutionStarted);
    other_history.add_workflow_task_scheduled_and_started();
    let other = hist_to_poll_resp(&other_history, "other", ResponseType::AllHistory).resp;
    let other_run_id = other.workflow_execution.as_ref().unwrap().run_id.clone();
    let other_token = other.task_token.clone();

    client
        .expect_complete_workflow_task()
        .times(if fetch_failed { 1 } else { 2 })
        .returning(move |request, _| {
            let is_other = request.task_token.into_inner() == other_token;
            async move {
                if is_other || shutdown_during_fetch {
                    Ok(Default::default())
                } else {
                    Err(tonic::Status::not_found("stale task expired"))
                }
            }
            .boxed()
        });
    client
        .expect_fail_workflow_task()
        .times(usize::from(fetch_failed))
        .returning(|_, cause, _| {
            assert_eq!(
                cause,
                WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
            );
            async { Ok(Default::default()) }.boxed()
        });

    let polls = stream::iter([stale])
        .chain(stream::once(async move {
            page_requested.notified().await;
            other
        }))
        .chain(stream::pending());
    let mut mocks = MocksHolder::from_wft_stream(client, polls);
    mocks.worker_cfg(|cfg| {
        cfg.max_cached_workflows = 2;
        cfg.max_outstanding_workflow_tasks = Some(2);
        cfg.evict_cached_workflows_on_shutdown = shutdown_during_fetch;
    });
    let core = mock_worker(mocks);

    let initial = core.poll_workflow_activation().await.unwrap();
    assert_eq!(initial.run_id, replaying_run_id);
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        initial.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();

    let other_act = time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
        .await
        .expect("the other run's activation must not wait on the replaying run's page fetch")
        .unwrap();
    assert_eq!(other_act.run_id, other_run_id);
    time::timeout(
        Duration::from_secs(5),
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            other_act.run_id,
            start_timer_cmd(1, Duration::from_secs(1)),
        )),
    )
    .await
    .expect("the other run must complete while replay is fetching history")
    .unwrap();

    if shutdown_during_fetch {
        core.initiate_shutdown();
        let idle_eviction = time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
            .await
            .expect("shutdown must evict the idle run while replay is fetching history")
            .unwrap();
        assert_eq!(idle_eviction.run_id, other_run_id);
        assert_matches!(
            idle_eviction.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
            }] if rfc.reason() == EvictionReason::WorkerShutdown
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(
            idle_eviction.run_id,
        ))
        .await
        .unwrap();
        assert_eq!(core.cached_workflows().await, 1);
        let poll = core.poll_workflow_activation();
        tokio::pin!(poll);
        assert!(futures_util::poll!(&mut poll).is_pending());
    }
    release_page.send(()).unwrap();

    if !fetch_failed {
        let resumed = time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
            .await
            .expect("replay must resume when the history fetch completes")
            .unwrap();
        assert_eq!(resumed.run_id, replaying_run_id);
        assert!(resumed.is_replaying);
        assert_matches!(
            resumed.jobs.as_slice(),
            [
                WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::NotifyHasPatch(patch)),
                },
                WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::SignalWorkflow(signal)),
                },
            ] if patch.patch_id == GATED_REPLAY_PATCH_ID && signal.signal_name == "after-page"
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            resumed.run_id,
            vec![
                SetPatchMarker {
                    patch_id: GATED_REPLAY_PATCH_ID.to_owned(),
                    deprecated: false,
                }
                .into(),
                start_timer_cmd(2, Duration::from_secs(1)),
            ],
        ))
        .await
        .unwrap();
    }

    let eviction = time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
        .await
        .expect("the replaying run must be evicted after the fetch")
        .unwrap();
    assert_eq!(eviction.run_id, replaying_run_id);
    let eviction_reason = match (fetch_failed, shutdown_during_fetch) {
        (true, _) => EvictionReason::PaginationOrHistoryFetch,
        (false, true) => EvictionReason::WorkerShutdown,
        (false, false) => EvictionReason::TaskNotFound,
    };
    assert_matches!(
        eviction.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::RemoveFromCache(rfc)),
        }] if rfc.reason() == eviction_reason
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(eviction.run_id))
        .await
        .unwrap();
    time::timeout(Duration::from_secs(5), core.drain_pollers_and_shutdown())
        .await
        .expect("shutdown must finish after replay and eviction are drained");
}

#[tokio::test]
async fn jobless_replay_autocompletions_resume_in_fetch_completion_order() {
    let mut client = mock_manual_worker_client();
    let (first, first_page_requested, release_first_page) =
        mock_gated_jobless_replay(&mut client, "first", false);
    let (second, second_page_requested, release_second_page) =
        mock_gated_jobless_replay(&mut client, "second", false);
    let first_run_id = first.workflow_execution.as_ref().unwrap().run_id.clone();
    let second_run_id = second.workflow_execution.as_ref().unwrap().run_id.clone();
    assert_ne!(first_run_id, second_run_id);
    client
        .expect_complete_workflow_task()
        .times(2)
        .returning(|_, _| async { Err(tonic::Status::not_found("stale task expired")) }.boxed());

    let polls = stream::iter([first])
        .chain(stream::once(async move {
            first_page_requested.notified().await;
            second
        }))
        .chain(stream::pending());
    let mut mocks = MocksHolder::from_wft_stream(client, polls);
    mocks.worker_cfg(|cfg| {
        cfg.max_cached_workflows = 2;
        cfg.max_outstanding_workflow_tasks = Some(2);
        cfg.fetching_concurrency = 2;
    });
    let core = mock_worker(mocks);

    for run_id in [&first_run_id, &second_run_id] {
        let initial = time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
            .await
            .expect("each run must receive its initial activation")
            .unwrap();
        assert_eq!(&initial.run_id, run_id);
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            initial.run_id,
            start_timer_cmd(1, Duration::from_secs(1)),
        ))
        .await
        .unwrap();
    }

    let mut poll = Box::pin(core.poll_workflow_activation());
    time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = second_page_requested.notified() => {}
            activation = &mut poll => panic!("unexpected activation before either page was released: {activation:?}"),
        }
    })
    .await
    .expect("both runs must have a pending page fetch");

    release_second_page.send(()).unwrap();
    let second_resumed = time::timeout(Duration::from_secs(5), poll)
        .await
        .expect("the second run must resume while the first page is still pending")
        .unwrap();
    assert_eq!(second_resumed.run_id, second_run_id);

    release_first_page.send(()).unwrap();
    let first_resumed = time::timeout(Duration::from_secs(5), core.poll_workflow_activation())
        .await
        .expect("the first run must resume when its page becomes ready")
        .unwrap();
    assert_eq!(first_resumed.run_id, first_run_id);

    for resumed in [second_resumed, first_resumed] {
        assert!(resumed.is_replaying);
        assert_matches!(
            resumed.jobs.as_slice(),
            [
                WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::NotifyHasPatch(patch)),
                },
                WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::SignalWorkflow(signal)),
                },
            ] if patch.patch_id == GATED_REPLAY_PATCH_ID && signal.signal_name == "after-page"
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            resumed.run_id,
            vec![
                SetPatchMarker {
                    patch_id: GATED_REPLAY_PATCH_ID.to_owned(),
                    deprecated: false,
                }
                .into(),
                start_timer_cmd(2, Duration::from_secs(1)),
            ],
        ))
        .await
        .unwrap();
    }

    time::timeout(Duration::from_secs(5), core.drain_pollers_and_shutdown())
        .await
        .expect("shutdown must finish after both runs are drained");
}

#[tokio::test]
async fn paginated_replay_runs_cancellation_activation_before_advancing() {
    let mut history = TestHistoryBuilder::default();
    history.add_by_type(EventType::WorkflowExecutionStarted);
    history.add_full_wf_task();
    let scheduled = history.add_activity_task_scheduled("1");
    history.add_activity_task_started(scheduled);
    history.add_we_signaled("stale", vec![]);
    history.add_workflow_task_scheduled_and_started();
    let stale = hist_to_poll_resp(&history, "wfid", ResponseType::OneTask(2)).resp;
    history.add_workflow_task_timed_out();
    history.add_we_signaled("cancel", vec![]);
    history.add_full_wf_task();
    history.add_activity_task_cancel_requested(scheduled);
    history.add_timer_started("1".to_owned());
    history.add_we_signaled("after", vec![]);
    history.add_full_wf_task();
    let page_end = history.add_timer_started("2".to_owned());
    history.add_workflow_task_scheduled_and_started();
    let mut first_page: GetWorkflowExecutionHistoryResponse =
        history.get_full_history_info().unwrap().into();
    let rest = first_page
        .history
        .as_mut()
        .unwrap()
        .events
        .split_off(page_end.try_into().unwrap());
    first_page.next_page_token = vec![1];
    let mut pages = VecDeque::from([
        first_page,
        GetWorkflowExecutionHistoryResponse {
            history: Some(History { events: rest }),
            ..Default::default()
        },
    ]);
    let mut client = mock_worker_client();
    client
        .expect_get_workflow_execution_history()
        .times(2)
        .returning(move |_, _, _| Ok(pages.pop_front().unwrap()));
    client
        .expect_fail_workflow_task()
        .returning(|_, _, failure| panic!("valid cancellation replay failed: {failure:?}"));
    client
        .expect_complete_workflow_task()
        .times(1)
        .returning(|_, _| Err(tonic::Status::not_found("stale task expired")));
    let core = mock_worker(MocksHolder::from_wft_stream(
        client,
        stream::iter([stale]).chain(stream::pending()),
    ));
    let initial = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        initial.run_id,
        ScheduleActivity {
            seq: 1,
            activity_id: "1".to_owned(),
            cancellation_type: ActivityCancellationType::TryCancel as i32,
            ..default_act_sched()
        }
        .into(),
    ))
    .await
    .unwrap();
    let cancel = core.poll_workflow_activation().await.unwrap();
    assert!(cancel.jobs.iter().any(|job| matches!(&job.variant, Some(workflow_activation_job::Variant::SignalWorkflow(signal)) if signal.signal_name == "cancel")));
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        cancel.run_id,
        RequestCancelActivity { seq: 1 }.into(),
    ))
    .await
    .unwrap();
    let resolution = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        resolution.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(
                ResolveActivity {
                    seq: 1,
                    result: Some(ActivityResolution {
                        status: Some(activity_resolution::Status::Cancelled(_))
                    }),
                    ..
                }
            )),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        resolution.run_id,
        start_timer_cmd(1, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    let after = core.poll_workflow_activation().await.unwrap();
    assert_matches!(after.jobs.as_slice(), [WorkflowActivationJob { variant: Some(workflow_activation_job::Variant::SignalWorkflow(signal)) }] if signal.signal_name == "after");
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        after.run_id,
        start_timer_cmd(2, Duration::from_secs(1)),
    ))
    .await
    .unwrap();
    core.handle_eviction().await;
    core.drain_pollers_and_shutdown().await;
}

// Lang expects to always see jobs in this order:
//   patches, signals, everything else, queries
#[tokio::test]
async fn jobs_are_in_appropriate_order() {
    let p1 = "patchy-mc-patchface";
    let p2 = "enchi-the-kitty";
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_has_change_marker(p1, false);
    let timer_started_event_id = t.add_by_type(EventType::TimerStarted);
    t.add_timer_fired(timer_started_event_id, "1".to_string());
    t.add_we_signaled("yummy-salmon", vec![]);
    t.add_full_wf_task();
    t.add_has_change_marker(p2, false);
    t.add_workflow_execution_completed();

    let mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [ResponseType::AllHistory],
        mock_worker_client(),
    );
    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs[0].variant.as_ref().unwrap(),
        workflow_activation_job::Variant::InitializeWorkflow(_)
    );
    assert_matches!(
        act.jobs[1].variant.as_ref().unwrap(),
        workflow_activation_job::Variant::NotifyHasPatch(_)
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        act.run_id,
        vec![
            SetPatchMarker {
                patch_id: p1.to_string(),
                deprecated: false,
            }
            .into(),
            start_timer_cmd(1, Duration::from_secs(1)),
        ],
    ))
    .await
    .unwrap();
    let act = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs[0].variant.as_ref().unwrap(),
        workflow_activation_job::Variant::NotifyHasPatch(_)
    );
    assert_matches!(
        act.jobs[1].variant.as_ref().unwrap(),
        workflow_activation_job::Variant::SignalWorkflow(_)
    );
    assert_matches!(
        act.jobs[2].variant.as_ref().unwrap(),
        workflow_activation_job::Variant::FireTimer(_)
    );
}

#[tokio::test]
async fn poller_wont_run_ahead_of_task_slots() {
    let popped_tasks = Arc::new(AtomicUsize::new(0));
    let ptc = popped_tasks.clone();
    let mut bunch_of_first_tasks = (1..50).map(move |i| {
        ptc.fetch_add(1, Ordering::Relaxed);
        hist_to_poll_resp(
            &canned_histories::single_timer(&format!("{i}")),
            format!("wf-{i}"),
            1.into(),
        )
        .resp
    });
    let mut mock_client = mock_worker_client();
    mock_client
        .expect_poll_workflow_task()
        .returning(move |_, _| Ok(bunch_of_first_tasks.next().unwrap()));
    mock_client
        .expect_complete_workflow_task()
        .returning(|_, _| Ok(Default::default()));

    let worker = Worker::new_test(
        {
            let mut cfg = test_worker_cfg().build().unwrap();
            cfg.max_cached_workflows = 10_usize;
            cfg.max_outstanding_workflow_tasks = Some(10_usize);
            cfg.workflow_task_poller_behavior = Some(PollerBehavior::SimpleMaximum(10_usize));
            cfg.task_types = WorkerTaskTypes::workflow_only();
            cfg
        },
        mock_client,
    );

    // Should be able to get up to 10 tasks
    let mut tasks = vec![];
    for _ in 0..10 {
        tasks.push(worker.poll_workflow_activation().await.unwrap());
    }

    assert_eq!(worker.outstanding_workflow_tasks().await, 10);
    assert_eq!(worker.available_wft_permits(), Some(0));
    assert_eq!(worker.unused_wft_permits(), Some(0));

    // This one should hang until we complete some tasks since we're at the limit
    let hung_poll = async {
        // This should end up getting shut down after the other routine finishes tasks
        assert_matches!(
            worker.poll_workflow_activation().await.unwrap_err(),
            PollError::ShutDown
        );
    };
    // Wait for a bit concurrently with above, verify no extra tasks got taken, shutdown
    let ender = async {
        time::sleep(Duration::from_millis(300)).await;
        // initiate shutdown, then complete open tasks
        worker.initiate_shutdown();
        for t in tasks {
            worker
                .complete_workflow_activation(WorkflowActivationCompletion::empty(t.run_id))
                .await
                .unwrap();
        }
        worker.shutdown().await;
    };
    join!(hung_poll, ender);
    // We shouldn't have got more than the 10 tasks from the poller -- verifying that the concurrent
    // polling is not exceeding the task limit
    assert_eq!(popped_tasks.load(Ordering::Relaxed), 10);
}

#[tokio::test]
async fn poller_wont_poll_until_lang_polls() {
    let mut mock_client = mock_worker_client();
    let (tx, rx) = sync_channel(101);
    // Normally you'd just not set any expectations, but the problem is since we never poll
    // the WFT stream, we'll never join the tasks running the pollers and thus the error
    // gets printed but doesn't bubble up to the test. So we set this explicit expectation
    // in here to ensure it isn't called.
    mock_client
        .expect_poll_workflow_task()
        .returning(move |_, _| {
            let _ = tx.send(());
            Ok(Default::default())
        });

    let worker = Worker::new_test(
        {
            let mut cfg = test_worker_cfg().build().unwrap();
            cfg.task_types = WorkerTaskTypes::workflow_only();
            cfg
        },
        mock_client,
    );

    tokio::time::sleep(Duration::from_millis(100)).await;

    worker.drain_pollers_and_shutdown().await;
    // Nothing should've appeared here or we did poll
    assert!(rx.recv().is_err());
}

#[rstest]
#[tokio::test]
async fn use_compatible_version_flag(
    #[values(
        VersioningIntent::Unspecified,
        VersioningIntent::Compatible,
        VersioningIntent::Default
    )]
    intent: VersioningIntent,
    #[values(true, false)] different_tq: bool,
    #[values("activity", "child_wf", "continue_as_new")] command_type: &'static str,
) {
    let wfid = "fake_wf_id";
    let mut mock_client = mock_worker_client();
    let t = {
        let mut t = TestHistoryBuilder::default();
        t.add_by_type(EventType::WorkflowExecutionStarted);
        t.add_full_wf_task();
        t
    };
    let compat_flag_expected = match intent {
        VersioningIntent::Unspecified => !different_tq,
        VersioningIntent::Compatible => true,
        VersioningIntent::Default => false,
    };
    #[allow(deprecated)]
    mock_client
        .expect_complete_workflow_task()
        .returning(move |mut c, _| {
            let can_cmd = c.commands.pop().unwrap().attributes.unwrap();
            match can_cmd {
                Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(a) => {
                    assert_eq!(a.inherit_build_id, compat_flag_expected);
                }
                Attributes::ScheduleActivityTaskCommandAttributes(a) => {
                    assert_eq!(a.use_workflow_build_id, compat_flag_expected);
                }
                Attributes::StartChildWorkflowExecutionCommandAttributes(a) => {
                    assert_eq!(a.inherit_build_id, compat_flag_expected);
                }
                _ => panic!("invalid attributes type"),
            }
            Ok(Default::default())
        });

    let mock = single_hist_mock_sg(wfid, t, vec![ResponseType::AllHistory], mock_client, true);
    let worker = mock_worker(mock);
    let r = worker.poll_workflow_activation().await.unwrap();
    let task_queue = if different_tq {
        "enchi cat!".to_string()
    } else {
        "".to_string()
    };
    let cmd = match command_type {
        "continue_as_new" => ContinueAsNewWorkflowExecution {
            workflow_type: "meow".to_string(),
            versioning_intent: intent as i32,
            task_queue,
            ..Default::default()
        }
        .into(),
        "activity" => ScheduleActivity {
            seq: 1,
            activity_id: "1".to_string(),
            versioning_intent: intent as i32,
            task_queue,
            ..default_act_sched()
        }
        .into(),
        "child_wf" => StartChildWorkflowExecution {
            seq: 1,
            versioning_intent: intent as i32,
            task_queue,
            ..Default::default()
        }
        .into(),
        _ => panic!("invalid command type"),
    };
    worker
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(r.run_id, cmd))
        .await
        .unwrap();
    worker.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn slot_provider_cant_hand_out_more_permits_than_cache_size() {
    let popped_tasks = Arc::new(AtomicUsize::new(0));
    let ptc = popped_tasks.clone();
    let mut bunch_of_first_tasks = (1..50).map(move |i| {
        ptc.fetch_add(1, Ordering::Relaxed);
        hist_to_poll_resp(
            &canned_histories::single_timer(&format!("{i}")),
            format!("wf-{i}"),
            1.into(),
        )
        .resp
    });
    let mut mock_client = mock_worker_client();
    mock_client
        .expect_poll_workflow_task()
        .returning(move |_, _| Ok(bunch_of_first_tasks.next().unwrap()));
    mock_client
        .expect_complete_workflow_task()
        .returning(|_, _| Ok(Default::default()));

    struct EndlessSupplier {}
    #[async_trait::async_trait]
    impl SlotSupplier for EndlessSupplier {
        type SlotKind = WorkflowSlotKind;
        async fn reserve_slot(&self, _: &dyn SlotReservationContext) -> SlotSupplierPermit {
            SlotSupplierPermit::default()
        }
        fn try_reserve_slot(&self, _: &dyn SlotReservationContext) -> Option<SlotSupplierPermit> {
            Some(SlotSupplierPermit::default())
        }
        fn mark_slot_used(&self, _ctx: &dyn SlotMarkUsedContext<SlotKind = Self::SlotKind>) {}
        fn release_slot(&self, _: &dyn SlotReleaseContext<SlotKind = Self::SlotKind>) {}
        fn available_slots(&self) -> Option<usize> {
            None
        }
    }

    let worker = Worker::new_test(
        {
            let mut cfg = test_worker_cfg().build().unwrap();
            cfg.max_cached_workflows = 10_usize;
            cfg.tuner = Some(Arc::new(
                TunerBuilder::default()
                    .workflow_slot_supplier(Arc::new(EndlessSupplier {}))
                    .build(),
            ));
            cfg.workflow_task_poller_behavior = Some(PollerBehavior::SimpleMaximum(10_usize));
            cfg.task_types = WorkerTaskTypes::workflow_only();
            cfg
        },
        mock_client,
    );

    // Should be able to get at 10 tasks
    let mut tasks = vec![];
    for _ in 0..10 {
        tasks.push(worker.poll_workflow_activation().await.unwrap());
    }
    // 11th should hang

    assert_eq!(worker.outstanding_workflow_tasks().await, 10);
    // assert_eq!(worker.available_wft_permits(), Some(0));
    // assert_eq!(worker.unused_wft_permits(), Some(0));

    // This one should hang until we complete some tasks since we're at the limit
    let hung_poll = async {
        // This should end up getting shut down after the other routine finishes tasks
        assert_matches!(
            worker.poll_workflow_activation().await.unwrap_err(),
            PollError::ShutDown
        );
    };
    // Wait for a bit concurrently with above, verify no extra tasks got taken, shutdown
    let ender = async {
        time::sleep(Duration::from_millis(300)).await;
        // initiate shutdown, then complete open tasks
        worker.initiate_shutdown();
        for t in tasks {
            worker
                .complete_workflow_activation(WorkflowActivationCompletion::empty(t.run_id))
                .await
                .unwrap();
        }
        worker.shutdown().await;
    };
    join!(hung_poll, ender);
    // We shouldn't have got more than the 10 tasks from the poller -- verifying that the concurrent
    // polling is not exceeding the task limit
    assert_eq!(popped_tasks.load(Ordering::Relaxed), 10);
}

#[tokio::test]
async fn both_normal_and_sticky_pollers_poll_concurrently() {
    struct Counters {
        // How many time PollWorkflowTaskQueue has been called
        normal_poll_count: AtomicUsize,
        sticky_poll_count: AtomicUsize,

        // How many pollers are currently active (i.e. PollWorkflowTaskQueue
        // has been called, but not the corresponding CompleteWorkflowTask)
        normal_slots_active_count: AtomicUsize,
        sticky_slots_active_count: AtomicUsize,

        // Max number of pollers that were active at the same time
        max_total_slots_active_count: AtomicUsize,
        max_normal_slots_active_count: AtomicUsize,
        max_sticky_slots_active_count: AtomicUsize,
    }

    let counters = Arc::new(Counters {
        normal_poll_count: AtomicUsize::new(0),
        sticky_poll_count: AtomicUsize::new(0),
        normal_slots_active_count: AtomicUsize::new(0),
        sticky_slots_active_count: AtomicUsize::new(0),
        max_total_slots_active_count: AtomicUsize::new(0),
        max_normal_slots_active_count: AtomicUsize::new(0),
        max_sticky_slots_active_count: AtomicUsize::new(0),
    });

    // Create actual workflow task responses to return from polls
    let mut task_responses = (1..100).map(|i| {
        hist_to_poll_resp(
            &canned_histories::single_timer(&format!("timer-{i}")),
            format!("wf-{i}"),
            1.into(),
        )
        .resp
    });

    let mut mock_client = mock_worker_client();

    // Track normal vs sticky poll requests and return actual workflow tasks
    let cc = Arc::clone(&counters);
    mock_client
        .expect_poll_workflow_task()
        .returning(move |_, opts: PollWorkflowOptions| {
            let mut task_response = task_responses.next().unwrap_or_default();

            // FIXME: Atomics initially made sense, but this has grown ugly, and there's probably
            // cases where this may produce incorrect results due to race in operation ordering
            // (really didn't put any thought into this). We also can't have
            if opts.sticky_queue_name.is_none() {
                // Normal queue poll
                cc.normal_poll_count.fetch_add(1, Ordering::Relaxed);
                cc.normal_slots_active_count.fetch_add(1, Ordering::Relaxed);
                cc.max_normal_slots_active_count.fetch_max(
                    cc.normal_slots_active_count.load(Ordering::Relaxed),
                    Ordering::AcqRel,
                );
                cc.max_total_slots_active_count.fetch_max(
                    cc.normal_slots_active_count.load(Ordering::Relaxed)
                        + cc.sticky_slots_active_count.load(Ordering::Relaxed),
                    Ordering::AcqRel,
                );

                task_response.task_token = [task_response.task_token, b"normal".to_vec()].concat();
            } else {
                // Sticky queue poll
                cc.sticky_poll_count.fetch_add(1, Ordering::Relaxed);
                cc.sticky_slots_active_count.fetch_add(1, Ordering::Relaxed);
                cc.max_sticky_slots_active_count.fetch_max(
                    cc.sticky_slots_active_count.load(Ordering::Acquire),
                    Ordering::AcqRel,
                );
                cc.max_total_slots_active_count.fetch_max(
                    cc.normal_slots_active_count.load(Ordering::Relaxed)
                        + cc.sticky_slots_active_count.load(Ordering::Relaxed),
                    Ordering::AcqRel,
                );

                task_response.task_token = [task_response.task_token, b"sticky".to_vec()].concat();
            }

            // Return actual workflow task responses
            Ok(task_response)
        });

    let cc = Arc::clone(&counters);
    mock_client
        .expect_complete_workflow_task()
        .returning(move |completion, _| {
            if completion.task_token.into_inner().ends_with(b"normal") {
                cc.normal_slots_active_count.fetch_sub(1, Ordering::Relaxed);
            } else {
                cc.sticky_slots_active_count.fetch_sub(1, Ordering::Relaxed);
            }
            Ok(Default::default())
        });

    let worker = Worker::new(
        {
            let mut cfg = test_worker_cfg().build().unwrap();
            cfg.max_cached_workflows = 500_usize; // We need cache, but don't want to deal with evictions
            cfg.max_outstanding_workflow_tasks = Some(2_usize);
            cfg.workflow_task_poller_behavior = Some(PollerBehavior::SimpleMaximum(2_usize));
            cfg.nonsticky_to_sticky_poll_ratio = 0.2;
            cfg.task_types = WorkerTaskTypes::workflow_only();
            cfg
        },
        Some("stickytq".to_string()),
        Arc::new(mock_client),
        None,
        None,
        None,
    )
    .unwrap();

    for _ in 1..50 {
        let activation = worker.poll_workflow_activation().await.unwrap();
        let _ = worker
            .complete_workflow_activation(WorkflowActivationCompletion::empty(activation.run_id))
            .await;
    }

    assert!(
        counters.normal_poll_count.load(Ordering::Relaxed) > 0,
        "Normal poller should have been called at least once"
    );
    assert!(
        counters.sticky_poll_count.load(Ordering::Relaxed) > 0,
        "Sticky poller should have been called at least once"
    );
    assert!(
        counters
            .max_normal_slots_active_count
            .load(Ordering::Relaxed)
            >= 1,
        "Normal poller should have been active at least once"
    );
    assert!(
        counters
            .max_sticky_slots_active_count
            .load(Ordering::Relaxed)
            >= 1,
        "Sticky poller should have been active at least once"
    );
    assert_eq!(
        counters
            .max_total_slots_active_count
            .load(Ordering::Relaxed),
        2,
        "At peak, there should be exactly 2 pollers active at the same time"
    );
}

#[tokio::test]
async fn grpc_message_too_large_doesnt_spam_task_fails() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();

    let mut mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [
            ResponseType::AllHistory,
            ResponseType::AllHistory,
            ResponseType::AllHistory,
            ResponseType::AllHistory,
            ResponseType::AllHistory,
            ResponseType::AllHistory,
        ],
        mock_worker_client(),
    );
    mh.num_expected_fails = 1;
    let mut times = 1;
    mh.completion_mock_fn = Some(Box::new(move |_| {
        if times <= 5 {
            let mut err = tonic::Status::new(tonic::Code::ResourceExhausted, "message too large");
            // This key is what we look for
            err.metadata_mut().insert(MESSAGE_TOO_LARGE_KEY, 1.into());
            times += 1;
            Err(err)
        } else {
            Ok(Default::default())
        }
    }));
    mh.expect_fail_wft_matcher =
        Box::new(|_, cause, _| *cause == WorkflowTaskFailedCause::GrpcMessageTooLarge);

    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let meter = Arc::new(CounterRecordingMeter::default());
    mock.set_temporal_meter(meter.clone().into_temporal_meter());
    let core = mock_worker(mock);

    // Since the mock makes us fail 5 times, we should succeed on the sixth
    for _ in 1..=5 {
        let act = core.poll_workflow_activation().await.unwrap();
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(&act.run_id))
            .await
            .unwrap();
        core.handle_eviction().await;
    }
    let act = core.poll_workflow_activation().await.unwrap();
    core.complete_execution(&act.run_id).await;
    core.drain_pollers_and_shutdown().await;
    // Mock only expects 1 task failure, and would fail here if we spammed
    // Every attempt counts as a failure though, even the unreported ones
    assert_eq!(
        meter.counter_total(
            "workflow_task_execution_failed",
            &[("failure_reason", "GrpcMessageTooLarge")]
        ),
        5
    );
}

#[tokio::test]
async fn payloads_too_large_doesnt_spam_task_fails() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();

    let mut mh = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [
            ResponseType::AllHistory,
            ResponseType::AllHistory,
            ResponseType::AllHistory,
            ResponseType::AllHistory,
            ResponseType::AllHistory,
            ResponseType::AllHistory,
        ],
        mock_worker_client(),
    );
    mh.num_expected_fails = 1;
    let mut times = 1;
    mh.completion_mock_fn = Some(Box::new(move |_| {
        if times <= 5 {
            let violation = PayloadLimitViolation {
                path: "commands[0].input".to_string(),
                class: LimitClass::Blob,
                severity: LimitSeverity::Error,
                size: 1024,
                limit: 10,
            };
            let mut err = tonic::Status::new(tonic::Code::InvalidArgument, violation.to_string());
            err.set_source(Arc::new(violation));
            times += 1;
            Err(err)
        } else {
            Ok(Default::default())
        }
    }));
    let fails = Arc::new(AtomicUsize::new(0));
    let fails_clone = fails.clone();
    mh.expect_fail_wft_matcher = Box::new(move |_, cause, _| {
        fails_clone.fetch_add(1, Ordering::Relaxed);
        *cause == WorkflowTaskFailedCause::PayloadsTooLarge
    });

    let mut mock = build_mock_pollers(mh);
    mock.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let meter = Arc::new(CounterRecordingMeter::default());
    mock.set_temporal_meter(meter.clone().into_temporal_meter());
    let core = mock_worker(mock);

    for _ in 1..=5 {
        let act = core.poll_workflow_activation().await.unwrap();
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(&act.run_id))
            .await
            .unwrap();
        core.handle_eviction().await;
    }
    let act = core.poll_workflow_activation().await.unwrap();
    core.complete_execution(&act.run_id).await;
    core.drain_pollers_and_shutdown().await;
    assert_eq!(fails.load(Ordering::Relaxed), 1);
    assert_eq!(
        meter.counter_total(
            "workflow_task_execution_failed",
            &[("failure_reason", "PayloadsTooLarge")]
        ),
        5
    );
}

#[tokio::test]
async fn uncached_legacy_query_fetch_failure_drops_query() {
    let history = canned_histories::single_timer("1");
    let mut poll = hist_to_poll_resp(&history, "wfid", 1.into()).resp;
    poll.previous_started_event_id = poll.started_event_id;
    poll.started_event_id = 0;
    poll.query = Some(Default::default());
    poll.history.as_mut().unwrap().events.truncate(1);
    poll.next_page_token = vec![1];

    let mut mock = mock_worker_client();
    mock.expect_get_workflow_execution_history()
        .once()
        .returning(|_, _, _| Err(tonic::Status::unavailable("history page unavailable")));
    let failures = Arc::new(AtomicUsize::new(0));
    let reported = failures.clone();
    mock.expect_fail_workflow_task().returning(move |_, _, _| {
        reported.fetch_add(1, Ordering::Relaxed);
        Ok(Default::default())
    });

    let core = mock_worker(MocksHolder::from_wft_stream(mock, stream::iter([poll])));
    assert_matches!(
        core.poll_workflow_activation().await,
        Err(PollError::ShutDown)
    );
    core.drain_pollers_and_shutdown().await;
    assert_eq!(failures.load(Ordering::Relaxed), 0);
}

/// A history fetch failure for a run that was never cached is reported through a path that has no
/// activation to complete. Later attempts of that same task must still not be re-reported.
#[tokio::test]
async fn unstored_wft_fetch_failure_doesnt_spam_task_fails() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_completed();
    let mut need_fetch_resp =
        hist_to_poll_resp(&t, "wfid".to_owned(), ResponseType::AllHistory).resp;
    need_fetch_resp.next_page_token = vec![1];

    let mut mock_client = mock_worker_client();
    mock_client
        .expect_get_workflow_execution_history()
        .returning(|_, _, _| Err(tonic::Status::not_found("Ahh broken")))
        .times(2);
    // Identical responses are handed out with incrementing attempt numbers by the mock
    let mut mh = MockPollCfg::from_resp_batches(
        "wfid",
        t,
        [
            ResponseType::Raw(need_fetch_resp.clone()),
            ResponseType::Raw(need_fetch_resp),
        ],
        mock_client,
    );
    // Counted explicitly because a violated mock expectation inside the worker does not reliably
    // fail the test.
    let fails = Arc::new(AtomicUsize::new(0));
    let fails_clone = fails.clone();
    mh.num_expected_fails = 1;
    mh.expect_fail_wft_matcher = Box::new(move |_, cause, _| {
        fails_clone.fetch_add(1, Ordering::Relaxed);
        *cause == WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    });
    let mut mock = build_mock_pollers(mh);
    let meter = Arc::new(CounterRecordingMeter::default());
    mock.set_temporal_meter(meter.clone().into_temporal_meter());
    let core = mock_worker(mock);

    // Both fetch failures are processed before the exhausted poller shuts the worker down
    assert_matches!(
        core.poll_workflow_activation().await.unwrap_err(),
        PollError::ShutDown
    );
    core.drain_pollers_and_shutdown().await;
    assert_eq!(fails.load(Ordering::Relaxed), 1);
    assert_eq!(
        meter.counter_total(
            "workflow_task_execution_failed",
            &[("failure_reason", "WorkflowError")]
        ),
        2
    );
}

/// A history fetch failure for a cached run evicts it and reports the failure once the eviction
/// completes. Later attempts of that same task must still not be re-reported.
#[tokio::test]
async fn cached_run_fetch_failure_doesnt_spam_task_fails() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_workflow_task_scheduled_and_started();
    t.add_workflow_task_completed();
    let mut need_fetch_resp =
        hist_to_poll_resp(&t, "wfid".to_owned(), ResponseType::AllHistory).resp;
    need_fetch_resp.next_page_token = vec![1];

    let mut mock_client = mock_worker_client();
    mock_client
        .expect_get_workflow_execution_history()
        .returning(|_, _, _| Err(tonic::Status::not_found("Ahh broken")))
        .times(2);
    let mut mh = MockPollCfg::from_resp_batches(
        "wfid",
        t,
        [
            ResponseType::ToTaskNum(1),
            ResponseType::Raw(need_fetch_resp.clone()),
            ResponseType::ToTaskNum(1),
            ResponseType::Raw(need_fetch_resp),
        ],
        mock_client,
    );
    // Counted explicitly because a violated mock expectation inside the worker does not reliably
    // fail the test.
    let fails = Arc::new(AtomicUsize::new(0));
    let fails_clone = fails.clone();
    mh.num_expected_fails = 1;
    mh.expect_fail_wft_matcher = Box::new(move |_, cause, _| {
        fails_clone.fetch_add(1, Ordering::Relaxed);
        *cause == WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
    });
    let mut mock = build_mock_pollers(mh);
    // Otherwise the poller runs dry and starts shutdown before the second eviction completes
    mock.make_wft_stream_interminable();
    mock.worker_cfg(|wc| wc.max_cached_workflows = 10);
    let meter = Arc::new(CounterRecordingMeter::default());
    mock.set_temporal_meter(meter.clone().into_temporal_meter());
    let core = mock_worker(mock);

    for _ in 0..2 {
        let act = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            act.jobs[0].variant,
            Some(workflow_activation_job::Variant::InitializeWorkflow(_))
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
            .await
            .unwrap();
        let evict_act = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            evict_act.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::RemoveFromCache(r)),
            }] => r.message.contains("Fetching history failed")
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(evict_act.run_id))
            .await
            .unwrap();
    }
    core.drain_pollers_and_shutdown().await;
    assert_eq!(fails.load(Ordering::Relaxed), 1);
    assert_eq!(
        meter.counter_total(
            "workflow_task_execution_failed",
            &[("failure_reason", "WorkflowError")]
        ),
        2
    );
}

/// Core completes WFT heartbeats without lang, so heartbeats must carry the versioning behavior
/// lang reported, otherwise Core will use the default versioning behavior (i.e. a pinned workflow
/// could run under autoupgrade).
#[tokio::test]
async fn wft_heartbeat_carries_lang_versioning_behavior() {
    // Fake server history
    let mut t = TestHistoryBuilder::default();
    // The WFT is heartbeated at 80% of this timeout
    t.add_wfe_started_with_wft_timeout(Duration::from_millis(100));
    t.add_full_wf_task();
    // Task created by the heartbeat
    t.add_workflow_task_scheduled_and_started();

    // Fake server endpoints, reporting the versioning behavior of each heartbeat
    let mut mock_cfg =
        MockPollCfg::from_resp_batches("fake_wf_id", t, [1, 2], mock_worker_client());
    let (heartbeat_tx, mut heartbeats) = unbounded_channel();
    mock_cfg.completion_mock_fn = Some(Box::new(move |c| {
        if c.force_create_new_workflow_task {
            heartbeat_tx.send(c.versioning_behavior).unwrap();
        }
        Ok(Default::default())
    }));
    let core = worker_with_default_versioning_behavior(mock_cfg, VersioningBehavior::AutoUpgrade);

    // Lang reports Pinned and starts a local activity
    let act = core.poll_workflow_activation().await.unwrap();
    let la_cmd = schedule_local_activity_cmd(
        1,
        "1",
        ActivityCancellationType::TryCancel,
        Duration::from_secs(60),
    );
    core.complete_workflow_activation(pinned_completion(act.run_id, la_cmd))
        .await
        .unwrap();
    let la = core.poll_activity_task().await.unwrap();

    // Heartbeat, then finish the workflow
    join!(
        // Core heartbeats the WFT while this poll waits on the local activity
        async {
            let act = core.poll_workflow_activation().await.unwrap();
            core.complete_execution(&act.run_id).await;
        },
        async {
            let heartbeat = time::timeout(Duration::from_secs(5), heartbeats.recv())
                .await
                .expect("WFT should be heartbeated while the local activity runs");
            assert_eq!(heartbeat, Some(ProtoVersioningBehavior::Pinned));
            core.complete_activity_task(ActivityTaskCompletion {
                task_token: la.task_token,
                result: Some(ActivityExecutionResult::ok(vec![1].into())),
            })
            .await
            .unwrap();
        }
    );
    core.drain_pollers_and_shutdown_ref().await;
}

fn worker_with_default_versioning_behavior(
    mock_cfg: MockPollCfg,
    default: VersioningBehavior,
) -> Worker {
    let mut mock = build_mock_pollers(mock_cfg);
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 1;
        wc.versioning_strategy = WorkerVersioningStrategy::WorkerDeploymentBased(
            WorkerDeploymentOptions::new("deployment.1".parse().unwrap())
                .use_worker_versioning(true)
                .default_versioning_behavior(default)
                .build(),
        );
    });
    mock_worker(mock)
}

fn pinned_completion(
    run_id: String,
    cmd: workflow_command::Variant,
) -> WorkflowActivationCompletion {
    let mut success = workflow_completion::Success::from_variants(vec![cmd]);
    success.versioning_behavior = ProtoVersioningBehavior::Pinned.into();
    WorkflowActivationCompletion {
        run_id,
        status: Some(success.into()),
        ..Default::default()
    }
}
