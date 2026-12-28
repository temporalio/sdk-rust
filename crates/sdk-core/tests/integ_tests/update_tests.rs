use crate::common::{
    CoreWfStarter, WorkflowHandleExt, activity_functions::StdActivities, get_integ_client,
    init_core_and_create_wf, init_core_replay_preloaded, integ_namespace, rand_6_chars,
};
use anyhow::anyhow;
use assert_matches::assert_matches;
use futures_util::{StreamExt, future, future::join_all, stream};
use std::{
    cell::Cell,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use temporalio_client::{
    Client, NamespacedClient, UntypedSignal, UntypedUpdate, UntypedWorkflow,
    WorkflowExecuteUpdateOptions, WorkflowExecutionInfo, WorkflowIdConflictPolicy,
    WorkflowQueryOptions, WorkflowSignalOptions, WorkflowStartOptions,
    WorkflowUpdateWithStartOptions,
    errors::{WorkflowStartError, WorkflowUpdateError, WorkflowUpdateWithStartError},
    grpc::WorkflowService,
};
use temporalio_common::{
    data_converters::RawValue,
    protos::{
        coresdk::{
            ActivityTaskCompletion,
            activity_result::ActivityExecutionResult,
            workflow_activation::{
                WorkflowActivation, WorkflowActivationJob, remove_from_cache::EvictionReason,
                workflow_activation_job,
            },
            workflow_commands::{
                CompleteWorkflowExecution, ScheduleLocalActivity, UpdateResponse, update_response,
                workflow_command,
            },
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::{WorkflowExecution, WorkflowType},
            enums::v1::{CommandType, EventType, ResetReapplyType},
            taskqueue::v1::TaskQueue,
            workflowservice::v1::{
                PollActivityTaskQueueResponse, PollNexusTaskQueueResponse,
                ResetStickyTaskQueueRequest, ResetWorkflowExecutionRequest,
                RespondWorkflowTaskCompletedResponse, StartWorkflowExecutionRequest,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, LocalActivityOptions, Runtime, SyncWorkflowContext, WorkerOptions,
    WorkflowContext, WorkflowContextView, WorkflowResult,
    activities::{ActivityContext, ActivityError},
};
use temporalio_sdk_core::{
    SlotMarkUsedContext, SlotReleaseContext, SlotReservationContext, SlotSupplier,
    SlotSupplierPermit, TunerBuilder, Worker, WorkflowSlotKind, prost_dur,
    replay::{HistoryForReplay, TestHistoryBuilder, default_wes_attribs},
    test_help::{
        MocksHolder, PollWFTRespExt, QueueResponse, ResponseType, WorkerExt, WorkerTestHelpers,
        hist_to_poll_resp, mock_worker, mock_worker_client, start_timer_cmd,
    },
};
use tokio::{
    join, select,
    sync::{Barrier, Semaphore, oneshot},
};
use tonic::IntoRequest;
use uuid::Uuid;

#[derive(Clone, Copy)]
enum FailUpdate {
    Yes,
    No,
}

#[derive(Clone, Copy)]
enum CompleteWorkflow {
    Yes,
    No,
}

#[rstest::rstest]
#[tokio::test]
async fn update_workflow(#[values(FailUpdate::Yes, FailUpdate::No)] will_fail: FailUpdate) {
    let mut starter = init_core_and_create_wf("update_workflow").await;
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let workflow_id = starter.get_task_queue();
    let update_id = "some_update";
    send_and_handle_update(
        workflow_id,
        update_id,
        will_fail,
        CompleteWorkflow::Yes,
        core.as_ref(),
        &client,
    )
    .await;

    // Make sure replay works
    let events = client
        .get_workflow_handle::<UntypedWorkflow>(workflow_id)
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let with_id = HistoryForReplay::new(events, workflow_id.to_string());
    let replay_worker = init_core_replay_preloaded(workflow_id, [with_id]);
    // Init workflow comes by itself
    let act = replay_worker.poll_workflow_activation().await.unwrap();
    replay_worker
        .complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
        .await
        .unwrap();
    handle_update(will_fail, CompleteWorkflow::Yes, &replay_worker, 0).await;
}

#[tokio::test]
async fn reapplied_updates_due_to_reset() {
    let mut starter = init_core_and_create_wf("update_workflow").await;
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let workflow_id = starter.get_task_queue();
    let pre_reset_run_id = send_and_handle_update(
        workflow_id,
        "first-update",
        FailUpdate::No,
        CompleteWorkflow::Yes,
        core.as_ref(),
        &client,
    )
    .await;

    // Reset to before the update was accepted
    let workflow_task_finish_event_id = 4;

    let mut client_mut = client.clone();
    let reset_response = WorkflowService::reset_workflow_execution(
        &mut client_mut,
        #[allow(deprecated)]
        ResetWorkflowExecutionRequest {
            namespace: client.namespace(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: workflow_id.to_string(),
                run_id: pre_reset_run_id.clone(),
            }),
            workflow_task_finish_event_id,
            reset_reapply_type: ResetReapplyType::AllEligible as i32,
            request_id: Uuid::new_v4().to_string(),
            ..Default::default()
        }
        .into_request(),
    )
    .await
    .unwrap()
    .into_inner();

    // Accept and complete the reapplied update
    // Index here is 2 because there will be start workflow & update random seed (from the reset)
    // first.
    handle_update(FailUpdate::No, CompleteWorkflow::No, core.as_ref(), 2).await;

    // Send a second update and complete the workflow
    let post_reset_run_id = send_and_handle_update(
        workflow_id,
        "second-update",
        FailUpdate::No,
        CompleteWorkflow::Yes,
        core.as_ref(),
        &client,
    )
    .await;

    assert_eq!(post_reset_run_id, reset_response.run_id);

    // Make sure replay works
    let events = WorkflowExecutionInfo::builder()
        .namespace(client.namespace())
        .workflow_id(workflow_id.to_string())
        .maybe_run_id(Some(post_reset_run_id.clone()))
        .build()
        .bind_untyped(client.clone())
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let with_id = HistoryForReplay::new(events, workflow_id.to_string());

    let replay_worker = init_core_replay_preloaded(workflow_id, [with_id]);
    // We now recapitulate the actions that the worker took on first execution above, pretending
    // that we always followed the post-reset history.
    // First, we handled the post-reset reapplied update and did not complete the workflow.
    handle_update(FailUpdate::No, CompleteWorkflow::No, &replay_worker, 2).await;
    // Then the timer fires
    let act = replay_worker.poll_workflow_activation().await.unwrap();
    replay_worker
        .complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
        .await
        .unwrap();
    // Then the client sent a second update; we handled it and completed the workflow.
    handle_update(FailUpdate::No, CompleteWorkflow::Yes, &replay_worker, 0).await;

    replay_worker.drain_pollers_and_shutdown().await;
}

// Start a workflow, send an update, accept the update, complete the update, complete the workflow.
async fn send_and_handle_update(
    workflow_id: &str,
    update_id: &str,
    fail_update: FailUpdate,
    complete_workflow: CompleteWorkflow,
    core: &Worker,
    client: &Client,
) -> String {
    // Complete first task with no commands
    let act = core.poll_workflow_activation().await.unwrap();
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id.clone()))
        .await
        .unwrap();

    let handle = WorkflowExecutionInfo::builder()
        .namespace(client.namespace())
        .workflow_id(workflow_id.to_string())
        .maybe_run_id(Some(act.run_id.clone()))
        .build()
        .bind_untyped(client.clone());

    // Send the update to the server
    let update_task = async {
        handle
            .execute_update(
                UntypedUpdate::new(update_id),
                RawValue::from_value(&"hi", client.data_converter().payload_converter()),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await
    };

    // Accept update, complete update and complete workflow
    let processing_task = handle_update(fail_update, complete_workflow, core, 0);
    let (ur, _) = join!(update_task, processing_task);

    match fail_update {
        FailUpdate::Yes => assert!(ur.is_err()),
        FailUpdate::No => assert!(ur.is_ok()),
    }
    act.run_id
}

// Accept and then complete update. If `FailUpdate::Yes` then complete the update as a failure; if
// `CompleteWorkflow::Yes` then additionally complete the workflow. Timers are created when further
// activations are required (i.e., on accepting-but-not-completing the update, and on completing the
// update if not also completing the workflow).
async fn handle_update(
    fail_update: FailUpdate,
    complete_workflow: CompleteWorkflow,
    core: &Worker,
    update_job_index: usize,
) {
    let act = core.poll_workflow_activation().await.unwrap();
    let pid = assert_matches!(
        &act.jobs[update_job_index],
        WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::DoUpdate(d)),
        } => &d.protocol_instance_id
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        act.run_id,
        vec![
            UpdateResponse {
                protocol_instance_id: pid.to_string(),
                response: Some(update_response::Response::Accepted(())),
            }
            .into(),
            start_timer_cmd(1, Duration::from_millis(1)),
        ],
    ))
    .await
    .unwrap();

    // Timer fires
    let act = core.poll_workflow_activation().await.unwrap();
    let update_response = match fail_update {
        FailUpdate::Yes => UpdateResponse {
            protocol_instance_id: pid.to_string(),
            response: Some(update_response::Response::Rejected(
                "uh oh spaghettios!".into(),
            )),
        },
        FailUpdate::No => UpdateResponse {
            protocol_instance_id: pid.to_string(),
            response: Some(update_response::Response::Completed("done!".into())),
        },
    };
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        act.run_id,
        vec![
            update_response.into(),
            match complete_workflow {
                CompleteWorkflow::Yes => CompleteWorkflowExecution { result: None }.into(),
                CompleteWorkflow::No => start_timer_cmd(1, Duration::from_millis(1)),
            },
        ],
    ))
    .await
    .unwrap();
    if matches!(complete_workflow, CompleteWorkflow::Yes) {
        core.handle_eviction().await;
    }
}

#[tokio::test]
async fn update_rejection() {
    let mut starter = init_core_and_create_wf("update_workflow").await;
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let workflow_id = starter.get_task_queue().to_string();

    let update_id = "some_update";
    let res = core.poll_workflow_activation().await.unwrap();
    // Task is completed with no commands
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        res.run_id.clone(),
        vec![],
    ))
    .await
    .unwrap();

    let handle = WorkflowExecutionInfo::builder()
        .namespace(client.namespace())
        .workflow_id(workflow_id.clone())
        .maybe_run_id(Some(res.run_id.clone()))
        .build()
        .bind_untyped(client.clone());

    // Send the update to the server
    let update_task = async {
        // rejected
        let _ = handle
            .execute_update(
                UntypedUpdate::new(update_id),
                RawValue::from_value(&"hi", client.data_converter().payload_converter()),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        handle
            .signal(
                UntypedSignal::new("continue"),
                RawValue::empty(),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
    };

    let processing_task = async {
        let res = core.poll_workflow_activation().await.unwrap();
        let pid = assert_matches!(
            res.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::DoUpdate(d)),
            }] => &d.protocol_instance_id
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            res.run_id,
            vec![
                UpdateResponse {
                    protocol_instance_id: pid.to_string(),
                    response: Some(update_response::Response::Rejected("bah humbug".into())),
                }
                .into(),
            ],
        ))
        .await
        .unwrap();

        let res = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            res.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
            }]
        );
        core.complete_execution(&res.run_id).await;
    };
    join!(update_task, processing_task);
    let events = client
        .get_workflow_handle::<UntypedWorkflow>(&workflow_id)
        .fetch_history(Default::default())
        .into_events()
        .await
        .unwrap();
    let has_update_event = events.iter().any(|e| {
        matches!(
            e.event_type(),
            EventType::WorkflowExecutionUpdateAccepted | EventType::WorkflowExecutionUpdateRejected
        )
    });
    assert!(!has_update_event);
}

#[rstest::rstest]
#[tokio::test]
async fn update_insta_complete(#[values(true, false)] accept_first: bool) {
    let mut starter = init_core_and_create_wf("update_workflow").await;
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let workflow_id = starter.get_task_queue().to_string();

    let update_id = "some_update";
    let res = core.poll_workflow_activation().await.unwrap();
    // Task is completed with no commands
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        res.run_id.clone(),
        vec![],
    ))
    .await
    .unwrap();

    let handle = WorkflowExecutionInfo::builder()
        .namespace(client.namespace())
        .workflow_id(workflow_id)
        .maybe_run_id(Some(res.run_id.clone()))
        .build()
        .bind_untyped(client.clone());

    // Send the update to the server
    let (update_task, stop_wait_update) = future::abortable(async {
        handle
            .execute_update(
                UntypedUpdate::new(update_id),
                RawValue::from_value(&"hi", client.data_converter().payload_converter()),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await
            .unwrap();
    });

    let processing_task = async {
        let res = core.poll_workflow_activation().await.unwrap();
        let pid = assert_matches!(
            res.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::DoUpdate(d)),
            }] => &d.protocol_instance_id
        );
        let mut cmds = vec![
            UpdateResponse {
                protocol_instance_id: pid.to_string(),
                response: Some(update_response::Response::Completed("done!".into())),
            }
            .into(),
            start_timer_cmd(1, Duration::from_millis(1)),
        ];
        if accept_first {
            cmds.insert(
                0,
                UpdateResponse {
                    protocol_instance_id: pid.to_string(),
                    response: Some(update_response::Response::Accepted(())),
                }
                .into(),
            )
        };
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            res.run_id, cmds,
        ))
        .await
        .unwrap();

        if !accept_first {
            // evicted, because lang must send accept first before completing
            let res = core.poll_workflow_activation().await.unwrap();
            let cause = assert_matches!(
                res.jobs.as_slice(),
                [WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::RemoveFromCache(c))
                }] => c
            );
            assert_eq!(cause.reason(), EvictionReason::Nondeterminism);
            core.complete_workflow_activation(WorkflowActivationCompletion::empty(res.run_id))
                .await
                .unwrap();
            // Need to do this b/c currently server doesn't properly terminate update client call
            // if workflow completes
            stop_wait_update.abort();
        }

        let res = core.poll_workflow_activation().await.unwrap();
        core.complete_execution(&res.run_id).await;
    };
    let _ = join!(update_task, processing_task);
}

#[tokio::test]
async fn update_complete_after_accept_without_new_task() {
    let mut starter = init_core_and_create_wf("update_workflow").await;
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let workflow_id = starter.get_task_queue().to_string();

    let update_id = "some_update";
    let res = core.poll_workflow_activation().await.unwrap();
    // Task is completed with no commands
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        res.run_id.clone(),
        vec![],
    ))
    .await
    .unwrap();

    let handle = WorkflowExecutionInfo::builder()
        .namespace(client.namespace())
        .workflow_id(workflow_id)
        .maybe_run_id(Some(res.run_id.clone()))
        .build()
        .bind_untyped(client.clone());

    // Send the update to the server
    let update_task = async {
        handle
            .execute_update(
                UntypedUpdate::new(update_id),
                RawValue::from_value(&"hi", client.data_converter().payload_converter()),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await
            .unwrap();
    };

    let act_polling = async {
        let task = core.poll_activity_task().await.unwrap();
        core.complete_activity_task(ActivityTaskCompletion {
            task_token: task.task_token,
            result: Some(ActivityExecutionResult::ok(vec![1].into())),
        })
        .await
        .unwrap();
    };

    let processing_task = async {
        let res = core.poll_workflow_activation().await.unwrap();
        let pid = assert_matches!(
            res.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::DoUpdate(d)),
            }] => &d.protocol_instance_id
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            res.run_id,
            vec![
                UpdateResponse {
                    protocol_instance_id: pid.to_string(),
                    response: Some(update_response::Response::Accepted(())),
                }
                .into(),
                ScheduleLocalActivity {
                    seq: 1,
                    activity_id: "1".to_string(),
                    activity_type: "test_act".to_string(),
                    start_to_close_timeout: Some(prost_dur!(from_secs(30))),
                    ..Default::default()
                }
                .into(),
            ],
        ))
        .await
        .unwrap();

        let res = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            res.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::ResolveActivity(_)),
            }]
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            res.run_id,
            vec![
                UpdateResponse {
                    protocol_instance_id: pid.to_string(),
                    response: Some(update_response::Response::Completed("done!".into())),
                }
                .into(),
                CompleteWorkflowExecution { result: None }.into(),
            ],
        ))
        .await
        .unwrap();
    };
    join!(update_task, act_polling, processing_task);
}

#[tokio::test]
async fn update_speculative_wft() {
    let mut starter = init_core_and_create_wf("update_workflow").await;
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let workflow_id = starter.get_task_queue().to_string();

    let update_id = "some_update";

    let handle = client.get_workflow_handle::<UntypedWorkflow>(workflow_id);

    // Send update after the timer has fired
    let barr = Barrier::new(2);
    let sender_task = async {
        barr.wait().await;
        // rejected
        let _ = handle
            .execute_update(
                UntypedUpdate::new(update_id),
                RawValue::from_value(&"hi", client.data_converter().payload_converter()),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        barr.wait().await;
        handle
            .signal(
                UntypedSignal::new("hi"),
                RawValue::empty(),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
    };

    let processing_task = async {
        let res = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            res.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
            }]
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(res.run_id))
            .await
            .unwrap();
        barr.wait().await;

        let res = core.poll_workflow_activation().await.unwrap();
        let pid = assert_matches!(
            res.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::DoUpdate(d)),
            }] => &d.protocol_instance_id
        );
        // Reject the update
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            res.run_id,
            vec![
                UpdateResponse {
                    protocol_instance_id: pid.to_string(),
                    response: Some(update_response::Response::Rejected("nope!".into())),
                }
                .into(),
            ],
        ))
        .await
        .unwrap();
        // Send the signal
        barr.wait().await;
        // Without proper implementation of last-started-wft reset, we'd get stuck here b/c we'd
        // skip over the signal event.
        let res = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            res.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
            }]
        );
        core.complete_execution(&res.run_id).await;
    };
    join!(sender_task, processing_task);
}

#[rstest::rstest]
#[case::all_rejected(false, false)]
#[case::accepted_update(true, false)]
#[case::signal_and_rejection(false, true)]
#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn update_validation_gates_local_activity_dispatch(
    #[values(1, 2)] update_count: usize,
    #[case] accept_update: bool,
    #[case] with_signal: bool,
) {
    let mut history = TestHistoryBuilder::default();
    history.add(default_wes_attribs());
    // A timer command keeps the heartbeat from being collapsed into the live task during replay.
    // The LA was still running at that heartbeat, so there is no result marker.
    history.add_full_wf_task();
    history.add_by_type(EventType::TimerStarted);
    let mut continuation = history.clone();
    continuation.add_we_signaled("continue", vec![]);
    continuation.add_workflow_task_scheduled_and_started();
    let continuation = hist_to_poll_resp(
        &continuation,
        "update_validator_with_la",
        ResponseType::AllHistory,
    )
    .resp;
    if with_signal {
        history.add_we_signaled("continue", vec![]);
    }
    history.add_workflow_task_scheduled_and_started();
    let mut update_task = hist_to_poll_resp(
        &history,
        "update_validator_with_la",
        ResponseType::AllHistory,
    )
    .resp;
    for i in 0..update_count {
        update_task.add_update_request(format!("update-{i}"), update_task.started_event_id - 1);
    }
    let (continue_tx, continue_rx) = oneshot::channel();
    let tasks = stream::iter([update_task])
        .chain(stream::once(async move {
            continue_rx.await.unwrap();
            continuation
        }))
        .chain(stream::pending());
    let (reported_tx, reported_rx) = oneshot::channel();
    let mut reported_tx = Some(reported_tx);
    let all_rejected_only = !accept_update && !with_signal;
    let mut client = mock_worker_client();
    client
        .expect_complete_workflow_task()
        .times(if all_rejected_only { 2 } else { 1 })
        .returning(move |completion, _| {
            if all_rejected_only && reported_tx.is_some() {
                assert!(completion.commands.is_empty());
                assert!(!completion.force_create_new_workflow_task);
                assert_eq!(completion.messages.len(), update_count);
                assert!(completion.messages.iter().all(|message| {
                    message
                        .body
                        .as_ref()
                        .unwrap()
                        .type_url
                        .ends_with("Rejection")
                }));
                reported_tx.take().unwrap().send(()).unwrap();
                return Ok(RespondWorkflowTaskCompletedResponse {
                    reset_history_event_id: 3,
                    ..Default::default()
                });
            }
            let commands = completion
                .commands
                .iter()
                .map(|cmd| cmd.command_type())
                .collect::<Vec<_>>();
            let mut expected = vec![];
            if accept_update {
                expected.extend([CommandType::ProtocolMessage; 2]);
            }
            expected.extend([
                CommandType::RecordMarker,
                CommandType::CompleteWorkflowExecution,
            ]);
            assert_eq!(commands, expected);
            Ok(Default::default())
        });
    let mut mock = MocksHolder::from_client_with_custom(
        client,
        Some(tasks),
        None::<Vec<QueueResponse<PollActivityTaskQueueResponse>>>,
        None::<Vec<QueueResponse<PollNexusTaskQueueResponse>>>,
    );
    mock.worker_cfg(|cfg| cfg.max_cached_workflows = 1);
    let core = mock_worker(mock);

    let activation = core.poll_workflow_activation().await.unwrap();
    assert!(activation.is_replaying);
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
        }]
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        activation.run_id,
        vec![
            start_timer_cmd(1, Duration::from_secs(60)),
            ScheduleLocalActivity {
                seq: 1,
                activity_id: "local".to_string(),
                activity_type: "local".to_string(),
                start_to_close_timeout: Some(prost_dur!(from_secs(60))),
                ..Default::default()
            }
            .into(),
        ],
    ))
    .await
    .unwrap();

    let activation = core.poll_workflow_activation().await.unwrap();
    assert!(!activation.is_replaying);
    assert_eq!(
        activation.jobs.len(),
        update_count + usize::from(with_signal)
    );
    let mut responses = vec![];
    for job in &activation.jobs {
        if matches!(
            job.variant,
            Some(workflow_activation_job::Variant::SignalWorkflow(_))
        ) {
            assert!(with_signal);
        } else {
            let update = assert_matches!(
                job.variant.as_ref(),
                Some(workflow_activation_job::Variant::DoUpdate(update))
                    if update.run_validator => update
            );
            if accept_update && update.protocol_instance_id == "update-0" {
                responses.push(
                    UpdateResponse {
                        protocol_instance_id: update.protocol_instance_id.clone(),
                        response: Some(update_response::Response::Accepted(())),
                    }
                    .into(),
                );
                responses.push(
                    UpdateResponse {
                        protocol_instance_id: update.protocol_instance_id.clone(),
                        response: Some(update_response::Response::Completed("accepted".into())),
                    }
                    .into(),
                );
            } else {
                responses.push(
                    UpdateResponse {
                        protocol_instance_id: update.protocol_instance_id.clone(),
                        response: Some(update_response::Response::Rejected("rejected".into())),
                    }
                    .into(),
                );
            }
        }
    }
    let complete_validation = core.complete_workflow_activation(
        WorkflowActivationCompletion::from_cmds(activation.run_id, responses),
    );
    if with_signal || accept_update {
        complete_validation.await.unwrap();
    } else {
        select! {
            biased;
            activity = core.poll_activity_task() => {
                panic!("Update-only task dispatched an LA before validation: {:?}", activity.unwrap());
            }
            completed = complete_validation => completed.unwrap(),
        }
    }

    // Rejection-only speculative tasks may be discarded, so no LA may execute on their behalf.
    // Wait for the actual task report rather than allowing an arbitrary dispatch timing window.
    if all_rejected_only {
        select! {
            biased;
            activity = core.poll_activity_task() => {
                panic!("Rejected update-only task dispatched an LA: {:?}", activity.unwrap());
            }
            reported = reported_rx => reported.unwrap(),
        }
        continue_tx.send(()).unwrap();
        let activation = core.poll_workflow_activation().await.unwrap();
        assert_matches!(
            activation.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
            }]
        );
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(activation.run_id))
            .await
            .unwrap();
    }
    let activity = core.poll_activity_task().await.unwrap();
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: activity.task_token,
        result: Some(ActivityExecutionResult::ok(vec![1].into())),
    })
    .await
    .unwrap();
    let activation = core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        activation.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::ResolveActivity(result)),
        }] if result.is_local
    );
    core.complete_execution(&activation.run_id).await;
    core.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn update_with_local_acts() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_update_local_activities","id":"updates.local_activity_heartbeats","initial_roots":1,"instances":1,"workflows":["UpdateWithLocalActsWf"]}"###,
    );
    let wf_name = "update_with_local_acts";
    let mut starter = CoreWfStarter::new(wf_name);
    // Short task timeout to get activities to heartbeat without taking ages
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    starter.sdk_config.register_activities(StdActivities);

    #[workflow]
    #[derive(Default)]
    struct UpdateWithLocalActsWf {
        done: bool,
    }

    #[workflow_methods]
    impl UpdateWithLocalActsWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.wait_condition(|s| s.done).await?;
            Ok(())
        }

        #[signal]
        fn done_signal(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _: ()) {
            self.done = true;
        }

        #[update]
        async fn do_update(
            ctx: &mut WorkflowContext<Self>,
            _: (),
        ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
            ctx.execute_local_activity(
                StdActivities::delay,
                Duration::from_secs(3),
                LocalActivityOptions::default(),
            )
            .await?;
            Ok("hi".to_string())
        }
    }

    starter
        .sdk_config
        .register_workflow::<UpdateWithLocalActsWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            UpdateWithLocalActsWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();
    let update = async {
        // do a handful at once
        let updates = (1..=5).map(|_| {
            handle.execute_update(
                UpdateWithLocalActsWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
        });
        for res in join_all(updates).await {
            assert!(res.unwrap() == "hi");
        }
        handle
            .signal(
                UpdateWithLocalActsWf::done_signal,
                (),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
    };
    let run = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, run);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[tokio::test]
async fn update_rejection_sdk() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_update_rejection","id":"updates.rejection","initial_roots":1,"instances":1,"workflows":["UpdateRejectionSdkWf"]}"###,
    );
    let wf_name = "update_rejection_sdk";
    let mut starter = CoreWfStarter::new(wf_name);
    #[workflow]
    #[derive(Default)]
    struct UpdateRejectionSdkWf;

    #[workflow_methods]
    impl UpdateRejectionSdkWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.timer(Duration::from_secs(1)).await;
            Ok(())
        }

        #[update_validator(do_update)]
        fn validate_do_update(
            &self,
            _ctx: &WorkflowContextView,
            _: &(),
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Err("ahhhhh noooo".into())
        }

        #[update]
        async fn do_update(
            _ctx: &mut WorkflowContext<Self>,
            _: (),
        ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
            Ok("hi".to_string())
        }
    }

    starter
        .sdk_config
        .register_workflow::<UpdateRejectionSdkWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            UpdateRejectionSdkWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();
    let update = async {
        let res = handle
            .execute_update(
                UpdateRejectionSdkWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        assert!(res.is_err());
    };
    let run = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, run);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[tokio::test]
async fn rejected_update_does_not_evaluate_conditions_sdk() {
    #[workflow]
    #[derive(Default)]
    struct ConditionEvaluationWf {
        condition_evaluations: Cell<u32>,
        done: bool,
    }

    #[workflow_methods]
    impl ConditionEvaluationWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<u32> {
            ctx.wait_condition(|s| {
                s.condition_evaluations
                    .set(s.condition_evaluations.get() + 1);
                s.done
            })
            .await?;
            Ok(ctx.state(|s| s.condition_evaluations.get()))
        }

        #[query]
        fn condition_evaluations(&self, _ctx: &WorkflowContextView) -> u32 {
            self.condition_evaluations.get()
        }

        #[update_validator(finish)]
        fn validate_finish(
            &self,
            _ctx: &WorkflowContextView,
            accept: &bool,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            if *accept {
                Ok(())
            } else {
                Err("rejected".into())
            }
        }

        #[update]
        fn finish(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _accept: bool) {
            self.done = true;
        }
    }

    let task_queue = format!(
        "rejected_update_does_not_evaluate_conditions_sdk_{}",
        rand_6_chars()
    );
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let client = get_integ_client(integ_namespace(), None).await;
    let worker_options = WorkerOptions::new(task_queue.clone())
        .register_workflow::<ConditionEvaluationWf>()
        .unwrap()
        .build();
    let worker = temporalio_sdk::Worker::new(&runtime, client.clone(), worker_options).unwrap();
    worker
        .run_until(async {
            let handle = client
                .start_workflow(
                    ConditionEvaluationWf::run,
                    (),
                    WorkflowStartOptions::new(task_queue.clone(), task_queue).build(),
                )
                .await
                .unwrap();
            assert_eq!(
                handle
                    .query(
                        ConditionEvaluationWf::condition_evaluations,
                        (),
                        WorkflowQueryOptions::default(),
                    )
                    .await
                    .unwrap(),
                1
            );

            // Neither the rejected update nor the queries can change state, so none of their
            // activations may evaluate the condition
            handle
                .execute_update(
                    ConditionEvaluationWf::finish,
                    false,
                    WorkflowExecuteUpdateOptions::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(
                handle
                    .query(
                        ConditionEvaluationWf::condition_evaluations,
                        (),
                        WorkflowQueryOptions::default(),
                    )
                    .await
                    .unwrap(),
                1
            );

            handle
                .execute_update(
                    ConditionEvaluationWf::finish,
                    true,
                    WorkflowExecuteUpdateOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(handle.get_result(Default::default()).await.unwrap(), 2);
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn update_fail_sdk() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_update_failure","id":"updates.failure","initial_roots":1,"instances":1,"workflows":["UpdateFailSdkWf"]}"###,
    );
    let wf_name = "update_fail_sdk";
    let mut starter = CoreWfStarter::new(wf_name);
    #[workflow]
    #[derive(Default)]
    struct UpdateFailSdkWf;

    #[workflow_methods]
    impl UpdateFailSdkWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.timer(Duration::from_secs(1)).await;
            Ok(())
        }

        #[update]
        async fn do_update(
            _ctx: &mut WorkflowContext<Self>,
            _: (),
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Err("nooooo".into())
        }
    }

    starter
        .sdk_config
        .register_workflow::<UpdateFailSdkWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            UpdateFailSdkWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();
    let update = async {
        let res = handle
            .execute_update(
                UpdateFailSdkWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        assert!(res.is_err());
    };
    let run = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, run);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[tokio::test]
async fn unknown_update_rejected_sdk() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_unknown_update","id":"updates.unknown_handler","initial_roots":1,"instances":1,"workflows":["UnknownUpdateRejectedSdkWf"]}"###,
    );
    let wf_name = "unknown_update_rejected_sdk";
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_workflow::<UnknownUpdateRejectedSdkWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    let client = starter.get_core_client().await;

    #[workflow]
    #[derive(Default)]
    struct UnknownUpdateRejectedSdkWf {
        done: bool,
    }

    #[workflow_methods]
    impl UnknownUpdateRejectedSdkWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.wait_condition(|s| s.done).await?;
            Ok(())
        }

        #[update]
        async fn known_update(_ctx: &mut WorkflowContext<Self>, _: ()) {}

        #[signal]
        fn done_signal(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _: ()) {
            self.done = true;
        }
    }

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            UnknownUpdateRejectedSdkWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();
    let update = async {
        let res = handle
            .execute_update(
                UntypedUpdate::new("missing_update"),
                RawValue::from_value(&(), client.data_converter().payload_converter()),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        match res.unwrap_err() {
            temporalio_client::errors::WorkflowUpdateError::Failed(failure) => {
                assert_eq!(
                    failure.message,
                    "No update handler registered for update name missing_update"
                )
            }
            _ => panic!("expected failure"),
        }
        handle
            .signal(
                UnknownUpdateRejectedSdkWf::done_signal,
                (),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
    };
    let run = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, run);
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[tokio::test]
async fn update_timer_sequence() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_update_timer_sequence","id":"updates.timer_sequence","initial_roots":1,"instances":1,"workflows":["UpdateTimerSequenceWf"]}"###,
    );
    let wf_name = "update_timer_sequence";
    let mut starter = CoreWfStarter::new(wf_name);
    #[workflow]
    #[derive(Default)]
    struct UpdateTimerSequenceWf {
        done: bool,
    }

    #[workflow_methods]
    impl UpdateTimerSequenceWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.wait_condition(|s| s.done).await?;
            Ok(())
        }

        #[update]
        async fn do_update(
            ctx: &mut WorkflowContext<Self>,
            _: (),
        ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
            ctx.timer(Duration::from_millis(1)).await;
            ctx.timer(Duration::from_millis(1)).await;
            ctx.state_mut(|s| s.done = true);
            Ok("done".to_string())
        }
    }

    starter
        .sdk_config
        .register_workflow::<UpdateTimerSequenceWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            UpdateTimerSequenceWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();
    let update = async {
        let res = handle
            .execute_update(
                UpdateTimerSequenceWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        assert!(res.unwrap() == "done");
    };
    let run = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, run);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[tokio::test]
async fn task_failure_during_validation() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_update_validator_panic","id":"updates.validator_panic","initial_roots":1,"instances":1,"workflows":["TaskFailureDuringValidationWf"]}"###,
    );
    let wf_name = "task_failure_during_validation";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    starter
        .sdk_config
        .register_workflow::<TaskFailureDuringValidationWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    #[workflow]
    #[derive(Default)]
    struct TaskFailureDuringValidationWf {
        done: bool,
    }

    #[workflow_methods]
    impl TaskFailureDuringValidationWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.wait_condition(|state| state.done).await?;
            Ok(())
        }

        #[signal]
        fn done(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _: ()) {
            self.done = true;
        }

        #[update_validator(do_update)]
        fn validate_do_update(
            &self,
            _ctx: &WorkflowContextView,
            _: &(),
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            panic!("intentional validator panic")
        }

        #[update]
        async fn do_update(
            _ctx: &mut WorkflowContext<Self>,
            _: (),
        ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
            Ok("done".to_string())
        }
    }

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            TaskFailureDuringValidationWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();
    let update_result = async {
        let res = handle
            .execute_update(
                TaskFailureDuringValidationWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;

        handle
            .signal(
                TaskFailureDuringValidationWf::done,
                (),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
        res
    };
    let run = async {
        worker.run_until_done().await.unwrap();
    };
    let (update_result, _) = join!(update_result, run);
    assert_matches!(
        update_result,
        Err(WorkflowUpdateError::Failed(failure))
            if failure.message.contains("intentional validator panic")
    );
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[tokio::test]
async fn task_failure_during_update_handler() {
    let wf_name = "task_failure_during_update_handler";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    #[workflow]
    #[derive(Default)]
    struct TaskFailureDuringUpdateHandlerWf {
        done: bool,
    }

    #[workflow_methods]
    impl TaskFailureDuringUpdateHandlerWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.wait_condition(|state| state.done).await?;
            Ok(())
        }

        #[signal]
        fn done(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _: ()) {
            self.done = true;
        }

        #[update]
        async fn do_update(
            _ctx: &mut WorkflowContext<Self>,
            _: (),
        ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
            static FAILCT: AtomicUsize = AtomicUsize::new(0);
            if FAILCT.fetch_add(1, Ordering::Relaxed) == 0 {
                panic!("intentional update handler panic");
            }
            Ok("done".to_string())
        }
    }

    starter
        .sdk_config
        .register_workflow::<TaskFailureDuringUpdateHandlerWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            TaskFailureDuringUpdateHandlerWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();
    let update = async {
        let res = handle
            .execute_update(
                TaskFailureDuringUpdateHandlerWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        assert!(res.unwrap() == "done");
        handle
            .signal(
                TaskFailureDuringUpdateHandlerWf::done,
                (),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
    };
    let run = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, run);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
    // Verify we did not spam task failures. There should only be one.
    let history = starter.get_history().await;
    assert_eq!(
        history
            .events
            .iter()
            .filter(|he| he.event_type() == EventType::WorkflowTaskFailed)
            .count(),
        1
    );
}

#[tokio::test]
async fn task_failure_after_update() {
    let wf_name = "task_failure_after_update";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    starter
        .sdk_config
        .register_workflow::<TaskFailureAfterUpdateWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    #[workflow]
    #[derive(Default)]
    struct TaskFailureAfterUpdateWf;

    #[workflow_methods]
    impl TaskFailureAfterUpdateWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            static FAILCT: AtomicUsize = AtomicUsize::new(0);
            ctx.timer(Duration::from_millis(1)).await;
            if FAILCT.fetch_add(1, Ordering::Relaxed) < 1 {
                panic!("ahhhhhh");
            }
            Ok(())
        }

        #[update]
        async fn do_update(
            _ctx: &mut WorkflowContext<Self>,
            _: (),
        ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
            Ok("done".to_string())
        }
    }

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            TaskFailureAfterUpdateWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();
    let update = async {
        let res = handle
            .execute_update(
                TaskFailureAfterUpdateWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        assert!(res.unwrap() == "done");
    };
    let run = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, run);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
}

static BARR: LazyLock<Barrier> = LazyLock::new(|| Barrier::new(2));
static ACT_RAN: AtomicBool = AtomicBool::new(false);
#[tokio::test]
async fn worker_restarted_in_middle_of_update() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_update_worker_restart","id":"updates.worker_restart","initial_roots":1,"instances":1,"workflows":["WorkerRestartedInMiddleOfUpdateWf"],"source_dependencies":[{"name":"BlockingActivities","scope":"worker_restarted_in_middle_of_update"},{"name":"BARR"},{"name":"ACT_RAN"}]}"###,
    );
    let wf_name = "worker_restarted_in_middle_of_update";
    let mut starter = CoreWfStarter::new(wf_name);

    struct BlockingActivities;
    #[activities]
    impl BlockingActivities {
        #[activity]
        async fn blocks(_ctx: ActivityContext, echo_me: String) -> Result<String, ActivityError> {
            BARR.wait().await;
            if !ACT_RAN.fetch_or(true, Ordering::Relaxed) {
                // On first run fail the task so we'll get retried on the new worker
                return Err(anyhow!("Fail first time").into());
            }
            Ok(echo_me)
        }
    }

    starter.sdk_config.register_activities(BlockingActivities);
    starter
        .sdk_config
        .register_workflow::<WorkerRestartedInMiddleOfUpdateWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    let client = starter.get_core_client().await;

    #[workflow]
    #[derive(Default)]
    struct WorkerRestartedInMiddleOfUpdateWf {
        done: bool,
    }

    #[workflow_methods]
    impl WorkerRestartedInMiddleOfUpdateWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.wait_condition(|s| s.done).await?;
            Ok(())
        }

        #[signal]
        fn done_signal(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _: ()) {
            self.done = true;
        }

        #[update]
        async fn do_update(
            ctx: &mut WorkflowContext<Self>,
            _: (),
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            ctx.execute_activity(
                BlockingActivities::blocks,
                "hi!".to_string(),
                ActivityOptions::start_to_close_timeout(Duration::from_secs(2)),
            )
            .await?;
            Ok(())
        }
    }

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            WorkerRestartedInMiddleOfUpdateWf::run,
            (),
            WorkflowStartOptions::new(task_queue.clone(), starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();

    let wf_id = task_queue;
    let update = async {
        let res = handle
            .execute_update(
                WorkerRestartedInMiddleOfUpdateWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await;
        assert!(res.is_ok());
        handle
            .signal(
                WorkerRestartedInMiddleOfUpdateWf::done_signal,
                (),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
    };
    let core_worker = starter.get_core_worker().await;
    let mut second_starter = starter.clone_no_worker();
    let stopper = async {
        // Wait for the activity to start
        BARR.wait().await;
        core_worker.initiate_shutdown();
        // Allow it to start again, the second time
        BARR.wait().await;
        // Poke the workflow off the sticky queue to get it to complete faster than WFT timeout
        let _ = WorkflowService::reset_sticky_task_queue(
            &mut client.clone(),
            ResetStickyTaskQueueRequest {
                namespace: client.namespace(),
                execution: Some(WorkflowExecution {
                    workflow_id: wf_id.clone(),
                    run_id: "".to_string(),
                }),
            }
            .into_request(),
        )
        .await;
    };
    let run = async {
        // This run attempt will get shut down
        worker.inner_mut().run().await.unwrap();
        // Start up a new worker
        let new_worker = second_starter.get_core_worker().await;
        // Replace with new core and run again
        worker.inner_mut().with_new_core_worker(new_worker);
        worker.run_until_done().await.unwrap();
    };
    join!(update, run, stopper);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[tokio::test]
async fn update_after_empty_wft() {
    let wf_name = "update_after_empty_wft";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(StdActivities);

    static ACT_STARTED: AtomicBool = AtomicBool::new(false);

    #[workflow]
    #[derive(Default)]
    struct UpdateAfterEmptyWftWf {
        signal_received: bool,
    }

    #[workflow_methods]
    impl UpdateAfterEmptyWftWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            let sig_handle = async {
                ctx.wait_condition(|s| s.signal_received)
                    .await
                    .expect("workflow was not cancelled");
                ACT_STARTED.store(true, Ordering::Release);
                let _ = ctx
                    .execute_activity(
                        StdActivities::echo,
                        "hi!".to_string(),
                        ActivityOptions::start_to_close_timeout(Duration::from_secs(2)),
                    )
                    .await;
                ACT_STARTED.store(false, Ordering::Release);
            };
            join!(sig_handle, async {
                ctx.timer(Duration::from_secs(2)).await;
            });
            Ok(())
        }

        #[signal]
        fn signal_handler(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _: ()) {
            self.signal_received = true;
        }

        #[update]
        async fn do_update(ctx: &mut WorkflowContext<Self>, _: ()) {
            if ACT_STARTED.load(Ordering::Acquire) {
                return;
            }
            let _ = ctx
                .execute_activity(
                    StdActivities::echo,
                    "hi!".to_string(),
                    ActivityOptions::start_to_close_timeout(Duration::from_secs(2)),
                )
                .await;
        }
    }

    starter
        .sdk_config
        .register_workflow::<UpdateAfterEmptyWftWf>()
        .unwrap();
    let mut worker = starter.worker().await;
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            UpdateAfterEmptyWftWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();

    let update = async {
        handle
            .signal(
                UpdateAfterEmptyWftWf::signal_handler,
                (),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        handle
            .execute_update(
                UpdateAfterEmptyWftWf::do_update,
                (),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await
            .unwrap();
    };
    let runner = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, runner);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
}

#[tokio::test]
async fn update_lost_on_activity_mismatch() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_update_activity_mismatch","id":"updates.activity_mismatch_recovery","initial_roots":1,"instances":1,"workflows":["UpdateLostOnActivityMismatchWf"]}"###,
    );
    let wf_name = "update_lost_on_activity_mismatch";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.register_activities(StdActivities);
    starter
        .sdk_config
        .register_workflow::<UpdateLostOnActivityMismatchWf>()
        .unwrap();
    let mut worker = starter.worker().await;

    #[workflow]
    #[derive(Default)]
    struct UpdateLostOnActivityMismatchWf {
        can_run: usize,
    }

    #[workflow_methods]
    impl UpdateLostOnActivityMismatchWf {
        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            ctx.state_mut(|s| s.can_run = 1);
            for _ in 1..=3 {
                ctx.wait_condition(|s| s.can_run > 0).await?;
                let _ = ctx
                    .execute_activity(
                        StdActivities::echo,
                        "hi!".to_string(),
                        ActivityOptions::start_to_close_timeout(Duration::from_secs(2)),
                    )
                    .await;
                ctx.state_mut(|s| s.can_run -= 1);
            }
            Ok(())
        }

        #[update]
        fn do_update(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _: ()) {
            self.can_run += 1;
        }
    }

    let core_worker = worker.core_worker();
    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            UpdateLostOnActivityMismatchWf::run,
            (),
            WorkflowStartOptions::new(task_queue, starter.get_wf_id().to_owned()).build(),
        )
        .await
        .unwrap();

    let update = async {
        // Need time to get to condition
        tokio::time::sleep(Duration::from_millis(200)).await;
        // Evict wf
        core_worker.request_workflow_eviction(handle.run_id().unwrap());
        for _ in 1..=2 {
            handle
                .execute_update(
                    UpdateLostOnActivityMismatchWf::do_update,
                    (),
                    WorkflowExecuteUpdateOptions::default(),
                )
                .await
                .unwrap();
        }
    };
    let runner = async {
        worker.run_until_done().await.unwrap();
    };
    join!(update, runner);
    handle.fetch_history_and_replay(&mut worker).await.unwrap();
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[workflow]
#[derive(Default)]
struct UpdateWithStartWf {
    done: bool,
}

#[workflow_methods]
impl UpdateWithStartWf {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.wait_condition(|s| s.done).await?;
        Ok(())
    }

    #[update]
    async fn do_update(
        _ctx: &mut WorkflowContext<Self>,
        arg: String,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        if arg == "reject" {
            return Err(anyhow!("update rejected").into());
        }
        Ok(format!("hello {arg}"))
    }

    #[signal]
    fn done_signal(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _: ()) {
        self.done = true;
    }
}

#[derive(Clone, Copy)]
enum UpdateWithStartScenario {
    StartAndGetHandle,
    ExecuteOnExisting,
    UpdateFailure,
    StartConflict,
}

#[rstest::rstest]
#[case::start_and_get_handle(UpdateWithStartScenario::StartAndGetHandle)]
#[case::execute_on_existing(UpdateWithStartScenario::ExecuteOnExisting)]
#[case::update_failure(UpdateWithStartScenario::UpdateFailure)]
#[case::start_conflict(UpdateWithStartScenario::StartConflict)]
#[tokio::test]
async fn update_with_start(#[case] scenario: UpdateWithStartScenario) {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"default"},"factory":"factory_update_with_start","id":"updates.with_start","initial_roots":1,"instances":4,"workflows":["UpdateWithStartWf"]}"###,
    );
    let mut starter = CoreWfStarter::new("update_with_start");
    starter
        .sdk_config
        .register_workflow::<UpdateWithStartWf>()
        .unwrap();
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    let mut worker = starter.worker().await;
    let client = starter.get_core_client().await;
    let task_queue = starter.get_task_queue().to_owned();
    let wf_id = starter.get_wf_id().to_owned();

    let existing_run_id = if matches!(scenario, UpdateWithStartScenario::StartAndGetHandle) {
        None
    } else {
        let handle = worker
            .submit_workflow(
                UpdateWithStartWf::run,
                (),
                WorkflowStartOptions::new(task_queue.clone(), wf_id.clone()).build(),
            )
            .await
            .unwrap();
        Some(handle.run_id().unwrap().to_owned())
    };

    let core_worker = worker.core_worker();
    let interactions = async {
        let options = |conflict_policy| {
            WorkflowUpdateWithStartOptions::new(task_queue.clone(), wf_id.clone(), conflict_policy)
                .execution_timeout(Duration::from_secs(60 * 5))
                .build()
        };
        match scenario {
            UpdateWithStartScenario::StartAndGetHandle => {
                let update_handle = client
                    .start_update_with_start_workflow(
                        UpdateWithStartWf::run,
                        (),
                        UpdateWithStartWf::do_update,
                        "world".to_owned(),
                        options(WorkflowIdConflictPolicy::Fail),
                    )
                    .await
                    .unwrap();
                assert!(update_handle.workflow_run_id().is_some());
                assert_eq!(
                    update_handle.get_result(Default::default()).await.unwrap(),
                    "hello world"
                );
            }
            UpdateWithStartScenario::ExecuteOnExisting => {
                let result = client
                    .execute_update_with_start_workflow(
                        UpdateWithStartWf::run,
                        (),
                        UpdateWithStartWf::do_update,
                        "again".to_owned(),
                        options(WorkflowIdConflictPolicy::UseExisting),
                    )
                    .await
                    .unwrap();
                assert_eq!(result, "hello again");
            }
            UpdateWithStartScenario::UpdateFailure => {
                let error = client
                    .execute_update_with_start_workflow(
                        UpdateWithStartWf::run,
                        (),
                        UpdateWithStartWf::do_update,
                        "reject".to_owned(),
                        options(WorkflowIdConflictPolicy::UseExisting),
                    )
                    .await
                    .expect_err("rejected update must be returned as an update failure");
                assert_matches!(
                    error,
                    WorkflowUpdateWithStartError::Update(WorkflowUpdateError::Failed(failure))
                        if failure.message.contains("update rejected")
                );
            }
            UpdateWithStartScenario::StartConflict => {
                let error = client
                    .execute_update_with_start_workflow(
                        UpdateWithStartWf::run,
                        (),
                        UpdateWithStartWf::do_update,
                        "unused".to_owned(),
                        options(WorkflowIdConflictPolicy::Fail),
                    )
                    .await
                    .expect_err("update-with-start must fail against a running workflow");
                assert_matches!(
                    error,
                    WorkflowUpdateWithStartError::Start(WorkflowStartError::AlreadyStarted {
                        run_id: Some(run_id),
                        ..
                    }) if existing_run_id.as_deref() == Some(run_id.as_str())
                );
            }
        }

        let wf_handle = client.get_workflow_handle::<update_with_start_wf::Run>(wf_id);
        wf_handle
            .signal(
                UpdateWithStartWf::done_signal,
                (),
                WorkflowSignalOptions::default(),
            )
            .await
            .unwrap();
        wf_handle.get_result(Default::default()).await.unwrap();
        core_worker.initiate_shutdown();
    };
    let run = async {
        worker.inner_mut().run().await.unwrap();
    };
    join!(interactions, run);
    history_case.export(&starter, None).await.unwrap();
}
/// Hands out workflow task slots only against tickets the test grants, so a worker can be kept
/// from polling (without being shut down and losing its cache) while another worker takes a task.
/// Released slots do not return tickets, which keeps a poll that was already in flight when the
/// test stopped granting from taking a task the test wants another worker to get.
struct TicketedWftSlots {
    nonsticky: Semaphore,
    sticky: Semaphore,
}

impl TicketedWftSlots {
    fn tickets(&self, ctx: &dyn SlotReservationContext) -> &Semaphore {
        if ctx.is_sticky() {
            &self.sticky
        } else {
            &self.nonsticky
        }
    }

    fn grant_all(&self) {
        self.nonsticky.add_permits(1000);
        self.sticky.add_permits(1000);
    }
}

#[async_trait::async_trait]
impl SlotSupplier for TicketedWftSlots {
    type SlotKind = WorkflowSlotKind;

    async fn reserve_slot(&self, ctx: &dyn SlotReservationContext) -> SlotSupplierPermit {
        self.tickets(ctx).acquire().await.unwrap().forget();
        SlotSupplierPermit::with_user_data(())
    }

    fn try_reserve_slot(&self, ctx: &dyn SlotReservationContext) -> Option<SlotSupplierPermit> {
        self.tickets(ctx).try_acquire().ok().map(|p| {
            p.forget();
            SlotSupplierPermit::with_user_data(())
        })
    }

    fn mark_slot_used(&self, _ctx: &dyn SlotMarkUsedContext<SlotKind = Self::SlotKind>) {}

    fn release_slot(&self, _ctx: &dyn SlotReleaseContext<SlotKind = Self::SlotKind>) {}
}

/// A workflow started with a start delay gets its first task speculatively when an update arrives
/// during the delay, and the server discards that task's completion when the update is rejected.
/// The worker that handled it keeps the run cached, with initialization already run under any
/// default-enabled lang flags it used, though history never records them. If another worker that
/// lacks the flag (ex: an older SDK version mid-deploy) runs the first persisted task, and the
/// cached worker later receives the full history from the normal queue, it must replay that
/// history the same way a cold replay does.
#[tokio::test]
async fn cached_run_replays_other_workers_first_task_after_discarded_first_task() {
    let lang_flag = 2;
    let mut starter = CoreWfStarter::new("cached_run_after_discarded_first_task");
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    let mut other_starter = starter.clone_no_worker();
    other_starter.set_core_cfg_mutator(|c| c.max_cached_workflows = 0);

    let slots = Arc::new(TicketedWftSlots {
        nonsticky: Semaphore::new(1),
        sticky: Semaphore::new(0),
    });
    let mut tb = TunerBuilder::default();
    tb.workflow_slot_supplier(slots.clone());
    starter.set_core_tuner(Arc::new(tb.build()));
    starter.set_core_cfg_mutator(|c| {
        c.max_cached_workflows = 10;
        c.sticky_queue_schedule_to_start_timeout = Duration::from_secs(1);
    });
    let core = starter.get_core_worker().await;
    let client = starter.get_core_client().await;
    let workflow_id = starter.get_task_queue().to_string();
    client
        .clone()
        .start_workflow_execution(
            StartWorkflowExecutionRequest {
                namespace: client.namespace(),
                workflow_id: workflow_id.clone(),
                workflow_type: Some(WorkflowType {
                    name: "delayed".to_owned(),
                }),
                task_queue: Some(TaskQueue {
                    name: workflow_id.clone(),
                    ..Default::default()
                }),
                request_id: Uuid::new_v4().to_string(),
                workflow_start_delay: Some(prost_dur!(from_secs(2))),
                ..Default::default()
            }
            .into_request(),
        )
        .await
        .unwrap();
    let handle = client.get_workflow_handle::<UntypedWorkflow>(workflow_id);

    // Lang uses the default-enabled flag whenever it is listed, or when running live
    let init_cmds = |act: &WorkflowActivation| -> Vec<workflow_command::Variant> {
        if act.available_internal_flags.contains(&lang_flag) || !act.is_replaying {
            vec![]
        } else {
            vec![start_timer_cmd(1, Duration::from_secs(60 * 60))]
        }
    };

    let update_task = async {
        handle
            .execute_update(
                UntypedUpdate::new("upd"),
                RawValue::empty(),
                WorkflowExecuteUpdateOptions::default(),
            )
            .await
    };
    let reject_task = async {
        let act = core.poll_workflow_activation().await.unwrap();
        assert!(!act.is_replaying);
        let pid = assert_matches!(
            act.jobs.as_slice(),
            [
                WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
                },
                WorkflowActivationJob {
                    variant: Some(workflow_activation_job::Variant::DoUpdate(d)),
                },
            ] => d.protocol_instance_id.clone()
        );
        let mut cmds = init_cmds(&act);
        cmds.push(
            UpdateResponse {
                protocol_instance_id: pid,
                response: Some(update_response::Response::Rejected("nope".into())),
            }
            .into(),
        );
        let mut completion = WorkflowActivationCompletion::from_cmds(act.run_id, cmds);
        completion.add_internal_flags(lang_flag);
        core.complete_workflow_activation(completion).await.unwrap();
    };
    let (update_res, ()) = join!(update_task, reject_task);
    assert!(update_res.is_err(), "Update must be rejected");

    // The other worker, which lacks the flag, runs the first task that the server persists
    let other_core = other_starter.get_core_worker().await;
    let act = other_core.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::InitializeWorkflow(_)),
        }]
    );
    other_core
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
            act.run_id,
            start_timer_cmd(1, Duration::from_secs(60 * 60)),
        ))
        .await
        .unwrap();
    other_core.initiate_shutdown();
    // The other worker does not cache, so it evicts the run after completing the task
    while let Ok(act) = other_core.poll_workflow_activation().await {
        other_core
            .complete_workflow_activation(WorkflowActivationCompletion::empty(act.run_id))
            .await
            .unwrap();
    }
    other_core.shutdown().await;

    handle
        .signal(
            UntypedSignal::new("sig"),
            RawValue::empty(),
            WorkflowSignalOptions::default(),
        )
        .await
        .unwrap();
    slots.grant_all();

    let mut evictions = vec![];
    loop {
        let act = core.poll_workflow_activation().await.unwrap();
        let mut cmds = vec![];
        let mut signaled = false;
        for job in &act.jobs {
            match job.variant.as_ref() {
                Some(workflow_activation_job::Variant::InitializeWorkflow(_)) => {
                    cmds.extend(init_cmds(&act))
                }
                Some(workflow_activation_job::Variant::SignalWorkflow(_)) => signaled = true,
                Some(workflow_activation_job::Variant::RemoveFromCache(r)) => {
                    evictions.push((r.reason(), r.message.clone()))
                }
                _ => {}
            }
        }
        if signaled {
            cmds.push(CompleteWorkflowExecution { result: None }.into());
        }
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            act.run_id, cmds,
        ))
        .await
        .unwrap();
        if signaled {
            break;
        }
    }
    let history = starter.get_history().await;
    let event_types: Vec<_> = history.events.iter().map(|e| e.event_type()).collect();

    let replay_worker = init_core_replay_preloaded(
        "cached_run_after_discarded_first_task_replay",
        [HistoryForReplay::new(history, "fake".to_owned())],
    );
    let act = replay_worker.poll_workflow_activation().await.unwrap();
    assert!(act.is_replaying);
    let cmds = init_cmds(&act);
    replay_worker
        .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(act.run_id, cmds))
        .await
        .unwrap();
    let act = replay_worker.poll_workflow_activation().await.unwrap();
    assert_matches!(
        act.jobs.as_slice(),
        [WorkflowActivationJob {
            variant: Some(workflow_activation_job::Variant::SignalWorkflow(_)),
        }],
        "Cold replay must reach the signal. History: {event_types:?}"
    );

    assert!(
        !event_types.contains(&EventType::WorkflowTaskFailed),
        "Cached run must replay like a cold replay. Evictions: {evictions:?}, \
         history: {event_types:?}"
    );
}
