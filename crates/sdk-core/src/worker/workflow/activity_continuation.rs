use super::{
    ActivationAction, ActivationCompleteOutcome, EvictionReason, HistoryPaginator, LocalInputs,
    PermittedWFT, ServerCommandsWithWorkflowInfo, WFTReportStatus, Workflows, validate_wft,
};
use crate::{
    abstractions::TrackedOwnedMeteredSemPermit,
    worker::{ActivitySlotKind, WorkflowSlotInfo},
};
use std::{
    sync::Arc,
    time::{Instant, SystemTime},
};
use temporalio_common::protos::temporal::api::{
    common::v1::{Payloads, WorkflowExecution, WorkflowType},
    enums::v1::{EventType, VersioningBehavior},
    history::v1::{
        ActivityTaskCompletedEventAttributes, HistoryEvent, WorkflowTaskScheduledEventAttributes,
        WorkflowTaskStartedEventAttributes, history_event::Attributes,
    },
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{
        ActivityWorkflowContinuation, PollActivityTaskQueueResponse, PollWorkflowTaskQueueResponse,
        RespondActivityTaskCompletedWithStartRequest,
    },
};
use tokio::sync::oneshot;

pub(super) type EagerActivityBatch = (
    Vec<TrackedOwnedMeteredSemPermit<ActivitySlotKind>>,
    Vec<PollActivityTaskQueueResponse>,
);

#[derive(Debug)]
pub(super) struct ActivityContinuation {
    commit: parking_lot::Mutex<Option<PendingCommit>>,
}

#[derive(Debug)]
struct PendingCommit {
    request: RespondActivityTaskCompletedWithStartRequest,
    reply: oneshot::Sender<bool>,
}

pub(in crate::worker) struct ActivityContinuationOffer {
    pub execution: WorkflowExecution,
    pub workflow_type: String,
    pub scheduled_event_id: i64,
    pub offer: ActivityWorkflowContinuation,
}

impl Workflows {
    pub(super) fn activity_continuation_enabled(&self) -> bool {
        self.activity_completion_with_start
            && self.sticky_attrs.is_some()
            && self.namespace_capabilities.activity_completion_with_start()
    }

    pub(in crate::worker) async fn try_activity_continuation(
        &self,
        offer: ActivityContinuationOffer,
        task: crate::worker::client::TaskInfo,
        result: Option<Payloads>,
    ) -> bool {
        if !self.activity_continuation_enabled() || self.shutdown_token.is_cancelled() {
            return false;
        }
        let Ok(permit) = self.wft_semaphore.try_acquire_owned() else {
            return false;
        };
        let ActivityContinuationOffer {
            execution,
            workflow_type,
            scheduled_event_id,
            offer,
        } = offer;
        let Some(mut history) = offer.history else {
            return false;
        };
        let previous_started = offer.previous_workflow_task_started_event_id;
        let next_event_id = offer.expected_next_event_id;
        if previous_started <= 0
            || history.events.first().map(|e| e.event_id) != Some(previous_started + 1)
            || history.events.last().map(|e| e.event_id) != Some(next_event_id - 1)
            || scheduled_event_id <= 0
        {
            return false;
        }
        if let Some(start) = offer.deferred_activity_start {
            if start.event_id != next_event_id || start.event_id != offer.activity_started_event_id
            {
                return false;
            }
            history.events.push(start);
        }
        let workflow_time = history
            .events
            .iter()
            .filter_map(|e| e.event_time.and_then(|t| SystemTime::try_from(t).ok()))
            .fold(SystemTime::now(), SystemTime::max);
        let workflow_time = prost_types::Timestamp::from(workflow_time);
        let completed_id = history.events.last().unwrap().event_id + 1;
        let scheduled_id = completed_id + 1;
        let started_id = scheduled_id + 1;
        let task_queue = TaskQueue {
            name: self.task_queue.clone(),
            ..Default::default()
        };
        let activity_token = task.task_token.into_inner();
        history.events.extend([
            HistoryEvent {
                event_id: completed_id,
                event_time: Some(workflow_time),
                event_type: EventType::ActivityTaskCompleted.into(),
                version: offer.history_version,
                attributes: Some(Attributes::ActivityTaskCompletedEventAttributes(
                    ActivityTaskCompletedEventAttributes {
                        scheduled_event_id,
                        started_event_id: offer.activity_started_event_id,
                        result: result.clone(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
            HistoryEvent {
                event_id: scheduled_id,
                event_time: Some(workflow_time),
                event_type: EventType::WorkflowTaskScheduled.into(),
                version: offer.history_version,
                attributes: Some(Attributes::WorkflowTaskScheduledEventAttributes(
                    WorkflowTaskScheduledEventAttributes {
                        task_queue: Some(task_queue.clone()),
                        attempt: 1,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
            HistoryEvent {
                event_id: started_id,
                event_time: Some(workflow_time),
                event_type: EventType::WorkflowTaskStarted.into(),
                version: offer.history_version,
                attributes: Some(Attributes::WorkflowTaskStartedEventAttributes(
                    WorkflowTaskStartedEventAttributes {
                        scheduled_event_id: scheduled_id,
                        history_size_bytes: offer.history_size_bytes,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
        ]);
        let poll = PollWorkflowTaskQueueResponse {
            // The synthetic task must never be reported using ordinary Workflow Task RPCs.
            task_token: b"activity-continuation".to_vec(),
            workflow_execution: Some(execution),
            workflow_type: Some(WorkflowType {
                name: workflow_type,
            }),
            history: Some(history),
            previous_started_event_id: previous_started,
            started_event_id: started_id,
            started_time: Some(workflow_time),
            workflow_execution_task_queue: Some(task_queue),
            attempt: 1,
            ..Default::default()
        };
        let Ok(poll) = validate_wft(poll) else {
            return false;
        };
        let Ok((paginator, mut work)) =
            HistoryPaginator::from_poll(poll, self.client.clone()).await
        else {
            return false;
        };
        let (reply, reported) = oneshot::channel();
        work.activity_continuation = Some(Arc::new(ActivityContinuation {
            commit: parking_lot::Mutex::new(Some(PendingCommit {
                request: RespondActivityTaskCompletedWithStartRequest {
                    task_token: activity_token,
                    result,
                    resource_id: task.resource_id,
                    previous_workflow_task_started_event_id: previous_started,
                    expected_next_event_id: next_event_id,
                    history_version: offer.history_version,
                    workflow_time: Some(workflow_time),
                    history_size_bytes: offer.history_size_bytes,
                    ..Default::default()
                },
                reply,
            })),
        }));
        let permit = permit.into_used(WorkflowSlotInfo {
            workflow_type: work.workflow_type.clone(),
            is_sticky: true,
        });
        if !self.send_local(LocalInputs::ActivityContinuation(Box::new(PermittedWFT {
            work,
            permit,
            paginator,
        }))) {
            return false;
        }
        reported.await.unwrap_or(false)
    }

    pub(super) async fn report_activity_continuation(
        &self,
        run_id: &str,
        continuation: Arc<ActivityContinuation>,
        outcome: ActivationCompleteOutcome,
        eager_activities: &mut Option<EagerActivityBatch>,
    ) -> (WFTReportStatus, Option<(oneshot::Sender<bool>, bool)>) {
        let completion_time = Instant::now();
        let pending = continuation.commit.lock().take();
        let Some(PendingCommit { mut request, reply }) = pending else {
            return (WFTReportStatus::DropWft { completion_time }, None);
        };
        if let ActivationCompleteOutcome::ReportWFTSuccess(ServerCommandsWithWorkflowInfo {
            action:
                ActivationAction::WftComplete {
                    mut commands,
                    sdk_metadata,
                    force_new_wft: false,
                    local_execution: None,
                    versioning_behavior: VersioningBehavior::Unspecified,
                    messages,
                    query_responses,
                    ..
                },
            ..
        }) = outcome
            && messages.is_empty()
            && query_responses.is_empty()
            && !self.shutdown_token.is_cancelled()
        {
            let permits = self.reserve_activity_slots_for_outgoing_commands(&mut commands);
            request.commands = commands;
            request.sdk_metadata = Some(sdk_metadata);
            match self.client.complete_activity_with_start(request).await {
                Ok(response) => {
                    *eager_activities = Some((permits, response.activity_tasks));
                    return (
                        WFTReportStatus::Reported {
                            reset_last_started_to: None,
                            completion_time,
                        },
                        Some((reply, true)),
                    );
                }
                Err(err) => debug!(%err, run_id, "Activity continuation did not return a commit"),
            }
        }
        // Even an ambiguous RPC error is safe: ordinary Activity completion is fenced by the
        // same token, and cannot reapply the result if the combined commit already succeeded.
        self.request_eviction(
            run_id,
            "Discarded Activity continuation",
            EvictionReason::Unspecified,
        );
        (
            WFTReportStatus::DropWft { completion_time },
            Some((reply, false)),
        )
    }
}
