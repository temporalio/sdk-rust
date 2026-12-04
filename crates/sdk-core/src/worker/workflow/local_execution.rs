use super::PrecommitActivityPhase;
use std::time::Duration;
use temporalio_common::protos::{
    TaskToken,
    constants::{LOCAL_ACTIVITY_MARKER_NAME, PATCH_MARKER_NAME},
    temporal::api::{
        command::v1::{
            Command, ModifyWorkflowPropertiesCommandAttributes, RecordMarkerCommandAttributes,
            UpsertWorkflowSearchAttributesCommandAttributes, command,
        },
        enums::v1::{EventType, WorkflowHistoryFormat},
        history::v1::{
            MarkerRecordedEventAttributes, UpsertWorkflowSearchAttributesEventAttributes,
            WorkflowPropertiesModifiedEventAttributes, history_event,
        },
    },
};

pub(super) enum LocalMetadata<'a> {
    Marker(&'a RecordMarkerCommandAttributes),
    SearchAttributes(&'a UpsertWorkflowSearchAttributesCommandAttributes),
    Memo(&'a ModifyWorkflowPropertiesCommandAttributes),
}

impl<'a> LocalMetadata<'a> {
    pub(super) fn from_command(command: &'a Command) -> Option<Self> {
        match command.attributes.as_ref()? {
            command::Attributes::RecordMarkerCommandAttributes(attrs)
                if matches!(
                    attrs.marker_name.as_str(),
                    PATCH_MARKER_NAME | LOCAL_ACTIVITY_MARKER_NAME
                ) =>
            {
                Some(Self::Marker(attrs))
            }
            command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(attrs) => {
                Some(Self::SearchAttributes(attrs))
            }
            command::Attributes::ModifyWorkflowPropertiesCommandAttributes(attrs) => {
                Some(Self::Memo(attrs))
            }
            _ => None,
        }
    }

    pub(super) fn event(self) -> (EventType, history_event::Attributes) {
        match self {
            Self::Marker(attrs) => (
                EventType::MarkerRecorded,
                history_event::Attributes::MarkerRecordedEventAttributes(
                    MarkerRecordedEventAttributes {
                        marker_name: attrs.marker_name.clone(),
                        details: attrs.details.clone(),
                        header: attrs.header.clone(),
                        failure: attrs.failure.clone(),
                        ..Default::default()
                    },
                ),
            ),
            Self::SearchAttributes(attrs) => (
                EventType::UpsertWorkflowSearchAttributes,
                history_event::Attributes::UpsertWorkflowSearchAttributesEventAttributes(
                    UpsertWorkflowSearchAttributesEventAttributes {
                        search_attributes: attrs.search_attributes.clone(),
                        ..Default::default()
                    },
                ),
            ),
            Self::Memo(attrs) => (
                EventType::WorkflowPropertiesModified,
                history_event::Attributes::WorkflowPropertiesModifiedEventAttributes(
                    WorkflowPropertiesModifiedEventAttributes {
                        upserted_memo: attrs.upserted_memo.clone(),
                        ..Default::default()
                    },
                ),
            ),
        }
    }
}

pub(super) fn local_start_allowed(
    history_format: i32,
    replaying: bool,
    flush_pending: bool,
    outstanding_local_activities: usize,
) -> bool {
    history_format == WorkflowHistoryFormat::CommandsAndEvents as i32
        && !replaying
        && !flush_pending
        && outstanding_local_activities == 0
}

pub(super) fn local_activity_command_allowed(
    command_task_queue: &str,
    worker_task_queue: &str,
    do_not_eagerly_execute: bool,
) -> bool {
    !do_not_eagerly_execute
        && (command_task_queue.is_empty() || command_task_queue == worker_task_queue)
}

pub(super) fn local_activity_budget(budget: Duration, elapsed: Duration) -> Option<Duration> {
    (elapsed < budget).then_some(budget)
}

pub(super) fn local_timer_remaining(budget: Duration, elapsed: Duration) -> Duration {
    budget.saturating_sub(elapsed)
}

pub(super) struct PrecommitRetryPlan {
    pub(super) delay: Duration,
    pub(super) next_offset: Duration,
    pub(super) continue_locally: bool,
}

pub(super) fn precommit_retry_plan(
    delay: Duration,
    completed_offset: Duration,
    workflow_task_budget: Duration,
    flush_pending: bool,
    activity_worker_available: bool,
) -> PrecommitRetryPlan {
    let next_offset = completed_offset.saturating_add(delay);
    PrecommitRetryPlan {
        delay,
        next_offset,
        continue_locally: !flush_pending
            && next_offset < workflow_task_budget
            && activity_worker_available,
    }
}

pub(super) enum CompletionRouteDecision {
    Local,
    Flush,
    Wait,
    Ignore,
    Server(TaskToken),
}

pub(super) fn route_activity_completion(
    phase: &mut PrecommitActivityPhase,
    completed_or_failed: bool,
) -> CompletionRouteDecision {
    match phase {
        PrecommitActivityPhase::Running if completed_or_failed => CompletionRouteDecision::Local,
        PrecommitActivityPhase::Running => {
            *phase = PrecommitActivityPhase::Flushing;
            CompletionRouteDecision::Flush
        }
        PrecommitActivityPhase::Flushing => CompletionRouteDecision::Wait,
        PrecommitActivityPhase::RetryDelay | PrecommitActivityPhase::IdleRetry => {
            CompletionRouteDecision::Ignore
        }
        PrecommitActivityPhase::Bound(token) => CompletionRouteDecision::Server(token.clone()),
    }
}

pub(super) fn heartbeat_server_token(phase: &PrecommitActivityPhase) -> Option<TaskToken> {
    match phase {
        PrecommitActivityPhase::Bound(token) => Some(token.clone()),
        _ => None,
    }
}
