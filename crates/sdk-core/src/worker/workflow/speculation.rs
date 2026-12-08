use super::SpeculativeActivityPhase;
use std::time::{Duration, SystemTime};
use temporalio_common::protos::{
    TaskToken,
    constants::{LOCAL_ACTIVITY_MARKER_NAME, PATCH_MARKER_NAME},
    coresdk::workflow_commands::ScheduleActivity,
    temporal::api::{
        command::v1::{
            Command, ModifyWorkflowPropertiesCommandAttributes, RecordMarkerCommandAttributes,
            UpsertWorkflowSearchAttributesCommandAttributes, command,
        },
        enums::v1::{EventType, WorkflowHistoryFormat},
        history::v1::{
            ActivityTaskCancelRequestedEventAttributes, MarkerRecordedEventAttributes,
            TimerCanceledEventAttributes, UpsertWorkflowSearchAttributesEventAttributes,
            WorkflowPropertiesModifiedEventAttributes,
            history_event::{self, Attributes},
        },
        workflowservice::v1::{WorkflowTaskCommandOrEvent, workflow_task_command_or_event::Value},
    },
};

/// Leave time to report the ordinary result if a progress activation stalls.
pub(super) fn progress_deadline_allows(
    schedule_elapsed: Duration,
    activity_elapsed: Duration,
    heartbeat_elapsed: Duration,
    schedule_to_close: Option<Duration>,
    start_to_close: Option<Duration>,
    heartbeat: Option<Duration>,
    flush_margin: Duration,
) -> bool {
    [
        (schedule_to_close, schedule_elapsed),
        (start_to_close, activity_elapsed),
        (heartbeat, heartbeat_elapsed),
    ]
    .into_iter()
    .filter_map(|(timeout, elapsed)| {
        timeout
            .filter(|t| !t.is_zero())
            .map(|t| t.saturating_sub(elapsed))
    })
    .min()
    .is_some_and(|remaining| remaining > flush_margin)
}

pub(super) fn omit_terminal_activity_inputs(journal: &mut [WorkflowTaskCommandOrEvent]) {
    for index in 0..journal.len() {
        let (earlier, remaining) = journal.split_at_mut(index);
        let Some(Value::Event(event)) = &remaining[0].value else {
            continue;
        };
        let scheduled_position = match &event.attributes {
            Some(Attributes::ActivityTaskCompletedEventAttributes(attrs)) => {
                attrs.scheduled_event_id
            }
            Some(Attributes::ActivityTaskFailedEventAttributes(attrs)) => attrs.scheduled_event_id,
            Some(Attributes::ActivityTaskTimedOutEventAttributes(attrs)) => {
                attrs.scheduled_event_id
            }
            Some(Attributes::ActivityTaskCanceledEventAttributes(attrs)) => {
                attrs.scheduled_event_id
            }
            _ => continue,
        };
        let Some(schedule_index) = usize::try_from(scheduled_position)
            .ok()
            .and_then(|pos| pos.checked_sub(1))
        else {
            continue;
        };
        if let Some(Value::Command(command)) = earlier
            .get_mut(schedule_index)
            .and_then(|item| item.value.as_mut())
            && let Some(command::Attributes::ScheduleActivityTaskCommandAttributes(attrs)) =
                &mut command.attributes
        {
            attrs.input = None;
        }
    }
}

pub(super) enum SpeculativeStart {
    Activity(Box<ScheduleActivity>),
    Timer(Duration),
}

pub(super) enum CheckpointCommand<'a> {
    Marker(&'a RecordMarkerCommandAttributes),
    SearchAttributes(&'a UpsertWorkflowSearchAttributesCommandAttributes),
    Memo(&'a ModifyWorkflowPropertiesCommandAttributes),
    CancelTimer {
        timer_id: &'a str,
        started_event_id: i64,
    },
    CancelActivity {
        scheduled_event_id: i64,
    },
    AcceptUpdate,
    CompleteUpdate,
}

#[derive(Clone, Copy)]
pub(super) struct DeferredCommands {
    pub(super) cancellation_before: Option<i64>,
    pub(super) updates: bool,
}

impl<'a> CheckpointCommand<'a> {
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

    pub(super) fn is_deferred_cancellation(&self) -> bool {
        matches!(self, Self::CancelTimer { .. } | Self::CancelActivity { .. })
    }

    pub(super) fn is_deferred_update(&self) -> bool {
        matches!(self, Self::AcceptUpdate | Self::CompleteUpdate)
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
            Self::CancelTimer {
                timer_id,
                started_event_id,
            } => (
                EventType::TimerCanceled,
                Attributes::TimerCanceledEventAttributes(TimerCanceledEventAttributes {
                    timer_id: timer_id.to_owned(),
                    started_event_id,
                    ..Default::default()
                }),
            ),
            Self::AcceptUpdate => (
                EventType::WorkflowExecutionUpdateAccepted,
                Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(Default::default()),
            ),
            Self::CompleteUpdate => (
                EventType::WorkflowExecutionUpdateCompleted,
                Attributes::WorkflowExecutionUpdateCompletedEventAttributes(Default::default()),
            ),
            Self::CancelActivity { scheduled_event_id } => (
                EventType::ActivityTaskCancelRequested,
                Attributes::ActivityTaskCancelRequestedEventAttributes(
                    ActivityTaskCancelRequestedEventAttributes {
                        scheduled_event_id,
                        ..Default::default()
                    },
                ),
            ),
        }
    }
}

pub(super) fn speculative_start_allowed(
    history_format: i32,
    speculative_execution_disabled: bool,
    replaying: bool,
    flush_pending: bool,
    outstanding_local_activities: usize,
) -> bool {
    matches!(
        WorkflowHistoryFormat::try_from(history_format),
        Ok(WorkflowHistoryFormat::CommandsAndEvents | WorkflowHistoryFormat::EventDriven),
    ) && !speculative_execution_disabled
        && !replaying
        && !flush_pending
        && outstanding_local_activities == 0
}

pub(super) fn speculative_activity_command_allowed(
    command_task_queue: &str,
    worker_task_queue: &str,
    do_not_eagerly_execute: bool,
) -> bool {
    !do_not_eagerly_execute
        && (command_task_queue.is_empty() || command_task_queue == worker_task_queue)
}

pub(super) fn speculative_activity_budget(budget: Duration, elapsed: Duration) -> Option<Duration> {
    (elapsed < budget).then_some(budget)
}

pub(super) fn lease_checkpoint_budget(
    now: SystemTime,
    server_deadline: SystemTime,
    worker_limit: Option<Duration>,
) -> Duration {
    let remaining = server_deadline.duration_since(now).unwrap_or_default();
    // History needs to receive the completion before its deadline, not just before Core sends it.
    let server_budget = remaining - (remaining / 5).min(Duration::from_secs(5));
    worker_limit.map_or(server_budget, |limit| limit.min(server_budget))
}

pub(super) fn speculative_timer_remaining(budget: Duration, elapsed: Duration) -> Duration {
    budget.saturating_sub(elapsed)
}

pub(super) fn activity_retry_deadline(
    scheduled_offset: Duration,
    schedule_to_close: Option<Duration>,
    workflow_run_timeout: Option<Duration>,
) -> Option<Duration> {
    let schedule_to_close = schedule_to_close.filter(|d| !d.is_zero());
    let run_timeout = workflow_run_timeout.filter(|d| !d.is_zero());
    // History defaults Schedule-to-Close to the Run Timeout and caps an explicit value by it.
    match (schedule_to_close, run_timeout) {
        (Some(schedule_to_close), Some(run_timeout)) => Some(schedule_to_close.min(run_timeout)),
        _ => schedule_to_close.or(run_timeout),
    }
    .map(|timeout| scheduled_offset.saturating_add(timeout))
}

pub(super) struct SpeculativeRetryPlan {
    pub(super) next_offset: Duration,
    pub(super) continue_speculatively: bool,
}

pub(super) fn speculative_retry_plan(
    delay: Duration,
    retry_decision_offset: Duration,
    workflow_task_budget: Duration,
    flush_pending: bool,
    activity_worker_available: bool,
) -> SpeculativeRetryPlan {
    let next_offset = retry_decision_offset.saturating_add(delay);
    SpeculativeRetryPlan {
        next_offset,
        continue_speculatively: !flush_pending
            && next_offset < workflow_task_budget
            && activity_worker_available,
    }
}

pub(super) enum CompletionRouteDecision {
    Speculative,
    Flush,
    Wait,
    Ignore,
    Server(TaskToken),
}

pub(super) fn route_activity_completion(
    phase: &mut SpeculativeActivityPhase,
    completed_or_failed: bool,
) -> CompletionRouteDecision {
    match phase {
        SpeculativeActivityPhase::Running if completed_or_failed => {
            CompletionRouteDecision::Speculative
        }
        SpeculativeActivityPhase::Running => {
            *phase = SpeculativeActivityPhase::Flushing;
            CompletionRouteDecision::Flush
        }
        SpeculativeActivityPhase::Flushing => CompletionRouteDecision::Wait,
        SpeculativeActivityPhase::RetryDelay | SpeculativeActivityPhase::IdleRetry => {
            CompletionRouteDecision::Ignore
        }
        SpeculativeActivityPhase::Bound(token) => CompletionRouteDecision::Server(token.clone()),
    }
}

pub(super) fn heartbeat_server_token(phase: &SpeculativeActivityPhase) -> Option<TaskToken> {
    match phase {
        SpeculativeActivityPhase::Bound(token) => Some(token.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::server_only(60, None, 55)]
    #[case::worker_limit_is_earlier(60, Some(10), 10)]
    #[case::worker_limit_is_later(10, Some(60), 8)]
    #[case::already_expired(-1, Some(60), 0)]
    fn lease_checkpoint_budget_reserves_time_for_completion(
        #[case] remaining_seconds: i64,
        #[case] worker_limit_seconds: Option<u64>,
        #[case] expected_seconds: u64,
    ) {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let deadline = if remaining_seconds < 0 {
            now - Duration::from_secs(remaining_seconds.unsigned_abs())
        } else {
            now + Duration::from_secs(remaining_seconds.unsigned_abs())
        };
        assert_eq!(
            lease_checkpoint_budget(now, deadline, worker_limit_seconds.map(Duration::from_secs)),
            Duration::from_secs(expected_seconds),
        );
    }

    #[rstest]
    #[case::explicit_timeout(Some(2), Some(5), Some(5))]
    #[case::capped_by_run_timeout(Some(10), Some(5), Some(8))]
    #[case::defaults_to_run_timeout(Some(0), Some(5), Some(8))]
    #[case::unset_deadline(None, Some(0), None)]
    fn retry_deadline_is_measured_from_activity_schedule(
        #[case] schedule_to_close: Option<u64>,
        #[case] run_timeout: Option<u64>,
        #[case] expected: Option<u64>,
    ) {
        assert_eq!(
            activity_retry_deadline(
                Duration::from_secs(3),
                schedule_to_close.map(Duration::from_secs),
                run_timeout.map(Duration::from_secs),
            ),
            expected.map(Duration::from_secs)
        );
    }
}
