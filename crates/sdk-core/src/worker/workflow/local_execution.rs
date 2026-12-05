use super::PrecommitActivityPhase;
use std::time::Duration;
use temporalio_common::protos::{TaskToken, temporal::api::enums::v1::WorkflowHistoryFormat};

pub(super) fn local_start_allowed(
    history_format: i32,
    replaying: bool,
    flush_pending: bool,
    outstanding_local_activities: usize,
) -> bool {
    (history_format == WorkflowHistoryFormat::CommandsAndEvents as i32
        || history_format == WorkflowHistoryFormat::EventDriven as i32)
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
        PrecommitActivityPhase::Running if completed_or_failed => {
            *phase = PrecommitActivityPhase::CompletedQueued;
            CompletionRouteDecision::Local
        }
        PrecommitActivityPhase::Running => {
            *phase = PrecommitActivityPhase::Flushing;
            CompletionRouteDecision::Flush
        }
        PrecommitActivityPhase::Flushing => CompletionRouteDecision::Wait,
        PrecommitActivityPhase::CompletedQueued
        | PrecommitActivityPhase::RetryDelay
        | PrecommitActivityPhase::IdleRetry => CompletionRouteDecision::Ignore,
        PrecommitActivityPhase::Bound(token) => CompletionRouteDecision::Server(token.clone()),
    }
}

pub(super) fn flush_route_phase(phase: &mut PrecommitActivityPhase) -> bool {
    match phase {
        PrecommitActivityPhase::CompletedQueued => true,
        PrecommitActivityPhase::Running => {
            *phase = PrecommitActivityPhase::Flushing;
            false
        }
        PrecommitActivityPhase::RetryDelay => {
            *phase = PrecommitActivityPhase::IdleRetry;
            false
        }
        _ => false,
    }
}

pub(super) fn heartbeat_server_token(phase: &PrecommitActivityPhase) -> Option<TaskToken> {
    match phase {
        PrecommitActivityPhase::Bound(token) => Some(token.clone()),
        _ => None,
    }
}

/// Keep enough time to submit the ordinary result if a local progress activation stalls.
/// All active server timeouts must have more than the flush margin left.
pub(super) fn progress_deadline_allows(
    schedule_elapsed: Duration,
    activity_elapsed: Duration,
    heartbeat_elapsed: Duration,
    schedule_to_close: Option<Duration>,
    start_to_close: Option<Duration>,
    heartbeat: Option<Duration>,
    flush_margin: Duration,
) -> bool {
    let mut has_deadline = false;
    if let Some(timeout) = schedule_to_close {
        if !timeout.is_zero() {
            has_deadline = true;
            if timeout.saturating_sub(schedule_elapsed) <= flush_margin {
                return false;
            }
        }
    }
    if let Some(timeout) = start_to_close {
        if !timeout.is_zero() {
            has_deadline = true;
            if timeout.saturating_sub(activity_elapsed) <= flush_margin {
                return false;
            }
        }
    }
    if let Some(timeout) = heartbeat {
        if !timeout.is_zero() {
            has_deadline = true;
            if timeout.saturating_sub(heartbeat_elapsed) <= flush_margin {
                return false;
            }
        }
    }
    has_deadline
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_uses_earliest_server_activity_deadline() {
        let seconds = Duration::from_secs;
        assert!(progress_deadline_allows(
            seconds(4),
            seconds(3),
            seconds(1),
            Some(seconds(30)),
            Some(seconds(20)),
            Some(seconds(12)),
            seconds(5)
        ));
        assert!(!progress_deadline_allows(
            seconds(9),
            seconds(8),
            seconds(1),
            Some(seconds(30)),
            Some(seconds(12)),
            Some(seconds(20)),
            seconds(5)
        ));
        assert!(!progress_deadline_allows(
            seconds(8),
            seconds(2),
            seconds(1),
            Some(seconds(12)),
            Some(seconds(30)),
            Some(seconds(30)),
            seconds(5)
        ));
        assert!(!progress_deadline_allows(
            seconds(4),
            seconds(3),
            seconds(8),
            Some(seconds(30)),
            Some(seconds(20)),
            Some(seconds(12)),
            seconds(5)
        ));
        assert!(!progress_deadline_allows(
            seconds(2),
            seconds(1),
            seconds(1),
            None,
            None,
            None,
            seconds(5)
        ));
    }
}
