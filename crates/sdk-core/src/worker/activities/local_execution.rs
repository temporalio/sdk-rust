use parking_lot::Mutex;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use temporalio_common::protos::{
    TaskToken,
    coresdk::activity_result::{self as ar, activity_execution_result::Status},
    temporal::api::{
        command::v1::LocalExecutionActivityAttempt,
        common::v1::{Payload, Payloads},
    },
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub(crate) type WakeWorkflow = Arc<dyn Fn() + Send + Sync>;

/// Serializes the three actors that can win a race on an attempt: the activity poller,
/// activity completion, and the Workflow Task checkpoint.
pub(crate) struct LocalExecutionAttempt {
    state: Mutex<AttemptState>,
    token: watch::Sender<Adoption>,
    wake: WakeWorkflow,
    origin: Instant,
    deadline: Instant,
    scheduled: Instant,
    schedule_to_start: Option<Duration>,
    schedule_to_close: Option<Duration>,
    start_to_close: Option<Duration>,
    heartbeat_timeout: Option<Duration>,
    rejected_heartbeat: AtomicBool,
    pub(super) cancelled: CancellationToken,
    pub(super) cancel_requested: CancellationToken,
}

enum AttemptState {
    Queued,
    Running(Attempt),
    Sealed,
}

struct Attempt {
    start: Instant,
    heartbeat: Option<(Instant, Vec<Payload>)>,
    completed: Option<Box<CompletedAttempt>>,
    returned_unsuccessfully: bool,
}

#[derive(Clone)]
pub(crate) struct CompletedAttempt {
    pub(crate) attempt: LocalExecutionActivityAttempt,
    pub(crate) finished: Instant,
    pub(crate) result: Option<Payload>,
}

pub(crate) enum AttemptCheckpoint {
    NotStarted,
    Completed(CompletedAttempt),
    Running(LocalExecutionActivityAttempt),
}

#[derive(Clone)]
enum Adoption {
    Pending,
    Adopted(TaskToken),
    Discarded,
}

pub(super) enum LocalExecutionHeartbeat {
    Buffered,
    Forward(TaskToken),
    FailAfterAdoption,
}

impl LocalExecutionAttempt {
    pub(crate) fn new(
        origin: Instant,
        deadline: Instant,
        schedule: &temporalio_common::protos::temporal::api::command::v1::ScheduleActivityTaskCommandAttributes,
        wake: WakeWorkflow,
    ) -> Self {
        let duration = |d: Option<prost_types::Duration>| {
            d.and_then(|d| Duration::try_from(d).ok())
                .filter(|d| !d.is_zero())
        };
        Self {
            state: Mutex::new(AttemptState::Queued),
            token: watch::Sender::new(Adoption::Pending),
            wake,
            origin,
            deadline,
            scheduled: Instant::now(),
            schedule_to_start: duration(schedule.schedule_to_start_timeout),
            schedule_to_close: duration(schedule.schedule_to_close_timeout),
            start_to_close: duration(schedule.start_to_close_timeout),
            heartbeat_timeout: duration(schedule.heartbeat_timeout),
            rejected_heartbeat: AtomicBool::new(false),
            cancelled: CancellationToken::new(),
            cancel_requested: CancellationToken::new(),
        }
    }

    pub(crate) fn schedule_offset(&self) -> prost_types::Duration {
        self.scheduled
            .duration_since(self.origin)
            .try_into()
            .expect("valid offset")
    }

    pub(super) fn start(&self) -> Option<Duration> {
        let now = Instant::now();
        let mut state = self.state.lock();
        if !matches!(*state, AttemptState::Queued)
            || now >= self.deadline
            || [self.schedule_to_start, self.schedule_to_close]
                .into_iter()
                .flatten()
                .any(|d| self.scheduled.elapsed() >= d)
        {
            return None;
        }
        *state = AttemptState::Running(Attempt {
            start: now,
            heartbeat: None,
            completed: None,
            returned_unsuccessfully: false,
        });
        Some(now.duration_since(self.scheduled))
    }

    fn snapshot(&self, attempt: &Attempt) -> LocalExecutionActivityAttempt {
        let offset = |t: Instant| t.duration_since(self.origin).try_into().ok();
        LocalExecutionActivityAttempt {
            attempt: 1,
            start_time_offset: offset(attempt.start),
            last_heartbeat_time_offset: attempt.heartbeat.as_ref().and_then(|(t, _)| offset(*t)),
            last_heartbeat_details: attempt.heartbeat.as_ref().map(|(_, details)| Payloads {
                payloads: details.clone(),
            }),
            previous_attempt_failure: None,
        }
    }

    /// A completion at or after a deadline must go through ordinary Activity completion so the
    /// server can settle races with its timeout and choose the effective retry policy.
    pub(super) fn record_completion(&self, status: &Status, expired: bool) -> bool {
        let mut state = self.state.lock();
        let now = Instant::now();
        if let AttemptState::Running(attempt) = &mut *state {
            let within_timeouts = [
                (self.schedule_to_close, self.scheduled),
                (self.start_to_close, attempt.start),
                (
                    self.heartbeat_timeout,
                    attempt
                        .heartbeat
                        .as_ref()
                        .map_or(attempt.start, |(t, _)| *t),
                ),
            ]
            .into_iter()
            .all(|(timeout, since)| timeout.is_none_or(|d| now.duration_since(since) < d));
            if let Status::Completed(ar::Success { result }) = status
                && within_timeouts
                && !expired
            {
                attempt.completed = Some(Box::new(CompletedAttempt {
                    attempt: self.snapshot(attempt),
                    finished: now,
                    result: result.clone(),
                }));
                true
            } else {
                attempt.returned_unsuccessfully = true;
                false
            }
        } else {
            false
        }
    }

    pub(super) fn wake_workflow(&self) {
        (self.wake)();
    }

    pub(super) async fn wait_for_adoption(&self) -> Option<TaskToken> {
        let mut token = self.token.subscribe();
        let result = token
            .wait_for(|t| !matches!(t, Adoption::Pending))
            .await
            .ok()?;
        match &*result {
            Adoption::Adopted(token) => Some(token.clone()),
            _ => None,
        }
    }

    pub(super) fn heartbeat(
        &self,
        details: &[Payload],
        oversized: bool,
    ) -> LocalExecutionHeartbeat {
        let mut state = self.state.lock();
        if self.has_rejected_heartbeat() {
            return LocalExecutionHeartbeat::Buffered;
        }
        if let Some(token) = self.adopted_token() {
            return LocalExecutionHeartbeat::Forward(token);
        }
        if oversized {
            self.rejected_heartbeat.store(true, Ordering::Release);
            if let AttemptState::Running(attempt) = &mut *state {
                attempt.returned_unsuccessfully = true;
            }
            return LocalExecutionHeartbeat::FailAfterAdoption;
        }
        if let AttemptState::Running(attempt) = &mut *state {
            attempt.heartbeat = Some((Instant::now(), details.to_vec()));
        }
        LocalExecutionHeartbeat::Buffered
    }

    pub(super) fn has_rejected_heartbeat(&self) -> bool {
        self.rejected_heartbeat.load(Ordering::Acquire)
    }

    pub(super) fn adopted_token(&self) -> Option<TaskToken> {
        match &*self.token.borrow() {
            Adoption::Adopted(token) => Some(token.clone()),
            _ => None,
        }
    }

    pub(crate) fn take_success(&self) -> Option<CompletedAttempt> {
        let mut state = self.state.lock();
        let AttemptState::Running(attempt) = &mut *state else {
            return None;
        };
        let complete = attempt.completed.take()?;
        *state = AttemptState::Sealed;
        self.finish_adoption(None);
        Some(*complete)
    }

    pub(crate) fn requires_checkpoint(&self) -> bool {
        matches!(&*self.state.lock(), AttemptState::Running(a) if a.returned_unsuccessfully)
    }

    /// If polling has not started the task, nothing has to be recorded for this invocation.
    pub(crate) fn request_cancel(&self) -> bool {
        let mut state = self.state.lock();
        if matches!(*state, AttemptState::Queued) {
            *state = AttemptState::Sealed;
            self.finish_adoption(None);
            false
        } else {
            self.cancel_requested.cancel();
            true
        }
    }

    pub(crate) fn checkpoint(&self) -> AttemptCheckpoint {
        match std::mem::replace(&mut *self.state.lock(), AttemptState::Sealed) {
            AttemptState::Running(mut attempt) => {
                if let Some(completed) = attempt.completed.take() {
                    self.finish_adoption(None);
                    AttemptCheckpoint::Completed(*completed)
                } else {
                    AttemptCheckpoint::Running(self.snapshot(&attempt))
                }
            }
            _ => {
                self.finish_adoption(None);
                AttemptCheckpoint::NotStarted
            }
        }
    }

    pub(crate) fn finish_adoption(&self, token: Option<TaskToken>) {
        self.token.send_if_modified(|state| {
            if !matches!(state, Adoption::Pending) {
                return false;
            }
            *state = token.map_or(Adoption::Discarded, Adoption::Adopted);
            true
        });
    }

    pub(crate) fn discard(&self) {
        *self.state.lock() = AttemptState::Sealed;
        self.finish_adoption(None);
        self.cancelled.cancel();
    }

    pub(crate) fn abandon_adoption(&self) {
        if matches!(*self.token.borrow(), Adoption::Pending) {
            self.discard();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporalio_common::protos::temporal::api::command::v1::ScheduleActivityTaskCommandAttributes;

    #[tokio::test]
    async fn checkpoint_seals_activity_poll_and_completion_races() {
        let origin = Instant::now();
        let deadline = origin + Duration::from_secs(5);
        let make_attempt = || {
            LocalExecutionAttempt::new(
                origin,
                deadline,
                &ScheduleActivityTaskCommandAttributes::default(),
                Arc::new(|| {}),
            )
        };
        let queued = make_attempt();
        assert!(matches!(queued.checkpoint(), AttemptCheckpoint::NotStarted));
        assert!(
            queued.start().is_none(),
            "a queued attempt can't start after checkpoint"
        );

        let running = make_attempt();
        assert!(running.start().is_some());
        assert!(matches!(
            running.checkpoint(),
            AttemptCheckpoint::Running(_)
        ));
        assert!(!running.record_completion(&Status::Completed(ar::Success::default()), false));
        let server_token = TaskToken::from(vec![1, 2, 3]);
        running.finish_adoption(Some(server_token.clone()));
        assert_eq!(running.wait_for_adoption().await, Some(server_token));

        let completed = make_attempt();
        assert!(completed.start().is_some());
        assert!(completed.record_completion(&Status::Completed(ar::Success::default()), false));
        assert!(matches!(
            completed.checkpoint(),
            AttemptCheckpoint::Completed(_)
        ));
        assert!(completed.wait_for_adoption().await.is_none());
    }
}
