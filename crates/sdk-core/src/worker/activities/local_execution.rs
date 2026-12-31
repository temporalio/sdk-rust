use super::SDK_FAILURE_SOURCE;
use crate::retry_logic::ValidatedRetryPolicy;
use parking_lot::Mutex;
use std::{
    future,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::{
    TaskToken,
    coresdk::activity_result::{self as ar, activity_execution_result::Status},
    temporal::api::{
        command::v1::{
            LocalExecutionActivityAttempt, local_execution_activity_handoff::RetryBackoff,
        },
        common::v1::{Payload, Payloads},
        enums::v1::{RetryState, TimeoutType},
        failure::v1::{CanceledFailureInfo, Failure, TimeoutFailureInfo, failure::FailureInfo},
        workflowservice::v1::PollActivityTaskQueueResponse,
    },
};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;

pub(crate) type WakeWorkflow = Arc<dyn Fn() + Send + Sync>;
pub(super) type PendingHeartbeat = Box<dyn FnOnce(&TaskToken) + Send>;

/// Serializes the three actors that can win a race on an attempt: the activity poller,
/// activity completion, and the Workflow Task checkpoint.
pub(crate) struct LocalExecutionAttempt {
    state: Mutex<AttemptState>,
    token: watch::Sender<Adoption>,
    wake: WakeWorkflow,
    origin: Instant,
    deadline: Instant,
    scheduled: Instant,
    previous: Option<RetryAttempt>,
    retry_policy: ValidatedRetryPolicy,
    schedule_to_start: Option<Duration>,
    schedule_to_close: Option<Duration>,
    start_to_close: Option<Duration>,
    heartbeat_timeout: Option<Duration>,
    rejected_heartbeat: AtomicBool,
    heartbeat_changed: Notify,
    pub(super) cancelled: CancellationToken,
    pub(super) cancel_requested: CancellationToken,
}

enum AttemptState {
    Queued,
    Running(Attempt),
    Resolved(Box<ResolvedAttempt>),
    Backoff(Box<RetryAttempt>),
    AwaitingAdoption(Option<PendingHeartbeat>),
    Sealed,
}

struct Attempt {
    start: Instant,
    heartbeat: Option<(Instant, Vec<Payload>)>,
}

#[derive(Clone)]
pub(crate) struct ResolvedAttempt {
    pub(crate) attempt: LocalExecutionActivityAttempt,
    pub(crate) finished: Instant,
    pub(crate) outcome: ActivityOutcome,
}

#[derive(Clone)]
pub(crate) enum ActivityOutcome {
    Completed(Option<Payload>),
    Failed(Box<Failure>, RetryState),
}

impl ActivityOutcome {
    pub(crate) fn cancelled(details: Option<Payloads>) -> Self {
        Self::Failed(
            Box::new(Failure {
                source: SDK_FAILURE_SOURCE.to_owned(),
                failure_info: Some(FailureInfo::CanceledFailureInfo(CanceledFailureInfo {
                    details,
                    ..Default::default()
                })),
                ..Default::default()
            }),
            RetryState::CancelRequested,
        )
    }
}

#[derive(Clone)]
struct RetryAttempt {
    attempt: LocalExecutionActivityAttempt,
    finished: Instant,
    ready_at: Instant,
    failure: Failure,
}

pub(crate) enum AttemptCheckpoint {
    NotStarted,
    Resolved(ResolvedAttempt),
    Running(LocalExecutionActivityAttempt),
    Backoff(RetryBackoff),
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
    FailedLocally,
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
            previous: None,
            retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(
                schedule.retry_policy.clone().unwrap_or_default(),
            ),
            schedule_to_start: duration(schedule.schedule_to_start_timeout),
            schedule_to_close: duration(schedule.schedule_to_close_timeout),
            start_to_close: duration(schedule.start_to_close_timeout),
            heartbeat_timeout: duration(schedule.heartbeat_timeout),
            rejected_heartbeat: AtomicBool::new(false),
            heartbeat_changed: Notify::new(),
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
            || self
                .schedule_to_start
                .is_some_and(|d| now.duration_since(self.attempt_scheduled_at()) >= d)
            || self
                .schedule_to_close
                .is_some_and(|d| now.duration_since(self.scheduled) >= d)
        {
            return None;
        }
        *state = AttemptState::Running(Attempt {
            start: now,
            heartbeat: None,
        });
        Some(now.duration_since(self.scheduled))
    }

    fn snapshot(&self, attempt: &Attempt) -> LocalExecutionActivityAttempt {
        let offset = |t: Instant| t.duration_since(self.origin).try_into().ok();
        LocalExecutionActivityAttempt {
            attempt: self.number(),
            start_time_offset: offset(attempt.start),
            last_heartbeat_time_offset: attempt.heartbeat.as_ref().and_then(|(t, _)| offset(*t)),
            last_heartbeat_details: attempt
                .heartbeat
                .as_ref()
                .map(|(_, details)| Payloads {
                    payloads: details.clone(),
                })
                .or_else(|| {
                    self.previous
                        .as_ref()?
                        .attempt
                        .last_heartbeat_details
                        .clone()
                }),
            previous_attempt_failure: self.previous.as_ref().map(|p| p.failure.clone()),
        }
    }

    fn number(&self) -> i32 {
        self.previous.as_ref().map_or(1, |p| p.attempt.attempt + 1)
    }

    fn attempt_scheduled_at(&self) -> Instant {
        self.previous
            .as_ref()
            .map_or(self.scheduled, |p| p.ready_at)
    }

    pub(crate) fn next_attempt(&self, now: Instant) -> Option<Self> {
        let mut state = self.state.lock();
        self.expire_waiting_retry(&mut state, now);
        let AttemptState::Backoff(previous) = &*state else {
            return None;
        };
        if now < previous.ready_at || now >= self.deadline {
            return None;
        }
        Some(Self {
            state: Mutex::new(AttemptState::Queued),
            token: watch::Sender::new(Adoption::Pending),
            wake: self.wake.clone(),
            origin: self.origin,
            deadline: self.deadline,
            scheduled: self.scheduled,
            previous: Some((**previous).clone()),
            retry_policy: self.retry_policy.clone(),
            schedule_to_start: self.schedule_to_start,
            schedule_to_close: self.schedule_to_close,
            start_to_close: self.start_to_close,
            heartbeat_timeout: self.heartbeat_timeout,
            rejected_heartbeat: AtomicBool::new(false),
            heartbeat_changed: Notify::new(),
            cancelled: CancellationToken::new(),
            cancel_requested: CancellationToken::new(),
        })
    }

    pub(crate) fn fill_poll(
        &self,
        poll: &mut PollActivityTaskQueueResponse,
        server_start: SystemTime,
    ) {
        poll.attempt = self.number();
        poll.current_attempt_scheduled_time =
            Some((server_start + self.attempt_scheduled_at().duration_since(self.origin)).into());
        poll.heartbeat_details = self
            .previous
            .as_ref()
            .and_then(|p| p.attempt.last_heartbeat_details.clone());
    }

    fn next_timeout(&self, attempt: &Attempt) -> Option<(Instant, TimeoutType)> {
        [
            (
                self.schedule_to_close,
                self.scheduled,
                TimeoutType::ScheduleToClose,
            ),
            (
                self.start_to_close,
                attempt.start,
                TimeoutType::StartToClose,
            ),
            (
                self.heartbeat_timeout,
                attempt
                    .heartbeat
                    .as_ref()
                    .map_or(attempt.start, |(t, _)| *t),
                TimeoutType::Heartbeat,
            ),
        ]
        .into_iter()
        .filter_map(|(duration, start, kind)| Some((start.checked_add(duration?)?, kind)))
        .min_by_key(|(at, _)| *at)
    }

    fn timeout_failure(kind: TimeoutType, attempt: &LocalExecutionActivityAttempt) -> Failure {
        Failure {
            message: "Activity attempt timed out".to_owned(),
            source: SDK_FAILURE_SOURCE.to_owned(),
            failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                timeout_type: kind as i32,
                last_heartbeat_details: attempt.last_heartbeat_details.clone(),
            })),
            ..Default::default()
        }
    }

    fn waiting_retry<'a>(&'a self, state: &'a AttemptState) -> Option<&'a RetryAttempt> {
        match state {
            AttemptState::Queued => self.previous.as_ref(),
            AttemptState::Backoff(retry) => Some(retry.as_ref()),
            _ => None,
        }
    }

    fn expire_waiting_retry(&self, state: &mut AttemptState, now: Instant) {
        let Some(retry) = self.waiting_retry(state) else {
            return;
        };
        let next = [
            (
                self.schedule_to_close,
                self.scheduled,
                TimeoutType::ScheduleToClose,
            ),
            (
                self.schedule_to_start,
                retry.ready_at,
                TimeoutType::ScheduleToStart,
            ),
        ]
        .into_iter()
        .filter_map(|(duration, start, kind)| Some((start.checked_add(duration?)?, kind)))
        .min_by_key(|(at, _)| *at);
        if let Some((at, kind)) = next.filter(|(at, _)| *at <= now) {
            let snapshot = retry.attempt.clone();
            let failure = Self::timeout_failure(kind, &snapshot);
            self.settle(
                state,
                snapshot,
                at,
                ActivityOutcome::Failed(Box::new(failure), RetryState::Timeout),
            );
        }
    }

    fn settle(
        &self,
        state: &mut AttemptState,
        attempt: LocalExecutionActivityAttempt,
        finished: Instant,
        outcome: ActivityOutcome,
    ) {
        if let ActivityOutcome::Failed(failure, RetryState::InProgress) = outcome {
            let application = match &failure.failure_info {
                Some(FailureInfo::ApplicationFailureInfo(info)) => Some(info),
                _ => None,
            };
            let schedule_deadline = self
                .schedule_to_close
                .and_then(|d| self.scheduled.checked_add(d));
            let delay = self.retry_policy.next_retry_delay(
                NonZeroU32::new(self.number() as u32).expect("attempts start at one"),
                application,
            );
            let non_retryable = match &failure.failure_info {
                Some(FailureInfo::ApplicationFailureInfo(info)) => {
                    info.non_retryable || self.retry_policy.is_non_retryable_type(&info.r#type)
                }
                Some(FailureInfo::TimeoutFailureInfo(info)) => {
                    let kind = info.timeout_type();
                    !matches!(kind, TimeoutType::StartToClose | TimeoutType::Heartbeat)
                        || self.retry_policy.is_non_retryable_type(&format!(
                            "TemporalTimeout:{}",
                            kind.as_str_name()
                        ))
                }
                Some(FailureInfo::ServerFailureInfo(info)) => info.non_retryable,
                Some(
                    FailureInfo::TerminatedFailureInfo(_) | FailureInfo::CanceledFailureInfo(_),
                ) => true,
                _ => false,
            };
            let reason = if non_retryable {
                RetryState::NonRetryableFailure
            } else if self.cancel_requested.is_cancelled() {
                RetryState::CancelRequested
            } else if delay.is_none() || self.number() >= i32::MAX - 1 {
                RetryState::MaximumAttemptsReached
            } else if let Some(ready_at) = delay.and_then(|d| finished.checked_add(d))
                && schedule_deadline.is_none_or(|deadline| ready_at < deadline)
            {
                if ready_at < self.deadline && ready_at > Instant::now() {
                    let wake = self.wake.clone();
                    let stop = self.cancelled.clone();
                    tokio::spawn(async move {
                        tokio::select! {
                            () = tokio::time::sleep_until(ready_at.into()) => wake(),
                            () = stop.cancelled() => {},
                        }
                    });
                }
                *state = AttemptState::Backoff(Box::new(RetryAttempt {
                    attempt,
                    finished,
                    ready_at,
                    failure: *failure,
                }));
                self.discard_adoption();
                return;
            } else {
                RetryState::Timeout
            };
            *state = AttemptState::Resolved(Box::new(ResolvedAttempt {
                attempt,
                finished,
                outcome: ActivityOutcome::Failed(failure, reason),
            }));
        } else {
            *state = AttemptState::Resolved(Box::new(ResolvedAttempt {
                attempt,
                finished,
                outcome,
            }));
        }
        self.discard_adoption();
    }

    pub(super) fn record_completion(&self, status: &Status) -> bool {
        let mut state = self.state.lock();
        let now = Instant::now();
        let AttemptState::Running(attempt) = &*state else {
            return false;
        };
        let snapshot = self.snapshot(attempt);
        let outcome =
            if let Some((at, kind)) = self.next_timeout(attempt).filter(|(at, _)| *at <= now) {
                self.settle_timeout(&mut state, snapshot, at, kind);
                return true;
            } else {
                match status {
                    Status::Completed(ar::Success { result }) => {
                        ActivityOutcome::Completed(result.clone())
                    }
                    Status::Failed(failure) => ActivityOutcome::Failed(
                        Box::new(failure.failure.clone().unwrap_or_default()),
                        RetryState::InProgress,
                    ),
                    Status::Cancelled(cancellation) if self.cancel_requested.is_cancelled() => {
                        let details =
                            cancellation
                                .failure
                                .as_ref()
                                .and_then(|f| match &f.failure_info {
                                    Some(FailureInfo::CanceledFailureInfo(info)) => {
                                        info.details.clone()
                                    }
                                    _ => None,
                                });
                        ActivityOutcome::cancelled(details)
                    }
                    Status::Cancelled(_) => ActivityOutcome::Failed(
                        Box::new(Failure {
                            source: SDK_FAILURE_SOURCE.to_owned(),
                            ..Failure::application_failure(
                                "Activity worker cancelled the attempt".into(),
                                false,
                            )
                        }),
                        RetryState::InProgress,
                    ),
                    Status::WillCompleteAsync(_) => {
                        unreachable!("asynchronous completion rejected before recording")
                    }
                }
            };
        self.settle(&mut state, snapshot, now, outcome);
        true
    }

    fn settle_timeout(
        &self,
        state: &mut AttemptState,
        snapshot: LocalExecutionActivityAttempt,
        at: Instant,
        kind: TimeoutType,
    ) {
        let failure = Self::timeout_failure(kind, &snapshot);
        let reason = if kind == TimeoutType::ScheduleToClose {
            RetryState::Timeout
        } else {
            RetryState::InProgress
        };
        self.settle(
            state,
            snapshot,
            at,
            ActivityOutcome::Failed(Box::new(failure), reason),
        );
    }

    pub(super) async fn wait_for_local_timeout(&self) {
        loop {
            let next = {
                let mut state = self.state.lock();
                if let AttemptState::Running(attempt) = &*state {
                    let next = self.next_timeout(attempt);
                    if let Some((at, kind)) = next.filter(|(at, _)| *at <= Instant::now()) {
                        let snapshot = self.snapshot(attempt);
                        self.settle_timeout(&mut state, snapshot, at, kind);
                        break;
                    }
                    next
                } else {
                    None
                }
            };
            let Some((deadline, _)) = next else {
                return future::pending().await;
            };
            tokio::select! {
                () = tokio::time::sleep_until(deadline.into()) => {},
                () = self.heartbeat_changed.notified() => {},
            }
        }
        self.wake_workflow();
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
        oversized: Option<Failure>,
        defer: impl FnOnce() -> PendingHeartbeat,
    ) -> LocalExecutionHeartbeat {
        let mut state = self.state.lock();
        if self.has_rejected_heartbeat() {
            return LocalExecutionHeartbeat::Buffered;
        }
        if let Some(token) = self.adopted_token() {
            return LocalExecutionHeartbeat::Forward(token);
        }
        if let AttemptState::Running(attempt) = &*state
            && let Some((at, kind)) = self
                .next_timeout(attempt)
                .filter(|(at, _)| *at <= Instant::now())
        {
            let snapshot = self.snapshot(attempt);
            self.settle_timeout(&mut state, snapshot, at, kind);
            return LocalExecutionHeartbeat::FailedLocally;
        }
        if let Some(failure) = oversized {
            self.rejected_heartbeat.store(true, Ordering::Release);
            if let AttemptState::Running(attempt) = &*state {
                let snapshot = self.snapshot(attempt);
                self.settle(
                    &mut state,
                    snapshot,
                    Instant::now(),
                    ActivityOutcome::Failed(Box::new(failure), RetryState::InProgress),
                );
                return LocalExecutionHeartbeat::FailedLocally;
            }
            return LocalExecutionHeartbeat::FailAfterAdoption;
        }
        if let AttemptState::Running(attempt) = &mut *state {
            attempt.heartbeat = Some((Instant::now(), details.to_vec()));
            self.heartbeat_changed.notify_one();
        } else if let AttemptState::AwaitingAdoption(heartbeat) = &mut *state {
            *heartbeat = Some(defer());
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

    pub(crate) fn take_outcome(&self) -> Option<ResolvedAttempt> {
        let mut state = self.state.lock();
        self.expire_waiting_retry(&mut state, Instant::now());
        if !matches!(&*state, AttemptState::Resolved(_)) {
            return None;
        }
        match std::mem::replace(&mut *state, AttemptState::Sealed) {
            AttemptState::Resolved(resolved) => Some(*resolved),
            _ => unreachable!(),
        }
    }

    pub(crate) fn requires_checkpoint(&self) -> bool {
        matches!(&*self.state.lock(), AttemptState::Backoff(retry) if retry.ready_at >= self.deadline)
    }

    /// If polling has not started the task, nothing has to be recorded for this invocation.
    pub(crate) fn request_cancel(&self) -> bool {
        let mut state = self.state.lock();
        if matches!(*state, AttemptState::Queued) && self.previous.is_none() {
            *state = AttemptState::Sealed;
            self.discard_adoption();
            false
        } else {
            self.cancel_requested.cancel();
            if let Some(previous) = self.waiting_retry(&state) {
                let mut snapshot = previous.attempt.clone();
                snapshot.start_time_offset = None;
                snapshot.last_heartbeat_time_offset = None;
                let outcome = ActivityOutcome::cancelled(snapshot.last_heartbeat_details.clone());
                self.settle(&mut state, snapshot, Instant::now(), outcome);
            }
            true
        }
    }

    pub(crate) fn checkpoint(&self) -> AttemptCheckpoint {
        let mut state = self.state.lock();
        let now = Instant::now();
        self.expire_waiting_retry(&mut state, now);
        if let AttemptState::Running(attempt) = &*state
            && let Some((at, kind)) = self.next_timeout(attempt).filter(|(at, _)| *at <= now)
        {
            let snapshot = self.snapshot(attempt);
            self.settle_timeout(&mut state, snapshot, at, kind);
            self.cancelled.cancel();
        }
        let retry = match std::mem::replace(&mut *state, AttemptState::Sealed) {
            AttemptState::Running(attempt) => {
                *state = AttemptState::AwaitingAdoption(None);
                return AttemptCheckpoint::Running(self.snapshot(&attempt));
            }
            AttemptState::Resolved(completed) => return AttemptCheckpoint::Resolved(*completed),
            AttemptState::Backoff(retry) => *retry,
            AttemptState::Queued | AttemptState::Sealed | AttemptState::AwaitingAdoption(_) => {
                self.discard_adoption();
                let Some(retry) = &self.previous else {
                    return AttemptCheckpoint::NotStarted;
                };
                retry.clone()
            }
        };
        self.cancelled.cancel();
        AttemptCheckpoint::Backoff(RetryBackoff {
            last_attempt: retry.attempt.attempt,
            failure_time_offset: retry.finished.duration_since(self.origin).try_into().ok(),
            failure: Some(retry.failure),
            last_heartbeat_details: retry.attempt.last_heartbeat_details,
        })
    }

    pub(crate) fn finish_adoption(&self, token: TaskToken) {
        let mut state = self.state.lock();
        if let AttemptState::AwaitingAdoption(heartbeat) = &mut *state {
            // Enqueue before publishing the token so a newer heartbeat or completion cannot
            // overtake the buffered heartbeat.
            if let Some(heartbeat) = heartbeat.take() {
                heartbeat(&token);
            }
            *state = AttemptState::Sealed;
            self.token.send_replace(Adoption::Adopted(token));
        }
    }

    fn discard_adoption(&self) {
        self.token.send_if_modified(|state| {
            if !matches!(state, Adoption::Pending) {
                return false;
            }
            *state = Adoption::Discarded;
            true
        });
    }

    pub(crate) fn discard(&self) {
        *self.state.lock() = AttemptState::Sealed;
        self.discard_adoption();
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
    use temporalio_common::protos::temporal::api::{
        command::v1::ScheduleActivityTaskCommandAttributes, common::v1::RetryPolicy,
        failure::v1::ApplicationFailureInfo,
    };

    #[rstest::rstest]
    #[case::retry_still_queued(false)]
    #[case::retry_already_running(true)]
    #[tokio::test]
    async fn checkpoint_never_dispatches_a_queued_retry(#[case] started: bool) {
        let origin = Instant::now();
        let first = LocalExecutionAttempt::new(
            origin,
            origin + Duration::from_secs(5),
            &ScheduleActivityTaskCommandAttributes {
                retry_policy: Some(RetryPolicy {
                    maximum_attempts: 2,
                    ..Default::default()
                }),
                ..Default::default()
            },
            Arc::new(|| {}),
        );
        assert!(first.start().is_some());
        let failure = Failure {
            message: "first attempt failed".into(),
            source: "Activity".into(),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    next_retry_delay: Some(prost_types::Duration::default()),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        assert!(first.record_completion(&Status::Failed(ar::Failure {
            failure: Some(failure.clone()),
            ..Default::default()
        })));
        let retry = first.next_attempt(Instant::now()).unwrap();
        if started {
            assert!(retry.start().is_some());
            let AttemptCheckpoint::Running(snapshot) = retry.checkpoint() else {
                panic!("a started retry must be adopted, not rescheduled");
            };
            assert_eq!(snapshot.attempt, 2);
            assert_eq!(snapshot.previous_attempt_failure, Some(failure));
        } else {
            let AttemptCheckpoint::Backoff(backoff) = retry.checkpoint() else {
                panic!("a queued retry must be handed off in backoff");
            };
            assert_eq!(backoff.last_attempt, 1);
            assert_eq!(backoff.failure, Some(failure));
            assert!(retry.start().is_none());
        }
    }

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
        assert!(!running.record_completion(&Status::Completed(ar::Success::default())));
        let server_token = TaskToken::from(vec![1, 2, 3]);
        running.finish_adoption(server_token.clone());
        assert_eq!(running.wait_for_adoption().await, Some(server_token));

        let completed = make_attempt();
        assert!(completed.start().is_some());
        assert!(completed.record_completion(&Status::Completed(ar::Success::default())));
        assert!(matches!(
            completed.checkpoint(),
            AttemptCheckpoint::Resolved(_)
        ));
        assert!(completed.wait_for_adoption().await.is_none());
    }
}
