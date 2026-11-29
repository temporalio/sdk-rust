use crate::{
    MetricsContext, TaskToken,
    abstractions::{MeteredPermitDealer, OwnedMeteredSemPermit, UsedMeteredSemPermit, dbg_panic},
    protosext::ValidScheduleLA,
    telemetry::metrics::{
        FailureReason, activity_type, failure_reason, should_record_failure_metric, workflow_type,
    },
    worker::{
        LocalActivitySlotKind,
        workflow::{HeartbeatTimeoutMsg, LocalActivityNotification},
    },
};
use futures_util::{
    Stream, StreamExt, future, future::AbortRegistration, stream, stream::BoxStream,
};
use parking_lot::{Mutex, MutexGuard};
use std::{
    collections::{HashMap, hash_map::Entry},
    fmt::{Debug, Formatter},
    num::NonZero,
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::{
    coresdk::{
        LocalActivitySlotInfo,
        activity_result::{Cancellation, Failure as ActFail, Success},
        activity_task::{
            ActivityCancelReason, ActivityTask, Start, WorkflowTaskAttempt, activity_task,
        },
    },
    temporal::api::{
        common::v1::WorkflowExecution,
        enums::v1::TimeoutType,
        failure::v1::{Failure as APIFailure, TimeoutFailureInfo, failure},
    },
};
use tokio::{
    sync::{
        Notify,
        mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    },
    task::JoinHandle,
    time::{Instant as TokioInstant, sleep, sleep_until},
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::Span;

#[allow(clippy::large_enum_variant)] // Timeouts are relatively rare
#[derive(Debug)]
pub(crate) enum NextPendingLAAction {
    /// Send the activity task to lang
    Dispatch(ActivityTask),
    /// The worker must re-feed this completion back through the machines. Includes timeouts.
    Autocomplete(LACompleteAction),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelDelivery {
    NotRequested,
    Queued,
    Delivered,
}

#[derive(Debug)]
struct LocalInFlightActInfo {
    la_info: NewLocalAct,
    dispatch_time: Instant,
    attempt: u32,
    cancel: CancelDelivery,
    _permit: UsedMeteredSemPermit<LocalActivitySlotKind>,
}

impl LocalInFlightActInfo {
    fn has_undelivered_cancel(&self, run_id: &str) -> bool {
        self.la_info.workflow_exec_info.run_id == run_id && self.cancel == CancelDelivery::Queued
    }
}

#[derive(Debug, Clone)]
pub(crate) enum LocalActivityExecutionResult {
    Completed(Success),
    Failed(ActFail),
    TimedOut(ActFail),
    Cancelled(Cancellation),
}
impl LocalActivityExecutionResult {
    pub(crate) fn empty_cancel() -> Self {
        Self::Cancelled(Cancellation::from_details(None))
    }
    pub(crate) fn timeout(tt: TimeoutType) -> Self {
        Self::TimedOut(ActFail {
            failure: Some(APIFailure {
                message: "Activity timed out".to_string(),
                failure_info: Some(failure::FailureInfo::TimeoutFailureInfo(
                    TimeoutFailureInfo {
                        timeout_type: tt as i32,
                        last_heartbeat_details: None,
                    },
                )),
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    fn get_timeout_type(&self) -> Option<TimeoutType> {
        match self {
            Self::TimedOut(ActFail {
                failure:
                    Some(APIFailure {
                        failure_info:
                            Some(failure::FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                                timeout_type,
                                ..
                            })),
                        ..
                    }),
                ..
            }) => TimeoutType::try_from(*timeout_type).ok(),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LocalActivityResolution {
    pub(crate) seq: u32,
    pub(crate) result: LocalActivityExecutionResult,
    pub(crate) runtime: Duration,
    pub(crate) attempt: u32,
    pub(crate) backoff: Option<prost_types::Duration>,
    pub(crate) original_schedule_time: Option<SystemTime>,
}

#[derive(Clone)]
pub(crate) struct NewLocalAct {
    pub(crate) schedule_cmd: ValidScheduleLA,
    pub(crate) workflow_type: String,
    pub(crate) workflow_exec_info: WorkflowExecution,
    pub(crate) schedule_time: SystemTime,
    /// The workflow task in which the run dispatched this request. Retries reuse it.
    pub(crate) workflow_task: Option<WorkflowTaskAttempt>,
}

impl NewLocalAct {
    fn timeout_resolution(
        &self,
        kind: TimeoutType,
        attempt: u32,
        runtime: Duration,
    ) -> LocalActivityResolution {
        LocalActivityResolution {
            seq: self.schedule_cmd.seq,
            result: LocalActivityExecutionResult::timeout(kind),
            runtime,
            attempt,
            backoff: None,
            original_schedule_time: self.schedule_cmd.original_schedule_time,
        }
    }
}

impl Debug for NewLocalAct {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "LocalActivity({}, {})",
            self.schedule_cmd.seq, self.schedule_cmd.activity_type
        )
    }
}

#[derive(Debug, derive_more::From)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum LocalActRequest {
    New(NewLocalAct),
    Cancel(ExecutingLAId),
    /// Cancel every local activity of a run that is terminating or being evicted. Unlike `Cancel`,
    /// this never yields an immediate resolution: the run cannot use one, and applying it would
    /// activate lang with a cancellation the eviction or completion itself caused.
    #[from(ignore)]
    CancelAllInRun(String),
    #[from(ignore)]
    InvalidateRun(String),
    StartHeartbeatTimeout {
        send_on_elapse: HeartbeatTimeoutMsg,
        deadline: Instant,
        abort_reg: AbortRegistration,
    },
    /// Tell the LA manager that a workflow task was responded to (completed or failed) for a
    /// certain run id
    #[from(ignore)]
    IndicateWorkflowTaskCompleted(String),
}

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(crate) struct ExecutingLAId {
    pub(crate) run_id: String,
    pub(crate) seq_num: u32,
}

pub(crate) struct LocalActivityManager {
    /// Just so we can provide activity tasks the same namespace as the worker
    namespace: String,
    /// Sink for new activity execution requests
    act_req_tx: UnboundedSender<PendingAttempt>,
    /// Cancels need a different queue since they should be taken first, and don't take a permit
    cancels_req_tx: UnboundedSender<CancelOrTimeout>,
    /// For the emission of heartbeat timeouts and cancel delivery notices, back into the workflow
    /// machines. This channel needs to come in from above us, because we cannot rely on callers
    /// getting the next activation as a way to deliver them.
    workflow_notify_tx: UnboundedSender<LocalActivityNotification>,
    /// Wakes every time a complete is processed
    complete_notify: Notify,
    /// Set once workflows have finished shutting down, and thus we know we will no longer receive
    /// any requests to spawn new LAs
    workflows_have_shut_down: CancellationToken,

    rcvs: tokio::sync::Mutex<RcvChans>,
    shutdown_complete_tok: CancellationToken,
    dat: Mutex<LAMData>,
    /// Note that these metrics do *not* include the `worker_type` label, as every metric
    /// emitted here is already specific to local activities via the metric name.
    metrics: MetricsContext,
}

struct LocalActivityInfo {
    task_token: TaskToken,
    /// Preserve the attempt reported when a deadline expires between retries.
    attempt: u32,
    /// Prevents shutdown from dropping work already requested by a workflow while allowing retry
    /// backoffs to be abandoned after workflows stop.
    queued_for_dispatch: bool,
    /// A retry or queue timeout must stop when another path resolves this attempt.
    pending_task: Option<AbortOnDropHandle<()>>,
    timeout_bag: Option<TimeoutBag>,
    /// True once the first workflow task this LA started in has elapsed
    first_wft_has_ended: bool,
    /// Attempts at executing this LA during the current WFT
    attempts_in_wft: usize,
}

impl LocalActivityInfo {
    fn schedule_expired(&self) -> bool {
        self.timeout_bag
            .as_ref()
            .and_then(|bag| bag.schedule_deadline)
            .is_some_and(|deadline| deadline <= TokioInstant::now())
    }
}

struct LAMData {
    /// Maps local activity identifiers to information about them
    la_info: HashMap<ExecutingLAId, LocalActivityInfo>,
    /// Activities that have been issued to lang but not yet completed
    outstanding_activity_tasks: HashMap<TaskToken, LocalInFlightActInfo>,
    next_tt_num: u32,
}

impl LAMData {
    fn gen_next_token(&mut self) -> TaskToken {
        self.next_tt_num += 1;
        TaskToken::new_local_activity_token(self.next_tt_num.to_le_bytes())
    }
}

impl LocalActivityManager {
    pub(crate) fn new(
        namespace: String,
        permit_dealer: MeteredPermitDealer<LocalActivitySlotKind>,
        workflow_notify_tx: UnboundedSender<LocalActivityNotification>,
        metrics_context: MetricsContext,
    ) -> Self {
        let (act_req_tx, act_req_rx) = unbounded_channel();
        let (cancels_req_tx, cancels_req_rx) = unbounded_channel();
        let shutdown_complete_tok = CancellationToken::new();
        Self {
            namespace,
            rcvs: tokio::sync::Mutex::new(RcvChans::new(
                act_req_rx,
                permit_dealer,
                cancels_req_rx,
                shutdown_complete_tok.clone(),
            )),
            act_req_tx,
            cancels_req_tx,
            workflow_notify_tx,
            complete_notify: Notify::new(),
            shutdown_complete_tok,
            dat: Mutex::new(LAMData {
                outstanding_activity_tasks: Default::default(),
                la_info: Default::default(),
                next_tt_num: 0,
            }),
            workflows_have_shut_down: Default::default(),
            metrics: metrics_context,
        }
    }

    #[cfg(test)]
    fn test(max_concurrent: usize) -> Self {
        Self::test_with_notifications(max_concurrent).0
    }

    #[cfg(test)]
    fn test_with_notifications(
        max_concurrent: usize,
    ) -> (Self, UnboundedReceiver<LocalActivityNotification>) {
        use crate::worker::tuner::FixedSizeSlotSupplier;
        use std::sync::Arc;

        let ss = Arc::new(FixedSizeSlotSupplier::new(max_concurrent));
        let (notify_tx, notify_rx) = unbounded_channel();
        let lam = Self::new(
            "fake_ns".to_string(),
            MeteredPermitDealer::new(
                ss,
                MetricsContext::no_op(),
                None,
                Arc::new(Default::default()),
                None,
            ),
            notify_tx,
            MetricsContext::no_op(),
        );
        (lam, notify_rx)
    }

    #[cfg(test)]
    pub(crate) fn num_outstanding(&self) -> usize {
        self.dat.lock().outstanding_activity_tasks.len()
    }

    #[cfg(test)]
    fn num_in_backoff(&self) -> usize {
        self.dat
            .lock()
            .la_info
            .values()
            .filter(|lai| !lai.queued_for_dispatch && lai.pending_task.is_some())
            .count()
    }

    pub(crate) fn enqueue(
        &self,
        reqs: impl IntoIterator<Item = LocalActRequest>,
    ) -> Vec<LocalActivityResolution> {
        if self.workflows_have_shut_down.is_cancelled() {
            dbg_panic!("Tried to enqueue local activity after workflows were shut down");
            return vec![];
        }
        let mut immediate_resolutions = vec![];
        for req in reqs {
            match req {
                LocalActRequest::New(mut act) => {
                    act.schedule_cmd.attempt = act.schedule_cmd.attempt.max(1);
                    debug!(local_activity=?act, "Queuing local activity");
                    let id = ExecutingLAId {
                        run_id: act.workflow_exec_info.run_id.clone(),
                        seq_num: act.schedule_cmd.seq,
                    };
                    let mut dlock = self.dat.lock();
                    let tt = dlock.gen_next_token();
                    match dlock.la_info.entry(id) {
                        Entry::Occupied(o) => {
                            dbg_panic!(
                                "Tried to queue already-executing local activity {:?}",
                                o.key()
                            );
                            continue;
                        }
                        Entry::Vacant(ve) => {
                            match TimeoutBag::new(&act, tt.clone(), self.cancels_req_tx.clone()) {
                                Ok(timeout_bag) => {
                                    let attempt = act.schedule_cmd.attempt;
                                    let scheduled = act.schedule_time;
                                    let pending_task = PendingAttempt::enqueue(
                                        act,
                                        tt.clone(),
                                        attempt,
                                        scheduled,
                                        timeout_bag.schedule_deadline,
                                        &self.act_req_tx,
                                        &self.cancels_req_tx,
                                    )
                                    .map(|timer| AbortOnDropHandle::new(tokio::spawn(timer)));
                                    ve.insert(LocalActivityInfo {
                                        task_token: tt,
                                        attempt,
                                        queued_for_dispatch: true,
                                        pending_task,
                                        timeout_bag: Some(timeout_bag),
                                        first_wft_has_ended: false,
                                        attempts_in_wft: 0,
                                    });
                                }
                                Err(res) => immediate_resolutions.push(res),
                            }
                        }
                    }
                }
                LocalActRequest::StartHeartbeatTimeout {
                    send_on_elapse,
                    deadline,
                    abort_reg,
                } => {
                    let chan = self.workflow_notify_tx.clone();
                    tokio::spawn(future::Abortable::new(
                        async move {
                            tokio::time::sleep_until(deadline.into()).await;
                            let _ = chan
                                .send(LocalActivityNotification::HeartbeatTimeout(send_on_elapse));
                        },
                        abort_reg,
                    ));
                }
                LocalActRequest::Cancel(id) => {
                    debug!(id=?id, "Cancelling local activity");
                    let mut dlock = self.dat.lock();
                    let LAMData {
                        la_info,
                        outstanding_activity_tasks,
                        ..
                    } = &mut *dlock;
                    let mut removed = false;
                    if let Entry::Occupied(mut o) = la_info.entry(id) {
                        let seq = o.key().seq_num;
                        let (remove, res) =
                            self.cancel_one_la(seq, o.get_mut(), outstanding_activity_tasks);
                        immediate_resolutions.extend(res);
                        if remove {
                            o.remove();
                            removed = true;
                        }
                    }
                    if removed {
                        // A never-dispatched LA disappearing can be the last thing a shutdown
                        // parked in `wait_all_outstanding_tasks_finished` is waiting on
                        self.set_shutdown_complete_if_ready(&mut dlock);
                        self.complete_notify.notify_one();
                    }
                }
                LocalActRequest::CancelAllInRun(run_id) => {
                    debug!(run_id=%run_id, "Cancelling all local activities for run");
                    let mut dlock = self.dat.lock();
                    let LAMData {
                        la_info,
                        outstanding_activity_tasks,
                        ..
                    } = &mut *dlock;
                    // Even if we've got 100k+ LAs this should only take a ms or two. Not worth
                    // adding another map to keep in sync.
                    let before = la_info.len();
                    la_info.retain(|id, lai| {
                        if id.run_id != run_id {
                            return true;
                        }
                        // Resolutions for attempts that were backing off or never dispatched are
                        // dropped here, see the variant's docs
                        let (remove, _) =
                            self.cancel_one_la(id.seq_num, lai, outstanding_activity_tasks);
                        !remove
                    });
                    if la_info.len() != before {
                        self.set_shutdown_complete_if_ready(&mut dlock);
                        self.complete_notify.notify_one();
                    }
                }
                LocalActRequest::InvalidateRun(run_id) => {
                    debug!(run_id=%run_id, "Invalidating all local activities for run");
                    let mut dlock = self.dat.lock();
                    // Evictions are withheld until every queued cancel for the run has been
                    // polled, so a queued one here means a cancel is about to be lost
                    if dlock
                        .outstanding_activity_tasks
                        .values()
                        .any(|info| info.has_undelivered_cancel(&run_id))
                    {
                        dbg_panic!(
                            "Run {run_id} invalidated while a local activity cancel for it was \
                             still queued"
                        );
                    }
                    dlock
                        .outstanding_activity_tasks
                        .retain(|_, info| info.la_info.workflow_exec_info.run_id != run_id);
                    dlock.la_info.retain(|id, _| id.run_id != run_id);
                    self.set_shutdown_complete_if_ready(&mut dlock);
                    // Invalidation can empty the outstanding set, which a parked shutdown waits on
                    self.complete_notify.notify_one();
                }
                LocalActRequest::IndicateWorkflowTaskCompleted(run_id) => {
                    let mut dlock = self.dat.lock();
                    let las_for_run = dlock
                        .la_info
                        .iter_mut()
                        .filter(|(id, _)| id.run_id == run_id);
                    for (_, lainf) in las_for_run {
                        lainf.first_wft_has_ended = true;
                        lainf.attempts_in_wft = 0;
                    }
                }
            }
        }
        immediate_resolutions
    }

    /// Returns the next pending local-activity related action, or None if shutdown has initiated
    /// and there are no more remaining actions to take.
    pub(crate) async fn next_pending(&self) -> Option<NextPendingLAAction> {
        loop {
            let (pending, permit) = match self.rcvs.lock().await.next().await? {
                NewOrCancel::Cancel(c) => match c {
                    CancelOrTimeout::Cancel(task) => {
                        let run_id = self
                            .dat
                            .lock()
                            .outstanding_activity_tasks
                            .get_mut(task.task_token.as_slice())
                            .map(|info| {
                                info.cancel = CancelDelivery::Delivered;
                                info.la_info.workflow_exec_info.run_id.clone()
                            });
                        if let Some(run_id) = run_id {
                            let _ = self.workflow_notify_tx.send(
                                LocalActivityNotification::CancelProcessed {
                                    run_id,
                                    span: Span::current(),
                                },
                            );
                            return Some(NextPendingLAAction::Dispatch(task));
                        }
                        // Don't dispatch cancels for things we've already stopped tracking
                        continue;
                    }
                    CancelOrTimeout::Timeout {
                        run_id,
                        token,
                        resolution,
                    } => {
                        if let Some(action) = self.timeout(run_id, token, resolution) {
                            return Some(NextPendingLAAction::Autocomplete(action));
                        }
                        continue;
                    }
                },
                NewOrCancel::New(n, perm) => (n, perm),
            };

            // It is important that there are no await points after receiving from the channel, as
            // it would mean dropping this future would cause us to drop the activity request.
            let PendingAttempt {
                activity: new_la,
                attempt,
                token,
                scheduled,
                queue_deadline,
            } = pending;
            let id = ExecutingLAId {
                run_id: new_la.workflow_exec_info.run_id.clone(),
                seq_num: new_la.schedule_cmd.seq,
            };
            let mut dat = self.dat.lock();
            let Some(info) = dat
                .la_info
                .get_mut(&id)
                .filter(|info| info.task_token == token)
            else {
                debug!(id=?id, "Dropping invalidated local activity request");
                continue;
            };
            // The dispatch queue and the timeout queue can both be ready.
            if info.schedule_expired() {
                let resolution = new_la.timeout_resolution(
                    TimeoutType::ScheduleToClose,
                    info.attempt,
                    Duration::ZERO,
                );
                let action = self.expire_pending(&mut dat, id, resolution);
                return Some(NextPendingLAAction::Autocomplete(action));
            }
            if let Some((deadline, waited)) = queue_deadline
                && deadline <= TokioInstant::now()
            {
                let resolution = new_la.timeout_resolution(
                    TimeoutType::ScheduleToStart,
                    attempt,
                    waited + TokioInstant::now().saturating_duration_since(deadline),
                );
                let action = self.expire_pending(&mut dat, id, resolution);
                return Some(NextPendingLAAction::Autocomplete(action));
            }
            info.queued_for_dispatch = false;
            info.pending_task.take();
            let la_info_for_in_flight_map = new_la.clone();
            let sa = new_la.schedule_cmd;

            let la_info = dat.la_info.get_mut(&id).expect("Activity must exist");
            let tt = la_info.task_token.clone();
            la_info.attempt = attempt;
            if let Some(to) = la_info.timeout_bag.as_mut() {
                to.mark_started(&tt);
            }
            dat.outstanding_activity_tasks.insert(
                tt.clone(),
                LocalInFlightActInfo {
                    la_info: la_info_for_in_flight_map,
                    dispatch_time: Instant::now(),
                    attempt,
                    cancel: CancelDelivery::NotRequested,
                    _permit: permit.into_used(LocalActivitySlotInfo {
                        activity_type: sa.activity_type.clone(),
                    }),
                },
            );

            let (schedule_to_close, start_to_close) = sa.close_timeouts.into_sched_and_start();
            self.metrics
                .with_new_attrs([
                    activity_type(sa.activity_type.clone()),
                    workflow_type(new_la.workflow_type.clone()),
                ])
                .la_executed();
            return Some(NextPendingLAAction::Dispatch(ActivityTask {
                task_token: tt.into_inner(),
                variant: Some(activity_task::Variant::Start(Start {
                    workflow_namespace: self.namespace.clone(),
                    workflow_type: new_la.workflow_type,
                    workflow_execution: Some(new_la.workflow_exec_info),
                    activity_id: sa.activity_id,
                    activity_type: sa.activity_type,
                    header_fields: sa.headers,
                    input: sa.arguments,
                    heartbeat_details: vec![],
                    scheduled_time: Some(new_la.schedule_time.into()),
                    current_attempt_scheduled_time: Some(scheduled.into()),
                    started_time: Some(SystemTime::now().into()),
                    attempt,
                    schedule_to_close_timeout: schedule_to_close
                        .unwrap_or(Duration::ZERO)
                        .try_into()
                        .ok(),
                    start_to_close_timeout: start_to_close
                        .or(schedule_to_close)
                        .and_then(|t| t.try_into().ok()),
                    heartbeat_timeout: None,
                    retry_policy: Some(sa.retry_policy.into()),
                    priority: Some(Default::default()),
                    is_local: true,
                    run_id: String::new(),
                    propagated_nexus_serialization_context: None,
                    workflow_task: new_la.workflow_task,
                })),
            }));
        }
    }

    fn timeout(
        &self,
        run_id: String,
        token: TaskToken,
        mut resolution: LocalActivityResolution,
    ) -> Option<LACompleteAction> {
        let mut data = self.dat.lock();
        let id = ExecutingLAId {
            run_id: run_id.clone(),
            seq_num: resolution.seq,
        };
        let info = data.la_info.get(&id)?;
        // A queued deadline can outlive its attempt or an eviction of the run.
        let kind = resolution.result.get_timeout_type()?;
        let expected = match kind {
            TimeoutType::ScheduleToClose => &info.timeout_bag.as_ref()?.schedule_token,
            TimeoutType::StartToClose | TimeoutType::ScheduleToStart => &info.task_token,
            _ => return None,
        };
        if expected != &token {
            return None;
        }
        let attempt_token = info.task_token.clone();
        if data.outstanding_activity_tasks.contains_key(&attempt_token) {
            // A queue timeout may already have been sent when dispatch aborted its timer.
            return (kind != TimeoutType::ScheduleToStart)
                .then(|| self.complete_locked(&mut data, &attempt_token, resolution.result));
        }
        match kind {
            TimeoutType::ScheduleToClose => resolution.attempt = info.attempt,
            TimeoutType::ScheduleToStart => {
                if info.schedule_expired() {
                    resolution.result =
                        LocalActivityExecutionResult::timeout(TimeoutType::ScheduleToClose);
                    resolution.attempt = info.attempt;
                    resolution.runtime = Duration::ZERO;
                }
            }
            _ => return None,
        }
        Some(self.expire_pending(&mut data, id, resolution))
    }

    fn expire_pending(
        &self,
        data: &mut MutexGuard<LAMData>,
        id: ExecutingLAId,
        resolution: LocalActivityResolution,
    ) -> LACompleteAction {
        data.la_info
            .remove(&id)
            .expect("pending activity must exist");
        self.set_shutdown_complete_if_ready(data);
        self.complete_notify.notify_one();
        LACompleteAction::Report {
            run_id: id.run_id,
            resolution,
            task: None,
        }
    }

    /// Mark a local activity as having completed
    pub(crate) fn complete(
        &self,
        task_token: &TaskToken,
        status: LocalActivityExecutionResult,
    ) -> LACompleteAction {
        self.complete_locked(&mut self.dat.lock(), task_token, status)
    }

    fn complete_locked(
        &self,
        dlock: &mut MutexGuard<LAMData>,
        task_token: &TaskToken,
        status: LocalActivityExecutionResult,
    ) -> LACompleteAction {
        if let Some(info) = dlock.outstanding_activity_tasks.remove(task_token) {
            if self.workflows_have_shut_down.is_cancelled() {
                // If workflows are already shut down, the results of all this don't matter.
                // Just say we're done if there's nothing outstanding any more.
                self.set_shutdown_complete_if_ready(dlock);
            }

            let exec_id = ExecutingLAId {
                run_id: info.la_info.workflow_exec_info.run_id.clone(),
                seq_num: info.la_info.schedule_cmd.seq,
            };
            let mut maybe_old_lai = dlock.la_info.remove(&exec_id);
            if let Some(timer) = maybe_old_lai
                .as_mut()
                .and_then(|info| info.timeout_bag.as_mut())
                .and_then(|bag| bag.start_to_close_handle.take())
            {
                timer.abort();
            }
            if maybe_old_lai
                .as_ref()
                .is_some_and(|info| info.pending_task.is_some())
            {
                dbg_panic!("A running Local Activity still has a pending timer");
            }

            let la_metrics = self.metrics.with_new_attrs([
                activity_type(info.la_info.schedule_cmd.activity_type.clone()),
                workflow_type(info.la_info.workflow_type.clone()),
            ]);

            enum Outcome {
                FailurePath { backoff: Option<Duration> },
                JustReport,
            }
            macro_rules! calc_backoff {
                ($fail: ident) => {
                    info.la_info.schedule_cmd.retry_policy.should_retry(
                        info.attempt.try_into().unwrap_or(NonZero::<u32>::MIN),
                        $fail
                            .failure
                            .as_ref()
                            .and_then(|f| f.maybe_application_failure()),
                    )
                };
            }

            // Like the server's RETRY_STATE_CANCEL_REQUESTED, cancellation stops retries without
            // replacing the result the activity reports. Waiting for delivery would let a failure
            // race past an already-processed cancellation request. Retrying could also strand an
            // eviction: WillBeRetried never reaches the workflow to re-evaluate withheld eviction.
            let cancel_requested = info.cancel != CancelDelivery::NotRequested;
            let mut is_timeout = false;
            let runtime = info.dispatch_time.elapsed();
            la_metrics.la_exec_latency(runtime);
            let outcome = match &status {
                LocalActivityExecutionResult::Failed(fail) => {
                    if should_record_failure_metric(&fail.failure) {
                        la_metrics
                            .with_new_attrs([failure_reason(fail.cause().into())])
                            .la_execution_failed()
                    }
                    if cancel_requested {
                        Outcome::JustReport
                    } else {
                        Outcome::FailurePath {
                            backoff: calc_backoff!(fail),
                        }
                    }
                }
                LocalActivityExecutionResult::TimedOut(fail) => {
                    la_metrics
                        .with_new_attrs([failure_reason(FailureReason::Timeout)])
                        .la_execution_failed();
                    is_timeout = true;
                    // Start to close timeouts are retryable, other timeout types aren't.
                    if matches!(status.get_timeout_type(), Some(TimeoutType::StartToClose))
                        && !cancel_requested
                    {
                        Outcome::FailurePath {
                            backoff: calc_backoff!(fail),
                        }
                    } else {
                        Outcome::JustReport
                    }
                }
                LocalActivityExecutionResult::Completed(_) => {
                    if let Some(rt) = info
                        .la_info
                        .schedule_cmd
                        .original_schedule_time
                        .and_then(|t| t.elapsed().ok())
                    {
                        la_metrics.la_exec_succeeded_latency(rt);
                    }
                    Outcome::JustReport
                }
                LocalActivityExecutionResult::Cancelled { .. } => {
                    la_metrics.la_execution_cancelled();
                    Outcome::JustReport
                }
            };

            let mut resolution = LocalActivityResolution {
                seq: info.la_info.schedule_cmd.seq,
                result: status,
                runtime,
                attempt: info.attempt,
                backoff: None,
                original_schedule_time: info.la_info.schedule_cmd.original_schedule_time,
            };
            // We want to generate a cancel task if the reason for failure was a timeout.
            let task = if is_timeout {
                Some(ActivityTask::cancel_from_ids(
                    task_token.clone().into_inner(),
                    ActivityCancelReason::TimedOut,
                    ActivityTask::primary_reason_to_cancellation_details(
                        ActivityCancelReason::TimedOut,
                    ),
                ))
            } else {
                None
            };

            match outcome {
                Outcome::FailurePath { backoff } => {
                    if let Some(backoff_dur) = backoff {
                        let fail_or_timeout = if is_timeout { "timed out" } else { "failed" };
                        let will_use_timer =
                            backoff_dur > info.la_info.schedule_cmd.local_retry_threshold;
                        debug!(run_id = %info.la_info.workflow_exec_info.run_id,
                               seq_num = %info.la_info.schedule_cmd.seq,
                               attempt = %info.attempt,
                               will_use_timer,
                            "Local activity {}, will retry after backing off for {:?}",
                            fail_or_timeout,
                            backoff_dur
                        );
                        if will_use_timer {
                            // This la needs to write a failure marker, and then we will tell lang how
                            // long of a timer to schedule to back off for. We do this because there are
                            // no other situations where core generates "internal" commands so it is
                            // much simpler for lang to reply with the timer / next LA command than to
                            // do it internally. Plus, this backoff hack we'd like to eliminate
                            // eventually.
                            resolution.backoff =
                                Some(backoff_dur.try_into().expect("backoff fits into proto"));
                            return LACompleteAction::Report {
                                run_id: info.la_info.workflow_exec_info.run_id,
                                resolution,
                                task,
                            };
                        }
                        // Immediately create a new task token for the to-be-retried LA
                        let tt = dlock.gen_next_token();
                        // Send the retry request after waiting the backoff duration
                        let requests = self.act_req_tx.clone();
                        let timeouts = self.cancels_req_tx.clone();
                        let schedule_deadline = maybe_old_lai
                            .as_ref()
                            .and_then(|info| info.timeout_bag.as_ref())
                            .and_then(|bag| bag.schedule_deadline);
                        let token = tt.clone();
                        let jh = tokio::spawn(async move {
                            sleep(backoff_dur).await;
                            if let Some(timeout) = PendingAttempt::enqueue(
                                info.la_info,
                                token,
                                info.attempt + 1,
                                SystemTime::now(),
                                schedule_deadline,
                                &requests,
                                &timeouts,
                            ) {
                                timeout.await;
                            }
                        });
                        dlock.la_info.insert(
                            exec_id,
                            LocalActivityInfo {
                                task_token: tt,
                                attempt: info.attempt,
                                queued_for_dispatch: false,
                                pending_task: Some(AbortOnDropHandle::new(jh)),
                                first_wft_has_ended: maybe_old_lai
                                    .as_ref()
                                    .map(|old| old.first_wft_has_ended)
                                    .unwrap_or_default(),
                                attempts_in_wft: maybe_old_lai
                                    .as_ref()
                                    .map(|old| old.attempts_in_wft + 1)
                                    .unwrap_or(1),
                                timeout_bag: maybe_old_lai.and_then(|old| old.timeout_bag),
                            },
                        );
                        LACompleteAction::WillBeRetried(task)
                    } else {
                        LACompleteAction::Report {
                            run_id: info.la_info.workflow_exec_info.run_id,
                            resolution,
                            task,
                        }
                    }
                }
                Outcome::JustReport => {
                    self.complete_notify.notify_one();
                    LACompleteAction::Report {
                        run_id: info.la_info.workflow_exec_info.run_id,
                        resolution,
                        task,
                    }
                }
            }
        } else {
            if !matches!(
                status,
                LocalActivityExecutionResult::TimedOut(_)
                    | LocalActivityExecutionResult::Cancelled { .. }
            ) {
                warn!("Tried to complete untracked local activity");
            }
            LACompleteAction::Untracked
        }
    }

    pub(crate) fn workflows_have_shutdown(&self) {
        self.workflows_have_shut_down.cancel();
        self.set_shutdown_complete_if_ready(&mut self.dat.lock());
    }

    pub(crate) async fn wait_all_outstanding_tasks_finished(&self) {
        while !self.set_shutdown_complete_if_ready(&mut self.dat.lock()) {
            self.complete_notify.notified().await;
        }
        // This makes sure we drop any permits that might be held inside the stream
        self.rcvs.lock().await.inner = stream::empty().boxed();
    }

    /// Try to close the activity stream as soon as worker shutdown is initiated. This is required
    /// for activity-only workers where since workflows are not polled and the activity poller might
    /// get "stuck".
    pub(crate) fn shutdown_initiated(&self) {
        self.set_shutdown_complete_if_ready(&mut self.dat.lock());
    }

    pub(crate) fn get_nonfirst_attempt_count(&self, for_run_id: &str) -> usize {
        let dlock = self.dat.lock();
        dlock
            .la_info
            .iter()
            .filter(|(id, info)| id.run_id == for_run_id && info.first_wft_has_ended)
            .map(|(_, info)| info.attempts_in_wft)
            .sum()
    }

    /// True while an in-flight attempt still needs its queued cancel handed to lang.
    pub(crate) fn has_undelivered_cancels(&self, run_id: &str) -> bool {
        self.dat
            .lock()
            .outstanding_activity_tasks
            .values()
            .any(|info| info.has_undelivered_cancel(run_id))
    }

    fn set_shutdown_complete_if_ready(&self, dlock: &mut MutexGuard<LAMData>) -> bool {
        let nothing_pending = dlock.outstanding_activity_tasks.is_empty()
            && dlock.la_info.values().all(|info| !info.queued_for_dispatch);
        if nothing_pending && self.workflows_have_shut_down.is_cancelled() {
            self.shutdown_complete_tok.cancel();
        }
        nothing_pending
    }

    /// Cancels one local activity. Returns whether its `la_info` entry must be removed, and a
    /// resolution to apply right away when lang is not holding an attempt that could report one.
    fn cancel_one_la(
        &self,
        seq: u32,
        lai: &mut LocalActivityInfo,
        outstanding: &mut HashMap<TaskToken, LocalInFlightActInfo>,
    ) -> (bool, Option<LocalActivityResolution>) {
        let cancelled_now = || LocalActivityResolution {
            seq,
            result: LocalActivityExecutionResult::empty_cancel(),
            runtime: Duration::ZERO,
            attempt: 0,
            backoff: None,
            original_schedule_time: None,
        };
        if lai.pending_task.is_some() {
            // Dropping the entry makes next_pending discard a retry request the backoff task may
            // already have sent, which would otherwise start an attempt no cancel follows
            return (true, Some(cancelled_now()));
        }
        if let Some(in_flight) = outstanding.get_mut(&lai.task_token) {
            // Lang reports the result of an attempt it holds, and one cancel task per attempt is
            // enough: CancelAllInRun is re-sunk on every pass while a run is evicting, and the
            // eviction waits on queued cancels, so re-queueing would hold it back indefinitely
            if in_flight.cancel == CancelDelivery::NotRequested {
                self.cancels_req_tx
                    .send(CancelOrTimeout::Cancel(ActivityTask::cancel_from_ids(
                        lai.task_token.clone().into_inner(),
                        ActivityCancelReason::Cancelled,
                        ActivityTask::primary_reason_to_cancellation_details(
                            ActivityCancelReason::Cancelled,
                        ),
                    )))
                    .expect("Receive half of LA cancel channel cannot be dropped");
                in_flight.cancel = CancelDelivery::Queued;
            }
            return (false, None);
        }
        if lai.queued_for_dispatch {
            // The start request is still in the dispatch channel. Cancel tasks are only matched
            // against dispatched attempts, so rather than queueing one the entry is dropped, which
            // makes next_pending discard the start when it reaches it.
            return (true, Some(cancelled_now()));
        }
        // Anything else already resolved without lang's involvement (ex: a schedule-to-start
        // timeout) and merely left its entry behind; a second resolution would be ignored anyway
        (true, None)
    }
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // Most will be reported
pub(crate) enum LACompleteAction {
    /// Caller should report the status to the workflow machines - which may resolve the activity
    /// or might result in scheduling a backoff timer.
    Report {
        run_id: String,
        resolution: LocalActivityResolution,
        /// May be set if a task also needs to be dispatched to lang. EX: Cancelling a timed-out
        /// activity.
        task: Option<ActivityTask>,
    },
    /// The activity will be re-enqueued for another attempt (and so status should not be reported
    /// to the workflow)
    WillBeRetried(Option<ActivityTask>),
    /// The activity was unknown
    Untracked,
}

#[derive(Debug)]
struct PendingAttempt {
    token: TaskToken,
    activity: NewLocalAct,
    attempt: u32,
    scheduled: SystemTime,
    queue_deadline: Option<(TokioInstant, Duration)>,
}

impl PendingAttempt {
    fn enqueue(
        activity: NewLocalAct,
        token: TaskToken,
        attempt: u32,
        scheduled: SystemTime,
        schedule_deadline: Option<TokioInstant>,
        requests: &UnboundedSender<Self>,
        timeouts: &UnboundedSender<CancelOrTimeout>,
    ) -> Option<impl Future<Output = ()> + use<>> {
        let elapsed = scheduled.elapsed().unwrap_or_default();
        let queue_deadline = activity
            .schedule_cmd
            .schedule_to_start_timeout
            .and_then(|wait| {
                let deadline = TokioInstant::now().checked_add(wait.saturating_sub(elapsed))?;
                schedule_deadline
                    .is_none_or(|end| deadline < end)
                    .then_some((deadline, elapsed.max(wait)))
            });
        let timeout = queue_deadline.map(|(deadline, waited)| {
            let mut resolution =
                activity.timeout_resolution(TimeoutType::ScheduleToStart, attempt, waited);
            let run_id = activity.workflow_exec_info.run_id.clone();
            let token = token.clone();
            let timeouts = timeouts.clone();
            async move {
                sleep_until(deadline).await;
                resolution.runtime += TokioInstant::now().saturating_duration_since(deadline);
                let _ = timeouts.send(CancelOrTimeout::Timeout {
                    run_id,
                    token,
                    resolution,
                });
            }
        });
        requests
            .send(Self {
                token,
                activity,
                attempt,
                scheduled,
                queue_deadline,
            })
            .ok()?;
        timeout
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
enum CancelOrTimeout {
    Cancel(ActivityTask),
    Timeout {
        run_id: String,
        token: TaskToken,
        resolution: LocalActivityResolution,
    },
}

#[allow(clippy::large_enum_variant)]
enum NewOrCancel {
    New(PendingAttempt, OwnedMeteredSemPermit<LocalActivitySlotKind>),
    Cancel(CancelOrTimeout),
}

#[pin_project::pin_project]
struct RcvChans {
    #[pin]
    inner: BoxStream<'static, NewOrCancel>,
}

impl RcvChans {
    fn new(
        new_reqs: UnboundedReceiver<PendingAttempt>,
        new_sem: MeteredPermitDealer<LocalActivitySlotKind>,
        cancels: UnboundedReceiver<CancelOrTimeout>,
        shutdown_completed: CancellationToken,
    ) -> Self {
        let cancel_stream = UnboundedReceiverStream::new(cancels).map(NewOrCancel::Cancel);
        let new_stream = UnboundedReceiverStream::new(new_reqs)
            // Get a permit for each new activity request
            .zip(stream::unfold(new_sem, |new_sem| async move {
                let permit = new_sem.acquire_owned().await;
                Some((permit, new_sem))
            }))
            .map(|(req, permit)| NewOrCancel::New(req, permit));
        Self {
            inner: tokio_stream::StreamExt::merge(cancel_stream, new_stream)
                .take_until(async move { shutdown_completed.cancelled().await })
                .boxed(),
        }
    }
}
impl Stream for RcvChans {
    type Item = NewOrCancel;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        this.inner.poll_next(cx)
    }
}

struct TimeoutBag {
    schedule_token: TaskToken,
    schedule_deadline: Option<TokioInstant>,
    sched_to_close_handle: JoinHandle<()>,
    start_to_close_dur_and_dat: Option<(Duration, CancelOrTimeout)>,
    start_to_close_handle: Option<JoinHandle<()>>,
    cancel_chan: UnboundedSender<CancelOrTimeout>,
}

impl TimeoutBag {
    /// Create new timeout tasks for the provided local activity. This must be called as soon
    /// as request to schedule it arrives.
    ///
    /// Returns error in the event the activity is *already* timed out
    #[allow(clippy::result_large_err)]
    fn new(
        new_la: &NewLocalAct,
        schedule_token: TaskToken,
        cancel_chan: UnboundedSender<CancelOrTimeout>,
    ) -> Result<TimeoutBag, LocalActivityResolution> {
        let (schedule_to_close, start_to_close) =
            new_la.schedule_cmd.close_timeouts.into_sched_and_start();

        let sched_time = new_la
            .schedule_cmd
            .original_schedule_time
            .unwrap_or(new_la.schedule_time);
        let resolution = new_la.timeout_resolution(
            TimeoutType::ScheduleToClose,
            new_la.schedule_cmd.attempt,
            Duration::ZERO,
        );
        // Remove any time already elapsed since the scheduling time
        let schedule_to_close = schedule_to_close
            .map(|s2c| s2c.saturating_sub(sched_time.elapsed().unwrap_or_default()));
        if let Some(ref s2c) = schedule_to_close
            && s2c.is_zero()
        {
            return Err(resolution);
        }
        let timeout_dat = CancelOrTimeout::Timeout {
            token: schedule_token.clone(),
            run_id: new_la.workflow_exec_info.run_id.clone(),
            resolution,
        };
        let start_to_close_dur_and_dat = start_to_close.map(|d| (d, timeout_dat.clone()));
        let schedule_deadline =
            schedule_to_close.and_then(|duration| TokioInstant::now().checked_add(duration));
        let fut_dat = schedule_deadline.map(|deadline| (deadline, timeout_dat));

        let cancel_chan_clone = cancel_chan.clone();
        let scheduling = tokio::spawn(async move {
            if let Some((deadline, dat)) = fut_dat {
                sleep_until(deadline).await;
                cancel_chan_clone
                    .send(dat)
                    .expect("receive half not dropped");
            }
        });
        Ok(TimeoutBag {
            schedule_token,
            schedule_deadline,
            sched_to_close_handle: scheduling,
            start_to_close_dur_and_dat,
            start_to_close_handle: None,
            cancel_chan,
        })
    }

    /// Must be called once the associated local activity has been started / dispatched to lang.
    fn mark_started(&mut self, attempt_token: &TaskToken) {
        if let Some((start_to_close, mut dat)) = self.start_to_close_dur_and_dat.as_ref().cloned() {
            let attempt_token = attempt_token.clone();
            let started_t = Instant::now();
            let cchan = self.cancel_chan.clone();
            self.start_to_close_handle = Some(tokio::spawn(async move {
                sleep(start_to_close).await;
                if let CancelOrTimeout::Timeout {
                    resolution, token, ..
                } = &mut dat
                {
                    *token = attempt_token;
                    resolution.result =
                        LocalActivityExecutionResult::timeout(TimeoutType::StartToClose);
                    resolution.runtime = started_t.elapsed();
                }

                cchan.send(dat).expect("receive half not dropped");
            }));
        }
    }
}

impl Drop for TimeoutBag {
    fn drop(&mut self) {
        self.sched_to_close_handle.abort();
        if let Some(x) = self.start_to_close_handle.as_ref() {
            x.abort()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{prost_dur, protosext::LACloseTimeouts, retry_logic::ValidatedRetryPolicy};
    use futures_util::FutureExt;
    use temporalio_common::protos::temporal::api::{
        common::v1::RetryPolicy,
        failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    };
    use tokio::task::yield_now;

    impl NextPendingLAAction {
        fn unwrap(self) -> ActivityTask {
            match self {
                NextPendingLAAction::Dispatch(t) => t,
                _ => {
                    panic!("Non-dispatched action returned")
                }
            }
        }

        fn is_timeout(&self, with_task: bool) -> bool {
            matches!(
                self,
                Self::Autocomplete(LACompleteAction::Report{task, resolution, ..})
                if matches!(resolution.result, LocalActivityExecutionResult::TimedOut(_)) &&
                   task.is_some() == with_task
            )
        }
    }

    #[tokio::test]
    async fn max_concurrent_respected() {
        let lam = LocalActivityManager::test(1);
        lam.enqueue((1..=50).map(|i| {
            NewLocalAct {
                schedule_cmd: ValidScheduleLA {
                    seq: i,
                    activity_id: i.to_string(),
                    ..Default::default()
                },
                workflow_type: "".to_string(),
                workflow_exec_info: Default::default(),
                schedule_time: SystemTime::now(),
                workflow_task: None,
            }
            .into()
        }));
        for i in 1..=50 {
            let next = lam.next_pending().await.unwrap().unwrap();
            assert_matches!(
                next.variant.unwrap(),
                activity_task::Variant::Start(Start {activity_id, ..})
                    if activity_id == i.to_string()
            );
            let next_tt: TaskToken = next.task_token.into();
            let complete_branch = async {
                lam.complete(
                    &next_tt,
                    LocalActivityExecutionResult::Completed(Default::default()),
                )
            };
            tokio::select! {
                // Next call will not resolve until we complete the first
                _ = lam.next_pending() => {
                    panic!("Branch must not be selected")
                }
                _ = complete_branch => {}
            }
        }
    }

    #[tokio::test]
    async fn queued_activity_is_dispatched_after_workflows_shutdown() {
        let lam = LocalActivityManager::test(1);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: "1".to_string(),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: Default::default(),
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);

        lam.workflows_have_shutdown();

        let task = lam.next_pending().await.unwrap().unwrap();
        let task_token: TaskToken = task.task_token.into();
        lam.complete(
            &task_token,
            LocalActivityExecutionResult::Completed(Default::default()),
        );
        assert!(lam.next_pending().await.is_none());
    }

    #[tokio::test]
    async fn no_work_doesnt_deadlock_with_complete() {
        let lam = LocalActivityManager::test(5);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: Default::default(),
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);

        let next = lam.next_pending().await.unwrap().unwrap();
        let tt: TaskToken = next.task_token.into();
        tokio::select! {
            biased;

            _ = lam.next_pending() => {
                panic!("Complete branch must win")
            }
            _ = async {
                // Spin until the receive lock has been grabbed by the call to pending, to ensure
                // it's advanced enough
                while lam.rcvs.try_lock().is_ok() { yield_now().await; }
                lam.complete(&tt, LocalActivityExecutionResult::Completed(Default::default()));
            } => (),
        };
    }

    #[tokio::test]
    async fn invalidate_drops_queued_activity() {
        let lam = LocalActivityManager::test(5);
        let run_id = "run_id";
        let other_run_id = "other_run_id";
        lam.enqueue([
            NewLocalAct {
                schedule_cmd: ValidScheduleLA {
                    seq: 1,
                    activity_id: 1.to_string(),
                    ..Default::default()
                },
                workflow_type: "".to_string(),
                workflow_exec_info: WorkflowExecution {
                    workflow_id: "".to_string(),
                    run_id: run_id.to_string(),
                },
                schedule_time: SystemTime::now(),
                workflow_task: None,
            }
            .into(),
            NewLocalAct {
                schedule_cmd: ValidScheduleLA {
                    seq: 1,
                    activity_id: 2.to_string(),
                    ..Default::default()
                },
                workflow_type: "".to_string(),
                workflow_exec_info: WorkflowExecution {
                    workflow_id: "".to_string(),
                    run_id: other_run_id.to_string(),
                },
                schedule_time: SystemTime::now(),
                workflow_task: None,
            }
            .into(),
        ]);

        lam.enqueue([LocalActRequest::InvalidateRun(run_id.to_string())]);
        let next = tokio::time::timeout(Duration::from_millis(100), lam.next_pending())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_matches!(
            next.variant.unwrap(),
            activity_task::Variant::Start(Start {
                activity_id,
                workflow_execution: Some(WorkflowExecution { run_id, .. }),
                ..
            }) if activity_id == "2" && run_id == other_run_id
        );
        assert_eq!(lam.num_outstanding(), 1);
    }

    #[tokio::test]
    async fn can_cancel_in_flight() {
        let lam = LocalActivityManager::test(5);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: "run_id".to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);
        lam.next_pending().await.unwrap().unwrap();

        lam.enqueue([LocalActRequest::Cancel(ExecutingLAId {
            run_id: "run_id".to_string(),
            seq_num: 1,
        })]);
        let next = lam.next_pending().await.unwrap().unwrap();
        assert_matches!(next.variant.unwrap(), activity_task::Variant::Cancel(_));
    }

    #[tokio::test]
    async fn duplicate_cancel_requests_queue_one_cancel_and_report_delivery() {
        let (lam, mut notify_rx) = LocalActivityManager::test_with_notifications(5);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: "run_id".to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);
        let start = lam.next_pending().await.unwrap().unwrap();
        assert!(!lam.has_undelivered_cancels("run_id"));

        let immediate_res = lam.enqueue([
            LocalActRequest::CancelAllInRun("run_id".to_string()),
            LocalActRequest::CancelAllInRun("run_id".to_string()),
            LocalActRequest::Cancel(ExecutingLAId {
                run_id: "run_id".to_string(),
                seq_num: 1,
            }),
        ]);
        assert!(immediate_res.is_empty());
        assert!(lam.has_undelivered_cancels("run_id"));
        assert!(notify_rx.try_recv().is_err());

        let cancel = lam.next_pending().await.unwrap().unwrap();
        assert_eq!(cancel.task_token, start.task_token);
        assert_matches!(cancel.variant, Some(activity_task::Variant::Cancel(_)));
        assert!(!lam.has_undelivered_cancels("run_id"));
        assert_matches!(
            notify_rx.try_recv(),
            Ok(LocalActivityNotification::CancelProcessed { run_id, .. }) if run_id == "run_id"
        );
        // Three cancel requests must have produced exactly one cancel task
        assert!(lam.next_pending().now_or_never().is_none());

        lam.enqueue([LocalActRequest::InvalidateRun("run_id".to_string())]);
        assert_eq!(lam.num_outstanding(), 0);
    }

    #[tokio::test]
    async fn cancel_all_in_run_drops_la_not_yet_dispatched() {
        let lam = LocalActivityManager::test(1);
        let new_la = |seq: u32, run_id: &str| NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq,
                activity_id: seq.to_string(),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: run_id.to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        };
        lam.enqueue([new_la(1, "run_id").into(), new_la(2, "run_id").into()]);
        // Holds the only permit, so the second LA stays queued behind it
        let start = lam.next_pending().await.unwrap().unwrap();
        assert_matches!(
            &start.variant,
            Some(activity_task::Variant::Start(Start { activity_id, .. })) if activity_id == "1"
        );

        let immediate_res = lam.enqueue([LocalActRequest::CancelAllInRun("run_id".to_string())]);
        assert!(immediate_res.is_empty());
        // The never-dispatched LA is forgotten outright rather than resolved
        assert_eq!(lam.dat.lock().la_info.len(), 1);
        let cancel = lam.next_pending().await.unwrap().unwrap();
        assert_eq!(cancel.task_token, start.task_token);
        assert_matches!(cancel.variant, Some(activity_task::Variant::Cancel(_)));
        assert_matches!(
            lam.complete(
                &start.task_token.into(),
                LocalActivityExecutionResult::empty_cancel()
            ),
            LACompleteAction::Report { .. }
        );

        // The queued start for seq 2 is discarded when popped, so the next dispatch is the other
        // run's LA enqueued behind it
        lam.enqueue([new_la(1, "other_run").into()]);
        let next = lam.next_pending().await.unwrap().unwrap();
        assert_matches!(
            next.variant,
            Some(activity_task::Variant::Start(Start {
                workflow_execution: Some(WorkflowExecution { run_id, .. }),
                ..
            })) if run_id == "other_run"
        );
        assert_eq!(lam.num_outstanding(), 1);
        assert_eq!(lam.dat.lock().la_info.len(), 1);
    }

    #[rstest::rstest]
    #[case::ordinary_cancel(false)]
    #[case::eviction(true)]
    #[tokio::test]
    async fn cancelled_attempt_is_not_retried_locally(
        #[case] evicting: bool,
        #[values(false, true)] poll_cancel: bool,
        #[values(
            LocalActivityExecutionResult::Failed(Default::default()),
            LocalActivityExecutionResult::timeout(TimeoutType::StartToClose)
        )]
        result: LocalActivityExecutionResult,
    ) {
        let lam = LocalActivityManager::test(1);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(RetryPolicy {
                    initial_interval: Some(prost_dur!(from_millis(1))),
                    backoff_coefficient: 1.0,
                    maximum_attempts: 10,
                    ..Default::default()
                }),
                local_retry_threshold: Duration::from_secs(500),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: "run_id".to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);
        let start = lam.next_pending().await.unwrap().unwrap();
        let cancel_request = if evicting {
            LocalActRequest::CancelAllInRun("run_id".to_string())
        } else {
            LocalActRequest::Cancel(ExecutingLAId {
                run_id: "run_id".to_string(),
                seq_num: 1,
            })
        };
        lam.enqueue([cancel_request]);
        if poll_cancel {
            let cancel = lam.next_pending().await.unwrap().unwrap();
            assert_matches!(cancel.variant, Some(activity_task::Variant::Cancel(_)));
        }

        // Without the cancel this result would be retried after a local backoff.
        let expected_variant = std::mem::discriminant(&result);
        let res = lam.complete(&start.task_token.into(), result);
        assert_matches!(
            res,
            LACompleteAction::Report {
                resolution: LocalActivityResolution {
                    backoff: None,
                    result: reported_result,
                    ..
                },
                ..
            } if std::mem::discriminant(&reported_result) == expected_variant
        );
        assert_eq!(lam.num_in_backoff(), 0);
        assert_eq!(lam.num_outstanding(), 0);
    }

    #[tokio::test]
    async fn respects_timer_backoff_threshold() {
        let lam = LocalActivityManager::test(1);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                attempt: 5,
                retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(RetryPolicy {
                    initial_interval: Some(prost_dur!(from_secs(1))),
                    backoff_coefficient: 10.0,
                    maximum_interval: Some(prost_dur!(from_secs(10))),
                    maximum_attempts: 10,
                    non_retryable_error_types: vec![],
                }),
                local_retry_threshold: Duration::from_secs(5),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: Default::default(),
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);

        let next = lam.next_pending().await.unwrap().unwrap();
        let tt: TaskToken = next.task_token.into();
        let res = lam.complete(
            &tt,
            LocalActivityExecutionResult::Failed(Default::default()),
        );
        assert_matches!(res, LACompleteAction::Report{resolution, ..}
            if resolution.backoff.as_ref().unwrap().seconds == 10 && resolution.attempt == 5
        )
    }

    #[tokio::test]
    async fn respects_non_retryable_error_types() {
        let lam = LocalActivityManager::test(1);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: "1".to_string(),
                attempt: 1,
                retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(RetryPolicy {
                    initial_interval: Some(prost_dur!(from_secs(1))),
                    backoff_coefficient: 10.0,
                    maximum_interval: Some(prost_dur!(from_secs(10))),
                    maximum_attempts: 10,
                    non_retryable_error_types: vec!["TestError".to_string()],
                }),
                local_retry_threshold: Duration::from_secs(5),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: Default::default(),
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);

        let next = lam.next_pending().await.unwrap().unwrap();
        let tt: TaskToken = next.task_token.into();
        let res = lam.complete(
            &tt,
            LocalActivityExecutionResult::Failed(ActFail {
                failure: Some(Failure {
                    failure_info: Some(FailureInfo::ApplicationFailureInfo(
                        ApplicationFailureInfo {
                            r#type: "TestError".to_string(),
                            non_retryable: false,
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        assert_matches!(res, LACompleteAction::Report { .. });
    }

    #[tokio::test(start_paused = true)]
    async fn schedule_to_close_expires_while_waiting_for_a_slot() {
        let lam = LocalActivityManager::test(1);
        for (seq, timeout) in [(1, 30), (2, 5)] {
            lam.enqueue([NewLocalAct {
                schedule_cmd: ValidScheduleLA {
                    seq,
                    attempt: 1,
                    close_timeouts: LACloseTimeouts::ScheduleOnly(Duration::from_secs(timeout)),
                    ..Default::default()
                },
                workflow_type: String::new(),
                workflow_exec_info: Default::default(),
                schedule_time: SystemTime::now(),
                workflow_task: None,
            }
            .into()]);
        }
        let running = lam.next_pending().await.unwrap().unwrap();
        let timeout = lam.next_pending().await.unwrap();
        assert_matches!(
            timeout,
            NextPendingLAAction::Autocomplete(LACompleteAction::Report {
                resolution: LocalActivityResolution { seq: 2, ref result, .. },
                task: None,
                ..
            }) if result.get_timeout_type() == Some(TimeoutType::ScheduleToClose)
        );
        lam.complete(
            &running.task_token.into(),
            LocalActivityExecutionResult::Completed(Default::default()),
        );
        assert!(lam.next_pending().now_or_never().is_none());
        assert!(lam.dat.lock().la_info.is_empty());
    }

    fn retrying_activity(retry_after: Duration, deadline: Duration) -> NewLocalAct {
        NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                attempt: 3,
                retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(RetryPolicy {
                    initial_interval: Some(retry_after.try_into().unwrap()),
                    backoff_coefficient: 1.0,
                    maximum_attempts: 10,
                    ..Default::default()
                }),
                local_retry_threshold: Duration::from_secs(30),
                close_timeouts: LACloseTimeouts::ScheduleOnly(deadline),
                ..Default::default()
            },
            workflow_type: String::new(),
            workflow_exec_info: Default::default(),
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
    }

    #[tokio::test]
    async fn already_expired_local_activity_reports_first_attempt() {
        let lam = LocalActivityManager::test(1);
        let mut activity = retrying_activity(Duration::from_secs(1), Duration::from_secs(5));
        activity.schedule_cmd.attempt = 0;
        activity.schedule_cmd.original_schedule_time = Some(SystemTime::UNIX_EPOCH);
        let resolutions = lam.enqueue([activity.into()]);
        assert_matches!(
            resolutions.as_slice(),
            [LocalActivityResolution { result, attempt: 1, .. }]
                if result.get_timeout_type() == Some(TimeoutType::ScheduleToClose)
        );
        assert!(lam.next_pending().now_or_never().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn queued_retry_cannot_use_a_replacement_activity_with_the_same_id() {
        let lam = LocalActivityManager::test(1);
        let mut activity = retrying_activity(Duration::from_secs(1), Duration::from_secs(10));
        lam.enqueue([activity.clone().into()]);
        let first = lam.next_pending().await.unwrap().unwrap();
        lam.complete(
            &first.task_token.into(),
            LocalActivityExecutionResult::Failed(Default::default()),
        );
        yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        yield_now().await;
        lam.enqueue([LocalActRequest::InvalidateRun(
            activity.workflow_exec_info.run_id.clone(),
        )]);
        activity.schedule_cmd.activity_id = "replacement".to_string();
        lam.enqueue([activity.into()]);
        let next = lam.next_pending().await.unwrap().unwrap();
        assert_matches!(next.variant, Some(activity_task::Variant::Start(start))
            if start.activity_id == "replacement" && start.attempt == 3);
    }

    #[rstest::rstest]
    #[case::during_backoff(10)]
    #[case::dispatch_before_timeout_delivery(5)]
    #[tokio::test(start_paused = true)]
    async fn schedule_to_close_expires_during_local_backoff(#[case] retry_seconds: u64) {
        let lam = LocalActivityManager::test(1);
        let deadline = Duration::from_secs(5);
        lam.enqueue([retrying_activity(Duration::from_secs(retry_seconds), deadline).into()]);

        let first = lam.next_pending().await.unwrap().unwrap();
        let retry = lam.complete(
            &first.task_token.into(),
            LocalActivityExecutionResult::Failed(Default::default()),
        );
        assert_matches!(retry, LACompleteAction::WillBeRetried(None));
        if retry_seconds == deadline.as_secs() {
            // Force dispatch to win the race against delivery of the timeout notification.
            let data = lam.dat.lock();
            let info = data.la_info.values().next().unwrap();
            info.timeout_bag
                .as_ref()
                .unwrap()
                .sched_to_close_handle
                .abort();
        }
        yield_now().await;
        tokio::time::advance(deadline).await;
        yield_now().await;
        let timeout = lam.next_pending().await.unwrap();
        assert_matches!(
            timeout,
            NextPendingLAAction::Autocomplete(LACompleteAction::Report {
                resolution: LocalActivityResolution { ref result, attempt: 3, .. },
                task: None,
                ..
            }) if result.get_timeout_type() == Some(TimeoutType::ScheduleToClose)
        );
        assert!(lam.dat.lock().la_info.is_empty());
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(lam.next_pending().now_or_never().is_none());
    }

    #[tokio::test]
    async fn can_cancel_during_local_backoff() {
        let lam = LocalActivityManager::test(1);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                attempt: 5,
                retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(RetryPolicy {
                    initial_interval: Some(prost_dur!(from_secs(10))),
                    backoff_coefficient: 1.0,
                    maximum_interval: Some(prost_dur!(from_secs(10))),
                    maximum_attempts: 10,
                    non_retryable_error_types: vec![],
                }),
                local_retry_threshold: Duration::from_secs(500),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: "run_id".to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);

        let next = lam.next_pending().await.unwrap().unwrap();
        let tt: TaskToken = next.task_token.into();
        lam.complete(
            &tt,
            LocalActivityExecutionResult::Failed(Default::default()),
        );
        // Cancel the activity, which is performing local backoff
        let immediate_res = lam.enqueue([LocalActRequest::Cancel(ExecutingLAId {
            run_id: "run_id".to_string(),
            seq_num: 1,
        })]);
        // It should not be present in the backoff tasks
        assert_eq!(lam.num_in_backoff(), 0);
        assert_eq!(lam.num_outstanding(), 0);
        // It should return a resolution to cancel
        assert_eq!(immediate_res.len(), 1);
        assert_matches!(
            immediate_res[0].result,
            LocalActivityExecutionResult::Cancelled { .. }
        );
        // Removing the entry is what makes a retry request already sent by the backoff task get
        // dropped instead of dispatched
        assert!(lam.dat.lock().la_info.is_empty());
    }

    #[tokio::test]
    async fn local_backoff_clears_handle_map_when_started() {
        let lam = LocalActivityManager::test(1);
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                attempt: 5,
                retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(RetryPolicy {
                    initial_interval: Some(prost_dur!(from_millis(10))),
                    backoff_coefficient: 1.0,
                    ..Default::default()
                }),
                local_retry_threshold: Duration::from_secs(500),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: "run_id".to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);

        let next = lam.next_pending().await.unwrap().unwrap();
        let tt: TaskToken = next.task_token.into();
        lam.complete(
            &tt,
            LocalActivityExecutionResult::Failed(Default::default()),
        );
        lam.next_pending().await.unwrap().unwrap();
        assert_eq!(lam.num_in_backoff(), 0);
        assert_eq!(lam.num_outstanding(), 1);
    }

    #[rstest::rstest]
    #[case::first_attempt(false)]
    #[case::retry(true)]
    #[tokio::test(start_paused = true)]
    async fn schedule_to_start_expires_without_a_slot(#[case] retry: bool) {
        let lam = LocalActivityManager::test(1);
        let running = retrying_activity(Duration::from_secs(2), Duration::from_secs(30));
        let mut queued = running.clone();
        queued.schedule_cmd.seq = 2;
        queued.schedule_cmd.schedule_to_start_timeout = Some(Duration::from_secs(1));
        if retry {
            lam.enqueue([queued.into()]);
            let first = lam.next_pending().await.unwrap().unwrap();
            lam.complete(
                &first.task_token.into(),
                LocalActivityExecutionResult::Failed(Default::default()),
            );
            lam.enqueue([running.into()]);
        } else {
            lam.enqueue([running.into(), queued.into()]);
        }
        let running = lam.next_pending().await.unwrap().unwrap();
        let expected_attempt = if retry { 4 } else { 3 };
        let expired = tokio::time::timeout(Duration::from_secs(4), lam.next_pending())
            .await
            .expect("The pending attempt must time out before a slot is free")
            .unwrap();
        assert_matches!(expired, NextPendingLAAction::Autocomplete(LACompleteAction::Report {
            resolution: LocalActivityResolution { seq: 2, ref result, attempt, .. },
            task: None, ..
        }) if attempt == expected_attempt
            && result.get_timeout_type() == Some(TimeoutType::ScheduleToStart));
        lam.complete(
            &running.task_token.into(),
            LocalActivityExecutionResult::Completed(Default::default()),
        );
        assert!(lam.next_pending().now_or_never().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn schedule_deadline_expires_before_queued_timeout_is_polled() {
        let lam = LocalActivityManager::test(1);
        let mut activity = retrying_activity(Duration::from_secs(2), Duration::from_secs(5));
        activity.schedule_cmd.schedule_to_start_timeout = Some(Duration::from_secs(1));
        let request = activity.timeout_resolution(TimeoutType::ScheduleToStart, 4, Duration::ZERO);
        let run_id = activity.workflow_exec_info.run_id.clone();
        lam.enqueue([activity.into()]);
        let first = lam.next_pending().await.unwrap().unwrap();
        lam.complete(
            &first.task_token.into(),
            LocalActivityExecutionResult::Failed(Default::default()),
        );
        yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        yield_now().await;
        tokio::time::advance(Duration::from_secs(4)).await;
        let token = lam
            .dat
            .lock()
            .la_info
            .values()
            .next()
            .unwrap()
            .task_token
            .clone();
        assert_matches!(lam.timeout(run_id, token, request), Some(LACompleteAction::Report {
            resolution: LocalActivityResolution { attempt: 3, result, .. }, task: None, ..
        }) if result.get_timeout_type() == Some(TimeoutType::ScheduleToClose));
        assert!(lam.next_pending().now_or_never().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn schedule_to_start_excludes_previous_execution_and_backoff() {
        let lam = LocalActivityManager::test(1);
        let mut activity = retrying_activity(Duration::from_secs(2), Duration::from_secs(30));
        activity.schedule_cmd.schedule_to_start_timeout = Some(Duration::from_secs(1));
        lam.enqueue([activity.into()]);
        let first = lam.next_pending().await.unwrap().unwrap();
        let token = first.task_token.into();
        // Tokio's paused clock doesn't advance `SystemTime`.
        let first_schedule = SystemTime::now() - Duration::from_secs(4);
        lam.dat
            .lock()
            .outstanding_activity_tasks
            .get_mut(&token)
            .unwrap()
            .la_info
            .schedule_time = first_schedule;
        lam.complete(
            &token,
            LocalActivityExecutionResult::Failed(Default::default()),
        );

        let task = lam.next_pending().await.unwrap().unwrap();
        let token: TaskToken = task.task_token.into();
        let late_timeout = lam.dat.lock().outstanding_activity_tasks[&token]
            .la_info
            .timeout_resolution(TimeoutType::ScheduleToStart, 4, Duration::from_secs(1));
        assert!(
            lam.timeout(String::new(), token.clone(), late_timeout)
                .is_none()
        );
        let completed = lam.complete(
            &token,
            LocalActivityExecutionResult::Completed(Default::default()),
        );
        assert_matches!(completed, LACompleteAction::Report { resolution, .. }
            if matches!(resolution.result, LocalActivityExecutionResult::Completed(_)));
        assert_matches!(task.variant, Some(activity_task::Variant::Start(start))
            if start.attempt == 4 && start.scheduled_time == Some(first_schedule.into())
            && start.current_attempt_scheduled_time.and_then(|t| SystemTime::try_from(t).ok())
                .is_some_and(|time| time > first_schedule));
    }

    #[rstest::rstest]
    #[case::schedule(true)]
    #[case::start(false)]
    #[tokio::test]
    async fn local_x_to_close_timeout(#[case] is_schedule: bool) {
        let lam = LocalActivityManager::test(1);
        let timeout = Duration::from_millis(100);
        let close_timeouts = if is_schedule {
            LACloseTimeouts::ScheduleOnly(timeout)
        } else {
            LACloseTimeouts::StartOnly(timeout)
        };
        lam.enqueue([NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                attempt: 5,
                retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(RetryPolicy {
                    initial_interval: Some(prost_dur!(from_millis(10))),
                    backoff_coefficient: 1.0,
                    maximum_attempts: 1,
                    ..Default::default()
                }),
                local_retry_threshold: Duration::from_secs(500),
                close_timeouts,
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: "run_id".to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        }
        .into()]);

        let next = lam.next_pending().await.unwrap().unwrap();
        assert_eq!(lam.num_in_backoff(), 0);
        assert_eq!(lam.num_outstanding(), 1);

        if let Some(activity_task::Variant::Start(start)) = next.variant {
            // Validate that timeouts reported to lang matches what server would have provided
            // if this had been a normal activity with the same timeout configuration.
            if is_schedule {
                assert_eq!(start.schedule_to_close_timeout, timeout.try_into().ok());
                assert_eq!(start.start_to_close_timeout, timeout.try_into().ok());
            } else {
                assert_eq!(
                    start.schedule_to_close_timeout,
                    Duration::ZERO.try_into().ok()
                );
                assert_eq!(start.start_to_close_timeout, timeout.try_into().ok());
            }
        };

        sleep(timeout + Duration::from_millis(10)).await;
        assert!(lam.next_pending().await.unwrap().is_timeout(true));
        assert_eq!(lam.num_outstanding(), 0);
    }

    #[tokio::test]
    #[should_panic(expected = "Tried to queue already-executing local activity")]
    async fn duplicate_local_activity_queue_panics() {
        let lam = LocalActivityManager::test(10);
        let new_la = NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: "run_id".to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        };
        lam.enqueue([new_la.clone().into(), new_la.into()]);
    }

    #[tokio::test]
    async fn nonfirst_la_attempt_count_is_accurate() {
        let run_id = "run_id";
        let lam = LocalActivityManager::test(10);
        let new_la = NewLocalAct {
            schedule_cmd: ValidScheduleLA {
                seq: 1,
                activity_id: 1.to_string(),
                retry_policy: ValidatedRetryPolicy::from_proto_with_defaults(RetryPolicy {
                    initial_interval: Some(prost_dur!(from_millis(1))),
                    backoff_coefficient: 1.0,
                    ..Default::default()
                }),
                local_retry_threshold: Duration::from_secs(500),
                ..Default::default()
            },
            workflow_type: "".to_string(),
            workflow_exec_info: WorkflowExecution {
                workflow_id: "".to_string(),
                run_id: run_id.to_string(),
            },
            schedule_time: SystemTime::now(),
            workflow_task: None,
        };
        lam.enqueue([new_la.clone().into()]);
        let spinfail = || async {
            for _ in 1..=10 {
                let next = lam.next_pending().await.unwrap().unwrap();
                let tt: TaskToken = next.task_token.into();
                lam.complete(
                    &tt,
                    LocalActivityExecutionResult::Failed(Default::default()),
                );
            }
        };

        // Fail a bunch of times
        spinfail().await;
        // Nonfirst attempt count should still be zero
        let count = lam.get_nonfirst_attempt_count(run_id);
        assert_eq!(count, 0);

        for _ in 1..=2 {
            // This should work over multiple WFTs
            // say the first wft was completed
            lam.enqueue([LocalActRequest::IndicateWorkflowTaskCompleted(
                run_id.to_string(),
            )]);
            // Do some more attempts
            spinfail().await;
            let count = lam.get_nonfirst_attempt_count(run_id);
            assert_eq!(count, 10);
        }
    }
}
