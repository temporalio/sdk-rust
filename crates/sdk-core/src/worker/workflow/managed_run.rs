use crate::{
    MetricsContext, WorkerConfig,
    abstractions::{TrackedOwnedMeteredSemPermit, dbg_panic},
    internal_flags::CoreInternalFlags,
    pollers::TrackedPermittedTqResp,
    protosext::{WorkflowActivationExt, protocol_messages::IncomingProtocolMessage},
    retry_logic::ValidatedRetryPolicy,
    worker::{
        ActivitySlotKind, LEGACY_QUERY_ID, LocalActRequest, WorkerVersioningStrategy,
        WorkflowErrorType,
        workflow::{
            ActivationAction, ActivationCompleteOutcome, ActivationCompleteResult,
            ActivationOrAuto, BufferedTasks, CheckpointRequest, EvictionRequestResult,
            FailedActivationWFTReport, HeartbeatTimeoutMsg, HistoryUpdate,
            LocalActivityRequestSink, LocalInput, LocalInputs, LocalResolution, NextPageReq,
            OutstandingActivation, OutstandingTask, PermittedWFT, RequestEvictMsg, RunBasics,
            ServerCommandsWithWorkflowInfo, SpeculativeActivityPhase, SpeculativeCheckpoint,
            SpeculativeTimerFiredMsg, TaskStorageMetrics, WFCommand, WFCommandVariant,
            WFMachinesError, WFT_HEARTBEAT_TIMEOUT_FRACTION, WFTReportStatus, WftFailureKind,
            WorkflowTaskInfo,
            history_update::HistoryPaginator,
            machines::{MachinesWFTResponseContent, WorkflowMachines},
            speculation::{self, SpeculativeStart},
        },
    },
};
use futures_util::future::AbortHandle;
use prost_types::Timestamp;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    mem,
    num::NonZero,
    ops::{Add, Sub},
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::{
    TaskToken,
    coresdk::{
        activity_result::activity_execution_result as aer,
        activity_task::WorkflowTaskAttempt,
        common::ExternalStorageMetrics,
        workflow_activation::{
            RemoveFromCache, WorkflowActivation, query_to_job, remove_from_cache::EvictionReason,
            workflow_activation_job,
        },
        workflow_commands::{FailWorkflowExecution, QueryResult},
        workflow_completion,
    },
    temporal::api::{
        command::v1::{Command as ProtoCommand, command},
        common::v1::{ActivityType, Payloads, WorkflowExecution, WorkflowType},
        enums::v1::{
            CommandType, EventType, RetryState, VersioningBehavior, WorkflowHistoryFormat,
            WorkflowTaskFailedCause,
        },
        failure::v1::{Failure, failure::FailureInfo},
        history::v1::{
            ActivityTaskCancelRequestedEventAttributes, ActivityTaskCanceledEventAttributes,
            ActivityTaskCompletedEventAttributes, ActivityTaskFailedEventAttributes,
            ActivityTaskScheduledEventAttributes, ActivityTaskStartedEventAttributes, HistoryEvent,
            TimerFiredEventAttributes, TimerStartedEventAttributes, history_event,
        },
        sdk::v1::WorkflowTaskCompletedMetadata,
        worker::v1::workflow_task_notification::Reason as TaskNotificationReason,
        workflowservice::v1::{
            CommitWorkflowProgressRequest, PendingActivityHandoff, PollActivityTaskQueueResponse,
            WorkflowProgressItem, WorkflowTaskCommandOrEvent, commit_workflow_progress_request,
            workflow_progress_item, workflow_task_command_or_event,
        },
    },
};
use tokio::sync::{mpsc::UnboundedSender, oneshot};
use tracing::Span;

type Result<T, E = WFMachinesError> = std::result::Result<T, E>;
pub(super) type RunUpdateAct = Option<ActivationOrAuto>;

enum SpeculativeResult {
    Timer(SpeculativeTimerFiredMsg),
    Activity(Box<super::SpeculativeActivityCompletedMsg>),
}

/// Manages access to a specific workflow run. Everything inside is entirely synchronous and should
/// remain that way.
#[derive(derive_more::Debug)]
#[debug(
    "ManagedRun {{ wft: {:?}, activation: {:?}, task_buffer: {:?} \
           trying_to_evict: {} }}",
    wft,
    activation,
    task_buffer,
    "trying_to_evict.is_some()"
)]
pub(super) struct ManagedRun {
    wfm: WorkflowManager,
    /// Called when the machines need to produce local activity requests. This can't be lifted up
    /// easily as return values, because sometimes local activity requests trigger immediate
    /// resolutions (ex: too many attempts). Thus lifting it up creates a lot of unneeded complexity
    /// pushing things out and then directly back in. The downside is this is the only "impure" part
    /// of the in/out nature of workflow state management. If there's ever a sensible way to lift it
    /// up, that'd be nice.
    ///
    /// This field is `None` when `WorkerTaskTypes.enable_local_activities` is false.
    local_activity_request_sink: Option<Rc<dyn LocalActivityRequestSink>>,
    /// Set if the run is currently waiting on the execution of some local activities.
    waiting_on_la: Option<WaitingOnLAs>,
    /// Is set to true if the machines encounter an error and the only subsequent thing we should
    /// do is be evicted.
    am_broken: bool,
    /// If set, the WFT this run is currently/will be processing.
    wft: Option<OutstandingTask>,
    /// An outstanding activation to lang
    activation: Option<OutstandingActivation>,
    /// Contains buffered poll responses from the server that apply to this run. This can happen
    /// when:
    ///   * Lang takes too long to complete a task and the task times out
    ///   * Many queries are submitted concurrently and reach this worker (in this case, multiple
    ///     tasks can be outstanding)
    ///   * Multiple speculative tasks (ex: for updates) may also exist at once (but only the
    ///     latest one will matter).
    task_buffer: BufferedTasks,
    /// Is set if an eviction has been requested for this run
    trying_to_evict: Option<RequestEvictMsg>,

    /// We track if we have recorded useful debugging values onto a certain span yet, to overcome
    /// duplicating field values. Remove this once https://github.com/tokio-rs/tracing/issues/2334
    /// is fixed.
    recorded_span_ids: HashSet<tracing::Id>,
    metrics: MetricsContext,
    /// We store the paginator used for our own run's history fetching
    paginator: Option<HistoryPaginator>,
    completion_waiting_on_page_fetch: Option<RunActivationCompletion>,
    config: Arc<WorkerConfig>,
    ordered_completion_supported: bool,
    progress_commit_supported: bool,
    local_tx: UnboundedSender<LocalInput>,
    activity_tasks_handle: Option<crate::worker::activities::ActivitiesFromWFTsHandle>,
    speculative_activities: super::SpeculativeActivityRoutes,
    ordered_journal: Vec<WorkflowTaskCommandOrEvent>,
    speculative_timers: HashMap<i64, tokio_util::task::AbortOnDropHandle<()>>,
    deferred_speculative_results: VecDeque<SpeculativeResult>,
    activation_offset: Duration,
    checkpoint_pending: bool,
    progress_anchor: Option<ProgressAnchor>,
    progress: Option<ProgressContext>,
    pending_confirmed_schedules: Option<Vec<ProtoCommand>>,
    pending_progress_schedules: Vec<ProtoCommand>,
}

#[derive(Clone, Debug)]
struct ProgressAnchor {
    workflow_task_token: TaskToken,
    event_id: i64,
    event_time: SystemTime,
    delivered_at: Instant,
    speculative_execution_disabled: bool,
}

#[derive(Debug)]
struct ProgressContext {
    activity_task_token: TaskToken,
    activity_id: String,
    completed_result: temporalio_common::protos::temporal::api::common::v1::Payloads,
    expected_next_event_id: i64,
    completed_offset: Duration,
    created_at: Instant,
    initiating_metadata: Option<WorkflowTaskCompletedMetadata>,
    _permit: crate::abstractions::UsedMeteredSemPermit<crate::worker::WorkflowSlotKind>,
}

impl ManagedRun {
    pub(super) fn new(
        basics: RunBasics,
        wft: PermittedWFT,
        local_activity_request_sink: Option<Rc<dyn LocalActivityRequestSink>>,
        local_tx: UnboundedSender<LocalInput>,
        activity_tasks_handle: Option<crate::worker::activities::ActivitiesFromWFTsHandle>,
        speculative_activities: super::SpeculativeActivityRoutes,
    ) -> (Self, RunUpdateAct) {
        let metrics = basics.metrics.clone();
        let config = basics.worker_config.clone();
        let ordered_completion_supported = basics.capabilities.workflow_commands_and_events;
        // On an unversioned queue the operator must keep every Workflow worker
        // compatible with event-driven history. Versioned workers pin the run.
        let progress_commit_supported = config.speculative_workflow_task_on_activity_completion
            && basics.capabilities.workflow_progress_commit
            && match &config.versioning_strategy {
                WorkerVersioningStrategy::None { .. } => true,
                WorkerVersioningStrategy::WorkerDeploymentBased(options) => {
                    !options.use_worker_versioning
                        || options.default_versioning_behavior
                            == Some(VersioningBehavior::Pinned.into())
                }
                WorkerVersioningStrategy::LegacyBuildIdBased { .. } => false,
            };
        let wfm = WorkflowManager::new(basics);
        let mut me = Self {
            wfm,
            local_activity_request_sink,
            waiting_on_la: None,
            am_broken: false,
            wft: None,
            activation: None,
            task_buffer: Default::default(),
            trying_to_evict: None,
            recorded_span_ids: Default::default(),
            metrics,
            paginator: None,
            completion_waiting_on_page_fetch: None,
            config,
            ordered_completion_supported,
            progress_commit_supported,
            local_tx,
            activity_tasks_handle,
            speculative_activities,
            ordered_journal: Vec::new(),
            speculative_timers: HashMap::new(),
            deferred_speculative_results: VecDeque::new(),
            activation_offset: Duration::ZERO,
            checkpoint_pending: false,
            progress_anchor: None,
            progress: None,
            pending_confirmed_schedules: None,
            pending_progress_schedules: Vec::new(),
        };
        let rua = me.incoming_wft(wft);
        (me, rua)
    }

    pub(super) fn begin_progress_from_ordinary(
        &mut self,
        candidate: crate::worker::activities::OrdinaryActivityProgress,
        server_token: TaskToken,
        status: aer::Status,
        permit: crate::abstractions::UsedMeteredSemPermit<crate::worker::WorkflowSlotKind>,
    ) -> (bool, RunUpdateAct) {
        let Some(anchor) = self.progress_anchor.as_ref() else {
            return (false, None);
        };
        let (Ok(scheduled_offset), Ok(started_offset)) = (
            candidate.scheduled_time.duration_since(anchor.event_time),
            candidate.started_time.duration_since(anchor.event_time),
        ) else {
            return (false, None);
        };
        let completed_offset = anchor
            .delivered_at
            .elapsed()
            .max(scheduled_offset)
            .max(started_offset);
        if !speculation::progress_deadline_allows(
            completed_offset - scheduled_offset,
            completed_offset - started_offset,
            candidate
                .last_heartbeat_at
                .map_or(completed_offset - started_offset, |last| last.elapsed()),
            candidate.schedule_to_close_timeout,
            candidate.start_to_close_timeout,
            candidate.heartbeat_timeout,
            self.config
                .activity_result_flush_margin
                .saturating_add(self.config.workflow_progress_local_window),
        ) {
            return (false, None);
        }
        let Some(scheduled_event_id) = self
            .wfm
            .machines
            .scheduled_event_id_for_activity(&candidate.activity_id)
        else {
            return (false, None);
        };
        self.begin_progress(
            super::ProgressActivityResult {
                workflow_task_token: anchor.workflow_task_token.clone(),
                activity_id: candidate.activity_id,
                scheduled_event_id,
                attempt: candidate.attempt,
                started_offset,
                completed_offset,
                status,
            },
            server_token,
            permit,
        )
    }

    pub(super) fn begin_progress(
        &mut self,
        completed: super::ProgressActivityResult,
        server_token: TaskToken,
        permit: crate::abstractions::UsedMeteredSemPermit<crate::worker::WorkflowSlotKind>,
    ) -> (bool, RunUpdateAct) {
        let Some(anchor) = self.progress_anchor.as_ref() else {
            return (false, None);
        };
        if !self.progress_commit_supported
            || anchor.workflow_task_token != completed.workflow_task_token
            || self.wft.is_some()
            || self.progress.is_some()
            || self.activation.is_some()
            || self.trying_to_evict.is_some()
            || self.am_broken
            || self.has_buffered_wft()
            || self.workflow_is_finished()
        {
            return (false, None);
        }
        let aer::Status::Completed(success) = completed.status else {
            return (false, None);
        };
        let result: Payloads = success.result.map(Into::into).unwrap_or_default();
        let expected_next_event_id = self.wfm.machines.last_processed_event + 1;
        let started = HistoryEvent {
            event_id: expected_next_event_id,
            event_type: EventType::ActivityTaskStarted as i32,
            event_time: Some((anchor.event_time + completed.started_offset).into()),
            attributes: Some(
                history_event::Attributes::ActivityTaskStartedEventAttributes(
                    ActivityTaskStartedEventAttributes {
                        scheduled_event_id: completed.scheduled_event_id,
                        attempt: completed.attempt,
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let completed_event = HistoryEvent {
            event_id: expected_next_event_id + 1,
            event_type: EventType::ActivityTaskCompleted as i32,
            event_time: Some((anchor.event_time + completed.completed_offset).into()),
            attributes: Some(
                history_event::Attributes::ActivityTaskCompletedEventAttributes(
                    ActivityTaskCompletedEventAttributes {
                        scheduled_event_id: completed.scheduled_event_id,
                        started_event_id: expected_next_event_id,
                        result: Some(result.clone()),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let applied = self
            .wfm
            .machines
            .apply_optimistic_event(started)
            .and_then(|()| self.wfm.machines.apply_optimistic_event(completed_event));
        if applied.is_err() || !self.wfm.machines.activation_needed() {
            self.am_broken = true;
            return (
                false,
                self.request_eviction(RequestEvictMsg {
                    run_id: self.run_id().to_owned(),
                    message: "Could not activate cached Workflow with Activity result".to_owned(),
                    reason: EvictionReason::Fatal,
                    auto_reply_fail: None,
                })
                .into_run_update_resp(),
            );
        }
        self.activation_offset = completed.completed_offset;
        self.checkpoint_pending = false;
        self.progress = Some(ProgressContext {
            activity_task_token: server_token.clone(),
            activity_id: completed.activity_id,
            completed_result: result,
            expected_next_event_id,
            completed_offset: completed.completed_offset,
            created_at: Instant::now(),
            initiating_metadata: None,
            _permit: permit,
        });
        let tx = self.local_tx.clone();
        let run_id = self.run_id().to_owned();
        let deadline = self.config.workflow_progress_local_window;
        tokio::spawn(async move {
            tokio::time::sleep(deadline).await;
            let _ = tx.send(LocalInput {
                input: LocalInputs::ProgressDeadline {
                    run_id,
                    activity_token: server_token,
                },
                span: Span::current(),
            });
        });
        (true, self.check_more_activations())
    }

    pub(super) fn progress_reported(&mut self, committed: bool) -> RunUpdateAct {
        let progress = self.progress.take();
        self.ordered_journal.clear();
        self.speculative_timers.clear();
        self.deferred_speculative_results.clear();
        self.checkpoint_pending = false;
        let schedules = std::mem::take(&mut self.pending_progress_schedules);
        if committed {
            if let Some(anchor) = self.progress_anchor.as_ref()
                && let Err(err) = self.apply_confirmed_activity_schedules(
                    schedules,
                    anchor.event_time + self.activation_offset,
                )
            {
                self.am_broken = true;
                tracing::error!(?err, "Could not apply confirmed progress schedules");
            } else {
                return None;
            }
        }
        if let Some(progress) = progress {
            self.speculative_activities.lock().retain(|token, route| {
                let keep = route.workflow_task_token != progress.activity_task_token
                    || matches!(route.phase, SpeculativeActivityPhase::Bound(_));
                if !keep && let Some(handle) = &self.activity_tasks_handle {
                    handle.cancel_speculative_activity(token.clone(), true);
                }
                keep
            });
        }
        self.progress_anchor = None;
        self.request_eviction(RequestEvictMsg {
            run_id: self.run_id().to_owned(),
            message: "Could not continue from Workflow progress".to_owned(),
            reason: EvictionReason::Fatal,
            auto_reply_fail: None,
        })
        .into_run_update_resp()
    }

    pub(super) fn bind_progress_activities(
        &mut self,
        tasks: Vec<PollActivityTaskQueueResponse>,
        reserved_act_permits: Vec<TrackedOwnedMeteredSemPermit<ActivitySlotKind>>,
    ) {
        let run_id = self.run_id().to_owned();
        let workflow_closed = self.workflow_is_finished();
        let mut routes = self.speculative_activities.lock();
        let mut eager_activities = Vec::new();
        for activity in tasks {
            if let Some((local_token, route)) = routes.iter_mut().find(|(_, route)| {
                route.run_id == run_id
                    && route.activity_id == activity.activity_id
                    && matches!(route.phase, SpeculativeActivityPhase::Flushing)
            }) {
                let server_token = TaskToken::from(activity.task_token);
                route.phase = SpeculativeActivityPhase::Bound(server_token.clone());
                if let Some((_, details)) = route.last_heartbeat.take()
                    && let Some(handle) = self.activity_tasks_handle.as_ref()
                {
                    handle.record_handoff_heartbeat(
                        local_token.clone(),
                        server_token.clone(),
                        details,
                    );
                }
                route.token_binding.send_replace(Some(server_token));
            } else {
                eager_activities.push(activity);
            }
        }
        routes.retain(|token, route| {
            if workflow_closed
                && route.run_id == run_id
                && matches!(route.phase, SpeculativeActivityPhase::Flushing)
                && let Some(handle) = self.activity_tasks_handle.as_ref()
            {
                handle.cancel_speculative_activity(token.clone(), true);
            }
            route.run_id != run_id
                || !matches!(
                    route.phase,
                    SpeculativeActivityPhase::Flushing | SpeculativeActivityPhase::IdleRetry
                )
        });
        drop(routes);
        if eager_activities.len() > reserved_act_permits.len() {
            tracing::error!(
                "Server returned more eager activities from progress commit than reserved slots"
            );
        }
        if let Some(handle) = self.activity_tasks_handle.as_ref() {
            handle.add_tasks(
                reserved_act_permits
                    .into_iter()
                    .zip(eager_activities)
                    .map(|(permit, resp)| TrackedPermittedTqResp { permit, resp }),
            );
        }
    }

    pub(super) fn progress_deadline(&mut self, activity_token: TaskToken) -> RunUpdateAct {
        if self
            .progress
            .as_ref()
            .is_none_or(|progress| progress.activity_task_token != activity_token)
        {
            return None;
        }
        self.checkpoint_activity_progress()
    }

    pub(super) fn checkpoint_activity_progress(&mut self) -> RunUpdateAct {
        if self.progress.is_none() {
            return None;
        }
        self.begin_checkpoint();
        self.check_more_activations()
    }

    /// Returns true if lang needs another activation.
    pub(super) fn more_pending_work(&self) -> bool {
        // We don't want to consider there to be more local-only work to be done if there is
        // no workflow task associated with the run right now. This can happen if, ex, we
        // complete a local activity while waiting for server to send us the next WFT.
        // Activating lang would be harmful at this stage, as there might be work returned
        // in that next WFT which should be part of the next activation.
        (self.wft.is_some() || self.progress.is_some()) && self.wfm.machines.activation_needed()
    }

    pub(super) fn waiting_on_local_activities(&self) -> bool {
        self.waiting_on_la.is_some()
    }

    pub(super) fn has_uncommitted_speculative_work(&self) -> bool {
        self.wft.is_some() && !self.ordered_journal.is_empty()
    }

    pub(super) fn have_seen_terminal_event(&self) -> bool {
        self.wfm.machines.have_seen_terminal_event
    }

    pub(super) fn workflow_is_finished(&self) -> bool {
        self.wfm.machines.workflow_is_finished()
    }

    /// Returns a ref to info about the currently tracked workflow task, if any.
    pub(super) fn wft(&self) -> Option<&OutstandingTask> {
        self.wft.as_ref()
    }

    /// Returns a ref to info about the currently tracked workflow activation, if any.
    pub(super) fn activation(&self) -> Option<&OutstandingActivation> {
        self.activation.as_ref()
    }

    /// Returns this run's eviction reason if it is going to be evicted
    pub(super) fn trying_to_evict(&self) -> Option<&RequestEvictMsg> {
        self.trying_to_evict.as_ref()
    }

    /// Called whenever a new workflow task is obtained for this run
    pub(super) fn incoming_wft(&mut self, pwft: PermittedWFT) -> RunUpdateAct {
        let res = self._incoming_wft(pwft);
        self.update_to_acts(res.map(Into::into))
    }

    fn _incoming_wft(
        &mut self,
        pwft: PermittedWFT,
    ) -> Result<Option<ActivationOrAuto>, RunUpdateErr> {
        if self.wft.is_some() || self.progress.is_some() {
            dbg_panic!(
                "Trying to send a new WFT for a run with an active task or progress commit!"
            );
        }
        let start_time = Instant::now();
        self.ordered_journal.clear();
        self.speculative_timers.clear();
        self.deferred_speculative_results.clear();
        self.activation_offset = Duration::ZERO;
        self.checkpoint_pending = false;
        self.progress_anchor = None;
        self.pending_confirmed_schedules = None;
        self.pending_progress_schedules.clear();

        let mut work = pwft.work;
        debug!(
            task_token = %&work.task_token,
            run_id = %work.execution.run_id,
            started_event_id = work.update.wft_started_id,
            lease_granted = work.workflow_task_lease_enabled,
            lease_deadline = ?work.workflow_task_lease_deadline,
            update = ?work.update,
            has_legacy_query = %work.legacy_query.is_some(),
            messages = ?work.messages,
            attempt = %work.attempt,
            "Applying new workflow task from server"
        );
        let is_incremental = work.is_incremental();
        if is_incremental && work.update.ordered_format {
            work.update
                .skip_events_through(self.wfm.machines.last_processed_event);
        }
        let workflow_history_format = if work.workflow_history_format
            == WorkflowHistoryFormat::Unspecified as i32
        {
            if work.update.previous_wft_started_id == 0 && self.progress_commit_supported {
                WorkflowHistoryFormat::EventDriven as i32
            } else if self.ordered_completion_supported && work.update.previous_wft_started_id == 0
            {
                WorkflowHistoryFormat::CommandsAndEvents as i32
            } else {
                WorkflowHistoryFormat::Legacy as i32
            }
        } else {
            work.workflow_history_format
        };
        let wft_info = WorkflowTaskInfo {
            attempt: work.attempt,
            started_event_id: work.update.wft_started_id,
            started_time: work.started_time,
            workflow_history_format,
            workflow_task_lease_enabled: work.workflow_task_lease_enabled,
            speculative_execution_disabled: work.speculative_execution_disabled,
            supports_deferred_cancellations: work.supports_deferred_cancellations,
            supports_deferred_updates: work.supports_deferred_updates,
            previous_started_event_id: work.update.previous_wft_started_id,
            task_token: work.task_token,
            wf_id: work.execution.workflow_id.clone(),
        };

        let legacy_query_from_poll = work
            .legacy_query
            .map(|q| query_to_job(LEGACY_QUERY_ID.to_string(), q));

        let mut pending_queries = work.query_requests;
        if !pending_queries.is_empty() && legacy_query_from_poll.is_some() {
            error!(
                "Server issued both normal and legacy queries. This should not happen. Please \
                 file a bug report."
            );
            return Err(RunUpdateErr {
                source: WFMachinesError::Fatal(
                    "Server issued both normal and legacy query".to_string(),
                ),
                complete_resp_chan: None,
            });
        }
        let was_legacy_query = legacy_query_from_poll.is_some();
        if let Some(lq) = legacy_query_from_poll {
            pending_queries.push(lq);
        }

        let lease_checkpoint_after = if wft_info.workflow_task_lease_enabled {
            work.workflow_task_lease_deadline.map(|deadline| {
                speculation::lease_checkpoint_budget(
                    SystemTime::now(),
                    deadline,
                    self.config.max_workflow_task_lease_duration,
                )
            })
        } else {
            None
        };
        let lease_timer = lease_checkpoint_after
            .and_then(|duration| start_time.checked_add(duration))
            .map(|deadline| {
                let tx = self.local_tx.clone();
                let flush = CheckpointRequest {
                    run_id: self.run_id().to_owned(),
                    task_token: wft_info.task_token.clone(),
                };
                tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
                    tokio::time::sleep_until(deadline.into()).await;
                    let _ = tx.send(LocalInput {
                        input: LocalInputs::CheckpointRequested(flush),
                        span: Span::current(),
                    });
                }))
            });
        self.paginator = Some(pwft.paginator);
        self.wft = Some(OutstandingTask {
            info: wft_info,
            pending_queries,
            start_time,
            lease_checkpoint_after,
            _lease_timer: lease_timer,
            update_checkpoint_timer: None,
            permit: pwft.permit,
        });
        if let Some(waiting) = self.waiting_on_la.as_mut() {
            waiting.hb_timeout_handle.abort();
            waiting.heartbeat_timeout_pending = false;
        }

        if was_legacy_query
            && work.update.wft_started_id == 0
            && work.update.previous_wft_started_id < self.wfm.machines.get_last_wft_started_id()
        {
            return Ok(Some(ActivationOrAuto::AutoFail {
                run_id: self.run_id().to_string(),
                machines_err: WFMachinesError::Fatal("Query expired".to_string()),
            }));
        }

        // The update field is only populated in the event we hit the cache
        let activation = if work.update.is_real() {
            if is_incremental {
                self.metrics.sticky_cache_hit();
            }
            self.wfm
                .new_work_from_server(work.update, work.messages, was_legacy_query)?
        } else {
            let r = self.wfm.get_next_activation()?;
            if r.jobs.is_empty() {
                return Err(RunUpdateErr {
                    source: crate::worker::workflow::fatal!(
                        "Machines created for {} with no jobs",
                        self.wfm.machines.run_id
                    ),
                    complete_resp_chan: None,
                });
            }
            r
        };

        if activation.jobs.is_empty() {
            if self.wfm.machines.outstanding_local_activity_count() > 0 {
                // If the activation has no jobs but there are outstanding LAs, we need to restart
                // the WFT heartbeat.
                if let Some(ref mut lawait) = self.waiting_on_la {
                    lawait.hb_timeout_handle.abort();
                    lawait.hb_timeout_handle = sink_heartbeat_timeout_start(
                        self.wfm.machines.run_id.clone(),
                        self.local_activity_request_sink
                            .as_deref()
                            .filter(|_| lease_checkpoint_after.is_none()),
                        start_time,
                        lawait.wft_timeout,
                    );
                    // No activation needs to be sent to lang. We just need to wait for another
                    // heartbeat timeout or LAs to resolve
                    return Ok(None);
                }
            }
            // Autocomplete dispatches enqueued LAs that could not start during query replay
            // and establishes the normal LA heartbeat.
            return Ok(Some(ActivationOrAuto::Autocomplete {
                run_id: self.wfm.machines.run_id.clone(),
            }));
        }

        Ok(Some(ActivationOrAuto::LangActivation(activation)))
    }

    /// Deletes the currently tracked WFT & records latency metrics. Should be called after it has
    /// been responded to (server has been told). Returns the WFT if there was one.
    pub(super) fn mark_wft_complete(
        &mut self,
        report_status: WFTReportStatus,
        task_storage_metrics: &TaskStorageMetrics,
    ) -> Option<OutstandingTask> {
        debug!("Marking WFT completed");
        let retme = self.wft.take();
        let confirmed_schedules = self.pending_confirmed_schedules.take();

        if let Some(ot) = &retme
            && let Some(ct) = report_status.completion_time()
        {
            let task_duration = ct.sub(ot.start_time);
            self.metrics.wf_task_latency(task_duration);
            log_workflow_task_duration(
                &self.wfm.machines.run_id,
                &self.wfm.machines.workflow_type,
                self.wfm.machines.last_processed_event + 1,
                ot.info.attempt,
                self.wfm.machines.history_size_bytes(),
                task_duration,
                task_storage_metrics,
                ot.info.workflow_task_lease_enabled,
                report_status,
            );
        }

        if let WFTReportStatus::Reported {
            reset_last_started_to,
            completion_accepted,
            ..
        } = report_status
        {
            if let Some(id) = reset_last_started_to {
                self.wfm.machines.reset_last_started_id(id);
            }
            // Tell the LA manager that we're done with the WFT
            if let Some(ref local_act_request_sink) = self.local_activity_request_sink {
                local_act_request_sink.sink_reqs(vec![
                    LocalActRequest::IndicateWorkflowTaskCompleted(
                        self.wfm.machines.run_id.clone(),
                    ),
                ]);
            }
            if completion_accepted
                && let Some(task) = retme.as_ref()
                && let Some(event_time) = task.info.started_time
                && let Some(schedules) = confirmed_schedules
            {
                let completion_time = event_time + self.activation_offset;
                let confirmed = self
                    .wfm
                    .machines
                    .apply_confirmed_wft_completion(completion_time)
                    .and_then(|()| {
                        self.apply_confirmed_activity_schedules(schedules, completion_time)
                    });
                match confirmed {
                    Ok(()) => {
                        self.progress_anchor = Some(ProgressAnchor {
                            workflow_task_token: task.info.task_token.clone(),
                            event_id: task.info.started_event_id,
                            event_time,
                            delivered_at: task.start_time,
                            speculative_execution_disabled: task
                                .info
                                .speculative_execution_disabled,
                        });
                    }
                    Err(err) => {
                        self.am_broken = true;
                        tracing::error!(
                            ?err,
                            "Could not confirm event-driven Workflow Task boundary"
                        );
                    }
                }
            }
        }

        retme
    }

    /// Apply schedule events only after the server has confirmed the command response.
    /// Both the initial WFT and a progress batch may produce ordinary activities.
    fn apply_confirmed_activity_schedules(
        &mut self,
        commands: Vec<ProtoCommand>,
        event_time: SystemTime,
    ) -> Result<()> {
        for command in commands {
            let Some(command::Attributes::ScheduleActivityTaskCommandAttributes(attrs)) =
                command.attributes
            else {
                return Err(WFMachinesError::Fatal(
                    "Non-activity command in confirmed activity schedules".into(),
                ));
            };
            self.wfm.machines.apply_optimistic_event(HistoryEvent {
                event_id: self.wfm.machines.last_processed_event + 1,
                event_type: EventType::ActivityTaskScheduled as i32,
                event_time: Some(event_time.into()),
                attributes: Some(
                    history_event::Attributes::ActivityTaskScheduledEventAttributes(
                        ActivityTaskScheduledEventAttributes {
                            activity_id: attrs.activity_id,
                            activity_type: attrs.activity_type,
                            task_queue: attrs.task_queue,
                            header: attrs.header,
                            input: attrs.input,
                            schedule_to_close_timeout: attrs.schedule_to_close_timeout,
                            schedule_to_start_timeout: attrs.schedule_to_start_timeout,
                            start_to_close_timeout: attrs.start_to_close_timeout,
                            heartbeat_timeout: attrs.heartbeat_timeout,
                            retry_policy: attrs.retry_policy,
                            priority: attrs.priority,
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            })?;
        }
        Ok(())
    }

    /// Checks if any further activations need to go out for this run and produces them if so.
    pub(super) fn check_more_activations(&mut self) -> RunUpdateAct {
        let res = self._check_more_activations();
        self.update_to_acts(res.map(Into::into))
    }

    fn _check_more_activations(&mut self) -> Result<Option<ActivationOrAuto>, RunUpdateErr> {
        // No point in checking for more activations if there's already an outstanding activation.
        if self.activation.is_some() {
            return Ok(None);
        }

        if self.wft.is_none() && self.progress.is_none() {
            // Local progress is the only way to activate without a Workflow Task.
            return Ok(None);
        }

        // Replay gives workflow code a turn between speculative results. Live
        // execution must do the same, and cannot move a result ahead of an
        // ordinary command that still needs to be sent to the server.
        while !self.am_broken
            && !self.checkpoint_pending
            && !self.wfm.machines.replaying
            && !self.wfm.machines.activation_needed()
            && !self.deferred_speculative_results.is_empty()
            && self.wfm.machines.get_commands().next().is_none()
        {
            match self
                .deferred_speculative_results
                .pop_front()
                .expect("checked above")
            {
                SpeculativeResult::Timer(fired) => self.apply_speculative_timer_fire(fired)?,
                SpeculativeResult::Activity(completed) => {
                    self.apply_speculative_activity_completion(*completed)?;
                }
            }
            if self.workflow_task_lease_event_limit_reached() {
                self.begin_checkpoint();
            }
        }

        if self.wfm.machines.activation_needed() && !self.am_broken {
            Ok(Some(ActivationOrAuto::LangActivation(
                self.wfm.get_next_activation()?,
            )))
        } else if self.waiting_on_la.is_some()
            && self.wfm.machines.outstanding_local_activity_count() == 0
        {
            self.waiting_on_la
                .take()
                .expect("waiting_on_la was just checked")
                .hb_timeout_handle
                .abort();
            Ok(Some(ActivationOrAuto::Autocomplete {
                run_id: self.run_id().to_string(),
            }))
        } else {
            if !self.am_broken {
                let has_pending_queries = self
                    .wft
                    .as_ref()
                    .map(|wft| !wft.pending_queries.is_empty())
                    .unwrap_or_default();
                if has_pending_queries {
                    return Ok(Some(ActivationOrAuto::ReadyForQueries(
                        self.wfm.machines.get_wf_activation(),
                    )));
                }
            }
            if self.checkpoint_pending
                || self
                    .waiting_on_la
                    .as_ref()
                    .is_some_and(|waiting| waiting.heartbeat_timeout_pending)
            {
                Ok(Some(ActivationOrAuto::Autocomplete {
                    run_id: self.run_id().to_string(),
                }))
            } else {
                Ok(None)
            }
        }
    }

    /// Returns true while a cancellation for one of this run's in-flight local activities is
    /// queued but has not yet been returned from an activity poll.
    ///
    /// Completing an eviction makes the LA manager forget this run's local activities, so a
    /// cancellation still queued at that point would later be dropped as untracked. The eviction
    /// is therefore withheld while this returns true, and the LA manager wakes the run when a
    /// queued cancellation is handed to lang.
    fn has_undelivered_la_cancels(&self) -> bool {
        self.local_activity_request_sink
            .as_ref()
            .is_some_and(|sink| sink.has_undelivered_cancels(self.run_id()))
    }

    /// Called whenever lang successfully completes a workflow activation. Commands produced by the
    /// activation are passed in. `resp_chan` will be used to unblock the completion call when
    /// everything we need to do to fulfill it has happened.
    ///
    /// Can return an error in the event that another page of history needs to be fetched before
    /// the completion can proceed.
    pub(super) fn successful_completion(
        &mut self,
        mut commands: Vec<WFCommand>,
        used_flags: Vec<u32>,
        versioning_behavior: VersioningBehavior,
        resp_chan: Option<oneshot::Sender<ActivationCompleteResult>>,
        is_forced_failure: bool,
    ) -> Result<RunUpdateAct, Box<NextPageReq>> {
        let activation_was_only_eviction = self.activation_is_eviction();
        if activation_was_only_eviction && !commands.is_empty() {
            dbg_panic!("Reply to an eviction included commands");
            commands.clear();
        }
        if self.progress.is_some() && !activation_was_only_eviction {
            return Ok(self.successful_progress_completion(commands, used_flags, resp_chan));
        }
        let (task_token, has_pending_query, start_time) = if let Some(entry) = self.wft.as_ref() {
            (
                entry.info.task_token.clone(),
                !entry.pending_queries.is_empty(),
                entry.start_time,
            )
        } else {
            if !activation_was_only_eviction && !self.am_broken {
                // Not an error if this was an eviction, since it's normal to issue eviction
                // activations without an associated workflow task in that case.
                dbg_panic!(
                    "Attempted to complete activation for run {} without associated workflow task",
                    self.run_id()
                );
            }
            let outcome = if let Some((info, reason)) = self
                .trying_to_evict
                .as_mut()
                .and_then(|te| te.auto_reply_fail.take().map(|i| (i, te.message.clone())))
            {
                ActivationCompleteOutcome::ReportWFTFail(Box::new(FailedActivationWFTReport::new(
                    info.task_token,
                    info.workflow_id,
                    info.attempt,
                    WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                    Failure::application_failure(reason, true).into(),
                    WftFailureKind::Task,
                    &self.metrics,
                )))
            } else {
                ActivationCompleteOutcome::DoNothing
            };
            self.reply_to_complete(outcome, resp_chan);
            return Ok(None);
        };

        // A synthetic FailWorkflow completion intentionally replaces any SDK query response.
        if !is_forced_failure
            && matches!(self.activation, Some(OutstandingActivation::AttachedQueries))
            && !commands.iter().any(|cmd| {
                matches!(&cmd.variant, WFCommandVariant::QueryResponse(q) if q.query_id != LEGACY_QUERY_ID)
            })
        {
            return Ok(self.update_to_acts(Err(RunUpdateErr {
                source: WFMachinesError::Fatal(
                    "Attached query activation completed without a query response".to_owned(),
                ),
                complete_resp_chan: resp_chan,
            })));
        }

        // If the only command from the activation is a legacy query response, that means we need
        // to respond differently than a typical activation.
        if matches!(&commands.as_slice(),
                    &[WFCommand {variant: WFCommandVariant::QueryResponse(qr), ..}]
                        if qr.query_id == LEGACY_QUERY_ID)
        {
            let qr = match commands.remove(0) {
                WFCommand {
                    variant: WFCommandVariant::QueryResponse(qr),
                    ..
                } => qr,
                _ => unreachable!("We just verified this is the only command"),
            };
            self.reply_to_complete(
                ActivationCompleteOutcome::ReportWFTSuccess(ServerCommandsWithWorkflowInfo {
                    task_token,
                    workflow_id: self.wfm.machines.workflow_id.clone(),
                    action: ActivationAction::RespondLegacyQuery {
                        result: Box::new(qr),
                    },
                    metrics: self.metrics.clone(),
                }),
                resp_chan,
            );
            Ok(None)
        } else {
            let (commands, query_responses) = self.preprocess_command_sequence(commands);

            let rac = RunActivationCompletion {
                task_token,
                start_time,
                commands,
                activation_was_eviction: self.activation_is_eviction(),
                has_pending_query,
                query_responses,
                used_flags,
                resp_chan,
                is_forced_failure,
                versioning_behavior,
            };

            // Verify we can actually apply the next workflow task, which will happen as part of
            // applying the completion to machines. If we can't, return early indicating we need
            // to fetch a page.
            if !self.wfm.ready_to_apply_next_wft() {
                return if let Some(paginator) = self.paginator.take() {
                    debug!("Need to fetch a history page before next WFT can be applied");
                    self.completion_waiting_on_page_fetch = Some(rac);
                    Err(Box::new(NextPageReq {
                        paginator,
                        span: Span::current(),
                    }))
                } else {
                    Ok(self.update_to_acts(Err(RunUpdateErr {
                        source: WFMachinesError::Fatal(
                            "Run's paginator was absent when attempting to fetch next history \
                                page. This is a Core SDK bug."
                                .to_string(),
                        ),
                        complete_resp_chan: rac.resp_chan,
                    })))
                };
            }

            Ok(self.process_completion(rac))
        }
    }

    fn successful_progress_completion(
        &mut self,
        commands: Vec<WFCommand>,
        used_flags: Vec<u32>,
        resp_chan: Option<oneshot::Sender<ActivationCompleteResult>>,
    ) -> RunUpdateAct {
        if self.has_buffered_wft() {
            return self
                .progress_fallback(resp_chan, "Workflow Task arrived during local progress");
        }
        let (commands, queries) = self.preprocess_command_sequence(commands);
        if !queries.is_empty() {
            return self.progress_fallback(resp_chan, "Query response in local progress");
        }
        self.wfm.machines.add_lang_used_flags(used_flags);
        if let Err(err) = self.wfm.push_commands_and_iterate(commands) {
            tracing::warn!(?err, "Local progress command failed");
            return self.progress_fallback(resp_chan, "Local progress command failed");
        }
        if self.wfm.machines.outstanding_local_activity_count() > 0 {
            return self.progress_fallback(resp_chan, "Local activity in progress activation");
        }
        let started_work = match self.try_start_speculative_commands() {
            Ok(started) => started,
            Err(err) => {
                tracing::warn!(?err, "Could not start speculative work during progress");
                return self.progress_fallback(
                    resp_chan,
                    "Could not start speculative work during progress",
                );
            }
        };
        let _ = self.wfm.prepare_for_wft_response().commands().count();
        let metadata = self.wfm.prepare_for_wft_response().metadata_for_complete();
        if let Some(progress) = self.progress.as_mut() {
            if progress.initiating_metadata.is_none() {
                progress.initiating_metadata = Some(metadata);
            } else if let Some(last_result) = self.ordered_journal.iter_mut().rev().find(|entry| {
                matches!(entry.value.as_ref(), Some(workflow_task_command_or_event::Value::Event(event))
                    if matches!(event.event_type(), EventType::ActivityTaskCompleted
                        | EventType::ActivityTaskFailed | EventType::ActivityTaskTimedOut
                        | EventType::ActivityTaskCanceled | EventType::TimerFired))
            }) {
                last_result.sdk_metadata = Some(metadata);
            }
        }
        let waiting_on_speculation = self.wfm.machines.get_commands().next().is_none()
            && (!self.speculative_timers.is_empty()
                || self.progress.as_ref().is_some_and(|progress| {
                    self.speculative_activities.lock().values().any(|route| {
                        route.workflow_task_token == progress.activity_task_token
                            && matches!(
                                route.phase,
                                SpeculativeActivityPhase::Running
                                    | SpeculativeActivityPhase::RetryDelay
                            )
                    })
                }));
        if (started_work || waiting_on_speculation) && !self.checkpoint_pending {
            self.reply_to_complete(ActivationCompleteOutcome::DoNothing, resp_chan);
            return None;
        }
        let response = self.wfm.prepare_for_wft_response();
        if response.replaying || response.has_messages() {
            return self.progress_fallback(resp_chan, "Unsupported progress activation output");
        }
        let mut outgoing: Vec<_> = response.commands().collect();
        for entry in &self.ordered_journal {
            if let Some(workflow_task_command_or_event::Value::Command(recorded)) = &entry.value
                && let Some(index) = outgoing.iter().position(|command| command == recorded)
            {
                outgoing.remove(index);
            }
        }
        if outgoing.iter().any(|command| {
            !matches!(
                command.command_type(),
                CommandType::ScheduleActivityTask
                    | CommandType::StartTimer
                    | CommandType::CompleteWorkflowExecution
                    | CommandType::FailWorkflowExecution
                    | CommandType::CancelWorkflowExecution
            )
        }) {
            return self.progress_fallback(resp_chan, "Unsupported progress command");
        }
        self.pending_progress_schedules = if outgoing
            .iter()
            .all(|command| command.command_type() == CommandType::ScheduleActivityTask)
        {
            outgoing.clone()
        } else {
            Vec::new()
        };
        let Some(progress) = self.progress.take() else {
            unreachable!()
        };
        let activity_id = progress.activity_id.clone();
        let Some(anchor) = self.progress_anchor.clone() else {
            unreachable!()
        };
        let checkpoint = self.freeze_speculative_checkpoint(&progress.activity_task_token);
        let mut items: Vec<WorkflowProgressItem> = checkpoint
            .journal
            .into_iter()
            .map(|entry| WorkflowProgressItem {
                value: entry.value.map(|value| match value {
                    workflow_task_command_or_event::Value::Command(command) => {
                        workflow_progress_item::Value::Command(command)
                    }
                    workflow_task_command_or_event::Value::Event(event) => {
                        workflow_progress_item::Value::Event(event)
                    }
                }),
                elapsed_since_anchor: entry.elapsed_since_task_delivery,
                sdk_metadata: entry.sdk_metadata,
            })
            .collect();
        items.extend(outgoing.into_iter().map(|command| {
            WorkflowProgressItem {
                value: Some(workflow_progress_item::Value::Command(command)),
                elapsed_since_anchor: Some(
                    self.activation_offset
                        .try_into()
                        .expect("progress offset fits protobuf duration"),
                ),
                sdk_metadata: None,
            }
        }));
        let request = CommitWorkflowProgressRequest {
            activity_task_token: progress.activity_task_token.clone().into_inner(),
            activity_outcome: Some(
                commit_workflow_progress_request::ActivityOutcome::CompletedResult(
                    progress.completed_result.clone(),
                ),
            ),
            resource_id: format!("workflow:{}", self.wfm.machines.workflow_id),
            expected_next_event_id: progress.expected_next_event_id,
            time_anchor_event_id: anchor.event_id,
            activity_completed_offset: Some(
                progress
                    .completed_offset
                    .try_into()
                    .expect("progress offset fits protobuf duration"),
            ),
            items,
            // History cannot adopt a running activity after the progress commit closes the run.
            pending_activities: if self.workflow_is_finished() {
                Vec::new()
            } else {
                checkpoint.pending_activities
            },
            elapsed_since_anchor_at_send: Some(
                anchor
                    .delivered_at
                    .elapsed()
                    .max(progress.completed_offset)
                    .try_into()
                    .expect("progress offset fits protobuf duration"),
            ),
            sdk_metadata: progress.initiating_metadata.clone(),
            ..Default::default()
        };
        self.progress = Some(progress);
        if request.items.len() > 1024 || prost::Message::encoded_len(&request) > 4 << 20 {
            return self.progress_fallback(resp_chan, "Progress request exceeds server limit");
        }
        self.reply_to_complete(
            ActivationCompleteOutcome::ReportProgress(Box::new(request), activity_id),
            resp_chan,
        );
        None
    }

    fn progress_fallback(
        &mut self,
        resp_chan: Option<oneshot::Sender<ActivationCompleteResult>>,
        reason: &str,
    ) -> RunUpdateAct {
        if let Some(progress) = self.progress.as_ref() {
            let outcome = ActivationCompleteOutcome::ReportProgressFallback(
                super::TaskInfo {
                    task_token: progress.activity_task_token.clone(),
                    resource_id: format!("activity:{}", progress.activity_id),
                },
                progress.completed_result.clone(),
            );
            self.request_eviction(RequestEvictMsg {
                run_id: self.run_id().to_owned(),
                message: reason.to_owned(),
                reason: EvictionReason::Fatal,
                auto_reply_fail: None,
            });
            self.reply_to_complete(outcome, resp_chan);
        }
        None
    }

    /// Core has received from lang a sequence containing all commands generated
    /// by all workflow coroutines. Return a command sequence containing all
    /// non-terminal (i.e. non-workflow-terminating) commands, followed by the
    /// first terminal command if there are any. Also strip out and return query
    /// results (these don't affect machines and are handled separately
    /// downstream)
    ///
    /// The reordering is done in order that all non-terminal commands generated
    /// by workflow coroutines are given a chance for the server to honor them.
    /// For example, in order to deliver an update result to a client as the
    /// workflow completes.
    ///
    /// Behavior here has changed backwards-incompatibly, so a flag is set if
    /// the outcome differs from what the outcome would have been previously.
    /// See also CoreInternalFlags::MoveTerminalCommands docstring and
    /// https://github.com/temporalio/features/issues/481.
    fn preprocess_command_sequence(
        &mut self,
        commands: Vec<WFCommand>,
    ) -> (Vec<WFCommand>, Vec<QueryResult>) {
        if self.wfm.machines.replaying
            && !self
                .wfm
                .machines
                .try_use_flag(CoreInternalFlags::MoveTerminalCommands, false)
        {
            preprocess_command_sequence_old_behavior(commands)
        } else {
            preprocess_command_sequence(commands)
        }
    }

    /// Called after the higher-up machinery has fetched more pages of event history needed to apply
    /// the next workflow task. The history update and paginator used to perform the fetch are
    /// passed in, with the update being used to apply the task, and the paginator stored to be
    /// attached with another fetch request if needed.
    pub(super) fn fetched_page_completion(
        &mut self,
        update: HistoryUpdate,
        paginator: HistoryPaginator,
    ) -> RunUpdateAct {
        let res = self._fetched_page_completion(update, paginator);
        self.update_to_acts(res.map(Into::into))
    }
    fn _fetched_page_completion(
        &mut self,
        update: HistoryUpdate,
        paginator: HistoryPaginator,
    ) -> Result<Option<FulfillableActivationComplete>, RunUpdateErr> {
        self.paginator = Some(paginator);
        if let Some(d) = self.completion_waiting_on_page_fetch.take() {
            self._process_completion(d, Some(update))
        } else {
            dbg_panic!(
                "Shouldn't be possible to be applying a next-page-fetch update when \
                        doing anything other than completing an activation."
            );
            Err(RunUpdateErr::from(WFMachinesError::Fatal(
                "Tried to apply next-page-fetch update to a run that wasn't handling a completion"
                    .to_string(),
            )))
        }
    }

    /// Called whenever either core lang cannot complete a workflow activation. EX: Nondeterminism
    /// or user code threw/panicked. The `cause` and `reason` fields are determined inside core
    /// always. The `failure` field may come from lang. `resp_chan` will be used to unblock the
    /// completion call when everything we need to do to fulfill it has happened.
    pub(super) fn failed_completion(
        &mut self,
        cause: WorkflowTaskFailedCause,
        reason: EvictionReason,
        failure: workflow_completion::Failure,
        is_auto_fail: bool,
        resp_chan: Option<oneshot::Sender<ActivationCompleteResult>>,
    ) -> RunUpdateAct {
        if self.progress.is_some() {
            return self.progress_fallback(resp_chan, "Progress activation failed");
        }
        let (tt, attempt) = if let Some(t) = self.wft.as_ref() {
            (t.info.task_token.clone(), t.info.attempt)
        } else {
            dbg_panic!(
                "No workflow task for run id {} found when trying to fail activation",
                self.run_id()
            );
            self.reply_to_complete(ActivationCompleteOutcome::DoNothing, resp_chan);
            return None;
        };

        let message = format!("Workflow activation completion failed: {:?}", failure);
        // We don't want to fail queries that could otherwise be retried
        let is_no_report_query_fail = self.pending_work_is_legacy_query()
            && is_auto_fail
            && matches!(
                reason,
                EvictionReason::Unspecified | EvictionReason::PaginationOrHistoryFetch
            );

        let rur = if is_no_report_query_fail {
            None
        } else {
            // Blow up any cached data associated with the workflow
            self.request_eviction(RequestEvictMsg {
                run_id: self.run_id().to_string(),
                message,
                reason,
                auto_reply_fail: None,
            })
            .into_run_update_resp()
        };

        let kind = if !self.pending_work_is_legacy_query() {
            WftFailureKind::Task
        } else if is_no_report_query_fail {
            WftFailureKind::RetryableLegacyQuery
        } else {
            WftFailureKind::LegacyQuery
        };

        // Check if we should fail the workflow instead of the WFT because of user's preferences.
        // Only done on the first attempt: if that attempt's completion didn't reach the server,
        // later attempts fall through to the normal task failure path, which won't re-report.
        if kind == WftFailureKind::Task
            && attempt <= 1
            && matches!(cause, WorkflowTaskFailedCause::NonDeterministicError)
            && self.config.should_fail_workflow(
                &self.wfm.machines.workflow_type,
                &WorkflowErrorType::Nondeterminism,
            )
        {
            warn!(failure=?failure, "Failing workflow due to nondeterminism error");
            return self
                .successful_completion(
                    vec![WFCommand::new(WFCommandVariant::FailWorkflow(
                        FailWorkflowExecution {
                            failure: failure.failure,
                        },
                    ))],
                    vec![],
                    VersioningBehavior::Unspecified, // Doesn't matter since we're failing wf
                    resp_chan,
                    true,
                )
                .unwrap_or_else(|e| {
                    dbg_panic!("Got next page request when auto-failing workflow: {e:?}");
                    None
                });
        }

        self.reply_to_complete(
            ActivationCompleteOutcome::ReportWFTFail(Box::new(FailedActivationWFTReport::new(
                tt,
                self.wfm.machines.workflow_id.clone(),
                attempt,
                cause,
                failure,
                kind,
                &self.metrics,
            ))),
            resp_chan,
        );
        rur
    }

    /// Must be called after the processing of the activation completion and WFT reporting.
    ///
    /// It will delete the currently tracked workflow activation (if there is one) and `pred`
    /// evaluates to true. In the event the activation was an eviction, the bool part of the return
    /// tuple is true. The [BufferedTasks] part will contain any buffered tasks that may still exist
    /// and need to be instantiated into a new instance of the run, if a `wft_from_complete` was
    /// provided, it will supersede any real WFTs in the buffer as by definition those are now
    /// out-of-date.
    pub(super) fn finish_activation(
        &mut self,
        pred: impl FnOnce(&OutstandingActivation) -> bool,
    ) -> (bool, BufferedTasks) {
        let evict = if self.activation().map(pred).unwrap_or_default() {
            let act = self.activation.take();
            act.map(|a| matches!(a, OutstandingActivation::Eviction))
                .unwrap_or_default()
        } else {
            false
        };
        if evict {
            let unapplied = self.wfm.deferred_local_activity_seqs();
            if !unapplied.is_empty() {
                warn!(run_id=%self.run_id(), local_activity_seqs=?unapplied,
                      "Evicting run before applying these local activity results, so those local \
                       activities will execute again when the run is replayed");
            }
        }
        if evict && let Some(sink) = self.local_activity_request_sink.as_deref() {
            let immediate_resolutions = sink.sink_reqs(vec![LocalActRequest::InvalidateRun(
                self.wfm.machines.run_id.clone(),
            )]);
            if !immediate_resolutions.is_empty() {
                dbg_panic!("Invalidating local activities should not produce resolutions");
            }
        }
        let buffered = if evict {
            mem::take(&mut self.task_buffer)
        } else {
            Default::default()
        };
        (evict, buffered)
    }

    /// Called when local activities resolve
    pub(super) fn local_resolution(&mut self, res: LocalResolution) -> RunUpdateAct {
        let res = self._local_resolution(res);
        self.update_to_acts(res.map(Into::into))
    }

    fn task_with_deferred_commands(&self) -> Option<&OutstandingTask> {
        self.wft.as_ref().filter(|task| {
            self.config.defer_server_commands_during_speculation
                && !self.config.speculative_workflow_task_on_activity_completion
                && !task.info.speculative_execution_disabled
        })
    }

    fn update_checkpoint_deadline(&self) -> Option<Instant> {
        let task = self
            .task_with_deferred_commands()
            .filter(|task| task.info.supports_deferred_updates)?;
        task.start_time.checked_add(
            self.config
                .speculative_update_checkpoint_timeout
                .unwrap_or(Duration::from_secs(5)),
        )
    }

    fn deferred_commands(&self) -> speculation::DeferredCommands {
        speculation::DeferredCommands {
            cancellation_before: self
                .task_with_deferred_commands()
                .filter(|task| task.info.supports_deferred_cancellations)
                .map(|task| task.info.started_event_id),
            updates: self
                .update_checkpoint_deadline()
                .is_some_and(|deadline| Instant::now() < deadline),
        }
    }

    fn record_checkpoint_prefix(
        &mut self,
        task_started: SystemTime,
        deferred: speculation::DeferredCommands,
    ) -> Result<()> {
        // Keep command order so optimistic event IDs and replay still agree.
        loop {
            let Some((command, prefix)) = self.wfm.machines.next_checkpoint_command(deferred)
            else {
                return Ok(());
            };
            let deferred_cancellation = prefix.is_deferred_cancellation();
            let deferred_update = prefix.is_deferred_update();
            let (event_type, attributes) = prefix.event();
            self.ordered_journal.push(WorkflowTaskCommandOrEvent {
                value: Some(workflow_task_command_or_event::Value::Command(
                    command.clone(),
                )),
                elapsed_since_task_delivery: Some(
                    self.activation_offset
                        .try_into()
                        .expect("Workflow Task elapsed time fits protobuf duration"),
                ),
                deferred_cancellation,
                deferred_update,
                ..Default::default()
            });
            self.wfm.machines.apply_optimistic_event(HistoryEvent {
                event_id: self.wfm.machines.last_processed_event + 1,
                event_type: event_type as i32,
                event_time: Some((task_started + self.activation_offset).into()),
                attributes: Some(attributes),
                ..Default::default()
            })?;
            if deferred_update
                && let Some(deadline) = self.update_checkpoint_deadline()
                && let Some(task) = self.wft.as_mut()
                && task.update_checkpoint_timer.is_none()
            {
                let tx = self.local_tx.clone();
                let flush = CheckpointRequest {
                    run_id: self.wfm.machines.run_id.clone(),
                    task_token: task.info.task_token.clone(),
                };
                task.update_checkpoint_timer = Some(tokio_util::task::AbortOnDropHandle::new(
                    tokio::spawn(async move {
                        tokio::time::sleep_until(deadline.into()).await;
                        let _ = tx.send(LocalInput {
                            input: LocalInputs::CheckpointRequested(flush),
                            span: Span::current(),
                        });
                    }),
                ));
            }
        }
    }

    fn try_start_speculative_commands(&mut self) -> Result<bool> {
        let Some(started_info) = self.wfm.machines.get_started_info() else {
            return Ok(false);
        };
        let workflow_run_timeout = started_info.workflow_run_timeout;
        let (
            format,
            disabled,
            task_started,
            task_token,
            progress_anchor_token,
            start_time,
            budget,
            arm_checkpoint,
        ) = if let Some(task) = self.wft.as_ref() {
            let (Some(timeout), Some(task_started)) =
                (started_info.workflow_task_timeout, task.info.started_time)
            else {
                return Ok(false);
            };
            (
                task.info.workflow_history_format,
                task.info.speculative_execution_disabled
                    || (self.config.speculative_workflow_task_on_activity_completion
                        && task.lease_checkpoint_after.is_none()),
                task_started,
                task.info.task_token.clone(),
                None,
                task.start_time,
                task.lease_checkpoint_after
                    .unwrap_or_else(|| timeout.mul_f32(WFT_HEARTBEAT_TIMEOUT_FRACTION)),
                task.lease_checkpoint_after.is_none(),
            )
        } else if let (Some(progress), Some(anchor)) = (&self.progress, &self.progress_anchor) {
            (
                WorkflowHistoryFormat::EventDriven as i32,
                anchor.speculative_execution_disabled,
                anchor.event_time,
                progress.activity_task_token.clone(),
                Some(anchor.workflow_task_token.clone()),
                anchor.delivered_at,
                progress
                    .created_at
                    .saturating_duration_since(anchor.delivered_at)
                    .saturating_add(self.config.workflow_progress_local_window),
                false,
            )
        } else {
            return Ok(false);
        };
        if !speculation::speculative_start_allowed(
            format,
            disabled,
            self.wfm.machines.replaying,
            self.checkpoint_pending,
            self.wfm.machines.outstanding_local_activity_count(),
        ) {
            return Ok(false);
        }
        let deferred = self.deferred_commands();
        let Some(commands) = self.wfm.machines.speculative_start_commands(deferred) else {
            return Ok(false);
        };
        // Progress commits cannot journal the metadata and deferred commands skipped by
        // speculative_start_commands. Leave a mixed batch untouched for ordinary fallback.
        if commands.is_empty()
            || (progress_anchor_token.is_some()
                && commands.len() != self.wfm.machines.pending_commands().count())
        {
            return Ok(false);
        }
        let elapsed = start_time.elapsed();
        let Some(budget) = speculation::speculative_activity_budget(budget, elapsed) else {
            return Ok(false);
        };
        if commands.iter().any(|(start, _)| match start {
            SpeculativeStart::Activity(attrs) => {
                !speculation::speculative_activity_command_allowed(
                    &attrs.task_queue,
                    &self.config.task_queue,
                    attrs.do_not_eagerly_execute,
                )
            }
            SpeculativeStart::Timer(duration) => {
                *duration > speculation::speculative_timer_remaining(budget, elapsed)
            }
        }) {
            return Ok(false);
        }
        // Reserve every necessary slot before recording any starts. If any command cannot
        // run speculatively, leave the whole batch for the Server in its original order.
        let handle = self.activity_tasks_handle.clone();
        let Some(permits) = commands
            .iter()
            .filter(|(start, _)| matches!(start, SpeculativeStart::Activity(_)))
            .map(|_| handle.as_ref()?.reserve_slot())
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(false);
        };
        let mut permits = permits.into_iter();
        let run_id = self.run_id().to_owned();
        let workflow_id = self.wfm.machines.workflow_id.clone();
        let workflow_type = self.wfm.machines.workflow_type.clone();
        if arm_checkpoint && self.ordered_journal.is_empty() {
            let tx = self.local_tx.clone();
            let flush = CheckpointRequest {
                run_id: run_id.clone(),
                task_token: task_token.clone(),
            };
            tokio::spawn(async move {
                tokio::time::sleep_until((start_time + budget).into()).await;
                let _ = tx.send(LocalInput {
                    input: LocalInputs::CheckpointRequested(flush),
                    span: Span::current(),
                });
            });
        }
        for (start, command) in commands {
            if progress_anchor_token.is_none() {
                self.record_checkpoint_prefix(task_started, deferred)?;
            }
            let attrs = match start {
                SpeculativeStart::Timer(duration) => {
                    self.start_speculative_timer(
                        task_started,
                        duration,
                        command,
                        &run_id,
                        &task_token,
                    )?;
                    continue;
                }
                SpeculativeStart::Activity(attrs) => attrs,
            };
            let Some(command::Attributes::ScheduleActivityTaskCommandAttributes(api_attrs)) =
                command.attributes.as_ref()
            else {
                return Err(WFMachinesError::Fatal(
                    "speculative activity has no schedule attributes".into(),
                ));
            };
            let position = self.ordered_journal.len() as i64 + 1;
            let scheduled_id = self.wfm.machines.last_processed_event + 1;
            let event_time: Timestamp = (task_started + self.activation_offset).into();
            self.ordered_journal.push(WorkflowTaskCommandOrEvent {
                cancel_activity_scheduled_command_position: 0,
                deferred_cancellation: false,
                deferred_update: false,
                value: Some(workflow_task_command_or_event::Value::Command(
                    command.clone(),
                )),
                elapsed_since_task_delivery: Some(
                    self.activation_offset
                        .try_into()
                        .expect("Workflow Task elapsed time fits protobuf duration"),
                ),
                sdk_metadata: None,
            });
            self.wfm.machines.apply_optimistic_event(HistoryEvent {
                event_id: scheduled_id,
                event_type: EventType::ActivityTaskScheduled as i32,
                event_time: Some(event_time),
                attributes: Some(
                    history_event::Attributes::ActivityTaskScheduledEventAttributes(
                        ActivityTaskScheduledEventAttributes {
                            activity_id: api_attrs.activity_id.clone(),
                            activity_type: api_attrs.activity_type.clone(),
                            task_queue: api_attrs.task_queue.clone(),
                            header: api_attrs.header.clone(),
                            input: api_attrs.input.clone(),
                            schedule_to_close_timeout: api_attrs.schedule_to_close_timeout,
                            schedule_to_start_timeout: api_attrs.schedule_to_start_timeout,
                            start_to_close_timeout: api_attrs.start_to_close_timeout,
                            heartbeat_timeout: api_attrs.heartbeat_timeout,
                            retry_policy: api_attrs.retry_policy.clone(),
                            priority: api_attrs.priority.clone(),
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            })?;
            let mut token_bytes = run_id.as_bytes().to_vec();
            token_bytes.extend(task_token.clone().into_inner());
            token_bytes.extend(position.to_le_bytes());
            let local_token = TaskToken::new_speculative_activity_token(token_bytes);
            let (token_binding, _) = tokio::sync::watch::channel(None);
            let now: Timestamp = SystemTime::now().into();
            let poll_response = PollActivityTaskQueueResponse {
                task_token: local_token.clone().into_inner(),
                workflow_namespace: self.config.namespace.clone(),
                workflow_type: Some(WorkflowType {
                    name: workflow_type.clone(),
                }),
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: workflow_id.clone(),
                    run_id: run_id.clone(),
                }),
                activity_type: Some(ActivityType {
                    name: attrs.activity_type,
                }),
                activity_id: attrs.activity_id.clone(),
                header: api_attrs.header.clone(),
                input: api_attrs.input.clone(),
                scheduled_time: Some(now),
                current_attempt_scheduled_time: Some(now),
                started_time: Some(now),
                attempt: 1,
                schedule_to_close_timeout: api_attrs.schedule_to_close_timeout,
                start_to_close_timeout: api_attrs.start_to_close_timeout,
                heartbeat_timeout: api_attrs.heartbeat_timeout,
                retry_policy: api_attrs.retry_policy.clone(),
                priority: api_attrs.priority.clone(),
                ..Default::default()
            };
            self.speculative_activities.lock().insert(
                local_token,
                super::SpeculativeActivityRoute {
                    run_id: run_id.clone(),
                    activity_id: attrs.activity_id,
                    workflow_task_token: task_token.clone(),
                    progress_anchor_token: progress_anchor_token.clone(),
                    scheduled_command_position: position,
                    optimistic_scheduled_event_id: scheduled_id,
                    cancel_request: None,
                    push_cancel_requested: false,
                    scheduled_offset: self.activation_offset,
                    started_offset: start_time.elapsed(),
                    workflow_task_started: start_time,
                    workflow_task_budget: budget,
                    retry_deadline_offset: speculation::activity_retry_deadline(
                        self.activation_offset,
                        api_attrs
                            .schedule_to_close_timeout
                            .and_then(|timeout| timeout.try_into().ok()),
                        workflow_run_timeout,
                    ),
                    task: poll_response.clone(),
                    attempt: 1,
                    last_failure: None,
                    last_attempt_complete_offset: None,
                    next_attempt_schedule_offset: None,
                    phase: super::SpeculativeActivityPhase::Running,
                    retry_timer: None,
                    token_binding,
                    last_heartbeat: None,
                    last_heartbeat_at: None,
                },
            );
            handle
                .as_ref()
                .expect("Activity slot reserved")
                .add_tasks([TrackedPermittedTqResp {
                    permit: permits.next().expect("Activity slot reserved"),
                    resp: poll_response,
                }]);
        }
        if progress_anchor_token.is_none() {
            self.record_checkpoint_prefix(task_started, deferred)?;
        }
        Ok(true)
    }

    fn start_speculative_timer(
        &mut self,
        task_started: SystemTime,
        duration: Duration,
        command: ProtoCommand,
        run_id: &str,
        task_token: &TaskToken,
    ) -> Result<()> {
        let Some(command::Attributes::StartTimerCommandAttributes(attrs)) =
            command.attributes.as_ref()
        else {
            return Err(WFMachinesError::Fatal(
                "speculative timer command has no start attributes".into(),
            ));
        };
        let timer_id = attrs.timer_id.clone();
        let command_position = self.ordered_journal.len() as i64 + 1;
        let started_event_id = self.wfm.machines.last_processed_event + 1;
        let event_time: Timestamp = (task_started + self.activation_offset).into();
        self.ordered_journal.push(WorkflowTaskCommandOrEvent {
            cancel_activity_scheduled_command_position: 0,
            deferred_cancellation: false,
            deferred_update: false,
            sdk_metadata: None,
            value: Some(workflow_task_command_or_event::Value::Command(
                command.clone(),
            )),
            elapsed_since_task_delivery: Some(
                self.activation_offset
                    .try_into()
                    .expect("Workflow Task elapsed time fits protobuf duration"),
            ),
        });
        self.wfm.machines.apply_optimistic_event(HistoryEvent {
            event_id: started_event_id,
            event_type: EventType::TimerStarted as i32,
            event_time: Some(event_time),
            attributes: Some(history_event::Attributes::TimerStartedEventAttributes(
                TimerStartedEventAttributes {
                    timer_id: timer_id.clone(),
                    start_to_fire_timeout: attrs.start_to_fire_timeout,
                    ..Default::default()
                },
            )),
            ..Default::default()
        })?;
        let tx = self.local_tx.clone();
        let fired = SpeculativeTimerFiredMsg {
            run_id: run_id.to_owned(),
            task_token: task_token.clone(),
            timer_id,
            started_event_id,
            command_position,
        };
        let timer = tokio::spawn(async move {
            tokio::time::sleep(duration).await;
            let _ = tx.send(LocalInput {
                input: LocalInputs::SpeculativeTimerFired(fired),
                span: Span::current(),
            });
        });
        self.speculative_timers.insert(
            command_position,
            tokio_util::task::AbortOnDropHandle::new(timer),
        );
        Ok(())
    }

    pub(super) fn speculative_timer_fired(
        &mut self,
        fired: SpeculativeTimerFiredMsg,
    ) -> RunUpdateAct {
        if self.speculative_work_origin(&fired.task_token).is_none()
            || !self
                .speculative_timers
                .contains_key(&fired.command_position)
        {
            return None;
        }
        self.deferred_speculative_results
            .push_back(SpeculativeResult::Timer(fired));
        self.check_more_activations()
    }

    fn speculative_work_origin(&self, token: &TaskToken) -> Option<(SystemTime, Instant)> {
        if let Some(task) = self
            .wft
            .as_ref()
            .filter(|task| &task.info.task_token == token)
        {
            return Some((task.info.started_time?, task.start_time));
        }
        let anchor = self.progress_anchor.as_ref()?;
        self.progress
            .as_ref()
            .filter(|progress| &progress.activity_task_token == token)?;
        Some((anchor.event_time, anchor.delivered_at))
    }

    fn apply_speculative_timer_fire(&mut self, fired: SpeculativeTimerFiredMsg) -> Result<()> {
        let Some((task_started, start_time)) = self.speculative_work_origin(&fired.task_token)
        else {
            return Ok(());
        };
        if self
            .speculative_timers
            .remove(&fired.command_position)
            .is_none()
        {
            return Ok(());
        }
        let offset = start_time.elapsed();
        let request_position = self.ordered_journal.len() as i64 + 1;
        let event_time: Timestamp = (task_started + offset).into();
        let attrs = TimerFiredEventAttributes {
            timer_id: fired.timer_id,
            started_event_id: fired.command_position,
        };
        self.ordered_journal.push(WorkflowTaskCommandOrEvent {
            cancel_activity_scheduled_command_position: 0,
            deferred_cancellation: false,
            deferred_update: false,
            sdk_metadata: None,
            value: Some(workflow_task_command_or_event::Value::Event(HistoryEvent {
                event_id: request_position,
                event_type: EventType::TimerFired as i32,
                attributes: Some(history_event::Attributes::TimerFiredEventAttributes(
                    attrs.clone(),
                )),
                ..Default::default()
            })),
            elapsed_since_task_delivery: Some(
                offset
                    .try_into()
                    .expect("Workflow Task elapsed time fits protobuf duration"),
            ),
        });
        self.wfm.machines.apply_optimistic_event(HistoryEvent {
            event_id: self.wfm.machines.last_processed_event + 1,
            event_type: EventType::TimerFired as i32,
            event_time: Some(event_time),
            attributes: Some(history_event::Attributes::TimerFiredEventAttributes(
                TimerFiredEventAttributes {
                    started_event_id: fired.started_event_id,
                    ..attrs
                },
            )),
            ..Default::default()
        })?;
        self.activation_offset = offset;
        Ok(())
    }

    fn cancel_speculative_activities(&mut self) -> Result<()> {
        let Some(task) = self.wft.as_ref() else {
            return Ok(());
        };
        let Some(task_started) = task.info.started_time else {
            return Ok(());
        };
        let task_token = task.info.task_token.clone();
        let cancel_targets: HashSet<_> = self
            .wfm
            .machines
            .pending_commands()
            .filter_map(|cmd| match &cmd.attributes {
                Some(command::Attributes::RequestCancelActivityTaskCommandAttributes(attrs)) => {
                    Some(attrs.scheduled_event_id)
                }
                _ => None,
            })
            .collect();
        if !cancel_targets.is_empty() {
            // Leave idle cancellations to History. Removing the route under the same lock
            // the retry uses to start aborts the retry and keeps it out of the handoff.
            self.speculative_activities.lock().retain(|_, route| {
                route.workflow_task_token != task_token
                    || !matches!(
                        route.phase,
                        SpeculativeActivityPhase::RetryDelay | SpeculativeActivityPhase::IdleRetry
                    )
                    || !cancel_targets.contains(&route.optimistic_scheduled_event_id)
            });
        }
        loop {
            self.record_checkpoint_prefix(task_started, self.deferred_commands())?;
            let Some(mut command) = self.wfm.machines.pending_commands().next().cloned() else {
                break;
            };
            let Some(command::Attributes::RequestCancelActivityTaskCommandAttributes(attrs)) =
                command.attributes.as_mut()
            else {
                break;
            };
            let scheduled_event_id = attrs.scheduled_event_id;
            let request_id = self.wfm.machines.last_processed_event + 1;
            let request_position = self.ordered_journal.len() as i64 + 1;
            let mut routes = self.speculative_activities.lock();
            let Some((token, route)) = routes.iter_mut().find(|(_, route)| {
                route.workflow_task_token == task_token
                    && route.optimistic_scheduled_event_id == scheduled_event_id
                    && matches!(
                        route.phase,
                        super::SpeculativeActivityPhase::Running
                            | super::SpeculativeActivityPhase::Flushing
                    )
            }) else {
                break;
            };
            route.cancel_request = Some((request_position, request_id));
            let scheduled_position = route.scheduled_command_position;
            let token = token.clone();
            drop(routes);
            attrs.scheduled_event_id = 0;
            self.ordered_journal.push(WorkflowTaskCommandOrEvent {
                value: Some(workflow_task_command_or_event::Value::Command(command)),
                elapsed_since_task_delivery: Some(
                    self.activation_offset
                        .try_into()
                        .expect("Workflow Task elapsed time fits protobuf duration"),
                ),
                cancel_activity_scheduled_command_position: scheduled_position,
                deferred_cancellation: false,
                deferred_update: false,
                sdk_metadata: None,
            });
            self.wfm.machines.apply_optimistic_event(HistoryEvent {
                event_id: request_id,
                event_type: EventType::ActivityTaskCancelRequested as i32,
                event_time: Some((task_started + self.activation_offset).into()),
                attributes: Some(
                    history_event::Attributes::ActivityTaskCancelRequestedEventAttributes(
                        ActivityTaskCancelRequestedEventAttributes {
                            scheduled_event_id,
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            })?;
            if let Some(handle) = self.activity_tasks_handle.as_ref() {
                handle.cancel_speculative_activity(token, false);
            }
        }
        Ok(())
    }

    fn retry_speculative_activity(
        &mut self,
        completed: &super::SpeculativeActivityCompletedMsg,
        failure: &temporalio_common::protos::coresdk::activity_result::Failure,
    ) -> RetryState {
        let mut routes = self.speculative_activities.lock();
        let Some(route) = routes.get_mut(&completed.local_task_token) else {
            return RetryState::InternalServerError;
        };
        if route.cancel_request.is_some() {
            return RetryState::CancelRequested;
        }
        let mut policy = route.task.retry_policy.clone().unwrap_or_default();
        policy.initial_interval = policy
            .initial_interval
            .filter(|d| d.seconds != 0 || d.nanos != 0);
        policy.maximum_interval = policy
            .maximum_interval
            .filter(|d| d.seconds != 0 || d.nanos != 0);
        let policy = ValidatedRetryPolicy::from_proto_with_defaults(policy);
        // Results can wait behind a Workflow activation. Base backoff on when Core processes
        // the failure, as History does, so a deferred result cannot schedule an expired retry.
        let retry_decision_offset = route.workflow_task_started.elapsed();
        let delay = match policy.speculative_retry_delay(
            NonZero::new(route.attempt.try_into().unwrap_or(1)).expect("attempt is positive"),
            failure.failure.as_ref(),
            retry_decision_offset,
            route.retry_deadline_offset,
        ) {
            Ok(delay) => delay,
            Err(state) => return state,
        };
        let plan = speculation::speculative_retry_plan(
            delay,
            retry_decision_offset,
            route.workflow_task_budget,
            self.checkpoint_pending,
            self.activity_tasks_handle.is_some(),
        );
        route.attempt += 1;
        route.last_failure = failure.failure.clone();
        route.last_attempt_complete_offset = Some(completed.completed_offset);
        route.next_attempt_schedule_offset = Some(plan.next_offset);
        let continue_speculatively = plan.continue_speculatively;
        route.phase = if continue_speculatively {
            super::SpeculativeActivityPhase::RetryDelay
        } else {
            super::SpeculativeActivityPhase::IdleRetry
        };
        let run_id = route.run_id.clone();
        let workflow_task_token = route.workflow_task_token.clone();
        if continue_speculatively {
            let routes = self.speculative_activities.clone();
            let handle = self.activity_tasks_handle.clone().expect("checked above");
            let tx = self.local_tx.clone();
            let local_token = completed.local_task_token.clone();
            let workflow_task_started = route.workflow_task_started;
            let retry = tokio::spawn(async move {
                tokio::time::sleep(
                    plan.next_offset
                        .saturating_sub(workflow_task_started.elapsed()),
                )
                .await;
                let Some(permit) = handle.reserve_slot() else {
                    if let Some(route) = routes.lock().get_mut(&local_token)
                        && matches!(route.phase, super::SpeculativeActivityPhase::RetryDelay)
                    {
                        route.phase = super::SpeculativeActivityPhase::IdleRetry;
                    }
                    let _ = tx.send(LocalInput {
                        input: LocalInputs::CheckpointRequested(CheckpointRequest {
                            run_id,
                            task_token: workflow_task_token,
                        }),
                        span: Span::current(),
                    });
                    return;
                };
                let task = {
                    let mut routes = routes.lock();
                    let Some(route) = routes.get_mut(&local_token) else {
                        return;
                    };
                    if !matches!(route.phase, super::SpeculativeActivityPhase::RetryDelay) {
                        return;
                    }
                    route.started_offset = route.workflow_task_started.elapsed();
                    route.next_attempt_schedule_offset = None;
                    route.task.attempt = route.attempt;
                    let now: Timestamp = SystemTime::now().into();
                    route.task.started_time = Some(now);
                    route.task.current_attempt_scheduled_time = Some(now);
                    route.phase = super::SpeculativeActivityPhase::Running;
                    route.task.clone()
                };
                handle.add_tasks([TrackedPermittedTqResp { permit, resp: task }]);
            });
            route.retry_timer = Some(tokio_util::task::AbortOnDropHandle::new(retry));
        } else {
            let _ = self.local_tx.send(LocalInput {
                input: LocalInputs::CheckpointRequested(CheckpointRequest {
                    run_id,
                    task_token: workflow_task_token,
                }),
                span: Span::current(),
            });
        }
        RetryState::InProgress
    }

    pub(super) fn speculative_activity_completed(
        &mut self,
        completed: super::SpeculativeActivityCompletedMsg,
    ) -> RunUpdateAct {
        if self
            .speculative_work_origin(&completed.workflow_task_token)
            .is_none()
            || !self.activity_result_can_be_applied(&completed)
        {
            return None;
        }
        self.deferred_speculative_results
            .push_back(SpeculativeResult::Activity(Box::new(completed)));
        self.check_more_activations()
    }

    fn activity_result_can_be_applied(
        &self,
        completed: &super::SpeculativeActivityCompletedMsg,
    ) -> bool {
        self.speculative_activities
            .lock()
            .get(&completed.local_task_token)
            .is_some_and(|route| {
                route.attempt == completed.attempt
                    && matches!(route.phase, super::SpeculativeActivityPhase::Running)
            })
    }

    fn apply_speculative_activity_completion(
        &mut self,
        completed: super::SpeculativeActivityCompletedMsg,
    ) -> Result<()> {
        let Some((task_started, _)) = self.speculative_work_origin(&completed.workflow_task_token)
        else {
            return Ok(());
        };
        if !self.activity_result_can_be_applied(&completed) {
            return Ok(());
        }
        let retry_state = if let aer::Status::Failed(failure) = &completed.status {
            let state = self.retry_speculative_activity(&completed, failure);
            if state == RetryState::InProgress {
                let _ = completed.applied.send(());
                return Ok(());
            }
            state
        } else {
            RetryState::Unspecified
        };
        if self.progress.is_some() && !matches!(&completed.status, aer::Status::Completed(_)) {
            // Progress commits only advance workflow time for successful results.
            // Freeze the route before dropping the result so it is sent with the adopted token.
            self.deferred_speculative_results
                .push_front(SpeculativeResult::Activity(Box::new(completed)));
            self.begin_checkpoint();
            return Ok(());
        }
        // Starts are journaled at completion, so their observed offsets may predate
        // results already in the journal (including the winner of an activity race).
        let started_offset = completed.started_offset.max(self.activation_offset);
        let completed_offset = completed.completed_offset.max(started_offset);
        let started_position = self.ordered_journal.len() as i64 + 1;
        let started_id = self.wfm.machines.last_processed_event + 1;
        self.ordered_journal.push(WorkflowTaskCommandOrEvent {
            cancel_activity_scheduled_command_position: 0,
            deferred_cancellation: false,
            deferred_update: false,
            sdk_metadata: None,
            value: Some(workflow_task_command_or_event::Value::Event(HistoryEvent {
                event_id: started_position,
                event_type: EventType::ActivityTaskStarted as i32,
                attributes: Some(
                    history_event::Attributes::ActivityTaskStartedEventAttributes(
                        ActivityTaskStartedEventAttributes {
                            scheduled_event_id: completed.scheduled_command_position,
                            attempt: completed.attempt,
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            })),
            elapsed_since_task_delivery: Some(
                started_offset
                    .try_into()
                    .expect("Workflow Task elapsed time fits protobuf duration"),
            ),
        });
        self.wfm.machines.apply_optimistic_event(HistoryEvent {
            event_id: started_id,
            event_type: EventType::ActivityTaskStarted as i32,
            event_time: Some((task_started + started_offset).into()),
            attributes: Some(
                history_event::Attributes::ActivityTaskStartedEventAttributes(
                    ActivityTaskStartedEventAttributes {
                        scheduled_event_id: completed.optimistic_scheduled_event_id,
                        attempt: completed.attempt,
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        })?;
        let completed_position = self.ordered_journal.len() as i64 + 1;
        let (event_type, journal_attributes, optimistic_attributes) = match completed.status {
            aer::Status::Completed(success) => {
                let result = success.result.map(Into::into);
                (
                    EventType::ActivityTaskCompleted,
                    history_event::Attributes::ActivityTaskCompletedEventAttributes(
                        ActivityTaskCompletedEventAttributes {
                            scheduled_event_id: completed.scheduled_command_position,
                            started_event_id: started_position,
                            result: result.clone(),
                            ..Default::default()
                        },
                    ),
                    history_event::Attributes::ActivityTaskCompletedEventAttributes(
                        ActivityTaskCompletedEventAttributes {
                            scheduled_event_id: completed.optimistic_scheduled_event_id,
                            started_event_id: started_id,
                            result,
                            ..Default::default()
                        },
                    ),
                )
            }
            aer::Status::Failed(failure) => (
                EventType::ActivityTaskFailed,
                history_event::Attributes::ActivityTaskFailedEventAttributes(
                    ActivityTaskFailedEventAttributes {
                        scheduled_event_id: completed.scheduled_command_position,
                        started_event_id: started_position,
                        failure: failure.failure.clone(),
                        retry_state: retry_state as i32,
                        ..Default::default()
                    },
                ),
                history_event::Attributes::ActivityTaskFailedEventAttributes(
                    ActivityTaskFailedEventAttributes {
                        scheduled_event_id: completed.optimistic_scheduled_event_id,
                        started_event_id: started_id,
                        failure: failure.failure,
                        retry_state: retry_state as i32,
                        ..Default::default()
                    },
                ),
            ),
            aer::Status::Cancelled(cancelled) => {
                let (request_position, request_id) = self
                    .speculative_activities
                    .lock()
                    .get(&completed.local_task_token)
                    .and_then(|route| route.cancel_request)
                    .ok_or_else(|| {
                        WFMachinesError::Fatal("Speculative activity has no cancel request".into())
                    })?;
                let details = cancelled
                    .failure
                    .and_then(|failure| match failure.failure_info {
                        Some(FailureInfo::CanceledFailureInfo(info)) => info.details,
                        _ => None,
                    });
                (
                    EventType::ActivityTaskCanceled,
                    history_event::Attributes::ActivityTaskCanceledEventAttributes(
                        ActivityTaskCanceledEventAttributes {
                            scheduled_event_id: completed.scheduled_command_position,
                            started_event_id: started_position,
                            latest_cancel_requested_event_id: request_position,
                            details: details.clone(),
                            ..Default::default()
                        },
                    ),
                    history_event::Attributes::ActivityTaskCanceledEventAttributes(
                        ActivityTaskCanceledEventAttributes {
                            scheduled_event_id: completed.optimistic_scheduled_event_id,
                            started_event_id: started_id,
                            latest_cancel_requested_event_id: request_id,
                            details,
                            ..Default::default()
                        },
                    ),
                )
            }
            _ => {
                return Err(WFMachinesError::Fatal(
                    "unsupported speculative activity completion".into(),
                ));
            }
        };
        self.ordered_journal.push(WorkflowTaskCommandOrEvent {
            cancel_activity_scheduled_command_position: 0,
            value: Some(workflow_task_command_or_event::Value::Event(HistoryEvent {
                event_id: completed_position,
                event_type: event_type as i32,
                attributes: Some(journal_attributes),
                ..Default::default()
            })),
            elapsed_since_task_delivery: Some(
                completed_offset
                    .try_into()
                    .expect("Workflow Task elapsed time fits protobuf duration"),
            ),
            deferred_cancellation: false,
            deferred_update: false,
            sdk_metadata: None,
        });
        self.wfm.machines.apply_optimistic_event(HistoryEvent {
            event_id: self.wfm.machines.last_processed_event + 1,
            event_type: event_type as i32,
            event_time: Some((task_started + completed_offset).into()),
            attributes: Some(optimistic_attributes),
            ..Default::default()
        })?;
        self.activation_offset = completed_offset;
        self.speculative_activities
            .lock()
            .remove(&completed.local_task_token);
        let _ = completed.applied.send(());
        Ok(())
    }

    fn workflow_task_lease_event_limit_reached(&self) -> bool {
        self.wft
            .as_ref()
            .is_some_and(|task| task.info.workflow_task_lease_enabled)
            && self
                .config
                .max_workflow_task_lease_events
                .is_some_and(|limit| self.ordered_journal.len() >= limit)
    }

    pub(super) fn request_checkpoint(&mut self, flush: CheckpointRequest) -> RunUpdateAct {
        if self.progress.is_some() {
            return self.progress_deadline(flush.task_token);
        }
        if self
            .wft
            .as_ref()
            .is_none_or(|task| task.info.task_token != flush.task_token)
            || (self.ordered_journal.is_empty()
                && !self
                    .wft
                    .as_ref()
                    .is_some_and(|task| task.info.workflow_task_lease_enabled))
        {
            return None;
        }
        self.begin_checkpoint();
        self.check_more_activations()
    }

    fn begin_checkpoint(&mut self) {
        self.checkpoint_pending = true;
        if let Some(waiting) = self.waiting_on_la.as_mut() {
            waiting.hb_timeout_handle.abort();
            waiting.heartbeat_timeout_pending = true;
        }
    }

    pub(super) fn task_notification(&mut self, reason: TaskNotificationReason) -> RunUpdateAct {
        let task = self.wft.as_ref()?;
        match reason {
            TaskNotificationReason::ExternalWorkPending => {
                self.request_checkpoint(CheckpointRequest {
                    run_id: self.run_id().to_owned(),
                    task_token: task.info.task_token.clone(),
                })
            }
            TaskNotificationReason::TaskInvalidated => {
                self.am_broken = true;
                self.wft.take();
                self.ordered_journal.clear();
                self.speculative_timers.clear();
                self.deferred_speculative_results.clear();
                self.speculative_activities.lock().retain(|token, route| {
                    let keep = route.run_id != self.wfm.machines.run_id
                        || matches!(route.phase, super::SpeculativeActivityPhase::Bound(_));
                    if !keep && let Some(handle) = self.activity_tasks_handle.as_ref() {
                        handle.cancel_speculative_activity(token.clone(), true);
                    }
                    keep
                });
                self.request_eviction(RequestEvictMsg {
                    run_id: self.run_id().to_owned(),
                    message: "Server invalidated the leased Workflow Task".to_owned(),
                    reason: EvictionReason::TaskNotFound,
                    auto_reply_fail: None,
                })
                .into_run_update_resp()
            }
            TaskNotificationReason::Unspecified => None,
        }
    }

    fn process_completion(&mut self, completion: RunActivationCompletion) -> RunUpdateAct {
        let res = self._process_completion(completion, None);
        self.update_to_acts(res.map(Into::into))
    }

    fn _process_completion(
        &mut self,
        completion: RunActivationCompletion,
        update_from_new_page: Option<HistoryUpdate>,
    ) -> Result<Option<FulfillableActivationComplete>, RunUpdateErr> {
        let completing_heartbeat_autocomplete =
            matches!(self.activation, Some(OutstandingActivation::Autocomplete))
                && self.waiting_on_la.is_some();
        let completing_la_heartbeat = completing_heartbeat_autocomplete
            || self
                .waiting_on_la
                .as_ref()
                .is_some_and(|waiting| waiting.heartbeat_timeout_pending);
        let data = CompletionDataForWFT {
            task_token: completion.task_token,
            query_responses: completion.query_responses,
            has_pending_query: completion.has_pending_query,
            activation_was_eviction: completion.activation_was_eviction,
            is_forced_failure: completion.is_forced_failure,
            versioning_behavior: completion.versioning_behavior,
        };

        self.wfm.machines.add_lang_used_flags(completion.used_flags);

        // Eviction must not advance the machines, but completed normal activations may have
        // buffered output while waiting on other LAs. Preserve that output before removing the run.
        if completion.activation_was_eviction {
            return Ok(Some(self.prepare_complete_resp(
                completion.resp_chan,
                data,
                false,
            )));
        }

        let mut speculation_started = false;
        let outcome = (|| {
            // Send commands from lang into the machines then check if the workflow run needs
            // another activation and mark it if so
            self.wfm.push_commands_and_iterate(completion.commands)?;
            if let Some(update) = update_from_new_page {
                self.wfm.feed_history_from_new_page(update)?;
            }
            // Don't bother applying the next task if we're evicting at the end of this activation
            // or are otherwise broken. After a forced failure, lang sent none of the commands the
            // next task's history records, so applying it would fail the workflow again.
            if !completion.activation_was_eviction
                && !self.am_broken
                && !completion.is_forced_failure
            {
                self.wfm.apply_next_task_if_ready()?;
            }
            let mut new_local_acts = self.wfm.drain_queued_local_activities();
            self.stamp_dispatching_task(&mut new_local_acts);
            self.sink_la_requests(new_local_acts)?;
            if !self.wfm.machines.replaying && !self.ordered_journal.is_empty() {
                self.cancel_speculative_activities()?;
            }
            speculation_started = self.try_start_speculative_commands()?;

            if self.wfm.machines.outstanding_local_activity_count() == 0 {
                Ok(None)
            } else {
                let wft_timeout: Duration = self
                    .wfm
                    .machines
                    .get_started_info()
                    .and_then(|attrs| attrs.workflow_task_timeout)
                    .ok_or_else(|| {
                        WFMachinesError::Fatal(
                            "Workflow's start attribs were missing a well formed task timeout"
                                .to_string(),
                        )
                    })?;
                Ok(Some((completion.start_time, wft_timeout)))
            }
        })();

        match outcome {
            Ok(None) => {
                if let Some(waiting) = self.waiting_on_la.take() {
                    waiting.hb_timeout_handle.abort();
                }
                let waiting_on_speculation = !self.checkpoint_pending
                    && self.wfm.machines.get_commands().next().is_none()
                    && self.wft.as_ref().is_some_and(|task| {
                        !self.speculative_timers.is_empty()
                            || self.speculative_activities.lock().values().any(|route| {
                                route.workflow_task_token == task.info.task_token
                                    && matches!(
                                        route.phase,
                                        super::SpeculativeActivityPhase::Running
                                            | super::SpeculativeActivityPhase::RetryDelay
                                    )
                            })
                    });
                if self.workflow_task_lease_event_limit_reached() {
                    self.begin_checkpoint();
                }
                let wait =
                    !self.checkpoint_pending && (speculation_started || waiting_on_speculation);
                if wait {
                    return Ok(Some(FulfillableActivationComplete {
                        result: ActivationCompleteResult {
                            outcome: ActivationCompleteOutcome::DoNothing,
                            replaying: self.wfm.machines.replaying,
                            task_token: self.wft.as_ref().map(|task| task.info.task_token.clone()),
                        },
                        resp_chan: completion.resp_chan,
                    }));
                }
                Ok(Some(self.prepare_complete_resp(
                    completion.resp_chan,
                    data,
                    completing_heartbeat_autocomplete,
                )))
            }
            Ok(Some((start_t, wft_timeout))) => {
                if let Some(wola) = self.waiting_on_la.as_mut() {
                    wola.hb_timeout_handle.abort();
                }
                if completing_la_heartbeat || !data.query_responses.is_empty() {
                    // Reporting a query while an LA is still running must request another WFT;
                    // otherwise the LA could resolve without a task on which to deliver its job.
                    let hb_timeout_handle = sink_heartbeat_timeout_start(
                        self.run_id().to_string(),
                        self.local_activity_request_sink.as_deref(),
                        start_t,
                        wft_timeout,
                    );
                    hb_timeout_handle.abort();
                    self.waiting_on_la = Some(WaitingOnLAs {
                        wft_timeout,
                        hb_timeout_handle,
                        // Keep this set until the replacement WFT arrives. If pending workflow
                        // jobs prevent this completion from being reported, the heartbeat still
                        // needs to be honored after those jobs are processed.
                        heartbeat_timeout_pending: completing_la_heartbeat,
                    });
                    Ok(Some(self.prepare_complete_resp(
                        completion.resp_chan,
                        data,
                        true,
                    )))
                } else {
                    self.waiting_on_la = Some(WaitingOnLAs {
                        wft_timeout,
                        hb_timeout_handle: sink_heartbeat_timeout_start(
                            self.run_id().to_string(),
                            self.local_activity_request_sink.as_deref().filter(|_| {
                                !self
                                    .wft
                                    .as_ref()
                                    .is_some_and(|task| task.lease_checkpoint_after.is_some())
                            }),
                            start_t,
                            wft_timeout,
                        ),
                        heartbeat_timeout_pending: false,
                    });
                    Ok(Some(FulfillableActivationComplete {
                        result: ActivationCompleteResult {
                            outcome: ActivationCompleteOutcome::DoNothing,
                            replaying: self.wfm.machines.replaying,
                            task_token: self.wft.as_ref().map(|t| t.info.task_token.clone()),
                        },
                        resp_chan: completion.resp_chan,
                    }))
                }
            }
            Err(e) => Err(RunUpdateErr {
                source: e,
                complete_resp_chan: completion.resp_chan,
            }),
        }
    }

    fn _local_resolution(
        &mut self,
        res: LocalResolution,
    ) -> Result<Option<ActivationOrAuto>, RunUpdateErr> {
        // When the eviction is the only work left, its activation would already be outstanding
        // were it not withheld for undelivered local activity cancels, and a result arriving then
        // would be thrown away with the run. Applying it instead would let the cancellation the
        // eviction itself caused reach workflow code as an activation ahead of the eviction, and
        // the completion lang sends in reaction would be recorded in history.
        if self.activation_is_eviction()
            || (self.trying_to_evict.is_some()
                && self.activation.is_none()
                && !self.more_pending_work())
        {
            debug!(resolution=?res, "Discarding local resolution for run about to be evicted");
            // The resolved attempt leaving the LA manager may be what lets the eviction go out
            return self._check_more_activations();
        }
        self.wfm.notify_of_local_result(res)?;
        if self.activation.is_none() {
            self._check_more_activations()
        } else {
            Ok(None)
        }
    }

    pub(super) fn heartbeat_timeout(&mut self) -> RunUpdateAct {
        let maybe_act = if self._heartbeat_timeout() {
            Some(ActivationOrAuto::Autocomplete {
                run_id: self.wfm.machines.run_id.clone(),
            })
        } else {
            None
        };
        self.update_to_acts(Ok(maybe_act.into()))
    }
    /// Returns `true` if autocompletion should be issued to report the heartbeat WFT completion.
    fn _heartbeat_timeout(&mut self) -> bool {
        if let Some(ref mut wait_dat) = self.waiting_on_la {
            wait_dat.hb_timeout_handle.abort();
            wait_dat.heartbeat_timeout_pending = true;
            return self.activation.is_none();
        }
        false
    }

    /// Returns true if the managed run has any form of pending work
    /// If `ignore_buffered` is true, buffered workflow tasks do not count as pending work.
    pub(super) fn has_any_pending_work(&self, ignore_buffered: bool) -> bool {
        let evict_work = self.trying_to_evict.is_some();
        let act_work = self.activation.is_some();
        let buffered = if ignore_buffered {
            false
        } else {
            self.task_buffer.has_tasks()
        };
        trace!(wft=self.wft.is_some(), buffered=?buffered, more_work=?self.more_pending_work(),
               act_work, evict_work, "Does run have pending work?");
        self.wft.is_some()
            || self.progress.is_some()
            || buffered
            || self.more_pending_work()
            || act_work
            || evict_work
    }

    /// Stores some work if there is any outstanding WFT or activation for the run. If there was
    /// not, returns the work back out inside the option.
    pub(super) fn buffer_wft_if_outstanding_work(
        &mut self,
        work: PermittedWFT,
    ) -> Option<PermittedWFT> {
        let about_to_issue_evict = self.trying_to_evict.is_some();
        let has_activation = self.activation().is_some();
        // A run can hold a WFT with nothing outstanding to lang, e.g. while it waits on local
        // activities, so the WFT is checked on its own.
        if has_activation
            || about_to_issue_evict
            || self.wft.is_some()
            || self.progress.is_some()
            || self.more_pending_work()
        {
            debug!(run_id = %self.run_id(),
                   "Got new WFT for a run with outstanding work, buffering it act: {:?} wft: {:?} about to evict: {:?}", &self.activation(), &self.wft, about_to_issue_evict);
            self.task_buffer.buffer(work);
            None
        } else {
            Some(work)
        }
    }

    /// Returns true if there is a buffered workflow task for this run.
    pub(super) fn has_buffered_wft(&self) -> bool {
        self.task_buffer.has_tasks()
    }

    pub(super) fn request_eviction(&mut self, info: RequestEvictMsg) -> EvictionRequestResult {
        // If we were waiting on a page fetch and we're getting evicted because fetching failed,
        // then make sure we allow the completion to proceed, otherwise we're stuck waiting forever.
        if self.completion_waiting_on_page_fetch.is_some()
            && matches!(info.reason, EvictionReason::PaginationOrHistoryFetch)
        {
            // We just checked it is some, unwrap OK.
            let c = self.completion_waiting_on_page_fetch.take().unwrap();
            let run_upd = self.failed_completion(
                WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                info.reason,
                Failure::application_failure(info.message, false).into(),
                true,
                c.resp_chan,
            );
            return EvictionRequestResult::EvictionRequested(run_upd);
        }

        if !self.activation_is_eviction() && self.trying_to_evict.is_none() {
            let outstanding_las = self.wfm.machines.outstanding_local_activity_count();
            if outstanding_las > 0 && self.config.max_cached_workflows == 0 {
                warn!(
                    run_id=%info.run_id,
                    reason=?info.reason,
                    outstanding_local_activities=outstanding_las,
                    "Eviction requested while local activities are still in flight; local activities when using max_cached_workflows=0 are cancelled and will be re-executed on replay"
                );
            }
            debug!(run_id=%info.run_id, reason=%info.message, "Eviction requested");
            // If we've requested an eviction because of failure related reasons then we want to
            // delete any pending queries, since handling them no longer makes sense. Evictions
            // because the cache is full should get a chance to finish processing properly.
            if !matches!(info.reason, EvictionReason::CacheFull | EvictionReason::WorkflowExecutionEnding)
                // If the wft was just a legacy query, still reply, otherwise we might try to
                // reply to the task as if it were a task rather than a query.
                && !self.pending_work_is_legacy_query()
                && let Some(wft) = self.wft.as_mut()
            {
                wft.pending_queries.clear();
            }

            self.trying_to_evict = Some(info);
            EvictionRequestResult::EvictionRequested(self.check_more_activations())
        } else {
            // Always store the most recent eviction reason
            self.trying_to_evict = Some(info);
            EvictionRequestResult::EvictionAlreadyRequested
        }
    }

    pub(super) fn record_span_fields(&mut self, span: &Span) {
        if let Some(spid) = span.id() {
            if self.recorded_span_ids.contains(&spid) {
                return;
            }
            self.recorded_span_ids.insert(spid);

            span.record("run_id", self.run_id());
            if let Some(wid) = self.wft().map(|wft| &wft.info.wf_id) {
                span.record("workflow_id", wid.as_str());
            }
        }
    }

    /// Take the result of some update to ourselves and turn it into a return value of zero or more
    /// actions
    fn update_to_acts(&mut self, outcome: Result<ActOrFulfill, RunUpdateErr>) -> RunUpdateAct {
        match outcome {
            Ok(act_or_fulfill) => {
                let (mut maybe_act, maybe_fulfill) = match act_or_fulfill {
                    ActOrFulfill::OutgoingAct(a) => (a, None),
                    ActOrFulfill::FulfillableComplete(c) => (None, c),
                };
                // If there's no activation but is pending work, check and possibly generate one
                if self.more_pending_work() && maybe_act.is_none() {
                    match self._check_more_activations() {
                        Ok(oa) => maybe_act = oa,
                        Err(e) => {
                            return self.update_to_acts(Err(e));
                        }
                    }
                }
                let r = match maybe_act {
                    Some(ActivationOrAuto::LangActivation(activation)) => {
                        if activation.jobs.is_empty() {
                            dbg_panic!("Should not send lang activation with no jobs");
                        }
                        Some(ActivationOrAuto::LangActivation(activation))
                    }
                    Some(ActivationOrAuto::ReadyForQueries(mut act)) => {
                        if let Some(wft) = self.wft.as_mut() {
                            put_queries_in_act(&mut act, wft);
                            Some(ActivationOrAuto::LangActivation(act))
                        } else {
                            dbg_panic!("Ready for queries but no WFT!");
                            None
                        }
                    }
                    a @ Some(
                        ActivationOrAuto::Autocomplete { .. } | ActivationOrAuto::AutoFail { .. },
                    ) => a,
                    None => {
                        if let Some(reason) = self.trying_to_evict.clone() {
                            let waiting_for_checkpoint = reason.reason == EvictionReason::CacheFull
                                && self.has_uncommitted_speculative_work();
                            // If we had nothing to do, but we're trying to evict, just do that now
                            // as long as there's no other outstanding work.
                            if self.activation.is_none()
                                && self.progress.is_none()
                                && (self.am_broken
                                    || (!self.more_pending_work() && !waiting_for_checkpoint))
                            {
                                // Drain normal activations before cancellation so eviction-induced
                                // results cannot be applied alongside legitimate workflow work.
                                // Heartbeats must not reopen normal processing after this boundary.
                                if let Some(waiting) = self.waiting_on_la.take() {
                                    waiting.hb_timeout_handle.abort();
                                }
                                if let Err(e) =
                                    self.sink_la_requests(vec![LocalActRequest::CancelAllInRun(
                                        self.run_id().to_string(),
                                    )])
                                {
                                    return self.update_to_acts(Err(e.into()));
                                }
                                if self.has_undelivered_la_cancels() {
                                    None
                                } else {
                                    let evict_act = WorkflowActivation {
                                        run_id: self.run_id().to_string(),
                                        history_length: self.most_recently_processed_event_number()
                                            as u32,
                                        jobs: vec![
                                            workflow_activation_job::Variant::RemoveFromCache(
                                                RemoveFromCache {
                                                    message: reason.message,
                                                    reason: reason.reason as i32,
                                                },
                                            )
                                            .into(),
                                        ],
                                        ..Default::default()
                                    };
                                    Some(ActivationOrAuto::LangActivation(evict_act))
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    }
                };
                if let Some(f) = maybe_fulfill {
                    f.fulfill();
                }

                match r {
                    // After each run update, check if it's ready to handle any buffered task
                    None | Some(ActivationOrAuto::Autocomplete { .. })
                        if !self.has_any_pending_work(true) =>
                    {
                        if let Some(bufft) = self.task_buffer.get_next_wft() {
                            self.incoming_wft(bufft)
                        } else {
                            None
                        }
                    }
                    Some(r) => {
                        self.insert_outstanding_activation(&r);
                        Some(r)
                    }
                    None => None,
                }
            }
            Err(fail) => {
                self.am_broken = true;

                if let Some(resp_chan) = fail.complete_resp_chan {
                    // Automatically fail the workflow task in the event we couldn't update machines
                    let fail_cause = if matches!(&fail.source, WFMachinesError::Nondeterminism(_)) {
                        WorkflowTaskFailedCause::NonDeterministicError
                    } else {
                        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
                    };
                    self.failed_completion(
                        fail_cause,
                        fail.source.evict_reason(),
                        fail.source.as_failure(),
                        true,
                        Some(resp_chan),
                    )
                } else {
                    warn!(error=?fail.source, "Error while updating workflow");
                    Some(ActivationOrAuto::AutoFail {
                        run_id: self.run_id().to_owned(),
                        machines_err: fail.source,
                    })
                }
            }
        }
    }

    fn insert_outstanding_activation(&mut self, act: &ActivationOrAuto) {
        let act_type = match &act {
            ActivationOrAuto::LangActivation(act) | ActivationOrAuto::ReadyForQueries(act) => {
                if act.is_only_eviction() {
                    OutstandingActivation::Eviction
                } else if act.is_legacy_query() {
                    OutstandingActivation::LegacyQuery
                } else if act.jobs.iter().any(|job| {
                    matches!(
                        job.variant,
                        Some(workflow_activation_job::Variant::QueryWorkflow(_))
                    )
                }) {
                    // Answering the queries completes this task. Hold external LA results now so
                    // their markers are recorded by the task that actually delivers the results.
                    self.wfm.hold_local_resolutions_until_next_wft();
                    OutstandingActivation::AttachedQueries
                } else {
                    OutstandingActivation::Normal
                }
            }
            ActivationOrAuto::Autocomplete { .. } | ActivationOrAuto::AutoFail { .. } => {
                OutstandingActivation::Autocomplete
            }
        };
        if let Some(old_act) = self.activation {
            // This is a panic because we have screwed up core logic if this is violated. It must be
            // upheld.
            panic!(
                "Attempted to insert a new outstanding activation {act:?}, but there already was \
                 one outstanding: {old_act:?}"
            );
        }
        self.activation = Some(act_type);
    }

    fn freeze_speculative_checkpoint(&mut self, task_token: &TaskToken) -> SpeculativeCheckpoint {
        fn offset(duration: Duration) -> prost_types::Duration {
            duration
                .try_into()
                .expect("Workflow Task elapsed time fits protobuf duration")
        }

        let pending_activities = self
            .speculative_activities
            .lock()
            .values_mut()
            .filter(|route| &route.workflow_task_token == task_token)
            .filter_map(|route| {
                let running_locally = match route.phase {
                    SpeculativeActivityPhase::Running | SpeculativeActivityPhase::Flushing => {
                        route.phase = SpeculativeActivityPhase::Flushing;
                        true
                    }
                    SpeculativeActivityPhase::RetryDelay | SpeculativeActivityPhase::IdleRetry => {
                        route.retry_timer = None;
                        route.phase = SpeculativeActivityPhase::IdleRetry;
                        false
                    }
                    SpeculativeActivityPhase::Bound(_) => return None,
                };
                let (last_heartbeat_update_offset, last_heartbeat_details) = route
                    .last_heartbeat
                    .take()
                    .map_or((None, None), |(time, payloads)| {
                        (Some(offset(time)), Some(Payloads { payloads }))
                    });
                Some(PendingActivityHandoff {
                    scheduled_command_position: route.scheduled_command_position,
                    attempt: route.attempt,
                    running_locally,
                    started_offset: running_locally.then(|| offset(route.started_offset)),
                    last_failure: route.last_failure.clone(),
                    last_attempt_complete_offset: route.last_attempt_complete_offset.map(offset),
                    next_attempt_schedule_offset: route.next_attempt_schedule_offset.map(offset),
                    last_heartbeat_details,
                    last_heartbeat_update_offset,
                })
            })
            .collect();
        self.speculative_timers.clear();
        // These results never reached the machines. After the phase change,
        // dropping their acknowledgments sends the Activity results to the server.
        self.deferred_speculative_results.clear();
        let mut journal = std::mem::take(&mut self.ordered_journal);
        if self.config.omit_completed_speculative_activity_inputs {
            // The completion path has already matched the original schedule commands.
            speculation::omit_terminal_activity_inputs(&mut journal);
        }
        SpeculativeCheckpoint {
            journal,
            pending_activities,
        }
    }

    fn prepare_complete_resp(
        &mut self,
        resp_chan: Option<oneshot::Sender<ActivationCompleteResult>>,
        data: CompletionDataForWFT,
        due_to_heartbeat_timeout: bool,
    ) -> FulfillableActivationComplete {
        let outstanding_las = self.wfm.machines.outstanding_local_activity_count() > 0;
        let workflow_id = self.wfm.machines.workflow_id.clone();
        let can_report_eviction =
            data.activation_was_eviction && self.wft.is_some() && !self.am_broken;
        let mut machines_wft_response = self.wfm.prepare_for_wft_response();
        let eviction_has_output = can_report_eviction
            && (machines_wft_response.commands().peek().is_some()
                || machines_wft_response.has_messages());

        let query_responses = data.query_responses;
        let has_query_responses = !query_responses.is_empty();
        let is_query_playback = data.has_pending_query && !has_query_responses;
        // Unrecorded LAs must get a replacement task on which to execute after eviction, just
        // like LAs that remain outstanding across a workflow-task heartbeat.
        let mut force_new_wft =
            due_to_heartbeat_timeout || (eviction_has_output && outstanding_las);

        // We only actually want to send commands back to the server if there are no more pending
        // activations and we are caught up on replay. We don't want to complete a wft if we already
        // saw the final event in the workflow, or if we are playing back for the express purpose of
        // fulfilling a query. Eviction only reports output buffered by prior normal activations.
        let should_respond = !(machines_wft_response.activation_needed
            || (machines_wft_response.replaying && !data.is_forced_failure)
            || is_query_playback
            || (data.activation_was_eviction && !eviction_has_output)
            || machines_wft_response.have_seen_terminal_event);
        // LA results arriving while lang answers queries wait for the next WFT, but commands sent
        // with the query responses can still resolve an LA here (ex: a try-cancel of a running LA,
        // which resolves synchronously in Core). If so, force a new task, as otherwise once we tell
        // lang about the LA resolution there wouldn't be any task to reply to with the result of
        // iterating the workflow.
        if has_query_responses && machines_wft_response.have_pending_la_resolutions {
            force_new_wft = true;
        }

        let replaying = machines_wft_response.replaying;
        let mut evict_after_report = false;
        let outcome = if should_respond || has_query_responses {
            // The server may discard a completion that only rejects updates, without persisting it
            // or reporting a reset point when it is for the first task (ex: an update rejected
            // during a start delay). On the first task, workflow initialization still ran, so the
            // cached state can diverge from whatever history the server goes on to record.
            evict_after_report = !data.activation_was_eviction
                && self
                    .wft
                    .as_ref()
                    .is_some_and(|t| t.info.previous_started_event_id == 0)
                && machines_wft_response.only_rejects_updates();
            // Broken evictions cannot pass should_respond or contain query responses. Keep this
            // fallback to avoid sending buffered output if those invariants regress.
            let (commands, messages) = if self.am_broken && data.activation_was_eviction {
                dbg_panic!("Attempted to report a successful completion for a broken evicted run");
                (vec![], vec![])
            } else {
                let mut commands: Vec<_> = machines_wft_response.commands().collect();
                if self.wft.as_ref().is_some_and(|task| {
                    matches!(
                        WorkflowHistoryFormat::try_from(task.info.workflow_history_format),
                        Ok(WorkflowHistoryFormat::CommandsAndEvents
                            | WorkflowHistoryFormat::EventDriven)
                    )
                }) {
                    for item in &self.ordered_journal {
                        if let Some(workflow_task_command_or_event::Value::Command(recorded)) =
                            &item.value
                            && let Some(index) =
                                commands.iter().position(|command| command == recorded)
                        {
                            commands.remove(index);
                        }
                    }
                }
                // The server already has the replayed task that lang's queued commands came from,
                // so sending them again would repeat or contradict its history. Core pushes the
                // forced FailWorkflow after anything lang queued.
                if data.is_forced_failure
                    && machines_wft_response.replaying
                    && let Some(fail_ix) = commands
                        .iter()
                        .rposition(|c| c.command_type() == CommandType::FailWorkflowExecution)
                {
                    commands = vec![commands.swap_remove(fail_ix)];
                }
                (commands, machines_wft_response.messages())
            };

            let sdk_metadata = machines_wft_response.metadata_for_complete();
            let workflow_history_format = self
                .wft
                .as_ref()
                .map_or(WorkflowHistoryFormat::Legacy as i32, |task| {
                    task.info.workflow_history_format
                });
            let checkpoint = matches!(
                WorkflowHistoryFormat::try_from(workflow_history_format),
                Ok(WorkflowHistoryFormat::CommandsAndEvents | WorkflowHistoryFormat::EventDriven)
            )
            .then(|| Box::new(self.freeze_speculative_checkpoint(&data.task_token)));
            let attempt = self.wft.as_ref().map(|t| t.info.attempt).unwrap_or(1);
            // The Server inserts WorkflowTaskCompleted after the last optimistic result.
            // With no handoffs and only ordinary schedules left, no command can move
            // that boundary and the response confirms the next event IDs.
            self.pending_confirmed_schedules = (self.progress_commit_supported
                && workflow_history_format == WorkflowHistoryFormat::EventDriven as i32
                && checkpoint.as_ref().is_some_and(|c| {
                    c.pending_activities.is_empty()
                        && c.journal.last().is_none_or(|item| {
                            matches!(
                                &item.value,
                                Some(workflow_task_command_or_event::Value::Event(event))
                                    if matches!(
                                        event.event_type(),
                                        EventType::TimerFired
                                            | EventType::ActivityTaskCompleted
                                            | EventType::ActivityTaskFailed
                                            | EventType::ActivityTaskTimedOut
                                            | EventType::ActivityTaskCanceled
                                    )
                            )
                        })
                })
                && messages.is_empty()
                && commands
                    .iter()
                    .all(|command| command.command_type() == CommandType::ScheduleActivityTask))
            .then(|| commands.clone());
            ActivationCompleteOutcome::ReportWFTSuccess(ServerCommandsWithWorkflowInfo {
                task_token: data.task_token,
                workflow_id,
                action: ActivationAction::WftComplete {
                    force_new_wft,
                    commands,
                    checkpoint,
                    activation_offset: self.activation_offset,
                    messages,
                    query_responses,
                    sdk_metadata,
                    versioning_behavior: data.versioning_behavior,
                    attempt,
                    workflow_history_format,
                    task_started_at: self
                        .wft
                        .as_ref()
                        .map_or_else(Instant::now, |task| task.start_time),
                },
                metrics: self.metrics.clone(),
            })
        } else {
            ActivationCompleteOutcome::DoNothing
        };
        if matches!(outcome, ActivationCompleteOutcome::ReportWFTSuccess(_)) {
            self.wfm.hold_local_resolutions_until_next_wft();
        }
        if evict_after_report {
            // The activation is still outstanding, so the eviction is only issued once the
            // completion has been reported.
            let _ = self.request_eviction(RequestEvictMsg {
                run_id: self.run_id().to_string(),
                message: "First workflow task completion only rejected updates, so the server \
                          may have discarded it"
                    .to_string(),
                reason: EvictionReason::Unspecified,
                auto_reply_fail: None,
            });
        }
        FulfillableActivationComplete {
            result: ActivationCompleteResult {
                outcome,
                replaying,
                task_token: self.wft.as_ref().map(|t| t.info.task_token.clone()),
            },
            resp_chan,
        }
    }

    /// Sets the current workflow task on each `LocalActRequest::New`. The activity can't find out
    /// by itself which task dispatched it.
    fn stamp_dispatching_task(&self, requests: &mut [LocalActRequest]) {
        let Some(wft) = self.wft.as_ref() else {
            if requests
                .iter()
                .any(|r| matches!(r, LocalActRequest::New(_)))
            {
                dbg_panic!("Local activities were dispatched with no workflow task");
            }
            return;
        };
        let previous_started_event_id = wft.info.previous_started_event_id;
        let completed = self
            .wfm
            .machines
            .completed_wft()
            .filter(|c| c.started_event_id == previous_started_event_id);
        let task = WorkflowTaskAttempt {
            started_event_id: wft.info.started_event_id,
            attempt: wft.info.attempt,
            started_time: wft.info.started_time.map(Into::into),
            previous_started_event_id,
            failed_tasks: self.wfm.machines.failed_wft_started_ids(),
            previous_attempt: completed.map_or(0, |c| c.attempt),
            previous_started_time: completed.and_then(|c| c.started_time).map(Into::into),
        };
        for request in requests {
            if let LocalActRequest::New(new_la) = request {
                new_la.workflow_task = Some(task.clone());
            }
        }
    }

    /// Pump some local activity requests into the sink, applying any immediate results to the
    /// workflow machines.
    fn sink_la_requests(
        &mut self,
        new_local_acts: Vec<LocalActRequest>,
    ) -> Result<(), WFMachinesError> {
        let immediate_resolutions =
            if let Some(ref local_act_request_sink) = self.local_activity_request_sink {
                local_act_request_sink.sink_reqs(new_local_acts)
            } else {
                Vec::new()
            };
        for resolution in immediate_resolutions {
            self.wfm
                .notify_of_local_result(LocalResolution::LocalActivity(resolution))?;
        }
        Ok(())
    }

    fn reply_to_complete(
        &mut self,
        outcome: ActivationCompleteOutcome,
        chan: Option<oneshot::Sender<ActivationCompleteResult>>,
    ) {
        if let Some(chan) = chan
            && chan
                .send(ActivationCompleteResult {
                    outcome,
                    replaying: self.wfm.machines.replaying,
                    task_token: self.wft.as_ref().map(|t| t.info.task_token.clone()),
                })
                .is_err()
        {
            let warnstr = "The workflow task completer went missing! This likely indicates an \
                               SDK bug, please report."
                .to_string();
            warn!(run_id=%self.run_id(), "{}", warnstr);
            self.request_eviction(RequestEvictMsg {
                run_id: self.run_id().to_string(),
                message: warnstr,
                reason: EvictionReason::Fatal,
                auto_reply_fail: None,
            });
        }
    }

    /// Returns true if the handle is currently processing a WFT which contains a legacy query.
    fn pending_work_is_legacy_query(&self) -> bool {
        // Either we know because there is a pending legacy query, or it's already been drained and
        // sent as an activation.
        matches!(self.activation, Some(OutstandingActivation::LegacyQuery))
            || self
                .wft
                .as_ref()
                .map(|t| t.has_pending_legacy_query())
                .unwrap_or_default()
    }

    fn most_recently_processed_event_number(&self) -> i64 {
        self.wfm.machines.last_processed_event
    }

    fn activation_is_eviction(&mut self) -> bool {
        self.activation
            .map(|a| matches!(a, OutstandingActivation::Eviction))
            .unwrap_or_default()
    }

    fn run_id(&self) -> &str {
        &self.wfm.machines.run_id
    }
}

// Construct a new command sequence with query responses removed, and any
// terminal responses removed, except for the first terminal response, which is
// placed at the end. Return new command sequence and query commands. Note that
// multiple coroutines may have generated a terminal command, leading to
// multiple terminal commands in the input to this function.
fn preprocess_command_sequence(commands: Vec<WFCommand>) -> (Vec<WFCommand>, Vec<QueryResult>) {
    let mut query_results = vec![];
    let mut terminals = vec![];

    let mut commands: Vec<_> = commands
        .into_iter()
        .filter_map(|c| {
            if let WFCommandVariant::QueryResponse(qr) = c.variant {
                query_results.push(qr);
                None
            } else if c.variant.is_terminal() {
                terminals.push(c);
                None
            } else {
                Some(c)
            }
        })
        .collect();
    if let Some(first_terminal) = terminals.into_iter().next() {
        commands.push(first_terminal);
    }
    (commands, query_results)
}

fn preprocess_command_sequence_old_behavior(
    commands: Vec<WFCommand>,
) -> (Vec<WFCommand>, Vec<QueryResult>) {
    let mut query_results = vec![];
    let mut seen_terminal = false;

    let commands: Vec<_> = commands
        .into_iter()
        .filter_map(|c| {
            if let WFCommandVariant::QueryResponse(qr) = c.variant {
                query_results.push(qr);
                None
            } else if seen_terminal {
                None
            } else {
                if c.variant.is_terminal() {
                    seen_terminal = true;
                }
                Some(c)
            }
        })
        .collect();
    (commands, query_results)
}

/// Drains pending queries from the workflow task and appends them to the activation's jobs
fn put_queries_in_act(act: &mut WorkflowActivation, wft: &mut OutstandingTask) {
    // Nothing to do if there are no pending queries
    if wft.pending_queries.is_empty() {
        return;
    }

    let has_legacy = wft.has_pending_legacy_query();
    // Cannot dispatch legacy query if there are any other jobs - which can happen if, ex, a local
    // activity resolves while we've gotten a legacy query after heartbeating.
    if has_legacy && !act.jobs.is_empty() {
        return;
    }

    debug!(queries=?wft.pending_queries, "Dispatching queries");
    let query_jobs = wft
        .pending_queries
        .drain(..)
        .map(|q| workflow_activation_job::Variant::QueryWorkflow(q).into());
    act.jobs.extend(query_jobs);
}
fn sink_heartbeat_timeout_start(
    run_id: String,
    sink: Option<&dyn LocalActivityRequestSink>,
    wft_start_time: Instant,
    wft_timeout: Duration,
) -> AbortHandle {
    // The heartbeat deadline is 80% of the WFT timeout
    let deadline = wft_start_time.add(wft_timeout.mul_f32(WFT_HEARTBEAT_TIMEOUT_FRACTION));
    let (abort_handle, abort_reg) = AbortHandle::new_pair();
    if let Some(la_sink) = sink {
        la_sink.sink_reqs(vec![LocalActRequest::StartHeartbeatTimeout {
            send_on_elapse: HeartbeatTimeoutMsg {
                run_id,
                span: Span::current(),
            },
            deadline,
            abort_reg,
        }]);
    }
    abort_handle
}

/// Tracks the heartbeat while a workflow task has outstanding local activities.
struct WaitingOnLAs {
    wft_timeout: Duration,
    /// Can be used to abort heartbeat timeouts
    hb_timeout_handle: AbortHandle,
    /// Defers the heartbeat when lang must finish an outstanding activation before Core can safely
    /// complete the workflow task.
    heartbeat_timeout_pending: bool,
}
#[derive(Debug)]
struct CompletionDataForWFT {
    task_token: TaskToken,
    query_responses: Vec<QueryResult>,
    has_pending_query: bool,
    activation_was_eviction: bool,
    is_forced_failure: bool,
    versioning_behavior: VersioningBehavior,
}

/// Manages an instance of a [WorkflowMachines], which is not thread-safe, as well as other data
/// associated with that specific workflow run.
struct WorkflowManager {
    machines: WorkflowMachines,
    awaiting_activation_completion: bool,
    awaiting_next_wft: bool,
    /// Replay can only apply a peeked resolution after lang responds to the activation before it,
    /// or after applying the events of the WFT it was recorded in. Resolutions arriving while lang
    /// is busy, or between WFTs, wait until then too. Otherwise their jobs would precede those
    /// produced by lang's response or the WFT's events, unlike during replay, and resolutions
    /// arriving between WFTs would be recorded with an index from the previous WFT.
    deferred_local_resolutions: Vec<LocalResolution>,
}

impl WorkflowManager {
    /// Create a new workflow manager given workflow history and execution info as would be found
    /// in [PollWorkflowTaskQueueResponse]
    fn new(basics: RunBasics) -> Self {
        Self {
            machines: WorkflowMachines::new(basics),
            awaiting_activation_completion: false,
            awaiting_next_wft: false,
            deferred_local_resolutions: vec![],
        }
    }

    /// Given info that was just obtained from a new WFT from server, pipe it into this workflow's
    /// machines.
    ///
    /// Should only be called when a workflow has caught up on replay (or is just beginning). It
    /// will return a workflow activation if one is needed.
    fn new_work_from_server(
        &mut self,
        update: HistoryUpdate,
        messages: Vec<IncomingProtocolMessage>,
        preparing_legacy_query: bool,
    ) -> Result<WorkflowActivation> {
        // A legacy query task is not a WFT: results waiting for the next WFT must not reach lang
        // in the query pass, or lang would receive them before that WFT's events, unlike replay.
        let is_legacy_query_task = preparing_legacy_query && update.wft_started_id == 0;
        self.machines
            .new_work_from_server(update, messages, preparing_legacy_query)?;
        if !is_legacy_query_task {
            self.awaiting_next_wft = false;
            self.apply_deferred_local_resolutions()?;
        }
        self.get_next_activation()
    }

    /// Update the machines with some events from fetching another page of history. Does *not*
    /// attempt to pull the next activation, unlike [Self::new_work_from_server].
    fn feed_history_from_new_page(&mut self, update: HistoryUpdate) -> Result<()> {
        self.machines.new_history_from_server(update)
    }

    /// Let this workflow know that something we've been waiting locally on has resolved, like a
    /// local activity or side effect
    fn notify_of_local_result(&mut self, resolved: LocalResolution) -> Result<()> {
        if self.awaiting_activation_completion || self.awaiting_next_wft {
            debug!(
                seq = resolved.seq(),
                awaiting_activation_completion = self.awaiting_activation_completion,
                awaiting_next_wft = self.awaiting_next_wft,
                "Deferring local resolution"
            );
            self.deferred_local_resolutions.push(resolved);
        } else {
            debug!(resolution=?resolved, "Applying local resolution");
            self.machines.local_resolution(resolved)?;
        }
        Ok(())
    }

    /// Fetch the next workflow activation for this workflow if one is required. Doing so will apply
    /// the next unapplied workflow task if such a sequence exists in history we already know about.
    ///
    /// Callers may also need to call [get_server_commands] after this to issue any pending commands
    /// to the server.
    fn get_next_activation(&mut self) -> Result<WorkflowActivation> {
        // Replay may require another activation even without new history from the server.
        if !self.machines.activation_needed() {
            self.machines.apply_next_wft_from_history()?;
        }
        self.awaiting_activation_completion = self.machines.activation_needed();
        Ok(self.machines.get_wf_activation())
    }

    /// Returns true if machines are ready to apply the next WFT sequence, false if events will need
    /// to be fetched in order to create a complete update with the entire next WFT sequence.
    pub(crate) fn ready_to_apply_next_wft(&self) -> bool {
        self.machines.ready_to_apply_next_wft()
    }

    /// If no activation is needed, apply the next workflow task and check again.
    /// Importantly, does not *drain* jobs.
    fn apply_next_task_if_ready(&mut self) -> Result<()> {
        if self.machines.activation_needed() {
            return Ok(());
        }
        loop {
            let consumed_events = self.machines.apply_next_wft_from_history()?;

            if consumed_events == 0 || !self.machines.replaying || self.machines.activation_needed()
            {
                // Keep applying tasks while there are events, we are still replaying, and no
                // activation is needed
                break;
            }
        }
        Ok(())
    }

    /// Must be called when we're ready to respond to a WFT after handling catching up on replay
    /// and handling all activation completions from lang.
    fn prepare_for_wft_response(&mut self) -> MachinesWFTResponseContent<'_> {
        self.machines.prepare_for_wft_response()
    }

    /// Remove and return all queued local activities. Once this is called, they need to be
    /// dispatched for execution.
    fn drain_queued_local_activities(&mut self) -> Vec<LocalActRequest> {
        self.machines.drain_queued_local_activities()
    }

    /// Feed the workflow machines new commands issued by the executing workflow code, and iterate
    /// the machines.
    fn push_commands_and_iterate(&mut self, cmds: Vec<WFCommand>) -> Result<()> {
        self.machines.iterate_machines(cmds)?;
        self.awaiting_activation_completion = false;
        self.apply_deferred_local_resolutions()
    }

    fn hold_local_resolutions_until_next_wft(&mut self) {
        self.awaiting_next_wft = true;
    }

    fn apply_deferred_local_resolutions(&mut self) -> Result<()> {
        if self.awaiting_activation_completion || self.awaiting_next_wft {
            return Ok(());
        }
        for resolution in mem::take(&mut self.deferred_local_resolutions) {
            debug!(resolution=?resolution, "Applying deferred local resolution");
            self.machines.local_resolution(resolution)?;
        }
        Ok(())
    }

    /// Sequence numbers of local activities whose results arrived but have not been applied yet
    fn deferred_local_activity_seqs(&self) -> Vec<u32> {
        self.deferred_local_resolutions
            .iter()
            .map(LocalResolution::seq)
            .collect()
    }
}

#[derive(Debug)]
struct FulfillableActivationComplete {
    result: ActivationCompleteResult,
    resp_chan: Option<oneshot::Sender<ActivationCompleteResult>>,
}
impl FulfillableActivationComplete {
    fn fulfill(self) {
        if let Some(resp_chan) = self.resp_chan {
            let _ = resp_chan.send(self.result);
        }
    }
}

#[derive(Debug)]
struct RunActivationCompletion {
    task_token: TaskToken,
    start_time: Instant,
    commands: Vec<WFCommand>,
    activation_was_eviction: bool,
    has_pending_query: bool,
    query_responses: Vec<QueryResult>,
    used_flags: Vec<u32>,
    is_forced_failure: bool,
    /// Used to notify the worker when the completion is done processing and the completion can
    /// unblock. Must always be `Some` when initialized.
    resp_chan: Option<oneshot::Sender<ActivationCompleteResult>>,
    versioning_behavior: VersioningBehavior,
}
#[derive(Debug, derive_more::From)]
enum ActOrFulfill {
    OutgoingAct(Option<ActivationOrAuto>),
    FulfillableComplete(Option<FulfillableActivationComplete>),
}

#[derive(derive_more::Debug)]
#[debug("RunUpdateErr({source:?})")]
struct RunUpdateErr {
    source: WFMachinesError,
    complete_resp_chan: Option<oneshot::Sender<ActivationCompleteResult>>,
}

impl From<WFMachinesError> for RunUpdateErr {
    fn from(e: WFMachinesError) -> Self {
        RunUpdateErr {
            source: e,
            complete_resp_chan: None,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn log_workflow_task_duration(
    run_id: &str,
    workflow_type: &str,
    event_id: i64,
    attempt: u32,
    history_size_bytes: u64,
    duration: Duration,
    storage: &TaskStorageMetrics,
    lease_granted: bool,
    report_status: WFTReportStatus,
) {
    if lease_granted
        && matches!(
            report_status,
            WFTReportStatus::Reported {
                completion_accepted: true,
                ..
            }
        )
    {
        return;
    }
    let threshold = wft_duration_warn_threshold();
    if duration <= threshold {
        return;
    }
    let dl = storage.download.as_ref();
    let ul = storage.upload.as_ref();
    let duration_millis = |d: Duration| d.as_millis() as u64;
    let storage_millis = |m: Option<&ExternalStorageMetrics>| -> u64 {
        m.and_then(|m| m.total_duration)
            .and_then(|d| Duration::try_from(d).ok())
            .map(duration_millis)
            .unwrap_or_default()
    };
    warn!(
        workflow_type = %workflow_type,
        event_id = event_id,
        attempt = attempt,
        workflow_task_duration = duration_millis(duration),
        workflow_history_size = history_size_bytes,
        payload_download_count = dl.map(|m| m.payload_count).unwrap_or_default(),
        payload_download_size = dl.map(|m| m.total_size_bytes).unwrap_or_default(),
        payload_download_duration = storage_millis(dl),
        payload_download_drivers = ?dl.map(|m| sorted(&m.driver_names)).unwrap_or_default(),
        payload_upload_count = ul.map(|m| m.payload_count).unwrap_or_default(),
        payload_upload_size = ul.map(|m| m.total_size_bytes).unwrap_or_default(),
        payload_upload_duration = storage_millis(ul),
        payload_upload_drivers = ?ul.map(|m| sorted(&m.driver_names)).unwrap_or_default(),
        "[TMPRL1104] {run_id}:{event_id}:{attempt} Workflow task duration exceeded {} seconds.",
        threshold.as_secs()
    );
}

fn wft_duration_warn_threshold() -> Duration {
    static THRESHOLD: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        parse_wft_duration_warn_threshold(
            std::env::var("TEMPORAL_WORKFLOW_TASK_DURATION_WARN_SECONDS").ok(),
        )
    })
}

// Separated from the env read so the parse + default fallback can be unit-tested without mutating
// the process environment.
fn parse_wft_duration_warn_threshold(value: Option<String>) -> Duration {
    value
        .and_then(|s| s.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(5))
}

fn sorted(names: &[String]) -> Vec<String> {
    let mut v = names.to_vec();
    v.sort();
    v
}

#[cfg(test)]
mod tests {
    use super::{
        TaskStorageMetrics, WFTReportStatus, log_workflow_task_duration,
        parse_wft_duration_warn_threshold,
    };
    use crate::worker::workflow::{WFCommand, WFCommandVariant};
    use std::{
        fmt::Write,
        mem::{Discriminant, discriminant},
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };
    use temporalio_common::protos::coresdk::common::ExternalStorageMetrics;
    use tracing::{
        Event, Level, Metadata, Subscriber,
        field::{Field, Visit},
        span,
    };

    use command_utils::*;

    #[derive(Default)]
    struct CapturedEvent {
        level: Option<Level>,
        fields: String,
    }
    #[derive(Default, Clone)]
    struct CapturingSub {
        events: Arc<Mutex<Vec<CapturedEvent>>>,
    }
    struct FieldVisitor(String);
    impl Visit for FieldVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            let _ = write!(self.0, "{}={:?};", field.name(), value);
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            let _ = write!(self.0, "{}={};", field.name(), value);
        }
        fn record_i64(&mut self, field: &Field, value: i64) {
            let _ = write!(self.0, "{}={};", field.name(), value);
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            let _ = write!(self.0, "{}={};", field.name(), value);
        }
    }
    impl Subscriber for CapturingSub {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }
        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut v = FieldVisitor(String::new());
            event.record(&mut v);
            self.events.lock().unwrap().push(CapturedEvent {
                level: Some(*event.metadata().level()),
                fields: v.0,
            });
        }
        fn enter(&self, _: &span::Id) {}
        fn exit(&self, _: &span::Id) {}
    }

    fn capture(
        duration: Duration,
        storage: &TaskStorageMetrics,
        lease_granted: bool,
        completion_accepted: bool,
    ) -> Option<CapturedEvent> {
        let sub = CapturingSub::default();
        tracing::subscriber::with_default(sub.clone(), || {
            log_workflow_task_duration(
                "run-1",
                "MyWorkflow",
                12,
                3,
                4096,
                duration,
                storage,
                lease_granted,
                WFTReportStatus::Reported {
                    reset_last_started_to: None,
                    completion_time: Instant::now(),
                    completion_accepted,
                },
            );
        });
        sub.events.lock().unwrap().drain(..).next()
    }

    #[test]
    fn tmprl1104_warns_only_over_threshold() {
        let none = TaskStorageMetrics::default();
        assert!(capture(Duration::from_secs(2), &none, false, true).is_none());
        let warn_ev = capture(Duration::from_secs(7), &none, false, true).expect("warn emitted");
        assert_eq!(warn_ev.level, Some(Level::WARN));
        assert!(
            warn_ev.fields.contains("[TMPRL1104]"),
            "fields: {}",
            warn_ev.fields
        );
    }

    #[test]
    fn tmprl1104_only_suppressed_for_accepted_leased_completion() {
        let duration = Duration::from_secs(7);
        let storage = TaskStorageMetrics::default();
        assert!(capture(duration, &storage, true, true).is_none());
        let warning = capture(duration, &storage, true, false).expect("warn emitted");
        assert!(warning.fields.contains("[TMPRL1104]"));
    }

    #[test]
    fn tmprl1104_threshold_parsing() {
        assert_eq!(
            parse_wft_duration_warn_threshold(None),
            Duration::from_secs(5)
        );
        assert_eq!(
            parse_wft_duration_warn_threshold(Some("10".to_string())),
            Duration::from_secs(10)
        );
        assert_eq!(
            parse_wft_duration_warn_threshold(Some("0".to_string())),
            Duration::from_secs(0)
        );
        // Unparseable / empty / negative values fall back to the default (parsed as u64, so a
        // negative can never yield a threshold).
        assert_eq!(
            parse_wft_duration_warn_threshold(Some("nope".to_string())),
            Duration::from_secs(5)
        );
        assert_eq!(
            parse_wft_duration_warn_threshold(Some(String::new())),
            Duration::from_secs(5)
        );
        assert_eq!(
            parse_wft_duration_warn_threshold(Some("-5".to_string())),
            Duration::from_secs(5)
        );
    }

    #[test]
    fn tmprl1104_fields_present() {
        let storage = TaskStorageMetrics {
            download: Some(ExternalStorageMetrics {
                payload_count: 2,
                total_size_bytes: 1024,
                total_duration: Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 5_000_000,
                }),
                driver_names: vec!["s3".to_string()],
            }),
            upload: None,
        };
        let ev = capture(Duration::from_secs(6), &storage, false, true).expect("warn emitted");
        assert!(ev.fields.contains("attempt=3"), "fields: {}", ev.fields);
        assert!(
            ev.fields.contains("[TMPRL1104] run-1:12:3"),
            "fields: {}",
            ev.fields
        );
        // The message names the (default) threshold it exceeded.
        assert!(
            ev.fields.contains("exceeded 5 seconds"),
            "fields: {}",
            ev.fields
        );
        assert!(
            ev.fields.contains("workflow_history_size=4096"),
            "fields: {}",
            ev.fields
        );
        assert!(
            ev.fields.contains("payload_download_count=2"),
            "fields: {}",
            ev.fields
        );
        // No upload occurred; that group must still be present as zero.
        assert!(
            ev.fields.contains("payload_upload_count=0"),
            "fields: {}",
            ev.fields
        );
    }

    #[rstest::rstest]
    #[case::empty(
        vec![],
        vec![])]
    #[case::non_terminal_is_retained(
        vec![update_response()],
        vec![update_response()])]
    #[case::terminal_is_retained(
        vec![complete()],
        vec![complete()])]
    #[case::post_terminal_is_retained(
        vec![complete(), update_response()],
        vec![update_response(), complete()])]
    #[case::second_terminal_is_discarded(
        vec![cancel(), complete()],
        vec![cancel()])]
    #[case::move_terminals_to_end_and_retain_first(
        vec![update_response(), complete(), update_response(), cancel(), update_response()],
        vec![update_response(), update_response(), update_response(), complete()])]
    #[test]
    fn preprocess_command_sequence(
        #[case] commands_in: Vec<WFCommand>,
        #[case] expected_commands: Vec<WFCommand>,
    ) {
        let (commands, _) = super::preprocess_command_sequence(commands_in);
        assert_eq!(command_types(&commands), command_types(&expected_commands));
    }

    #[rstest::rstest]
    #[case::query_responses_extracted(
        vec![query_response(), update_response(), query_response(), complete(), query_response()],
        3,
    )]
    #[test]
    fn preprocess_command_sequence_extracts_queries(
        #[case] commands_in: Vec<WFCommand>,
        #[case] expected_queries_out: usize,
    ) {
        let (_, query_responses_out) = super::preprocess_command_sequence(commands_in);
        assert_eq!(query_responses_out.len(), expected_queries_out);
    }

    #[rstest::rstest]
    #[case::empty(
        vec![],
        vec![])]
    #[case::non_terminal_is_retained(
        vec![update_response()],
        vec![update_response()])]
    #[case::terminal_is_retained(
        vec![complete()],
        vec![complete()])]
    #[case::post_terminal_is_discarded(
        vec![complete(), update_response()],
        vec![complete()])]
    #[case::second_terminal_is_discarded(
        vec![cancel(), complete()],
        vec![cancel()])]
    #[case::truncate_at_first_complete(
        vec![update_response(), complete(), update_response(), cancel()],
        vec![update_response(), complete()])]
    #[test]
    fn preprocess_command_sequence_old_behavior(
        #[case] commands_in: Vec<WFCommand>,
        #[case] expected_out: Vec<WFCommand>,
    ) {
        let (commands_out, _) = super::preprocess_command_sequence_old_behavior(commands_in);
        assert_eq!(command_types(&commands_out), command_types(&expected_out));
    }

    #[rstest::rstest]
    #[case::query_responses_extracted(
        vec![query_response(), update_response(), query_response(), complete(), query_response()],
        3,
    )]
    #[test]
    fn preprocess_command_sequence_old_behavior_extracts_queries(
        #[case] commands_in: Vec<WFCommand>,
        #[case] expected_queries_out: usize,
    ) {
        let (_, query_responses_out) = super::preprocess_command_sequence_old_behavior(commands_in);
        assert_eq!(query_responses_out.len(), expected_queries_out);
    }

    mod command_utils {
        use temporalio_common::protos::coresdk::workflow_commands::{
            CancelWorkflowExecution, CompleteWorkflowExecution, QueryResult, UpdateResponse,
        };

        use super::*;

        pub(crate) fn complete() -> WFCommand {
            WFCommand::new(WFCommandVariant::CompleteWorkflow(
                CompleteWorkflowExecution { result: None },
            ))
        }

        pub(crate) fn cancel() -> WFCommand {
            WFCommand::new(WFCommandVariant::CancelWorkflow(
                CancelWorkflowExecution::default(),
            ))
        }

        pub(crate) fn query_response() -> WFCommand {
            WFCommand::new(WFCommandVariant::QueryResponse(QueryResult {
                query_id: "".into(),
                variant: None,
            }))
        }

        pub(crate) fn update_response() -> WFCommand {
            WFCommand::new(WFCommandVariant::UpdateResponse(UpdateResponse {
                protocol_instance_id: "".into(),
                response: None,
            }))
        }

        pub(crate) fn command_types(commands: &[WFCommand]) -> Vec<Discriminant<WFCommand>> {
            commands.iter().map(discriminant).collect()
        }
    }

    mod local_activity_replay_tests {
        use super::super::WorkflowManager;
        use crate::{
            internal_flags::CoreInternalFlags,
            replay::{DEFAULT_ACTIVITY_TYPE, DEFAULT_WORKFLOW_TYPE, TestHistoryBuilder},
            telemetry::metrics::MetricsContext,
            test_help::{
                PollWFTRespExt, schedule_activity_cmd, schedule_local_activity_cmd, test_worker_cfg,
            },
            worker::{
                LocalActRequest, LocalActivityExecutionResult, LocalActivityResolution,
                workflow::{
                    LocalResolution, RunBasics, WFCommand, WFCommandVariant, WFMachinesError,
                },
            },
        };
        use itertools::Itertools;
        use prost::Message;
        use rstest::rstest;
        use std::{collections::BTreeMap, time::Duration};
        use temporalio_common::protos::{
            coresdk::{
                AsJsonPayloadExt,
                activity_result::{ActivityResolution, Success, activity_resolution},
                workflow_activation::{
                    ResolveActivity, WorkflowActivation, workflow_activation_job::Variant,
                },
                workflow_commands::{
                    ActivityCancellationType, RequestCancelActivity, RequestCancelLocalActivity,
                    UpdateResponse, update_response, workflow_command,
                },
            },
            temporal::api::{
                command::v1::command,
                common::v1::Payload,
                enums::v1::{EventType, TimeoutType},
                failure::v1::failure::FailureInfo,
                history::v1::{History, HistoryEvent, MarkerRecordedEventAttributes},
                workflowservice::v1::get_system_info_response::Capabilities,
            },
        };

        #[derive(Clone, Copy, Debug)]
        enum Activity {
            Work(u32),
            Expired,
            Finish,
        }

        impl Activity {
            fn result(self) -> Payload {
                match self {
                    Self::Work(index) => index.to_string().as_json_payload().unwrap(),
                    Self::Expired => false.as_json_payload().unwrap(),
                    Self::Finish => "finished".as_json_payload().unwrap(),
                }
            }
        }

        #[derive(Clone, Default)]
        struct FanoutWorkflow {
            outstanding: BTreeMap<u32, Activity>,
            next_seq: u32,
            pending_work: usize,
            completed_work: usize,
            waiting_on_expired: bool,
            finished: bool,
        }

        impl FanoutWorkflow {
            fn schedule(&mut self, activity: Activity) -> WFCommand {
                self.next_seq += 1;
                self.outstanding.insert(self.next_seq, activity);
                let id = match activity {
                    Activity::Work(index) => format!("work-{index}"),
                    Activity::Expired => "expired".to_owned(),
                    Activity::Finish => "finish".to_owned(),
                };
                let workflow_command::Variant::ScheduleLocalActivity(command) =
                    schedule_local_activity_cmd(
                        self.next_seq,
                        &id,
                        ActivityCancellationType::TryCancel,
                        Duration::from_secs(10),
                    )
                else {
                    unreachable!()
                };
                WFCommand::new(WFCommandVariant::AddLocalActivity(command))
            }

            fn activate(&mut self, activation: WorkflowActivation) -> Vec<WFCommand> {
                let mut commands = vec![];
                for job in activation.jobs {
                    match job.variant.unwrap() {
                        Variant::InitializeWorkflow(_) => {
                            self.pending_work = 3;
                            commands
                                .extend((1..=3).map(|index| self.schedule(Activity::Work(index))));
                        }
                        Variant::ResolveActivity(resolution) => {
                            let activity = self.outstanding.remove(&resolution.seq).unwrap();
                            assert_eq!(
                                resolution.result.unwrap().status,
                                Some(activity_resolution::Status::Completed(Success {
                                    result: Some(activity.result()),
                                })),
                                "wrong result for {activity:?} at sequence {}",
                                resolution.seq,
                            );
                            match activity {
                                Activity::Work(_) => self.completed_work += 1,
                                Activity::Expired => self.waiting_on_expired = false,
                                Activity::Finish => {
                                    self.finished = true;
                                    commands.push(WFCommand::new(
                                        WFCommandVariant::CompleteWorkflow(Default::default()),
                                    ));
                                }
                            }
                        }
                        unexpected => panic!("unexpected job: {unexpected:?}"),
                    }
                }
                // The number of work results delivered together determines whether another
                // activity is scheduled before the remaining work completes.
                if !self.waiting_on_expired && self.completed_work > 0 {
                    self.pending_work -= self.completed_work;
                    self.completed_work = 0;
                    if self.pending_work == 0 {
                        commands.push(self.schedule(Activity::Finish));
                    } else {
                        self.waiting_on_expired = true;
                        commands.push(self.schedule(Activity::Expired));
                    }
                }
                commands
            }
        }

        fn manager(history: &TestHistoryBuilder) -> WorkflowManager {
            WorkflowManager::new(RunBasics {
                worker_config: test_worker_cfg().build().unwrap().into(),
                workflow_id: "fanout".to_owned(),
                workflow_type: DEFAULT_WORKFLOW_TYPE.to_owned(),
                run_id: history.get_orig_run_id().to_owned(),
                history: history.get_full_history_info().unwrap().into(),
                metrics: MetricsContext::no_op(),
                capabilities: &Default::default(),
                sdk_name: "test",
                sdk_version: "test",
            })
        }

        #[test]
        fn local_activity_timeout_failure_matches_on_replay() {
            let mut history = TestHistoryBuilder::default();
            history.add_by_type(EventType::WorkflowExecutionStarted);
            history.add_workflow_task_scheduled_and_started();
            let workflow_command::Variant::ScheduleLocalActivity(command) =
                schedule_local_activity_cmd(
                    1,
                    "local",
                    ActivityCancellationType::TryCancel,
                    Duration::from_secs(10),
                )
            else {
                unreachable!()
            };

            let mut live = manager(&history);
            live.get_next_activation().unwrap();
            live.push_commands_and_iterate(vec![WFCommand::new(
                WFCommandVariant::AddLocalActivity(command.clone()),
            )])
            .unwrap();
            live.drain_queued_local_activities();
            live.notify_of_local_result(LocalResolution::LocalActivity(LocalActivityResolution {
                seq: 1,
                result: LocalActivityExecutionResult::timeout(TimeoutType::ScheduleToClose),
                runtime: Duration::ZERO,
                attempt: 1,
                backoff: None,
                original_schedule_time: None,
            }))
            .unwrap();
            let live_resolution = live.get_next_activation().unwrap();
            assert_matches!(
                live_resolution.jobs[0].variant.as_ref(),
                Some(Variant::ResolveActivity(ResolveActivity {
                    seq: 1,
                    is_local: true,
                    result: Some(ActivityResolution {
                        status: Some(activity_resolution::Status::Failed(failure)),
                    }),
                })) if matches!(
                    failure.failure.as_ref().and_then(|f| f.failure_info.as_ref()),
                    Some(FailureInfo::ActivityFailureInfo(_))
                )
            );
            live.push_commands_and_iterate(vec![]).unwrap();
            record_wft_completion(&mut history, &live);
            history.add_workflow_task_scheduled_and_started();

            let mut replay = manager(&history);
            replay.get_next_activation().unwrap();
            replay
                .push_commands_and_iterate(vec![WFCommand::new(
                    WFCommandVariant::AddLocalActivity(command),
                )])
                .unwrap();
            let replay_resolution = replay.get_next_activation().unwrap();
            assert_eq!(replay_resolution.jobs, live_resolution.jobs);
        }

        #[rstest]
        fn rejected_update_with_deferred_la_result(#[values(false, true)] before_task: bool) {
            let mut history = TestHistoryBuilder::default();
            history.add_by_type(EventType::WorkflowExecutionStarted);
            history.add_workflow_task_scheduled_and_started();
            let mut live = manager(&history);
            live.get_next_activation().unwrap();
            let workflow_command::Variant::ScheduleLocalActivity(command) =
                schedule_local_activity_cmd(
                    1,
                    "local",
                    ActivityCancellationType::TryCancel,
                    Duration::from_secs(10),
                )
            else {
                unreachable!()
            };
            live.push_commands_and_iterate(vec![WFCommand::new(
                WFCommandVariant::AddLocalActivity(command),
            )])
            .unwrap();
            live.drain_queued_local_activities();
            live.hold_local_resolutions_until_next_wft();
            let mut result = Some(LocalResolution::LocalActivity(LocalActivityResolution {
                seq: 1,
                result: LocalActivityExecutionResult::Completed(Success {
                    result: Some("done".as_json_payload().unwrap()),
                }),
                runtime: Duration::ZERO,
                attempt: 1,
                backoff: None,
                original_schedule_time: None,
            }));
            if before_task {
                live.notify_of_local_result(result.take().unwrap()).unwrap();
            }
            history.add_workflow_task_completed();
            history.add_workflow_task_scheduled_and_started();
            let mut task = history
                .get_full_history_info()
                .unwrap()
                .as_poll_wft_response();
            task.add_update_request("update", task.started_event_id - 1);
            let activation = live
                .new_work_from_server(
                    history.get_full_history_info().unwrap().into(),
                    task.messages
                        .into_iter()
                        .map(|message| message.try_into().unwrap())
                        .collect(),
                    false,
                )
                .unwrap();
            assert!(activation.jobs.iter().any(|job| {
                matches!(&job.variant, Some(Variant::DoUpdate(update)) if update.run_validator)
            }));
            let mut commands = vec![WFCommand::new(WFCommandVariant::UpdateResponse(
                UpdateResponse {
                    protocol_instance_id: "update".to_owned(),
                    response: Some(update_response::Response::Rejected(Default::default())),
                },
            ))];
            if before_task {
                assert!(activation.jobs.iter().any(|job| {
                    matches!(&job.variant, Some(Variant::ResolveActivity(result)) if result.is_local)
                }));
            } else {
                assert_eq!(activation.jobs.len(), 1);
                live.notify_of_local_result(result.take().unwrap()).unwrap();
                live.push_commands_and_iterate(commands).unwrap();
                let activation = live.get_next_activation().unwrap();
                assert_matches!(
                    activation.jobs[0].variant,
                    Some(Variant::ResolveActivity(_))
                );
                commands = vec![];
            }
            commands.push(WFCommand::new(WFCommandVariant::CompleteWorkflow(
                Default::default(),
            )));
            live.push_commands_and_iterate(commands).unwrap();
        }

        #[rstest]
        #[case([1, 2, 3])]
        #[case([1, 3, 2])]
        #[case([2, 1, 3])]
        #[case([2, 3, 1])]
        #[case([3, 1, 2])]
        #[case([3, 2, 1])]
        fn local_activity_fanout_replay(
            #[case] work_order: [u32; 3],
            #[values(false, true)] legacy: bool,
        ) {
            let mut start = TestHistoryBuilder::default();
            start.add_by_type(EventType::WorkflowExecutionStarted);
            start.add_workflow_task_scheduled_and_started();
            let mut initial = FanoutWorkflow::default();
            initial.activate(manager(&start).get_next_activation().unwrap());
            let mut paths = vec![(initial, vec![], 0)];
            let mut plans = vec![];
            // Enumerate every legal completion order and activation partition, including expired
            // completing before, between, or after the remaining work activities.
            while let Some((workflow, batches, work_done)) = paths.pop() {
                if workflow.finished {
                    plans.push(batches);
                    continue;
                }
                for size in 1..=workflow.outstanding.len() {
                    for batch in workflow.outstanding.keys().copied().permutations(size) {
                        let work = batch
                            .iter()
                            .copied()
                            .filter(|seq| *seq <= 3)
                            .collect::<Vec<_>>();
                        if work != work_order[work_done..work_done + work.len()] {
                            continue;
                        }
                        let mut next = workflow.clone();
                        next.activate(WorkflowActivation {
                            jobs: batch
                                .iter()
                                .map(|seq| {
                                    Variant::ResolveActivity(ResolveActivity {
                                        seq: *seq,
                                        is_local: true,
                                        result: Some(ActivityResolution {
                                            status: Some(activity_resolution::Status::Completed(
                                                Success {
                                                    result: Some(
                                                        workflow.outstanding[seq].result(),
                                                    ),
                                                },
                                            )),
                                        }),
                                    })
                                    .into()
                                })
                                .collect(),
                            ..Default::default()
                        });
                        let mut batches = batches.clone();
                        batches.push(batch);
                        paths.push((next, batches, work_done + work.len()));
                    }
                }
            }

            for plan in plans {
                // Before incremental delivery, all three initial activities resolved together. Such
                // histories must remain replayable even though they have no activation index field.
                if legacy && plan[0].len() != 3 {
                    continue;
                }
                let mut live = manager(&start);
                let mut workflow = FanoutWorkflow::default();
                let commands = workflow.activate(live.get_next_activation().unwrap());
                live.push_commands_and_iterate(commands).unwrap();
                for batch in &plan {
                    live.drain_queued_local_activities();
                    for seq in batch {
                        live.notify_of_local_result(LocalResolution::LocalActivity(
                            LocalActivityResolution {
                                seq: *seq,
                                result: LocalActivityExecutionResult::Completed(Success {
                                    result: Some(workflow.outstanding[seq].result()),
                                }),
                                runtime: Duration::ZERO,
                                attempt: 1,
                                backoff: None,
                                original_schedule_time: None,
                            },
                        ))
                        .unwrap();
                    }
                    let commands = workflow.activate(live.get_next_activation().unwrap());
                    live.push_commands_and_iterate(commands).unwrap();
                }
                assert!(workflow.finished);

                let mut history = start.clone();
                history.add_workflow_task_completed();
                for command in live.machines.get_commands() {
                    match command.attributes.unwrap() {
                        command::Attributes::RecordMarkerCommandAttributes(mut marker) => {
                            if legacy {
                                let data =
                                    &mut marker.details.get_mut("data").unwrap().payloads[0].data;
                                let mut json: serde_json::Value =
                                    serde_json::from_slice(data).unwrap();
                                json.as_object_mut().unwrap().remove("activation_index");
                                *data = serde_json::to_vec(&json).unwrap();
                            }
                            history.add(MarkerRecordedEventAttributes {
                                marker_name: marker.marker_name,
                                details: marker.details,
                                failure: marker.failure,
                                workflow_task_completed_event_id: 4,
                                ..Default::default()
                            });
                        }
                        command::Attributes::CompleteWorkflowExecutionCommandAttributes(_) => {
                            history.add_workflow_execution_completed();
                        }
                        unexpected => panic!("unexpected command: {unexpected:?}"),
                    }
                }

                let mut replay = manager(&history);
                let mut workflow = FanoutWorkflow::default();
                for _ in 0..=plan.len() {
                    let activation = replay.get_next_activation().unwrap();
                    assert!(!activation.jobs.is_empty(), "replay stalled for {plan:?}");
                    let commands = workflow.activate(activation);
                    replay.push_commands_and_iterate(commands).unwrap();
                    if workflow.finished {
                        break;
                    }
                }
                assert!(workflow.finished, "replay failed to finish for {plan:?}");
            }
        }

        #[rstest]
        #[case(true)]
        #[case(false)]
        #[test]
        fn chunking_mode_is_chosen_only_on_first_completion(
            #[case] sdk_metadata: bool,
            #[values(false, true)] already_completed_task: bool,
        ) {
            let mut history = TestHistoryBuilder::default();
            history.add_by_type(EventType::WorkflowExecutionStarted);
            if already_completed_task {
                history.add_full_wf_task();
                history.add_we_signaled("start", vec![]);
            }
            history.add_workflow_task_scheduled_and_started();
            let mut live = WorkflowManager::new(RunBasics {
                worker_config: test_worker_cfg().build().unwrap().into(),
                workflow_id: "chunking-mode".to_owned(),
                workflow_type: DEFAULT_WORKFLOW_TYPE.to_owned(),
                run_id: history.get_orig_run_id().to_owned(),
                history: history.get_full_history_info().unwrap().into(),
                metrics: MetricsContext::no_op(),
                capabilities: &Capabilities {
                    sdk_metadata,
                    ..Default::default()
                },
                sdk_name: "test",
                sdk_version: "test",
            });
            if already_completed_task {
                live.get_next_activation().unwrap();
                live.push_commands_and_iterate(vec![]).unwrap();
            }
            live.get_next_activation().unwrap();
            let mut workflow = FanoutWorkflow::default();
            live.push_commands_and_iterate(vec![workflow.schedule(Activity::Work(1))])
                .unwrap();
            live.drain_queued_local_activities();
            let flags = live
                .machines
                .get_metadata_for_wft_complete()
                .core_used_flags;
            assert_eq!(
                flags.contains(&(CoreInternalFlags::DisableWorkflowTaskChunking as u32)),
                !already_completed_task
                    && sdk_metadata
                    && cfg!(feature = "disable_workflow_task_chunking")
            );
        }

        #[rstest]
        fn unchunked_local_activity_heartbeats_do_not_activate_lang(
            #[values(false, true)] legacy_query_before_heartbeat: bool,
        ) {
            let mut history = TestHistoryBuilder::default();
            history.add_by_type(EventType::WorkflowExecutionStarted);
            history.add_workflow_task_scheduled_and_started();
            let mut live = manager(&history);
            live.get_next_activation().unwrap();
            live.push_commands_and_iterate(vec![]).unwrap();
            history.add_workflow_task_completed();
            history.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);

            history.add_we_signaled("start", vec![]);
            history.add_workflow_task_scheduled_and_started();
            let activation = live
                .new_work_from_server(history.get_one_wft(2).unwrap().into(), vec![], false)
                .unwrap();
            assert_matches!(activation.jobs[0].variant, Some(Variant::SignalWorkflow(_)));
            let mut workflow = FanoutWorkflow::default();
            live.push_commands_and_iterate(vec![workflow.schedule(Activity::Work(1))])
                .unwrap();
            live.drain_queued_local_activities();
            history.add_workflow_task_completed();

            history.add_workflow_task_scheduled_and_started();
            if legacy_query_before_heartbeat {
                let activation = live
                    .new_work_from_server(history.get_one_wft(3).unwrap().into(), vec![], true)
                    .unwrap();
                assert!(activation.jobs.is_empty());
                live.push_commands_and_iterate(vec![]).unwrap();
            }
            let activation = live
                .new_work_from_server(history.get_one_wft(3).unwrap().into(), vec![], false)
                .unwrap();
            assert!(activation.jobs.is_empty());
            assert!(!live.awaiting_activation_completion);
            live.push_commands_and_iterate(vec![]).unwrap();
            live.notify_of_local_result(LocalResolution::LocalActivity(LocalActivityResolution {
                seq: 1,
                result: LocalActivityExecutionResult::Completed(Success {
                    result: Some(Activity::Work(1).result()),
                }),
                runtime: Duration::ZERO,
                attempt: 1,
                backoff: None,
                original_schedule_time: None,
            }))
            .unwrap();
            let live_resolution = live.get_next_activation().unwrap();
            assert_matches!(
                live_resolution.jobs[0].variant,
                Some(Variant::ResolveActivity(_))
            );
            live.push_commands_and_iterate(vec![]).unwrap();

            history.add_workflow_task_completed();
            let completed_event_id = history.current_event_id();
            for command in live.machines.get_commands() {
                let command::Attributes::RecordMarkerCommandAttributes(marker) =
                    command.attributes.unwrap()
                else {
                    panic!("Expected a local activity marker");
                };
                history.add(MarkerRecordedEventAttributes {
                    marker_name: marker.marker_name,
                    details: marker.details,
                    failure: marker.failure,
                    workflow_task_completed_event_id: completed_event_id,
                    ..Default::default()
                });
            }
            history.add_workflow_task_scheduled_and_started();

            let mut replay = manager(&history);
            replay.get_next_activation().unwrap();
            replay.push_commands_and_iterate(vec![]).unwrap();
            let activation = replay.get_next_activation().unwrap();
            assert_matches!(activation.jobs[0].variant, Some(Variant::SignalWorkflow(_)));
            let mut workflow = FanoutWorkflow::default();
            replay
                .push_commands_and_iterate(vec![workflow.schedule(Activity::Work(1))])
                .unwrap();
            let replay_resolution = replay.get_next_activation().unwrap();
            assert_eq!(replay_resolution.jobs, live_resolution.jobs);
            replay.push_commands_and_iterate(vec![]).unwrap();
            let activation = replay.get_next_activation().unwrap();
            assert!(activation.jobs.is_empty());
            assert!(!replay.awaiting_activation_completion);
        }

        #[test]
        fn unchunked_held_la_resolutions_preserve_separate_activations() {
            let mut history = TestHistoryBuilder::default();
            history.add_by_type(EventType::WorkflowExecutionStarted);
            history.add_full_wf_task();
            history.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
            history.add_we_signaled("start", vec![]);
            history.add_full_wf_task();
            history.add_full_wf_task();
            for seq in 1..=2 {
                history.add_local_activity_marker(
                    seq,
                    &seq.to_string(),
                    Some("done".as_json_payload().unwrap()),
                    None,
                    |marker| marker.activation_index = Some(u64::from(seq)),
                );
            }
            history.add_workflow_task_scheduled_and_started();

            let mut replay = manager(&history);
            replay.get_next_activation().unwrap();
            replay.push_commands_and_iterate(vec![]).unwrap();
            let activation = replay.get_next_activation().unwrap();
            assert_matches!(activation.jobs[0].variant, Some(Variant::SignalWorkflow(_)));
            let commands = (1..=2)
                .map(|seq| {
                    let workflow_command::Variant::ScheduleLocalActivity(command) =
                        schedule_local_activity_cmd(
                            seq,
                            DEFAULT_ACTIVITY_TYPE,
                            ActivityCancellationType::TryCancel,
                            Duration::from_secs(10),
                        )
                    else {
                        unreachable!()
                    };
                    WFCommand::new(WFCommandVariant::AddLocalActivity(command))
                })
                .collect();
            replay.push_commands_and_iterate(commands).unwrap();
            for seq in 1..=2 {
                let activation = replay.get_next_activation().unwrap();
                assert_eq!(activation.jobs.len(), 1);
                assert_matches!(
                    &activation.jobs[0].variant,
                    Some(Variant::ResolveActivity(resolution)) if resolution.seq == seq
                );
                replay.push_commands_and_iterate(vec![]).unwrap();
            }
        }

        #[test]
        fn cancel_does_not_pull_resolution_from_later_activation() {
            let mut history = TestHistoryBuilder::default();
            history.add_by_type(EventType::WorkflowExecutionStarted);
            history.add_full_wf_task();
            for seq in 1..=3 {
                history.add_local_activity_marker(
                    seq,
                    &format!("work-{seq}"),
                    Some(Activity::Work(seq).result()),
                    None,
                    |data| data.activation_index = Some(u64::from(seq)),
                );
            }
            history.add_workflow_execution_completed();
            let mut replay = manager(&history);
            replay.get_next_activation().unwrap();
            let mut workflow = FanoutWorkflow::default();
            let commands = (1..=3)
                .map(|seq| {
                    let mut command = workflow.schedule(Activity::Work(seq));
                    if let WFCommandVariant::AddLocalActivity(activity) = &mut command.variant {
                        activity.cancellation_type =
                            ActivityCancellationType::WaitCancellationCompleted as i32;
                    }
                    command
                })
                .collect();
            replay.push_commands_and_iterate(commands).unwrap();
            for seq in 1..=3 {
                let activation = replay.get_next_activation().unwrap();
                assert_eq!(activation.jobs.len(), 1);
                assert_matches!(activation.jobs[0].variant.as_ref(),
                Some(Variant::ResolveActivity(result)) => assert_eq!(result.seq, seq));
                let commands = match seq {
                    1 => vec![WFCommand::new(
                        WFCommandVariant::RequestCancelLocalActivity(RequestCancelLocalActivity {
                            seq: 3,
                        }),
                    )],
                    3 => vec![WFCommand::new(WFCommandVariant::CompleteWorkflow(
                        Default::default(),
                    ))],
                    _ => vec![],
                };
                replay.push_commands_and_iterate(commands).unwrap();
            }
        }

        #[derive(Clone, Copy, Debug)]
        enum OnFirstResult {
            Nothing,
            CancelActivity,
            CancelLaThenActivity,
        }

        #[derive(Clone, Copy)]
        enum Step {
            Resolve(u32),
            Activate,
            /// Activates, resolving the LA while lang is still working on the activation.
            ActivateResolving(u32),
            /// Reports the WFT complete while LAs are still running.
            CompleteWft,
            /// Applies the WFT server issues after a heartbeat completion.
            NextWft {
                signal: bool,
            },
        }

        #[rstest]
        // Cancelling the never-sent regular activity resolves it immediately, in an activation
        // holding no LA results. LA 2 resolves afterwards, in its own activation, and replay must
        // not fold it into the cancellation's activation.
        #[case::activation_without_la_results(
            OnFirstResult::CancelActivity,
            vec![Step::Resolve(1), Step::Activate, Step::Activate, Step::Resolve(2), Step::Activate]
        )]
        // A TryCancel LA cancel resolves immediately, so live delivers LA 2's cancellation before
        // the regular activity's, matching command order. Replay must too.
        #[case::la_try_cancel_order(
            OnFirstResult::CancelLaThenActivity,
            vec![Step::Resolve(1), Step::Activate, Step::Activate]
        )]
        // LA 2 resolving while lang handles LA 1 must not jump ahead of the jobs produced by
        // lang's response, since replay can only apply its marker after that response.
        #[case::la_resolves_while_activation_outstanding(
            OnFirstResult::CancelActivity,
            vec![Step::Resolve(1), Step::ActivateResolving(2), Step::Activate]
        )]
        // A signal in the heartbeat WFT is delivered on its own before LA 2 resolves, so replay
        // must not merge LA 2 into it.
        #[case::heartbeat_signal_before_la(
            OnFirstResult::Nothing,
            vec![
                Step::Resolve(1),
                Step::Activate,
                Step::CompleteWft,
                Step::NextWft { signal: true },
                Step::Resolve(2),
                Step::Activate,
            ]
        )]
        // LA 2 resolving between the heartbeat completion and the next WFT belongs to that WFT's
        // first activation, after the WFT's own jobs, since that's where replay finds its marker.
        #[case::la_resolves_before_heartbeat_wft_with_signal(
            OnFirstResult::Nothing,
            vec![
                Step::Resolve(1),
                Step::Activate,
                Step::CompleteWft,
                Step::Resolve(2),
                Step::NextWft { signal: true },
            ]
        )]
        #[case::la_resolves_before_heartbeat_wft(
            OnFirstResult::Nothing,
            vec![
                Step::Resolve(1),
                Step::Activate,
                Step::CompleteWft,
                Step::Resolve(2),
                Step::NextWft { signal: false },
            ]
        )]
        fn replay_matches_live_activations(
            #[case] on_first_result: OnFirstResult,
            #[case] steps: Vec<Step>,
        ) {
            let mut history = TestHistoryBuilder::default();
            history.add_by_type(EventType::WorkflowExecutionStarted);
            history.add_workflow_task_scheduled_and_started();
            let mut live = manager(&history);
            let mut live_activations = vec![];
            let jobs = job_names(&live.get_next_activation().unwrap());
            live.push_commands_and_iterate(respond(on_first_result, &jobs))
                .unwrap();
            live_activations.push(jobs);
            let mut wft_number = 1;
            for step in steps {
                let activation = match step {
                    Step::Resolve(seq) => {
                        resolve(&mut live, seq);
                        continue;
                    }
                    Step::Activate | Step::ActivateResolving(_) => {
                        live.get_next_activation().unwrap()
                    }
                    Step::CompleteWft => {
                        record_wft_completion(&mut history, &live);
                        live.hold_local_resolutions_until_next_wft();
                        continue;
                    }
                    Step::NextWft { signal } => {
                        if signal {
                            history.add_we_signaled("signal", vec![]);
                        }
                        history.add_workflow_task_scheduled_and_started();
                        wft_number += 1;
                        let activation = live
                            .new_work_from_server(
                                history.get_one_wft(wft_number).unwrap().into(),
                                vec![],
                                false,
                            )
                            .unwrap();
                        if activation.jobs.is_empty() {
                            continue;
                        }
                        activation
                    }
                };
                let jobs = job_names(&activation);
                if let Step::ActivateResolving(seq) = step {
                    resolve(&mut live, seq);
                }
                live.push_commands_and_iterate(respond(on_first_result, &jobs))
                    .unwrap();
                live_activations.push(jobs);
            }
            record_wft_completion(&mut history, &live);

            let replay_activations = replay(&history, |activation| {
                respond(on_first_result, &job_names(activation))
            })
            .unwrap();
            assert_eq!(replay_activations, live_activations);
        }

        /// Histories recorded by the scenarios of `local_activity_fanout_replay` and
        /// `replay_matches_live_activations` on Core before markers carried activation indices
        /// (commit 0eb03f213), paired with the activations that Core produced when replaying them.
        /// Histories it could not replay are omitted. Replaying the rest must not change, or
        /// existing workflows could start failing with nondeterminism errors.
        fn histories_without_activation_indices() -> Vec<Gold> {
            let golds: Vec<serde_json::Value> = serde_json::from_str(include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/histories/la_replay_without_activation_index.json"
            )))
            .unwrap();
            let mut histories = &include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/histories/la_replay_without_activation_index.bin"
            ))[..];
            let golds = golds
                .into_iter()
                .map(|gold| {
                    let history = History::decode_length_delimited(&mut histories).unwrap();
                    Gold {
                        name: gold["name"].as_str().unwrap().to_owned(),
                        workflow: gold["workflow"].as_str().unwrap().to_owned(),
                        events: history.events,
                        activations: serde_json::from_value(gold["activations"].clone()).unwrap(),
                    }
                })
                .collect();
            assert!(histories.is_empty());
            golds
        }

        struct Gold {
            name: String,
            /// `Fanout` for `FanoutWorkflow`, otherwise the `OnFirstResult` passed to `respond`.
            workflow: String,
            events: Vec<HistoryEvent>,
            activations: Vec<Vec<String>>,
        }

        fn on_first_result_named(name: &str) -> OnFirstResult {
            [
                OnFirstResult::Nothing,
                OnFirstResult::CancelActivity,
                OnFirstResult::CancelLaThenActivity,
            ]
            .into_iter()
            .find(|r| format!("{r:?}") == name)
            .unwrap()
        }

        #[test]
        fn histories_without_activation_indices_replay_unchanged() {
            for Gold {
                name,
                workflow,
                events,
                activations: expected,
            } in histories_without_activation_indices()
            {
                let history = TestHistoryBuilder::from_history(events);
                let activations = if workflow == "Fanout" {
                    let mut fanout = FanoutWorkflow::default();
                    replay(&history, |activation| fanout.activate(activation.clone()))
                } else {
                    let on_first_result = on_first_result_named(&workflow);
                    replay(&history, |activation| {
                        respond(on_first_result, &job_names(activation))
                    })
                };
                assert_eq!(activations.unwrap(), expected, "{name}");
            }
        }

        /// A worker running this Core picks up a workflow at its latest WFT, after an older Core
        /// recorded the earlier ones. The resulting history mixes markers with and without
        /// activation indices, and must replay the way it executed.
        #[test]
        fn histories_without_activation_indices_continue_and_replay() {
            let mut continued = 0;
            for Gold {
                name,
                workflow,
                events,
                ..
            } in histories_without_activation_indices()
            {
                let wft_starts = events
                    .iter()
                    .filter(|e| e.event_type() == EventType::WorkflowTaskStarted)
                    .map(|e| e.event_id)
                    .collect::<Vec<_>>();
                let [_, .., last_wft_started] = wft_starts[..] else {
                    continue;
                };
                let on_first_result = on_first_result_named(&workflow);
                let mut history = TestHistoryBuilder::from_history(
                    events
                        .into_iter()
                        .take_while(|e| e.event_id <= last_wft_started)
                        .collect(),
                );
                let mut live = manager(&history);
                let mut live_activations = vec![];
                loop {
                    let activation = live.get_next_activation().unwrap();
                    if activation.jobs.is_empty() {
                        let requested = live
                            .drain_queued_local_activities()
                            .into_iter()
                            .filter_map(|request| match request {
                                LocalActRequest::New(act) => Some(act.schedule_cmd.seq),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        if requested.is_empty() {
                            break;
                        }
                        for seq in requested {
                            resolve(&mut live, seq);
                        }
                        continue;
                    }
                    let jobs = job_names(&activation);
                    live.push_commands_and_iterate(respond(on_first_result, &jobs))
                        .unwrap();
                    live_activations.push(jobs);
                }
                record_wft_completion(&mut history, &live);
                assert!(live.machines.workflow_is_finished(), "{name}");

                let replay_activations = replay(&history, |activation| {
                    respond(on_first_result, &job_names(activation))
                })
                .unwrap();
                assert_eq!(replay_activations, live_activations, "{name}");
                continued += 1;
            }
            assert!(continued > 0);
        }

        fn job_names(activation: &WorkflowActivation) -> Vec<String> {
            activation
                .jobs
                .iter()
                .map(|job| match job.variant.as_ref().unwrap() {
                    Variant::InitializeWorkflow(_) => "init".to_owned(),
                    Variant::SignalWorkflow(_) => "signal".to_owned(),
                    Variant::ResolveActivity(r) if r.is_local => format!("la-{}", r.seq),
                    Variant::ResolveActivity(r) => format!("act-{}", r.seq),
                    unexpected => panic!("unexpected job: {unexpected:?}"),
                })
                .collect()
        }

        /// The workflow schedules LAs 1 and 2 plus regular activity 3, reacts to LA 1's result as
        /// directed, and completes once LA 2's result arrives.
        fn respond(on_first_result: OnFirstResult, jobs: &[String]) -> Vec<WFCommand> {
            let cancel_activity = || {
                WFCommand::new(WFCommandVariant::RequestCancelActivity(
                    RequestCancelActivity { seq: 3 },
                ))
            };
            match jobs {
                [init] if init == "init" => {
                    let mut commands = (1..=2)
                        .map(|seq| {
                            let workflow_command::Variant::ScheduleLocalActivity(command) =
                                schedule_local_activity_cmd(
                                    seq,
                                    &format!("la-{seq}"),
                                    ActivityCancellationType::TryCancel,
                                    Duration::from_secs(10),
                                )
                            else {
                                unreachable!()
                            };
                            WFCommand::new(WFCommandVariant::AddLocalActivity(command))
                        })
                        .collect::<Vec<_>>();
                    let workflow_command::Variant::ScheduleActivity(regular) =
                        schedule_activity_cmd(
                            3,
                            "q",
                            "act-3",
                            ActivityCancellationType::TryCancel,
                            Duration::from_secs(10),
                            Duration::from_secs(10),
                        )
                    else {
                        unreachable!()
                    };
                    commands.push(WFCommand::new(WFCommandVariant::AddActivity(regular)));
                    commands
                }
                [la] if la == "la-1" => match on_first_result {
                    OnFirstResult::Nothing => vec![],
                    OnFirstResult::CancelActivity => vec![cancel_activity()],
                    OnFirstResult::CancelLaThenActivity => vec![
                        WFCommand::new(WFCommandVariant::RequestCancelLocalActivity(
                            RequestCancelLocalActivity { seq: 2 },
                        )),
                        cancel_activity(),
                    ],
                },
                jobs if jobs.iter().any(|j| j == "la-2") => vec![WFCommand::new(
                    WFCommandVariant::CompleteWorkflow(Default::default()),
                )],
                _ => vec![],
            }
        }

        fn resolve(live: &mut WorkflowManager, seq: u32) {
            live.drain_queued_local_activities();
            live.notify_of_local_result(LocalResolution::LocalActivity(LocalActivityResolution {
                seq,
                result: LocalActivityExecutionResult::Completed(Success {
                    result: Some(seq.as_json_payload().unwrap()),
                }),
                runtime: Duration::ZERO,
                attempt: 1,
                backoff: None,
                original_schedule_time: None,
            }))
            .unwrap();
        }

        fn record_wft_completion(history: &mut TestHistoryBuilder, live: &WorkflowManager) {
            history.add_workflow_task_completed();
            let wft_completed_id = history.current_event_id();
            for command in live.machines.get_commands() {
                match command.attributes.unwrap() {
                    command::Attributes::RecordMarkerCommandAttributes(marker) => {
                        history.add(MarkerRecordedEventAttributes {
                            marker_name: marker.marker_name,
                            details: marker.details,
                            failure: marker.failure,
                            workflow_task_completed_event_id: wft_completed_id,
                            ..Default::default()
                        });
                    }
                    command::Attributes::ScheduleActivityTaskCommandAttributes(attrs) => {
                        history.add_activity_task_scheduled(attrs.activity_id);
                    }
                    command::Attributes::CompleteWorkflowExecutionCommandAttributes(_) => {
                        history.add_workflow_execution_completed();
                    }
                    unexpected => panic!("unexpected command: {unexpected:?}"),
                }
            }
        }

        /// Replays the history, returning the job names of each activation.
        fn replay(
            history: &TestHistoryBuilder,
            mut respond: impl FnMut(&WorkflowActivation) -> Vec<WFCommand>,
        ) -> Result<Vec<Vec<String>>, WFMachinesError> {
            let mut replay = manager(history);
            let mut activations = vec![];
            loop {
                let activation = replay.get_next_activation()?;
                if activation.jobs.is_empty() {
                    return Ok(activations);
                }
                replay.push_commands_and_iterate(respond(&activation))?;
                activations.push(job_names(&activation));
            }
        }
    }
}
