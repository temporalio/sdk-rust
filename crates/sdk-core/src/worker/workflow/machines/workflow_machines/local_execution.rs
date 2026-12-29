use super::{CommandAndMachine, MachineKey, Result, WorkflowMachines};
use crate::{
    LocalExecutionOptions,
    worker::{
        activities::{
            ActivitiesFromWFTsHandle,
            local_execution::{
                ActivityOutcome, AttemptCheckpoint, LocalExecutionAttempt, ResolvedAttempt,
                WakeWorkflow,
            },
        },
        workflow::{CommandAnnotations, CommandID, WFMachinesError, nondeterminism},
    },
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::{
    TaskToken,
    coresdk::{
        activity_result::{self as ar, ActivityResolution, Success, activity_resolution},
        common::VersioningIntent,
        workflow_activation::{FireTimer, ResolveActivity},
        workflow_commands::ScheduleActivity,
    },
    temporal::api::{
        command::v1::{
            Command, LocalExecutionActivityHandoff,
            LocalExecutionActivityResolvedCommandAttributes,
            LocalExecutionActivityScheduledCommandAttributes,
            LocalExecutionTimerFiredCommandAttributes, LocalExecutionTimerStartedCommandAttributes,
            command::Attributes as Cmd, local_execution_activity_handoff,
            local_execution_activity_resolved_command_attributes as resolved,
        },
        common::v1::{WorkflowExecution, WorkflowType},
        enums::v1::{CommandType, EventType},
        failure::v1::{Failure, failure::FailureInfo},
        history::v1::{HistoryEvent, history_event::Attributes as Hist},
        sdk::v1::workflow_task_completed_metadata::LocalExecutionActivation,
        workflowservice::v1::{
            PollActivityTaskQueueResponse,
            respond_workflow_task_completed_response::AdoptedActivityTask,
        },
    },
};
use tokio::task::JoinHandle;

pub(crate) struct LocalExecutionTask {
    policy: LocalExecutionOptions,
    earliest: Instant,
    server_start: SystemTime,
    deadline: Instant,
    wake: WakeWorkflow,
    deadline_wake: JoinHandle<()>,
    activities: Option<ActivitiesFromWFTsHandle>,
    pending: Vec<Pending>,
    activations: Vec<LocalExecutionActivation>,
    checkpoint_requested: bool,
}

enum Pending {
    Timer {
        key: MachineKey,
        seq: u32,
        at: Instant,
        wake: JoinHandle<()>,
    },
    Activity {
        key: MachineKey,
        seq: u32,
        id: String,
        attempt: Arc<LocalExecutionAttempt>,
        poll: Box<PollActivityTaskQueueResponse>,
    },
}

impl Drop for LocalExecutionTask {
    fn drop(&mut self) {
        self.deadline_wake.abort();
        for p in self.pending.drain(..) {
            match p {
                Pending::Timer { wake, .. } => wake.abort(),
                Pending::Activity { attempt, .. } => attempt.discard(),
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct LocalExecutionReport {
    adoptions: Vec<(String, Arc<LocalExecutionAttempt>)>,
}

impl LocalExecutionReport {
    /// Whether the completion hands off any running attempts that the server should adopt.
    pub(crate) fn has_adoptions(&self) -> bool {
        !self.adoptions.is_empty()
    }

    pub(crate) fn finish(&self, tasks: Vec<AdoptedActivityTask>) {
        for (id, attempt) in &self.adoptions {
            if let Some(token) = tasks
                .iter()
                .find(|t| &t.activity_id == id && !t.task_token.is_empty())
            {
                attempt.finish_adoption(Some(TaskToken::from(token.task_token.clone())));
            } else {
                attempt.discard();
            }
        }
    }
}

impl std::fmt::Debug for LocalExecutionReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalExecutionReport")
            .field("adoptions", &self.adoptions.len())
            .finish()
    }
}

impl Drop for LocalExecutionReport {
    fn drop(&mut self) {
        // This also covers completion failure and workflow closure with no adopted token.
        for (_, attempt) in &self.adoptions {
            attempt.abandon_adoption();
        }
    }
}

#[derive(Default)]
pub(super) struct LocalExecution {
    task: Option<LocalExecutionTask>,
    replay: VecDeque<ReplayBatch>,
    replay_cancels: HashSet<String>,
    /// Timers which the replaying task both started and canceled
    replay_timer_cancels: HashSet<u32>,
    delivered: HashSet<MachineKey>,
    inherited_dispatch_options: bool,
}

struct ReplayBatch {
    time: SystemTime,
    outcomes: Vec<ReplayOutcome>,
}

enum ReplayOutcome {
    Timer(u32),
    Activity {
        id: String,
        activity_type: String,
        outcome: ActivityOutcome,
    },
}

impl WorkflowMachines {
    pub(crate) fn start_local_execution_task(
        &mut self,
        policy: LocalExecutionOptions,
        earliest: Instant,
        server_start: SystemTime,
        timeout: Duration,
        wake: WakeWorkflow,
        activities: Option<ActivitiesFromWFTsHandle>,
    ) {
        if self.local_execution.task.is_some() || self.replaying || self.worker_config.replay_only {
            return;
        }
        let time_cap = timeout.mul_f64(0.8);
        let remaining = time_cap.saturating_sub(server_start.elapsed().unwrap_or_default());
        let deadline = Instant::now()
            + remaining.min(
                policy
                    .max_local_execution_time
                    .unwrap_or(time_cap)
                    .saturating_sub(earliest.elapsed()),
            );
        if deadline <= Instant::now() {
            return;
        }
        let notify = wake.clone();
        let deadline_wake = tokio::spawn(async move {
            tokio::time::sleep_until(deadline.into()).await;
            notify();
        });
        self.local_execution.task = Some(LocalExecutionTask {
            policy,
            earliest,
            server_start,
            deadline,
            wake,
            deadline_wake,
            activities,
            pending: Vec::new(),
            activations: Vec::new(),
            checkpoint_requested: false,
        });
    }

    pub(crate) fn discard_local_execution_task(&mut self) {
        self.local_execution.task = None;
    }

    fn local_execution_event_estimate(&self) -> usize {
        self.commands
            .iter()
            .chain(&self.current_wf_task_commands)
            .map(|c| match c.command.command_type() {
                CommandType::LocalExecutionActivityResolved => 2, // ActivityTaskStarted and terminal event
                _ => 1,
            })
            .sum()
    }

    fn can_start_local_execution(&self) -> bool {
        let Some(task) = &self.local_execution.task else {
            return false;
        };
        !self.replaying
            && !self.workflow_is_finished()
            && !task.checkpoint_requested
            && Instant::now() < task.deadline
            && task
                .policy
                .max_buffered_events
                .is_none_or(|max| self.local_execution_event_estimate() <= max)
            && self.outstanding_local_activity_count() == 0
    }

    pub(super) fn arm_local_timer(&mut self, key: MachineKey, seq: u32) {
        if !self.can_start_local_execution() {
            return;
        }
        let task = self.local_execution.task.as_mut().expect("checked");
        let Some(command) = self
            .current_wf_task_commands
            .back_mut()
            .map(|c| &mut c.command)
        else {
            return;
        };
        let Some(Cmd::StartTimerCommandAttributes(attrs)) = &command.attributes else {
            return;
        };
        let Some(timeout) = attrs
            .start_to_fire_timeout
            .and_then(|d| Duration::try_from(d).ok())
        else {
            return;
        };
        let now = Instant::now();
        let Some(at) = now.checked_add(timeout) else {
            return;
        };
        command.command_type = CommandType::LocalExecutionTimerStarted.into();
        command.attributes = Some(Cmd::LocalExecutionTimerStartedCommandAttributes(
            LocalExecutionTimerStartedCommandAttributes {
                timer: Some(attrs.clone()),
                start_time_offset: now.duration_since(task.earliest).try_into().ok(),
            },
        ));
        let wake = task.wake.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep_until(at.into()).await;
            wake();
        });
        task.pending.push(Pending::Timer {
            key,
            seq,
            at,
            wake: timer,
        });
    }

    pub(super) fn unsupported_local_execution_option(
        &self,
        attrs: &ScheduleActivity,
    ) -> Option<&'static str> {
        if attrs.priority.is_some() {
            Some("Activity priority or fairness")
        } else if attrs.versioning_intent != VersioningIntent::Unspecified as i32 {
            Some("an explicit Activity versioning intent")
        } else if !attrs.task_queue.is_empty() && attrs.task_queue != self.worker_config.task_queue
        {
            Some("an Activity Task Queue different from the Workflow Task Queue")
        } else {
            None
        }
    }

    pub(super) fn start_local_execution_activity(&mut self, key: MachineKey, seq: u32) {
        if !self.can_start_local_execution() || self.local_execution.inherited_dispatch_options {
            return;
        }
        if matches!(self.machine(key), super::Machines::ActivityMachine(m) if m.uses_abandon_cancellation())
        {
            return;
        }
        let task = self.local_execution.task.as_mut().expect("checked");
        let Some(activities) = task.activities.as_ref() else {
            return;
        };
        let Some(Cmd::ScheduleActivityTaskCommandAttributes(attrs)) = self
            .current_wf_task_commands
            .back()
            .and_then(|c| c.command.attributes.as_ref())
        else {
            return;
        };
        if !attrs.request_eager_execution {
            return;
        }
        let attempt = Arc::new(LocalExecutionAttempt::new(
            task.earliest,
            task.deadline,
            attrs,
            task.wake.clone(),
        ));
        let schedule_offset = Duration::try_from(attempt.schedule_offset()).expect("valid offset");
        let scheduled_time = Some((task.server_start + schedule_offset).into());
        let mut poll = PollActivityTaskQueueResponse {
            workflow_namespace: self.worker_config.namespace.clone(),
            workflow_type: Some(WorkflowType {
                name: self.workflow_type.clone(),
            }),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: self.workflow_id.clone(),
                run_id: self.run_id.clone(),
            }),
            activity_id: attrs.activity_id.clone(),
            activity_type: attrs.activity_type.clone(),
            header: attrs.header.clone(),
            input: attrs.input.clone(),
            scheduled_time,
            schedule_to_close_timeout: attrs.schedule_to_close_timeout,
            start_to_close_timeout: attrs.start_to_close_timeout,
            heartbeat_timeout: attrs.heartbeat_timeout,
            retry_policy: attrs.retry_policy.clone(),
            ..Default::default()
        };
        attempt.fill_poll(&mut poll, task.server_start);
        if activities.start_local_execution(poll.clone(), attempt.clone()) {
            task.pending.push(Pending::Activity {
                key,
                seq,
                id: attrs.activity_id.clone(),
                attempt,
                poll: Box::new(poll),
            });
        }
    }

    /// Returns true if nothing further needs to be done to cancel the timer.
    pub(super) fn cancel_local_execution_timer(
        &mut self,
        seq: u32,
        annotations: CommandAnnotations,
    ) -> Result<bool> {
        if let Some(task) = &mut self.local_execution.task
            && let Some(ix) = task
                .pending
                .iter()
                .position(|p| matches!(p, Pending::Timer { seq: s, .. } if *s == seq))
            && let Pending::Timer { wake, .. } = task.pending.remove(ix)
        {
            wake.abort();
        }
        let key = self.get_machine_key(CommandID::Timer(seq))?;
        if self.local_execution.delivered.contains(&key) {
            return Ok(true);
        }
        // A start which an earlier activation of this task already reported as armed must be
        // followed by a cancel, rather than removed as a never-sent command would be. Replay does
        // not arm timers, so it learns of this from history.
        let reported = self.commands.iter().any(|c| {
            c.machine == key && c.command.command_type() == CommandType::LocalExecutionTimerStarted
        });
        let replay_cancelling =
            self.replaying && self.local_execution.replay_timer_cancels.contains(&seq);
        if (reported || replay_cancelling)
            && let super::Machines::TimerMachine(machine) = self.machine_mut(key)
            && let Some(responses) = machine.cancel_before_start_recorded(annotations)?
        {
            self.process_machine_responses(key, responses)?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn cancel_local_execution_activity(
        &mut self,
        seq: u32,
        annotations: CommandAnnotations,
    ) -> Result<bool> {
        let key = self.get_machine_key(CommandID::Activity(seq))?;
        if self.local_execution.delivered.contains(&key) {
            return Ok(true);
        }
        let scheduled = self
            .commands
            .iter()
            .chain(&self.current_wf_task_commands)
            .find_map(|c| {
                if c.machine == key
                    && let Some(Cmd::ScheduleActivityTaskCommandAttributes(a)) =
                        &c.command.attributes
                {
                    Some(a.activity_id.as_str())
                } else {
                    None
                }
            });
        let replay_cancelling = self.replaying
            && scheduled.is_some_and(|id| self.local_execution.replay_cancels.contains(id));
        let mut local_cancelling = false;
        if let Some(task) = &mut self.local_execution.task
            && let Some(index) = task
                .pending
                .iter()
                .position(|p| matches!(p, Pending::Activity { key: k, .. } if *k == key))
            && let Pending::Activity { attempt, .. } = &task.pending[index]
        {
            local_cancelling = attempt.request_cancel();
            if local_cancelling {
                task.checkpoint_requested = true;
            } else {
                task.pending.remove(index);
            }
        }
        if !local_cancelling && !replay_cancelling {
            return Ok(false);
        }
        let already_requested = self
            .commands
            .iter()
            .chain(&self.current_wf_task_commands)
            .any(|c| {
                c.machine == key
                    && c.command.command_type() == CommandType::RequestCancelLocalExecutionActivity
            });
        if !already_requested
            && let super::Machines::ActivityMachine(machine) = self.machine_mut(key)
        {
            let responses = machine.request_cancel_before_schedule_recorded(annotations);
            self.process_machine_responses(key, responses)?;
        }
        Ok(true)
    }

    pub(crate) fn should_hold_local_execution(&self) -> bool {
        self.local_execution.task.as_ref().is_some_and(|task| {
            if task.pending.is_empty()
                || task.checkpoint_requested
                || self.workflow_is_finished()
                || Instant::now() >= task.deadline
            {
                return false;
            }
            if task.pending.iter().any(
                |p| matches!(p, Pending::Activity { attempt, .. } if attempt.requires_checkpoint()),
            ) {
                return false;
            }
            if task
                .policy
                .max_buffered_events
                .is_some_and(|max| self.local_execution_event_estimate() >= max)
            {
                return false;
            }
            !task.policy.disable_command_buffering
                || self.commands.iter().all(|c| match &c.command.attributes {
                    Some(Cmd::ScheduleActivityTaskCommandAttributes(_)) => task
                        .pending
                        .iter()
                        .any(|p| matches!(p, Pending::Activity { key, .. } if *key == c.machine)),
                    Some(
                        Cmd::LocalExecutionActivityScheduledCommandAttributes(_)
                        | Cmd::LocalExecutionActivityResolvedCommandAttributes(_)
                        | Cmd::LocalExecutionTimerStartedCommandAttributes(_)
                        | Cmd::LocalExecutionTimerCanceledCommandAttributes(_)
                        | Cmd::LocalExecutionTimerFiredCommandAttributes(_),
                    ) => true,
                    _ => false,
                })
        })
    }

    pub(crate) fn stop_waiting_for_local_execution(&mut self) {
        if let Some(task) = &mut self.local_execution.task {
            task.checkpoint_requested = true;
        }
    }

    pub(crate) fn has_local_execution_work(&self) -> bool {
        self.local_execution
            .task
            .as_ref()
            .is_some_and(|t| !t.pending.is_empty() || !t.activations.is_empty())
    }

    pub(crate) fn make_ready_local_execution_activation(&mut self) {
        if self.activation_needed() || !self.should_hold_local_execution() {
            return;
        }
        let task = self.local_execution.task.as_mut().expect("checked");
        let now = Instant::now();
        for entry in &mut task.pending {
            if let Pending::Activity { attempt, poll, .. } = entry
                && let Some(next) = attempt.next_attempt(now)
            {
                let next = Arc::new(next);
                next.fill_poll(poll, task.server_start);
                if !task
                    .activities
                    .as_ref()
                    .expect("local Activity dispatch")
                    .start_local_execution(poll.as_ref().clone(), next.clone())
                {
                    task.checkpoint_requested = true;
                    return;
                }
                *attempt = next;
            }
        }
        let mut ready = Vec::new();
        task.pending.retain(|entry| match entry {
            Pending::Timer { key, seq, at, .. } if now >= *at => {
                ready.push((*key, *seq, None));
                false
            }
            Pending::Activity {
                key,
                seq,
                id,
                attempt,
                poll,
            } => {
                if let Some(resolved) = attempt.take_outcome() {
                    let activity_type = poll
                        .activity_type
                        .as_ref()
                        .map(|t| t.name.clone())
                        .unwrap_or_default();
                    ready.push((
                        *key,
                        *seq,
                        Some((
                            id.clone(),
                            activity_type,
                            attempt.schedule_offset(),
                            resolved,
                        )),
                    ));
                    false
                } else {
                    true
                }
            }
            _ => true,
        });
        if ready.is_empty() {
            return;
        }
        let time = task.server_start + now.duration_since(task.earliest);
        let activation_index = Some(task.activations.len() as i32);
        let omit_inputs = task.policy.omit_completed_activity_inputs;
        let origin = task.earliest;
        let time = self.set_current_time(time);
        self.local_execution
            .task
            .as_mut()
            .expect("task held")
            .activations
            .push(LocalExecutionActivation {
                workflow_time: Some(time.into()),
            });
        for (key, seq, result) in ready {
            self.local_execution.delivered.insert(key);
            if let Some((id, activity_type, offset, resolved)) = result {
                let omit = omit_inputs && matches!(resolved.outcome, ActivityOutcome::Completed(_));
                self.make_local_schedule(key, offset, omit, None);
                let status = activity_status(activity_type, id.clone(), resolved.outcome.clone());
                self.commands.push_back(CommandAndMachine {
                    machine: key,
                    command: activity_resolved(id, resolved, origin, activation_index),
                });
                self.drive_me.send_job(activity_result(seq, status).into());
            } else {
                let command = Command {
                    activation_index,
                    ..Cmd::LocalExecutionTimerFiredCommandAttributes(
                        LocalExecutionTimerFiredCommandAttributes {
                            timer_id: seq.to_string(),
                            fire_time_offset: now.duration_since(origin).try_into().ok(),
                        },
                    )
                    .into()
                };
                self.commands.push_back(CommandAndMachine {
                    machine: key,
                    command,
                });
                self.drive_me.send_job(FireTimer { seq }.into());
            }
        }
    }

    fn make_local_schedule(
        &mut self,
        key: MachineKey,
        offset: prost_types::Duration,
        omit: bool,
        handoff: Option<LocalExecutionActivityHandoff>,
    ) {
        let command = &mut self
            .commands
            .iter_mut()
            .find(|c| c.machine == key)
            .expect("pending local schedule")
            .command;
        let Some(Cmd::ScheduleActivityTaskCommandAttributes(mut attrs)) = command.attributes.take()
        else {
            unreachable!("pending Activity has a normal schedule until it is reported")
        };
        attrs.request_eager_execution = false;
        if omit {
            attrs.input = None;
        }
        command.command_type = CommandType::LocalExecutionActivityScheduled.into();
        command.attributes = Some(Cmd::LocalExecutionActivityScheduledCommandAttributes(
            LocalExecutionActivityScheduledCommandAttributes {
                activity: Some(attrs),
                schedule_time_offset: Some(offset),
                handoff,
            },
        ));
    }

    pub(super) fn seal_local_execution(
        &mut self,
        metadata: &mut temporalio_common::protos::temporal::api::sdk::v1::WorkflowTaskCompletedMetadata,
    ) -> LocalExecutionReport {
        let mut report = LocalExecutionReport::default();
        let Some(mut task) = self.local_execution.task.take() else {
            return report;
        };
        metadata.local_execution_activations = std::mem::take(&mut task.activations);
        let terminating = self.workflow_is_finished();
        for entry in task.pending.drain(..) {
            match entry {
                Pending::Timer { wake, .. } => wake.abort(),
                Pending::Activity {
                    key, id, attempt, ..
                } => match attempt.checkpoint() {
                    AttemptCheckpoint::NotStarted => {}
                    AttemptCheckpoint::Resolved(resolved) => {
                        self.make_local_schedule(
                            key,
                            attempt.schedule_offset(),
                            task.policy.omit_completed_activity_inputs
                                && matches!(resolved.outcome, ActivityOutcome::Completed(_)),
                            None,
                        );
                        let command = activity_resolved(id, resolved, task.earliest, None);
                        let at = if terminating {
                            self.commands
                                .iter()
                                .position(|c| {
                                    matches!(
                                        c.command.command_type(),
                                        CommandType::CompleteWorkflowExecution
                                            | CommandType::FailWorkflowExecution
                                            | CommandType::CancelWorkflowExecution
                                            | CommandType::ContinueAsNewWorkflowExecution
                                    )
                                })
                                .unwrap_or(self.commands.len())
                        } else {
                            self.commands.len()
                        };
                        self.commands.insert(
                            at,
                            CommandAndMachine {
                                machine: key,
                                command,
                            },
                        );
                    }
                    AttemptCheckpoint::Running(snapshot) => {
                        let handoff = LocalExecutionActivityHandoff {
                            state: Some(local_execution_activity_handoff::State::Running(snapshot)),
                        };
                        self.make_local_schedule(
                            key,
                            attempt.schedule_offset(),
                            false,
                            Some(handoff),
                        );
                        report.adoptions.push((id, attempt));
                    }
                    AttemptCheckpoint::Backoff(backoff) => {
                        self.make_local_schedule(
                            key,
                            attempt.schedule_offset(),
                            false,
                            Some(LocalExecutionActivityHandoff {
                                state: Some(local_execution_activity_handoff::State::RetryBackoff(
                                    backoff,
                                )),
                            }),
                        );
                    }
                },
            }
        }
        report
    }
}

fn replay_batches(
    events: &[HistoryEvent],
    activations: &[LocalExecutionActivation],
) -> Result<VecDeque<ReplayBatch>> {
    let mut tagged = events
        .iter()
        .filter_map(|e| e.activation_index.map(|index| (index, e)))
        .peekable();
    let schedules = if activations.is_empty() {
        HashMap::new()
    } else {
        events
            .iter()
            .filter_map(|e| match &e.attributes {
                Some(Hist::ActivityTaskScheduledEventAttributes(a)) => Some((e.event_id, a)),
                _ => None,
            })
            .collect::<HashMap<_, _>>()
    };
    let mut batches = VecDeque::new();
    for (position, activation) in activations.iter().enumerate() {
        let index = position as i32;
        let time = activation
            .workflow_time
            .and_then(|t| t.try_into().ok())
            .ok_or_else(|| {
                nondeterminism!("Local execution activation {index} is missing its workflow time")
            })?;
        let mut outcomes = Vec::new();
        while let Some((_, event)) = tagged.next_if(|(recorded, _)| *recorded == index) {
            let event_id = event.event_id;
            let outcome = match &event.attributes {
                Some(Hist::TimerFiredEventAttributes(e)) => {
                    ReplayOutcome::Timer(e.timer_id.parse().map_err(|_| {
                        nondeterminism!("Recorded local timer has invalid timer ID {}", e.timer_id)
                    })?)
                }
                attrs => {
                    let (scheduled_id, outcome) = match attrs {
                        Some(Hist::ActivityTaskCompletedEventAttributes(a)) => {
                            let result = a.result.clone().map(TryInto::try_into).transpose().map_err(|_| {
                                nondeterminism!("Local Activity result {event_id} has invalid result payloads")
                            })?;
                            (a.scheduled_event_id, ActivityOutcome::Completed(result))
                        }
                        Some(Hist::ActivityTaskFailedEventAttributes(a)) => (
                            a.scheduled_event_id,
                            ActivityOutcome::Failed(
                                Box::new(a.failure.clone().unwrap_or_default()),
                                a.retry_state(),
                            ),
                        ),
                        Some(Hist::ActivityTaskTimedOutEventAttributes(a)) => (
                            a.scheduled_event_id,
                            ActivityOutcome::Failed(
                                Box::new(a.failure.clone().unwrap_or_default()),
                                a.retry_state(),
                            ),
                        ),
                        Some(Hist::ActivityTaskCanceledEventAttributes(a)) => (
                            a.scheduled_event_id,
                            ActivityOutcome::cancelled(a.details.clone()),
                        ),
                        _ => {
                            return Err(nondeterminism!(
                                "Local execution activation refers to an unsupported outcome event {event_id}"
                            ));
                        }
                    };
                    let schedule = schedules.get(&scheduled_id).ok_or_else(|| {
                        nondeterminism!(
                            "Local Activity result {event_id} has no schedule in the same task"
                        )
                    })?;
                    ReplayOutcome::Activity {
                        id: schedule.activity_id.clone(),
                        activity_type: schedule
                            .activity_type
                            .as_ref()
                            .map(|t| t.name.clone())
                            .unwrap_or_default(),
                        outcome,
                    }
                }
            };
            outcomes.push(outcome);
        }
        if outcomes.is_empty() {
            return Err(nondeterminism!(
                "Local execution activation {index} has no outcomes in delivery order"
            ));
        }
        batches.push_back(ReplayBatch { time, outcomes });
    }
    if let Some((index, event)) = tagged.next() {
        return Err(nondeterminism!(
            "Unexpected local execution activation index {index} on outcome event {}",
            event.event_id
        ));
    }
    Ok(batches)
}

impl LocalExecution {
    pub(super) fn update_workflow_priority(
        &mut self,
        priority: &temporalio_common::protos::temporal::api::common::v1::Priority,
    ) {
        self.inherited_dispatch_options = priority.priority_key != 0
            || !priority.fairness_key.is_empty()
            || priority.fairness_weight != 0.0;
    }

    pub(super) fn load_replay(&mut self, next: &[HistoryEvent], started_id: i64) -> Result<()> {
        self.replay.clear();
        self.replay_cancels.clear();
        self.replay_timer_cancels.clear();
        let Some((position, completed)) =
            next.iter()
                .enumerate()
                .find_map(|(i, e)| match &e.attributes {
                    Some(Hist::WorkflowTaskCompletedEventAttributes(a))
                        if a.started_event_id == started_id =>
                    {
                        Some((i, a))
                    }
                    _ => None,
                })
        else {
            return Ok(());
        };
        let completed_id = next[position].event_id;
        let outcomes = &next[position + 1..];
        let end = outcomes
            .iter()
            .position(|e| e.event_type() == EventType::WorkflowTaskCompleted)
            .unwrap_or(outcomes.len());
        self.replay = replay_batches(
            &outcomes[..end],
            completed
                .sdk_metadata
                .as_ref()
                .map_or(&[], |m| m.local_execution_activations.as_slice()),
        )?;
        for e in next {
            if let Some(Hist::ActivityTaskCancelRequestedEventAttributes(request)) = &e.attributes
                && request.workflow_task_completed_event_id == completed_id
                && let Some(schedule) = next
                    .iter()
                    .find(|e| e.event_id == request.scheduled_event_id)
                && let Some(Hist::ActivityTaskScheduledEventAttributes(a)) = &schedule.attributes
            {
                self.replay_cancels.insert(a.activity_id.clone());
            }
            if let Some(Hist::TimerCanceledEventAttributes(canceled)) = &e.attributes
                && canceled.workflow_task_completed_event_id == completed_id
                && next.iter().any(|started| {
                    started.event_id == canceled.started_event_id
                        && matches!(
                            &started.attributes,
                            Some(Hist::TimerStartedEventAttributes(a))
                                if a.workflow_task_completed_event_id == completed_id
                        )
                })
                && let Ok(seq) = canceled.timer_id.parse()
            {
                self.replay_timer_cancels.insert(seq);
            }
        }
        Ok(())
    }
}

impl WorkflowMachines {
    pub(super) fn apply_local_execution_replay_if_idle(&mut self) -> Result<()> {
        if self.activation_needed() {
            return Ok(());
        }
        let Some(batch) = self.local_execution.replay.pop_front() else {
            return Ok(());
        };
        self.set_current_time(batch.time);
        for outcome in batch.outcomes {
            let key = match outcome {
                ReplayOutcome::Timer(seq) => {
                    let key = self.get_machine_key(CommandID::Timer(seq))?;
                    self.drive_me.send_job(FireTimer { seq }.into());
                    key
                }
                ReplayOutcome::Activity {
                    id,
                    activity_type,
                    outcome,
                } => {
                    let key = self
                        .commands
                        .iter()
                        .find_map(|c| match &c.command.attributes {
                            Some(Cmd::ScheduleActivityTaskCommandAttributes(a))
                                if a.activity_id == id
                                    && !self.local_execution.delivered.contains(&c.machine) =>
                            {
                                Some(c.machine)
                            }
                            _ => None,
                        })
                        .ok_or_else(|| {
                            nondeterminism!("Missing schedule for recorded local Activity {id}")
                        })?;
                    let seq = match self.machine(key) {
                        super::Machines::ActivityMachine(m) => m.seq(),
                        _ => {
                            return Err(nondeterminism!(
                                "Recorded local Activity {id} has the wrong machine"
                            ));
                        }
                    };
                    self.drive_me.send_job(
                        activity_result(seq, activity_status(activity_type, id, outcome)).into(),
                    );
                    key
                }
            };
            self.local_execution.delivered.insert(key);
        }
        Ok(())
    }

    pub(super) fn already_delivered_local_outcome(
        &mut self,
        key: MachineKey,
        event: EventType,
    ) -> bool {
        matches!(
            event,
            EventType::ActivityTaskCompleted
                | EventType::ActivityTaskFailed
                | EventType::ActivityTaskTimedOut
                | EventType::ActivityTaskCanceled
                | EventType::TimerFired
        ) && self.local_execution.delivered.remove(&key)
    }
}

pub(super) fn local_execution_report_only(command: CommandType) -> bool {
    matches!(
        command,
        CommandType::LocalExecutionActivityResolved | CommandType::LocalExecutionTimerFired
    )
}

fn activity_resolved(
    id: String,
    resolved: ResolvedAttempt,
    origin: Instant,
    activation_index: Option<i32>,
) -> Command {
    Command {
        activation_index,
        ..Cmd::LocalExecutionActivityResolvedCommandAttributes(
            LocalExecutionActivityResolvedCommandAttributes {
                activity_id: id,
                last_attempt: Some(resolved.attempt),
                resolution_time_offset: resolved.finished.duration_since(origin).try_into().ok(),
                outcome: Some(match resolved.outcome {
                    ActivityOutcome::Completed(result) => {
                        resolved::Outcome::Completed(resolved::Completed {
                            result: result.map(Into::into),
                        })
                    }
                    ActivityOutcome::Failed(failure, retry_state) => {
                        resolved::Outcome::Failed(resolved::Failed {
                            failure: Some(*failure),
                            retry_state: retry_state as i32,
                        })
                    }
                }),
            },
        )
        .into()
    }
}

fn activity_status(
    activity_type: String,
    id: String,
    outcome: ActivityOutcome,
) -> activity_resolution::Status {
    match outcome {
        ActivityOutcome::Completed(result) => {
            activity_resolution::Status::Completed(Success { result })
        }
        ActivityOutcome::Failed(cause, retry_state) => {
            let (message, cancelled) = match cause.failure_info {
                Some(FailureInfo::CanceledFailureInfo(_)) => ("Activity cancelled", true),
                Some(FailureInfo::TimeoutFailureInfo(_)) => ("Activity task timed out", false),
                _ => ("Activity task failed", false),
            };
            let failure = Failure {
                message: message.to_owned(),
                cause: Some(cause),
                // Event IDs and the server's identity aren't available on the live activation.
                failure_info: Some(super::super::activity_state_machine::activity_fail_info(
                    activity_type,
                    id,
                    None,
                    retry_state,
                    0,
                    0,
                )),
                ..Default::default()
            };
            if cancelled {
                activity_resolution::Status::Cancelled(ar::Cancellation {
                    failure: Some(failure),
                })
            } else {
                activity_resolution::Status::Failed(ar::Failure {
                    failure: Some(failure),
                    ..Default::default()
                })
            }
        }
    }
}

fn activity_result(seq: u32, status: activity_resolution::Status) -> ResolveActivity {
    ResolveActivity {
        seq,
        is_local: false,
        result: Some(ActivityResolution {
            status: Some(status),
        }),
    }
}
