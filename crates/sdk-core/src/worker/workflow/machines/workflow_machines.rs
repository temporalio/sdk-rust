mod local_acts;
mod stream_reads;

use super::{
    Machines, NewMachineWithCommand, TemporalStateMachine,
    cancel_external_state_machine::new_external_cancel,
    cancel_workflow_state_machine::cancel_workflow,
    complete_workflow_state_machine::complete_workflow,
    continue_as_new_workflow_state_machine::continue_as_new,
    fail_workflow_state_machine::fail_workflow, local_activity_state_machine::new_local_activity,
    patch_state_machine::has_change, signal_external_state_machine::new_external_signal,
    timer_state_machine::new_timer, upsert_search_attributes_state_machine::upsert_search_attrs,
    workflow_machines::local_acts::LocalActivityData,
    workflow_task_state_machine::WorkflowTaskMachine,
};
use crate::{
    WorkerConfig,
    abstractions::dbg_panic,
    internal_flags::{CoreInternalFlags, InternalFlags},
    protosext::{
        CompleteLocalActivityData, HistoryEventExt, ValidScheduleLA,
        protocol_messages::{IncomingProtocolMessage, IncomingProtocolMessageBody},
    },
    telemetry::{VecDisplayer, metrics::MetricsContext},
    worker::{
        ExecutingLAId, LocalActRequest, LocalActivityExecutionResult, LocalActivityResolution,
        workflow::{
            CommandAnnotations, CommandID, DrivenWorkflow, HistoryUpdate, InternalFlagsRef,
            LocalResolution, OutgoingJob, ProtoCommandExt, RunBasics, WFCommand, WFCommandVariant,
            WFMachinesError, WorkflowStartedInfo,
            activation_order::{ActivationOrder, LocalResultSlot},
            fatal,
            history_update::NextWFT,
            machines::{
                HistEventData,
                activity_state_machine::ActivityMachine,
                child_workflow_state_machine::ChildWorkflowMachine,
                modify_workflow_properties_state_machine::modify_workflow_properties,
                nexus_operation_state_machine::NexusOperationMachine,
                stream_flush_state_machine::{KnownFlush, StreamFlushMachine, new_stream_flush},
                stream_marker_state_machine::{stream_marker, stream_read_marker},
                update_state_machine::{REJECTION_TYPE_URL, UpdateMachine},
                upsert_search_attributes_state_machine::upsert_search_attrs_internal,
            },
            nondeterminism,
            streams::{
                PeekedMarker, StreamEffect, StreamKey, StreamResolution, WAKE_UPDATE,
                WorkflowStreamState, WorkflowTask, key as stream_key,
                manager::{Outcome, StreamCall},
                peeked_marker, peeked_read_marker,
            },
        },
    },
};
use anyhow::Context;
use siphasher::sip::SipHasher13;
use slotmap::{SlotMap, SparseSecondaryMap};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    convert::TryInto,
    fmt,
    hash::{Hash, Hasher},
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::{
    protos::{
        VERSION_SEARCH_ATTR_KEY,
        coresdk::{
            common::{LocalActivityOrigin, NamespacedWorkflowExecution, VersioningIntent},
            external_data::{StreamFailure, StreamFlushMarkerData, StreamReadMarkerData},
            workflow_activation::{
                self, NotifyHasPatch, UpdateRandomSeed, WorkflowActivation, workflow_activation_job,
            },
            workflow_commands::{ContinueAsNewWorkflowExecution, UpdateResponse, update_response},
        },
        temporal::api::{
            command::v1::{Command as ProtoCommand, command::Attributes as ProtoCmdAttrs},
            common::v1::SearchAttributes,
            enums::v1::EventType,
            failure::v1::Failure,
            history::v1::{HistoryEvent, history_event},
            protocol::v1::{Message as ProtocolMessage, message::SequencingId},
            sdk::v1::WorkflowTaskCompletedMetadata,
        },
    },
    worker::WorkerDeploymentVersion,
};

type Result<T, E = WFMachinesError> = std::result::Result<T, E>;

slotmap::new_key_type! { struct MachineKey; }

/// The maximum number of failed workflow tasks in a local activity start.
const MAX_FAILED_WFTS: usize = 100;

/// One workflow task attempt, from its scheduled and started events.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WftAttempt {
    scheduled_event_id: i64,
    pub(crate) started_event_id: i64,
    pub(crate) attempt: u32,
    pub(crate) started_time: Option<SystemTime>,
}

/// Handles all the logic for driving a workflow. It orchestrates many state machines that together
/// comprise the logic of an executing workflow. One instance will exist per currently executing
/// (or cached) workflow on the worker.
pub(crate) struct WorkflowMachines {
    /// The last recorded history we received from the server for this workflow run. This must be
    /// kept because the lang side polls & completes for every workflow task, but we do not need
    /// to poll the server that often during replay.
    last_history_from_server: HistoryUpdate,
    /// The started event ids of the run's failed and timed out workflow tasks.
    failed_wft_started_ids: BTreeSet<i64>,
    /// The newest workflow task in history. When its completed event comes, it becomes
    /// `completed_wft`.
    last_wft: WftAttempt,
    /// The newest workflow task that completed.
    completed_wft: Option<WftAttempt>,
    /// Protocol messages that have yet to be processed for the current WFT.
    protocol_msgs: Vec<IncomingProtocolMessage>,
    /// EventId of the last handled WorkflowTaskStarted event
    current_started_event_id: i64,
    /// The attempt from the last `WorkflowTaskScheduled` event.
    wft_attempt: i32,
    /// The event id of the next workflow task started event that the machines need to process.
    /// Eventually, this number should reach the started id in the latest history update, but
    /// we must incrementally apply the history while communicating with lang.
    next_started_event_id: i64,
    /// The event id of the most recent event processed. It's possible in some situations (ex legacy
    /// queries) to receive a history with no new workflow tasks. If the last history we processed
    /// also had no new tasks, we need a way to know not to apply the same events over again.
    pub(crate) last_processed_event: i64,
    /// True if the workflow is replaying from history
    pub(crate) replaying: bool,
    /// Legacy queries cannot produce commands, so catching up on their history must not cause any
    /// side effects, like dispatching LA requests.
    preparing_legacy_query: bool,
    /// Rejection-only tasks can be discarded, so they must not release LAs waiting on replay.
    update_only_task: bool,
    /// Workflow identifier
    pub(crate) workflow_id: String,
    /// Workflow type identifier. (Function name, class, etc)
    pub(crate) workflow_type: String,
    /// Identifies the current run
    pub(crate) run_id: String,
    /// Is set to true once we've seen the final event in workflow history, to avoid accidentally
    /// re-applying the final workflow task.
    pub(crate) have_seen_terminal_event: bool,
    /// The time the workflow execution began, as told by the WEStarted event
    workflow_start_time: Option<SystemTime>,
    /// The time the workflow execution finished, as determined by when the machines handled
    /// a terminal workflow command. If this is `Some`, you know the workflow is ended.
    workflow_end_time: Option<SystemTime>,
    /// The WFT start time if it has been established
    wft_start_time: Option<SystemTime>,
    /// The current workflow time if it has been established. This may differ from the WFT start
    /// time since local activities may advance the clock
    current_wf_time: Option<SystemTime>,
    /// The internal flags which have been seen so far during this run's execution and thus are
    /// usable during replay.
    observed_internal_flags: InternalFlagsRef,
    /// Set on each WFT started event, the most recent size of history in bytes
    history_size_bytes: u64,
    /// Set on each WFT started event
    continue_as_new_suggested: bool,
    /// Set on each WFT started event
    suggest_continue_as_new_reasons: Vec<i32>,
    /// Set on each WFT started event
    target_worker_deployment_version_changed: bool,
    /// Set if the current WFT is already complete and that completion event had legacy build-id
    /// or a deployment version in it. Will use an empty deployment name if it's legacy build-id.
    current_wft_deployment_info: Option<WorkerDeploymentVersion>,

    all_machines: SlotMap<MachineKey, Machines>,
    /// If a machine key is in this map, that machine was created internally by core, not as a
    /// command from lang.
    machine_is_core_created: SparseSecondaryMap<MachineKey, ()>,
    /// A mapping for accessing machines associated to a particular event, where the key is the id
    /// of the initiating event for that machine.
    machines_by_event_id: HashMap<i64, MachineKey>,
    /// A mapping for accessing machines that were created as a result of protocol messages. The
    /// key is the protocol's instance id.
    machines_by_protocol_instance_id: HashMap<String, MachineKey>,
    /// Maps command ids as created by workflow authors to their associated machines.
    id_to_machine: HashMap<CommandID, MachineKey>,

    /// The prepared commands, in the order of their History events. A reported command becomes
    /// `None` but stays queued until its event arrives.
    commands: VecDeque<CommandAndMachine<Option<ProtoCommand>>>,
    /// Commands generated by the currently processing workflow task, which will eventually be
    /// transferred to `commands` (and hence eventually sent to the server)
    current_wf_task_commands: VecDeque<CommandAndMachine>,
    /// Messages generated while processing the current workflow task, which will be sent in the
    /// next WFT response. Keyed by message id.
    message_outbox: VecDeque<ProtocolMessage>,
    /// The rejections of wakes from a Stream notifier. Unlike the messages in the outbox, they
    /// don't end the wait for Records.
    wake_rejections: Vec<ProtocolMessage>,
    /// The Timers that Workflow code started in the live Workflow Task.
    held_timers: HashMap<MachineKey, HeldTimer>,

    /// Information about patch markers we have already seen while replaying history
    encountered_patch_markers: HashMap<String, ChangeInfo>,

    /// Contains extra local-activity related data
    local_activity_data: LocalActivityData,
    /// The Stream state of the run. The machines keep it because they decide which activation
    /// delivers each flush result.
    streams: WorkflowStreamState,
    /// Maps the `seq` of each `FlushStream` that waits for its result to its machine.
    stream_flushes: BTreeMap<u32, MachineKey>,
    /// Maps the `seq` of each Stream subscription to its machine.
    stream_subscriptions: BTreeMap<u32, MachineKey>,
    /// Lets replay deliver each marker's result in the activation it was originally delivered in.
    activation_order: ActivationOrder,

    /// The workflow that is being driven by this instance of the machines
    drive_me: DrivenWorkflow,

    /// Metrics context
    pub(crate) metrics: MetricsContext,
    worker_config: Arc<WorkerConfig>,
}

/// A Timer whose command waits for the end of the Workflow Task.
struct HeldTimer {
    issued_at: Instant,
    time: Duration,
    /// The run had a Stream subscription while the command waited. Core shortens only such a Timer,
    /// so nothing changes for a run without reads.
    beside_read: bool,
}

#[derive(Debug)]
struct CommandAndMachine<C = ProtoCommand> {
    command: C,
    machine: MachineKey,
}

impl CommandAndMachine {
    fn prepared(self) -> CommandAndMachine<Option<ProtoCommand>> {
        CommandAndMachine {
            command: Some(self.command),
            machine: self.machine,
        }
    }
}

impl CommandAndMachine<Option<ProtoCommand>> {
    fn is_reportable(&self, machines: &SlotMap<MachineKey, Machines>) -> bool {
        self.command.is_some() && !machines[self.machine].is_final_state()
    }
}

impl fmt::Display for CommandAndMachine<Option<ProtoCommand>> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.command {
            Some(command) => write!(f, "Cmd&Machine({command})"),
            None => write!(f, "Cmd&Machine(reported, {:?})", self.machine),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ChangeInfo {
    created_command: bool,
}

/// Returned by [TemporalStateMachine]s when handling events
#[derive(Debug, derive_more::Display)]
#[must_use]
#[allow(clippy::large_enum_variant)]
pub(super) enum MachineResponse {
    #[display("PushWFJob({_0})")]
    PushWFJob(OutgoingJob),

    /// Pushes a new command into the list that will be sent to server once we respond with the
    /// workflow task completion
    IssueNewCommand(ProtoCommand),
    /// Pushes a new protocol message into the list that will be sent to server once we respond with
    /// the workflow task completion
    IssueNewMessage(ProtocolMessage),
    /// The machine requests the creation of another *different* machine. This acts as if lang
    /// had replied to the activation with a command, but we use a special set of IDs to avoid
    /// collisions. The requesting machine supplies the annotations, since it is the only thing
    /// that knows which lang command this one is being issued on behalf of.
    #[display("NewCoreOriginatedCommand({attrs:?})")]
    NewCoreOriginatedCommand {
        attrs: ProtoCmdAttrs,
        annotations: CommandAnnotations,
    },
    #[display("TriggerWFTaskStarted")]
    TriggerWFTaskStarted {
        task_started_event_id: i64,
        time: SystemTime,
    },
    #[display("UpdateRunIdOnWorkflowReset({run_id})")]
    UpdateRunIdOnWorkflowReset { run_id: String },

    /// Queue a local activity to be processed by the worker
    #[display("QueueLocalActivity")]
    QueueLocalActivity(ValidScheduleLA),
    /// Request cancellation of an executing local activity
    #[display("RequestCancelLocalActivity({_0})")]
    RequestCancelLocalActivity(u32),
    /// Indicates we are abandoning the indicated LA, so we can remove it from "outstanding" LAs
    /// and we will not try to WFT heartbeat because of it.
    #[display("AbandonLocalActivity({_0:?})")]
    AbandonLocalActivity(u32),

    /// Set the workflow time to the provided time
    #[display("UpdateWFTime({_0:?})")]
    UpdateWFTime(Option<SystemTime>),

    /// Changes the Stream state of the run
    #[display("Stream({_0:?})")]
    Stream(StreamEffect),
}

impl<T> From<T> for MachineResponse
where
    T: Into<workflow_activation_job::Variant>,
{
    fn from(v: T) -> Self {
        Self::PushWFJob(v.into().into())
    }
}

/// Helper macro for invoking cancels on machines
macro_rules! cancel_machine {
    ($self:expr, $cmd_id:expr, $machine_variant:ident, $cancel_method:ident $(, $args:expr )* $(,)?) => {{
        let m_key = $self.get_machine_key($cmd_id)?;
        let machine = if let Machines::$machine_variant(m) = $self.machine_mut(m_key) {
            m
        } else {
            return Err(nondeterminism!(
                "Machine was not a {} when it should have been during cancellation: {:?}",
                stringify!($machine_variant),
                $cmd_id
            ));
        };
        let machine_resps = machine.$cancel_method($($args),*)?;
        $self.process_machine_responses(m_key, machine_resps)?
    }};
}

impl WorkflowMachines {
    pub(crate) fn new(basics: RunBasics) -> Self {
        let replaying = basics.history.previous_wft_started_id > 0;
        let mut observed_internal_flags = InternalFlags::new(
            basics.capabilities,
            basics.sdk_name.to_owned(),
            basics.sdk_version.to_owned(),
        );
        // Peek ahead to determine used flags in the first WFT.
        if let Some(attrs) = basics.history.peek_next_wft_completed(0) {
            observed_internal_flags.add_from_complete(attrs);
        };
        let config = &basics.worker_config;
        let streams = WorkflowStreamState::new(
            &config.namespace,
            &basics.workflow_id,
            &basics.run_id,
            config.stream_runtimes.clone(),
        );
        Self {
            last_history_from_server: basics.history,
            failed_wft_started_ids: BTreeSet::new(),
            last_wft: WftAttempt::default(),
            completed_wft: None,
            protocol_msgs: vec![],
            workflow_id: basics.workflow_id,
            workflow_type: basics.workflow_type,
            run_id: basics.run_id,
            drive_me: DrivenWorkflow::default(),
            replaying,
            preparing_legacy_query: false,
            update_only_task: false,
            metrics: basics.metrics,
            // In an ideal world one could say ..Default::default() here and it'd still work.
            current_started_event_id: 0,
            wft_attempt: 0,
            next_started_event_id: 0,
            last_processed_event: 0,
            workflow_start_time: None,
            workflow_end_time: None,
            wft_start_time: None,
            current_wf_time: None,
            observed_internal_flags: Rc::new(RefCell::new(observed_internal_flags)),
            history_size_bytes: 0,
            continue_as_new_suggested: false,
            suggest_continue_as_new_reasons: Default::default(),
            target_worker_deployment_version_changed: false,
            current_wft_deployment_info: None,
            all_machines: Default::default(),
            machine_is_core_created: Default::default(),
            machines_by_event_id: Default::default(),
            machines_by_protocol_instance_id: Default::default(),
            id_to_machine: Default::default(),
            commands: Default::default(),
            current_wf_task_commands: Default::default(),
            message_outbox: Default::default(),
            wake_rejections: vec![],
            held_timers: HashMap::new(),
            encountered_patch_markers: Default::default(),
            local_activity_data: LocalActivityData::default(),
            streams,
            stream_flushes: BTreeMap::new(),
            stream_subscriptions: BTreeMap::new(),
            activation_order: Default::default(),
            have_seen_terminal_event: false,
            worker_config: basics.worker_config,
        }
    }

    /// Returns true if workflow has seen a terminal command
    pub(crate) const fn workflow_is_finished(&self) -> bool {
        self.workflow_end_time.is_some()
    }

    /// Returns the total time it took to execute the workflow. Returns `None` if workflow is
    /// incomplete, or time went backwards.
    pub(crate) fn total_runtime(&self) -> Option<Duration> {
        self.workflow_start_time
            .zip(self.workflow_end_time)
            .and_then(|(st, et)| et.duration_since(st).ok())
    }

    /// Must be called every time a new WFT is received
    pub(crate) fn new_work_from_server(
        &mut self,
        update: HistoryUpdate,
        protocol_messages: Vec<IncomingProtocolMessage>,
        preparing_legacy_query: bool,
    ) -> Result<()> {
        if !self.protocol_msgs.is_empty() {
            dbg_panic!("There are unprocessed protocol messages while receiving new work");
        }
        self.protocol_msgs = protocol_messages;
        self.preparing_legacy_query = preparing_legacy_query;
        self.update_only_task = false;
        self.new_history_from_server(update)?;
        Ok(())
    }

    /// Continues the current history with the next page fetched by this run's paginator. Unlike a
    /// new task's history, the page does not replace events that have not been applied yet.
    pub(crate) fn add_history_page(&mut self, update: HistoryUpdate) {
        self.note_wft_events(update.get_events());
        self.last_history_from_server.extend_with_next_page(update);
    }

    fn new_history_from_server(&mut self, mut update: HistoryUpdate) -> Result<()> {
        self.note_wft_events(update.get_events());
        update.chunking_disabled |= self.last_history_from_server.chunking_disabled;
        self.last_history_from_server = update;
        self.replaying = self.preparing_legacy_query
            || self.last_history_from_server.previous_wft_started_id > 0;
        self.apply_next_wft_from_history()?;
        Ok(())
    }

    /// Let this workflow know that something we've been waiting locally on has resolved, like a
    /// local activity or side effect
    ///
    /// Returns true if the resolution did anything. EX: If the activity is already canceled and
    /// used the TryCancel or Abandon modes, the resolution is uninteresting.
    pub(crate) fn local_resolution(&mut self, resolution: LocalResolution) -> Result<bool> {
        let mut result_important = true;
        match resolution {
            LocalResolution::LocalActivity(LocalActivityResolution {
                seq,
                result,
                runtime,
                attempt,
                backoff,
                original_schedule_time,
            }) => {
                let act_id = CommandID::LocalActivity(seq);
                let mk = self.get_machine_key(act_id)?;
                let slot = self.next_local_result_slot();
                let mach = self.machine_mut(mk);
                if let Machines::LocalActivityMachine(ref mut lam) = *mach {
                    let resps = lam.try_resolve(
                        result,
                        runtime,
                        attempt,
                        backoff,
                        original_schedule_time,
                        slot,
                    )?;
                    if resps.is_empty() {
                        result_important = false;
                    }
                    self.process_machine_responses(mk, resps)?;
                } else {
                    return Err(nondeterminism!(
                        "Command matching activity with seq num {seq} existed but was not a \
                        local activity!"
                    ));
                }
                self.local_activity_data.done_executing(seq);
            }
            LocalResolution::Stream(StreamResolution {
                outcome:
                    Outcome::Read {
                        seq,
                        call,
                        response,
                    },
                ..
            }) => self.stream_read_returned(seq, call, response)?,
            LocalResolution::Stream(StreamResolution {
                outcome: Outcome::ReadAgain { seq, records },
                ..
            }) => self.stream_records_read_again(seq, records)?,
            LocalResolution::Stream(resolution) => {
                if let Some((stream, failure)) = self.streams.resolved(resolution) {
                    self.resolve_stream_flushes(Some(&stream), failure)?;
                }
            }
        }
        Ok(result_important)
    }

    /// Returns the position of a live result among the Local Activity resolutions of the next
    /// activation. Core orders them as it receives them, so the position is the number of
    /// resolutions that already wait for that activation.
    fn next_result_position(&self) -> u32 {
        let queued = self
            .drive_me
            .peek_pending_jobs()
            .iter()
            .filter(|job| job.is_local_result())
            .count();
        u32::try_from(queued).unwrap_or(u32::MAX)
    }

    /// Returns the activation index and position of a Local Activity resolution.
    fn next_local_result_slot(&self) -> LocalResultSlot {
        LocalResultSlot {
            activation_index: self.activation_order.current_index(),
            sub_index: self.next_result_position(),
        }
    }

    /// Drain all queued local activities that need executing or cancellation
    pub(crate) fn drain_queued_local_activities(&mut self) -> Vec<LocalActRequest> {
        self.local_activity_data
            .take_all_reqs(&self.workflow_type, &self.workflow_id, &self.run_id)
    }

    /// Takes the Store calls to send to the run's tokio task, in command order.
    pub(crate) fn drain_stream_calls(&mut self) -> Vec<StreamCall> {
        self.streams.take_calls()
    }

    /// Returns the number of local activities we know we need to execute but have not yet finished
    pub(crate) fn outstanding_local_activity_count(&self) -> usize {
        self.local_activity_data.outstanding_la_count()
    }

    /// Returns the number of outstanding Local Activities and pending Stream flushes, plus one
    /// while the run holds appends for `max_pending_append_bytes`, and one while the Workflow Task
    /// waits for a Stream read. Each of them keeps the Workflow Task open.
    pub(crate) fn outstanding_local_work(&self) -> usize {
        self.other_local_work() + usize::from(self.stream_reads_hold_task())
    }

    /// Returns [`Self::outstanding_local_work`] without the Stream reads.
    pub(crate) fn other_local_work(&self) -> usize {
        let flushes = self.stream_flushes.values();
        let pending = flushes.filter(|mkey| self.stream_flush(**mkey).is_outstanding());
        self.outstanding_local_activity_count() + pending.count() + self.streams.outstanding()
    }

    pub(crate) fn streams(&self) -> &WorkflowStreamState {
        &self.streams
    }

    pub(crate) fn streams_mut(&mut self) -> &mut WorkflowStreamState {
        &mut self.streams
    }

    /// Returns true if the run has a pending append, a flush result to deliver or a subscription.
    pub(crate) fn has_stream_work(&self) -> bool {
        self.streams.pending_appends() > 0
            || self.queued_flush_results() > 0
            || self.has_stream_subscriptions()
    }

    /// Returns true if this run can start a Local Activity or call a Store. Replay Workers skip
    /// both even if History ends with an open Workflow Task that the machines treat as live.
    pub(crate) fn can_execute_local_work(&self) -> bool {
        !self.replaying && !self.update_only_task && !self.worker_config.replay_only
    }

    /// Returns the Workflow Task timeout of the run, if its History has one.
    fn workflow_task_timeout(&self) -> Option<Duration> {
        self.get_started_info()?.workflow_task_timeout
    }

    /// Returns start info for the workflow if it has started
    pub(crate) fn get_started_info(&self) -> Option<&WorkflowStartedInfo> {
        self.drive_me.get_started_info()
    }

    pub(crate) fn get_last_wft_started_id(&self) -> i64 {
        self.current_started_event_id
    }

    /// Returns true if the last History came with a legacy Query and ends in an open Workflow Task.
    ///
    /// Workflow code then handled the activations of that Workflow Task before its completion
    /// recorded any Stream marker.
    pub(crate) fn query_applied_open_task(&self) -> bool {
        let history = &self.last_history_from_server;
        history.wft_started_id == 0
            && history.previous_wft_started_id < self.current_started_event_id
    }

    pub(crate) fn failed_wft_started_ids(&self) -> Vec<i64> {
        self.failed_wft_started_ids.iter().copied().collect()
    }

    pub(crate) fn has_failed_wft(&self, started_event_id: i64) -> bool {
        self.failed_wft_started_ids.contains(&started_event_id)
    }

    pub(crate) fn completed_wft(&self) -> Option<WftAttempt> {
        self.completed_wft
    }

    /// Notes the failed and the completed workflow tasks. Keeps only the last `MAX_FAILED_WFTS`
    /// failed ids, so that the list stays small on a long run.
    fn note_wft_events(&mut self, events: &[HistoryEvent]) {
        for event in events {
            match &event.attributes {
                Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(a)) => {
                    self.last_wft = WftAttempt {
                        scheduled_event_id: event.event_id,
                        attempt: a.attempt.max(0) as u32,
                        ..Default::default()
                    };
                }
                Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(a))
                    if a.scheduled_event_id == self.last_wft.scheduled_event_id =>
                {
                    self.last_wft.started_event_id = event.event_id;
                    // This is the conversion of the poll response's started time, so the two
                    // are equal.
                    self.last_wft.started_time = event.event_time.and_then(|t| t.try_into().ok());
                }
                Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(a)) => {
                    let wft = self.last_wft;
                    let newer = self
                        .completed_wft
                        .is_none_or(|c| c.started_event_id < wft.started_event_id);
                    if a.scheduled_event_id == wft.scheduled_event_id
                        && wft.started_event_id > 0
                        && newer
                    {
                        self.completed_wft = Some(wft);
                    }
                }
                Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(a)) => {
                    self.note_failed_wft(a.scheduled_event_id);
                }
                Some(history_event::Attributes::WorkflowTaskTimedOutEventAttributes(a)) => {
                    self.note_failed_wft(a.scheduled_event_id);
                }
                _ => {}
            }
        }
    }

    /// Notes the task that failed or timed out, by the started event that history has for it. A
    /// task that timed out before it started dispatched no local activity, so it adds nothing.
    fn note_failed_wft(&mut self, scheduled_event_id: i64) {
        let wft = self.last_wft;
        if wft.scheduled_event_id != scheduled_event_id || wft.started_event_id == 0 {
            return;
        }
        self.failed_wft_started_ids.insert(wft.started_event_id);
        // Past the cap, the oldest id goes. That also drops an old id from a page that Core reads
        // again.
        if self.failed_wft_started_ids.len() > MAX_FAILED_WFTS {
            self.failed_wft_started_ids.pop_first();
        }
    }

    pub(crate) fn history_size_bytes(&self) -> u64 {
        self.history_size_bytes
    }

    pub(crate) fn preview_wft_response(&mut self) -> WFTResponsePreview<'_> {
        // The server can drop a Workflow Task that only a wake started, so a Local Activity that is
        // still waiting after a replay can't start in it. Core asks for another Workflow Task,
        // because nothing else might start one.
        let local_activity_waits = self.update_only_task
            && !self.wake_rejections.is_empty()
            && self.all_machines.values().any(|machine| {
                matches!(machine, Machines::LocalActivityMachine(lam)
                    if lam.will_accept_resolve_marker())
            });
        WFTResponsePreview {
            replaying: self.replaying,
            activation_needed: self.activation_needed() || self.streams.waits_for_recorded_reads(),
            have_seen_terminal_event: self.have_seen_terminal_event,
            have_pending_la_resolutions: self.has_pending_la_resolutions(),
            needs_replacement_task: !self.stream_flushes.is_empty()
                || self.queued_flush_results() > 0
                || self.streams.needs_next_task()
                || self.stream_reads_need_next_task()
                || local_activity_waits,
            me: self,
        }
    }

    /// Returns true if a completion now would have a command, a message or a Stream marker.
    fn has_output(&self) -> bool {
        self.has_reportable_commands()
            || !self.message_outbox.is_empty()
            || !self.wake_rejections.is_empty()
            || self.streams.needs_completion_markers()
            || self.has_read_marker()
    }

    /// Takes the prepared commands ready to send to the server. Their machine keys stay queued
    /// so the corresponding history events can still drive those machines.
    pub(crate) fn take_commands_for_report(&mut self) -> Vec<ProtoCommand> {
        (*self.observed_internal_flags)
            .borrow_mut()
            .write_legacy_flags();
        self.commands
            .iter_mut()
            .filter(|c| c.is_reportable(&self.all_machines))
            .filter_map(|c| c.command.take())
            .collect()
    }

    fn has_reportable_commands(&self) -> bool {
        self.commands
            .iter()
            .any(|c| c.is_reportable(&self.all_machines))
    }

    /// Returns the next activation that needs to be performed by the lang sdk. Things like unblock
    /// timer, etc. This does *not* cause any advancement of the state machines, it merely drains
    /// from the outgoing queue of activation jobs.
    ///
    /// The job list may be empty, in which case it is expected the caller handles what to do in a
    /// "no work" situation. Possibly, it may know about some work the machines don't, like queries.
    pub(crate) fn get_wf_activation(&mut self) -> WorkflowActivation {
        let jobs = if self.activation_needed() {
            self.drive_me.drain_jobs()
        } else {
            vec![]
        };
        // Deferred LA results can add ordinary workflow work after history application.
        if Self::has_non_update_jobs(&jobs) {
            self.update_only_task = false;
        }
        // Even though technically we may have satisfied all the criteria to be done with replay,
        // query only activations are always "replaying" to keep things sane.
        let all_query = jobs.iter().all(|j| {
            matches!(
                j.variant,
                workflow_activation_job::Variant::QueryWorkflow(_)
            )
        });
        self.activation_order.activation_emitted(all_query);
        let is_replaying = self.replaying || all_query;
        // Replayed history may have been produced by a worker that never saw lang flags from one of
        // this run's discarded completions, so replay must offer only what history recorded, as a
        // cold replay would. Queries never reach history and see the run as lang left it.
        let available_internal_flags = {
            let flags = (*self.observed_internal_flags).borrow();
            if self.replaying && !all_query {
                flags.all_lang().collect()
            } else {
                flags.all_lang_for_activation().collect()
            }
        };
        let deployment_version_for_current_task = if is_replaying {
            self.current_wft_deployment_info.clone()
        } else {
            self.current_wft_deployment_info = self.worker_config.computed_deployment_version();
            self.current_wft_deployment_info.clone()
        };
        WorkflowActivation {
            timestamp: self.current_wf_time.map(Into::into),
            is_replaying,
            run_id: self.run_id.clone(),
            history_length: self.last_processed_event as u32,
            jobs: jobs.into_iter().map(Into::into).collect(),
            available_internal_flags,
            history_size_bytes: self.history_size_bytes,
            continue_as_new_suggested: self.continue_as_new_suggested
                || self.streams.reads.suggests_continue_as_new,
            deployment_version_for_current_task: deployment_version_for_current_task
                .map(Into::into),
            last_sdk_version: (*self.observed_internal_flags)
                .borrow()
                .last_sdk_version()
                .unwrap_or_default()
                .to_owned(),
            suggest_continue_as_new_reasons: self.suggest_continue_as_new_reasons.clone(),
            target_worker_deployment_version_changed: self.target_worker_deployment_version_changed,
        }
    }

    pub(crate) fn activation_needed(&self) -> bool {
        if self.streams.waits_for_recorded_reads() {
            return false;
        }
        self.drive_me.peek_pending_jobs().iter().any(|job| {
            // Avoid sending activations containing only patch notifications: they exist only on
            // replay and would poll workflow routines when live execution did not. Keep them
            // queued until another job, such as an LA resolution, needs to activate lang.
            !self.last_history_from_server.chunking_disabled
                || !matches!(
                    job.variant,
                    workflow_activation_job::Variant::NotifyHasPatch(_)
                )
        })
    }

    fn has_non_update_jobs(jobs: &[OutgoingJob]) -> bool {
        jobs.iter().any(|job| {
            !matches!(&job.variant, workflow_activation_job::Variant::DoUpdate(update)
                if update.run_validator)
        })
    }

    pub(crate) fn has_pending_la_resolutions(&self) -> bool {
        self.drive_me
            .peek_pending_jobs()
            .iter()
            .any(|v| v.variant.is_local_activity_resolution())
    }

    pub(crate) fn get_metadata_for_wft_complete(&mut self) -> WorkflowTaskCompletedMetadata {
        // If this worker has a build ID and we're completing the task, we want to say our ID is the
        // current build ID, so that if we get a query before any new history, we properly can
        // report that our ID was the one used for the completion.
        self.current_wft_deployment_info = self.worker_config.computed_deployment_version();
        // The first completion turns chunking off when it can, even with no Stream command in this
        // Workflow Task.
        self.chunking_off();
        (*self.observed_internal_flags)
            .borrow_mut()
            .gather_for_wft_complete()
    }

    /// Returns true if this run has Workflow Task chunking off.
    ///
    /// It reads the mode that replay uses to split History into Workflow Tasks, so a replay
    /// rejects the same Stream commands as the first run. In the first Workflow Task of a new run,
    /// it also turns chunking off if this SDK and the server allow it.
    fn chunking_off(&self) -> bool {
        let first_task = cfg!(feature = "disable_workflow_task_chunking")
            && !self.replaying
            && self.last_history_from_server.previous_wft_started_id == 0;
        self.last_history_from_server.chunking_disabled
            || (first_task
                && self.try_use_flag(CoreInternalFlags::DisableWorkflowTaskChunking, true))
    }

    pub(crate) fn add_lang_used_flags(&self, flags: Vec<u32>) {
        (*self.observed_internal_flags)
            .borrow_mut()
            .add_lang_used(flags);
    }

    /// Pass `should_record = false` during replay to check history without adopting a new flag.
    pub(crate) fn try_use_flag(&self, flag: CoreInternalFlags, should_record: bool) -> bool {
        self.observed_internal_flags
            .borrow_mut()
            .try_use(flag, should_record)
    }

    /// Undo a speculative workflow task by resetting to a certain WFT Started ID. This can happen
    /// when an update request is rejected.
    pub(crate) fn reset_last_started_id(&mut self, id: i64) {
        debug!("Resetting back to event id {} due to speculative WFT", id);
        self.current_started_event_id = id;
        // We must reset the last event we "processed" to be after the last WFT we really completed
        // + any command events (since the SDK "processed" those when it emitted the commands). This
        // is also equal to what we just processed in the speculative task, minus two, since we
        // would've just handled the most recent WFT started event, and we need to drop that & the
        // schedule event just before it.
        self.last_processed_event -= 2;
        // Then, we have to drop any state machines (which should only be one workflow task machine)
        // we may have created when servicing the speculative task.
        let remove_these: Vec<_> = self
            .machines_by_event_id
            .extract_if(|mid, _| *mid > self.last_processed_event)
            .collect();
        for (_, mkey) in remove_these {
            self.all_machines.remove(mkey);
        }
    }

    /// Apply the language SDK's workflow commands and prepare the resulting commands for the server.
    pub(crate) fn iterate_machines(&mut self, results: Vec<WFCommand>) -> Result<()> {
        debug!(in_cmds = %results.display(), "wf bridge iteration fetch");
        if self.update_only_task {
            let accepts_update = results.iter().any(|cmd| {
                matches!(&cmd.variant, WFCommandVariant::UpdateResponse(response)
                    if matches!(response.response, Some(update_response::Response::Accepted(_))))
            });
            if accepts_update {
                self.update_only_task_goes_on()?;
            } else if results.iter().any(|cmd| {
                !matches!(
                    &cmd.variant,
                    WFCommandVariant::UpdateResponse(response)
                        if matches!(response.response, Some(update_response::Response::Rejected(_)))
                )
            }) {
                return Err(nondeterminism!(
                    "Update-only activation produced commands without accepting an update"
                ));
            }
        }
        self.handle_driven_results(results)?;
        self.apply_local_activity_peeked_resolutions(false)?;
        self.apply_peeked_stream_flushes()?;
        self.release_held_local_activity_resolutions_if_idle()?;
        // If the Store already wrote every append before a flush, the flush resolves after the
        // other commands of the completion, as if its result arrived from the Store.
        self.resolve_stream_flushes(None, None)?;
        self.prepare_commands()?;
        if self.workflow_is_finished()
            && let Some(rt) = self.total_runtime()
        {
            self.metrics.wf_e2e_latency(rt);
        }
        Ok(())
    }

    /// Makes a Workflow Task with only Updates a normal one, because the server can't drop it any
    /// more.
    fn update_only_task_goes_on(&mut self) -> Result<()> {
        self.update_only_task = false;
        // Start the held Stream commands first, so the appends to a Stream stay in order.
        if self.can_execute_local_work() {
            self.streams.start_unrecorded_operations()?;
            self.stream_flushes_go_live()?;
        }
        Ok(())
    }

    /// Returns true if machines are ready to apply the next WFT sequence, false if events will need
    /// to be fetched in order to create a complete update with the entire next WFT sequence.
    pub(crate) fn ready_to_apply_next_wft(&self) -> bool {
        !self.streams.waits_for_recorded_reads()
            && self
                .last_history_from_server
                .can_take_next_wft_sequence(self.current_started_event_id)
    }

    /// Apply the next (unapplied) entire workflow task from history to these machines. Will replay
    /// any events that need to be replayed until caught up to the newest WFT.
    pub(crate) fn apply_next_wft_from_history(&mut self) -> Result<usize> {
        // If we have already seen the terminal event for the entire workflow in a previous WFT,
        // then we don't need to do anything here, and in fact we need to avoid re-applying the
        // final WFT.
        if self.have_seen_terminal_event {
            // Replay clearly counts as done now, since we return here and never do anything else.
            self.replaying = self.preparing_legacy_query;
            return Ok(0);
        }

        // After lang handled a page, the run gets here again in the same Workflow Task. A wake from
        // the first time isn't a new one.
        let old_wakes = self.wake_rejections.len();
        let last_handled_wft_started_id = self.current_started_event_id;
        let (events, has_final_event) = match self
            .last_history_from_server
            .take_next_wft_sequence(last_handled_wft_started_id)
        {
            NextWFT::ReplayOver => (vec![], true),
            NextWFT::WFT(mut evts, has_final_event) => {
                // Do not re-process events we have already processed
                evts.retain(|e| e.event_id > self.last_processed_event);
                (evts, has_final_event)
            }
            NextWFT::NeedFetch => {
                return Err(fatal!(
                    "Need to fetch history events to continue applying workflow task, but this \
                     should be prevented ahead of time! This is a Core SDK bug."
                ));
            }
        };
        let num_events_to_process = events.len();
        if num_events_to_process > 0 {
            self.activation_order.start_task();
        }

        // Process any WFT completed events in the next sequence, as well as peek ahead to the
        // subsequent one to properly apply flags & any other data. Macro used to avoid self
        // double-borrow.
        macro_rules! apply_wft_complete_data {
            ($me:expr, $wtc:expr) => {{
                (*$me.observed_internal_flags)
                    .borrow_mut()
                    .add_from_complete($wtc);
                let mut combined_ver = WorkerDeploymentVersion::builder()
                    .deployment_name("")
                    .build_id("")
                    .build();
                #[allow(deprecated)]
                if let Some(bid) = $wtc.worker_version.as_ref().map(|wv| &wv.build_id) {
                    combined_ver.build_id = bid.to_string();
                }
                if !$wtc.worker_deployment_name.is_empty() {
                    combined_ver.deployment_name = $wtc.worker_deployment_name.clone();
                }
                #[allow(deprecated)]
                if !$wtc.worker_deployment_version.is_empty() {
                    if let Ok(ver) = $wtc.worker_deployment_version.parse() {
                        combined_ver = ver;
                    }
                }
                if let Some(dv) = $wtc.deployment_version.as_ref() {
                    combined_ver = dv.clone().into();
                }
                if !combined_ver.is_empty() {
                    $me.current_wft_deployment_info = Some(combined_ver);
                }
            }};
        }
        let mut peeked_events = events.iter().peekable();
        while let Some(event) = peeked_events.next() {
            if let Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(ref wtc)) =
                event.attributes
            {
                apply_wft_complete_data!(self, wtc);
            }
            if peeked_events.peek().is_none()
                && let Some(wtc) = self
                    .last_history_from_server
                    .peek_next_wft_completed(event.event_id)
            {
                apply_wft_complete_data!(self, wtc);
            }
        }

        // We're caught up on replay if there are no new events to process
        if events.is_empty() {
            self.replaying = self.preparing_legacy_query;
        }
        // Track if we were replaying before processing events. We only want to record replay
        // latency if we actually did replay work (i.e., started with replaying=true).
        let was_replaying = self.replaying;
        let replay_start = Instant::now();

        if let Some(last_event) = events.last()
            && last_event.event_type == EventType::WorkflowTaskStarted as i32
        {
            self.next_started_event_id = last_event.event_id;
        }

        // Replay creates the machines of the completion markers that lookahead found in this
        // batch, so each marker event has a command to match.
        if let Some(last) = events.last() {
            self.streams.recorded_reads_are_delivered()?;
            let markers = self
                .streams
                .take_peeked_markers(self.last_processed_event, last.event_id);
            for (marker, _) in &markers {
                if let PeekedMarker::Reads(data) = marker {
                    self.streams.reads.suggests_continue_as_new |= data.suggest_continue_as_new;
                }
            }
            let markers = markers.into_iter().map(|(marker, replayed)| match marker {
                PeekedMarker::Appends(data) => stream_marker(data, replayed),
                PeekedMarker::Reads(data) => stream_read_marker(&data),
            });
            self.add_completion_markers(markers)?;
        }

        let mut update_admitted_event_messages = HashMap::<String, IncomingProtocolMessage>::new();
        let mut do_handle_event = true;
        let mut history = events.into_iter().peekable();
        while let Some(event) = history.next() {
            let eid = event.event_id;
            if eid != self.last_processed_event + 1 {
                return Err(fatal!(
                    "History is out of order. Last processed event: {}, event id: {}",
                    self.last_processed_event,
                    eid
                ));
            }
            let next_event = history.peek();

            // This definition of replaying here is that we are no longer replaying as soon as we
            // see new events that have never been seen or produced by the SDK.
            //
            // Specifically, replay ends once we have seen any non-command event (IE: events that
            // aren't a result of something we produced in the SDK) on a WFT which has the final
            // event in history (meaning we are processing the most recent WFT and there are no
            // more subsequent WFTs). WFT Completed in this case does not count as a non-command
            // event, because that will typically show up as the first event in an incremental
            // history, and we want to ignore it and its associated commands since we "produced"
            // them.
            if self.replaying
                && !self.preparing_legacy_query
                && has_final_event
                && eid > self.last_history_from_server.previous_wft_started_id
                && event.event_type() != EventType::WorkflowTaskCompleted
                && !event.is_command_event()
            {
                // Replay is finished
                self.replaying = false;
            }

            if matches!(
                event.attributes,
                Some(history_event::Attributes::WorkflowExecutionUpdateAdmittedEventAttributes(_)),
            ) {
                // The server has sent a durable update admitted event: create the message that
                // would have been sent for a non-durable update request message.
                let msg = IncomingProtocolMessage::try_from(&event).context(
                    "Failed to create protocol message from WorkflowExecutionUpdateAdmittedEvent",
                )?;
                if self.replaying {
                    // Stash the message for use if the update request is accepted.
                    update_admitted_event_messages.insert(msg.protocol_instance_id.clone(), msg);
                } else {
                    // Use the message now.
                    self.protocol_msgs.push(msg);
                }
                do_handle_event = false;
            }

            // Process any messages that should be processed before the event we're about to handle
            let for_event_id = eid - 1;
            // Another thing to replace when `drain_filter` exists
            let mut processable_msgs = vec![];
            self.protocol_msgs = std::mem::take(&mut self.protocol_msgs)
                .into_iter()
                .filter_map(|x| {
                    if x.processable_after_event_id()
                        .is_some_and(|eid| eid <= for_event_id)
                    {
                        processable_msgs.push(x);
                        None
                    } else {
                        Some(x)
                    }
                })
                .collect();
            for msg in processable_msgs {
                self.handle_protocol_message(msg)?;
            }

            if do_handle_event {
                let eho = self.handle_event(
                    HistEventData {
                        event,
                        replaying: self.replaying,
                        current_task_is_last_in_history: has_final_event,
                    },
                    next_event,
                )?;
                if matches!(
                    eho,
                    EventHandlingOutcome::SkipEvent {
                        skip_next_event: true
                    }
                ) {
                    do_handle_event = false;
                }
            } else {
                do_handle_event = true;
            }
            self.last_processed_event = eid;
        }

        // Needed to delay mutation of self until after we've iterated over peeked events.
        #[allow(clippy::large_enum_variant)]
        enum DelayedAction {
            LocalActivityMarker(Box<CompleteLocalActivityData>),
            ProtocolMessage(IncomingProtocolMessage),
            StreamMarker(i64, StreamFlushMarkerData),
            StreamReadMarker(i64, StreamReadMarkerData),
        }
        let mut delayed_actions = vec![];
        // Scan through to the next WFT, searching for any patch / la markers, so that we can
        // pre-resolve them. This lookahead is necessary because we need these things to be already
        // resolved in the same activations they would have been resolved in during initial
        // execution. For example: If a workflow asks to run an LA and then waits on it, we will
        // write the completion marker at the end of that WFT (as a command). So, upon replay,
        // we need to lookahead and see that that LA is in fact resolved, so that we don't decide
        // to execute it anew when lang says it wants to run it.
        //
        // Alternatively, lookahead can seemingly be avoided if we were to consider the commands
        // that follow a WFT to be _part of_ that wft rather than the next one. That change might
        // make sense to do, and maybe simplifies things slightly, but is a substantial alteration.
        for e in self
            .last_history_from_server
            .peek_next_wft_sequence(last_handled_wft_started_id)
        {
            if let Some((patch_id, _)) = e.get_patch_marker_details() {
                self.encountered_patch_markers.insert(
                    patch_id.clone(),
                    ChangeInfo {
                        created_command: false,
                    },
                );
                // Found a patch marker
                self.drive_me.send_job(
                    workflow_activation_job::Variant::NotifyHasPatch(NotifyHasPatch { patch_id })
                        .into(),
                );
            } else if e.is_local_activity_marker() {
                if let Some(la_dat) = e.clone().into_local_activity_marker_details() {
                    delayed_actions.push(DelayedAction::LocalActivityMarker(Box::new(la_dat)));
                } else {
                    return Err(fatal!("Local activity marker was unparsable: {e:?}"));
                }
            } else if let Some(data) = peeked_marker(e) {
                let data = data?;
                delayed_actions.push(DelayedAction::StreamMarker(e.event_id, data));
            } else if let Some(data) = peeked_read_marker(e) {
                delayed_actions.push(DelayedAction::StreamReadMarker(e.event_id, data?));
            } else if let Some(
                history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(ref atts),
            ) = e.attributes
            {
                // We've encountered an UpdateAccepted event during replay: pretend that we received
                // the message we would have when receiving an update request under not-replay. If
                // this event was preceded by an UpdateAdmitted event, then use the message that we
                // created when we encountered that.
                delayed_actions.push(DelayedAction::ProtocolMessage(
                    update_admitted_event_messages
                        .remove(&atts.protocol_instance_id)
                        .map_or_else(|| e.try_into().context(
                            "Failed to create protocol message from WorkflowExecutionUpdateAcceptedEvent",
                        ), Ok)?,
                ));
            }
        }
        for action in delayed_actions {
            match action {
                DelayedAction::LocalActivityMarker(la_dat) => {
                    let seq = la_dat.marker_dat.seq;
                    let should_queue = self
                        .get_machine_key(CommandID::LocalActivity(seq))
                        .map(|mk| {
                            matches!(self.machine(mk), Machines::LocalActivityMachine(lam)
                                if lam.will_accept_resolve_marker())
                        })
                        .unwrap_or(true);
                    if should_queue {
                        self.local_activity_data.insert_peeked_marker(*la_dat);
                        self.apply_local_activity_peeked_resolutions(false)?;
                    }
                }
                DelayedAction::ProtocolMessage(pm) => {
                    self.handle_protocol_message(pm)?;
                }
                DelayedAction::StreamMarker(event_id, data) => {
                    self.streams.peeked(event_id, data);
                }
                DelayedAction::StreamReadMarker(event_id, data) => {
                    // The Workflow Task of a replay Worker can't time out, so the replay can wait
                    // for its permit without a limit.
                    let timeout = self
                        .workflow_task_timeout()
                        .filter(|_| !self.worker_config.replay_only);
                    self.streams.peeked_reads(event_id, data, timeout)?;
                }
            }
        }
        self.apply_peeked_stream_flushes()?;
        // The run applied the markers of every completion before this Workflow Task, and those
        // markers count each append that Workflow code issued so far.
        if num_events_to_process > 0 {
            self.streams.appends_are_counted()?;
        }
        self.release_held_local_activity_resolutions_if_idle()?;
        self.replay_stream_reads()?;

        // The server can also drop a Workflow Task that only wakes the run.
        let is_woken = self.wake_rejections.len() > old_wakes;
        let pending_jobs = self.drive_me.peek_pending_jobs();
        if !self.replaying && (is_woken || !pending_jobs.is_empty()) {
            self.update_only_task = !Self::has_non_update_jobs(pending_jobs);
        }
        // Wait until marker lookahead is applied before starting LAs and Stream commands without
        // recorded results. This also covers a live task whose started event was already consumed
        // by a legacy query.
        if self.can_execute_local_work() {
            self.streams.start_unrecorded_operations()?;
            let mut resps = vec![];
            for (k, mach) in self.all_machines.iter_mut() {
                if let Machines::LocalActivityMachine(lam) = mach {
                    resps.push((k, lam.encountered_non_replay_wft()?));
                }
            }
            for (mkey, resp_set) in resps {
                self.process_machine_responses(mkey, resp_set)?;
            }
            self.stream_flushes_go_live()?;
            self.resolve_stream_flushes(None, None)?;
        }
        if !self.replaying {
            self.stream_reads_go_live()?;
        }

        // Only record replay latency if we actually did replay work. This avoids recording
        // near-zero latencies for the first workflow task (which has no history to replay) or
        // when there were no events to process.
        if was_replaying && !self.replaying {
            self.metrics.wf_task_replay_latency(replay_start.elapsed());
        }

        Ok(num_events_to_process)
    }

    /// Handle a single event from the workflow history.
    ///
    /// This function will attempt to apply the event to the workflow state machines. If there is
    /// not a matching machine for the event, a nondeterminism error is returned. Otherwise, the
    /// event is applied to the machine, which may also return a nondeterminism error if the machine
    /// does not match the expected type. A fatal error may be returned if the machine is in an
    /// invalid state.
    #[instrument(skip(self, event_dat), fields(event=%event_dat))]
    fn handle_event(
        &mut self,
        event_dat: HistEventData,
        next_event: Option<&HistoryEvent>,
    ) -> Result<EventHandlingOutcome> {
        let event = &event_dat.event;
        if event.is_final_wf_execution_event() {
            self.have_seen_terminal_event = true;
        }
        if event.is_ignorable() {
            return Ok(EventHandlingOutcome::Normal);
        }
        if matches!(
            event.event_type(),
            EventType::WorkflowExecutionTerminated | EventType::WorkflowExecutionTimedOut
        ) {
            let are_more_events =
                next_event.is_some() || !event_dat.current_task_is_last_in_history;
            return if are_more_events {
                Err(fatal!(
                    "Machines were fed a history which has an event after workflow execution was \
                     terminated!"
                ))
            } else {
                Ok(EventHandlingOutcome::Normal)
            };
        }
        if event.event_type() == EventType::Unspecified || event.attributes.is_none() {
            return if !event.worker_may_ignore {
                Err(fatal!(
                    "Event type is unspecified! This history is invalid. Event detail: {event:?}"
                ))
            } else {
                debug!("Event is ignorable");
                Ok(EventHandlingOutcome::SkipEvent {
                    skip_next_event: false,
                })
            };
        }

        if event.is_command_event() {
            return self.handle_command_event(event_dat, next_event);
        }

        if let Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(ref attrs)) =
            event.attributes
        {
            self.history_size_bytes = u64::try_from(attrs.history_size_bytes).unwrap_or_default();
            self.continue_as_new_suggested = attrs.suggest_continue_as_new;
            self.suggest_continue_as_new_reasons = attrs.suggest_continue_as_new_reasons.clone();
            self.target_worker_deployment_version_changed =
                attrs.target_worker_deployment_version_changed;
        }

        if let Some(initial_cmd_id) = event.get_initial_command_event_id() {
            let mkey = self
                .machines_by_event_id
                .get(&initial_cmd_id)
                .ok_or_else(|| {
                    nondeterminism!(
                        "During event handling, this event had an initial command ID but we \
                         could not find a matching command for it: {event:?}"
                    )
                })?;
            self.submachine_handle_event(*mkey, event_dat)?;
        } else {
            self.handle_non_stateful_event(event_dat)?;
        };

        Ok(EventHandlingOutcome::Normal)
    }

    /// A command event is an event which is generated from a command emitted as a result of
    /// performing a workflow task. Each command has a corresponding event. For example
    /// ScheduleActivityTaskCommand is recorded to the history as ActivityTaskScheduledEvent.
    ///
    /// Command events always follow WorkflowTaskCompletedEvent.
    ///
    /// The handling consists of verifying that the next command in the commands queue is associated
    /// with a state machine, which is then notified about the event and the command is removed from
    /// the commands queue.
    fn handle_command_event(
        &mut self,
        event_dat: HistEventData,
        next_event: Option<&HistoryEvent>,
    ) -> Result<EventHandlingOutcome> {
        let event = &event_dat.event;

        if event.is_local_activity_marker() {
            let deets = event
                .extract_local_activity_marker_data()
                .ok_or_else(|| fatal!("Local activity marker was unparsable: {event:?}"))?;
            let cmdid = CommandID::LocalActivity(deets.seq);
            let mkey = self.get_machine_key(cmdid)?;
            if let Machines::LocalActivityMachine(lam) = self.machine(mkey) {
                if lam.marker_should_get_special_handling()? {
                    self.submachine_handle_event(mkey, event_dat)?;
                    return Ok(EventHandlingOutcome::Normal);
                }
            } else {
                return Err(fatal!(
                    "Encountered local activity marker but the associated machine was of the \
                     wrong type! {event:?}"
                ));
            }
        }

        if let Some(data) = peeked_marker(event) {
            let data = data?;
            if data.seq != 0 {
                let mkey = self.get_machine_key(CommandID::StreamFlush(data.seq))?;
                if self
                    .stream_flush(mkey)
                    .marker_should_get_special_handling()?
                {
                    self.submachine_handle_event(mkey, event_dat)?;
                    return Ok(EventHandlingOutcome::Normal);
                }
            }
        }

        let event_id = event.event_id;
        let consumed_machine = loop {
            let maybe_machine = self.commands.front().map(|c| self.machine(c.machine));
            match patch_marker_handling(event, maybe_machine, next_event)? {
                EventHandlingOutcome::SkipCommand => {
                    self.commands.pop_front();
                    continue;
                }
                eho @ EventHandlingOutcome::SkipEvent { .. } => return Ok(eho),
                EventHandlingOutcome::Normal => {}
            }

            let Some(machine) = self.commands.pop_front().map(|c| c.machine) else {
                return Err(nondeterminism!("No command scheduled for event {event}"));
            };

            let canceled_before_sent = self.machine(machine).was_cancelled_before_sent_to_server();

            if !canceled_before_sent {
                // Feed the machine the event
                self.submachine_handle_event(machine, event_dat)?;
                break machine;
            }
        };

        if !self.machine(consumed_machine).is_final_state() {
            self.machines_by_event_id.insert(event_id, consumed_machine);
        }

        Ok(EventHandlingOutcome::Normal)
    }

    fn handle_non_stateful_event(&mut self, event_dat: HistEventData) -> Result<()> {
        trace!(event = %event_dat.event, "handling non-stateful event");
        let event_id = event_dat.event.event_id;
        match EventType::try_from(event_dat.event.event_type) {
            Ok(EventType::WorkflowExecutionStarted) => {
                if let Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(
                    attrs,
                )) = event_dat.event.attributes
                {
                    if let Some(st) = event_dat.event.event_time {
                        let as_systime: SystemTime = st.try_into()?;
                        self.workflow_start_time = Some(as_systime);
                        // Set the workflow time to be the event time of the first event, so that
                        // if there is a query issued before first WFT started event, there is some
                        // workflow time set.
                        self.set_current_time(as_systime);
                    }
                    // Notify the lang sdk that it's time to kick off a workflow
                    self.drive_me.start(
                        self.workflow_id.clone(),
                        str_to_randomness_seed(&attrs.original_execution_run_id),
                        event_dat.event.event_time.unwrap_or_default(),
                        attrs,
                    );
                } else {
                    return Err(fatal!(
                        "WorkflowExecutionStarted event did not have appropriate attributes: {event_dat}"
                    ));
                }
            }
            Ok(EventType::WorkflowTaskScheduled) => {
                if let Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(
                    attrs,
                )) = &event_dat.event.attributes
                {
                    self.wft_attempt = attrs.attempt;
                }
                let wf_task_sm = WorkflowTaskMachine::new(self.next_started_event_id);
                let key = self.all_machines.insert(wf_task_sm.into());
                self.submachine_handle_event(key, event_dat)?;
                self.machines_by_event_id.insert(event_id, key);
            }
            Ok(EventType::WorkflowExecutionSignaled) => {
                if let Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(
                    attrs,
                )) = event_dat.event.attributes
                {
                    self.drive_me.send_job(
                        workflow_activation::SignalWorkflow::from((attrs, event_id)).into(),
                    );
                } else {
                    // err
                }
            }
            Ok(EventType::WorkflowExecutionCancelRequested) => {
                if let Some(
                    history_event::Attributes::WorkflowExecutionCancelRequestedEventAttributes(
                        attrs,
                    ),
                ) = event_dat.event.attributes
                {
                    self.drive_me
                        .send_job(workflow_activation::CancelWorkflow::from(attrs).into());
                } else {
                    // err
                }
            }
            _ => {
                return Err(fatal!(
                    "The event is not a non-stateful event, but we tried to handle it as one: {event_dat}"
                ));
            }
        }
        Ok(())
    }

    fn set_current_time(&mut self, time: SystemTime) -> SystemTime {
        if self.current_wf_time.is_none_or(|t| t < time) {
            self.current_wf_time = Some(time);
        }
        self.current_wf_time
            .expect("We have just ensured this is populated")
    }

    /// Wrapper for calling [TemporalStateMachine::handle_event] which appropriately takes action
    /// on the returned machine responses
    fn submachine_handle_event(&mut self, sm: MachineKey, event: HistEventData) -> Result<()> {
        let machine_responses = self.machine_mut(sm).handle_event(event)?;
        self.process_machine_responses(sm, machine_responses)?;
        Ok(())
    }
    /// Handle a single protocol message delivered in a workflow task.
    ///
    /// This function will attempt to apply the message to a corresponding state machine for the
    /// appropriate protocol type, creating it if it does not exist.
    ///
    /// On replay, protocol messages may be made up by looking ahead in history to see if there is
    /// already an event corresponding to the result of some protocol message which would have
    /// existed to create that result.
    #[instrument(skip(self))]
    fn handle_protocol_message(&mut self, message: IncomingProtocolMessage) -> Result<()> {
        static SEQIDERR: &str = "Update request messages must contain an event sequencing id! \
                                 This is a server bug.";

        match message.body {
            IncomingProtocolMessageBody::UpdateRequest(ur) => {
                let seq_id = if let SequencingId::EventId(eid) =
                    message.sequencing_id.ok_or_else(|| fatal!("{SEQIDERR}"))?
                {
                    eid
                } else {
                    return Err(fatal!("{SEQIDERR}"));
                };
                // A replay follows History. A Core that doesn't reserve this name sends the Update
                // to lang, so History can have it as accepted.
                let wakes = ur.name() == WAKE_UPDATE && !self.replaying;
                let um = UpdateMachine::init(
                    message.id,
                    message.protocol_instance_id.clone(),
                    seq_id,
                    ur,
                    self.replaying,
                );
                if wakes && let Machines::UpdateMachine(mut update) = um.machine {
                    let why = "Core rejects each wake for a Stream, so it leaves no event";
                    let rejected = Failure::application_failure(why.to_string(), true);
                    let responses = update.handle_response(UpdateResponse {
                        protocol_instance_id: message.protocol_instance_id,
                        response: Some(update_response::Response::Rejected(rejected)),
                    })?;
                    let messages = responses.into_iter().filter_map(|response| match response {
                        MachineResponse::IssueNewMessage(message) => Some(message),
                        _ => None,
                    });
                    self.wake_rejections.extend(messages);
                    return Ok(());
                }
                let mk = self.add_new_protocol_machine(um.machine, message.protocol_instance_id);
                self.process_machine_responses(mk, vec![um.response])?;
            }
        }
        Ok(())
    }

    /// Transfer commands from `current_wf_task_commands` to `commands`, so they may be sent off
    /// to the server. While doing so, [TemporalStateMachine::handle_command] is called on the
    /// machine associated with the command.
    fn prepare_commands(&mut self) -> Result<()> {
        // It's possible we might prepare commands more than once before completing a WFT. (Because
        // of local activities, of course). Some commands might have since been cancelled that we
        // already prepared. Rip them out of the outgoing command list if so.
        self.commands.retain(|c| {
            !self
                .all_machines
                .get(c.machine)
                .expect("Machine must exist")
                .was_cancelled_before_sent_to_server()
        });

        while let Some(c) = self.current_wf_task_commands.pop_front() {
            if !self
                .machine(c.machine)
                .was_cancelled_before_sent_to_server()
            {
                let machine_responses = self
                    .machine_mut(c.machine)
                    .handle_command(c.command.command_type())?;
                self.process_machine_responses(c.machine, machine_responses)?;
                self.commands.push_back(c.prepared());
            }
        }
        debug!(commands = %self.commands.display(), "prepared commands");
        Ok(())
    }

    /// After a machine handles either an event or a command, it produces [MachineResponses] which
    /// this function uses to drive sending jobs to lang, triggering new workflow tasks, etc.
    fn process_machine_responses(
        &mut self,
        smk: MachineKey,
        machine_responses: Vec<MachineResponse>,
    ) -> Result<()> {
        let sm = self.machine(smk);
        if !machine_responses.is_empty() {
            trace!(responses = %machine_responses.display(), machine_name = %sm.name(),
                   "Machine produced responses");
        }
        for response in machine_responses {
            match response {
                MachineResponse::PushWFJob(a) => {
                    // We don't need to notify lang about jobs created by core-internal machines
                    if !self.machine_is_core_created.contains_key(smk) {
                        self.drive_me.send_job(a);
                    }
                }
                MachineResponse::TriggerWFTaskStarted {
                    task_started_event_id,
                    time,
                } => {
                    self.task_started(task_started_event_id, time);
                }
                MachineResponse::UpdateRunIdOnWorkflowReset { run_id: new_run_id } => {
                    self.drive_me.send_job(
                        workflow_activation_job::Variant::UpdateRandomSeed(UpdateRandomSeed {
                            randomness_seed: str_to_randomness_seed(&new_run_id),
                        })
                        .into(),
                    );
                }
                MachineResponse::IssueNewCommand(c) => {
                    self.current_wf_task_commands.push_back(CommandAndMachine {
                        command: c,
                        machine: smk,
                    })
                }
                MachineResponse::IssueNewMessage(pm) => {
                    // Messages shouldn't be sent back when replaying. This is true for update,
                    // currently the only user of protocol messages. May eventually change.
                    if !self.replaying {
                        self.message_outbox.push_back(pm);
                    }
                }
                MachineResponse::NewCoreOriginatedCommand { attrs, annotations } => match attrs {
                    ProtoCmdAttrs::RequestCancelExternalWorkflowExecutionCommandAttributes(
                        attrs,
                    ) => {
                        #[allow(deprecated)]
                        let we = NamespacedWorkflowExecution {
                            namespace: attrs.namespace,
                            workflow_id: attrs.workflow_id,
                            run_id: attrs.run_id,
                        };
                        self.add_cmd_to_wf_task(
                            new_external_cancel(0, we, attrs.child_workflow_only, attrs.reason),
                            annotations,
                            CommandIdKind::CoreInternal,
                        );
                    }
                    ProtoCmdAttrs::UpsertWorkflowSearchAttributesCommandAttributes(attrs) => {
                        // We explicitly do not update the workflows current SAs here since
                        // core-generated upserts aren't meant to be modified or used within
                        // workflows by users (but rather, just for them to search with).
                        self.add_cmd_to_wf_task(
                            upsert_search_attrs_internal(attrs),
                            annotations,
                            CommandIdKind::NeverResolves,
                        );
                    }
                    c => {
                        return Err(fatal!(
                            "A machine requested to create a new command of an unsupported type: {c:?}"
                        ));
                    }
                },
                MachineResponse::QueueLocalActivity(act) => {
                    self.local_activity_data.enqueue(act);
                }
                MachineResponse::RequestCancelLocalActivity(seq) => {
                    // A resolution recorded for a later activation must wait for it, even when lang
                    // cancels the activity during an earlier one.
                    if self
                        .local_activity_data
                        .has_held_preresolution(seq, self.activation_order.current_index())
                    {
                        continue;
                    }
                    // We might already know about the status from a pre-resolution. Apply it if so.
                    // We need to do this because otherwise we might need to perform additional
                    // activations during replay that didn't happen during execution, just like
                    // we sometimes pre-resolve activities when first requested.
                    if let Some(preres) = self.local_activity_data.take_preresolution(seq) {
                        if let Machines::LocalActivityMachine(lam) = self.machine_mut(smk) {
                            let more_responses = lam.try_resolve_with_dat(preres)?;
                            self.process_machine_responses(smk, more_responses)?;
                        } else {
                            panic!(
                                "A non local-activity machine returned a request cancel LA response"
                            );
                        }
                    }
                    // If it's in the request queue, just rip it out.
                    else if let Some(removed_act) =
                        self.local_activity_data.remove_from_queue(seq)
                    {
                        // We removed it. Notify the machine that the activity cancelled.
                        let slot = self.next_local_result_slot();
                        if let Machines::LocalActivityMachine(lam) = self.machine_mut(smk) {
                            let more_responses = lam.try_resolve(
                                LocalActivityExecutionResult::empty_cancel(),
                                Duration::from_secs(0),
                                removed_act.attempt,
                                None,
                                removed_act.original_schedule_time,
                                slot,
                            )?;
                            self.process_machine_responses(smk, more_responses)?;
                        } else {
                            panic!(
                                "A non local-activity machine returned a request cancel LA response"
                            );
                        }
                    } else {
                        // Finally, if we know about the LA at all, it's currently running, so
                        // queue the cancel request to be given to the LA manager.
                        self.local_activity_data.enqueue_cancel(ExecutingLAId {
                            run_id: self.run_id.clone(),
                            seq_num: seq,
                        });
                    }
                }
                MachineResponse::AbandonLocalActivity(seq) => {
                    self.local_activity_data.done_executing(seq);
                }
                MachineResponse::UpdateWFTime(t) => {
                    if let Some(t) = t {
                        self.set_current_time(t);
                    }
                }
                MachineResponse::Stream(effect) => {
                    self.streams.apply(effect)?;
                }
            }
        }
        Ok(())
    }

    /// Called when a workflow task started event has triggered. Ensures we are tracking the ID
    /// of the current started event as well as workflow time properly.
    fn task_started(&mut self, task_started_event_id: i64, time: SystemTime) {
        // A task's started event can trigger this twice, as the last task in History and again
        // at its completed event.
        if task_started_event_id != self.current_started_event_id {
            self.streams
                .history_task_started(WorkflowTask::from_history(
                    self.current_started_event_id,
                    task_started_event_id,
                    self.wft_attempt,
                    time,
                ));
        }
        self.current_started_event_id = task_started_event_id;
        self.wft_start_time = Some(time);
        self.set_current_time(time);
    }

    /// Handles results of the workflow activation, delegating work to the appropriate state
    /// machine. Returns a list of workflow jobs that should be queued in the pending activation for
    /// the next poll. This list will be populated only if state machine produced lang activations
    /// as part of command processing. For example some types of activity cancellation need to
    /// immediately unblock lang side without having it to poll for an actual workflow task from the
    /// server.
    pub(crate) fn handle_driven_results(&mut self, results: Vec<WFCommand>) -> Result<()> {
        for cmd in results {
            let WFCommand {
                variant,
                annotations,
            } = cmd;
            let stream_command = matches!(
                variant,
                WFCommandVariant::AppendToStream(_)
                    | WFCommandVariant::FlushStream(_)
                    | WFCommandVariant::SubscribeStream(_)
                    | WFCommandVariant::CancelStreamSubscription(_)
            );
            // Replay delivers Stream results in the activations of the first run only when it
            // applies each Workflow Task separately, which needs chunking off.
            if stream_command && !self.chunking_off() {
                return Err(WFMachinesError::Stream(
                    "Streams need a Workflow run with Workflow Task chunking off, and this run has \
                     it on. A run keeps the mode of its first completed Workflow Task. It has \
                     chunking off when an SDK that turns chunking off completes that Workflow Task \
                     on a server that supports SDK metadata."
                        .to_string(),
                ));
            }
            match variant {
                WFCommandVariant::AddTimer(attrs) => {
                    let seq = attrs.seq;
                    let time = attrs.start_to_fire_timeout;
                    let mkey = self.add_cmd_to_wf_task(
                        new_timer(attrs, annotations.clone()),
                        annotations,
                        CommandID::Timer(seq).into(),
                    );
                    if !self.replaying
                        && let Some(Ok(time)) = time.map(TryInto::try_into)
                    {
                        let issued_at = Instant::now();
                        let timer = HeldTimer {
                            issued_at,
                            time,
                            beside_read: false,
                        };
                        self.held_timers.insert(mkey, timer);
                    }
                }
                WFCommandVariant::UpsertSearchAttributes(attrs) => {
                    self.drive_me
                        .search_attributes_update(attrs.search_attributes.clone());
                    self.add_cmd_to_wf_task(
                        upsert_search_attrs(
                            attrs,
                            self.observed_internal_flags.clone(),
                            self.replaying,
                        ),
                        annotations,
                        CommandIdKind::NeverResolves,
                    );
                }
                WFCommandVariant::CancelTimer(attrs) => {
                    cancel_machine!(
                        self,
                        CommandID::Timer(attrs.seq),
                        TimerMachine,
                        cancel,
                        annotations
                    );
                }
                WFCommandVariant::AddActivity(attrs) => {
                    let seq = attrs.seq;
                    let use_compat = self.determine_use_compatible_flag(
                        attrs.versioning_intent(),
                        &attrs.task_queue,
                    );
                    self.add_cmd_to_wf_task(
                        ActivityMachine::new_scheduled(
                            attrs,
                            self.observed_internal_flags.clone(),
                            use_compat,
                            annotations.clone(),
                        ),
                        annotations,
                        CommandID::Activity(seq).into(),
                    );
                }
                WFCommandVariant::AddLocalActivity(attrs) => {
                    let seq = attrs.seq;
                    let mut attrs: ValidScheduleLA = ValidScheduleLA::from_schedule_la(
                        attrs,
                        annotations.metadata,
                        annotations.event_group_markers,
                    )
                    .map_err(|e| {
                        fatal!("Invalid schedule local activity request (seq {seq}): {e}")
                    })?;
                    // The first schedule gives a Local Activity its origin, also on replay. A
                    // retry after a backoff timer has the origin that lang passed on.
                    if attrs.local_activity_origin.is_none()
                        && attrs.original_schedule_time.is_none()
                    {
                        attrs.local_activity_origin = Some(LocalActivityOrigin {
                            seq,
                            activity_id: attrs.activity_id.clone(),
                        });
                    }
                    // Replay Workers replay Local Activities even in a trailing Workflow Task that
                    // never completed.
                    let (la, mach_resp) = new_local_activity(
                        attrs,
                        self.replaying || self.worker_config.replay_only,
                        self.current_wf_time,
                        self.observed_internal_flags.clone(),
                    )?;
                    let machkey = self.all_machines.insert(la.into());
                    self.id_to_machine
                        .insert(CommandID::LocalActivity(seq), machkey);
                    self.process_machine_responses(machkey, mach_resp)?;
                }
                WFCommandVariant::RequestCancelActivity(attrs) => {
                    cancel_machine!(
                        self,
                        CommandID::Activity(attrs.seq),
                        ActivityMachine,
                        cancel,
                        annotations
                    );
                }
                WFCommandVariant::RequestCancelLocalActivity(attrs) => {
                    let slot = self.next_local_result_slot();
                    cancel_machine!(
                        self,
                        CommandID::LocalActivity(attrs.seq),
                        LocalActivityMachine,
                        cancel,
                        slot
                    );
                }
                WFCommandVariant::CompleteWorkflow(attrs) => {
                    self.add_terminal_command(complete_workflow(attrs), annotations)?;
                }
                WFCommandVariant::FailWorkflow(attrs) => {
                    self.add_terminal_command(fail_workflow(attrs), annotations)?;
                }
                WFCommandVariant::ContinueAsNew(attrs) => {
                    let attrs = self.augment_continue_as_new_with_current_values(attrs);
                    let use_compat = self.determine_use_compatible_flag(
                        attrs.versioning_intent(),
                        &attrs.task_queue,
                    );
                    self.add_terminal_command(continue_as_new(attrs, use_compat), annotations)?;
                }
                WFCommandVariant::CancelWorkflow(attrs) => {
                    self.add_terminal_command(cancel_workflow(attrs), annotations)?;
                }
                WFCommandVariant::SetPatchMarker(attrs) => {
                    // Do not create commands for change IDs that we have already created commands
                    // for.
                    let encountered_entry = self.encountered_patch_markers.get(&attrs.patch_id);
                    if !matches!(encountered_entry,
                                 Some(ChangeInfo {created_command}) if *created_command)
                    {
                        let (patch_machine, other_cmds) = has_change(
                            attrs.patch_id.clone(),
                            self.replaying,
                            attrs.deprecated,
                            encountered_entry.is_some(),
                            self.encountered_patch_markers
                                .iter()
                                .filter_map(|(k, ci)| ci.created_command.then_some(k.as_str())),
                            self.observed_internal_flags.clone(),
                            annotations.clone(),
                        )?;
                        let mkey = self.add_cmd_to_wf_task(
                            patch_machine,
                            annotations,
                            CommandIdKind::NeverResolves,
                        );
                        self.process_machine_responses(mkey, other_cmds)?;

                        if let Some(ci) = self.encountered_patch_markers.get_mut(&attrs.patch_id) {
                            ci.created_command = true;
                        } else {
                            self.encountered_patch_markers.insert(
                                attrs.patch_id,
                                ChangeInfo {
                                    created_command: true,
                                },
                            );
                        }
                    }
                }
                WFCommandVariant::AddChildWorkflow(attrs) => {
                    let seq = attrs.seq;
                    let use_compat = self.determine_use_compatible_flag(
                        attrs.versioning_intent(),
                        &attrs.task_queue,
                    );
                    self.add_cmd_to_wf_task(
                        ChildWorkflowMachine::new_scheduled(
                            attrs,
                            self.observed_internal_flags.clone(),
                            use_compat,
                            annotations.clone(),
                        ),
                        annotations,
                        CommandID::ChildWorkflowStart(seq).into(),
                    );
                }
                WFCommandVariant::CancelChild(attrs) => {
                    let replaying = self.replaying;
                    cancel_machine!(
                        self,
                        CommandID::ChildWorkflowStart(attrs.child_workflow_seq),
                        ChildWorkflowMachine,
                        cancel,
                        attrs.reason,
                        annotations,
                        replaying
                    );
                }
                WFCommandVariant::RequestCancelExternalWorkflow(attrs) => {
                    let we = attrs.workflow_execution.ok_or_else(|| {
                        fatal!("Cancel external workflow command had no workflow_execution field")
                    })?;
                    self.add_cmd_to_wf_task(
                        new_external_cancel(
                            attrs.seq,
                            we,
                            false,
                            format!(
                                "Cancel requested by workflow with run id {} with reason: {}",
                                self.run_id, attrs.reason
                            ),
                        ),
                        annotations,
                        CommandID::CancelExternal(attrs.seq).into(),
                    );
                }
                WFCommandVariant::SignalExternalWorkflow(attrs) => {
                    let seq = attrs.seq;
                    self.add_cmd_to_wf_task(
                        new_external_signal(attrs, &self.worker_config.namespace)?,
                        annotations,
                        CommandID::SignalExternal(seq).into(),
                    );
                }
                WFCommandVariant::CancelSignalWorkflow(attrs) => {
                    cancel_machine!(
                        self,
                        CommandID::SignalExternal(attrs.seq),
                        SignalExternalMachine,
                        cancel
                    );
                }
                WFCommandVariant::QueryResponse(_) => {
                    // Nothing to do here, queries are handled above the machine level
                    unimplemented!("Query responses should not make it down into the machines")
                }
                WFCommandVariant::ModifyWorkflowProperties(attrs) => {
                    self.add_cmd_to_wf_task(
                        modify_workflow_properties(attrs),
                        annotations,
                        CommandIdKind::NeverResolves,
                    );
                }
                WFCommandVariant::UpdateResponse(ur) => {
                    let m_key = self.get_machine_by_msg(&ur.protocol_instance_id)?;
                    let m = if let Machines::UpdateMachine(m) = self.machine_mut(m_key) {
                        m
                    } else {
                        return Err(nondeterminism!(
                            "Tried to handle an update response for \
                             update with instance id {} but it was not found!",
                            &ur.protocol_instance_id
                        ));
                    };
                    let resps = m.handle_response(ur)?;
                    self.process_machine_responses(m_key, resps)?;
                }
                WFCommandVariant::ScheduleNexusOperation(attrs) => {
                    let seq = attrs.seq;
                    self.add_cmd_to_wf_task(
                        NexusOperationMachine::new_scheduled(
                            attrs,
                            self.observed_internal_flags.clone(),
                            annotations.clone(),
                        ),
                        annotations,
                        CommandID::NexusOperation(seq).into(),
                    );
                }
                WFCommandVariant::RequestCancelNexusOperation(attrs) => {
                    cancel_machine!(
                        self,
                        CommandID::NexusOperation(attrs.seq),
                        NexusOperationMachine,
                        cancel,
                        annotations
                    );
                }
                WFCommandVariant::AppendToStream(attrs) => {
                    self.streams.append(attrs, !self.can_execute_local_work())?;
                }
                WFCommandVariant::FlushStream(attrs) => {
                    let seq = attrs.seq;
                    let Some((stream, appended_through)) = self.streams.checked_flush(attrs)?
                    else {
                        continue;
                    };
                    // The flush waits for a result from History if lookahead found one, or if the
                    // run can't call the Store yet.
                    let replaying =
                        !self.can_execute_local_work() || self.streams.has_peeked_flush(seq);
                    let (machine, responses) =
                        new_stream_flush(seq, stream, appended_through, replaying);
                    let mkey = self.all_machines.insert(machine.into());
                    self.id_to_machine.insert(CommandID::StreamFlush(seq), mkey);
                    self.stream_flushes.insert(seq, mkey);
                    self.process_machine_responses(mkey, responses)?;
                }
                WFCommandVariant::SubscribeStream(attrs) => self.subscribe_stream(attrs)?,
                WFCommandVariant::CancelStreamSubscription(attrs) => {
                    self.cancel_stream_subscription(attrs.seq)?;
                }
            }
        }
        Ok(())
    }

    fn get_machine_key(&self, id: CommandID) -> Result<MachineKey> {
        Ok(*self
            .id_to_machine
            .get(&id)
            .ok_or_else(|| nondeterminism!("Missing associated machine for {id:?}"))?)
    }

    fn get_machine_by_msg(&self, protocol_instance_id: &str) -> Result<MachineKey> {
        Ok(*self
            .machines_by_protocol_instance_id
            .get(protocol_instance_id)
            .ok_or_else(|| {
                fatal!("Missing associated machine for protocol message {protocol_instance_id}")
            })?)
    }

    fn machine(&self, m: MachineKey) -> &Machines {
        self.all_machines.get(m).expect("Machine must exist")
    }

    fn machine_mut(&mut self, m: MachineKey) -> &mut Machines {
        self.all_machines.get_mut(m).expect("Machine must exist")
    }

    fn add_terminal_command(
        &mut self,
        machine: NewMachineWithCommand,
        annotations: CommandAnnotations,
    ) -> Result<()> {
        let cwfm = self.add_new_command_machine(machine, annotations);
        self.workflow_end_time = Some(SystemTime::now());
        self.current_wf_task_commands.push_back(cwfm);
        // Wipe out any pending / executing local activity data since we're about to terminate
        // and there's nothing to be done with them.
        self.local_activity_data.indicate_terminating();
        self.streams.end_workflow();
        self.stream_flushes.clear();
        self.end_stream_subscriptions()
    }

    /// Adds the markers with `seq` 0 of a completion before the command that ends the Workflow,
    /// which must be the last command.
    fn add_completion_markers(
        &mut self,
        markers: impl IntoIterator<Item = NewMachineWithCommand>,
    ) -> Result<()> {
        let ends = self.commands.back().is_some_and(|c| {
            matches!(
                self.machine(c.machine),
                Machines::CompleteWorkflowMachine(_)
                    | Machines::FailWorkflowMachine(_)
                    | Machines::CancelWorkflowMachine(_)
                    | Machines::ContinueAsNewWorkflowMachine(_)
            )
        });
        let end = ends.then(|| self.commands.pop_back()).flatten();
        for marker in markers {
            self.add_cmd_to_wf_task(marker, Default::default(), CommandIdKind::CoreInternal);
        }
        self.prepare_commands()?;
        self.commands.extend(end);
        Ok(())
    }

    /// Add a new command/machines for that command to the current workflow task
    fn add_cmd_to_wf_task(
        &mut self,
        machine: NewMachineWithCommand,
        annotations: CommandAnnotations,
        id: CommandIdKind,
    ) -> MachineKey {
        let mach = self.add_new_command_machine(machine, annotations);
        let key = mach.machine;
        if let CommandIdKind::LangIssued(id) = id {
            self.id_to_machine.insert(id, key);
        }
        if matches!(id, CommandIdKind::CoreInternal) {
            self.machine_is_core_created.insert(key, ());
        }
        self.current_wf_task_commands.push_back(mach);
        key
    }

    fn add_new_command_machine(
        &mut self,
        machine: NewMachineWithCommand,
        annotations: CommandAnnotations,
    ) -> CommandAndMachine {
        let k = self.all_machines.insert(machine.machine);
        CommandAndMachine {
            command: ProtoCommand::new(machine.command, annotations),
            machine: k,
        }
    }

    fn add_new_protocol_machine(&mut self, machine: Machines, instance_id: String) -> MachineKey {
        let k = self.all_machines.insert(machine);
        self.machines_by_protocol_instance_id.insert(instance_id, k);
        k
    }

    fn augment_continue_as_new_with_current_values(
        &self,
        mut attrs: ContinueAsNewWorkflowExecution,
    ) -> ContinueAsNewWorkflowExecution {
        if let Some(started_info) = self.drive_me.get_started_info() {
            if attrs.memo.is_empty() {
                attrs.memo = started_info
                    .memo
                    .clone()
                    .map(Into::into)
                    .unwrap_or_default();
            }
            if attrs.retry_policy.is_none() {
                attrs.retry_policy.clone_from(&started_info.retry_policy);
            }
        }
        if attrs.search_attributes.is_none() {
            let current = self.drive_me.get_current_search_attributes();
            if !current.is_empty() {
                attrs.search_attributes = Some(SearchAttributes {
                    indexed_fields: current,
                });
            }
        }
        attrs
    }

    /// Given a user's versioning intent for a command and that command's target task queue,
    /// returns whether or not the command should set the flag for attempting to stick within the
    /// compatible version set
    fn determine_use_compatible_flag(&self, intent: VersioningIntent, target_tq: &str) -> bool {
        match intent {
            VersioningIntent::Compatible => true,
            VersioningIntent::Default => false,
            VersioningIntent::Unspecified => {
                // If the target TQ is empty, that means use same TQ.
                // When TQs match, use compat by default
                target_tq.is_empty() || target_tq == self.worker_config.task_queue
            }
        }
    }

    /// Held LA resolutions can have a recorded activation index beyond the current one.
    /// If replay has no other jobs, no activation can advance that index; release the next
    /// recorded resolutions so the task can make progress.
    fn release_held_local_activity_resolutions_if_idle(&mut self) -> Result<()> {
        // The jobs of the Workflow Task wait for the Records of its read marker.
        if self.streams.waits_for_recorded_reads() {
            return Ok(());
        }
        if !self.activation_needed() {
            if self.last_history_from_server.chunking_disabled {
                // Advance to the next marker's activation index without sending an empty activation.
                // Stop there so resolutions recorded in later activations remain separate.
                if let Some(next) = self.local_activity_data.next_resolution()
                    && self
                        .get_machine_key(CommandID::LocalActivity(next.seq))
                        .is_ok()
                {
                    if let Some(local) = next.activation_index {
                        let stream = self.streams.next_ready_activation();
                        self.activation_order
                            .advance_to_next_result(Some(local), stream);
                        self.apply_peeked_stream_flushes()?;
                    }
                    self.apply_local_activity_peeked_resolutions(false)?;
                }
                // No Local Activity result is due, so raise the index to the next flush result.
                if !self.activation_needed() {
                    self.activation_order
                        .advance_to_next_result(None, self.streams.next_ready_activation());
                    self.apply_peeked_stream_flushes()?;
                }
            } else {
                self.apply_local_activity_peeked_resolutions(true)?;
            }
        }
        Ok(())
    }

    /// Applies peeked local activity resolutions until the next marker belongs to an activity the
    /// workflow has not scheduled yet, or, unless `include_held` is set, was recorded for a later
    /// activation in this WFT. Older markers lack grouping information and retain the historical
    /// batching behavior.
    fn apply_local_activity_peeked_resolutions(&mut self, include_held: bool) -> Result<()> {
        let activation = self.activation_order.current_index();
        while let Some(marker) = self.local_activity_data.next_resolution() {
            let held = marker
                .activation_index
                .is_some_and(|index| index > activation);
            if held && !include_held {
                break;
            }
            let seq = marker.seq;
            let Ok(mk) = self.get_machine_key(CommandID::LocalActivity(seq)) else {
                break;
            };
            let dat = self
                .local_activity_data
                .take_preresolution(seq)
                .expect("The next local resolution is still queued");
            if let Machines::LocalActivityMachine(lam) = self.machine_mut(mk) {
                let responses = lam.try_resolve_with_dat(dat)?;
                self.process_machine_responses(mk, responses)?;
            } else {
                return Err(nondeterminism!(
                    "Peeked local activity marker but the associated machine was of the wrong \
                     type"
                ));
            }
        }
        Ok(())
    }

    /// Resolves each issued `FlushStream` whose result lookahead found in History, once replay
    /// reaches the activation that delivered that result in the first run.
    fn apply_peeked_stream_flushes(&mut self) -> Result<()> {
        let activation = self.activation_order.current_index();
        for data in self.streams.take_due_flushes(activation) {
            let seq = data.seq;
            let mkey = self.get_machine_key(CommandID::StreamFlush(seq))?;
            let flush = self.stream_flush(mkey);
            let (count, append_hash) = self
                .streams
                .counted(&stream_key(flush.stream()), flush.appended_through());
            let responses = self.stream_flush_mut(mkey).resolve_with_known(KnownFlush {
                data,
                count,
                append_hash,
            })?;
            self.stream_flushes.remove(&seq);
            self.process_machine_responses(mkey, responses)?;
        }
        Ok(())
    }

    /// Resolves the waiting flushes of `stream`, or of every Stream if it's `None`, in `seq` order.
    /// A flush succeeds once the Store has written every append before it. `failure` fails each
    /// flush that still waits, up to the flush `seq` that it has.
    fn resolve_stream_flushes(
        &mut self,
        stream: Option<&StreamKey>,
        failure: Option<(u32, StreamFailure)>,
    ) -> Result<()> {
        for (seq, mkey) in self.stream_flushes.clone() {
            let flush = self.stream_flush(mkey);
            let key = stream_key(flush.stream());
            if !flush.is_outstanding() || stream.is_some_and(|stream| *stream != key) {
                continue;
            }
            let activation = self.activation_order.current_index();
            let through = flush.appended_through();
            let failure = failure.as_ref().filter(|(last, _)| seq <= *last);
            let failure = failure.map(|(_, failure)| failure);
            let appends = self.streams.appends(&key, through, failure, activation);
            let flush = self.stream_flush_mut(mkey);
            let responses = flush.appends_changed(appends)?;
            if !flush.is_outstanding() {
                self.stream_flushes.remove(&seq);
            }
            self.process_machine_responses(mkey, responses)?;
        }
        Ok(())
    }

    /// Starts the `FlushStream` commands that replay held, once the run reaches a Workflow Task
    /// that isn't replayed.
    fn stream_flushes_go_live(&mut self) -> Result<()> {
        for mkey in self.stream_flushes.values().copied().collect::<Vec<_>>() {
            let responses = self.stream_flush_mut(mkey).encountered_non_replay_wft()?;
            self.process_machine_responses(mkey, responses)?;
        }
        Ok(())
    }

    fn stream_flush(&self, mkey: MachineKey) -> &StreamFlushMachine {
        let Machines::StreamFlushMachine(machine) = self.machine(mkey) else {
            unreachable!("The machine is a Stream flush machine");
        };
        machine
    }

    fn stream_flush_mut(&mut self, mkey: MachineKey) -> &mut StreamFlushMachine {
        let Machines::StreamFlushMachine(machine) = self.machine_mut(mkey) else {
            unreachable!("The machine is a Stream flush machine");
        };
        machine
    }

    /// Returns the number of Stream flush results queued for the next activation.
    fn queued_flush_results(&self) -> usize {
        let jobs = self.drive_me.peek_pending_jobs().iter();
        jobs.filter(|job| {
            matches!(
                job.variant,
                workflow_activation_job::Variant::ResolveStreamFlush(_)
            )
        })
        .count()
    }

    /// Stops the run's Stream work. Each pending `FlushStream` stays unresolved, and no
    /// subscription receives another page.
    pub(crate) fn abandon_stream_work(&mut self) {
        self.streams.abandon();
        self.stream_flushes.clear();
        self.stream_subscriptions.clear();
    }
}

/// Contains everything workflow machine internals need to bubble up when we're getting ready to
/// respond with a WFT completion. Allows for lazy mutation of the machine, since mutation is not
/// desired unless we are actually going to respond to the WFT, which may not always happen.
pub(crate) struct WFTResponsePreview<'a> {
    me: &'a mut WorkflowMachines,
    pub(crate) replaying: bool,
    pub(crate) activation_needed: bool,
    pub(crate) have_seen_terminal_event: bool,
    pub(crate) have_pending_la_resolutions: bool,
    /// Set if the completion must force a new Workflow Task, because the run's Stream work
    /// continues.
    pub(crate) needs_replacement_task: bool,
}

pub(crate) struct CommittedWFTResponse {
    pub(crate) commands: Vec<ProtoCommand>,
    pub(crate) messages: Vec<ProtocolMessage>,
    pub(crate) sdk_metadata: WorkflowTaskCompletedMetadata,
}

impl WFTResponsePreview<'_> {
    pub(crate) fn has_output(&self) -> bool {
        self.me.has_output() || self.needs_replacement_task
    }

    /// True if the response would have no commands or Stream markers, and all its messages reject
    /// updates.
    pub(crate) fn only_rejects_updates(&self) -> bool {
        let messages = self.me.message_outbox.iter();
        let mut messages = messages.chain(&self.me.wake_rejections).peekable();
        !self.me.has_reportable_commands()
            && !self.me.streams.needs_completion_markers()
            && !self.me.has_read_marker()
            && messages.peek().is_some()
            && messages.all(|m| {
                m.body
                    .as_ref()
                    .is_some_and(|b| b.type_url == REJECTION_TYPE_URL)
            })
    }

    pub(crate) fn commit(self) -> CommittedWFTResponse {
        let me = self.me;
        if !self.needs_replacement_task {
            me.streams.reads.end_window();
        }
        me.drop_unawaited_reads()
            .expect("A subscription with a page or a read takes the event");
        me.shorten_held_timers();
        // `prepare_commands` runs after every activation, even when the Workflow Task stays open.
        // Only a completion that will be sent to the server needs these markers.
        let markers = me.streams.take_completion_markers();
        let markers = markers.into_iter().map(|data| stream_marker(data, None));
        let reads = me.take_read_marker();
        me.add_completion_markers(markers.chain(reads))
            .expect("A new Stream marker machine takes its command");
        CommittedWFTResponse {
            commands: me.take_commands_for_report(),
            messages: me
                .message_outbox
                .drain(..)
                .chain(me.wake_rejections.drain(..))
                .collect(),
            sdk_metadata: me.get_metadata_for_wft_complete(),
        }
    }
}

fn str_to_randomness_seed(run_id: &str) -> u64 {
    // This was originally `DefaultHasher` but that is potentially unstable across Rust releases.
    // This must forever be `SipHasher13` now or we risk breaking history compat.
    let mut s = SipHasher13::new();
    run_id.hash(&mut s);
    s.finish()
}

#[must_use]
enum EventHandlingOutcome {
    SkipEvent { skip_next_event: bool },
    SkipCommand,
    Normal,
}

/// Special handling for patch markers, when handling command events as in
/// [WorkflowMachines::handle_command_event]
fn patch_marker_handling(
    event: &HistoryEvent,
    mach: Option<&Machines>,
    next_event: Option<&HistoryEvent>,
) -> Result<EventHandlingOutcome> {
    let patch_machine = match mach {
        Some(Machines::PatchMachine(pm)) => Some(pm),
        _ => None,
    };
    let patch_details = event.get_patch_marker_details();
    fn skip_one_or_two_events(next_event: Option<&HistoryEvent>) -> Result<EventHandlingOutcome> {
        // Also ignore the subsequent upsert event if present
        let mut skip_next_event = false;
        if let Some(history_event::Attributes::UpsertWorkflowSearchAttributesEventAttributes(atts)) =
            next_event.and_then(|ne| ne.attributes.as_ref())
            && let Some(ref sa) = atts.search_attributes
        {
            skip_next_event = sa.indexed_fields.contains_key(VERSION_SEARCH_ATTR_KEY);
        }

        Ok(EventHandlingOutcome::SkipEvent { skip_next_event })
    }

    if let Some((patch_name, deprecated)) = patch_details {
        if let Some(pm) = patch_machine {
            // If the next machine *is* a patch machine, but this marker is deprecated, it may
            // either apply to this machine (the `deprecate_patch` call is still in workflow code) -
            // or it could be another `patched` or `deprecate_patch` call for a *different* patch,
            // which we should also permit. In the latter case, we should skip this event.
            if !pm.matches_patch(&patch_name) && deprecated {
                skip_one_or_two_events(next_event)
            } else {
                Ok(EventHandlingOutcome::Normal)
            }
        } else {
            // Version markers can be skipped in the event they are deprecated. We can simply
            // ignore this event, as deprecated change markers are allowed without matching changed
            // calls.
            if deprecated {
                debug!("Deprecated patch marker tried against non-patch machine, skipping.");
                skip_one_or_two_events(next_event)
            } else {
                Err(nondeterminism!(
                    "Non-deprecated patch marker encountered for change {patch_name}, but there is \
                     no corresponding change command!"
                ))
            }
        }
    } else if patch_machine.is_some() {
        debug!("Skipping non-matching event against patch machine");
        Ok(EventHandlingOutcome::SkipCommand)
    } else {
        // Not a patch machine or a patch event
        Ok(EventHandlingOutcome::Normal)
    }
}

#[derive(derive_more::From)]
enum CommandIdKind {
    /// A normal command, requested by lang
    LangIssued(CommandID),
    /// A command created internally
    CoreInternal,
    /// A command which is fire-and-forget (ex: Upsert search attribs)
    NeverResolves,
}
