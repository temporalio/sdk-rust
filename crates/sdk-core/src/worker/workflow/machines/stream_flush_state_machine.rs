//! The state machine of one `FlushStream` command, from the command to the event of its marker.
//!
//! A flush resolves once every earlier append to its Stream has a result, or when an outage
//! fails it. It then pushes its result to Workflow code and issues its marker command, like a
//! Local Activity.
//!
//! In a replay, the flush takes its result from the marker that lookahead found:
//!
//! - The machine issues no marker command.
//! - It checks the marker against the replayed Workflow code before Workflow code receives the
//!   result.
//! - The marker event finds the machine by the `seq` of the flush.

use super::{
    EventInfo, HistEventData, MachineError, OnEventWrapper, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm,
    stream_marker_state_machine::{check_counted, check_seq},
    workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    OutgoingJob, ProtoCommandExt, WFMachinesError, fatal, nondeterminism,
    streams::{Appends, StreamEffect, flush_job, peeked_marker, record_marker},
};
use temporalio_common::protos::{
    coresdk::external_data::{StreamFlushMarkerData, StreamFlushOffset, stream_flush_marker_data},
    temporal::api::{command::v1::Command as ProtoCommand, enums::v1::CommandType},
};
use temporalio_streams::proto::sdk::StreamRef;

fsm! {
    pub(super) name StreamFlushMachine;
    command StreamFlushCommand;
    error WFMachinesError;
    shared_state SharedState;

    Executing --(Schedule, on_schedule) --> WaitingForAppends;
    Replaying --(Schedule) --> WaitingResolveFromMarkerLookAhead;

    // Execution path =============================================================================
    WaitingForAppends --(AppendsChanged(Appends), shared on_appends_changed) --> WaitingForAppends;
    WaitingForAppends --(AppendsChanged(Appends), shared on_appends_changed)
      --> MarkerCommandCreated;
    MarkerCommandCreated --(CommandRecordMarker) --> ResultNotified;
    ResultNotified --(MarkerRecorded(StreamFlushMarkerData), shared on_marker_recorded)
      --> MarkerCommandRecorded;

    // Replay path ================================================================================
    WaitingResolveFromMarkerLookAhead --(HandleKnownResult(KnownFlush), shared on_known_result)
      --> ResolvedFromMarkerLookAheadWaitingMarkerEvent;
    ResolvedFromMarkerLookAheadWaitingMarkerEvent
      --(MarkerRecorded(StreamFlushMarkerData), shared on_marker_recorded)
      --> MarkerCommandRecorded;
    // History has no result for the flush, and the run goes live.
    WaitingResolveFromMarkerLookAhead --(StartedNonReplayWFT, on_started_non_replay_wft)
      --> WaitingForAppends;
}

/// The result of a flush in History, with the number and the `seq` hash of the replayed appends
/// that its marker counts. The machine checks the two values against the marker.
pub(super) struct KnownFlush {
    pub(super) data: StreamFlushMarkerData,
    pub(super) count: u32,
    pub(super) seq_hash: [u8; 8],
}

/// Creates the machine of a `FlushStream` and schedules it. A `replaying` flush waits for its
/// result from History.
pub(super) fn new_stream_flush(
    seq: u32,
    stream: StreamRef,
    appended_through: u32,
    replaying: bool,
) -> (StreamFlushMachine, Vec<MachineResponse>) {
    let initial_state = if replaying {
        Replaying.into()
    } else {
        Executing.into()
    };
    let shared = SharedState {
        seq,
        stream,
        appended_through,
    };
    let mut machine = StreamFlushMachine::from_parts(initial_state, shared);
    let commands = OnEventWrapper::on_event_mut(&mut machine, StreamFlushMachineEvents::Schedule)
        .expect("Scheduling a Stream flush doesn't fail");
    let responses = commands
        .into_iter()
        .flat_map(|command| {
            machine
                .adapt_response(command, None)
                .expect("Adapting the schedule of a Stream flush doesn't fail")
        })
        .collect();
    (machine, responses)
}

impl StreamFlushMachine {
    pub(super) fn seq(&self) -> u32 {
        self.shared_state.seq
    }

    pub(super) fn stream(&self) -> &StreamRef {
        &self.shared_state.stream
    }

    pub(super) fn appended_through(&self) -> u32 {
        self.shared_state.appended_through
    }

    /// Returns true while the flush waits for the results of its appends.
    pub(super) fn waits_for_appends(&self) -> bool {
        matches!(self.state(), StreamFlushMachineState::WaitingForAppends(_))
    }

    /// Returns true if the flush waits for its result from History.
    pub(super) fn will_accept_resolve_marker(&self) -> bool {
        matches!(
            self.state(),
            StreamFlushMachineState::WaitingResolveFromMarkerLookAhead(_)
        )
    }

    /// Returns true if the marker event goes to this machine directly, because replay issued no
    /// marker command. Returns false if the event matches the run's own marker command.
    pub(super) fn marker_should_get_special_handling(&self) -> Result<bool, WFMachinesError> {
        match self.state() {
            StreamFlushMachineState::ResultNotified(_) => Ok(false),
            StreamFlushMachineState::ResolvedFromMarkerLookAheadWaitingMarkerEvent(_) => Ok(true),
            // Changed Workflow code ended the Workflow before the flush received its result.
            StreamFlushMachineState::WaitingResolveFromMarkerLookAhead(_) => Err(nondeterminism!(
                "Workflow code didn't receive the result of Stream flush {} before its marker in \
                 History",
                self.shared_state.seq
            )),
            _ => Err(fatal!(
                "History has a result of Stream flush {}, which isn't waiting for one",
                self.shared_state.seq
            )),
        }
    }

    /// Moves a flush that waits for History to the live path, once the run reaches a Workflow Task
    /// that isn't replayed.
    pub(super) fn encountered_non_replay_wft(
        &mut self,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        if !self.will_accept_resolve_marker() {
            return Ok(vec![]);
        }
        self.handle(StreamFlushMachineEvents::StartedNonReplayWFT)
    }

    /// Hands the flush the current state of its appends. The flush resolves if none of them
    /// waits for a result, or if `appends` has an outage.
    pub(super) fn appends_changed(
        &mut self,
        appends: Appends,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        self.handle(StreamFlushMachineEvents::AppendsChanged(appends))
    }

    /// Resolves the flush with its result from History.
    pub(super) fn resolve_with_known(
        &mut self,
        known: KnownFlush,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        self.handle(StreamFlushMachineEvents::HandleKnownResult(known))
    }

    fn handle(
        &mut self,
        event: StreamFlushMachineEvents,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        let event_name = event.to_string();
        let commands = OnEventWrapper::on_event_mut(self, event).map_err(|e| match e {
            MachineError::InvalidTransition => fatal!(
                "Invalid transition of Stream flush {} on {event_name} in {}",
                self.shared_state.seq,
                self.state()
            ),
            MachineError::Underlying(e) => e,
        })?;
        let mut responses = vec![];
        for command in commands {
            responses.extend(self.adapt_response(command, None)?);
        }
        Ok(responses)
    }
}

#[derive(Clone)]
pub(super) struct SharedState {
    seq: u32,
    stream: StreamRef,
    /// The `seq` of the last append to the Stream before the flush.
    appended_through: u32,
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamFlushCommand {
    /// Waits for the results of the appends before the flush. `replayed` is set for a flush that
    /// waited for replay to end.
    #[display("Wait")]
    Wait { replayed: bool },
    /// The flush has its result.
    #[display("Resolved")]
    Resolved(StreamFlushMarkerData),
    /// The flush has its result from History.
    #[display("Replayed")]
    Replayed(StreamFlushMarkerData),
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Executing;

impl Executing {
    fn on_schedule(self) -> StreamFlushMachineTransition<WaitingForAppends> {
        TransitionResult::commands([StreamFlushCommand::Wait { replayed: false }])
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Replaying;

impl From<Replaying> for WaitingResolveFromMarkerLookAhead {
    fn from(_: Replaying) -> Self {
        Self
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct WaitingForAppends;

impl WaitingForAppends {
    fn on_appends_changed(
        self,
        shared: &mut SharedState,
        appends: Appends,
    ) -> StreamFlushMachineTransition<WaitingForAppendsOrMarkerCommandCreated> {
        let Appends {
            waits,
            refusal,
            last_offset,
            outage,
            count,
            seq_hash,
            slot,
        } = appends;
        if waits && outage.is_none() {
            return TransitionResult::ok([], self.into());
        }
        // A refusal comes from an append before the oldest pending one, so the flush reports the
        // refusal and not the outage.
        let result = match (refusal, outage) {
            (Some(failure), _) => stream_flush_marker_data::Result::Failure(failure),
            (None, Some(outage)) if waits => stream_flush_marker_data::Result::Failure(outage),
            (None, _) => {
                stream_flush_marker_data::Result::Flushed(StreamFlushOffset { last_offset })
            }
        };
        let data = StreamFlushMarkerData {
            seq: shared.seq,
            stream_id: shared.stream.id.clone(),
            store: shared.stream.store.clone(),
            activation_index: slot.activation_index,
            activation_sub_index: slot.sub_index,
            result: Some(result),
            appended_through: shared.appended_through,
            refusals: vec![],
            count: Some(count),
            seq_hash: seq_hash.to_vec(),
        };
        TransitionResult::ok(
            [StreamFlushCommand::Resolved(data)],
            MarkerCommandCreated.into(),
        )
    }
}

impl From<MarkerCommandCreated> for ResultNotified {
    fn from(_: MarkerCommandCreated) -> Self {
        Self
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct MarkerCommandCreated;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct ResultNotified;

impl ResultNotified {
    fn on_marker_recorded(
        self,
        shared: &mut SharedState,
        data: StreamFlushMarkerData,
    ) -> StreamFlushMachineTransition<MarkerCommandRecorded> {
        match check_seq(shared.seq, data.seq) {
            Ok(()) => TransitionResult::default(),
            Err(e) => TransitionResult::Err(e),
        }
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct WaitingResolveFromMarkerLookAhead;

impl WaitingResolveFromMarkerLookAhead {
    fn on_known_result(
        self,
        shared: &mut SharedState,
        known: KnownFlush,
    ) -> StreamFlushMachineTransition<ResolvedFromMarkerLookAheadWaitingMarkerEvent> {
        let KnownFlush {
            data,
            count,
            seq_hash,
        } = known;
        let (seq, stream) = (shared.seq, &shared.stream);
        if stream.id != data.stream_id || stream.store != data.store {
            return TransitionResult::Err(nondeterminism!(
                "Stream flush {seq} is for Stream `{}` in Store `{}`, and History has it for \
                 Stream `{}` in Store `{}`",
                stream.id,
                stream.store,
                data.stream_id,
                data.store
            ));
        }
        // Catches an append added or removed before the flush.
        if shared.appended_through != data.appended_through {
            return TransitionResult::Err(nondeterminism!(
                "Stream flush {seq} comes after append {} to Stream `{}`, and History has it \
                 after append {}",
                shared.appended_through,
                stream.id,
                data.appended_through
            ));
        }
        if let Err(e) = check_counted(&data, count, seq_hash, format_args!("Stream flush {seq}")) {
            return TransitionResult::Err(e);
        }
        TransitionResult::ok(
            [StreamFlushCommand::Replayed(data)],
            ResolvedFromMarkerLookAheadWaitingMarkerEvent,
        )
    }

    fn on_started_non_replay_wft(self) -> StreamFlushMachineTransition<WaitingForAppends> {
        TransitionResult::commands([StreamFlushCommand::Wait { replayed: true }])
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct ResolvedFromMarkerLookAheadWaitingMarkerEvent;

impl ResolvedFromMarkerLookAheadWaitingMarkerEvent {
    fn on_marker_recorded(
        self,
        shared: &mut SharedState,
        data: StreamFlushMarkerData,
    ) -> StreamFlushMachineTransition<MarkerCommandRecorded> {
        ResultNotified.on_marker_recorded(shared, data)
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct MarkerCommandRecorded;

impl WFMachinesAdapter for StreamFlushMachine {
    fn adapt_response(
        &self,
        my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        let shared = &self.shared_state;
        let (data, marker) = match my_command {
            StreamFlushCommand::Wait { replayed } => {
                return Ok(vec![MachineResponse::Stream(StreamEffect::FlushWaits {
                    seq: shared.seq,
                    stream: shared.stream.clone(),
                    through: shared.appended_through,
                    replayed,
                })]);
            }
            StreamFlushCommand::Resolved(data) => {
                let command = ProtoCommand::new(record_marker(&data).into(), Default::default());
                (data, Some(command))
            }
            StreamFlushCommand::Replayed(data) => (data, None),
        };
        let flushed = matches!(
            data.result,
            Some(stream_flush_marker_data::Result::Flushed(_))
        );
        let job = OutgoingJob::at(Some(data.activation_sub_index), flush_job(&data));
        let mut responses = vec![MachineResponse::PushWFJob(job)];
        responses.extend(marker.map(MachineResponse::IssueNewCommand));
        responses.push(MachineResponse::Stream(StreamEffect::FlushResolved {
            stream: (shared.stream.store.clone(), shared.stream.id.clone()),
            through: data.appended_through,
            flushed,
        }));
        Ok(responses)
    }
}

impl TryFrom<HistEventData> for StreamFlushMachineEvents {
    type Error = WFMachinesError;

    fn try_from(e: HistEventData) -> Result<Self, Self::Error> {
        match peeked_marker(&e.event) {
            Some(data) => Ok(Self::MarkerRecorded(data?)),
            None => Err(nondeterminism!(
                "StreamFlushMachine does not handle {}",
                e.event
            )),
        }
    }
}

impl TryFrom<CommandType> for StreamFlushMachineEvents {
    type Error = WFMachinesError;

    fn try_from(c: CommandType) -> Result<Self, Self::Error> {
        match c {
            CommandType::RecordMarker => Ok(Self::CommandRecordMarker),
            _ => Err(nondeterminism!(
                "StreamFlushMachine does not handle command type {c:?}"
            )),
        }
    }
}
