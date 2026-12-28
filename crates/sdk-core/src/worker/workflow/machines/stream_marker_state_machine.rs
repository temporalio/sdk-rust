//! The state machine of one Stream marker that Core records at a Workflow Task completion:
//!
//! - A `core_stream_flush` marker with `seq` 0, for each Stream with new appends or results.
//! - The `core_stream_read` marker, if the Workflow Task delivered something to a subscription.
//!
//! The first run sends the marker with its completion. A replay creates the same command from the
//! marker that lookahead found. At the event of a `core_stream_flush` marker, the replay checks the
//! marker against the replayed appends.

use super::{
    EventInfo, HistEventData, NewMachineWithCommand, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError, nondeterminism,
    streams::{
        ReplayedAppends, peeked_marker, peeked_read_marker, record_marker, record_read_marker,
    },
};
use std::fmt::Display;
use temporalio_common::protos::{
    coresdk::external_data::{StreamFlushMarkerData, StreamReadMarkerData},
    temporal::api::enums::v1::CommandType,
};

fsm! {
    pub(super) name StreamMarkerMachine;
    command StreamMarkerCommand;
    error WFMachinesError;
    shared_state u32;

    Created --(CommandRecordMarker) --> CommandIssued;
    CommandIssued --(MarkerRecorded(StreamFlushMarkerData), shared on_marker_recorded)
      --> MarkerCommandRecorded;

    CreatedForReads --(CommandRecordMarker) --> ReadCommandIssued;
    ReadCommandIssued --(ReadMarkerRecorded) --> MarkerCommandRecorded;

    Replaying --(CommandRecordMarker) --> CommandIssuedReplaying;
    CommandIssuedReplaying --(MarkerRecorded(StreamFlushMarkerData), shared on_marker_recorded)
      --> MarkerCommandRecorded;
}

/// Creates the machine and command for a marker that records `data`. Replay passes the
/// `replayed` appends that the marker checks.
pub(super) fn stream_marker(
    data: StreamFlushMarkerData,
    replayed: Option<ReplayedAppends>,
) -> NewMachineWithCommand {
    let state = match replayed {
        Some(appends) => Replaying(appends).into(),
        None => Created.into(),
    };
    NewMachineWithCommand {
        command: record_marker(&data).into(),
        machine: StreamMarkerMachine::from_parts(state, data.seq).into(),
    }
}

/// Creates the machine and command for the read marker of a Workflow Task.
pub(super) fn stream_read_marker(data: &StreamReadMarkerData) -> NewMachineWithCommand {
    NewMachineWithCommand {
        command: record_read_marker(data).into(),
        machine: StreamMarkerMachine::from_parts(CreatedForReads.into(), 0).into(),
    }
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamMarkerCommand {}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Created;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct CommandIssued;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct CreatedForReads;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct ReadCommandIssued;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct MarkerCommandRecorded;

#[derive(Debug, Clone, derive_more::Display)]
#[display("Replaying")]
pub(super) struct Replaying(ReplayedAppends);

#[derive(Debug, Clone, derive_more::Display)]
#[display("CommandIssuedReplaying")]
pub(super) struct CommandIssuedReplaying(ReplayedAppends);

impl From<Created> for CommandIssued {
    fn from(_: Created) -> Self {
        Self
    }
}

impl From<CreatedForReads> for ReadCommandIssued {
    fn from(_: CreatedForReads) -> Self {
        Self
    }
}

impl From<ReadCommandIssued> for MarkerCommandRecorded {
    fn from(_: ReadCommandIssued) -> Self {
        Self
    }
}

impl From<Replaying> for CommandIssuedReplaying {
    fn from(Replaying(appends): Replaying) -> Self {
        Self(appends)
    }
}

/// Fails as nondeterministic if the marker in History isn't the one that this run sent.
pub(super) fn check_seq(sent: u32, recorded: u32) -> Result<(), WFMachinesError> {
    if recorded == sent {
        return Ok(());
    }
    // The Workflow code changed and issued a `FlushStream` in a different activation than
    // History has.
    Err(nondeterminism!(
        "History has the marker of Stream flush {recorded}, and this run sent the marker of \
         Stream flush {sent}"
    ))
}

/// Fails as nondeterministic if a marker in History counts other appends than the replayed
/// Workflow code issued.
///
/// `count` and `append_hash` describe the replayed appends. The error message uses `marker` to say
/// which marker doesn't match.
pub(super) fn check_counted(
    data: &StreamFlushMarkerData,
    count: u32,
    append_hash: [u8; 8],
    marker: impl Display,
) -> Result<(), WFMachinesError> {
    if data.count != count {
        return Err(nondeterminism!(
            "Workflow code issued {count} appends to Stream `{}` before the marker of {marker}, \
             and History has {}",
            data.stream_id,
            data.count
        ));
    }
    if data.append_hash != append_hash {
        return Err(nondeterminism!(
            "Workflow code sent other appends to Stream `{}` than History has in the marker of \
             {marker}, or an append with another number of Records",
            data.stream_id
        ));
    }
    Ok(())
}

impl CommandIssued {
    fn on_marker_recorded(
        self,
        sent: &mut u32,
        data: StreamFlushMarkerData,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        match check_seq(*sent, data.seq) {
            Ok(()) => TransitionResult::default(),
            Err(e) => TransitionResult::Err(e),
        }
    }
}

impl CommandIssuedReplaying {
    fn on_marker_recorded(
        self,
        sent: &mut u32,
        data: StreamFlushMarkerData,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        if let Err(e) = check_seq(*sent, data.seq) {
            return TransitionResult::Err(e);
        }
        let ReplayedAppends {
            issued,
            count,
            append_hash,
        } = self.0;
        // Changed Workflow code moved or removed an append that has a result in History.
        if issued < data.appended_through {
            return TransitionResult::Err(nondeterminism!(
                "The last append of Workflow code to Stream `{}` is {issued}, and History has \
                 results for the appends to that Stream up to {}",
                data.stream_id,
                data.appended_through
            ));
        }
        match check_counted(&data, count, append_hash, "the Workflow Task completion") {
            Ok(()) => TransitionResult::default(),
            Err(e) => TransitionResult::Err(e),
        }
    }
}

impl WFMachinesAdapter for StreamMarkerMachine {
    fn adapt_response(
        &self,
        my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, Self::Error> {
        match my_command {}
    }
}

impl TryFrom<HistEventData> for StreamMarkerMachineEvents {
    type Error = WFMachinesError;

    fn try_from(e: HistEventData) -> Result<Self, Self::Error> {
        if let Some(data) = peeked_read_marker(&e.event) {
            return data.map(|_| Self::ReadMarkerRecorded);
        }
        match peeked_marker(&e.event) {
            Some(data) => Ok(Self::MarkerRecorded(data?)),
            None => Err(WFMachinesError::Nondeterminism(format!(
                "StreamMarkerMachine does not handle {}",
                e.event
            ))),
        }
    }
}

impl TryFrom<CommandType> for StreamMarkerMachineEvents {
    type Error = WFMachinesError;

    fn try_from(c: CommandType) -> Result<Self, Self::Error> {
        match c {
            CommandType::RecordMarker => Ok(Self::CommandRecordMarker),
            _ => Err(WFMachinesError::Nondeterminism(format!(
                "StreamMarkerMachine does not handle command type {c:?}"
            ))),
        }
    }
}
