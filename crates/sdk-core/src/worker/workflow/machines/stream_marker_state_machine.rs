//! The state machine of one `core_stream_flush` marker command.
//!
//! The machine checks that the marker event in History has the `seq` of its command. In replay,
//! Core creates the same marker commands for the `FlushStream` results as in the first run, from
//! the results that lookahead found. Replay creates no command for a marker with `seq` 0, so
//! `WorkflowMachines` handles that event without a machine.

use super::{
    EventInfo, HistEventData, NewMachineWithCommand, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError,
    streams::{marker_details, peeked_marker},
};
use temporalio_common::protos::{
    constants::STREAM_FLUSH_MARKER_NAME,
    coresdk::external_data::StreamFlushMarkerData,
    temporal::api::{command::v1::RecordMarkerCommandAttributes, enums::v1::CommandType},
};

fsm! {
    pub(super) name StreamMarkerMachine;
    command StreamMarkerCommand;
    error WFMachinesError;
    shared_state u32;

    Created --(CommandRecordMarker) --> CommandIssued;
    CommandIssued --(MarkerRecorded(u32), shared on_marker_recorded) --> MarkerCommandRecorded;
}

/// Creates the machine and command for a marker that records `data`.
pub(super) fn stream_marker(data: StreamFlushMarkerData) -> NewMachineWithCommand {
    let attrs = RecordMarkerCommandAttributes {
        marker_name: STREAM_FLUSH_MARKER_NAME.to_owned(),
        details: marker_details(&data),
        ..Default::default()
    };
    NewMachineWithCommand {
        command: attrs.into(),
        machine: StreamMarkerMachine::from_parts(Created.into(), data.seq).into(),
    }
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamMarkerCommand {}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Created;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct CommandIssued;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct MarkerCommandRecorded;

impl From<Created> for CommandIssued {
    fn from(_: Created) -> Self {
        Self
    }
}

impl CommandIssued {
    fn on_marker_recorded(
        self,
        sent: &mut u32,
        recorded: u32,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        if recorded == *sent {
            return TransitionResult::default();
        }
        // The Workflow code changed and issued a `FlushStream` in a different activation than
        // History has.
        TransitionResult::Err(WFMachinesError::Nondeterminism(format!(
            "History has the marker of Stream flush {recorded}, and this run sent the marker of \
             Stream flush {sent}"
        )))
    }
}

impl WFMachinesAdapter for StreamMarkerMachine {
    fn adapt_response(
        &self,
        _my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, Self::Error> {
        Ok(vec![])
    }
}

impl TryFrom<HistEventData> for StreamMarkerMachineEvents {
    type Error = WFMachinesError;

    fn try_from(e: HistEventData) -> Result<Self, Self::Error> {
        match peeked_marker(&e.event) {
            Some(data) => Ok(Self::MarkerRecorded(data?.seq)),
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
