//! The state machine of one Stream marker command.
//!
//! Each `FlushStream` has one `core_stream_flush` marker, in the activation that delivers its
//! result, with the index of that activation. A Workflow Task completion also records a
//! `core_stream_flush` marker with `seq` 0 for each Stream with an append that no marker of the
//! Workflow Task covers.
//!
//! Each command sent to the server has one machine. This one owns a marker command and checks that
//! History has the marker that the run sent. Replay sends the same marker commands for the results
//! of `FlushStream` as the first run, built from the results that lookahead found. It sends no
//! marker with `seq` 0, so `WorkflowMachines` applies such an event with no command.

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
    shared_state StreamFlushMarkerData;

    Created --(CommandRecordMarker) --> CommandIssued;
    CommandIssued --(MarkerRecorded(StreamFlushMarkerData), shared on_marker_recorded)
      --> MarkerCommandRecorded;
}

/// The machine and command for a marker recording `data`.
pub(super) fn stream_marker(data: StreamFlushMarkerData) -> NewMachineWithCommand {
    let attrs = RecordMarkerCommandAttributes {
        marker_name: STREAM_FLUSH_MARKER_NAME.to_owned(),
        details: marker_details(&data),
        ..Default::default()
    };
    NewMachineWithCommand {
        command: attrs.into(),
        machine: StreamMarkerMachine::from_parts(Created.into(), data).into(),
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
        sent: &mut StreamFlushMarkerData,
        recorded: StreamFlushMarkerData,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        if recorded == *sent {
            return TransitionResult::default();
        }
        let message =
            format!("History has the Stream marker {recorded:?}, and this run sent {sent:?}");
        // Replay sends the marker data that it read from History, so only a cached run that
        // another attempt or Worker overtook can differ. Fail the Workflow Task, not the Workflow.
        TransitionResult::Err(WFMachinesError::Fatal(message))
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

#[cfg(test)]
mod tests {
    use super::{super::TemporalStateMachine, *};
    use temporalio_common::protos::{
        coresdk::external_data::{StreamFlushOffset, stream_flush_marker_data},
        temporal::api::{
            enums::v1::EventType,
            history::v1::{HistoryEvent, MarkerRecordedEventAttributes},
        },
    };

    // A cached run sends a marker, and another attempt of the Workflow Task completes first, with
    // a marker of its own. Workflow code is the same in both, so this must fail the task, not fail
    // the Workflow as nondeterministic.
    #[test]
    fn another_marker_in_history_fails_the_task() {
        let marker = |activation_index| StreamFlushMarkerData {
            seq: 1,
            activation_index,
            result: Some(stream_flush_marker_data::Result::Flushed(
                StreamFlushOffset::default(),
            )),
            ..Default::default()
        };
        let mut machine = stream_marker(marker(1)).machine;
        machine.handle_command(CommandType::RecordMarker).unwrap();
        let attrs = MarkerRecordedEventAttributes {
            marker_name: STREAM_FLUSH_MARKER_NAME.to_string(),
            details: marker_details(&marker(2)),
            ..Default::default()
        };
        let event = HistEventData {
            event: HistoryEvent {
                event_type: EventType::MarkerRecorded as i32,
                attributes: Some(attrs.into()),
                ..Default::default()
            },
            replaying: false,
            current_task_is_last_in_history: true,
        };
        let error = machine.handle_event(event).unwrap_err();
        assert!(matches!(error, WFMachinesError::Fatal(_)), "{error:?}");
    }
}
