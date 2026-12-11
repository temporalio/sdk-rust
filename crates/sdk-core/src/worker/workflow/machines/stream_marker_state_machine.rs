//! The state machine of one Stream marker command.
//!
//! Each `FlushStream` gets one `core_stream_flush` marker, in the activation that delivers its
//! result, with the index of that activation. A Workflow Task completion also gets one
//! `core_stream_append` marker if the task pushed an append that no marker of the task covers.
//!
//! # Why a second machine
//!
//! Each command sent to the server has one machine, which receives the History event that answers
//! it. A flush machine lives only until Workflow code receives its result, and the append marker
//! belongs to no command of Workflow code. This machine owns the marker command and checks that
//! History has the marker it sent.
//!
//! Replay sends the same flush marker commands as the first run, built from the results that
//! lookahead found, so its marker events match commands in the queue as any other command event
//! does. Replay pushes nothing, so it sends no append marker, and `WorkflowMachines` applies that
//! event without a command.

use super::{
    EventInfo, HistEventData, NewMachineWithCommand, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError,
    streams::{PeekedMarker, peeked_marker},
};
use temporalio_common::protos::temporal::api::{
    command::v1::RecordMarkerCommandAttributes, enums::v1::CommandType,
};

fsm! {
    pub(super) name StreamMarkerMachine;
    command StreamMarkerCommand;
    error WFMachinesError;
    shared_state PeekedMarker;

    Created --(CommandRecordMarker) --> CommandIssued;
    CommandIssued --(MarkerRecorded(RecordedMarker), shared on_marker_recorded)
      --> MarkerCommandRecorded;
}

/// The machine and command for a marker recording `data`.
pub(super) fn stream_marker(data: PeekedMarker) -> NewMachineWithCommand {
    let attrs = RecordMarkerCommandAttributes {
        marker_name: data.name().to_owned(),
        details: data.details(),
        ..Default::default()
    };
    NewMachineWithCommand {
        command: attrs.into(),
        machine: StreamMarkerMachine::from_parts(Created.into(), data).into(),
    }
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamMarkerCommand {}

/// A marker event from History, and whether its Workflow Task is being replayed.
#[derive(Debug, Clone)]
pub(super) struct RecordedMarker {
    data: PeekedMarker,
    replaying: bool,
}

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
        sent: &mut PeekedMarker,
        recorded: RecordedMarker,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        if recorded.data == *sent {
            return TransitionResult::default();
        }
        let message = format!(
            "History has the Stream marker {:?}, and this run sent {sent:?}",
            recorded.data
        );
        // A live run sends the results of its own flushes, so only a cached run that another
        // attempt or Worker overtook can differ from History. Fail the Workflow Task and let the
        // run replay.
        TransitionResult::Err(if recorded.replaying {
            WFMachinesError::Nondeterminism(message)
        } else {
            WFMachinesError::Fatal(message)
        })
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
            Some(data) => Ok(Self::MarkerRecorded(RecordedMarker {
                data: data?,
                replaying: e.replaying,
            })),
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
        coresdk::external_data::{
            StreamFlushMarkerData, StreamFlushOffset, stream_flush_marker_data,
        },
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
        let marker = |activation_index| {
            PeekedMarker::Flush(StreamFlushMarkerData {
                seq: 1,
                activation_index,
                result: Some(stream_flush_marker_data::Result::Flushed(
                    StreamFlushOffset::default(),
                )),
                ..Default::default()
            })
        };
        let mut machine = stream_marker(marker(1)).machine;
        machine.handle_command(CommandType::RecordMarker).unwrap();
        let attrs = MarkerRecordedEventAttributes {
            marker_name: marker(2).name().to_string(),
            details: marker(2).details(),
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
