//! The state machine of one Stream marker command.
//!
//! One `core_stream_append` marker is recorded per activation with append results, holding all of
//! them, each with the activation's index. For example, if Workflow code receives the results of
//! appends 1 and 2 in one activation and of append 3 in the next, the completion has two markers:
//! one for 1 and 2, and one for 3. Replay then delivers 1 and 2 together and 3 after them, as the
//! first run did. Results that arrive together, from appends to several Streams, add one event to
//! History. A `core_stream_read` marker records the read results of an activation the same way.
//!
//! A marker with no results is also recorded when a Workflow Task completes while an append or a
//! read is still waiting for its result. See `WorkflowStreamState::take_completion_marker` for
//! when and why.
//!
//! # Why a second machine
//!
//! Each command sent to the server has one machine, which receives the History event that answers
//! it. An append or a read sends no command, and one marker holds the results of several calls,
//! or none, so no call can own the marker command. This machine owns it, and checks that History
//! has the marker it sent. A Local Activity needs no second machine, because each one has its own
//! marker.
//!
//! Replay sends the same marker commands as the first run, built from the results that lookahead
//! found, so its marker events match commands in the queue as any other command event does. The
//! exception is a marker with no results: replay has no unfinished call to send one for, so
//! `WorkflowMachines` applies that event without a command.

use super::{
    EventInfo, HistEventData, NewMachineWithCommand, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError,
    streams::{PeekedMarker, marker_details, peeked_marker},
};
use temporalio_common::protos::{
    constants::{STREAM_APPEND_MARKER_NAME, STREAM_READ_MARKER_NAME},
    temporal::api::{command::v1::RecordMarkerCommandAttributes, enums::v1::CommandType},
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
    let (name, details) = match &data {
        PeekedMarker::Append(append) => (STREAM_APPEND_MARKER_NAME, marker_details(append)),
        PeekedMarker::Read(read) => (STREAM_READ_MARKER_NAME, marker_details(read)),
    };
    let attrs = RecordMarkerCommandAttributes {
        marker_name: name.to_owned(),
        details,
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
        // A live run sends the results of its own Store calls, so only a cached run that another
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
            StreamAppendMarkerData, StreamAppendOffsets, StreamAppendResult, stream_append_result,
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
        let marker = |activation_index| StreamAppendMarkerData {
            appends: vec![StreamAppendResult {
                seq: 1,
                activation_index,
                result: Some(stream_append_result::Result::Appended(
                    StreamAppendOffsets::default(),
                )),
                ..Default::default()
            }],
        };
        let mut machine = stream_marker(PeekedMarker::Append(marker(1))).machine;
        machine.handle_command(CommandType::RecordMarker).unwrap();
        let attrs = MarkerRecordedEventAttributes {
            marker_name: STREAM_APPEND_MARKER_NAME.to_string(),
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
