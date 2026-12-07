//! The state machine of one Stream marker command.
//!
//! One `core_stream_append` marker is recorded per activation with append results, holding all of
//! them along with the activation's index. For example, if Workflow code receives the results of
//! appends 1 and 2 in one activation and of append 3 in the next, the completion has two markers:
//! one for 1 and 2, and one for 3. Replay then delivers 1 and 2 together and 3 after them, as the
//! first run did. A burst of results adds one event to History, not one per append.
//!
//! A marker with no results is also recorded when a Workflow Task completes while an append is
//! still waiting for its result. See `WorkflowStreamState::take_completion_marker` for when and
//! why.
//!
//! # Why a second machine
//!
//! Each command sent to the server is paired with one machine, which receives the History event
//! that answers it. An append sends no command, so the marker command is the only one its machine
//! could own. But one marker holds the results of several appends, and a marker with no results
//! holds none, so no append machine can own it. This machine owns it instead: it checks that
//! History has the marker it sent, and passes the marker event to each append the marker holds.
//! Each append's state stays in its `StreamAppendMachine`.
//!
//! A Local Activity needs no second machine, because each one has its own marker.
//!
//! A replay doesn't send any marker command, so it doesn't create any marker machine. Lookahead
//! finds the marker and gives its results to the appends, and Core matches the marker event by its
//! event id. So a replay doesn't check where a marker sits among the command events.

use super::{
    EventInfo, HistEventData, NewMachineWithCommand, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError,
    streams::{PeekedMarker, marker_details, peeked_marker},
};
use temporalio_common::protos::{
    constants::STREAM_APPEND_MARKER_NAME,
    temporal::api::{command::v1::RecordMarkerCommandAttributes, enums::v1::CommandType},
};

fsm! {
    pub(super) name StreamMarkerMachine;
    command StreamMarkerCommand;
    error WFMachinesError;
    shared_state PeekedMarker;

    Created --(CommandRecordMarker) --> CommandIssued;
    CommandIssued --(MarkerRecorded(PeekedMarker), shared on_marker_recorded)
      --> MarkerCommandRecorded;
}

/// The machine and command for a marker recording `data`.
pub(super) fn stream_marker(data: PeekedMarker) -> NewMachineWithCommand {
    let (name, details) = match &data {
        PeekedMarker::Append(append) => (STREAM_APPEND_MARKER_NAME, marker_details(append)),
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
pub(super) enum StreamMarkerCommand {
    /// History has the marker, so its appends are done.
    #[display("Recorded")]
    Recorded(PeekedMarker),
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
        recorded: PeekedMarker,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        // Only a cached run that another attempt or Worker overtook can see a different marker
        // here, so fail the Workflow Task and let the run replay.
        if recorded != *sent {
            return TransitionResult::Err(WFMachinesError::Fatal(
                "History has another Stream marker than the one that this run sent".to_string(),
            ));
        }
        TransitionResult::ok(
            [StreamMarkerCommand::Recorded(recorded)],
            MarkerCommandRecorded,
        )
    }
}

impl WFMachinesAdapter for StreamMarkerMachine {
    fn adapt_response(
        &self,
        my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, Self::Error> {
        let StreamMarkerCommand::Recorded(data) = my_command;
        Ok(vec![MachineResponse::StreamMarkerRecorded(data)])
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
        coresdk::external_data::{StreamAppendMarkerData, StreamAppendOrigin},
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
        let marker = |attempt| StreamAppendMarkerData {
            appends: vec![],
            pending_origin: Some(StreamAppendOrigin {
                started_event_id: 3,
                attempt,
                ..Default::default()
            }),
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
