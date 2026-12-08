//! The state machine of one Stream marker command.
//!
//! Core records one `core_stream_append` marker for each activation that gives Workflow code
//! append results. The marker holds all of them, each with the index of its activation. For
//! example, if Workflow code gets the results of appends 1 and 2 in one activation and of append 3
//! in the next, the completion has two markers: one for 1 and 2, and one for 3. A replay then gives
//! 1 and 2 together and 3 after them, as the first run did. A burst of results adds one event to
//! History, not one per append.
//!
//! Core also records a marker with no result when a Workflow Task completes while an append still
//! waits for its result, unless the task already has a Stream marker and no append that started in
//! it still waits. The marker records the task as the origin of the appends that started in it, so
//! another Worker sends them again as the same requests. Like any Stream marker, it also makes a
//! replay of the task give each result in its recorded activation. See `StreamAppendMachine`.
//!
//! # Why a second machine
//!
//! Core pairs each command that it sends with one machine, and gives a History event to the machine
//! of the command that the event answers. An append sends no command to the server, so the marker
//! command is the only one that its machine could own. But one marker holds the results of several
//! appends, and a marker with no result holds none. So no append machine can own the marker
//! command, and this machine owns it instead. It checks that History has the marker that it sent,
//! and passes the command, and later the marker event, to each append that the marker holds. The
//! state of each append stays in its `StreamAppendMachine`, which the run's `WorkflowStreamState`
//! owns.
//!
//! A Local Activity needs no second machine, because each one has a marker of its own. If Core gave
//! each append a marker of its own, a burst of results would add one History event per append, and
//! a marker with no result would still belong to no append.
//!
//! A replay sends no marker command, so it creates no marker machine. Lookahead finds the marker
//! and gives its results to the appends, and Core matches the marker event by its event id. So a
//! replay doesn't check where a marker sits among the command events.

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

    Created --(CommandRecordMarker, shared on_command_record_marker) --> CommandIssued;
    CommandIssued --(MarkerRecorded(PeekedMarker), shared on_marker_recorded)
      --> MarkerCommandRecorded;
}

/// Returns the machine and the command of a marker that records `data`. Fails if the data is over
/// the size limit of a marker.
pub(super) fn stream_marker(data: PeekedMarker) -> Result<NewMachineWithCommand, WFMachinesError> {
    let (name, details) = match &data {
        PeekedMarker::Append(append) => (STREAM_APPEND_MARKER_NAME, marker_details(append)?),
    };
    let attrs = RecordMarkerCommandAttributes {
        marker_name: name.to_owned(),
        details,
        ..Default::default()
    };
    Ok(NewMachineWithCommand {
        command: attrs.into(),
        machine: StreamMarkerMachine::from_parts(Created.into(), data).into(),
    })
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamMarkerCommand {
    /// Give the marker command to the appends that the marker holds.
    #[display("Issued")]
    Issued(PeekedMarker),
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

impl Created {
    fn on_command_record_marker(
        self,
        data: &mut PeekedMarker,
    ) -> StreamMarkerMachineTransition<CommandIssued> {
        TransitionResult::ok([StreamMarkerCommand::Issued(data.clone())], CommandIssued)
    }
}

impl CommandIssued {
    fn on_marker_recorded(
        self,
        sent: &mut PeekedMarker,
        recorded: PeekedMarker,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        if recorded != *sent {
            return TransitionResult::Err(WFMachinesError::Nondeterminism(format!(
                "History has a Stream marker for appends {:?}, and this run sent one for appends \
                 {:?}",
                seqs(&recorded),
                seqs(sent)
            )));
        }
        TransitionResult::ok(
            [StreamMarkerCommand::Recorded(recorded)],
            MarkerCommandRecorded,
        )
    }
}

/// Returns the seqs of the appends that a marker records, to name them in an error.
fn seqs(marker: &PeekedMarker) -> Vec<u32> {
    let PeekedMarker::Append(data) = marker;
    data.appends.iter().map(|append| append.seq).collect()
}

impl WFMachinesAdapter for StreamMarkerMachine {
    fn adapt_response(
        &self,
        my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, Self::Error> {
        Ok(vec![match my_command {
            StreamMarkerCommand::Issued(data) => MachineResponse::StreamMarkerIssued(data),
            StreamMarkerCommand::Recorded(data) => MachineResponse::StreamMarkerRecorded(data),
        }])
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
    use crate::worker::workflow::machines::Machines;
    use temporalio_common::protos::{
        coresdk::external_data::{
            StreamAppendMarkerData, StreamAppendOffsets, StreamAppendResult, stream_append_result,
        },
        temporal::api::{
            enums::v1::EventType,
            history::v1::{HistoryEvent, MarkerRecordedEventAttributes, history_event},
        },
    };

    fn marker(seq: u32) -> PeekedMarker {
        PeekedMarker::Append(StreamAppendMarkerData {
            appends: vec![StreamAppendResult {
                seq,
                stream_id: "s".to_string(),
                store: "mem".to_string(),
                activation_index: 0,
                before_local_activity: None,
                result: Some(stream_append_result::Result::Appended(
                    StreamAppendOffsets {
                        first_offset: vec![1],
                        last_offset: vec![1],
                    },
                )),
            }],
            pending_origin: None,
        })
    }

    fn recorded(data: &PeekedMarker) -> HistEventData {
        let PeekedMarker::Append(append) = data;
        let attrs = MarkerRecordedEventAttributes {
            marker_name: STREAM_APPEND_MARKER_NAME.to_string(),
            details: marker_details(append).unwrap(),
            ..Default::default()
        };
        event(EventType::MarkerRecorded, Some(attrs.into()))
    }

    fn event(kind: EventType, attributes: Option<history_event::Attributes>) -> HistEventData {
        HistEventData {
            event: HistoryEvent {
                event_id: 5,
                event_type: kind as i32,
                attributes,
                ..Default::default()
            },
            replaying: false,
            current_task_is_last_in_history: true,
        }
    }

    /// Returns a machine that has issued its command, as `prepare_commands` leaves it.
    fn issued(data: PeekedMarker) -> Machines {
        let mut machine = stream_marker(data.clone()).unwrap().machine;
        let responses = machine.handle_command(CommandType::RecordMarker).unwrap();
        assert!(matches!(
            responses.as_slice(),
            [MachineResponse::StreamMarkerIssued(sent)] if *sent == data
        ));
        machine
    }

    #[test]
    fn the_marker_event_that_was_sent_completes_the_marker() {
        let mut machine = issued(marker(1));
        let responses = machine.handle_event(recorded(&marker(1))).unwrap();
        assert!(matches!(
            responses.as_slice(),
            [MachineResponse::StreamMarkerRecorded(got)] if *got == marker(1)
        ));
        assert!(machine.is_final_state());
    }

    #[test]
    fn another_marker_in_history_is_a_nondeterminism_error() {
        let mut machine = issued(marker(1));
        let error = machine.handle_event(recorded(&marker(2))).unwrap_err();
        assert!(
            matches!(error, WFMachinesError::Nondeterminism(_)),
            "{error:?}"
        );
    }

    #[test]
    fn an_event_that_is_not_a_stream_marker_is_a_nondeterminism_error() {
        let mut machine = issued(marker(1));
        let error = machine
            .handle_event(event(EventType::TimerStarted, None))
            .unwrap_err();
        assert!(
            matches!(error, WFMachinesError::Nondeterminism(_)),
            "{error:?}"
        );
    }
}
