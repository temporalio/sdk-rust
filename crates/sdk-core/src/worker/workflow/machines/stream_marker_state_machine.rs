//! The state machine of one Stream marker command.
//!
//! Core records one `core_stream_append` marker for each activation that gives Workflow code
//! append results. The marker holds all of them, each with the index of its activation. For
//! example, if Workflow code gets the results of appends 1 and 2 in one activation and of append 3
//! in the next, the completion has two markers: one for 1 and 2, and one for 3. A replay then gives
//! 1 and 2 together and 3 after them, as the first run did. A burst of results adds one event to
//! History, not one per append. A `core_stream_read` marker records the read results of an
//! activation in the same way.
//!
//! Core also records a marker with no result when a Workflow Task completes while an append still
//! waits for its result, unless the task already has a Stream marker and no append that started in
//! it still waits. The marker records the task as the origin of the appends that started in it, so
//! another Worker sends them again as the same requests. Like any Stream marker, it also makes a
//! replay of the task give each result in its recorded activation. See `StreamAppendMachine`.
//!
//! The run's `WorkflowStreamState` owns the calls: a machine for each append, and the state of
//! each read. One marker command can cover several calls. This machine owns the command, so each
//! command that Core sends has one machine. It passes the command, and later the marker event, to
//! the calls that the marker holds.
//!
//! A replay sends no marker command, so it creates no marker machine. Lookahead finds the marker
//! and gives its results to the calls, and Core matches the marker event by its event id. So a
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
    constants::{STREAM_APPEND_MARKER_NAME, STREAM_READ_MARKER_NAME},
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
        PeekedMarker::Read(read) => (STREAM_READ_MARKER_NAME, marker_details(read)?),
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
    /// Give the marker command to the calls that the marker holds.
    #[display("Issued")]
    Issued(PeekedMarker),
    /// History has the marker, so its calls are done.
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
                "History has a Stream marker for {}, and this run sent one for {}",
                calls(&recorded),
                calls(sent)
            )));
        }
        TransitionResult::ok(
            [StreamMarkerCommand::Recorded(recorded)],
            MarkerCommandRecorded,
        )
    }
}

/// Names the calls that a marker records, as `appends [1, 2]` or `reads [3]`, for an error.
fn calls(marker: &PeekedMarker) -> String {
    match marker {
        PeekedMarker::Append(data) => {
            let seqs: Vec<u32> = data.appends.iter().map(|append| append.seq).collect();
            format!("appends {seqs:?}")
        }
        PeekedMarker::Read(data) => {
            let seqs: Vec<u32> = data.reads.iter().map(|read| read.seq).collect();
            format!("reads {seqs:?}")
        }
    }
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
            StreamAppendMarkerData, StreamAppendOffsets, StreamAppendResult, StreamReadMarkerData,
            StreamReadResult, stream_append_result, stream_read_result,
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

    fn read_marker(seq: u32) -> PeekedMarker {
        PeekedMarker::Read(StreamReadMarkerData {
            reads: vec![StreamReadResult {
                seq,
                stream_id: "s".to_string(),
                store: "mem".to_string(),
                result: Some(stream_read_result::Result::Page(Default::default())),
                ..Default::default()
            }],
        })
    }

    fn recorded(data: &PeekedMarker) -> HistEventData {
        let (marker_name, details) = match data {
            PeekedMarker::Append(append) => (STREAM_APPEND_MARKER_NAME, marker_details(append)),
            PeekedMarker::Read(read) => (STREAM_READ_MARKER_NAME, marker_details(read)),
        };
        let attrs = MarkerRecordedEventAttributes {
            marker_name: marker_name.to_string(),
            details: details.unwrap(),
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
        for sent in [marker(1), read_marker(1)] {
            let mut machine = issued(sent.clone());
            let responses = machine.handle_event(recorded(&sent)).unwrap();
            assert!(matches!(
                responses.as_slice(),
                [MachineResponse::StreamMarkerRecorded(got)] if *got == sent
            ));
            assert!(machine.is_final_state());
        }
    }

    // A read marker and an append marker for calls with the same seq are two markers.
    #[test]
    fn a_marker_of_the_other_kind_in_history_is_a_nondeterminism_error() {
        let mut machine = issued(marker(1));
        let error = machine.handle_event(recorded(&read_marker(1))).unwrap_err();
        assert!(
            matches!(error, WFMachinesError::Nondeterminism(_)),
            "{error:?}"
        );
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
