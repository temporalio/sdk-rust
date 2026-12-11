//! The state machine of one `FlushStream` command.
//!
//! A flush waits until the Store has written or refused every append of its Stream before it. It
//! works like a Local Activity. The command doesn't add any event to History. Core pushes the
//! flush into the append queue of its Stream, delivers the result to Workflow code in an
//! activation, and records the result in a `core_stream_flush` marker. A replay takes the result
//! from the marker and pushes nothing.
//!
//! # Markers
//!
//! A flush doesn't send any command to the server. A `StreamMarkerMachine` owns its marker command
//! and checks that History has the marker. A flush is done once Workflow code has its result,
//! since the marker command then holds it.
//!
//! `WorkflowStreamState` pushes the flush and computes its result from the answers of the queue.
//!
//! # Lookahead
//!
//! A Workflow Task's markers come after its completed event in History, but Workflow code received
//! their results during the task. So before a task's first activation, replay looks ahead at its
//! events and hands each marker to its flush, where the result waits for the activation that the
//! marker records. If Workflow code hasn't issued the command yet, the result waits for the
//! command.

use super::{OnEventWrapper, StateMachine, TransitionResult, WFMachinesError, fsm};
use crate::worker::workflow::streams::marker::flush_job;
use temporalio_common::protos::coresdk::{
    external_data::{
        StreamFailure, StreamFlushMarkerData, StreamFlushOffset, stream_flush_marker_data,
    },
    workflow_activation::ResolveStreamFlush,
};
use temporalio_streams::proto::sdk::StreamRef;

fsm! {
    pub(crate) name StreamFlushMachine;
    command FlushCommand;
    error WFMachinesError;
    shared_state FlushData;

    // Core creates the machine in one of these two states.
    Executing --(Schedule) --> Queued;
    Replaying --(Schedule) --> WaitingResolveFromMarkerLookAhead;

    // Live path: the queue answers the flush, and a marker records the result.
    Queued --(StoreAnswer(StoreAnswer), shared resolve) --> StoreResultReady;
    StoreResultReady --(Deliver(u64), deliver) --> Delivered;

    // Replay path: History has the result, so nothing is pushed.
    WaitingResolveFromMarkerLookAhead --(HandleKnownResult(StreamFlushMarkerData), on_known_result)
      --> RecordedResult;
    RecordedResult --(Deliver(u64), deliver) --> Delivered;

    // Replay ends, or an Update-only task's Update is accepted, with no result in History for the
    // flush, so it goes live.
    WaitingResolveFromMarkerLookAhead --(StartedNonReplayWFT) --> Queued;
}

#[derive(Clone)]
pub(crate) struct FlushData {
    seq: u32,
    stream: StreamRef,
    appended_through: u32,
}

/// The result of a flush, and its position among its activation's Local Activity resolutions and
/// Stream flush results.
pub(crate) struct StoreAnswer {
    result: Result<Vec<u8>, StreamFailure>,
    sub_index: u32,
}

pub(crate) enum FlushCommand {
    /// Deliver the result to Workflow code at this position in the activation.
    Notify(ResolveStreamFlush, u32),
    /// Record the result in a marker.
    RecordResult(StreamFlushMarkerData),
}

/// A new flush of a run that can push it now.
#[derive(Default, Clone)]
pub(crate) struct Executing;

/// A new flush of a replaying run.
#[derive(Default, Clone)]
pub(crate) struct Replaying;

/// Replaying, and it isn't known yet whether History has a result for the flush.
#[derive(Default, Clone)]
pub(crate) struct WaitingResolveFromMarkerLookAhead;

/// The flush is in the queue of its Stream, and its answer hasn't arrived.
#[derive(Default, Clone)]
pub(crate) struct Queued;

/// The result is waiting for the next activation.
#[derive(Clone)]
pub(crate) struct StoreResultReady(StreamFlushMarkerData);

/// History has the result, which is waiting for the activation that its marker records.
#[derive(Clone)]
pub(crate) struct RecordedResult(StreamFlushMarkerData);

/// Workflow code and the marker command of the delivering activation both have the result.
#[derive(Default, Clone)]
pub(crate) struct Delivered;

impl From<Executing> for Queued {
    fn from(_: Executing) -> Self {
        Self
    }
}

impl From<Replaying> for WaitingResolveFromMarkerLookAhead {
    fn from(_: Replaying) -> Self {
        Self
    }
}

impl From<WaitingResolveFromMarkerLookAhead> for Queued {
    fn from(_: WaitingResolveFromMarkerLookAhead) -> Self {
        Self
    }
}

impl WaitingResolveFromMarkerLookAhead {
    fn on_known_result(
        self,
        data: StreamFlushMarkerData,
    ) -> StreamFlushMachineTransition<RecordedResult> {
        TransitionResult::ok([], RecordedResult(data))
    }
}

impl Queued {
    fn resolve(
        self,
        data: &mut FlushData,
        answer: StoreAnswer,
    ) -> StreamFlushMachineTransition<StoreResultReady> {
        let result = match answer.result {
            Ok(last_offset) => {
                stream_flush_marker_data::Result::Flushed(StreamFlushOffset { last_offset })
            }
            Err(failure) => stream_flush_marker_data::Result::Failure(failure),
        };
        let marker = StreamFlushMarkerData {
            seq: data.seq,
            stream_id: data.stream.id.clone(),
            store: data.stream.store.clone(),
            activation_index: 0,
            activation_sub_index: answer.sub_index,
            result: Some(result),
            appended_through: data.appended_through,
        };
        TransitionResult::ok([], StoreResultReady(marker))
    }
}

impl StoreResultReady {
    fn deliver(mut self, index: u64) -> StreamFlushMachineTransition<Delivered> {
        self.0.activation_index = index;
        TransitionResult::commands([
            FlushCommand::Notify(flush_job(&self.0), self.0.activation_sub_index),
            FlushCommand::RecordResult(self.0),
        ])
    }
}

impl RecordedResult {
    /// Replay sends the recorded marker data unchanged, so the marker command equals the marker in
    /// History.
    fn deliver(self, _: u64) -> StreamFlushMachineTransition<Delivered> {
        TransitionResult::commands([
            FlushCommand::Notify(flush_job(&self.0), self.0.activation_sub_index),
            FlushCommand::RecordResult(self.0),
        ])
    }
}

impl StreamFlushMachine {
    /// Creates the machine for a new command of a run that pushes the flush now.
    /// `appended_through` is the `seq` of the last append to the same Stream before it.
    pub(crate) fn executing(seq: u32, stream: StreamRef, appended_through: u32) -> Self {
        Self::new(Executing.into(), seq, stream, appended_through)
    }

    /// Creates the machine for a new command of a run that can't push it, as during a replay. It
    /// waits until [`Self::peek`] gives it the result from History, or [`Self::go_live`] makes it
    /// live.
    pub(crate) fn replaying(seq: u32, stream: StreamRef, appended_through: u32) -> Self {
        Self::new(Replaying.into(), seq, stream, appended_through)
    }

    fn new(state: StreamFlushMachineState, seq: u32, stream: StreamRef, appended: u32) -> Self {
        let data = FlushData {
            seq,
            stream,
            appended_through: appended,
        };
        let mut machine = Self::from_parts(state, data);
        machine
            .on_event_mut(StreamFlushMachineEvents::Schedule)
            .expect("A new flush can be scheduled");
        machine
    }

    pub(crate) fn stream(&self) -> &StreamRef {
        &self.shared_state.stream
    }

    /// Makes a replayed flush live once replay is over and History has no result for it. Returns
    /// false if it wasn't waiting for a result from History.
    pub(crate) fn go_live(&mut self) -> bool {
        if !matches!(
            self.state(),
            StreamFlushMachineState::WaitingResolveFromMarkerLookAhead(_)
        ) {
            return false;
        }
        self.on_event_mut(StreamFlushMachineEvents::StartedNonReplayWFT)
            .expect("A replayed flush with no result can go live");
        true
    }

    /// Takes the flush's result from History and returns the index of the activation that
    /// delivers it. Fails as nondeterministic if History records another Stream or Store for the
    /// flush, or another last append to its Stream before it.
    pub(crate) fn peek(&mut self, data: StreamFlushMarkerData) -> Result<u64, WFMachinesError> {
        let FlushData {
            stream,
            appended_through,
            ..
        } = &self.shared_state;
        let seq = data.seq;
        // Changed Workflow code can't cause this. Only a cached run that another attempt or Worker
        // overtook has pushed the flush, so fail the Workflow Task and let the run replay.
        if !matches!(
            self.state(),
            StreamFlushMachineState::WaitingResolveFromMarkerLookAhead(_)
        ) {
            return Err(WFMachinesError::Fatal(format!(
                "History has a result of Stream flush {seq}, which isn't waiting for one"
            )));
        }
        if stream.id != data.stream_id || stream.store != data.store {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream flush {seq} is for Stream `{}` in Store `{}`, and History has it for \
                 Stream `{}` in Store `{}`",
                stream.id, stream.store, data.stream_id, data.store
            )));
        }
        // Catches an append added or removed before the flush.
        if *appended_through != data.appended_through {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream flush {seq} comes after append {appended_through} to Stream `{}`, and \
                 History has it after append {}",
                stream.id, data.appended_through
            )));
        }
        let index = data.activation_index;
        self.on_event_mut(StreamFlushMachineEvents::HandleKnownResult(data))
            .expect("A waiting flush takes its recorded result");
        Ok(index)
    }

    /// Takes the result of a pushed flush, at position `sub_index` in its activation. Returns
    /// false if the flush isn't waiting for an answer.
    pub(crate) fn resolve(
        &mut self,
        result: Result<Vec<u8>, StreamFailure>,
        sub_index: u32,
    ) -> bool {
        if !matches!(self.state(), StreamFlushMachineState::Queued(_)) {
            return false;
        }
        let answer = StoreAnswer { result, sub_index };
        self.on_event_mut(StreamFlushMachineEvents::StoreAnswer(answer))
            .expect("A queued flush takes its result");
        true
    }

    /// The refusal that the result of the flush reports, if it has one and Workflow code hasn't
    /// received it.
    pub(crate) fn undelivered_refusal(&self) -> Option<&StreamFailure> {
        match self.state() {
            StreamFlushMachineState::StoreResultReady(StoreResultReady(
                StreamFlushMarkerData {
                    result: Some(stream_flush_marker_data::Result::Failure(failure)),
                    ..
                },
            )) => Some(failure),
            _ => None,
        }
    }

    /// Delivers the result in activation `index`. Returns the job, the result's position in the
    /// activation, and the data of its marker.
    pub(crate) fn deliver(
        mut self,
        index: u64,
    ) -> (ResolveStreamFlush, u32, StreamFlushMarkerData) {
        let mut effects = self
            .on_event_mut(StreamFlushMachineEvents::Deliver(index))
            .expect("A ready flush can deliver its result")
            .into_iter();
        let (Some(FlushCommand::Notify(job, sub_index)), Some(FlushCommand::RecordResult(data))) =
            (effects.next(), effects.next())
        else {
            unreachable!("A delivered flush produces its job and its marker data");
        };
        (job, sub_index, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Another attempt or Worker records a flush's result, and a cached run sees that marker while
    // its own flush is in the queue. Workflow code is the same in both, so this must fail the
    // task, not fail the Workflow as nondeterministic.
    #[test]
    fn a_recorded_result_for_a_pushed_flush_fails_the_task() {
        let stream = StreamRef {
            id: "s".to_string(),
            store: "mem".to_string(),
        };
        let mut flush = StreamFlushMachine::executing(1, stream, 0);
        let data = StreamFlushMarkerData {
            seq: 1,
            stream_id: "s".to_string(),
            store: "mem".to_string(),
            ..Default::default()
        };
        let error = flush.peek(data).unwrap_err();
        assert!(matches!(error, WFMachinesError::Fatal(_)), "{error:?}");
    }
}
