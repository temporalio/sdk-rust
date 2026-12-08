//! The state machine of one `AppendToStream` command.
//!
//! An append writes Records to a Stream in a Store. It works like a Local Activity. The command
//! doesn't add any event to History. Core makes the Store call while the Workflow Task is open,
//! delivers the result to Workflow code in an activation, and records the result in a
//! `core_stream_append` marker. A replay takes the result from the marker (and doesn't write the
//! Records again).
//!
//! # Producer and attempt
//!
//! The Store keeps the Producer of each Record. The Producer of an append is the run, plus the
//! Workflow Task in which the append started. Core identifies that task by the started event id of
//! the last completed task before it. Every attempt of the task has that same id, so all the
//! attempts are one Producer. The attempt (its started event id, number and start time) tells them
//! apart, and later attempts sort after earlier ones.
//!
//! A Store may fence: once a later attempt of a Producer writes to a Stream, the Store answers
//! FENCED to earlier attempts, so a Worker that loses its task to a retry can't write after the
//! retry does.
//!
//! # Request id
//!
//! Each append sends a request id. It has the run id, the attempt key of its Producer, and its
//! `seq`, as in `run-1/<attempt key>/3`. Each try sends the same id, so the Store can answer a
//! resend with the first offsets instead of writing the Records twice.
//!
//! # Markers
//!
//! One marker holds all the append results of one activation. Appends don't send any command to
//! the server. A `StreamMarkerMachine` owns the marker command instead. It passes the marker event
//! to each append that has a result in the marker.
//!
//! `WorkflowStreamState` decides when an append starts, because appends to one Stream run one at a
//! time, in command order. This machine builds the Store request.
//!
//! # Lookahead
//!
//! A Workflow Task's markers come after its completed event in History, but Workflow code received
//! their results during the task. So before a task's first activation, replay looks ahead at its
//! events and hands each marker result to its append, where it waits for the activation the marker
//! records. If Workflow code hasn't issued the command yet, the result waits for the command.
//!
//! # An append that runs past the end of its Workflow Task
//!
//! A Workflow Task can complete while an append is `Queued` or `Writing`, for example at a
//! heartbeat. On the same Worker the append carries on, and its result arrives in a later Workflow
//! Task. The completion holds a marker with no results that records the task as the append's
//! `pending_origin`.
//!
//! If another Worker takes over the run, it replays, and its machine for that append waits in
//! `WaitingResolveFromMarkerLookAhead`, taking its origin from the marker. Once the run is live,
//! the machine writes as the Producer attempt of that origin, so it sends the same request id as
//! the first Worker. If the first write reached the Store and the Store still keeps that batch,
//! the Store answers with the first offsets instead of writing the Records again.

use super::{OnEventWrapper, StateMachine, TransitionResult, WFMachinesError, fsm};
use crate::worker::workflow::streams::{
    StreamRuntimes, WorkflowTask,
    manager::{Call, Op},
    marker::append_job,
};
use temporalio_common::protos::{
    coresdk::{
        external_data::{StreamAppendResult, stream_append_result},
        workflow_activation::ResolveStreamAppend,
    },
    temporal::api::common::v1::Payload,
};
use temporalio_streams::{
    attempt::attempt_key,
    proto::{
        AppendRecord, Producer, WorkflowProducer,
        producer::Kind,
        sdk::{AppendRecordsRequest, StreamRef},
    },
};

fsm! {
    pub(crate) name StreamAppendMachine;
    command AppendCommand;
    error WFMachinesError;
    shared_state AppendData;

    // Core creates the machine in one of these two states.
    Executing --(Schedule, shared on_schedule) --> Queued;
    Replaying --(Schedule) --> WaitingResolveFromMarkerLookAhead;

    // Live path: the Store call runs, and a marker records its result.
    Queued --(QueueHead(WorkflowProducer), shared start) --> Writing;
    Writing --(StoreResult(StoreAnswer), shared resolve) --> StoreResultReady;
    StoreResultReady --(Deliver(u64), deliver) --> ResultNotified;
    ResultNotified --(MarkerRecorded) --> MarkerRecorded;

    // Replay path: History has the result, so no Store call runs.
    WaitingResolveFromMarkerLookAhead --(HandleKnownResult(StreamAppendResult), on_known_result)
      --> RecordedResult;
    RecordedResult --(Deliver(u64), deliver) --> ResolvedFromMarkerLookAheadWaitingMarkerEvent;
    ResolvedFromMarkerLookAheadWaitingMarkerEvent --(MarkerRecorded) --> MarkerRecorded;

    // Replay reaches a new Workflow Task before History records a result for the append. The
    // append goes live, writing as the origin attempt a marker recorded for it, if any.
    WaitingResolveFromMarkerLookAhead --(StartedNonReplayWFT(LiveTask),
                                         shared on_started_non_replay_wft) --> Queued;
}

#[derive(Clone)]
pub(crate) struct AppendData {
    seq: u32,
    stream: StreamRef,
    /// Workflow Task the append started in. The append writes as this task's Producer attempt,
    /// even when another Worker resends it.
    origin: Option<WorkflowTask>,
}

/// The Store's answer to an append, and the result's position among its activation's Local
/// Activity resolutions and Stream results.
pub(crate) struct StoreAnswer {
    result: stream_append_result::Result,
    sub_index: u32,
}

/// The Workflow Task an append goes live in. Only [`live_task`] creates one, after checking that
/// the append's Store has a runtime.
#[derive(Clone)]
pub(crate) struct LiveTask {
    /// The run's current Workflow Task.
    task: WorkflowTask,
}

pub(crate) enum AppendCommand {
    Run(Call),
    /// Deliver the result to Workflow code at this position in the activation.
    Notify(ResolveStreamAppend, u32),
    /// Add the live result to the activation's marker.
    RecordResult(StreamAppendResult),
}

/// A new append of a run that can make Store calls now.
#[derive(Clone)]
pub(crate) struct Executing {
    bodies: Vec<Payload>,
    live: LiveTask,
}

/// A new append of a replaying run.
#[derive(Clone)]
pub(crate) struct Replaying {
    bodies: Vec<Payload>,
}

/// Replaying, and it isn't known yet whether History has a result for the append.
#[derive(Clone)]
pub(crate) struct WaitingResolveFromMarkerLookAhead {
    bodies: Vec<Payload>,
}

/// A live append waiting for earlier appends to its Stream.
#[derive(Clone)]
pub(crate) struct Queued {
    bodies: Vec<Payload>,
}

/// The Store call with this id is running.
#[derive(Clone)]
pub(crate) struct Writing {
    call_id: u64,
}

/// The Store has answered, and the result is waiting for the next activation.
#[derive(Clone)]
pub(crate) struct StoreResultReady(StreamAppendResult);

/// History has the result, which is waiting for the activation its marker records.
#[derive(Clone)]
pub(crate) struct RecordedResult(StreamAppendResult);

/// Workflow code and the marker of the delivering activation both have the live result. The
/// machine is waiting for the marker's event.
#[derive(Default, Clone)]
pub(crate) struct ResultNotified;

/// Workflow code has the recorded result, and replay hasn't reached the marker event yet.
#[derive(Default, Clone)]
pub(crate) struct ResolvedFromMarkerLookAheadWaitingMarkerEvent;

/// History has the result's marker event, so the append is done.
#[derive(Default, Clone)]
pub(crate) struct MarkerRecorded;

impl From<ResultNotified> for MarkerRecorded {
    fn from(_: ResultNotified) -> Self {
        Self
    }
}

impl From<ResolvedFromMarkerLookAheadWaitingMarkerEvent> for MarkerRecorded {
    fn from(_: ResolvedFromMarkerLookAheadWaitingMarkerEvent) -> Self {
        Self
    }
}

impl From<Replaying> for WaitingResolveFromMarkerLookAhead {
    fn from(replaying: Replaying) -> Self {
        Self {
            bodies: replaying.bodies,
        }
    }
}

impl Executing {
    fn on_schedule(self, data: &mut AppendData) -> StreamAppendMachineTransition<Queued> {
        TransitionResult::ok([], go_live(data, self.live, self.bodies))
    }
}

impl WaitingResolveFromMarkerLookAhead {
    fn on_started_non_replay_wft(
        self,
        data: &mut AppendData,
        live: LiveTask,
    ) -> StreamAppendMachineTransition<Queued> {
        TransitionResult::ok([], go_live(data, live, self.bodies))
    }

    fn on_known_result(
        self,
        entry: StreamAppendResult,
    ) -> StreamAppendMachineTransition<RecordedResult> {
        TransitionResult::ok([], RecordedResult(entry))
    }
}

/// Gives a live append the current Workflow Task as its origin unless it already has one from a
/// marker.
fn go_live(data: &mut AppendData, live: LiveTask, bodies: Vec<Payload>) -> Queued {
    data.origin.get_or_insert(live.task);
    Queued { bodies }
}

impl Queued {
    fn start(
        self,
        data: &mut AppendData,
        run: WorkflowProducer,
    ) -> StreamAppendMachineTransition<Writing> {
        let origin = data
            .origin
            .expect("A dispatched append has a Workflow Task");
        let producer = producer(&run, origin);
        let request_id = request_id(&run.run_id, &producer, data.seq);
        let request = AppendRecordsRequest {
            stream_ref: Some(data.stream.clone()),
            producer: Some(producer),
            records: self
                .bodies
                .into_iter()
                .map(|body| AppendRecord { body: Some(body) })
                .collect(),
        };
        let call_id = Call::next_id();
        let call = Call {
            call_id,
            seq: data.seq,
            store: data.stream.store.clone(),
            op: Op::Append(request, request_id),
        };
        TransitionResult::ok([AppendCommand::Run(call)], Writing { call_id })
    }
}

impl Writing {
    fn resolve(
        self,
        data: &mut AppendData,
        answer: StoreAnswer,
    ) -> StreamAppendMachineTransition<StoreResultReady> {
        let entry = StreamAppendResult {
            seq: data.seq,
            stream_id: data.stream.id.clone(),
            store: data.stream.store.clone(),
            activation_index: 0,
            result: Some(answer.result),
            activation_sub_index: answer.sub_index,
        };
        TransitionResult::ok([], StoreResultReady(entry))
    }
}

impl StoreResultReady {
    fn deliver(mut self, index: u64) -> StreamAppendMachineTransition<ResultNotified> {
        self.0.activation_index = index;
        TransitionResult::commands([
            AppendCommand::Notify(append_job(&self.0), self.0.activation_sub_index),
            AppendCommand::RecordResult(self.0),
        ])
    }
}

impl RecordedResult {
    fn deliver(
        self,
        _: u64,
    ) -> StreamAppendMachineTransition<ResolvedFromMarkerLookAheadWaitingMarkerEvent> {
        TransitionResult::commands([AppendCommand::Notify(
            append_job(&self.0),
            self.0.activation_sub_index,
        )])
    }
}

impl StreamAppendMachine {
    /// Creates the machine for a new command of a run that can make Store calls. The append
    /// then waits in the queue of its Stream. Fails if the run has no Workflow Task, or if the
    /// Worker has no runtime for its Store.
    pub(crate) fn executing(
        seq: u32,
        stream: StreamRef,
        bodies: Vec<Payload>,
        task: Option<WorkflowTask>,
        runtimes: &StreamRuntimes,
    ) -> Result<Self, WFMachinesError> {
        let data = AppendData {
            seq,
            stream,
            origin: None,
        };
        let live = live_task(&data, task, runtimes)?;
        let mut machine = Self::from_parts(Executing { bodies, live }.into(), data);
        machine
            .on_event_mut(StreamAppendMachineEvents::Schedule)
            .expect("A new append can be scheduled");
        Ok(machine)
    }

    /// Creates the machine for a new command of a run that can't make Store calls, as during a
    /// replay. It waits until [`Self::peek`] gives it the result from History, or
    /// [`Self::encountered_non_replay_wft`] makes it live.
    pub(crate) fn replaying(seq: u32, stream: StreamRef, bodies: Vec<Payload>) -> Self {
        let data = AppendData {
            seq,
            stream,
            origin: None,
        };
        let mut machine = Self::from_parts(Replaying { bodies }.into(), data);
        machine
            .on_event_mut(StreamAppendMachineEvents::Schedule)
            .expect("A new append can be scheduled");
        machine
    }

    pub(crate) fn stream(&self) -> &StreamRef {
        &self.shared_state.stream
    }

    pub(crate) fn origin(&self) -> Option<WorkflowTask> {
        self.shared_state.origin
    }

    /// Sets the origin Workflow Task recorded by a marker, unless the append already has one.
    pub(crate) fn restore_origin(&mut self, task: WorkflowTask) {
        self.shared_state.origin.get_or_insert(task);
    }

    /// Makes a replayed append live once replay is over and History has no result for it. Returns
    /// true if the append is now queued on its Stream, and false if it wasn't waiting for a result
    /// from History. Fails if the run has no Workflow Task, or if the Worker has no runtime for its
    /// Store.
    pub(crate) fn encountered_non_replay_wft(
        &mut self,
        task: Option<WorkflowTask>,
        runtimes: &StreamRuntimes,
    ) -> Result<bool, WFMachinesError> {
        if !matches!(
            self.state(),
            StreamAppendMachineState::WaitingResolveFromMarkerLookAhead(_)
        ) {
            return Ok(false);
        }
        let live = live_task(&self.shared_state, task, runtimes)?;
        self.on_event_mut(StreamAppendMachineEvents::StartedNonReplayWFT(live))
            .expect("A replayed append with no result can go live");
        Ok(true)
    }

    /// Takes the append's result from History and returns the index of the activation that
    /// delivers it. Fails as nondeterministic if History records another Stream or Store for the
    /// append.
    pub(crate) fn peek(&mut self, entry: StreamAppendResult) -> Result<u64, WFMachinesError> {
        let stream = self.stream();
        let seq = entry.seq;
        // Changed Workflow code can't cause this. Only a cached run that another attempt or Worker
        // overtook has a live call for the append, so fail the Workflow Task and let the run
        // replay.
        if !matches!(
            self.state(),
            StreamAppendMachineState::WaitingResolveFromMarkerLookAhead(_)
        ) {
            return Err(WFMachinesError::Fatal(format!(
                "History has a result of Stream append {seq}, which isn't waiting for one"
            )));
        }
        if stream.id != entry.stream_id || stream.store != entry.store {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream append {seq} is for Stream `{}` in Store `{}`, and History has it for \
                 Stream `{}` in Store `{}`",
                stream.id, stream.store, entry.stream_id, entry.store
            )));
        }
        let index = entry.activation_index;
        self.on_event_mut(StreamAppendMachineEvents::HandleKnownResult(entry))
            .expect("An unmatched append takes its recorded result");
        Ok(index)
    }

    /// Starts the Store call of a `Queued` append. `None` in any other state.
    pub(crate) fn start(&mut self, run: &WorkflowProducer) -> Option<Call> {
        if !matches!(self.state(), StreamAppendMachineState::Queued(_)) {
            return None;
        }
        let mut effects = self
            .on_event_mut(StreamAppendMachineEvents::QueueHead(run.clone()))
            .expect("The head of the Stream queue can start");
        let Some(AppendCommand::Run(call)) = effects.pop() else {
            unreachable!("Starting an append produces a Store request");
        };
        Some(call)
    }

    pub(crate) fn call_id(&self) -> Option<u64> {
        match self.state() {
            StreamAppendMachineState::Writing(writing) => Some(writing.call_id),
            _ => None,
        }
    }

    /// Takes the Store's answer to `call_id`, with the result's position `sub_index` in its
    /// activation. Returns false if the append isn't running that call, which happens when the
    /// answer is for a run that was evicted and replaced.
    pub(crate) fn resolve(
        &mut self,
        call_id: u64,
        result: stream_append_result::Result,
        sub_index: u32,
    ) -> bool {
        if self.call_id() != Some(call_id) {
            return false;
        }
        let answer = StoreAnswer { result, sub_index };
        self.on_event_mut(StreamAppendMachineEvents::StoreResult(answer))
            .expect("A running append takes its Store result");
        true
    }

    /// Delivers the result in activation `index`. Returns the job, the result's position in the
    /// activation and, for a live result, its entry for the activation's marker.
    pub(crate) fn deliver(
        &mut self,
        index: u64,
    ) -> (ResolveStreamAppend, u32, Option<StreamAppendResult>) {
        let mut effects = self
            .on_event_mut(StreamAppendMachineEvents::Deliver(index))
            .expect("A ready append can deliver its result")
            .into_iter();
        let Some(AppendCommand::Notify(job, sub_index)) = effects.next() else {
            unreachable!("A delivered append produces one result");
        };
        let marker = effects.next().map(|effect| match effect {
            AppendCommand::RecordResult(entry) => entry,
            _ => unreachable!("Only the live result issues a marker entry"),
        });
        (job, sub_index, marker)
    }

    /// Whether an activation has delivered the result to Workflow code.
    pub(crate) fn is_delivered(&self) -> bool {
        matches!(
            self.state(),
            StreamAppendMachineState::ResultNotified(_)
                | StreamAppendMachineState::ResolvedFromMarkerLookAheadWaitingMarkerEvent(_)
                | StreamAppendMachineState::MarkerRecorded(_)
        )
    }

    /// Applies the marker event holding the append's result. Fails as nondeterministic if the
    /// append isn't waiting for that event, since Workflow code must have changed.
    pub(crate) fn marker_recorded(&mut self) -> Result<(), WFMachinesError> {
        self.on_event_mut(StreamAppendMachineEvents::MarkerRecorded)
            .map(|_| ())
            .map_err(|_| {
                WFMachinesError::Nondeterminism(format!(
                    "History has the marker event of Stream append {}, which isn't waiting for it",
                    self.shared_state.seq
                ))
            })
    }

    /// Whether a live append is still waiting for its result, which keeps the Workflow Task open
    /// as a running Local Activity does.
    pub(crate) fn holds_task(&self) -> bool {
        matches!(
            self.state(),
            StreamAppendMachineState::Queued(_) | StreamAppendMachineState::Writing(_)
        )
    }
}

/// A run only goes live in a Workflow Task, but if the task is missing anyway, the error fails one
/// Workflow Task instead of panicking the Worker.
fn live_task(
    data: &AppendData,
    task: Option<WorkflowTask>,
    runtimes: &StreamRuntimes,
) -> Result<LiveTask, WFMachinesError> {
    let task = task.ok_or_else(|| {
        WFMachinesError::Fatal(format!(
            "Stream append {} went live with no Workflow Task",
            data.seq
        ))
    })?;
    runtimes.check_store(&data.stream)?;
    Ok(LiveTask { task })
}

/// The Producer of an append by `run` that started in `task`.
pub(crate) fn producer(run: &WorkflowProducer, task: WorkflowTask) -> Producer {
    Producer {
        kind: Some(Kind::Workflow(WorkflowProducer {
            workflow_task_id: task.workflow_task_id,
            attempt: Some(task.attempt),
            ..run.clone()
        })),
    }
}

// Each try of an append, and a resend by another Worker, builds the same id, so the Store can tell
// a resend from a new write. See the module docs.
fn request_id(run_id: &str, producer: &Producer, seq: u32) -> String {
    let key: String = attempt_key(producer.kind.as_ref())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{run_id}/{key}/{seq}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::stream_store::MemoryStore;
    use std::sync::Arc;
    use temporalio_common::protos::coresdk::external_data::StreamAppendOffsets;
    use temporalio_streams::{StreamRuntime, proto::WorkflowTaskAttempt, record::StoreLimits};

    /// A live append with seq 1 to Stream `s` in Store `mem`.
    fn live_append() -> StreamAppendMachine {
        let runtime = StreamRuntime::new(Arc::new(MemoryStore::default()), StoreLimits::default());
        let runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))]).unwrap();
        let stream = StreamRef {
            id: "s".to_string(),
            store: "mem".to_string(),
        };
        let task = WorkflowTask {
            workflow_task_id: 0,
            attempt: WorkflowTaskAttempt::default(),
        };
        StreamAppendMachine::executing(1, stream, vec![], Some(task), &runtimes)
            .expect("The Worker has a runtime for the Store")
    }

    // A run is evicted while its Store call is running, and its replacement starts its own call
    // for the same append. The late answer to the first call carries the old call id, so it must
    // not match the new run's call.
    #[test]
    fn an_answer_to_another_call_resolves_nothing() {
        let mut append = live_append();
        let call = append.start(&WorkflowProducer::default()).unwrap();
        let appended = || stream_append_result::Result::Appended(StreamAppendOffsets::default());
        assert!(!append.resolve(call.call_id + 1, appended(), 0));
        assert_eq!(append.call_id(), Some(call.call_id));
        assert!(append.resolve(call.call_id, appended(), 0));
        assert_eq!(append.call_id(), None);
    }

    // Another attempt or Worker records an append's result, and a cached run sees that marker
    // while its own call for the append is live. Workflow code is the same in both, so this must
    // fail the task, not fail the Workflow as nondeterministic.
    #[test]
    fn a_recorded_result_for_a_live_append_fails_the_task() {
        let mut append = live_append();
        let entry = StreamAppendResult {
            seq: 1,
            stream_id: "s".to_string(),
            store: "mem".to_string(),
            ..Default::default()
        };
        let error = append.peek(entry).unwrap_err();
        assert!(matches!(error, WFMachinesError::Fatal(_)), "{error:?}");
    }
}
