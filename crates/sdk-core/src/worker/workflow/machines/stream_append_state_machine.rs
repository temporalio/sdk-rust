//! The state machine of one `AppendToStream` command.
//!
//! An append writes Records to a Stream in a Store. It works like a Local Activity. The command
//! has no event of its own in History. Core makes the Store call while the Workflow Task is open,
//! gives Workflow code the result in an activation, and records the result in a
//! `core_stream_append` marker. A replay takes the result from the marker and makes no Store call.
//!
//! One marker holds all the append results of one activation. So the marker command, and later
//! the marker event, go to every machine that has a result in that marker. A `StreamMarkerMachine`
//! owns the marker command and passes them on.
//!
//! The run's `WorkflowStreamState` owns the machines and sends them their events. It decides when
//! an append starts, because the appends to one Stream run one at a time, in command order. A
//! machine keeps the state of one append and builds its Store request.
//!
//! # States
//!
//! Each machine starts in `WaitingForHistory`. Workflow code can issue the command while the run
//! replays, and Core doesn't know yet if History has a result for it.
//!
//! An append with no result in History is live. It takes these steps.
//!
//! 1. `Queued`. It waits for the earlier appends to its Stream.
//! 2. `Writing`. The Store call runs.
//! 3. `StoreResultReady`. The Store answered, and the result waits for the next activation.
//! 4. `ResultNotified`. An activation gave Workflow code the result. The marker of that
//!    activation has the result too.
//! 5. `WaitingMarkerEvent`. Core sent the marker command with the completion of the Workflow
//!    Task.
//! 6. `MarkerRecorded`. History has the marker event, and the machine is done.
//!
//! An append with its result in a marker of History takes these steps, with no Store call.
//!
//! 1. `RecordedResult`. Core found the result when it looked ahead in History.
//! 2. `ResolvedFromMarkerLookAhead`. The activation that the marker records gave Workflow code the
//!    result.
//! 3. `MarkerRecorded`. The replay reached the marker event, and the machine is done.
//!
//! # An append that runs past the end of its Workflow Task
//!
//! A Workflow Task can complete while an append is `Queued` or `Writing`, for example at a
//! heartbeat. On the same Worker the append goes on, and gives its result in the next Workflow
//! Task. The completion records the task in a marker with no result, as the `pending_origin` of
//! the append.
//!
//! When another Worker replays the run, its machine for that append waits in `WaitingForHistory`.
//! The marker gives the machine the recorded task as its origin. Once the run is live, the machine
//! takes the live steps and sends the request with the same Producer attempt and the same request
//! id as before. The Store can then recognize a write that it already has.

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

    // The live steps. The Store call runs, and a marker records its result.
    WaitingForHistory --(NonReplayTask(LiveTask), shared enqueue) --> Queued;
    Queued --(QueueHead(WorkflowProducer), shared start) --> Writing;
    Writing --(StoreResult(stream_append_result::Result), shared resolve) --> StoreResultReady;
    StoreResultReady --(Deliver(u64), deliver) --> ResultNotified;
    ResultNotified --(CommandRecordMarker) --> WaitingMarkerEvent;
    WaitingMarkerEvent --(MarkerRecorded) --> MarkerRecorded;

    // The replay steps. History has the result, so no Store call runs.
    WaitingForHistory --(PeekMarker(StreamAppendResult), peek) --> RecordedResult;
    RecordedResult --(Deliver(u64), deliver) --> ResolvedFromMarkerLookAhead;
    ResolvedFromMarkerLookAhead --(MarkerRecorded) --> MarkerRecorded;
}

/// The data of an append that every state needs.
#[derive(Clone)]
pub(crate) struct AppendData {
    seq: u32,
    /// The Stream of the command. A command with no Store name gets one when the append goes live.
    stream: StreamRef,
    /// The Workflow Task in which the append started. The append writes as the Producer attempt of
    /// this task, also when another Worker sends it again.
    origin: Option<WorkflowTask>,
}

/// What an append needs to go live.
pub(crate) struct LiveTask {
    /// The current Workflow Task of the run.
    task: WorkflowTask,
    /// The name of the Store that serves the append.
    store: String,
}

/// What a transition asks the run to do.
pub(crate) enum AppendCommand {
    /// Start the Store call.
    Run(Call),
    /// Give Workflow code the result.
    Notify(ResolveStreamAppend),
    /// Add the live result to the marker of the activation.
    RecordResult(StreamAppendResult),
}

/// Core doesn't know yet if History has a result for the append.
#[derive(Clone)]
pub(crate) struct WaitingForHistory {
    bodies: Vec<Payload>,
}

/// A live append that waits for the earlier appends to its Stream.
#[derive(Clone)]
pub(crate) struct Queued {
    bodies: Vec<Payload>,
}

/// The Store call with this id runs.
#[derive(Clone)]
pub(crate) struct Writing {
    call_id: u64,
}

/// The Store answered, and the result waits for the next activation.
#[derive(Clone)]
pub(crate) struct StoreResultReady(StreamAppendResult);

/// History has the result, which waits for the activation that the marker records.
#[derive(Clone)]
pub(crate) struct RecordedResult(StreamAppendResult);

/// Workflow code has the live result, and the marker of that activation has it too.
#[derive(Default, Clone)]
pub(crate) struct ResultNotified;

/// Core sent the marker command with the completion of the Workflow Task.
#[derive(Default, Clone)]
pub(crate) struct WaitingMarkerEvent;

/// Workflow code has the recorded result, and the replay hasn't reached the marker event yet.
#[derive(Default, Clone)]
pub(crate) struct ResolvedFromMarkerLookAhead;

/// History has the marker event of the result, so the machine is done.
#[derive(Default, Clone)]
pub(crate) struct MarkerRecorded;

impl From<ResultNotified> for WaitingMarkerEvent {
    fn from(_: ResultNotified) -> Self {
        Self
    }
}

impl From<WaitingMarkerEvent> for MarkerRecorded {
    fn from(_: WaitingMarkerEvent) -> Self {
        Self
    }
}

impl From<ResolvedFromMarkerLookAhead> for MarkerRecorded {
    fn from(_: ResolvedFromMarkerLookAhead) -> Self {
        Self
    }
}

impl WaitingForHistory {
    fn enqueue(
        self,
        data: &mut AppendData,
        live: LiveTask,
    ) -> StreamAppendMachineTransition<Queued> {
        data.stream.store = live.store;
        data.origin.get_or_insert(live.task);
        TransitionResult::ok(
            [],
            Queued {
                bodies: self.bodies,
            },
        )
    }

    fn peek(self, entry: StreamAppendResult) -> StreamAppendMachineTransition<RecordedResult> {
        TransitionResult::ok([], RecordedResult(entry))
    }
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
            r#ref: Some(data.stream.clone()),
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
        result: stream_append_result::Result,
    ) -> StreamAppendMachineTransition<StoreResultReady> {
        let entry = StreamAppendResult {
            seq: data.seq,
            stream_id: data.stream.id.clone(),
            store: data.stream.store.clone(),
            activation_index: 0,
            result: Some(result),
        };
        TransitionResult::ok([], StoreResultReady(entry))
    }
}

impl StoreResultReady {
    fn deliver(mut self, index: u64) -> StreamAppendMachineTransition<ResultNotified> {
        self.0.activation_index = index;
        TransitionResult::commands([
            AppendCommand::Notify(append_job(&self.0)),
            AppendCommand::RecordResult(self.0),
        ])
    }
}

impl RecordedResult {
    fn deliver(self, _: u64) -> StreamAppendMachineTransition<ResolvedFromMarkerLookAhead> {
        TransitionResult::commands([AppendCommand::Notify(append_job(&self.0))])
    }
}

impl StreamAppendMachine {
    /// Creates the machine of a new command. It waits until [`Self::peek`] gives it the result
    /// from History, or [`Self::non_replay_task`] makes it live.
    pub(crate) fn new(seq: u32, stream: StreamRef, bodies: Vec<Payload>) -> Self {
        let data = AppendData {
            seq,
            stream,
            origin: None,
        };
        Self::from_parts(WaitingForHistory { bodies }.into(), data)
    }

    pub(crate) fn stream(&self) -> &StreamRef {
        &self.shared_state.stream
    }

    pub(crate) fn origin(&self) -> Option<WorkflowTask> {
        self.shared_state.origin
    }

    /// Sets the Workflow Task in which the append started, from the marker that recorded it. An
    /// append that has an origin keeps it.
    pub(crate) fn restore_origin(&mut self, task: WorkflowTask) {
        self.shared_state.origin.get_or_insert(task);
    }

    /// Makes the append live, because History has no result for it. Returns true if the append
    /// then waits in the queue of its Stream, and false if it was past `WaitingForHistory`. Fails
    /// if the Worker has no runtime for its Store.
    pub(crate) fn non_replay_task(
        &mut self,
        task: Option<WorkflowTask>,
        runtimes: &StreamRuntimes,
    ) -> Result<bool, WFMachinesError> {
        if !matches!(self.state(), StreamAppendMachineState::WaitingForHistory(_)) {
            return Ok(false);
        }
        // A run goes live only in a Workflow Task, so this fails one task and not the Worker.
        let task = task.ok_or_else(|| {
            let seq = self.shared_state.seq;
            WFMachinesError::Fatal(format!(
                "Stream append {seq} went live with no Workflow Task"
            ))
        })?;
        let store = runtimes.store_of(self.stream())?;
        let live = LiveTask { task, store };
        self.on_event_mut(StreamAppendMachineEvents::NonReplayTask(live))
            .expect("An unmatched append can enter its Stream queue");
        Ok(true)
    }

    /// Takes the result that History has for the append, and returns the index of the activation
    /// that gets it. Fails if the append has a result already, or if History has another Stream or
    /// Store for it.
    pub(crate) fn peek(&mut self, entry: StreamAppendResult) -> Result<u64, WFMachinesError> {
        let stream = self.stream();
        let seq = entry.seq;
        if !matches!(self.state(), StreamAppendMachineState::WaitingForHistory(_)) {
            return Err(WFMachinesError::Nondeterminism(format!(
                "History has a second result of Stream append {seq}"
            )));
        }
        if stream.id != entry.stream_id || (!stream.store.is_empty() && stream.store != entry.store)
        {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream append {seq} is for Stream `{}` in Store `{}`, and History has it for \
                 Stream `{}` in Store `{}`",
                stream.id, stream.store, entry.stream_id, entry.store
            )));
        }
        let index = entry.activation_index;
        self.on_event_mut(StreamAppendMachineEvents::PeekMarker(entry))
            .expect("An unmatched append takes its recorded result");
        Ok(index)
    }

    /// Starts the Store call of a `Queued` append and returns the call. Returns `None` for an
    /// append in any other state.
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

    /// Returns the id of the Store call, while it runs.
    pub(crate) fn call_id(&self) -> Option<u64> {
        match self.state() {
            StreamAppendMachineState::Writing(writing) => Some(writing.call_id),
            _ => None,
        }
    }

    /// Takes the Store's answer to the call `call_id`. Returns false if the append doesn't run
    /// that call. That happens when the answer is for a run that Core evicted and replaced.
    pub(crate) fn resolve(&mut self, call_id: u64, result: stream_append_result::Result) -> bool {
        if self.call_id() != Some(call_id) {
            return false;
        }
        self.on_event_mut(StreamAppendMachineEvents::StoreResult(result))
            .expect("A running append takes its Store result");
        true
    }

    /// Returns the job that gives Workflow code the result, in the activation with the index
    /// `index`. A live result also returns its entry for the marker of that activation.
    pub(crate) fn deliver(
        &mut self,
        index: u64,
    ) -> (ResolveStreamAppend, Option<StreamAppendResult>) {
        let mut effects = self
            .on_event_mut(StreamAppendMachineEvents::Deliver(index))
            .expect("A ready append can deliver its result")
            .into_iter();
        let Some(AppendCommand::Notify(job)) = effects.next() else {
            unreachable!("A delivered append produces one result");
        };
        let marker = effects.next().map(|effect| match effect {
            AppendCommand::RecordResult(entry) => entry,
            _ => unreachable!("Only the live result issues a marker entry"),
        });
        (job, marker)
    }

    /// Takes the marker command that has the live result of the append.
    pub(crate) fn command_record_marker(&mut self) -> Result<(), WFMachinesError> {
        self.on_event_mut(StreamAppendMachineEvents::CommandRecordMarker)
            .map(|_| ())
            .map_err(|_| {
                WFMachinesError::Nondeterminism(format!(
                    "Stream append {} did not issue a marker result",
                    self.shared_state.seq
                ))
            })
    }

    /// Takes the marker event that has the result of the append.
    pub(crate) fn marker_recorded(&mut self) {
        self.on_event_mut(StreamAppendMachineEvents::MarkerRecorded)
            .expect("Every append in the recorded marker was waiting for it");
    }

    /// Returns true while a live append has no result yet. Such an append keeps its Workflow Task
    /// open, as a running Local Activity does.
    pub(crate) fn holds_task(&self) -> bool {
        matches!(
            self.state(),
            StreamAppendMachineState::Queued(_) | StreamAppendMachineState::Writing(_)
        )
    }
}

/// Returns the Producer of an append of the run `run` that started in `task`.
pub(crate) fn producer(run: &WorkflowProducer, task: WorkflowTask) -> Producer {
    Producer {
        kind: Some(Kind::Workflow(WorkflowProducer {
            workflow_task_id: task.workflow_task_id,
            attempt: Some(task.attempt),
            ..run.clone()
        })),
    }
}

// A retry keeps the original attempt and seq so the Store can recognize the same write.
fn request_id(run_id: &str, producer: &Producer, seq: u32) -> String {
    let key: String = (attempt_key(producer.kind.as_ref()).iter())
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{run_id}/{key}/{seq}")
}
