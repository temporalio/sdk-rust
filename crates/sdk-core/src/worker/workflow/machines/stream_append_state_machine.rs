//! The state machine of one `AppendToStream` command.
//!
//! An append has no event of its own in History. Its Store call runs next to the Workflow Task,
//! as a Local Activity does, and a `core_stream_append` marker records the result. One marker
//! records every result that Workflow code got in one activation, so its command and its event go
//! to each machine in it.
//!
//! The run's `WorkflowStreamState` owns the machines and drives them. It decides which append of
//! a Stream runs next and which activation gets a result. A machine keeps the state of one append
//! and builds its Store request.
//!
//! Each machine starts in `WaitingForHistory`. A live append then takes these steps.
//!
//! 1. `Queued`: History has no result for it, so it waits behind the earlier appends of its
//!    Stream.
//! 2. `Writing`: it is the head of its queue, and the Store has its request.
//! 3. `StoreResultReady`: the Store answered, and the result waits for an activation.
//! 4. `ResultNotified`: an activation gave Workflow code the result, with a new marker entry.
//! 5. `WaitingMarkerEvent`: the completion of the task has the marker command.
//! 6. `MarkerRecorded`: History has the marker event.
//!
//! A replayed append takes these steps, with no Store call.
//!
//! 1. `RecordedResult`: lookahead found its result in a marker of History.
//! 2. `ResolvedFromMarkerLookAhead`: the recorded activation gave Workflow code the result.
//! 3. `MarkerRecorded`: replay reached the marker event.
//!
//! An append that is open when its task completes stays in `Queued` or `Writing` on that Worker.
//! On a new Worker it waits in `WaitingForHistory`. The marker of that completion gives it the
//! task as its origin, and it then takes the live steps as the same request.

use super::{OnEventWrapper, StateMachine, TransitionResult, WFMachinesError, fsm};
use crate::worker::workflow::streams::{
    StreamRuntimes, WorkflowTask,
    manager::{Call, Op},
    marker::append_job,
};
use std::sync::atomic::{AtomicU64, Ordering};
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

// A late result from an evicted run must not match the same seq in its replacement.
static CALL_IDS: AtomicU64 = AtomicU64::new(0);

fsm! {
    pub(crate) name StreamAppendMachine;
    command AppendCommand;
    error WFMachinesError;
    shared_state AppendData;

    // Live path: the Store call runs, and a marker records its result.
    WaitingForHistory --(NonReplayTask(LiveTask), shared enqueue) --> Queued;
    Queued --(QueueHead(WorkflowProducer), shared start) --> Writing;
    Writing --(StoreResult(stream_append_result::Result), shared resolve) --> StoreResultReady;
    StoreResultReady --(Deliver(u64), deliver) --> ResultNotified;
    ResultNotified --(CommandRecordMarker) --> WaitingMarkerEvent;
    WaitingMarkerEvent --(MarkerRecorded) --> MarkerRecorded;

    // Replay path: History has the result, so no Store call runs.
    WaitingForHistory --(PeekMarker(StreamAppendResult), peek) --> RecordedResult;
    RecordedResult --(Deliver(u64), deliver) --> ResolvedFromMarkerLookAhead;
    ResolvedFromMarkerLookAhead --(MarkerRecorded) --> MarkerRecorded;
}

/// What a machine keeps in every state.
#[derive(Clone)]
pub(crate) struct AppendData {
    seq: u32,
    /// The Stream of the command. A ref with no Store name gets one when the append goes live.
    stream: StreamRef,
    /// The Workflow Task whose Producer attempt writes the append. It's the task that issued the
    /// command, and a resend on a new Worker keeps it.
    origin: Option<WorkflowTask>,
}

/// What an append needs to go live: the run's task and the Store name of the runtime that serves
/// the append.
pub(crate) struct LiveTask {
    task: WorkflowTask,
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

/// Where the run puts a new append.
pub(crate) enum AppendPlacement {
    /// The task replays, and lookahead found no result yet.
    WaitForHistory,
    /// The append is live, and goes to the queue of its Stream.
    Enqueue,
    /// History has the result, for the activation with this index.
    ReadyAt(u64),
}

/// The command came while the task replays. Lookahead can still find its result.
#[derive(Clone)]
pub(crate) struct WaitingForHistory {
    bodies: Vec<Payload>,
}

/// A live append that waits behind the earlier appends of its Stream.
#[derive(Clone)]
pub(crate) struct Queued {
    bodies: Vec<Payload>,
}

/// The Store has the request of this call.
#[derive(Clone)]
pub(crate) struct Writing {
    call_id: u64,
}

/// The Store answered, and no activation took the result yet.
#[derive(Clone)]
pub(crate) struct StoreResultReady(StreamAppendResult);

/// History has the result, and its activation didn't come yet.
#[derive(Clone)]
pub(crate) struct RecordedResult(StreamAppendResult);

/// Workflow code has the live result, and the marker of the activation has its entry.
#[derive(Default, Clone)]
pub(crate) struct ResultNotified;

/// The completion of the task has the marker command.
#[derive(Default, Clone)]
pub(crate) struct WaitingMarkerEvent;

/// Workflow code has the recorded result, and replay didn't reach the marker event yet.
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
        let call_id = CALL_IDS.fetch_add(1, Ordering::Relaxed);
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
    /// Creates the machine of a new command, and returns it with its place in the run. `known` is
    /// the result of the command, if lookahead found it before the command came.
    pub(crate) fn schedule(
        seq: u32,
        stream: StreamRef,
        bodies: Vec<Payload>,
        replaying: bool,
        known: Option<StreamAppendResult>,
        task: Option<WorkflowTask>,
        runtimes: &StreamRuntimes,
    ) -> Result<(Self, AppendPlacement), WFMachinesError> {
        let mut machine = Self::from_parts(
            WaitingForHistory { bodies }.into(),
            AppendData {
                seq,
                stream,
                origin: None,
            },
        );
        let placement = if let Some(entry) = known {
            AppendPlacement::ReadyAt(machine.peek(entry)?)
        } else if replaying {
            AppendPlacement::WaitForHistory
        } else {
            machine.non_replay_task(task, runtimes)?;
            AppendPlacement::Enqueue
        };
        Ok((machine, placement))
    }

    pub(crate) fn stream(&self) -> &StreamRef {
        &self.shared_state.stream
    }

    pub(crate) fn origin(&self) -> Option<WorkflowTask> {
        self.shared_state.origin
    }

    /// Gives the append the task whose completion left it open, unless it has an origin.
    pub(crate) fn restore_origin(&mut self, task: WorkflowTask) {
        self.shared_state.origin.get_or_insert(task);
    }

    /// Puts an append with no result in History in the queue of its Stream, once the run is live.
    /// Returns false for an append in any other state. Fails if no runtime serves its Store.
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
        let store = if self.stream().store.is_empty() {
            runtimes.default_store().ok_or_else(|| WFMachinesError::Stream(format!(
                "A Stream call with no Store name needs a Stream runtime under the empty name or \
                 exactly one Stream runtime, and this Worker has {}",
                runtimes.count()
            )))?
        } else {
            &self.stream().store
        };
        if runtimes.get(store).is_none() {
            return Err(WFMachinesError::Stream(format!(
                "This Worker has no Stream runtime for the Store `{store}`"
            )));
        }
        let live = LiveTask {
            task,
            store: store.to_string(),
        };
        self.on_event_mut(StreamAppendMachineEvents::NonReplayTask(live))
            .expect("An unmatched append can enter its Stream queue");
        Ok(true)
    }

    /// Takes the result that lookahead found, and returns the index of its activation. Fails if
    /// the append has a result, or the result is for another Stream or Store.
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

    /// Starts the Store call of an append at the head of its queue, and returns the call. Returns
    /// `None` for an append in any other state.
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
    /// that call, as for a late answer to an evicted run.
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

    /// Returns true while a live append has no result, so it holds its Workflow Task open.
    pub(crate) fn holds_task(&self) -> bool {
        matches!(
            self.state(),
            StreamAppendMachineState::Queued(_) | StreamAppendMachineState::Writing(_)
        )
    }
}

/// Returns the Producer of the run `run` that writes as the attempt of `task`.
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
