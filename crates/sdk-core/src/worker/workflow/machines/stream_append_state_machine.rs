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

    WaitingForHistory --(NonReplayTask(LiveTask), shared enqueue) --> Queued;
    WaitingForHistory --(PeekMarker(StreamAppendResult), shared peek) --> RecordedResult;
    Queued --(QueueHead(WorkflowProducer), shared start) --> Writing;
    Writing --(StoreResult(stream_append_result::Result), shared resolve) --> StoreResultReady;
    StoreResultReady --(Deliver(u64), deliver) --> ResultNotified;
    ResultNotified --(CommandRecordMarker) --> WaitingMarkerEvent;
    WaitingMarkerEvent --(MarkerRecorded) --> MarkerRecorded;
    RecordedResult --(Deliver(u64), deliver) --> ResolvedFromMarkerLookAhead;
    ResolvedFromMarkerLookAhead --(MarkerRecorded) --> MarkerRecorded;

    WaitingForHistory --(Stop, discard) --> Stopped;
    Queued --(Stop, discard) --> Stopped;
    Writing --(Stop, cancel) --> Stopped;
    StoreResultReady --(Stop, discard) --> Stopped;
    RecordedResult --(Stop, discard) --> Stopped;
}

#[derive(Clone)]
pub(crate) struct AppendData {
    seq: u32,
    stream: StreamRef,
    origin: Option<WorkflowTask>,
}

pub(crate) struct LiveTask {
    task: Option<WorkflowTask>,
    store: String,
}

pub(crate) enum AppendCommand {
    Run(Call),
    Cancel(u64),
    Notify(ResolveStreamAppend),
    RecordResult(StreamAppendResult),
}

pub(crate) enum AppendPlacement {
    WaitForHistory,
    Enqueue,
    ReadyAt(u64),
}

#[derive(Clone)]
pub(crate) struct WaitingForHistory {
    bodies: Vec<Payload>,
}

#[derive(Clone)]
pub(crate) struct Queued {
    bodies: Vec<Payload>,
}

#[derive(Clone)]
pub(crate) struct Writing {
    call_id: u64,
}

#[derive(Clone)]
pub(crate) struct StoreResultReady(StreamAppendResult);

#[derive(Clone)]
pub(crate) struct RecordedResult(StreamAppendResult);

#[derive(Default, Clone)]
pub(crate) struct ResultNotified;

#[derive(Default, Clone)]
pub(crate) struct WaitingMarkerEvent;

#[derive(Default, Clone)]
pub(crate) struct ResolvedFromMarkerLookAhead;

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

#[derive(Default, Clone)]
pub(crate) struct Stopped;

trait Discard {
    fn discard(self) -> StreamAppendMachineTransition<Stopped>
    where
        Self: Sized,
    {
        TransitionResult::default()
    }
}

impl Discard for WaitingForHistory {}
impl Discard for Queued {}
impl Discard for StoreResultReady {}
impl Discard for RecordedResult {}

impl WaitingForHistory {
    fn enqueue(
        self,
        data: &mut AppendData,
        live: LiveTask,
    ) -> StreamAppendMachineTransition<Queued> {
        data.stream.store = live.store;
        data.origin = data.origin.or(live.task);
        TransitionResult::ok(
            [],
            Queued {
                bodies: self.bodies,
            },
        )
    }

    fn peek(
        self,
        data: &mut AppendData,
        entry: StreamAppendResult,
    ) -> StreamAppendMachineTransition<RecordedResult> {
        if data.stream.store.is_empty() {
            data.stream.store.clone_from(&entry.store);
        }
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
    fn cancel(self) -> StreamAppendMachineTransition<Stopped> {
        TransitionResult::commands([AppendCommand::Cancel(self.call_id)])
    }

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

    pub(crate) fn restore_origin(&mut self, task: WorkflowTask) {
        self.shared_state.origin.get_or_insert(task);
    }

    pub(crate) fn non_replay_task(
        &mut self,
        task: Option<WorkflowTask>,
        runtimes: &StreamRuntimes,
    ) -> Result<bool, WFMachinesError> {
        if !matches!(self.state(), StreamAppendMachineState::WaitingForHistory(_)) {
            return Ok(false);
        }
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

    pub(crate) fn start(&mut self, run: &WorkflowProducer) -> Option<Call> {
        if self.origin().is_none() || !matches!(self.state(), StreamAppendMachineState::Queued(_)) {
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

    pub(crate) fn stop(mut self) -> Option<u64> {
        let mut effects = self
            .on_event_mut(StreamAppendMachineEvents::Stop)
            .expect("An open append can stop");
        match effects.pop() {
            Some(AppendCommand::Cancel(call_id)) => Some(call_id),
            None => None,
            _ => unreachable!("Stopping an append can only cancel its write"),
        }
    }

    pub(crate) fn call_id(&self) -> Option<u64> {
        match self.state() {
            StreamAppendMachineState::Writing(writing) => Some(writing.call_id),
            _ => None,
        }
    }

    pub(crate) fn resolve(&mut self, call_id: u64, result: stream_append_result::Result) -> bool {
        if self.call_id() != Some(call_id) {
            return false;
        }
        self.on_event_mut(StreamAppendMachineEvents::StoreResult(result))
            .expect("A running append takes its Store result");
        true
    }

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

    pub(crate) fn waiting_for_marker(&self) -> bool {
        matches!(
            self.state(),
            StreamAppendMachineState::WaitingMarkerEvent(_)
                | StreamAppendMachineState::ResolvedFromMarkerLookAhead(_)
        )
    }

    pub(crate) fn marker_recorded(&mut self) {
        self.on_event_mut(StreamAppendMachineEvents::MarkerRecorded)
            .expect("Every append in the recorded marker was waiting for it");
    }

    pub(crate) fn holds_task(&self) -> bool {
        matches!(
            self.state(),
            StreamAppendMachineState::Queued(_) | StreamAppendMachineState::Writing(_)
        )
    }
}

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
