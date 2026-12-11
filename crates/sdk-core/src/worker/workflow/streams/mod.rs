//! The Stream commands of Workflow code. Core pushes appends and flushes into one append queue
//! per Stream, and the Store, or Core's consumer, writes each queue in order. The answer of each
//! flush returns to the run as a local input.
//!
//! [`WorkflowStreamState`] turns `AppendToStream` and `FlushStream` commands into the items that
//! [`RunStreams`] pushes into the queues, in command order. It holds the state of each
//! `FlushStream`, takes the answers of the flushes, and decides which activation delivers each
//! `FlushStream` result. It does no I/O. `manager` runs the consumers of the queues, `marker`
//! encodes the History markers, and `runtimes` holds the Worker's Stream runtimes and settings.
//!
//! # Workflow Task
//!
//! Core pushes a flush after each append. Lang receives no job for that flush, and its answer
//! raises the mark of the Stream. Like a running Local Activity, an unanswered flush is
//! outstanding work, so a normal completion waits until the Store has answered every append.
//! [`StreamSettings`] says what happens at the Workflow Task heartbeat.
//!
//! # Marks
//!
//! Each Stream has a mark, and every append to the Stream with a `seq` up to the mark is settled.
//! An append is settled once the Store answered it, written or refused. A completion records the
//! mark of each Stream with an append above the mark that History has, in a `core_stream_flush`
//! marker with `seq` 0, with the refusals that no `FlushStream` result has delivered. The marks are
//! per Stream because the answer of one Stream's flush says nothing about the appends to another.
//!
//! # `FlushStream` results
//!
//! The answers of one queue arrive in queue order. A `FlushStream` covers the appends to its
//! Stream after the previous `FlushStream` of that Stream. It fails with the first refusal among
//! them, and otherwise returns the offset of the last Record that the run wrote to the Stream.
//! Replay restores the refusals and that offset from the markers. A refusal that no delivered
//! `FlushStream` result reports fails a normal completion.
//!
//! # Activation index
//!
//! Replay must deliver each result in the same activation as the original run, or a Workflow that
//! races two flushes could take a different branch. So each marker records the index of its
//! activation. The `activation_order` module defines how the index is counted, and how flush and
//! Local Activity results within one activation are ordered.
//!
//! # Replay
//!
//! Replay pushes nothing. Before the first activation of a Workflow Task, the run looks ahead in
//! History for the markers of that Workflow Task and passes them to
//! [`WorkflowStreamState::peeked`], which raises the marks. A replayed append up to the mark of
//! its Stream is dropped. Any other replayed command waits. Once replay is over, each waiting
//! command is pushed, in command order, and an append writes as the attempt of the Workflow Task
//! that issued it, with the request id of the first run. A `FlushStream` result can be in a later
//! Workflow Task than its command.

pub(super) mod manager;
pub(super) mod marker;
mod runtimes;

pub(crate) use manager::{StreamManager, StreamResolution};
pub(crate) use marker::{is_stream_marker, marker_details, peeked_marker};
pub use runtimes::{StreamRuntimes, StreamRuntimesError, StreamSettings};

use crate::{
    WorkerConfig,
    worker::workflow::{
        LocalResolution, LocalResolutionMsg, RunBasics, WFMachinesError, WorkflowTaskInfo,
        workflow_stream::{LocalInput, LocalInputs},
    },
};
use futures_util::future::{AbortRegistration, Abortable};
use manager::RunAppender;
use marker::flush_job;
use std::{
    collections::{BTreeMap, HashMap},
    mem,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Instant, SystemTime},
};
use temporalio_common::protos::{
    coresdk::{
        external_data::{
            StreamFailure, StreamFlushMarkerData, StreamFlushOffset, StreamRefusal,
            stream_flush_marker_data,
        },
        workflow_activation::workflow_activation_job,
        workflow_commands::{AppendToStream, FlushStream},
    },
    temporal::api::{
        common::v1::{Payload, Payloads},
        failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
        stream::v1::WorkflowTaskAttempt,
    },
};
use temporalio_streams::{
    StreamError,
    attempt::attempt_key,
    ids::validate_stream_id,
    proto::{
        AppendRecord, AppendRecordsRequest, Producer, StreamErrorReason, WorkflowProducer,
        producer::Kind, sdk::StreamRef,
    },
};
use tokio::{runtime::Handle, sync::mpsc::UnboundedSender};
use tracing::Span;

/// A Stream, by Store name and Stream id.
type StreamKey = (String, String);

/// The id of the next flush. A flush id is unique within the process, so a late answer to an
/// evicted run can't match a flush of the run that replaced it.
static FLUSH_IDS: AtomicU64 = AtomicU64::new(0);

/// A `FlushStream` result for an activation, with its position among the flush results and Local
/// Activity resolutions of that activation.
pub(in crate::worker::workflow) struct StreamJob {
    pub(in crate::worker::workflow) sub_index: u32,
    pub(in crate::worker::workflow) job: workflow_activation_job::Variant,
}

/// What the run pushes into the append queue of a Stream.
#[derive(Debug)]
// An item is pushed once, so its size costs one copy.
#[allow(clippy::large_enum_variant)]
pub(crate) enum StreamItem {
    /// An append, and the id of the flush that Core pushes after it.
    Append {
        stream: StreamRef,
        request: AppendRecordsRequest,
        request_id: String,
        flush_id: u64,
    },
    /// The flush of a `FlushStream`.
    Flush { stream: StreamRef, flush_id: u64 },
}

/// A command that waits for replay to end.
enum Held {
    Append {
        seq: u32,
        stream: StreamRef,
        bodies: Vec<Payload>,
        /// The Workflow Task that issued the append, which it writes as.
        task: WorkflowTask,
    },
    /// A `FlushStream`, which waits in `flushes`.
    Flush(u32),
}

/// A pushed flush whose answer hasn't arrived.
struct Unanswered {
    stream: StreamKey,
    /// The `seq` of the last append to the Stream pushed before the flush.
    covers: u32,
    /// The `seq` of a `FlushStream`, or none for the flush after an append.
    command: Option<u32>,
}

/// What the run knows about the appends to one Stream.
#[derive(Default)]
struct StreamProgress {
    /// The `seq` of the last append to the Stream that Workflow code issued.
    issued: u32,
    /// The `seq` of the last append to the Stream that the run pushed.
    pushed: u32,
    /// The `seq` of the last append that the answered flushes cover.
    answered: u32,
    /// The mark that History has, from the flush markers. It includes the markers that the run
    /// sent and the server hasn't recorded yet.
    recorded: u32,
    /// The `appended_through` of the last `FlushStream` of the Stream.
    flushed_through: u32,
    /// The refusals that no delivered `FlushStream` result covers, as (`seq` of the append,
    /// failure), in append order.
    refusals: Vec<(u32, StreamFailure)>,
    /// The offset of the last Record that the run wrote to the Stream.
    last_offset: Option<Vec<u8>>,
}

impl StreamProgress {
    /// Every append to the Stream with a `seq` up to this one is settled.
    fn mark(&self) -> u32 {
        self.answered.max(self.recorded)
    }
}

/// A `FlushStream` until Workflow code receives its result. It covers the appends to its Stream
/// with a `seq` above `after` and up to `appended_through`.
struct Flush {
    stream: StreamRef,
    /// The `appended_through` of the previous `FlushStream` of the Stream.
    after: u32,
    /// The `seq` of the last append to the Stream before the flush.
    appended_through: u32,
    state: FlushState,
}

enum FlushState {
    /// Replay waits for the result in History, or for replay to end.
    WaitsForHistory,
    /// Pushed into the queue of its Stream, with no answer yet.
    Queued,
    /// Answered, with the data of its marker, for the next activation.
    Answered(StreamFlushMarkerData),
    /// History has the result, for the activation that its marker records.
    Recorded(StreamFlushMarkerData),
}

impl Flush {
    fn covers(&self, seq: u32) -> bool {
        self.after < seq && seq <= self.appended_through
    }

    /// Takes the result of flush `seq` from History. Fails as nondeterministic if History records
    /// another Stream or Store for it, or another last append to its Stream before it.
    fn record(&mut self, seq: u32, data: StreamFlushMarkerData) -> Result<(), WFMachinesError> {
        // Changed Workflow code can't cause this. Only a cached run that another attempt or Worker
        // overtook has pushed the flush, so fail the Workflow Task and let the run replay.
        if !matches!(self.state, FlushState::WaitsForHistory) {
            return Err(WFMachinesError::Fatal(format!(
                "History has a result of Stream flush {seq}, which isn't waiting for one"
            )));
        }
        let stream = &self.stream;
        if stream.id != data.stream_id || stream.store != data.store {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream flush {seq} is for Stream `{}` in Store `{}`, and History has it for \
                 Stream `{}` in Store `{}`",
                stream.id, stream.store, data.stream_id, data.store
            )));
        }
        // Catches an append added or removed before the flush.
        if self.appended_through != data.appended_through {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream flush {seq} comes after append {} to Stream `{}`, and History has it \
                 after append {}",
                self.appended_through, stream.id, data.appended_through
            )));
        }
        self.state = FlushState::Recorded(data);
        Ok(())
    }
}

/// Whether the run still does Stream work.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Work {
    Running,
    /// A command ended the Workflow. The appends before it still get their flushes, and no
    /// result is delivered.
    Ended,
    /// The run stopped its Stream work. Nothing is pushed or delivered.
    Abandoned,
}

/// The Stream commands of one run. See the module docs.
pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// The run's Producer ids. Each append fills in the Workflow Task that issued it.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    task: TaskState,
    /// The Workflow Task whose activations the run is processing, read from History. It's the
    /// Workflow Task of an append that Workflow code issues during replay.
    history_task: Option<WorkflowTask>,
    work: Work,
    /// The `seq` of the last append command. A new append's `seq` must be greater.
    last_append: u32,
    /// The `seq` of the last `FlushStream` command. A new flush's `seq` must be greater.
    last_flush: u32,
    /// Commands that wait for replay to end, in command order.
    held: Vec<Held>,
    /// Maps `seq` to its `FlushStream`, until Workflow code receives its result.
    flushes: BTreeMap<u32, Flush>,
    streams: BTreeMap<StreamKey, StreamProgress>,
    /// Maps the id of each pushed flush to its Stream, until the answer arrives.
    unanswered: BTreeMap<u64, Unanswered>,
    /// Items to push, in command order, until the run takes them.
    items: Vec<StreamItem>,
    /// Maps `seq` to the result in History of a `FlushStream` that Workflow code hasn't issued yet.
    unmatched: HashMap<u32, StreamFlushMarkerData>,
    /// The marker data of the results that the last [`Self::take_jobs`] delivered.
    markers: Vec<StreamFlushMarkerData>,
}

impl WorkflowStreamState {
    /// Creates the state for a new run, which writes as the Workflow Producer with these ids.
    pub(crate) fn new(
        namespace: &str,
        workflow_id: &str,
        run_id: &str,
        runtimes: StreamRuntimes,
    ) -> Self {
        Self {
            producer: WorkflowProducer {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
                run_id: run_id.to_string(),
                ..Default::default()
            },
            runtimes,
            task: TaskState::NoTask,
            history_task: None,
            work: Work::Running,
            last_append: 0,
            last_flush: 0,
            held: vec![],
            flushes: BTreeMap::new(),
            streams: BTreeMap::new(),
            unanswered: BTreeMap::new(),
            items: vec![],
            unmatched: HashMap::new(),
            markers: vec![],
        }
    }

    pub(crate) fn set_task(&mut self, state: TaskState) {
        self.task = state;
    }

    /// Sets the Workflow Task whose activations come next, from its started event in History.
    pub(crate) fn history_task_started(&mut self, task: WorkflowTask) {
        self.history_task = Some(task);
    }

    /// Handles a new `AppendToStream` command. A `held` append can't be pushed yet. During replay
    /// it waits for a marker that settles it or for replay to end, and on a replay Worker it is
    /// never pushed.
    pub(crate) fn append(
        &mut self,
        command: AppendToStream,
        held: bool,
    ) -> Result<(), WFMachinesError> {
        if self.work != Work::Running {
            return Ok(());
        }
        let AppendToStream {
            seq,
            stream,
            bodies,
        } = command;
        // A repeated seq would give two appends one request id, and a Store would treat the
        // second as a resend of the first.
        if seq <= self.last_append {
            return Err(WFMachinesError::Fatal(format!(
                "Stream append has seq {seq}, and it must be greater than {}",
                self.last_append
            )));
        }
        self.last_append = seq;
        let stream = checked(stream, || format!("Stream append {seq}"))?;
        let progress = self.streams.entry(key(&stream)).or_default();
        progress.issued = seq;
        if seq <= progress.recorded {
            if held {
                return Ok(());
            }
            // Workflow code issued fewer appends to the Stream in the replayed Workflow Tasks
            // than History settles.
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream append {seq} to Stream `{}` is live, and History settles the appends to \
                 that Stream up to {}",
                stream.id, progress.recorded
            )));
        }
        if held {
            let task = self.history_task.ok_or_else(|| {
                WFMachinesError::Fatal(format!("Stream append {seq} came before any Workflow Task"))
            })?;
            self.held.push(Held::Append {
                seq,
                stream,
                bodies,
                task,
            });
            return Ok(());
        }
        let task = self.live_task(&stream, || format!("Stream append {seq}"))?;
        self.push_append(seq, stream, bodies, task);
        Ok(())
    }

    /// Handles a new `FlushStream` command. A `held` flush can't be pushed yet. During replay it
    /// waits for its result from History or for replay to end.
    pub(crate) fn flush(
        &mut self,
        command: FlushStream,
        held: bool,
    ) -> Result<(), WFMachinesError> {
        if self.work != Work::Running {
            return Ok(());
        }
        let FlushStream { seq, stream } = command;
        if seq <= self.last_flush {
            return Err(WFMachinesError::Fatal(format!(
                "Stream flush has seq {seq}, and it must be greater than {}",
                self.last_flush
            )));
        }
        self.last_flush = seq;
        let stream = checked(stream, || format!("Stream flush {seq}"))?;
        let progress = self.streams.entry(key(&stream)).or_default();
        let appended_through = progress.issued;
        let after = mem::replace(&mut progress.flushed_through, appended_through);
        let mut flush = Flush {
            stream,
            after,
            appended_through,
            state: FlushState::WaitsForHistory,
        };
        if let Some(data) = self.unmatched.remove(&seq) {
            // Lookahead found the result before Workflow code issued the command.
            flush.record(seq, data)?;
        } else if held {
            self.held.push(Held::Flush(seq));
        } else {
            self.live_task(&flush.stream, || format!("Stream flush {seq}"))?;
            self.push_flush(&flush.stream, seq);
            flush.state = FlushState::Queued;
        }
        self.flushes.insert(seq, flush);
        Ok(())
    }

    /// Takes the answer to a pushed flush. A `FlushStream` takes its result, at position
    /// `sub_index` among its activation's results. An answer to a flush that the run didn't push,
    /// as for a run that was evicted and replaced, does nothing.
    pub(crate) fn answered(
        &mut self,
        resolution: StreamResolution,
        sub_index: u32,
    ) -> Result<(), WFMachinesError> {
        let StreamResolution { flush_id, flushed } = resolution;
        let Some(Unanswered {
            stream,
            covers,
            command,
        }) = self.unanswered.remove(&flush_id)
        else {
            return Ok(());
        };
        let progress = self.streams.entry(stream).or_default();
        if let Some(refused) = &flushed.refusal {
            progress.refusals.push((covers, recorded(refused)));
        }
        progress.answered = covers;
        progress.last_offset = flushed.last_offset.or(progress.last_offset.take());
        // The flush of a dropped result leaves its refusals unreported.
        let Some((seq, flush)) =
            command.and_then(|seq| self.flushes.get_mut(&seq).map(|flush| (seq, flush)))
        else {
            return Ok(());
        };
        if !matches!(flush.state, FlushState::Queued) {
            return Err(WFMachinesError::Fatal(format!(
                "Stream flush {seq} received an answer that it doesn't wait for"
            )));
        }
        let refusal = progress
            .refusals
            .iter()
            .find(|(appended, _)| flush.covers(*appended));
        let result = match refusal {
            Some((_, failure)) => stream_flush_marker_data::Result::Failure(failure.clone()),
            None => stream_flush_marker_data::Result::Flushed(StreamFlushOffset {
                last_offset: progress.last_offset.clone().unwrap_or_default(),
            }),
        };
        flush.state = FlushState::Answered(StreamFlushMarkerData {
            seq,
            stream_id: flush.stream.id.clone(),
            store: flush.stream.store.clone(),
            activation_index: 0,
            activation_sub_index: sub_index,
            result: Some(result),
            appended_through: flush.appended_through,
            refusals: vec![],
        });
        Ok(())
    }

    /// The number of live results waiting for the next activation.
    pub(in crate::worker::workflow) fn waiting_results(&self) -> usize {
        let answered = self.flushes.values();
        answered
            .filter(|flush| matches!(flush.state, FlushState::Answered(_)))
            .count()
    }

    /// Whether the activation with index `activation` has a `FlushStream` result to deliver.
    pub(in crate::worker::workflow) fn has_jobs(&self, activation: u64) -> bool {
        // A run that stopped its deliveries delivers no result, not even one from History.
        self.work == Work::Running
            && self.flushes.values().any(|flush| match &flush.state {
                FlushState::Answered(_) => true,
                FlushState::Recorded(data) => data.activation_index <= activation,
                FlushState::WaitsForHistory | FlushState::Queued => false,
            })
    }

    /// Takes the `FlushStream` results for the activation with index `activation`, in `seq`
    /// order. The caller queues each one at its `sub_index`.
    pub(in crate::worker::workflow) fn take_jobs(&mut self, activation: u64) -> Vec<StreamJob> {
        // Other jobs can still cause activations after a command ends the Workflow.
        if self.work != Work::Running {
            return vec![];
        }
        let mut jobs = vec![];
        for (seq, flush) in mem::take(&mut self.flushes) {
            match flush.state {
                FlushState::Answered(mut data) => {
                    data.activation_index = activation;
                    jobs.push(self.deliver(data));
                }
                FlushState::Recorded(data) if data.activation_index <= activation => {
                    jobs.push(self.deliver(data));
                }
                state => {
                    self.flushes.insert(seq, Flush { state, ..flush });
                }
            }
        }
        jobs
    }

    /// Takes a marker found during History lookahead, raises the mark that History records for its
    /// Stream, and restores the last offset that it records. A marker with `seq` 0 also restores
    /// the refusals of the Stream. The result of a `FlushStream` goes to its flush, which can wait
    /// from an earlier Workflow Task, or waits for the command if Workflow code hasn't issued it
    /// yet.
    pub(crate) fn peeked(&mut self, data: StreamFlushMarkerData) -> Result<(), WFMachinesError> {
        let progress = self
            .streams
            .entry((data.store.clone(), data.stream_id.clone()))
            .or_default();
        progress.recorded = progress.recorded.max(data.appended_through);
        if let Some(stream_flush_marker_data::Result::Flushed(flushed)) = &data.result
            && !flushed.last_offset.is_empty()
        {
            progress.last_offset = Some(flushed.last_offset.clone());
        }
        let seq = data.seq;
        // No `FlushStream` waits for the marker of the flushes that Core made.
        if seq == 0 {
            let refusals = data.refusals.into_iter();
            progress.refusals = refusals
                .filter_map(|refusal| Some((refusal.seq, refusal.failure?)))
                .collect();
            return Ok(());
        }
        if let Some(flush) = self.flushes.get_mut(&seq) {
            flush.record(seq, data)?;
        } else if seq <= self.last_flush {
            return Err(WFMachinesError::Fatal(format!(
                "History has a result of Stream flush {seq}, which isn't waiting for one"
            )));
        } else if self.unmatched.insert(seq, data).is_some() {
            return Err(WFMachinesError::Fatal(format!(
                "History has two results of Stream flush {seq}"
            )));
        }
        Ok(())
    }

    /// Once replay is over, pushes each held command that History doesn't settle, in command
    /// order.
    pub(crate) fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
        for held in mem::take(&mut self.held) {
            match held {
                Held::Append {
                    seq,
                    stream,
                    bodies,
                    task,
                } => {
                    let recorded = self
                        .streams
                        .get(&key(&stream))
                        .map_or(0, |progress| progress.recorded);
                    if seq > recorded {
                        self.live_task(&stream, || format!("Stream append {seq}"))?;
                        self.push_append(seq, stream, bodies, task);
                    }
                }
                Held::Flush(seq) => {
                    let waiting = self.flushes.get_mut(&seq);
                    let Some(flush) =
                        waiting.filter(|flush| matches!(flush.state, FlushState::WaitsForHistory))
                    else {
                        continue;
                    };
                    flush.state = FlushState::Queued;
                    let stream = flush.stream.clone();
                    self.live_task(&stream, || format!("Stream flush {seq}"))?;
                    self.push_flush(&stream, seq);
                }
            }
        }
        Ok(())
    }

    /// Stops the deliveries when a command ends the Workflow. A `FlushStream` result that Workflow
    /// code hasn't received is dropped, so the refusals that it covers fail the completion.
    pub(crate) fn end_workflow(&mut self) {
        if self.work != Work::Running {
            return;
        }
        self.work = Work::Ended;
        self.flushes.clear();
        self.unmatched.clear();
        self.held.retain(|held| matches!(held, Held::Append { .. }));
    }

    /// Gives up on the run's Stream work, for a run that is broken or whose Workflow Task failed.
    /// Nothing more is pushed or delivered.
    pub(crate) fn abandon(&mut self) {
        self.work = Work::Abandoned;
        self.held.clear();
        self.flushes.clear();
        self.streams.clear();
        self.unanswered.clear();
        self.items.clear();
        self.unmatched.clear();
        self.markers.clear();
    }

    /// The number of flushes without an answer, which keep the Workflow Task open as running
    /// Local Activities do.
    pub(crate) fn outstanding(&self) -> usize {
        self.unanswered.len()
    }

    /// Whether a completion must force another Workflow Task for the run's Stream work. That holds
    /// while a flush is unanswered, Workflow code waits for a `FlushStream` result, or an append
    /// isn't settled.
    pub(crate) fn needs_next_task(&self) -> bool {
        self.work != Work::Abandoned
            && (!self.unanswered.is_empty()
                || !self.flushes.is_empty()
                || self
                    .streams
                    .values()
                    .any(|progress| progress.issued > progress.mark()))
    }

    /// Whether the command that ends the Workflow waits for the appends before it. No completion
    /// can be reported then, since it would send that command.
    pub(crate) fn last_command_waits(&self) -> bool {
        self.work == Work::Ended && !self.unanswered.is_empty()
    }

    /// The failure of the Workflow Task for a refusal that no delivered `FlushStream` result
    /// reports and no waiting `FlushStream` covers, if there is one. A normal completion fails
    /// with it.
    pub(crate) fn unreported_refusal(&self) -> Option<String> {
        let mut refusals = self.streams.iter().flat_map(|(stream, progress)| {
            let refusals = progress.refusals.iter();
            refusals.map(move |(appended, failure)| (stream, *appended, failure))
        });
        let ((store, id), _, failure) = refusals.find(|((store, id), appended, _)| {
            !self.flushes.values().any(|flush| {
                flush.stream.store == *store && flush.stream.id == *id && flush.covers(*appended)
            })
        })?;
        Some(format!(
            "StreamAppendRefused: The Store \"{store}\" refused an append to Stream \"{id}\", and \
             no FlushStream result reported it: {}: {}",
            failure.reason, failure.message
        ))
    }

    /// The index of the first activation with a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        let recorded = self
            .flushes
            .values()
            .filter_map(|flush| match &flush.state {
                FlushState::Recorded(data) => Some(data.activation_index),
                FlushState::WaitsForHistory | FlushState::Queued | FlushState::Answered(_) => None,
            });
        recorded.min()
    }

    /// Takes the marker data of the results that the last [`Self::take_jobs`] delivered.
    pub(crate) fn take_markers(&mut self) -> Vec<StreamFlushMarkerData> {
        mem::take(&mut self.markers)
    }

    /// Whether a completion records a `core_stream_flush` marker with `seq` 0, which it does when
    /// the run has an append above the mark that History records for its Stream. The completion
    /// that ends the Workflow records none, since no Workflow Task follows it.
    pub(crate) fn needs_completion_markers(&self) -> bool {
        self.work == Work::Running
            && self
                .streams
                .values()
                .any(|progress| progress.issued > progress.recorded)
    }

    /// Takes the `core_stream_flush` markers with `seq` 0 of a completion, one for each Stream
    /// with an append above its recorded mark. A marker is written also when the mark didn't
    /// change. With no event in History, a chunked replay merges the Workflow Task into the next.
    pub(crate) fn take_completion_markers(&mut self) -> Vec<StreamFlushMarkerData> {
        if self.work != Work::Running {
            return vec![];
        }
        let mut markers = vec![];
        for ((store, id), progress) in &mut self.streams {
            if progress.issued > progress.recorded {
                progress.recorded = progress.mark();
                let flushed = StreamFlushOffset {
                    last_offset: progress.last_offset.clone().unwrap_or_default(),
                };
                let refusals = progress.refusals.iter();
                let refusals = refusals.map(|(seq, failure)| StreamRefusal {
                    seq: *seq,
                    failure: Some(failure.clone()),
                });
                markers.push(StreamFlushMarkerData {
                    seq: 0,
                    stream_id: id.clone(),
                    store: store.clone(),
                    activation_index: 0,
                    activation_sub_index: 0,
                    result: Some(stream_flush_marker_data::Result::Flushed(flushed)),
                    appended_through: progress.recorded,
                    refusals: refusals.collect(),
                });
            }
        }
        markers
    }

    pub(crate) fn take_items(&mut self) -> Vec<StreamItem> {
        mem::take(&mut self.items)
    }

    fn push_append(
        &mut self,
        seq: u32,
        stream: StreamRef,
        bodies: Vec<Payload>,
        task: WorkflowTask,
    ) {
        let producer = Producer {
            kind: Some(Kind::Workflow(WorkflowProducer {
                workflow_task_id: task.workflow_task_id,
                attempt: Some(task.attempt),
                ..self.producer.clone()
            })),
        };
        let attempt: String = attempt_key(producer.kind.as_ref())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let request_id = format!("{}/{attempt}/{seq}", self.producer.run_id);
        let request = AppendRecordsRequest {
            stream_id: stream.id.clone(),
            producer: Some(producer),
            records: bodies
                .into_iter()
                .map(|body| AppendRecord { body: Some(body) })
                .collect(),
        };
        let flush_id = FLUSH_IDS.fetch_add(1, Ordering::Relaxed);
        let stream_key = key(&stream);
        self.streams.entry(stream_key.clone()).or_default().pushed = seq;
        let unanswered = Unanswered {
            stream: stream_key,
            covers: seq,
            command: None,
        };
        self.unanswered.insert(flush_id, unanswered);
        self.items.push(StreamItem::Append {
            stream,
            request,
            request_id,
            flush_id,
        });
    }

    fn push_flush(&mut self, stream: &StreamRef, seq: u32) {
        let flush_id = FLUSH_IDS.fetch_add(1, Ordering::Relaxed);
        let stream_key = key(stream);
        let progress = self.streams.entry(stream_key.clone()).or_default();
        let unanswered = Unanswered {
            stream: stream_key,
            covers: progress.pushed,
            command: Some(seq),
        };
        self.unanswered.insert(flush_id, unanswered);
        self.items.push(StreamItem::Flush {
            stream: stream.clone(),
            flush_id,
        });
    }

    /// Returns the Workflow Task that a live command writes as. Fails if the run has none, which
    /// is a bug that should fail a Workflow Task and not the Worker, or if the Worker has no
    /// runtime for the Store.
    fn live_task(
        &self,
        stream: &StreamRef,
        command: impl Fn() -> String,
    ) -> Result<WorkflowTask, WFMachinesError> {
        let task = self.task.task().ok_or_else(|| {
            WFMachinesError::Fatal(format!("{} went live with no Workflow Task", command()))
        })?;
        self.runtimes.check_store(stream)?;
        Ok(task)
    }

    fn deliver(&mut self, data: StreamFlushMarkerData) -> StreamJob {
        let progress = self
            .streams
            .entry((data.store.clone(), data.stream_id.clone()))
            .or_default();
        // A refusal up to the flush is reported, or it comes after a reported one in the window.
        progress
            .refusals
            .retain(|(appended, _)| *appended > data.appended_through);
        // A marker of a refusal holds no offset. The completion then records the mark in a marker
        // with `seq` 0, which has the offset for a `FlushStream` of a later Worker.
        if matches!(
            data.result,
            Some(stream_flush_marker_data::Result::Flushed(_))
        ) {
            progress.recorded = progress.recorded.max(data.appended_through);
        }
        let job = flush_job(&data);
        let sub_index = data.activation_sub_index;
        self.markers.push(data);
        StreamJob {
            sub_index,
            job: job.into(),
        }
    }
}

/// Returns the Stream of a command, which needs one with a valid id.
fn checked(
    stream: Option<StreamRef>,
    command: impl Fn() -> String,
) -> Result<StreamRef, WFMachinesError> {
    let stream =
        stream.ok_or_else(|| WFMachinesError::Fatal(format!("{} has no Stream", command())))?;
    validate_stream_id(&stream.id).map_err(|error| {
        WFMachinesError::Fatal(format!("{} is invalid: {}", command(), error.message))
    })?;
    Ok(stream)
}

fn key(stream: &StreamRef) -> StreamKey {
    (stream.store.clone(), stream.id.clone())
}

/// A Workflow Task attempt, as identified in the Producer of an append.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct WorkflowTask {
    /// The started event id of the last completed Workflow Task. All attempts of a task share it,
    /// so they write as one Producer.
    pub(super) workflow_task_id: i64,
    pub(super) attempt: WorkflowTaskAttempt,
}

/// The open Workflow Task of the run, if any. A live append writes as its attempt.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) enum TaskState {
    /// Nothing can be pushed.
    #[default]
    NoTask,
    Open(WorkflowTask),
}

impl TaskState {
    fn task(&self) -> Option<WorkflowTask> {
        match self {
            TaskState::Open(task) => Some(*task),
            TaskState::NoTask => None,
        }
    }
}

/// A Worker's [`StreamManager`], plus the local input channel that it and the heartbeat timer send
/// to.
pub(super) struct Streams {
    manager: StreamManager,
    local_tx: UnboundedSender<LocalInput>,
}

impl Streams {
    /// Must be called on the Worker's tokio runtime, which then runs the consumers of the queues.
    pub(super) fn new(config: &WorkerConfig, local_tx: UnboundedSender<LocalInput>) -> Self {
        let results = local_tx.clone();
        let sink = move |run_id, resolution| {
            let input = LocalInputs::LocalResolution(LocalResolutionMsg {
                run_id,
                res: LocalResolution::Stream(resolution),
            });
            let span = Span::current();
            let _ = results.send(LocalInput { input, span });
        };
        Self {
            manager: StreamManager::new(config.stream_runtimes.clone(), Handle::current(), sink),
            local_tx,
        }
    }
}

/// A Worker's Stream manager, scoped to one run, and the run's append queues.
pub(super) struct RunStreams {
    streams: Arc<Streams>,
    run_id: String,
    /// The run's queues, by Store name and Stream id. A queue stays open until a completion is
    /// reported with every flush answered. So an append can be written after its Workflow Task
    /// completed at the heartbeat.
    appenders: HashMap<(String, String), RunAppender>,
}

impl RunStreams {
    pub(super) fn new(streams: Arc<Streams>, basics: &RunBasics) -> Self {
        Self {
            streams,
            run_id: basics.run_id.clone(),
            appenders: HashMap::new(),
        }
    }

    /// Pushes `items` into their queues, in order, and opens a queue at the first item of its
    /// Stream.
    pub(super) fn push(&mut self, items: Vec<StreamItem>) {
        for item in items {
            match item {
                StreamItem::Append {
                    stream,
                    request,
                    request_id,
                    flush_id,
                } => {
                    let appender = self.appender(&stream);
                    let refused = appender.append(request, request_id).err();
                    appender.flush(flush_id, refused);
                }
                StreamItem::Flush { stream, flush_id } => {
                    self.appender(&stream).flush(flush_id, None);
                }
            }
        }
    }

    /// Ends the run's queues and stops their consumers. Items still queued are never written. The
    /// run's machines keep their state.
    pub(super) fn close(&mut self) {
        self.appenders.clear();
    }

    /// The failure of the Workflow Task at its heartbeat, if a queue of the run reports an outage
    /// or its consumer ended, so its flushes never receive an answer.
    pub(super) fn outage(&self) -> Option<String> {
        self.appenders.iter().find_map(|((store, id), appender)| {
            if let Some(outage) = appender.outage() {
                Some(format!(
                    "StreamStoreUnavailable: append of Stream \"{id}\" on Store \"{store}\": \
                     {outage}"
                ))
            } else {
                appender.ended().then(|| {
                    format!(
                        "StreamStoreUnavailable: The consumer of Stream \"{id}\" on Store \
                         \"{store}\" ended with no answer"
                    )
                })
            }
        })
    }

    fn appender(&mut self, stream: &StreamRef) -> &RunAppender {
        let key = (stream.store.clone(), stream.id.clone());
        let manager = &self.streams.manager;
        let run_id = &self.run_id;
        self.appenders
            .entry(key)
            .or_insert_with(|| manager.open(run_id, stream))
    }

    /// Sends the run a heartbeat timeout at `deadline`. Used for the timer when the Worker has no
    /// Local Activity manager. Must be called on the thread that drives the runs.
    pub(super) fn heartbeat_at(&self, deadline: Instant, abort: AbortRegistration) {
        let run_id = self.run_id.clone();
        let local_tx = self.streams.local_tx.clone();
        let span = Span::current();
        let timer = async move {
            tokio::time::sleep_until(deadline.into()).await;
            let input = LocalInputs::HeartbeatTimeout(run_id);
            let _ = local_tx.send(LocalInput { input, span });
        };
        // The timer runs on the runs' thread, so a run that aborts it can't race its send.
        tokio::spawn(Abortable::new(timer, abort));
    }
}

impl WorkflowTask {
    /// The task attempt whose started event is `started_event_id`, at `started_time`, after the
    /// last completed task started at `previous_started_event_id`. The server writes these events
    /// with the values it gives in the poll of that attempt, so this equals the task built from
    /// the poll.
    pub(crate) fn from_history(
        previous_started_event_id: i64,
        started_event_id: i64,
        attempt: i32,
        started_time: SystemTime,
    ) -> Self {
        Self {
            workflow_task_id: previous_started_event_id,
            attempt: WorkflowTaskAttempt {
                started_event_id,
                attempt,
                started_time: Some(started_time.into()),
            },
        }
    }
}

impl From<&WorkflowTaskInfo> for WorkflowTask {
    fn from(info: &WorkflowTaskInfo) -> Self {
        Self {
            // An attempt that fails or times out doesn't change the last completed Workflow Task.
            workflow_task_id: info.previous_started_event_id,
            attempt: WorkflowTaskAttempt {
                started_event_id: info.started_event_id,
                attempt: i32::try_from(info.attempt).unwrap_or(i32::MAX),
                started_time: info.started_time.map(Into::into),
            },
        }
    }
}

/// Maximum failure message length in bytes, as delivered to Workflow code and recorded in a
/// marker. A Store can return error text of any size, and History keeps the message in the marker.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Whether `error` is a Store outage, which a retry may get past.
fn is_outage<R: Copy + Into<StreamErrorReason>>(error: &StreamError<R>) -> bool {
    error.reason.into() == StreamErrorReason::StoreUnavailable
}

/// Converts `error` to the reason and message that a marker records.
fn recorded<R: Copy + Into<StreamErrorReason>>(error: &StreamError<R>) -> StreamFailure {
    StreamFailure {
        reason: error.reason.into().as_str_name().to_string(),
        message: cut(error.message.clone()),
    }
}

/// Builds the failure Workflow code receives for `recorded`. Its type is the reason's token, and
/// its details hold the encoded `StreamErrorDetails`. It's built only from what the marker holds,
/// so replay gives the same failure as the original run.
fn failure_of(recorded: &StreamFailure) -> Failure {
    let reason = StreamErrorReason::from_str_name(&recorded.reason)
        .expect("The decode of a marker checks the reason of each failure");
    let error = StreamError {
        reason,
        message: recorded.message.clone(),
    };
    Failure {
        message: recorded.message.clone(),
        failure_info: Some(FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: error.token(),
                non_retryable: !is_outage(&error),
                details: Some(Payloads {
                    payloads: vec![Payload {
                        metadata: HashMap::from([
                            ("encoding".to_string(), b"binary/protobuf".to_vec()),
                            (
                                "messageType".to_string(),
                                b"temporal.api.stream.v1.StreamErrorDetails".to_vec(),
                            ),
                        ]),
                        data: error.details(),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

/// Truncates `text` on a character boundary to at most [`MAX_FAILURE_MESSAGE_BYTES`], ending in
/// `...`.
fn cut(text: String) -> String {
    if text.len() <= MAX_FAILURE_MESSAGE_BYTES {
        return text;
    }
    let mut end = MAX_FAILURE_MESSAGE_BYTES - "...".len();
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use temporalio_streams::proto::StreamErrorDetails;

    /// A failure message of at least `bytes` bytes, mixing 1- to 4-byte characters so a cut can
    /// fall inside one.
    fn message(rng: &mut StdRng, bytes: usize) -> String {
        let chars = ['x', 'é', '€', '𝄞'];
        let mut message: String = (0..rng.random_range(0..8))
            .map(|_| chars[rng.random_range(0..4)])
            .collect();
        let fill = chars[rng.random_range(0..4)];
        let count = bytes
            .saturating_sub(message.len())
            .div_ceil(fill.len_utf8());
        message.push_str(&fill.to_string().repeat(count));
        message
    }

    // The failure is built only from what a marker records, so replay gives the same failure as
    // the original run. Long messages are cut on a character boundary so they stay valid UTF-8.
    #[test]
    fn a_failure_reads_back_as_the_failure_of_its_flush() {
        let reasons: Vec<StreamErrorReason> = (0..)
            .map_while(|number| StreamErrorReason::try_from(number).ok())
            .collect();
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let reason = reasons[rng.random_range(0..reasons.len())];
            // Most messages are near the cut, and the others far below or above it.
            let bytes = match rng.random_range(0..10) {
                0..=5 => rng.random_range(4070..4100),
                6..=7 => rng.random_range(0..50),
                _ => rng.random_range(0..10_000),
            };
            let text = message(&mut rng, bytes);
            let error = StreamError {
                reason,
                message: text.clone(),
            };
            let read_back = failure_of(&recorded(&error));
            let kept = &read_back.message;
            if text.len() <= 4096 {
                assert_eq!(*kept, text, "seed {seed}");
            } else {
                let start = kept.strip_suffix("...");
                let start = start.unwrap_or_else(|| panic!("seed {seed}: no `...`"));
                assert!(text.starts_with(start) && kept.len() <= 4096, "seed {seed}");
                let next = text[start.len()..].chars().next().unwrap();
                assert!(kept.len() + next.len_utf8() > 4096, "seed {seed}");
            }
            // The type is the reason's token, the details hold the reason, and only an outage
            // leaves `non_retryable` unset.
            let details = StreamErrorDetails {
                reason: reason as i32,
            };
            let payload = Payload {
                metadata: HashMap::from([
                    ("encoding".to_string(), b"binary/protobuf".to_vec()),
                    (
                        "messageType".to_string(),
                        b"temporal.api.stream.v1.StreamErrorDetails".to_vec(),
                    ),
                ]),
                data: details.encode_to_vec(),
                ..Default::default()
            };
            let name = reason.as_str_name().strip_prefix("STREAM_ERROR_REASON_");
            let info = ApplicationFailureInfo {
                r#type: format!("stream_{}", name.unwrap().to_ascii_lowercase()),
                non_retryable: reason != StreamErrorReason::StoreUnavailable,
                details: Some(Payloads {
                    payloads: vec![payload],
                }),
                ..Default::default()
            };
            let expected = Failure {
                message: kept.clone(),
                failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
                ..Default::default()
            };
            assert_eq!(read_back, expected, "seed {seed}: {reason:?}");
        }
    }
}
