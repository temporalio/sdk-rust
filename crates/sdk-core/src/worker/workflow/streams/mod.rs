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
//! outstanding work, so a normal completion waits until the Store has answered every append, and
//! the Workflow Task completes at its heartbeat with a forced new one. The command that ends the
//! Workflow waits for the appends before it only until the heartbeat, and the Workflow then ends
//! without the ones that have no answer. [`StreamSettings`] says how long an append is resent
//! through an outage, and when Core refuses it.
//!
//! # Marks
//!
//! Each Stream has a mark, and every append to the Stream with a `seq` up to the mark is settled.
//! An append is settled once the Store answered it, written or refused. A completion records the
//! mark of each Stream with an append above the mark that History has, in a `core_stream_flush`
//! marker with `seq` 0, with the refusals that the next `FlushStream` results report. The marks are
//! per Stream because the answer of one Stream's flush says nothing about the appends to another.
//!
//! # `FlushStream` results
//!
//! The answers of one queue arrive in queue order. A `FlushStream` covers the appends to its
//! Stream after the previous `FlushStream` of that Stream. It fails with the first refusal among
//! them, so the run keeps only that one. Otherwise it returns the last offset that the Store
//! returned for an append of the run to the Stream. Replay restores the refusals and that offset
//! from the markers. A refusal fails no Workflow Task. Workflow code learns of it only from a
//! `FlushStream`, and Core logs one that no waiting `FlushStream` covers or that the end of the
//! Workflow leaves unreported.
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
pub(crate) use marker::{flush_job, marker_details, peeked_marker};
pub use runtimes::{StreamRuntimes, StreamRuntimesError, StreamSettings};

use crate::worker::workflow::{
    RunBasics, WFMachinesError,
    workflow_stream::{LocalInput, LocalInputs},
};
use futures_util::future::{AbortRegistration, Abortable};
use manager::RunAppender;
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
use tracing::{Span, warn};

/// A Stream, by Store name and Stream id.
type StreamKey = (String, String);

/// The id of the next flush. A flush id is unique within the process, so a late answer to an
/// evicted run can't match a flush of the run that replaced it.
static FLUSH_IDS: AtomicU64 = AtomicU64::new(0);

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
    /// The first refusal among the appends of each `FlushStream` with no delivered result, and
    /// among the appends after the last `FlushStream`, as (`seq` of the append, failure), in
    /// append order.
    refusals: Vec<(u32, StreamFailure)>,
    /// The last offset that the Store returned for an append of the run to the Stream.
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
    fn is_for(&self, (store, id): &StreamKey) -> bool {
        self.stream.store == *store && self.stream.id == *id
    }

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
    /// A command ended the Workflow. The appends before it get their flushes until the heartbeat
    /// of the Workflow Task, and no result is delivered.
    Ended,
    /// The run stopped its Stream work. Nothing is pushed or delivered.
    Abandoned,
}

/// The Stream commands of one run. See the module docs.
pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// The run's Producer ids. Each append fills in the Workflow Task that issued it.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    /// The Workflow Task whose activations the run is processing, read from its started event in
    /// History before its first activation. An append writes as this Workflow Task.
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
    /// The `FlushStream` results that the end of the Workflow dropped. After the end, the run still
    /// keeps only the first refusal among the appends of each one.
    dropped: Vec<Flush>,
    streams: BTreeMap<StreamKey, StreamProgress>,
    /// Maps the id of each pushed flush to its Stream, until the answer arrives.
    unanswered: BTreeMap<u64, Unanswered>,
    /// Items to push, in command order, until the run takes them.
    items: Vec<StreamItem>,
    /// Maps `seq` to the result in History of a `FlushStream` that Workflow code hasn't issued yet.
    unmatched: HashMap<u32, StreamFlushMarkerData>,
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
            history_task: None,
            work: Work::Running,
            last_append: 0,
            last_flush: 0,
            held: vec![],
            flushes: BTreeMap::new(),
            dropped: vec![],
            streams: BTreeMap::new(),
            unanswered: BTreeMap::new(),
            items: vec![],
            unmatched: HashMap::new(),
        }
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
        let progress = self.streams.entry(stream.clone()).or_default();
        if let Some(refused) = &flushed.refusal {
            // A `FlushStream` reports only the first refusal among its appends, and a marker
            // with `seq` 0 would grow with each one that the run keeps.
            let reported = progress.refusals.last().is_some_and(|(kept, _)| {
                let flushes = self.flushes.values().chain(&self.dropped);
                let mut flushes = flushes.filter(|flush| flush.is_for(&stream));
                flushes.all(|flush| flush.covers(*kept) == flush.covers(covers))
            });
            if !reported {
                let failure = recorded(refused);
                // No Workflow Task fails for a refusal, and only a `FlushStream` reports it to
                // Workflow code.
                let mut flushes = self.flushes.values();
                if !flushes.any(|flush| flush.is_for(&stream) && flush.covers(covers)) {
                    let (store, id) = &stream;
                    warn!(
                        run_id = %self.producer.run_id,
                        store = %store,
                        stream_id = %id,
                        seq = covers,
                        reason = %failure.reason,
                        failure = %failure.message,
                        "The Store refused a Stream append that no FlushStream waits for. Its \
                         Records may be missing from the Stream, and the next FlushStream of the \
                         Stream reports the refusal."
                    );
                }
                progress.refusals.push((covers, failure));
            }
        }
        progress.answered = covers;
        progress.last_offset = flushed.last_offset.or(progress.last_offset.take());
        // The flush of a dropped result leaves its refusals unreported.
        let Some((seq, flush)) =
            command.and_then(|seq| self.flushes.get_mut(&seq).map(|flush| (seq, flush)))
        else {
            return Ok(());
        };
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
    /// order, as the data of their markers. The caller queues the job of each one at its
    /// `activation_sub_index`.
    pub(in crate::worker::workflow) fn take_results(
        &mut self,
        activation: u64,
    ) -> Vec<StreamFlushMarkerData> {
        // Other jobs can still cause activations after a command ends the Workflow.
        if self.work != Work::Running {
            return vec![];
        }
        let mut results = vec![];
        for (seq, flush) in mem::take(&mut self.flushes) {
            let data = match flush.state {
                FlushState::Answered(data) => StreamFlushMarkerData {
                    activation_index: activation,
                    ..data
                },
                FlushState::Recorded(data) if data.activation_index <= activation => data,
                state => {
                    self.flushes.insert(seq, Flush { state, ..flush });
                    continue;
                }
            };
            let progress = self.streams.entry(key(&flush.stream)).or_default();
            // A refusal up to the flush is reported, or it comes after a reported one.
            progress
                .refusals
                .retain(|(appended, _)| *appended > data.appended_through);
            // A marker of a refusal holds no offset. The completion then records the mark in a
            // marker with `seq` 0, which has the offset for a `FlushStream` of a later Worker.
            if matches!(
                data.result,
                Some(stream_flush_marker_data::Result::Flushed(_))
            ) {
                progress.recorded = progress.recorded.max(data.appended_through);
            }
            results.push(data);
        }
        results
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
        } else {
            self.unmatched.insert(seq, data);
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
    /// code hasn't received is dropped, and Core logs each kept refusal that it would report.
    pub(crate) fn end_workflow(&mut self) {
        if self.work != Work::Running {
            return;
        }
        self.work = Work::Ended;
        for flush in self.flushes.values() {
            // A flush that replay holds has no live result to drop.
            if !matches!(flush.state, FlushState::Queued | FlushState::Answered(_)) {
                continue;
            }
            let Some(progress) = self.streams.get(&key(&flush.stream)) else {
                continue;
            };
            let refusals = progress.refusals.iter();
            for (seq, failure) in refusals.filter(|(seq, _)| flush.covers(*seq)) {
                warn!(
                    run_id = %self.producer.run_id,
                    store = %flush.stream.store,
                    stream_id = %flush.stream.id,
                    seq,
                    reason = %failure.reason,
                    failure = %failure.message,
                    "The Workflow ended before it received the FlushStream result that reports a \
                     refused Stream append. The Records of that append may be missing from the \
                     Stream."
                );
            }
        }
        self.dropped = mem::take(&mut self.flushes).into_values().collect();
        self.unmatched.clear();
        self.held.retain(|held| matches!(held, Held::Append { .. }));
    }

    /// Gives up on the run's Stream work, for a run that is broken or whose Workflow Task failed.
    /// Nothing more is pushed or delivered.
    pub(crate) fn abandon(&mut self) {
        self.work = Work::Abandoned;
        self.held.clear();
        self.flushes.clear();
        self.dropped.clear();
        self.streams.clear();
        self.unanswered.clear();
        self.items.clear();
        self.unmatched.clear();
    }

    /// The number of flushes without an answer, which keep the Workflow Task open as running
    /// Local Activities do.
    pub(crate) fn outstanding(&self) -> usize {
        self.unanswered.len()
    }

    /// Whether a completion must force another Workflow Task for the run's Stream work. That holds
    /// while a flush is unanswered, Workflow code waits for a `FlushStream` result, or an append
    /// isn't settled, until a command ends the Workflow.
    pub(crate) fn needs_next_task(&self) -> bool {
        self.work == Work::Running
            && (!self.unanswered.is_empty()
                || !self.flushes.is_empty()
                || self
                    .streams
                    .values()
                    .any(|progress| progress.issued > progress.mark()))
    }

    /// Whether the command that ends the Workflow waits for the appends before it. A completion
    /// would send that command first, so the run reports none until the heartbeat of the Workflow
    /// Task, which drops those appends.
    pub(crate) fn last_command_waits(&self) -> bool {
        self.work == Work::Ended && !self.unanswered.is_empty()
    }

    /// Drops the appends that the Store hasn't answered when the Workflow ends at the heartbeat of
    /// its Workflow Task, as the run gives up a running Local Activity there. Returns the number
    /// of those appends for each Stream.
    pub(crate) fn drop_unanswered(&mut self) -> BTreeMap<StreamKey, usize> {
        let mut dropped = BTreeMap::new();
        for unanswered in mem::take(&mut self.unanswered).into_values() {
            if unanswered.command.is_none() {
                *dropped.entry(unanswered.stream).or_default() += 1;
            }
        }
        self.items.clear();
        dropped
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
    /// with an append above its recorded mark.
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
        let task = self.history_task.ok_or_else(|| {
            WFMachinesError::Fatal(format!("{} went live with no Workflow Task", command()))
        })?;
        self.runtimes.check_store(stream)?;
        Ok(task)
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

/// A Worker's Stream manager, scoped to one run, and the run's append queues.
pub(super) struct RunStreams {
    manager: Arc<StreamManager>,
    run_id: String,
    /// The run's queues, by Store name and Stream id. A queue stays open until a completion is
    /// reported with every flush of that queue answered. So an append can be written after its
    /// Workflow Task completed at the heartbeat.
    appenders: HashMap<StreamKey, RunAppender>,
}

impl RunStreams {
    pub(super) fn new(manager: Arc<StreamManager>, basics: &RunBasics) -> Self {
        Self {
            manager,
            run_id: basics.run_id.clone(),
            appenders: HashMap::new(),
        }
    }

    /// Pushes `items` into their queues, in order, and opens a queue at the first item of its
    /// Stream. Each queue learns the position of its last `FlushStream` in `items` before its first
    /// item is pushed, so Core's consumer counts that `FlushStream` as waiting from the first try
    /// of each append before it.
    pub(super) fn push(&mut self, items: Vec<StreamItem>) {
        // The flushes of each Stream so far, and their number at its last `FlushStream`. Each item
        // pushes one flush.
        let mut ahead = HashMap::<StreamKey, (u64, u64)>::new();
        for item in &items {
            let (StreamItem::Append { stream, .. } | StreamItem::Flush { stream, .. }) = item;
            let (flushes, last) = ahead.entry(key(stream)).or_default();
            *flushes += 1;
            if matches!(item, StreamItem::Flush { .. }) {
                *last = *flushes;
            }
        }
        for item in items {
            let (StreamItem::Append { stream, .. } | StreamItem::Flush { stream, .. }) = &item;
            // The queues open in the order of their first items, so their consumers start in
            // command order.
            if let Some((_, last)) = ahead.remove(&key(stream))
                && last > 0
            {
                self.appender(stream).flush_stream_ahead(last);
            }
            match item {
                StreamItem::Append {
                    stream,
                    request,
                    request_id,
                    flush_id,
                } => self.appender(&stream).append(request, request_id, flush_id),
                StreamItem::Flush { stream, flush_id } => self.appender(&stream).flush(flush_id),
            }
        }
    }

    /// Ends the run's queues and stops their consumers. Items still queued are never written. The
    /// run's machines keep their state.
    pub(super) fn close(&mut self) {
        self.appenders.clear();
    }

    /// Ends each queue whose flushes are all answered, at the commit of a completion. Every pushed
    /// item has its flush in `unanswered`, so such a queue is empty, and the next append to its
    /// Stream opens a new one. Each other queue notes how many of its answers the run took.
    pub(super) fn completion_committed(&mut self, state: &WorkflowStreamState) {
        self.appenders.retain(|stream, appender| {
            let unanswered = state.unanswered.values();
            let unanswered = unanswered.filter(|unanswered| unanswered.stream == *stream);
            let unanswered = unanswered.count();
            appender.committed(unanswered);
            unanswered > 0
        });
    }

    /// Tells the consumer of each queue that History has the answers that the last committed
    /// completion took.
    pub(super) fn task_started(&self) {
        for appender in self.appenders.values() {
            appender.recorded();
        }
    }

    /// The failure of the Workflow Task at its heartbeat, if the consumer of a queue of the run
    /// ended, so its flushes never receive an answer.
    pub(super) fn ended_consumer(&self) -> Option<String> {
        self.appenders.iter().find_map(|((store, id), appender)| {
            appender.ended().then(|| {
                format!(
                    "StreamStoreUnavailable: The consumer of Stream \"{id}\" on Store \"{store}\" \
                     ended with no answer"
                )
            })
        })
    }

    fn appender(&mut self, stream: &StreamRef) -> &mut RunAppender {
        let manager = &self.manager;
        let run_id = &self.run_id;
        self.appenders
            .entry(key(stream))
            .or_insert_with(|| manager.open(run_id, stream))
    }

    /// Sends the run a heartbeat timeout at `deadline`. Used for the timer when the Worker has no
    /// Local Activity manager. Must be called on the thread that drives the runs.
    pub(super) fn heartbeat_at(&self, deadline: Instant, abort: AbortRegistration) {
        let run_id = self.run_id.clone();
        let local_tx = self.manager.local_tx.clone();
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
    /// The Workflow Task attempt whose started event is `started_event_id`, at `started_time`,
    /// after the last completed Workflow Task started at `previous_started_event_id`. The server
    /// writes these events with the values that it gives in the poll of that attempt.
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

/// Maximum failure message length in bytes, as delivered to Workflow code and recorded in a
/// marker. A Store can return error text of any size, and History keeps the message in the marker.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Whether `error` is a Store outage, which a retry may get past.
fn is_outage<R: Copy + Into<StreamErrorReason>>(error: &StreamError<R>) -> bool {
    error.reason.into() == StreamErrorReason::StoreUnavailable
}

/// Converts `error` to the reason and message that a marker records. A message over
/// [`MAX_FAILURE_MESSAGE_BYTES`] is cut on a character boundary and ends in `...`.
fn recorded<R: Copy + Into<StreamErrorReason>>(error: &StreamError<R>) -> StreamFailure {
    let mut message = error.message.clone();
    if message.len() > MAX_FAILURE_MESSAGE_BYTES {
        let mut end = MAX_FAILURE_MESSAGE_BYTES - "...".len();
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
        message.push_str("...");
    }
    StreamFailure {
        reason: error.reason.into().as_str_name().to_string(),
        message,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        test_help::stream_store::MemoryStore,
        worker::workflow::{LocalResolution, LocalResolutionMsg},
    };
    use prost::Message;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::{
        collections::{BTreeSet, VecDeque},
        time::Duration,
    };
    use temporalio_streams::{
        AnyError, AppendError, Flushed, StreamRuntime, StreamStore,
        proto::{CreateStreamRequest, StreamErrorDetails},
        record::StoreLimits,
    };
    use tokio::sync::mpsc;

    fn runtimes(store: Arc<MemoryStore>) -> StreamRuntimes {
        let runtime = StreamRuntime::new(store, StoreLimits::default());
        StreamRuntimes::new([(String::new(), Arc::new(runtime))]).unwrap()
    }

    /// The state of a run whose commands are live, in Workflow Task 1.
    fn live_state(runtimes: StreamRuntimes) -> WorkflowStreamState {
        let mut state = WorkflowStreamState::new("n", "w", "r", runtimes);
        state.history_task_started(WorkflowTask::from_history(0, 3, 1, SystemTime::UNIX_EPOCH));
        state
    }

    fn stream() -> Option<StreamRef> {
        Some(StreamRef {
            id: "s".to_string(),
            store: String::new(),
        })
    }

    fn append(seq: u32) -> AppendToStream {
        AppendToStream {
            seq,
            stream: stream(),
            bodies: vec![Payload::default()],
        }
    }

    fn flush(seq: u32) -> FlushStream {
        FlushStream {
            seq,
            stream: stream(),
        }
    }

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

    // Appends 1 and 2, `FlushStream` 1 and append 3, through an outage. Core refuses 1 and 2 for
    // `FlushStream` 1, and writes 3 only once a Workflow Task has started after a completion that
    // took the answer of `FlushStream` 1. A Worker that takes the run over before then would send
    // 1 and 2 again, after 3.
    #[tokio::test(start_paused = true)]
    async fn an_append_after_an_outage_refusal_waits_until_history_has_the_refusal() {
        let store = Arc::new(MemoryStore::default());
        let create = CreateStreamRequest {
            stream_id: "s".to_string(),
            ..Default::default()
        };
        store.create_stream(&create, "s").await.unwrap();
        let down = || AnyError::store_unavailable("down");
        store.fail(down(), usize::MAX);
        let runtimes = runtimes(store.clone());
        let (local_tx, mut local_rx) = mpsc::unbounded_channel();
        let mut streams = RunStreams {
            manager: Arc::new(StreamManager::new(runtimes.clone(), local_tx)),
            run_id: "r".to_string(),
            appenders: HashMap::new(),
        };
        let mut state = live_state(runtimes);
        state.append(append(1), false).unwrap();
        state.append(append(2), false).unwrap();
        state.flush(flush(1), false).unwrap();
        state.append(append(3), false).unwrap();
        streams.push(state.take_items());
        let mut answer = async || {
            let LocalInputs::LocalResolution(LocalResolutionMsg {
                res: LocalResolution::Stream(resolution),
                ..
            }) = local_rx.recv().await.unwrap().input
            else {
                panic!("The manager sends only flush answers");
            };
            resolution
        };
        let answers = [answer().await, answer().await, answer().await];
        store.fail(down(), 0);
        // The paused clock moves only once every task is idle, so an answer that doesn't come
        // within an hour never comes.
        let hour = Duration::from_secs(3600);
        // A completion that was in flight when the answers came, as the run defers them until
        // the next Workflow Task.
        streams.completion_committed(&state);
        for answered in answers {
            state.answered(answered, 0).unwrap();
        }
        streams.task_started();
        assert!(tokio::time::timeout(hour, answer()).await.is_err());
        assert_eq!(store.records("s"), []);
        let [result] = &state.take_results(1)[..] else {
            panic!("`FlushStream` 1 has no result");
        };
        let Some(stream_flush_marker_data::Result::Failure(failure)) = &result.result else {
            panic!("{result:?}");
        };
        assert_eq!(failure.reason, "STREAM_ERROR_REASON_STORE_UNAVAILABLE");
        // This completion records the refusal, and a Workflow Task after it releases append 3.
        streams.completion_committed(&state);
        assert!(tokio::time::timeout(hour, answer()).await.is_err());
        assert_eq!(store.records("s"), []);
        streams.task_started();
        let written = answer().await;
        assert_eq!(written.flushed.refusal, None);
        let requests = store.requests();
        let (_, request_id) = requests.last().unwrap();
        assert!(request_id.ends_with("/3"), "{request_id}");
        assert_eq!(store.records("s").len(), 1);
    }

    /// Counts the warnings while it is the default subscriber.
    #[derive(Clone, Default)]
    struct Warnings(Arc<AtomicU64>);

    impl tracing::Subscriber for Warnings {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if *event.metadata().level() == tracing::Level::WARN {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    // Appends to Stream "s", with `FlushStream` commands among them, are answered written or
    // refused while Workflow code goes on. Each `FlushStream` fails with the first refusal among
    // its appends. The marker with `seq` 0 keeps the first refusal after the last `FlushStream`,
    // and the next `FlushStream` fails with it, also in a run that restores the markers and pushes
    // no append again. Core warns once for each refusal that it keeps while no `FlushStream`
    // covers it, and never in replay.
    #[test]
    fn the_next_flush_stream_reports_a_refusal_that_no_flush_stream_covered() {
        enum Issued {
            Append(u32),
            Flush(u32),
        }
        let refusals = [
            None,
            Some(AnyError::store_unavailable("down")),
            Some(AnyError::store_corrupt("broken")),
        ];
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let warnings = Warnings::default();
            let _default = tracing::subscriber::set_default(warnings.clone());
            let runtimes = runtimes(Arc::new(MemoryStore::default()));
            let mut state = live_state(runtimes.clone());
            // The refusal of each append, and the number of `FlushStream` commands before it.
            let mut appends: Vec<(Option<AnyError>, u32)> = vec![];
            let (mut flushes, mut issued) = (0, vec![]);
            // The first refused append after each number of `FlushStream` commands.
            let mut first_refused = HashMap::new();
            // The flush id of each pushed item, with the `seq` of its append.
            let mut pending: VecDeque<(u64, Option<u32>)> = VecDeque::new();
            let mut delivered = vec![];
            let (mut steps, mut activation, mut expected_warnings) =
                (rng.random_range(1..20u32), 0, 0);
            loop {
                let step = match steps {
                    0 if pending.is_empty() => break,
                    0 => 7,
                    _ => rng.random_range(0..10),
                };
                steps = steps.saturating_sub(1);
                match step {
                    0..=3 => {
                        let seq = appends.len() as u32 + 1;
                        let refused = refusals[rng.random_range(0..refusals.len())].clone();
                        appends.push((refused, flushes));
                        state.append(append(seq), false).unwrap();
                        issued.push(Issued::Append(seq));
                    }
                    4..=5 => {
                        flushes += 1;
                        state.flush(flush(flushes), false).unwrap();
                        issued.push(Issued::Flush(flushes));
                    }
                    6..=8 => {
                        let Some((flush_id, seq)) = pending.pop_front() else {
                            continue;
                        };
                        let refused = seq.and_then(|seq| {
                            let (outcome, before) = &appends[seq as usize - 1];
                            let refused: AppendError = outcome.clone()?.into();
                            // The answers come in append order, so the first refused append
                            // after `before` comes first.
                            if !first_refused.contains_key(before) {
                                first_refused.insert(*before, (seq, recorded(&refused)));
                                expected_warnings += u64::from(flushes == *before);
                            }
                            Some(refused)
                        });
                        let flushed = Flushed::new(None, refused);
                        state
                            .answered(StreamResolution { flush_id, flushed }, 0)
                            .unwrap();
                    }
                    _ => {
                        delivered.extend(state.take_results(activation));
                        activation += 1;
                    }
                }
                pending.extend(state.take_items().into_iter().map(|item| match item {
                    StreamItem::Append {
                        request_id,
                        flush_id,
                        ..
                    } => {
                        let seq = request_id.rsplit('/').next();
                        (flush_id, seq.and_then(|seq| seq.parse().ok()))
                    }
                    StreamItem::Flush { flush_id, .. } => (flush_id, None),
                }));
            }
            delivered.extend(state.take_results(activation));
            let failure = |data: &StreamFlushMarkerData| match &data.result {
                Some(stream_flush_marker_data::Result::Failure(failure)) => Some(failure.clone()),
                _ => None,
            };
            assert_eq!(delivered.len(), flushes as usize, "seed {seed}");
            for data in &delivered {
                let expected = first_refused.get(&(data.seq - 1));
                let expected = expected.map(|(_, failure)| failure.clone());
                assert_eq!(failure(data), expected, "seed {seed}: flush {}", data.seq);
            }
            let after_last = first_refused.get(&flushes).cloned();
            let markers = state.take_completion_markers();
            let kept: Vec<_> = markers.iter().flat_map(|marker| &marker.refusals).collect();
            let expected = after_last.clone().map(|(seq, failure)| StreamRefusal {
                seq,
                failure: Some(failure),
            });
            assert_eq!(kept, Vec::from_iter(expected.as_ref()), "seed {seed}");
            let after_last = after_last.map(|(_, failure)| failure);
            assert_eq!(
                warnings.0.load(Ordering::Relaxed),
                expected_warnings,
                "seed {seed}"
            );

            // Pushes the next `FlushStream`, answers it, and returns its failure.
            let next_flush = |state: &mut WorkflowStreamState, activation| {
                state.flush(flush(flushes + 1), false).unwrap();
                for item in state.take_items() {
                    let StreamItem::Flush { flush_id, .. } = item else {
                        panic!("seed {seed}: {item:?} after a replay");
                    };
                    let flushed = Flushed::default();
                    state
                        .answered(StreamResolution { flush_id, flushed }, 0)
                        .unwrap();
                }
                let results = state.take_results(activation);
                let [result] = &results[..] else {
                    panic!("seed {seed}: {} results", results.len());
                };
                failure(result)
            };
            let mut replayed = live_state(runtimes);
            for data in delivered.into_iter().chain(markers) {
                replayed.peeked(data).unwrap();
            }
            for command in &issued {
                match *command {
                    Issued::Append(seq) => replayed.append(append(seq), true),
                    Issued::Flush(seq) => replayed.flush(flush(seq), true),
                }
                .unwrap();
            }
            replayed.take_results(activation);
            replayed.start_unrecorded_operations().unwrap();
            assert_eq!(
                next_flush(&mut replayed, activation + 1),
                after_last,
                "seed {seed}"
            );
            assert_eq!(
                next_flush(&mut state, activation + 1),
                after_last,
                "seed {seed}"
            );
            assert_eq!(
                warnings.0.load(Ordering::Relaxed),
                expected_warnings,
                "seed {seed}"
            );
        }
    }

    // Appends to Stream "s", with `FlushStream` commands among them, are answered written or
    // refused, and a command ends the Workflow at some point. The end drops each `FlushStream`
    // result that Workflow code hasn't received, and the answers go on. For the first refusal
    // among the appends of each `FlushStream`, and among those after the last one, Core warns
    // when no `FlushStream` waits for it, and when the end drops the result that reports it. A
    // `FlushStream` that replay holds drops no result, so its end warns for nothing.
    #[test]
    fn the_end_of_the_workflow_warns_for_each_refusal_that_it_leaves_unreported() {
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let warnings = Warnings::default();
            let _default = tracing::subscriber::set_default(warnings.clone());
            let mut state = live_state(runtimes(Arc::new(MemoryStore::default())));
            // The number of `FlushStream` commands before each refused append.
            let mut refused = HashMap::new();
            let (mut appends, mut flushes, mut delivered) = (0, 0, BTreeSet::new());
            // The numbers of `FlushStream` commands before the refusals that the run kept.
            let mut kept = BTreeSet::new();
            let mut pending: VecDeque<(u64, Option<u32>)> = VecDeque::new();
            let (mut steps, mut activation, mut ended) = (rng.random_range(1..30u32), 0, false);
            let mut expected_warnings = 0;
            loop {
                let step = match steps {
                    0 if ended && pending.is_empty() => break,
                    0 if ended => 6,
                    0 => 10,
                    _ => rng.random_range(0..11),
                };
                steps = steps.saturating_sub(1);
                match step {
                    0..=3 if !ended => {
                        appends += 1;
                        if rng.random_bool(0.5) {
                            refused.insert(appends, flushes);
                        }
                        state.append(append(appends), false).unwrap();
                    }
                    4..=5 if !ended => {
                        flushes += 1;
                        state.flush(flush(flushes), false).unwrap();
                    }
                    6..=8 => {
                        let Some((flush_id, seq)) = pending.pop_front() else {
                            continue;
                        };
                        let before = seq.and_then(|seq| refused.get(&seq).copied());
                        if let Some(before) = before
                            && kept.insert(before)
                        {
                            expected_warnings += u64::from(ended || flushes == before);
                        }
                        let refusal = before.map(|_| AnyError::store_corrupt("broken").into());
                        let flushed = Flushed::new(None, refusal);
                        state
                            .answered(StreamResolution { flush_id, flushed }, 0)
                            .unwrap();
                    }
                    9 if !ended => {
                        let results = state.take_results(activation);
                        delivered.extend(results.iter().map(|data| data.seq));
                        activation += 1;
                    }
                    10 if !ended => {
                        // Each `FlushStream` that the end drops covers the appends after the
                        // previous one.
                        let dropped = (1..=flushes).filter(|seq| !delivered.contains(seq));
                        let dropped = dropped.filter(|seq| kept.contains(&(seq - 1)));
                        expected_warnings += dropped.count() as u64;
                        state.end_workflow();
                        ended = true;
                    }
                    _ => {}
                }
                pending.extend(state.take_items().into_iter().map(|item| match item {
                    StreamItem::Append {
                        request_id,
                        flush_id,
                        ..
                    } => {
                        let seq = request_id.rsplit('/').next();
                        (flush_id, seq.and_then(|seq| seq.parse().ok()))
                    }
                    StreamItem::Flush { flush_id, .. } => (flush_id, None),
                }));
            }
            assert_eq!(
                warnings.0.load(Ordering::Relaxed),
                expected_warnings,
                "seed {seed}"
            );
        }

        let warnings = Warnings::default();
        let _default = tracing::subscriber::set_default(warnings.clone());
        let mut replayed = live_state(runtimes(Arc::new(MemoryStore::default())));
        let failure = recorded(&AppendError::from(AnyError::store_corrupt("broken")));
        replayed
            .peeked(StreamFlushMarkerData {
                stream_id: "s".to_string(),
                appended_through: 1,
                refusals: vec![StreamRefusal {
                    seq: 1,
                    failure: Some(failure),
                }],
                ..Default::default()
            })
            .unwrap();
        replayed.append(append(1), true).unwrap();
        replayed.flush(flush(1), true).unwrap();
        replayed.end_workflow();
        assert_eq!(warnings.0.load(Ordering::Relaxed), 0);
    }
}
