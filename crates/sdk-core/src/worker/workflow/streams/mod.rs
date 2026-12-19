//! The Stream commands of Workflow code. Core hands each append to the task of its run, which
//! calls the Store immediately, and the result of each append returns to the run as a local input.
//! A `FlushStream` doesn't reach the Store. Core delivers its result once every earlier append to
//! its Stream has a result.
//!
//! [`WorkflowStreamState`] turns `AppendToStream` and `FlushStream` commands into the calls that
//! [`RunStreams`] hands to the task, in command order. It holds the state of each `FlushStream`,
//! takes the results of the appends, and decides which activation delivers each `FlushStream`
//! result. It does no I/O. `manager` runs the tasks, `marker` encodes the History markers, and
//! `runtimes` holds the Worker's Stream runtimes and settings.
//!
//! # Workflow Task
//!
//! Like a running Local Activity, a pending append is outstanding work. So a normal completion
//! waits until every append has a result, and the Workflow Task completes at its heartbeat with a
//! forced new one. At the end of the Workflow, if appends are still pending, Core holds the
//! command that ends the Workflow until the heartbeat, and then it drops those appends.
//!
//! # Watermarks
//!
//! The watermark of a Stream is the `seq` of its last append before the first pending one. A
//! completion records the watermark of each Stream that has an append above the watermark in
//! History, in a `core_stream_flush` marker with `seq` 0. That marker also has the refusals that
//! the next `FlushStream` results report. Each Stream has its own watermark, because the results of
//! the appends to one Stream say nothing about the appends to another.
//!
//! # `FlushStream` results
//!
//! A `FlushStream` covers the appends to its Stream after the previous `FlushStream` of that
//! Stream. It fails with the first refusal among them, so the run keeps only that one. Otherwise
//! it returns the last offset that the Store returned for an append of the run to the Stream.
//! Replay restores the refusals and that offset from the markers. A refusal doesn't fail the
//! Workflow Task. Workflow code learns of it only from a `FlushStream`, and Core logs a refusal
//! that no waiting `FlushStream` covers or that the end of the Workflow leaves unreported.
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
//! Replay calls no Store. Before the first activation of a Workflow Task, the run looks ahead in
//! History for the markers of that Workflow Task and passes them to
//! [`WorkflowStreamState::peeked`], which raises the watermarks. The run skips a replayed append at
//! or below the watermark of its Stream, and any other replayed command waits. Once replay is over,
//! the run hands over each waiting command in command order. An append writes as the attempt of
//! the Workflow Task that issued it, with the request id of the first run. A `FlushStream` result
//! can be in a later Workflow Task than its command.

pub(super) mod manager;
pub(super) mod marker;
mod runtimes;

pub(crate) use manager::{StreamManager, StreamResolution};
pub(crate) use marker::{flush_job, marker_details, peeked_marker};
pub use runtimes::{StreamRuntimes, StreamRuntimesError, StreamSettings};

use crate::{
    abstractions::dbg_panic,
    worker::workflow::{
        RunBasics, WFMachinesError,
        workflow_stream::{LocalInput, LocalInputs},
    },
};
use futures_util::future::{AbortRegistration, Abortable};
use manager::{Outcome, RunCalls, StreamCall};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    mem,
    sync::Arc,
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

/// A command that waits for replay to end.
enum Waiting {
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

/// What the run knows about the appends to one Stream.
#[derive(Default)]
struct StreamProgress {
    /// The `seq` of the last append to the Stream that Workflow code issued.
    issued: u32,
    /// The `seq` of each append that the run handed to its task and that has no result yet, in
    /// order.
    pending: VecDeque<u32>,
    /// After the task gave up on the Stream for an outage, it holds the pending appends after this
    /// `seq` until the run releases them.
    held_after: Option<u32>,
    /// Whether a committed completion records the results up to `held_after`. The next Workflow
    /// Task releases the held appends, because a Worker that takes over the run from then on
    /// doesn't send the failed appends again.
    releasable: bool,
    /// The `seq` of the last append to the Stream with a result.
    resolved: u32,
    /// The watermark that History has, from the markers. It includes the markers that the run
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
    /// Every append to the Stream with a `seq` up to this one has a result.
    fn watermark(&self) -> u32 {
        self.resolved.max(self.recorded)
    }

    /// The number of pending appends that the task has called the Store for. It doesn't count the
    /// appends that the task holds after an outage.
    fn in_flight(&self) -> usize {
        let pending = self.pending.iter();
        match self.held_after {
            None => self.pending.len(),
            Some(after) => pending.take_while(|seq| **seq <= after).count(),
        }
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
    /// Waits for the results of its appends.
    Pending,
    /// Has its result, with the data of its marker, for the next activation.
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
        // overtook has a live result for the flush, so fail the Workflow Task and let the run
        // replay.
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
    /// A command ended the Workflow. The appends before it keep their calls until the heartbeat
    /// of the Workflow Task, and no result is delivered.
    Ended,
    /// The run stopped its Stream work. Nothing is handed over or delivered.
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
    waiting: Vec<Waiting>,
    /// Maps `seq` to its `FlushStream`, until Workflow code receives its result.
    flushes: BTreeMap<u32, Flush>,
    /// The `FlushStream` results that the end of the Workflow dropped. After the end, the run still
    /// keeps only the first refusal among the appends of each one.
    dropped: Vec<Flush>,
    streams: BTreeMap<StreamKey, StreamProgress>,
    /// Calls to hand to the task, in command order, until the run takes them.
    calls: Vec<StreamCall>,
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
            waiting: vec![],
            flushes: BTreeMap::new(),
            dropped: vec![],
            streams: BTreeMap::new(),
            calls: vec![],
            unmatched: HashMap::new(),
        }
    }

    /// Sets the Workflow Task whose activations come next, from its started event in History.
    pub(crate) fn history_task_started(&mut self, task: WorkflowTask) {
        self.history_task = Some(task);
    }

    /// Handles a new `AppendToStream` command. A `held` append can't go to the Store yet. During
    /// replay it waits for a marker that resolves it or for replay to end, and on a replay Worker
    /// it doesn't go to the Store at all.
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
            // than History resolves.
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
            self.waiting.push(Waiting::Append {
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

    /// Handles a new `FlushStream` command. A `held` flush waits for its result from History or
    /// for replay to end. `local_results` is the number of Local Activity results that wait for
    /// the next activation, which a result of this flush goes after.
    pub(crate) fn flush(
        &mut self,
        command: FlushStream,
        held: bool,
        local_results: u32,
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
        let stream_key = key(&stream);
        let progress = self.streams.entry(stream_key.clone()).or_default();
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
            self.waiting.push(Waiting::Flush(seq));
        } else {
            self.live_task(&flush.stream, || format!("Stream flush {seq}"))?;
            flush.state = FlushState::Pending;
            self.calls.push(StreamCall::FlushWaits {
                stream: stream_key.clone(),
                through: appended_through,
            });
        }
        self.flushes.insert(seq, flush);
        self.answer_flushes(&stream_key, local_results);
        Ok(())
    }

    /// Takes what the task of the run reports about the appends to one Stream. `local_results` is
    /// the number of Local Activity results that wait for the next activation, which a
    /// `FlushStream` result of this report goes after.
    pub(crate) fn resolved(
        &mut self,
        resolution: StreamResolution,
        local_results: u32,
    ) -> Result<(), WFMachinesError> {
        let StreamResolution {
            stream, outcome, ..
        } = resolution;
        let Some(progress) = self.streams.get_mut(&stream) else {
            return Ok(());
        };
        let (seq, result) = match outcome {
            Outcome::Held { after } => {
                progress.held_after = Some(after);
                return Ok(());
            }
            Outcome::Resolved { seq, result } => (seq, result),
        };
        // The run dropped the append, as at the heartbeat of a Workflow that ended.
        if progress.pending.front() != Some(&seq) {
            if progress.pending.contains(&seq) {
                dbg_panic!("The task reported Stream append {seq} before an earlier one");
            }
            return Ok(());
        }
        progress.pending.pop_front();
        progress.resolved = seq;
        match result {
            Ok(last_offset) => {
                // An empty offset keeps the last one, so a flush returns the offset that the
                // Store set, and not the empty offset of a later append.
                if !last_offset.is_empty() {
                    progress.last_offset = Some(last_offset);
                }
            }
            Err(refused) => {
                // A `FlushStream` reports only the first refusal among its appends, and a marker
                // with `seq` 0 would grow with each one that the run keeps.
                let reported = progress.refusals.last().is_some_and(|(kept, _)| {
                    let flushes = self.flushes.values().chain(&self.dropped);
                    let mut flushes = flushes.filter(|flush| flush.is_for(&stream));
                    flushes.all(|flush| flush.covers(*kept) == flush.covers(seq))
                });
                if !reported {
                    let failure = recorded(&refused);
                    // A refusal doesn't fail the Workflow Task, and only a `FlushStream` reports
                    // it to Workflow code.
                    let mut flushes = self.flushes.values();
                    if !flushes.any(|flush| flush.is_for(&stream) && flush.covers(seq)) {
                        let (store, id) = &stream;
                        warn!(
                            run_id = %self.producer.run_id,
                            store = %store,
                            stream_id = %id,
                            seq,
                            reason = %failure.reason,
                            failure = %failure.message,
                            "The Store refused a Stream append that no FlushStream waits for. Its \
                             Records may be missing from the Stream, and the next FlushStream of \
                             the Stream reports the refusal."
                        );
                    }
                    progress.refusals.push((seq, failure));
                }
            }
        }
        self.answer_flushes(&stream, local_results);
        Ok(())
    }

    /// Gives a result to each pending `FlushStream` of `stream` whose appends all have a result.
    fn answer_flushes(&mut self, stream: &StreamKey, local_results: u32) {
        let Some(progress) = self.streams.get(stream) else {
            return;
        };
        let first_pending = progress.pending.front().copied();
        let mut position = local_results.saturating_add(self.waiting_results() as u32);
        for (seq, flush) in &mut self.flushes {
            if !flush.is_for(stream) || !matches!(flush.state, FlushState::Pending) {
                continue;
            }
            // A later `FlushStream` of the Stream covers later appends, so it waits too.
            if first_pending.is_some_and(|first| first <= flush.appended_through) {
                break;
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
                seq: *seq,
                stream_id: flush.stream.id.clone(),
                store: flush.stream.store.clone(),
                activation_index: 0,
                activation_sub_index: position,
                result: Some(result),
                appended_through: flush.appended_through,
                refusals: vec![],
            });
            position = position.saturating_add(1);
        }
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
                FlushState::WaitsForHistory | FlushState::Pending => false,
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
            // A marker of a refusal holds no offset. The completion then records the watermark in
            // a marker with `seq` 0, which has the offset for a `FlushStream` of a later Worker.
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

    /// Takes a marker found during History lookahead, raises the watermark that History records
    /// for its Stream, and restores the last offset that it records. A marker with `seq` 0 also
    /// restores the refusals of the Stream. The result of a `FlushStream` goes to its flush, which
    /// can wait from an earlier Workflow Task, or waits for the command if Workflow code hasn't
    /// issued it yet.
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
        // No `FlushStream` waits for the marker of a Workflow Task completion.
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

    /// Once replay is over, hands over each waiting command that History doesn't resolve, in
    /// command order. `local_results` is the number of Local Activity results that wait for the
    /// next activation.
    pub(crate) fn start_unrecorded_operations(
        &mut self,
        local_results: u32,
    ) -> Result<(), WFMachinesError> {
        for waiting in mem::take(&mut self.waiting) {
            match waiting {
                Waiting::Append {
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
                Waiting::Flush(seq) => {
                    let flush = self.flushes.get_mut(&seq);
                    let Some(flush) =
                        flush.filter(|flush| matches!(flush.state, FlushState::WaitsForHistory))
                    else {
                        continue;
                    };
                    flush.state = FlushState::Pending;
                    let stream = flush.stream.clone();
                    let through = flush.appended_through;
                    self.live_task(&stream, || format!("Stream flush {seq}"))?;
                    let stream = key(&stream);
                    self.calls.push(StreamCall::FlushWaits {
                        stream: stream.clone(),
                        through,
                    });
                    self.answer_flushes(&stream, local_results);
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
            if !matches!(flush.state, FlushState::Pending | FlushState::Answered(_)) {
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
        self.waiting
            .retain(|waiting| matches!(waiting, Waiting::Append { .. }));
    }

    /// Gives up on the run's Stream work, for a run that is broken or whose Workflow Task failed.
    /// Nothing more is handed over or delivered.
    pub(crate) fn abandon(&mut self) {
        self.work = Work::Abandoned;
        self.waiting.clear();
        self.flushes.clear();
        self.dropped.clear();
        self.streams.clear();
        self.calls.clear();
        self.unmatched.clear();
    }

    /// The number of appends that wait for the Store, which keep the Workflow Task open as running
    /// Local Activities do. The appends that the task holds after an outage don't count, because
    /// they wait for a new Workflow Task.
    pub(crate) fn outstanding(&self) -> usize {
        self.streams.values().map(StreamProgress::in_flight).sum()
    }

    /// Whether an append that the run handed over has no result yet.
    pub(crate) fn has_pending_appends(&self) -> bool {
        self.streams
            .values()
            .any(|progress| !progress.pending.is_empty())
    }

    /// Whether a completion must force another Workflow Task for the run's Stream work. That holds
    /// while an append is pending or above the watermark, or Workflow code waits for a
    /// `FlushStream` result, until a command ends the Workflow.
    pub(crate) fn needs_next_task(&self) -> bool {
        self.work == Work::Running
            && (!self.flushes.is_empty()
                || self.streams.values().any(|progress| {
                    !progress.pending.is_empty() || progress.issued > progress.watermark()
                }))
    }

    /// Whether the command that ends the Workflow waits for the appends before it. A completion
    /// would send that command first, so the run reports none until the heartbeat of the Workflow
    /// Task, which drops those appends.
    pub(crate) fn last_command_waits(&self) -> bool {
        self.work == Work::Ended && self.outstanding() > 0
    }

    /// Whether the completion that ends the Workflow drops the pending appends. At the heartbeat
    /// of the Workflow Task it drops them, as it gives up a running Local Activity. In any
    /// completion it drops the appends that the task holds after an outage, because only a later
    /// Workflow Task could release them.
    pub(crate) fn ending_drops_appends(&self, at_heartbeat: bool) -> bool {
        self.work == Work::Ended
            && self.has_pending_appends()
            && (at_heartbeat || self.outstanding() == 0)
    }

    /// Drops the pending appends when the Workflow ends without them. Returns the number of those
    /// appends for each Stream.
    pub(crate) fn drop_pending(&mut self) -> BTreeMap<StreamKey, usize> {
        let mut dropped = BTreeMap::new();
        for (stream, progress) in &mut self.streams {
            if !progress.pending.is_empty() {
                dropped.insert(stream.clone(), progress.pending.len());
            }
            progress.pending.clear();
            progress.held_after = None;
            progress.releasable = false;
        }
        self.calls.clear();
        dropped
    }

    /// The index of the first activation with a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        let recorded = self
            .flushes
            .values()
            .filter_map(|flush| match &flush.state {
                FlushState::Recorded(data) => Some(data.activation_index),
                FlushState::WaitsForHistory | FlushState::Pending | FlushState::Answered(_) => None,
            });
        recorded.min()
    }

    /// Whether a completion records a `core_stream_flush` marker with `seq` 0, which it does when
    /// the run has an append above the watermark that History records for its Stream. The
    /// completion that ends the Workflow records none, since no Workflow Task follows it.
    pub(crate) fn needs_completion_markers(&self) -> bool {
        self.work == Work::Running
            && self
                .streams
                .values()
                .any(|progress| progress.issued > progress.recorded)
    }

    /// Takes the `core_stream_flush` markers with `seq` 0 of a completion, one for each Stream
    /// with an append above its recorded watermark.
    pub(crate) fn take_completion_markers(&mut self) -> Vec<StreamFlushMarkerData> {
        if self.work != Work::Running {
            return vec![];
        }
        let mut markers = vec![];
        for ((store, id), progress) in &mut self.streams {
            if progress.issued > progress.recorded {
                progress.recorded = progress.watermark();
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

    /// Notes, at the commit of a completion, each Stream whose held appends the next Workflow Task
    /// releases, because the completion records the results of the appends before them.
    pub(crate) fn completion_committed(&mut self) {
        for progress in self.streams.values_mut() {
            if progress
                .held_after
                .is_some_and(|after| progress.recorded >= after)
            {
                progress.releasable = true;
            }
        }
    }

    /// Releases the held appends of each Stream that a committed completion made releasable, at
    /// the start of the next Workflow Task. The server recorded that completion, because Core
    /// evicts a run whose completion it couldn't report.
    pub(crate) fn task_started(&mut self) {
        for (stream, progress) in &mut self.streams {
            if mem::take(&mut progress.releasable) {
                progress.held_after = None;
                self.calls.push(StreamCall::Release {
                    stream: stream.clone(),
                });
            }
        }
    }

    pub(crate) fn take_calls(&mut self) -> Vec<StreamCall> {
        mem::take(&mut self.calls)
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
        let stream = key(&stream);
        self.streams
            .entry(stream.clone())
            .or_default()
            .pending
            .push_back(seq);
        self.calls.push(StreamCall::Append {
            stream,
            seq,
            request,
            request_id,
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

/// A Worker's Stream manager, scoped to one run, and the task that calls the Store for the run.
pub(super) struct RunStreams {
    manager: Arc<StreamManager>,
    run_id: String,
    /// The task, from the first append of the run until the run stops its Stream work.
    calls: Option<RunCalls>,
}

impl RunStreams {
    pub(super) fn new(manager: Arc<StreamManager>, basics: &RunBasics) -> Self {
        Self {
            manager,
            run_id: basics.run_id.clone(),
            calls: None,
        }
    }

    /// Hands `calls` to the task of the run, in order, and starts the task at the first one.
    pub(super) fn push(&mut self, calls: Vec<StreamCall>) {
        if calls.is_empty() {
            return;
        }
        let (manager, run_id) = (&self.manager, &self.run_id);
        let task = self.calls.get_or_insert_with(|| manager.start(run_id));
        for call in calls {
            task.send(call);
        }
    }

    /// Stops the task, which drops the pending calls. The run's machines keep their state.
    pub(super) fn close(&mut self) {
        self.calls = None;
    }

    /// Whether `resolution` comes from the current task of the run, and not from a task that the
    /// run stopped.
    pub(super) fn is_current(&self, resolution: &StreamResolution) -> bool {
        self.calls
            .as_ref()
            .is_some_and(|calls| calls.id() == resolution.task)
    }

    /// The failure of the Workflow Task at its heartbeat, if the task of the run ended, so its
    /// pending appends never receive a result.
    pub(super) fn ended_task(&self) -> Option<String> {
        self.calls.as_ref().filter(|calls| calls.ended()).map(|_| {
            "StreamStoreUnavailable: The task that calls the Stream Store for this run ended \
             with appends that have no result"
                .to_string()
        })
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
    use futures_util::future::BoxFuture;
    use prost::Message;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::{
        collections::{BTreeSet, VecDeque},
        time::Duration,
    };
    use temporalio_streams::{
        AnyError, AppendError, CreateError, DescribeError, ReadError, StreamRuntime, StreamStore,
        proto::{
            AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
            DescribeStreamRequest, DescribeStreamResponse, ReadRecordsRequest, ReadRecordsResponse,
            StreamErrorDetails,
        },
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

    /// The result of append `seq` to Stream "s", refused with `refusal` if any.
    fn result(seq: u32, refusal: Option<AppendError>) -> StreamResolution {
        StreamResolution {
            task: 0,
            stream: (String::new(), "s".to_string()),
            outcome: Outcome::Resolved {
                seq,
                result: refusal.map_or(Ok(vec![]), Err),
            },
        }
    }

    /// The `seq` of each append among `calls`.
    fn appends_of(calls: Vec<StreamCall>) -> impl Iterator<Item = u32> {
        calls.into_iter().filter_map(|call| match call {
            StreamCall::Append { seq, .. } => Some(seq),
            StreamCall::FlushWaits { .. } | StreamCall::Release { .. } => None,
        })
    }

    /// The Store calls of run "r", and the receiver of what its task reports.
    fn task(runtimes: StreamRuntimes) -> (RunStreams, mpsc::UnboundedReceiver<LocalInput>) {
        let (local_tx, local_rx) = mpsc::unbounded_channel();
        let streams = RunStreams {
            manager: Arc::new(StreamManager::new(runtimes, local_tx)),
            run_id: "r".to_string(),
            calls: None,
        };
        (streams, local_rx)
    }

    async fn next_report(local_rx: &mut mpsc::UnboundedReceiver<LocalInput>) -> StreamResolution {
        let LocalInputs::LocalResolution(LocalResolutionMsg {
            res: LocalResolution::Stream(resolution),
            ..
        }) = local_rx.recv().await.unwrap().input
        else {
            panic!("The task sends only Stream results");
        };
        resolution
    }

    /// A Store with Stream "s", which doesn't respond on it until the test releases it.
    async fn held_store() -> Arc<MemoryStore> {
        let store = Arc::new(MemoryStore::default());
        let create = CreateStreamRequest {
            stream_id: "s".to_string(),
            ..Default::default()
        };
        store.create_stream(&create, "s").await.unwrap();
        store.hold_stream("s");
        store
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

    // Appends 1 and 2, `FlushStream` 1 and append 3, through an outage. Core fails 1 and 2 for
    // `FlushStream` 1, and writes 3 only once a Workflow Task has started after a completion that
    // recorded the result of `FlushStream` 1. A Worker that takes the run over before then would
    // send 1 and 2 again, after 3.
    #[tokio::test(start_paused = true)]
    async fn an_append_after_an_outage_waits_until_history_has_the_flush_result() {
        let store = held_store().await;
        let runtimes = runtimes(store.clone());
        let (mut streams, mut local_rx) = task(runtimes.clone());
        let mut state = live_state(runtimes);
        state.append(append(1), false).unwrap();
        state.append(append(2), false).unwrap();
        state.flush(flush(1), false, 0).unwrap();
        state.append(append(3), false).unwrap();
        streams.push(state.take_calls());
        let mut report = async || next_report(&mut local_rx).await;
        let reports = [report().await, report().await, report().await];
        let outcomes = reports.each_ref().map(|report| &report.outcome);
        let [
            Outcome::Resolved {
                seq: 1,
                result: Err(_),
            },
            Outcome::Resolved {
                seq: 2,
                result: Err(_),
            },
            Outcome::Held { after: 2 },
        ] = outcomes
        else {
            panic!("{outcomes:?}");
        };
        store.release_stream("s");
        // The paused clock moves only once every task is idle, so a report that doesn't come
        // within an hour never comes.
        let hour = Duration::from_secs(3600);
        // A completion that was in flight when the reports came.
        state.completion_committed();
        for reported in reports {
            state.resolved(reported, 0).unwrap();
        }
        state.task_started();
        streams.push(state.take_calls());
        assert!(tokio::time::timeout(hour, report()).await.is_err());
        assert_eq!(store.records("s"), []);
        let [result] = &state.take_results(1)[..] else {
            panic!("`FlushStream` 1 has no result");
        };
        let Some(stream_flush_marker_data::Result::Failure(failure)) = &result.result else {
            panic!("{result:?}");
        };
        assert_eq!(failure.reason, "STREAM_ERROR_REASON_STORE_UNAVAILABLE");
        assert_eq!(state.outstanding(), 0);
        assert!(state.has_pending_appends());
        // This completion records the result, and a Workflow Task after it releases append 3.
        state.take_completion_markers();
        state.completion_committed();
        assert!(tokio::time::timeout(hour, report()).await.is_err());
        assert_eq!(store.records("s"), []);
        state.task_started();
        streams.push(state.take_calls());
        let written = report().await;
        let Outcome::Resolved {
            seq: 3,
            result: Ok(_),
        } = written.outcome
        else {
            panic!("{written:?}");
        };
        let requests = store.requests();
        let (_, request_id) = requests.last().unwrap();
        assert!(request_id.ends_with("/3"), "{request_id}");
        assert_eq!(store.records("s").len(), 1);
    }

    // Append 1 and `FlushStream` 1 wait through an outage, append 2 waits behind them, and the
    // runtime refuses append 3 at the call, because it has no Record. Core fails append 1 for
    // `FlushStream` 1. It holds append 2 and the refusal of append 3, and reports them in that
    // order once it releases them.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_at_the_call_waits_for_the_held_appends_before_it() {
        let store = held_store().await;
        let settings = StreamSettings::builder()
            .outage_deadline(Duration::ZERO)
            .build();
        let runtimes = runtimes(store.clone()).with_settings(settings);
        let (mut streams, mut local_rx) = task(runtimes.clone());
        let mut state = live_state(runtimes);
        state.append(append(1), false).unwrap();
        state.flush(flush(1), false, 0).unwrap();
        state.append(append(2), false).unwrap();
        let empty = AppendToStream {
            bodies: vec![],
            ..append(3)
        };
        state.append(empty, false).unwrap();
        streams.push(state.take_calls());
        let mut report = async || next_report(&mut local_rx).await;
        let reports = [report().await, report().await];
        let outcomes = reports.each_ref().map(|report| &report.outcome);
        let [
            Outcome::Resolved {
                seq: 1,
                result: Err(_),
            },
            Outcome::Held { after: 1 },
        ] = outcomes
        else {
            panic!("{outcomes:?}");
        };
        for reported in reports {
            state.resolved(reported, 0).unwrap();
        }
        store.release_stream("s");
        state.take_results(1);
        state.take_completion_markers();
        state.completion_committed();
        state.task_started();
        streams.push(state.take_calls());
        let reports = [report().await, report().await];
        let outcomes = reports.each_ref().map(|report| &report.outcome);
        let [
            Outcome::Resolved {
                seq: 2,
                result: Ok(_),
            },
            Outcome::Resolved {
                seq: 3,
                result: Err(_),
            },
        ] = outcomes
        else {
            panic!("{outcomes:?}");
        };
        for reported in reports {
            state.resolved(reported, 0).unwrap();
        }
        assert!(!state.has_pending_appends());
    }

    // Only a result of the oldest pending call restarts the outage clock. The runtime refuses
    // append 2 at the call, 60 ms after append 1, and Core still gives up on `FlushStream` 1
    // when append 1 has waited for the 100 ms of `outage_deadline`.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_at_the_call_doesnt_restart_the_outage_clock() {
        let store = held_store().await;
        let settings = StreamSettings::builder()
            .outage_deadline(Duration::from_millis(100))
            .build();
        let runtimes = runtimes(store.clone()).with_settings(settings);
        let (mut streams, mut local_rx) = task(runtimes.clone());
        let mut state = live_state(runtimes);
        let start = tokio::time::Instant::now();
        state.append(append(1), false).unwrap();
        state.flush(flush(1), false, 0).unwrap();
        streams.push(state.take_calls());
        store.wait_until(|store| store.pending_calls() == 1).await;
        tokio::time::advance(Duration::from_millis(60)).await;
        let empty = AppendToStream {
            bodies: vec![],
            ..append(2)
        };
        state.append(empty, false).unwrap();
        streams.push(state.take_calls());
        let failed = next_report(&mut local_rx).await;
        let Outcome::Resolved {
            seq: 1,
            result: Err(_),
        } = failed.outcome
        else {
            panic!("{failed:?}");
        };
        assert_eq!(start.elapsed(), Duration::from_millis(100));
    }

    // An `outage_deadline` that the clock can't reach makes Core wait through any outage.
    #[tokio::test(start_paused = true)]
    async fn the_longest_outage_deadline_waits_through_any_outage() {
        let store = held_store().await;
        let settings = StreamSettings::builder()
            .outage_deadline(Duration::MAX)
            .build();
        let runtimes = runtimes(store.clone()).with_settings(settings);
        let (mut streams, mut local_rx) = task(runtimes.clone());
        let mut state = live_state(runtimes);
        state.append(append(1), false).unwrap();
        state.flush(flush(1), false, 0).unwrap();
        streams.push(state.take_calls());
        let year = Duration::from_secs(365 * 24 * 3600);
        let mut report = async || tokio::time::timeout(year, next_report(&mut local_rx)).await;
        assert!(report().await.is_err());
        store.release_stream("s");
        let written = report().await.expect("The task reports append 1");
        let Outcome::Resolved {
            seq: 1,
            result: Ok(_),
        } = written.outcome
        else {
            panic!("{written:?}");
        };
    }

    /// A Store that writes the appends to a Stream one at a time, in the order of the calls, and
    /// takes `each` for each one.
    struct SlowStore {
        line: Arc<tokio::sync::Mutex<()>>,
        each: Duration,
    }

    impl StreamStore for SlowStore {
        fn create_stream<'a>(
            &'a self,
            _: &'a CreateStreamRequest,
            _: &'a str,
        ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>> {
            unimplemented!("No test creates a Stream of this Store")
        }

        fn append_records<'a>(
            &'a self,
            _: &'a AppendRecordsRequest,
            _: &'a str,
        ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>> {
            // The lock serves the calls in their order, and Core polls each call once when it
            // makes it.
            let turn = self.line.clone().lock_owned();
            Box::pin(async move {
                let _turn = turn.await;
                tokio::time::sleep(self.each).await;
                Ok(AppendRecordsResponse::default())
            })
        }

        fn read_records<'a>(
            &'a self,
            _: &'a ReadRecordsRequest,
        ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
            unimplemented!("No test reads this Store")
        }

        fn describe_stream<'a>(
            &'a self,
            _: &'a DescribeStreamRequest,
        ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>> {
            unimplemented!("No test describes a Stream of this Store")
        }
    }

    // A slow Store that makes progress isn't an outage. Ten appends that take 40 ms each pass an
    // `outage_deadline` of 100 ms, because each result restarts the clock. When each takes
    // 150 ms, Core gives up on the first one and fails all ten for the `FlushStream` that waits.
    #[tokio::test(start_paused = true)]
    async fn the_outage_clock_restarts_at_each_result() {
        for (each, written) in [
            (Duration::from_millis(40), 10),
            (Duration::from_millis(150), 0),
        ] {
            let store = SlowStore {
                line: Arc::default(),
                each,
            };
            let runtime = StreamRuntime::new(Arc::new(store), StoreLimits::default());
            let settings = StreamSettings::builder()
                .outage_deadline(Duration::from_millis(100))
                .build();
            let runtimes = StreamRuntimes::new([(String::new(), Arc::new(runtime))])
                .unwrap()
                .with_settings(settings);
            let (mut streams, mut local_rx) = task(runtimes.clone());
            let mut state = live_state(runtimes);
            for seq in 1..=10 {
                state.append(append(seq), false).unwrap();
            }
            state.flush(flush(1), false, 0).unwrap();
            streams.push(state.take_calls());
            let mut results = vec![];
            while results.len() < 10 {
                if let Outcome::Resolved { seq, result } = next_report(&mut local_rx).await.outcome
                {
                    results.push((seq, result.is_ok()));
                }
            }
            let seqs: Vec<u32> = results.iter().map(|(seq, _)| *seq).collect();
            assert_eq!(seqs, Vec::from_iter(1..=10), "{each:?}");
            let ok = results.iter().filter(|(_, ok)| *ok).count();
            assert_eq!(ok, written, "{each:?}");
        }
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

    // Appends to Stream "s", with `FlushStream` commands among them, are written or refused while
    // Workflow code goes on. Each `FlushStream` fails with the first refusal among
    // its appends. The marker with `seq` 0 keeps the first refusal after the last `FlushStream`,
    // and the next `FlushStream` fails with it, also in a run that restores the markers and sends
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
            // The `seq` of each append that has no result yet.
            let mut pending: VecDeque<u32> = VecDeque::new();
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
                        state.flush(flush(flushes), false, 0).unwrap();
                        issued.push(Issued::Flush(flushes));
                    }
                    6..=8 => {
                        let Some(seq) = pending.pop_front() else {
                            continue;
                        };
                        let (outcome, before) = &appends[seq as usize - 1];
                        let refused = outcome.clone().map(|refused| {
                            let refused: AppendError = refused.into();
                            // The results come in append order, so the first refused append
                            // after `before` comes first.
                            if !first_refused.contains_key(before) {
                                first_refused.insert(*before, (seq, recorded(&refused)));
                                expected_warnings += u64::from(flushes == *before);
                            }
                            refused
                        });
                        state.resolved(result(seq, refused), 0).unwrap();
                    }
                    _ => {
                        delivered.extend(state.take_results(activation));
                        activation += 1;
                    }
                }
                pending.extend(appends_of(state.take_calls()));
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

            // Issues the next `FlushStream`, which has no append to wait for, and returns its
            // failure.
            let next_flush = |state: &mut WorkflowStreamState, activation| {
                state.flush(flush(flushes + 1), false, 0).unwrap();
                let sent: Vec<u32> = appends_of(state.take_calls()).collect();
                assert_eq!(
                    sent,
                    Vec::<u32>::new(),
                    "seed {seed}: appends after a replay"
                );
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
                    Issued::Flush(seq) => replayed.flush(flush(seq), true, 0),
                }
                .unwrap();
            }
            replayed.take_results(activation);
            replayed.start_unrecorded_operations(0).unwrap();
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

    // Appends to Stream "s", with `FlushStream` commands among them, are written or refused, and
    // a command ends the Workflow at some point. The end drops each `FlushStream` result that
    // Workflow code hasn't received, and the results go on. For the first refusal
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
            let mut pending: VecDeque<u32> = VecDeque::new();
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
                        state.flush(flush(flushes), false, 0).unwrap();
                    }
                    6..=8 => {
                        let Some(seq) = pending.pop_front() else {
                            continue;
                        };
                        let before = refused.get(&seq).copied();
                        if let Some(before) = before
                            && kept.insert(before)
                        {
                            expected_warnings += u64::from(ended || flushes == before);
                        }
                        let refusal = before.map(|_| AnyError::store_corrupt("broken").into());
                        state.resolved(result(seq, refusal), 0).unwrap();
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
                pending.extend(appends_of(state.take_calls()));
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
        replayed.flush(flush(1), true, 0).unwrap();
        replayed.end_workflow();
        assert_eq!(warnings.0.load(Ordering::Relaxed), 0);
    }
}
