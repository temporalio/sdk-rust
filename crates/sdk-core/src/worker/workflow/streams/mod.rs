//! Handles the `AppendToStream` and `FlushStream` commands of Workflow code.
//!
//! [`WorkflowStreamState`] turns the commands of a run into calls, in command order, and
//! [`RunStreams`] sends the calls to the run's tokio task. The task calls the Store for each append
//! immediately, and sends each result back to the run as a local input. A `FlushStream` doesn't
//! call the Store. Core delivers its result once every earlier append to its Stream has a result.
//! Lang can also send Stream commands before it completes the activation, with
//! `Worker::submit_stream_commands`. The `manager` module runs the tasks, `marker` encodes the
//! History markers, and `runtimes` holds the Worker's Stream runtimes and settings.
//!
//! # Workflow Task
//!
//! Core completes a Workflow Task without waiting for the results of its appends. A pending
//! `FlushStream` keeps the Workflow Task open, like a running Local Activity. At the heartbeat,
//! Core completes the Workflow Task and forces a new one. Core also forces a new Workflow Task if
//! the run has an append that it couldn't send yet, such as one from a Workflow Task with only an
//! Update. When Workflow code ends the Workflow, Core sends that command without waiting for
//! pending appends. The run drops its pending appends, newest first, when it leaves the cache.
//!
//! # Pending append limit
//!
//! An append is pending from when the run queues it until it has a result. Before Core sends the
//! appends of a `Worker::submit_stream_commands` call or a completion, it checks
//! `max_pending_append_bytes` for each Store. If a Store has other pending appends, and the new
//! ones would put it over its limit, the run holds every unsent call of the activation and the
//! Workflow Task stays open. Core checks again after each Store result. If the run still holds the
//! calls at the heartbeat, Core fails the Workflow Task with `PendingStreamAppendsLimitExceeded`.
//! The retry repeats, under its own attempt, any append that Core already sent in the failed
//! Workflow Task. Core doesn't check the limit for the appends that replay queues, because their
//! Workflow Task already completed.
//!
//! # Markers
//!
//! A `core_stream_flush` marker records the result of one `FlushStream`. A marker with `seq` 0
//! records the state of one Stream at a Workflow Task completion. It has the watermark, which is
//! the `seq` up to which every append has a result, and the refusal that the next `FlushStream`
//! reports. Each marker also counts the appends to its Stream since the previous marker, and hashes
//! their `seq` values. With the count and the hash, replay fails as nondeterministic if Workflow
//! code added, removed or moved an append. Replay doesn't compare the Records.
//!
//! # `FlushStream` results
//!
//! A `FlushStream` reports the results of the earlier appends to its Stream that no previous
//! `FlushStream` reported. If the Store refused any of them, it fails with the first refusal.
//! Otherwise it returns the last offset that the Store returned for the run's appends to the
//! Stream. The run keeps only the first refusal of a Stream until a `FlushStream` reports it.
//!
//! If the oldest pending append has been the oldest for `outage_deadline`, the `FlushStream` fails
//! with an earlier refusal if there is one, or else with `StoreUnavailable`. The appends stay
//! pending, and the next `FlushStream` waits for them again. A refusal doesn't fail the Workflow
//! Task. Core logs a refusal that arrives while no `FlushStream` of its Stream waits for it.
//!
//! # Replay
//!
//! Replay doesn't call the Store. Lookahead passes the markers of each Workflow Task to
//! [`WorkflowStreamState::peeked`], which raises the watermarks. The run skips each replayed append
//! up to the watermark of its Stream. It delivers each replayed `FlushStream` result in the
//! activation that its marker records (see `activation_order`). When replay ends, the run queues a
//! call for each remaining command, in command order. Each append keeps the Producer attempt of the
//! Workflow Task that issued it, so its request id is the same as in the first run.

pub(super) mod manager;
pub(super) mod marker;
mod runtimes;

pub(crate) use manager::{StreamManager, StreamResolution};
pub(crate) use marker::{flush_job, marker_details, peeked_marker, seq_hash};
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
use prost::Message;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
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
        /// The Workflow Task that issued the append. It identifies the append's Producer.
        task: WorkflowTask,
    },
    /// A `FlushStream`, which waits in `flushes`.
    Flush(u32),
}

/// The run's appends to one Stream.
#[derive(Default)]
struct StreamProgress {
    /// The `seq` of the last append that Workflow code issued.
    issued: u32,
    /// The `seq` of each append that the run queued and that has no result yet, in order, with the
    /// encoded size of its Records.
    pending: VecDeque<(u32, usize)>,
    /// The `seq` of the last append with a result.
    resolved: u32,
    /// The highest watermark in the run's markers, including those that the server hasn't recorded
    /// yet.
    recorded: u32,
    /// The first refusal that no `FlushStream` reported yet, with the `seq` of its append. The run
    /// drops later refusals while it keeps this one.
    refusal: Option<(u32, StreamFailure)>,
    /// The last offset that the Store returned for the run's appends.
    last_offset: Option<Vec<u8>>,
    /// The `seq` of each append that no marker counts yet, in order.
    uncounted: VecDeque<u32>,
}

impl StreamProgress {
    /// Returns the `seq` up to which every append has a result.
    fn watermark(&self) -> u32 {
        self.resolved.max(self.recorded)
    }

    /// Returns true if a marker with `seq` 0 would add a higher watermark or uncounted appends to
    /// History.
    fn needs_marker(&self) -> bool {
        self.watermark() > self.recorded || !self.uncounted.is_empty()
    }

    /// Removes the uncounted appends up to `through`, and returns their number and `seq` hash for
    /// the marker that counts them.
    fn count_through(&mut self, through: u32) -> (u32, [u8; 8]) {
        let counted = self.uncounted.partition_point(|seq| *seq <= through);
        (counted as u32, seq_hash(self.uncounted.drain(..counted)))
    }

    /// Returns the state of the appends up to `through`, for a `FlushStream` after them.
    fn appends(&self, through: u32) -> Appends {
        let refusal = self.refusal.as_ref();
        let refusal = refusal.filter(|(appended, _)| *appended <= through);
        Appends {
            waits: self.pending.front().is_some_and(|(first, _)| *first <= through),
            refusal: refusal.map(|(_, failure)| failure.clone()),
            last_offset: self.last_offset.clone().unwrap_or_default(),
        }
    }
}

/// The state of the appends to a Stream up to the last one before a `FlushStream`.
struct Appends {
    /// Set if one of the appends has no result yet.
    waits: bool,
    /// The kept refusal of one of the appends, which the `FlushStream` reports.
    refusal: Option<StreamFailure>,
    /// The last offset that the Store returned for the run's appends to the Stream.
    last_offset: Vec<u8>,
}

/// A `FlushStream` until Workflow code receives its result.
struct Flush {
    stream: StreamRef,
    /// The `seq` of the last append to the Stream before the flush.
    appended_through: u32,
    state: FlushState,
}

enum FlushState {
    /// Waits for its result in History, or for replay to end.
    WaitsForHistory,
    /// Waits for the results of its appends.
    Pending,
    /// Has its result, with the data of its marker, for the next activation.
    Resolved(StreamFlushMarkerData),
    /// History has the result, for the activation that its marker records.
    Recorded(StreamFlushMarkerData),
}

impl Flush {
    fn is_for(&self, (store, id): &StreamKey) -> bool {
        self.stream.store == *store && self.stream.id == *id
    }

    /// Sets the result of flush `seq` from History. Fails as nondeterministic if History has a
    /// different Stream or Store for it, or a different last append before it.
    fn record(&mut self, seq: u32, data: StreamFlushMarkerData) -> Result<(), WFMachinesError> {
        // Only a cached run can reach this, after another attempt or Worker completed the Workflow
        // Task. Changed Workflow code can't, so fail the Workflow Task and replay the run.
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
    /// A command ended the Workflow. Core delivers no more results, and the pending calls continue
    /// until the run leaves the cache.
    Ended,
    /// The run stopped its Stream work. It queues no calls and delivers no results.
    Abandoned,
}

/// The Stream commands of one run. See the module docs.
pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// The run's Producer ids. Each append fills in the Workflow Task that issued it.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    /// The Workflow Task whose activations the run is processing, from its started event in
    /// History. A live append uses it for its Producer.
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
    streams: BTreeMap<StreamKey, StreamProgress>,
    /// Calls for the task, in command order, until the run sends them.
    calls: Vec<StreamCall>,
    /// The number of calls at the front of `calls` that replay queued. The run sends them without
    /// a check of `max_pending_append_bytes`.
    replayed: usize,
    /// Set while the run holds its unsent calls, to the Store that is over its
    /// `max_pending_append_bytes`.
    held_for: Option<String>,
    /// Maps `seq` to the result in History of a `FlushStream` that Workflow code hasn't issued yet.
    unmatched: HashMap<u32, StreamFlushMarkerData>,
    /// The `seq` of each `FlushStream` whose result replay delivered from History. Replay checks
    /// the count of its marker at the marker's event.
    delivered_from_history: BTreeSet<u32>,
}

impl WorkflowStreamState {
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
            streams: BTreeMap::new(),
            calls: vec![],
            replayed: 0,
            held_for: None,
            unmatched: HashMap::new(),
            delivered_from_history: BTreeSet::new(),
        }
    }

    pub(crate) fn history_task_started(&mut self, task: WorkflowTask) {
        self.history_task = Some(task);
    }

    /// Handles a new `AppendToStream` command. The run can't send a `held` append yet. It waits for
    /// a marker with its result, or for replay to end.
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
        // A repeated `seq` would give two appends one request id, and a Store would treat the
        // second as a retry of the first.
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
        progress.uncounted.push_back(seq);
        if held {
            // History has a result for this append.
            if seq <= progress.recorded {
                return Ok(());
            }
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

    /// Handles a new `FlushStream` command. A `held` flush waits for its result from History, or
    /// for replay to end. A result of this flush goes after the `local_results` Local Activity
    /// results that wait for the next activation.
    pub(crate) fn flush(
        &mut self,
        command: FlushStream,
        held: bool,
        local_results: u32,
    ) -> Result<(), WFMachinesError> {
        let seq = command.seq;
        let Some((stream, appended_through)) = self.checked_flush(command)? else {
            return Ok(());
        };
        let stream_key = key(&stream);
        let mut flush = Flush {
            stream,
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
        self.resolve_flushes(&stream_key, local_results, None);
        Ok(())
    }

    /// Checks a new `FlushStream` command, and returns its Stream and the `seq` of the last append
    /// to that Stream before it. Returns `None` once a command ended the Workflow or the run
    /// stopped its Stream work, which ignores the command.
    pub(crate) fn checked_flush(
        &mut self,
        command: FlushStream,
    ) -> Result<Option<(StreamRef, u32)>, WFMachinesError> {
        if self.work != Work::Running {
            return Ok(None);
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
        let appended_through = self.streams.entry(key(&stream)).or_default().issued;
        Ok(Some((stream, appended_through)))
    }

    /// Handles a report from the run's task about the appends to one Stream. See [`Self::flush`]
    /// for `local_results`.
    pub(crate) fn resolved(
        &mut self,
        resolution: StreamResolution,
        local_results: u32,
    ) -> Result<(), WFMachinesError> {
        let StreamResolution {
            stream, outcome, ..
        } = resolution;
        let (seq, result) = match outcome {
            Outcome::Resolved { seq, result } => (seq, result),
            Outcome::Outage(error) => {
                self.resolve_flushes(&stream, local_results, Some(&recorded(&error)));
                return Ok(());
            }
        };
        let Some(progress) = self.streams.get_mut(&stream) else {
            return Ok(());
        };
        if progress.pending.front().map(|(oldest, _)| *oldest) != Some(seq) {
            dbg_panic!("The task reported Stream append {seq}, which isn't the oldest pending one");
            return Ok(());
        }
        progress.pending.pop_front();
        progress.resolved = seq;
        match result {
            Ok(last_offset) => {
                // A Store may return no offset, and a flush returns the last one that it returned.
                if !last_offset.is_empty() {
                    progress.last_offset = Some(last_offset);
                }
            }
            Err(refused) if progress.refusal.is_none() => {
                let failure = recorded(&refused);
                // Only a `FlushStream` reports a refusal to Workflow code, so log one that no
                // `FlushStream` waits for.
                let mut flushes = self.flushes.values().filter(|flush| flush.is_for(&stream));
                if flushes.all(|flush| matches!(flush.state, FlushState::Resolved(_))) {
                    let (store, id) = &stream;
                    warn!(
                        run_id = %self.producer.run_id,
                        store = %store,
                        stream_id = %id,
                        seq,
                        reason = %failure.reason,
                        failure = %failure.message,
                        "The Store refused a Stream append that no FlushStream waits for. Its \
                         Records may be missing from the Stream, and the next FlushStream of the \
                         Stream reports the refusal."
                    );
                }
                progress.refusal = Some((seq, failure));
            }
            // The run keeps only the first refusal of a Stream.
            Err(_) => {}
        }
        self.resolve_flushes(&stream, local_results, None);
        Ok(())
    }

    /// Resolves each pending `FlushStream` of `stream` whose appends all have a result. An `outage`
    /// resolves every pending `FlushStream` of `stream`, and fails those that wait for an append.
    fn resolve_flushes(
        &mut self,
        stream: &StreamKey,
        local_results: u32,
        outage: Option<&StreamFailure>,
    ) {
        let mut position = local_results.saturating_add(self.waiting_results() as u32);
        let Some(progress) = self.streams.get_mut(stream) else {
            return;
        };
        for (seq, flush) in &mut self.flushes {
            if !flush.is_for(stream) || !matches!(flush.state, FlushState::Pending) {
                continue;
            }
            let appends = progress.appends(flush.appended_through);
            // A later `FlushStream` of the Stream waits for the same append.
            if appends.waits && outage.is_none() {
                break;
            }
            if appends.refusal.is_some() {
                progress.refusal = None;
            }
            // The refusal is of an append before the oldest pending one, so the flush reports it
            // and not the outage.
            let result = match (appends.refusal, outage) {
                (Some(failure), _) => stream_flush_marker_data::Result::Failure(failure),
                (None, Some(outage)) if appends.waits => {
                    stream_flush_marker_data::Result::Failure(outage.clone())
                }
                (None, _) => stream_flush_marker_data::Result::Flushed(StreamFlushOffset {
                    last_offset: appends.last_offset,
                }),
            };
            flush.state = FlushState::Resolved(StreamFlushMarkerData {
                seq: *seq,
                stream_id: flush.stream.id.clone(),
                store: flush.stream.store.clone(),
                activation_index: 0,
                activation_sub_index: position,
                result: Some(result),
                appended_through: flush.appended_through,
                refusals: vec![],
                count: None,
                seq_hash: vec![],
            });
            position = position.saturating_add(1);
        }
    }

    /// Returns the number of live results that wait for the next activation.
    pub(in crate::worker::workflow) fn waiting_results(&self) -> usize {
        let resolved = self.flushes.values();
        resolved
            .filter(|flush| matches!(flush.state, FlushState::Resolved(_)))
            .count()
    }

    /// Returns true if the activation with index `activation` has a `FlushStream` result to
    /// deliver.
    pub(in crate::worker::workflow) fn has_jobs(&self, activation: u64) -> bool {
        self.work == Work::Running
            && self.flushes.values().any(|flush| match &flush.state {
                FlushState::Resolved(_) => true,
                FlushState::Recorded(data) => data.activation_index <= activation,
                FlushState::WaitsForHistory | FlushState::Pending => false,
            })
    }

    /// Takes the `FlushStream` results for the activation with index `activation`, in `seq` order,
    /// as the data of their markers.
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
            let progress = self.streams.entry(key(&flush.stream)).or_default();
            let data = match flush.state {
                FlushState::Resolved(data) => {
                    let (count, seq_hash) = progress.count_through(data.appended_through);
                    StreamFlushMarkerData {
                        activation_index: activation,
                        count: Some(count),
                        seq_hash: seq_hash.to_vec(),
                        ..data
                    }
                }
                FlushState::Recorded(data) if data.activation_index <= activation => {
                    self.delivered_from_history.insert(seq);
                    // In the first run, this flush reported the refusal.
                    let kept = progress.refusal.as_ref();
                    if kept.is_some_and(|(appended, _)| *appended <= data.appended_through) {
                        progress.refusal = None;
                    }
                    data
                }
                state => {
                    self.flushes.insert(seq, Flush { state, ..flush });
                    continue;
                }
            };
            // A `FlushStream` that failed can have pending appends before it, and its marker has no
            // offset. The marker with `seq` 0 of the completion records the watermark and offset.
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

    /// Handles a marker found during History lookahead. A marker with a `flushed` result raises the
    /// watermark of its Stream, drops the waiting appends up to it, and restores the last offset. A
    /// `FlushStream` result goes to its flush, or waits in `unmatched` until Workflow code issues
    /// that flush.
    pub(crate) fn peeked(&mut self, data: StreamFlushMarkerData) -> Result<(), WFMachinesError> {
        let progress = self
            .streams
            .entry((data.store.clone(), data.stream_id.clone()))
            .or_default();
        // A `FlushStream` that failed in an outage has pending appends before it, so only a
        // `flushed` marker has a watermark.
        if let Some(stream_flush_marker_data::Result::Flushed(flushed)) = &data.result {
            progress.recorded = progress.recorded.max(data.appended_through);
            if !flushed.last_offset.is_empty() {
                progress.last_offset = Some(flushed.last_offset.clone());
            }
        }
        let recorded = progress.recorded;
        // Replay doesn't send these appends, so drop their bodies now.
        self.waiting.retain(|waiting| match waiting {
            Waiting::Append { seq, stream, .. } => {
                *seq > recorded || stream.store != data.store || stream.id != data.stream_id
            }
            Waiting::Flush(_) => true,
        });
        let seq = data.seq;
        if seq == 0 {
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

    /// Queues a call for each waiting command, in command order, once replay ends. See
    /// [`Self::flush`] for `local_results`.
    pub(crate) fn start_unrecorded_operations(
        &mut self,
        local_results: u32,
    ) -> Result<(), WFMachinesError> {
        let queued = self.calls.len();
        for waiting in mem::take(&mut self.waiting) {
            match waiting {
                Waiting::Append {
                    seq,
                    stream,
                    bodies,
                    task,
                } => {
                    self.live_task(&stream, || format!("Stream append {seq}"))?;
                    self.push_append(seq, stream, bodies, task);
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
                    self.resolve_flushes(&stream, local_results, None);
                }
            }
        }
        // If the run already holds unsent calls, these calls queue after them and wait for the same
        // limit check.
        if self.replayed == queued {
            self.replayed = self.calls.len();
        }
        Ok(())
    }

    /// Stops the deliveries when a command ends the Workflow. Drops each `FlushStream` result that
    /// Workflow code hasn't received, and logs the failures among them.
    pub(crate) fn end_workflow(&mut self) {
        if self.work != Work::Running {
            return;
        }
        self.work = Work::Ended;
        // Only the first pending `FlushStream` of a Stream would report its refusal.
        let mut reported = BTreeSet::new();
        for (seq, flush) in mem::take(&mut self.flushes) {
            let failure = match flush.state {
                FlushState::Resolved(data) => match data.result {
                    Some(stream_flush_marker_data::Result::Failure(failure)) => Some(failure),
                    _ => None,
                },
                FlushState::Pending => {
                    let stream = key(&flush.stream);
                    let progress = self.streams.get(&stream);
                    let refusal = progress.and_then(|progress| progress.refusal.as_ref());
                    let refusal = refusal.filter(|(appended, _)| {
                        *appended <= flush.appended_through && reported.insert(stream.clone())
                    });
                    refusal.map(|(_, failure)| failure.clone())
                }
                FlushState::WaitsForHistory | FlushState::Recorded(_) => None,
            };
            if let Some(failure) = failure {
                warn!(
                    run_id = %self.producer.run_id,
                    store = %flush.stream.store,
                    stream_id = %flush.stream.id,
                    flush = seq,
                    reason = %failure.reason,
                    failure = %failure.message,
                    "The Workflow ended before it received the failure of a FlushStream. The \
                     Records of the appends before that FlushStream may be missing from the Stream."
                );
            }
        }
        self.unmatched.clear();
        self.waiting
            .retain(|waiting| matches!(waiting, Waiting::Append { .. }));
    }

    /// Stops the Stream work of a run that is broken or whose Workflow Task failed.
    pub(crate) fn abandon(&mut self) {
        self.work = Work::Abandoned;
        self.waiting.clear();
        self.flushes.clear();
        self.streams.clear();
        self.calls.clear();
        self.replayed = 0;
        self.held_for = None;
        self.unmatched.clear();
        self.delivered_from_history.clear();
    }

    /// Returns the number of pending `FlushStream` commands, plus one while the run holds appends
    /// for `max_pending_append_bytes`. Each keeps the Workflow Task open, and a pending append
    /// doesn't.
    pub(crate) fn outstanding(&self) -> usize {
        let flushes = self.flushes.values();
        let pending = flushes.filter(|flush| matches!(flush.state, FlushState::Pending));
        pending.count() + usize::from(self.holding_store().is_some())
    }

    /// Returns the Store that is over its `max_pending_append_bytes` while the run holds appends.
    /// After the Workflow ends, Core doesn't wait for held appends.
    fn holding_store(&self) -> Option<&str> {
        let held_for = self.held_for.as_deref();
        held_for.filter(|_| self.work == Work::Running)
    }

    /// Returns the failure of a Workflow Task that still holds appends for
    /// `max_pending_append_bytes` at its heartbeat.
    pub(crate) fn limit_failure(&self) -> Option<WFMachinesError> {
        let store = self.holding_store()?;
        let limit = self.runtimes.settings(store).max_pending_append_bytes;
        Some(WFMachinesError::StreamAppendLimit(format!(
            "The Stream appends of this Workflow Task would take the pending appends of the run \
             to Store `{store}` past max_pending_append_bytes ({limit}), and the Store didn't make \
             room by the Workflow Task heartbeat. Core sent none of the appends that it held."
        )))
    }

    pub(crate) fn pending_appends(&self) -> usize {
        let streams = self.streams.values();
        streams.map(|progress| progress.pending.len()).sum()
    }

    /// Returns true while Workflow code waits for a `FlushStream` result, or while an append waits
    /// for a Workflow Task that can call the Store. A completion then has to force a new Workflow
    /// Task.
    pub(crate) fn needs_next_task(&self) -> bool {
        let mut waiting = self.waiting.iter();
        self.work == Work::Running
            && (!self.flushes.is_empty()
                || waiting.any(|waiting| matches!(waiting, Waiting::Append { .. })))
    }

    /// Returns the index of the first activation with a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        let recorded = self
            .flushes
            .values()
            .filter_map(|flush| match &flush.state {
                FlushState::Recorded(data) => Some(data.activation_index),
                FlushState::WaitsForHistory | FlushState::Pending | FlushState::Resolved(_) => None,
            });
        recorded.min()
    }

    /// Returns true if a completion needs a marker with `seq` 0. The completion that ends the
    /// Workflow records them too, so History shows which of the last appends have a result.
    pub(crate) fn needs_completion_markers(&self) -> bool {
        self.work != Work::Abandoned && self.streams.values().any(StreamProgress::needs_marker)
    }

    /// Takes the markers with `seq` 0 of a completion, one for each Stream that needs one.
    pub(crate) fn take_completion_markers(&mut self) -> Vec<StreamFlushMarkerData> {
        if self.work == Work::Abandoned {
            return vec![];
        }
        let mut markers = vec![];
        for ((store, id), progress) in &mut self.streams {
            if progress.needs_marker() {
                progress.recorded = progress.watermark();
                let flushed = StreamFlushOffset {
                    last_offset: progress.last_offset.clone().unwrap_or_default(),
                };
                let (count, seq_hash) = progress.count_through(u32::MAX);
                let refusals = progress.refusal.iter();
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
                    count: Some(count),
                    seq_hash: seq_hash.to_vec(),
                });
            }
        }
        markers
    }

    /// Checks a marker in History that this run didn't send, at the marker's event. Fails as
    /// nondeterministic if the replayed appends don't match its watermark, count or `seq` hash. A
    /// marker with `seq` 0 also restores the refusal of its Stream.
    pub(crate) fn history_marker(
        &mut self,
        data: &StreamFlushMarkerData,
    ) -> Result<(), WFMachinesError> {
        let delivered = self.delivered_from_history.remove(&data.seq);
        if self.work == Work::Abandoned || (data.seq != 0 && !delivered) {
            return Ok(());
        }
        let stream = (data.store.clone(), data.stream_id.clone());
        let progress = self.streams.entry(stream).or_default();
        // Changed Workflow code moved or removed an append that has a result in History.
        if data.seq == 0 && progress.issued < data.appended_through {
            return Err(WFMachinesError::Nondeterminism(format!(
                "The last append of Workflow code to Stream `{}` is {}, and History has results \
                 for the appends to that Stream up to {}",
                data.stream_id, progress.issued, data.appended_through
            )));
        }
        let (through, marker) = match data.seq {
            0 => (u32::MAX, "the Workflow Task completion".to_string()),
            seq => (data.appended_through, format!("Stream flush {seq}")),
        };
        let (counted, hashed) = progress.count_through(through);
        if let Some(count) = data.count
            && counted != count
        {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Workflow code issued {counted} appends to Stream `{}` before the marker of \
                 {marker}, and History has {count}",
                data.stream_id
            )));
        }
        if !data.seq_hash.is_empty() && data.seq_hash != hashed {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Workflow code sent other appends to Stream `{}` than History has in the marker of \
                 {marker}",
                data.stream_id
            )));
        }
        // Lookahead would be too early to restore the refusal. A `FlushStream` that failed in an
        // outage can come before this marker, and replay delivers its result before this event.
        if data.seq == 0 {
            let mut refusals = data.refusals.iter();
            progress.refusal =
                refusals.find_map(|refusal| Some((refusal.seq, refusal.failure.clone()?)));
        }
        Ok(())
    }

    /// Fails as nondeterministic if the replayed Workflow code issued an append that no marker in
    /// History counts. Call it once the run has the events of each earlier completion, whose
    /// markers count every append before it.
    pub(crate) fn appends_are_counted(&self) -> Result<(), WFMachinesError> {
        for ((_, id), progress) in &self.streams {
            if let Some(seq) = progress.uncounted.front() {
                return Err(WFMachinesError::Nondeterminism(format!(
                    "Workflow code issued append {seq} to Stream `{id}` in a Workflow Task whose \
                     markers in History don't count it"
                )));
            }
        }
        Ok(())
    }

    /// Takes the calls to send to the task now, in command order. The run holds the calls that
    /// replay didn't queue while a Store is over its `max_pending_append_bytes`. It receives Store
    /// results only between activations, so the later calls of an activation wait too.
    pub(crate) fn take_calls(&mut self) -> Vec<StreamCall> {
        let mut calls: Vec<_> = self.calls.drain(..self.replayed).collect();
        self.replayed = 0;
        self.held_for = self.over_limit();
        if self.held_for.is_none() {
            calls.append(&mut self.calls);
        }
        calls
    }

    /// Returns a Store that the unsent appends in `calls` would put over its
    /// `max_pending_append_bytes`. A Store with no other pending append isn't over its limit, so a
    /// run can make progress with any limit.
    fn over_limit(&self) -> Option<String> {
        let mut unsent: BTreeMap<&str, usize> = BTreeMap::new();
        for call in &self.calls {
            if let StreamCall::Append {
                stream: (store, _), ..
            } = call
            {
                *unsent.entry(store).or_default() += 1;
            }
        }
        unsent.into_iter().find_map(|(store, unsent)| {
            let streams = self.streams.iter().filter(|((name, _), _)| name == store);
            let pending: Vec<_> = streams
                .flat_map(|(_, progress)| &progress.pending)
                .collect();
            let bytes: usize = pending.iter().map(|(_, bytes)| bytes).sum();
            let limit = self.runtimes.settings(store).max_pending_append_bytes;
            (pending.len() > unsent && bytes > limit).then(|| store.to_string())
        })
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
        let bytes = request.records.iter().map(Message::encoded_len).sum();
        self.streams
            .entry(stream.clone())
            .or_default()
            .pending
            .push_back((seq, bytes));
        self.calls.push(StreamCall::Append {
            stream,
            seq,
            request,
            request_id,
        });
    }

    /// Returns the Workflow Task of a live command, for the Producer of its append. Fails if the
    /// Worker has no runtime for the Store.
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

/// Returns the Stream of a command, or an error if it has none or its id isn't valid.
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
    /// The started event id of the last completed Workflow Task. Every attempt of a Workflow Task
    /// shares it, so their appends have one Producer.
    pub(super) workflow_task_id: i64,
    pub(super) attempt: WorkflowTaskAttempt,
}

/// A Worker's Stream manager, scoped to one run, and the task that calls the Store for the run.
pub(super) struct RunStreams {
    manager: Arc<StreamManager>,
    run_id: String,
    /// The run's tokio task, from the run's first call until the run stops its Stream work.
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

    /// Sends `calls` to the task of the run, in order, and starts the task at the first call.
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

    /// Stops the task, which drops the pending calls.
    pub(super) fn close(&mut self) {
        self.calls = None;
    }

    /// Returns true if `resolution` comes from the current task of the run.
    pub(super) fn is_current(&self, resolution: &StreamResolution) -> bool {
        self.calls
            .as_ref()
            .is_some_and(|calls| calls.id() == resolution.task)
    }

    /// Returns true if the run's task ended while the run still uses it. Only a bug in Core can end
    /// it, and then no pending append of the run receives a result.
    pub(super) fn task_ended(&self) -> bool {
        self.calls
            .as_ref()
            .is_some_and(|calls| calls.task.is_finished())
    }

    /// Sends the run a heartbeat timeout at `deadline`, for a Worker with no Local Activity
    /// manager. Call it on the thread that drives the runs.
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
    /// Returns the Workflow Task attempt whose started event is `started_event_id`, after the last
    /// completed Workflow Task started at `previous_started_event_id`. These events have the values
    /// that the server gave in the poll of that attempt.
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

/// Maximum length in bytes of a failure message in a marker. A Store can return an error message
/// of any size.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Returns true if `error` is a Store outage, which a retry may resolve.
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

/// Builds the failure that Workflow code receives for `recorded`. It uses only the fields in the
/// marker, so replay gives the same failure as the first run.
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
    use crate::worker::workflow::{LocalResolution, LocalResolutionMsg};
    use futures_util::future::BoxFuture;
    use prost::Message;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::time::Duration;
    use temporalio_streams::{
        AppendError, CreateError, DescribeError, ReadError, StreamRuntime, StreamStore,
        proto::{
            AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
            DescribeStreamRequest, DescribeStreamResponse, ReadRecordsRequest, ReadRecordsResponse,
            StreamErrorDetails,
        },
        record::StoreLimits,
    };
    use tokio::sync::mpsc;

    /// The state of a live run, in Workflow Task 1.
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
    // the first run. A long message is cut on a character boundary.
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

    /// A Store that writes its appends one at a time, in call order, and takes `each` for each one.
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
            // The lock serves the calls in call order.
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
    // `outage_deadline` of 100 ms, because each result restarts the deadline. When each takes
    // 150 ms, the waiting `FlushStream` fails during the first one, and the Store still writes all
    // ten.
    #[tokio::test(start_paused = true)]
    async fn the_outage_deadline_restarts_at_each_result() {
        for (each, failed) in [
            (Duration::from_millis(40), false),
            (Duration::from_millis(150), true),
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
                let report = next_report(&mut local_rx).await;
                if let Outcome::Resolved { seq, result } = &report.outcome {
                    results.push((*seq, result.is_ok()));
                }
                state.resolved(report, 0).unwrap();
            }
            let written = Vec::from_iter((1..=10).map(|seq| (seq, true)));
            assert_eq!(results, written, "{each:?}");
            let [result] = &state.take_results(1)[..] else {
                panic!("{each:?}: `FlushStream` 1 has no result");
            };
            let failure = matches!(
                result.result,
                Some(stream_flush_marker_data::Result::Failure(_))
            );
            assert_eq!(failure, failed, "{each:?}");
        }
    }
}
