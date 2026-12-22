//! Handles the `AppendToStream` and `FlushStream` commands of Workflow code.
//!
//! [`WorkflowStreamState`] turns the commands of a run into calls, in command order, and
//! [`RunStreams`] sends the calls to the run's tokio task. The task calls the Store for each append
//! immediately, and sends each result back to the run as a local input. A `FlushStream` doesn't
//! call the Store. Its state machine, `StreamFlushMachine`, resolves once every earlier append to
//! its Stream has a result, like a Local Activity. Lang can also send Stream commands before it
//! completes the activation, with `Worker::submit_stream_commands`. The `manager` module runs the
//! tasks, `marker` encodes the History markers, and `runtimes` holds the Worker's Stream runtimes
//! and settings.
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
//! code added, removed or moved an append. Replay doesn't compare the Records. `StreamFlushMachine`
//! issues the marker of a `FlushStream`, and `StreamMarkerMachine` a marker with `seq` 0.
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
//! call for each remaining append, in command order, and then for each `FlushStream` that still
//! waits. Each append keeps the Producer attempt of the Workflow Task that issued it, so its
//! request id is the same as in the first run.

pub(super) mod manager;
pub(super) mod marker;
mod runtimes;

pub(crate) use manager::{StreamManager, StreamResolution};
#[cfg(test)]
pub(crate) use marker::marker_details;
pub(crate) use marker::{flush_job, peeked_marker, record_marker, seq_hash};
pub use runtimes::{StreamRuntimes, StreamRuntimesError, StreamSettings};

use crate::{
    abstractions::dbg_panic,
    worker::workflow::{
        RunBasics, WFMachinesError,
        activation_order::LocalResultSlot,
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
pub(in crate::worker::workflow) type StreamKey = (String, String);

/// An append that waits for replay to end.
struct Waiting {
    seq: u32,
    stream: StreamRef,
    bodies: Vec<Payload>,
    /// The Workflow Task that issued the append. It identifies the append's Producer.
    task: WorkflowTask,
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

    /// Returns the number and `seq` hash of the uncounted appends up to `through`, without
    /// removing them.
    fn counted(&self, through: u32) -> (u32, [u8; 8]) {
        let counted = self.uncounted.partition_point(|seq| *seq <= through);
        (
            counted as u32,
            seq_hash(self.uncounted.range(..counted).copied()),
        )
    }
}

/// The state of the appends to a Stream up to the last one before a `FlushStream`.
pub(in crate::worker::workflow) struct Appends {
    /// Set if one of the appends has no result yet.
    pub(in crate::worker::workflow) waits: bool,
    /// The kept refusal of one of the appends, which the `FlushStream` reports.
    pub(in crate::worker::workflow) refusal: Option<StreamFailure>,
    /// The last offset that the Store returned for the run's appends to the Stream.
    pub(in crate::worker::workflow) last_offset: Vec<u8>,
    /// The outage that the Store reported for the Stream, if any.
    pub(in crate::worker::workflow) outage: Option<StreamFailure>,
    /// The number and `seq` hash of the appends that the marker of the `FlushStream` counts.
    pub(in crate::worker::workflow) count: u32,
    pub(in crate::worker::workflow) seq_hash: [u8; 8],
    /// Where Workflow code receives the result, if the `FlushStream` resolves.
    pub(in crate::worker::workflow) slot: LocalResultSlot,
}

/// The replayed appends to a Stream that a marker with `seq` 0 in History checks.
#[derive(Debug, Clone)]
pub(in crate::worker::workflow) struct ReplayedAppends {
    /// The `seq` of the last append to the Stream.
    pub(in crate::worker::workflow) issued: u32,
    /// The number and `seq` hash of the appends that the marker counts.
    pub(in crate::worker::workflow) count: u32,
    pub(in crate::worker::workflow) seq_hash: [u8; 8],
}

/// A change to the Stream state of a run, from the state machine of a Stream command.
#[derive(Debug)]
pub(in crate::worker::workflow) enum StreamEffect {
    /// A `FlushStream` waits for the appends to its Stream up to `through`. A flush that `replayed`
    /// held goes with the calls that replay queued.
    FlushWaits {
        seq: u32,
        stream: StreamRef,
        through: u32,
        replayed: bool,
    },
    /// A `FlushStream` received its result, which covers the appends to `stream` up to `through`.
    FlushResolved {
        stream: StreamKey,
        through: u32,
        flushed: bool,
    },
    /// A marker with `seq` 0 in History keeps `refusal` for `stream`.
    RefusalRestored {
        stream: StreamKey,
        refusal: Option<(u32, StreamFailure)>,
    },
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
    /// Appends that wait for replay to end, in command order.
    waiting: Vec<Waiting>,
    streams: BTreeMap<StreamKey, StreamProgress>,
    /// Calls for the task, in command order, until the run sends them.
    calls: Vec<StreamCall>,
    /// The number of calls at the front of `calls` that replay queued. The run sends them without
    /// a check of `max_pending_append_bytes`.
    replayed: usize,
    /// Set while the run holds its unsent calls, to the Store that is over its
    /// `max_pending_append_bytes`.
    held_for: Option<String>,
    /// Maps `seq` to the result in History of a `FlushStream`, until replay hands it to the flush.
    peeked_flushes: BTreeMap<u32, StreamFlushMarkerData>,
    /// Maps the event id of each marker with `seq` 0 that lookahead found to its data, until
    /// replay creates its machine.
    peeked_markers: BTreeMap<i64, StreamFlushMarkerData>,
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
            streams: BTreeMap::new(),
            calls: vec![],
            replayed: 0,
            held_for: None,
            peeked_flushes: BTreeMap::new(),
            peeked_markers: BTreeMap::new(),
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
            self.waiting.push(Waiting {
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

    /// Handles a report from the run's task about the appends to one Stream. Returns that Stream,
    /// and its outage if the report is one. `flush_waits` says if a `FlushStream` of a Stream
    /// waits for its result.
    pub(crate) fn resolved(
        &mut self,
        resolution: StreamResolution,
        flush_waits: impl Fn(&StreamKey) -> bool,
    ) -> Option<(StreamKey, Option<StreamFailure>)> {
        let StreamResolution {
            stream, outcome, ..
        } = resolution;
        let (seq, result) = match outcome {
            Outcome::Resolved { seq, result } => (seq, result),
            Outcome::Outage(error) => return Some((stream, Some(recorded(&error)))),
        };
        let progress = self.streams.get_mut(&stream)?;
        if progress.pending.front().map(|(oldest, _)| *oldest) != Some(seq) {
            dbg_panic!("The task reported Stream append {seq}, which isn't the oldest pending one");
            return None;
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
                if !flush_waits(&stream) {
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
        Some((stream, None))
    }

    /// Returns the state of the appends to `stream` up to `through`, for a `FlushStream` after
    /// them that would receive its result at `slot`.
    pub(in crate::worker::workflow) fn appends(
        &self,
        stream: &StreamKey,
        through: u32,
        outage: Option<&StreamFailure>,
        slot: LocalResultSlot,
    ) -> Appends {
        let none = StreamProgress::default();
        let progress = self.streams.get(stream).unwrap_or(&none);
        let refusal = progress.refusal.as_ref();
        let refusal = refusal.filter(|(appended, _)| *appended <= through);
        let (count, seq_hash) = progress.counted(through);
        Appends {
            waits: progress
                .pending
                .front()
                .is_some_and(|(first, _)| *first <= through),
            refusal: refusal.map(|(_, failure)| failure.clone()),
            last_offset: progress.last_offset.clone().unwrap_or_default(),
            outage: outage.cloned(),
            count,
            seq_hash,
            slot,
        }
    }

    /// Returns the number and `seq` hash of the uncounted appends to `stream` up to `through`.
    pub(in crate::worker::workflow) fn counted(
        &self,
        stream: &StreamKey,
        through: u32,
    ) -> (u32, [u8; 8]) {
        self.streams
            .get(stream)
            .map_or((0, seq_hash([])), |progress| progress.counted(through))
    }

    /// Applies a change from the state machine of a Stream command.
    pub(in crate::worker::workflow) fn apply(
        &mut self,
        effect: StreamEffect,
    ) -> Result<(), WFMachinesError> {
        match effect {
            StreamEffect::FlushWaits {
                seq,
                stream,
                through,
                replayed,
            } => {
                self.live_task(&stream, || format!("Stream flush {seq}"))?;
                // If the run already holds unsent calls, this call queues after them and waits for
                // the same limit check.
                let unchecked = replayed && self.replayed == self.calls.len();
                let stream = key(&stream);
                self.calls.push(StreamCall::FlushWaits { stream, through });
                if unchecked {
                    self.replayed = self.calls.len();
                }
            }
            StreamEffect::FlushResolved {
                stream,
                through,
                flushed,
            } => {
                let progress = self.streams.entry(stream).or_default();
                progress.count_through(through);
                // The flush reported this refusal.
                let refusal = progress.refusal.as_ref();
                if refusal.is_some_and(|(appended, _)| *appended <= through) {
                    progress.refusal = None;
                }
                // A `FlushStream` that failed can have pending appends before it, and its marker
                // has no offset. The marker with `seq` 0 of the completion records the watermark
                // and offset.
                if flushed {
                    progress.recorded = progress.recorded.max(through);
                }
            }
            StreamEffect::RefusalRestored { stream, refusal } => {
                self.streams.entry(stream).or_default().refusal = refusal;
            }
        }
        Ok(())
    }

    /// Handles a marker found during History lookahead. A marker with a `flushed` result raises the
    /// watermark of its Stream, drops the waiting appends up to it, and restores the last offset. A
    /// `FlushStream` result waits until replay hands it to its flush, and a marker with `seq` 0 at
    /// event `event_id` waits until replay creates its machine.
    pub(crate) fn peeked(&mut self, event_id: i64, data: StreamFlushMarkerData) {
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
        self.waiting.retain(|Waiting { seq, stream, .. }| {
            *seq > recorded || stream.store != data.store || stream.id != data.stream_id
        });
        if data.seq != 0 {
            self.peeked_flushes.insert(data.seq, data);
        } else {
            self.peeked_markers.insert(event_id, data);
        }
    }

    /// Takes the markers with `seq` 0 that lookahead found among the events after `after` up to
    /// `through`, in event order, with the replayed appends that each one checks. An abandoned run
    /// has no appends to check.
    pub(in crate::worker::workflow) fn take_peeked_markers(
        &mut self,
        after: i64,
        through: i64,
    ) -> Vec<(StreamFlushMarkerData, Option<ReplayedAppends>)> {
        // A marker whose event the run already applied needs no machine.
        self.peeked_markers.retain(|event_id, _| *event_id > after);
        let later = self.peeked_markers.split_off(&(through + 1));
        let markers = mem::replace(&mut self.peeked_markers, later);
        let markers = markers.into_values().map(|data| {
            let replayed = (self.work != Work::Abandoned).then(|| {
                let stream = (data.store.clone(), data.stream_id.clone());
                let progress = self.streams.entry(stream).or_default();
                let (count, seq_hash) = progress.count_through(u32::MAX);
                ReplayedAppends {
                    issued: progress.issued,
                    count,
                    seq_hash,
                }
            });
            (data, replayed)
        });
        markers.collect()
    }

    /// Returns true if lookahead found the result of `FlushStream` `seq` in History.
    pub(in crate::worker::workflow) fn has_peeked_flush(&self, seq: u32) -> bool {
        self.peeked_flushes.contains_key(&seq)
    }

    /// Takes the results from History of the issued `FlushStream` commands that Workflow code
    /// receives by the activation with index `activation`, in `seq` order.
    pub(in crate::worker::workflow) fn take_due_flushes(
        &mut self,
        activation: u64,
    ) -> Vec<StreamFlushMarkerData> {
        let due: Vec<u32> = self
            .peeked_flushes
            .range(..=self.last_flush)
            .filter(|(_, data)| data.activation_index <= activation)
            .map(|(seq, _)| *seq)
            .collect();
        let due = due.iter();
        due.filter_map(|seq| self.peeked_flushes.remove(seq))
            .collect()
    }

    /// Queues a call for each waiting append, in command order, once replay ends.
    pub(crate) fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
        let queued = self.calls.len();
        for Waiting {
            seq,
            stream,
            bodies,
            task,
        } in mem::take(&mut self.waiting)
        {
            self.live_task(&stream, || format!("Stream append {seq}"))?;
            self.push_append(seq, stream, bodies, task);
        }
        // If the run already holds unsent calls, these calls queue after them and wait for the same
        // limit check.
        if self.replayed == queued {
            self.replayed = self.calls.len();
        }
        Ok(())
    }

    /// Stops the Stream work of Workflow code when a command ends the Workflow. Logs the refusal
    /// that one of the `waiting` flushes would report, given as (`seq`, Stream, `appended_through`)
    /// in `seq` order.
    pub(crate) fn end_workflow(&mut self, waiting: Vec<(u32, StreamRef, u32)>) {
        if self.work != Work::Running {
            return;
        }
        self.work = Work::Ended;
        // Only the first pending `FlushStream` of a Stream would report its refusal.
        let mut reported = BTreeSet::new();
        for (seq, stream, appended_through) in waiting {
            let progress = self.streams.get(&key(&stream));
            let refusal = progress.and_then(|progress| progress.refusal.as_ref());
            let refusal = refusal.filter(|(appended, _)| {
                *appended <= appended_through && reported.insert(key(&stream))
            });
            if let Some((_, failure)) = refusal {
                warn!(
                    run_id = %self.producer.run_id,
                    store = %stream.store,
                    stream_id = %stream.id,
                    flush = seq,
                    reason = %failure.reason,
                    failure = %failure.message,
                    "The Workflow ended before it received the failure of a FlushStream. The \
                     Records of the appends before that FlushStream may be missing from the Stream."
                );
            }
        }
        self.peeked_flushes.clear();
    }

    /// Stops the Stream work of a run that is broken or whose Workflow Task failed.
    pub(crate) fn abandon(&mut self) {
        self.work = Work::Abandoned;
        self.waiting.clear();
        self.streams.clear();
        self.calls.clear();
        self.replayed = 0;
        self.held_for = None;
        self.peeked_flushes.clear();
    }

    /// Returns 1 while the run holds appends for `max_pending_append_bytes`, and 0 otherwise. The
    /// hold keeps the Workflow Task open, and a pending append doesn't.
    pub(crate) fn outstanding(&self) -> usize {
        usize::from(self.holding_store().is_some())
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

    /// Returns true while an append waits for a Workflow Task that can call the Store. A completion
    /// then has to force a new Workflow Task.
    pub(crate) fn needs_next_task(&self) -> bool {
        self.work == Work::Running && !self.waiting.is_empty()
    }

    /// Returns the index of the first activation with a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        let issued = self.peeked_flushes.range(..=self.last_flush);
        issued.map(|(_, data)| data.activation_index).min()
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

pub(in crate::worker::workflow) fn key(stream: &StreamRef) -> StreamKey {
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
}
