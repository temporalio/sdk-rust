//! Handles the `AppendToStream` and `FlushStream` commands of Workflow code.
//!
//! - For an `AppendToStream`, Core queues the append, and Workflow code doesn't wait for the
//!   result. The Store writes the appends of a run to a Stream in order (see "Order and refusals"
//!   below). The append has no separate History event, but a `core_stream_flush` marker counts it
//!   (see "Markers" below).
//! - A `FlushStream` waits until the Store wrote the appends before it to its Stream. It fails if
//!   the Store refuses the oldest pending one, or doesn't respond to it in time. Its state machine,
//!   `StreamFlushMachine`, works like the one of a Local Activity.
//!
//! Lang can send both commands before it completes the activation, with
//! `Worker::submit_stream_commands`.
//!
//! Both commands need a run with Workflow Task chunking off. If it's on, Core fails the Workflow
//! Task (see `arch_docs/workflow_task_chunking.md`).
//!
//! The commands that read a Stream have their docs in `reads`. The rest of these docs is about
//! appends.
//!
//! The module has these parts:
//!
//! - [`WorkflowStreamState`] keeps the Stream state of one run. It turns the run's commands into
//!   calls, in command order.
//! - [`RunStreams`] sends the calls to the run's tokio task.
//! - `manager` runs that task. The task calls the Store, and sends each result back to the run.
//! - `marker` encodes the History markers.
//! - `runtimes` holds the Worker's Stream runtimes and settings.
//! - `reads`, `replay` and `notifier` are for the reads of Workflow code.
//!
//! # Workflow Task
//!
//! Core completes a Workflow Task without waiting for the results of its appends. If the Store
//! refuses an append, Core doesn't fail the Workflow Task. If an append isn't valid, for example
//! it has no Record or it is over the `StoreLimits` of its Store, Core fails the Workflow Task
//! and doesn't call the Store.
//!
//! If Core rejects a Stream command, it fails the Workflow Task with the cause `StreamFailure`.
//! The failure message gives the reason.
//!
//! A pending `FlushStream` keeps the Workflow Task open, like a running Local Activity. At the
//! Workflow Task heartbeat, Core completes the Workflow Task and forces a new one.
//!
//! If a Workflow Task has only an Update and Workflow code rejects the Update, Core can't call the
//! Store in that Workflow Task. If the run still has an append to send after a replay, Core forces
//! a new Workflow Task and sends the append there.
//!
//! When a command ends the Workflow, Core sends the command without waiting for pending appends, so
//! their Records may be missing from the Stream. If Workflow code needs the Records in the Stream,
//! it waits for a `FlushStream` first.
//!
//! When the run leaves the cache, it drops its pending appends. If Core loads the run again, it
//! sends them after the replay (see "Replay" below).
//!
//! # Order and refusals
//!
//! The `sequence` of an append is the position of its first Record among the Records that its
//! Workflow Task attempt appends to the Stream. For example, a Workflow Task appends 2 Records, and
//! then 1 Record. The two appends have the `sequence` 1 and 3.
//!
//! The appends of a run to a Stream have one order, also across Workflow Tasks. The Store writes an
//! append only after the ones before it:
//!
//! 1. Core makes one call at a time for the appends of a run to a Stream. A call has the Records of
//!    one or more appends of one Workflow Task attempt. Core makes the next call after the Store
//!    wrote those Records. If the Store recognizes a Record as a repeat, the Record counts as
//!    written.
//! 2. If the Store refuses a call with one append, the append stays pending, and the appends after
//!    it to the Stream wait. Each `FlushStream` that waits for the append fails immediately with
//!    the refusal. Core makes the same call again after a backoff, and immediately when a new
//!    `FlushStream` of the Stream starts to wait. The backoff is 1 second at first, and doubles up
//!    to 1 minute. If a `FlushStream` starts to wait during the call, Core makes the call again
//!    immediately, and no `FlushStream` fails with the first refusal.
//! 3. If the Store refuses a call with several appends, Core immediately makes a call with the
//!    oldest one alone. No `FlushStream` fails with this refusal. After the Store wrote the oldest
//!    append, a call can have several appends again.
//!
//! If the cause of a refusal stays, the Store writes no append of the run to the Stream after the
//! refused one. Core logs a warning for the refused append, one time for each load of the run in
//! the Worker.
//!
//! When a Workflow Task fails, Core drops the run's pending appends, also a refused one. The retry
//! makes the appends of the Workflow Task again, as a later attempt.
//!
//! # Pending append limit
//!
//! An append is pending from when the run queues it until the Store wrote it.
//! `max_pending_append_bytes` limits the total size of the run's pending appends to one Store.
//!
//! Core checks the limit before it sends new appends, at a `Worker::submit_stream_commands` call
//! and at a completion:
//!
//! 1. If the Store has other pending appends, and the new ones would put it over its limit, the
//!    run holds every unsent call of the activation. The Workflow Task stays open.
//! 2. Core checks again after each Store result, and sends the held calls once they fit.
//! 3. If the run still holds the calls at the Workflow Task heartbeat, Core fails the Workflow
//!    Task with `StreamFailure`.
//!
//! The retry of the failed Workflow Task issues its appends again, as a later attempt of the same
//! Producer:
//!
//! - Core sent none of the held appends, so the retry writes their Records for the first time.
//! - Core may have sent an append of the failed Workflow Task before it started to hold. If the
//!   Store wrote that append, the retry writes its Records a second time.
//!
//! The limit has three exceptions:
//!
//! - A Store with no other pending append isn't over its limit, so a run can make progress even if
//!   its new appends are larger than the limit.
//! - Core doesn't hold the appends of replayed Workflow Tasks. Those Workflow Tasks already
//!   completed, so Core can't keep them open or fail them. When replay ends, Core sends each of
//!   their appends that has no result in History.
//! - If Core already sent the oldest pending append of a Stream, it doesn't hold a `FlushStream` of
//!   the Stream. If the Store refuses that append, the `FlushStream` fails, and Workflow code can
//!   end the Workflow before the heartbeat.
//!
//! # Markers
//!
//! Core records two kinds of `core_stream_flush` marker:
//!
//! - The marker of a `FlushStream` records its result. `StreamFlushMachine` issues it.
//! - A marker with `seq` 0 records the state of one Stream at a Workflow Task completion.
//!   `StreamMarkerMachine` issues it. The marker has the watermark of the Stream, which is the
//!   `seq` up to which the Store wrote every append.
//!
//! Each marker also counts the appends to its Stream since the previous marker, and hashes the
//! `seq` and the number of Records of each. With the count and the hash, replay fails as
//! nondeterministic in these cases:
//!
//! - Workflow code added, removed or moved an append.
//! - Workflow code changed the number of Records of an append. That would change the `sequence` of
//!   the appends after it, so the Store could skip a new Record or write a Record twice.
//!
//! Replay doesn't compare the bodies of the Records.
//!
//! # `FlushStream` results
//!
//! A `FlushStream` waits for the pending appends before it to its Stream:
//!
//! - If the Store refuses the oldest one, the `FlushStream` fails with the refusal. The appends
//!   stay pending, and the next `FlushStream` waits for them again.
//! - Once the Store wrote them, the `FlushStream` returns the last offset that the Store returned
//!   for the run's appends to the Stream before the `FlushStream`. A reader that starts after this
//!   offset gets every Record of the appends after the `FlushStream`. The offset can be empty.
//!
//! # Outages
//!
//! A Store retries an append through an outage, and the append stays pending. When the oldest
//! pending append of a Stream has no response for `outage_deadline`, each `FlushStream` that waits
//! for it fails with `StoreUnavailable`. The next `FlushStream` waits for it again.
//!
//! # Replay
//!
//! Replay doesn't call the Store. It works from the markers in History:
//!
//! 1. Before the run replays a Workflow Task, lookahead reads the markers in its events. It passes
//!    them to [`WorkflowStreamState::peeked`], which raises the watermark of each Stream.
//! 2. The run skips each replayed append up to the watermark of its Stream, because History has
//!    its result.
//! 3. The run delivers each replayed `FlushStream` result in the activation that its marker
//!    records (see `activation_order`). Flushes with the same activation get their results in the
//!    order of their markers.
//! 4. When replay ends, the run queues a call for each remaining append, in command order, and
//!    then for each `FlushStream` that still waits.
//!
//! An append that the run sends after replay keeps the Producer attempt of the Workflow Task that
//! issued it. Its `sequence` is also the same as in the first run, because the run counts the
//! Records that it doesn't send. The run can group the appends in other calls than the first run
//! did, because the Store recognizes each Record that it already wrote by its position.

pub(super) mod manager;
pub(super) mod marker;
mod notifier;
mod reads;
mod replay;
mod runtimes;

pub(crate) use manager::{StreamManager, StreamResolution};
pub(crate) use marker::{
    RecordHash, append_hash, flush_job, peeked_marker, peeked_read_marker, read_failure,
    record_marker, record_read_marker,
};
pub(crate) use notifier::WAKE_UPDATE;
pub(in crate::worker::workflow) use reads::{
    PageSize, Reads, RecordedDelivery, RunState, Subscription, TaskEnd,
};
pub use runtimes::{StreamRuntimes, StreamRuntimesError, StreamSettings};

use crate::{
    abstractions::dbg_panic,
    worker::workflow::{
        RunBasics, WFMachinesError,
        workflow_stream::{LocalInput, LocalInputs},
    },
};
use futures_util::{
    FutureExt,
    future::{AbortRegistration, Abortable},
};
use manager::{Outcome, RunCalls, StreamCall};
use prost::Message;
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    mem,
    panic::AssertUnwindSafe,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::{
    coresdk::{
        external_data::{
            StreamFailure, StreamFlushMarkerData, StreamFlushOffset, StreamReadMarkerData,
            stream_flush_marker_data,
        },
        workflow_commands::{AppendToStream, FlushStream},
    },
    temporal::api::{common::v1::Payload, stream::v1::WorkflowTaskAttempt},
};
use temporalio_streams::{
    AnyReason, StreamError,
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
    /// The position of the first Record of the append among the Records of `task` in the Stream,
    /// from 1.
    sequence: i64,
}

/// The run's appends to one Stream.
#[derive(Default)]
struct StreamProgress {
    /// The `seq` of the last append that Workflow code issued.
    issued: u32,
    /// The pending appends, in order. Each entry has the `seq` of the append and the encoded size
    /// of its request.
    pending: VecDeque<(u32, usize)>,
    /// The total size of `pending`.
    pending_bytes: usize,
    /// The `seq` of the last append that the Store wrote.
    resolved: u32,
    /// The highest watermark in the run's markers, including those that the server hasn't recorded
    /// yet.
    recorded: u32,
    /// The last offset that the Store returned for the run's appends, with the `seq` of its
    /// append. An offset from History has the watermark of its marker instead, because the marker
    /// doesn't record the append.
    last_offset: Option<(u32, Vec<u8>)>,
    /// The `seq` and the number of Records of each append that no marker counts yet, in order.
    uncounted: VecDeque<(u32, u32)>,
    /// The number of Records that the current Workflow Task appended to the Stream.
    task_records: i64,
}

impl StreamProgress {
    /// Returns the `seq` up to which the Store wrote every append.
    fn watermark(&self) -> u32 {
        self.resolved.max(self.recorded)
    }

    /// Returns true if a marker with `seq` 0 would add a higher watermark or uncounted appends to
    /// History.
    fn needs_marker(&self) -> bool {
        self.watermark() > self.recorded || !self.uncounted.is_empty()
    }

    /// Removes the uncounted appends up to `through`, and returns their number and the hash for
    /// the marker that counts them.
    fn count_through(&mut self, through: u32) -> (u32, [u8; 8]) {
        let (count, hash) = self.counted(through);
        self.uncounted.drain(..count as usize);
        (count, hash)
    }

    /// Returns the number and the hash of the uncounted appends up to `through`, without
    /// removing them.
    fn counted(&self, through: u32) -> (u32, [u8; 8]) {
        let counted = self.uncounted.partition_point(|(seq, _)| *seq <= through);
        (
            counted as u32,
            append_hash(self.uncounted.range(..counted).copied()),
        )
    }
}

/// The state of the appends to a Stream up to the last one before a `FlushStream`.
pub(in crate::worker::workflow) enum Appends {
    /// One of the appends is pending, and the `FlushStream` waits for it.
    Pending,
    /// The `FlushStream` resolves.
    Resolved {
        /// The last offset that the Store returned for the appends, which is empty if the run
        /// knows none, or the failure of the oldest pending append.
        result: stream_flush_marker_data::Result,
        /// The number and the hash of the appends that the marker of the `FlushStream` counts.
        count: u32,
        append_hash: [u8; 8],
        /// The index of the activation that delivers the result.
        activation_index: u64,
    },
}

/// The replayed appends to a Stream that a marker with `seq` 0 in History checks.
#[derive(Debug, Clone)]
pub(in crate::worker::workflow) struct ReplayedAppends {
    /// The `seq` of the last append to the Stream.
    pub(in crate::worker::workflow) issued: u32,
    /// The number and the hash of the appends that the marker counts.
    pub(in crate::worker::workflow) count: u32,
    pub(in crate::worker::workflow) append_hash: [u8; 8],
}

/// A marker of a Workflow Task completion that lookahead found.
#[derive(Debug)]
pub(in crate::worker::workflow) enum PeekedMarker {
    /// A `core_stream_flush` marker with `seq` 0.
    Appends(StreamFlushMarkerData),
    Reads(StreamReadMarkerData),
}

/// A change to the Stream state of a run, from the state machine of a Stream command.
#[derive(Debug)]
// An effect is applied once, so its size costs one copy.
#[allow(clippy::large_enum_variant)]
pub(in crate::worker::workflow) enum StreamEffect {
    /// A `FlushStream` waits for the appends to its Stream up to `through`.
    ///
    /// `replayed` is set for a flush that waited for replay to end. The run tells its tokio task
    /// about such a flush together with the appends that replay queued, without a check of
    /// `max_pending_append_bytes`.
    FlushWaits {
        seq: u32,
        stream: StreamRef,
        through: u32,
        replayed: bool,
    },
    /// A `FlushStream` received its result, which reports on the appends to `stream` up to
    /// `through`.
    FlushResolved {
        stream: StreamKey,
        through: u32,
        flushed: bool,
    },
    /// A subscription starts or stops a read call.
    Read(StreamCall),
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
    pub(in crate::worker::workflow) runtimes: StreamRuntimes,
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
    /// The Store that is over its `max_pending_append_bytes`. Set while the run holds its unsent
    /// calls.
    held_for: Option<String>,
    /// Maps `seq` to the result in History of a `FlushStream`, with the event id of its marker,
    /// until replay hands it to the flush.
    peeked_flushes: BTreeMap<u32, (i64, StreamFlushMarkerData)>,
    /// The completion markers that lookahead found, by event id, until replay creates their
    /// machines.
    peeked_markers: BTreeMap<i64, PeekedMarker>,
    pub(in crate::worker::workflow) reads: Reads,
    /// Read calls for the task, until the run sends them. The run doesn't hold them for
    /// `max_pending_append_bytes`.
    read_calls: Vec<StreamCall>,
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
            reads: Reads::default(),
            read_calls: vec![],
        }
    }

    pub(crate) fn history_task_started(&mut self, task: WorkflowTask) {
        self.history_task = Some(task);
        for progress in self.streams.values_mut() {
            progress.task_records = 0;
        }
    }

    /// Handles a new `AppendToStream` command.
    ///
    /// The run can't send a `held` append yet. The append waits until lookahead finds a marker with
    /// its result, or until replay ends and the run sends it.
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
            return Err(WFMachinesError::Stream(format!(
                "Stream append has seq {seq}, and it must be greater than {}",
                self.last_append
            )));
        }
        self.last_append = seq;
        let stream = checked(stream, || format!("Stream append {seq}"))?;
        let progress = self.streams.entry(key(&stream)).or_default();
        progress.issued = seq;
        progress.uncounted.push_back((seq, bodies.len() as u32));
        let sequence = progress.task_records + 1;
        progress.task_records += bodies.len() as i64;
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
                sequence,
            });
            return Ok(());
        }
        let task = self.live_task(&stream, || format!("Stream append {seq}"))?;
        self.push_append(seq, stream, bodies, task, sequence)
    }

    /// Checks a new `FlushStream` command. Returns its Stream and the `seq` of the last append to
    /// that Stream before it.
    ///
    /// Returns `None` if a command already ended the Workflow or the run stopped its Stream work.
    /// The caller then ignores the command.
    pub(crate) fn checked_flush(
        &mut self,
        command: FlushStream,
    ) -> Result<Option<(StreamRef, u32)>, WFMachinesError> {
        if self.work != Work::Running {
            return Ok(None);
        }
        let FlushStream { seq, stream } = command;
        if seq <= self.last_flush {
            return Err(WFMachinesError::Stream(format!(
                "Stream flush has seq {seq}, and it must be greater than {}",
                self.last_flush
            )));
        }
        self.last_flush = seq;
        let stream = checked(stream, || format!("Stream flush {seq}"))?;
        let appended_through = self.streams.entry(key(&stream)).or_default().issued;
        Ok(Some((stream, appended_through)))
    }

    /// Handles a report from the run's tokio task about the appends to one Stream. Returns that
    /// Stream. If the report is a failure, also returns the failure and the `seq` of the last
    /// `FlushStream` that it fails.
    pub(crate) fn resolved(
        &mut self,
        resolution: StreamResolution,
    ) -> Option<(StreamKey, Option<(u32, StreamFailure)>)> {
        let StreamResolution {
            stream, outcome, ..
        } = resolution;
        let (seq, last_offset) = match outcome {
            Outcome::Written { seq, last_offset } => (seq, last_offset),
            Outcome::Failed { flush, error } => {
                return Some((stream, Some((flush, recorded(&error)))));
            }
            // `WorkflowMachines` handles the responses to reads.
            Outcome::Read { .. } | Outcome::ReadAgain { .. } => return None,
        };
        let progress = self.streams.get_mut(&stream)?;
        // One call can have several appends, and `seq` is the last one.
        let Ok(last) = progress.pending.binary_search_by_key(&seq, |(seq, _)| *seq) else {
            dbg_panic!("The task reported Stream append {seq}, which isn't pending");
            return None;
        };
        let written = progress.pending.drain(..=last);
        progress.pending_bytes -= written.map(|(_, bytes)| bytes).sum::<usize>();
        progress.resolved = seq;
        // A Store may return no offset, and a flush returns the last one that it returned.
        if !last_offset.is_empty() {
            progress.last_offset = Some((seq, last_offset));
        }
        Some((stream, None))
    }

    /// Returns the state of the appends to `stream` up to `through`, for a `FlushStream` after
    /// them. If the flush resolves, the activation with index `activation_index` delivers its
    /// result.
    pub(in crate::worker::workflow) fn appends(
        &self,
        stream: &StreamKey,
        through: u32,
        failure: Option<&StreamFailure>,
        activation_index: u64,
    ) -> Appends {
        let none = StreamProgress::default();
        let progress = self.streams.get(stream).unwrap_or(&none);
        let oldest = progress.pending.front();
        let waits = oldest.is_some_and(|(oldest, _)| *oldest <= through);
        let result = match (waits, failure) {
            // Return before the hash, which reads every append before the flush. Each Store result
            // runs this for every waiting flush.
            (true, None) => return Appends::Pending,
            (true, Some(failure)) => stream_flush_marker_data::Result::Failure(failure.clone()),
            (false, _) => {
                // If changed Workflow code adds a flush, History can have the offset of an append
                // after it. A reader that starts after that offset would miss Records.
                let last_offset = progress.last_offset.as_ref();
                let last_offset = last_offset.filter(|(appended, _)| *appended <= through);
                let last_offset = last_offset.map_or(vec![], |(_, offset)| offset.clone());
                stream_flush_marker_data::Result::Flushed(StreamFlushOffset { last_offset })
            }
        };
        let (count, append_hash) = progress.counted(through);
        Appends::Resolved {
            result,
            count,
            append_hash,
            activation_index,
        }
    }

    /// Returns the number and the hash of the uncounted appends to `stream` up to `through`.
    pub(in crate::worker::workflow) fn counted(
        &self,
        stream: &StreamKey,
        through: u32,
    ) -> (u32, [u8; 8]) {
        self.streams
            .get(stream)
            .map_or((0, append_hash([])), |progress| progress.counted(through))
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
                self.calls.push(StreamCall::FlushWaits {
                    stream,
                    flush: seq,
                    through,
                });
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
                // A `FlushStream` that failed can still have pending appends before it. The marker
                // with `seq` 0 of the completion then records the watermark and the offset.
                if flushed {
                    progress.recorded = progress.recorded.max(through);
                }
            }
            StreamEffect::Read(call) => self.read_calls.push(call),
        }
        Ok(())
    }

    /// Handles a marker that History lookahead found at event `event_id`.
    ///
    /// A marker with a `flushed` result changes the state of its Stream:
    ///
    /// - It raises the watermark.
    /// - It drops the waiting appends up to the watermark.
    /// - It restores the last offset.
    ///
    /// The run then keeps the marker. It keeps a `FlushStream` result until replay hands it to its
    /// flush, and a marker with `seq` 0 until replay creates its machine.
    pub(crate) fn peeked(&mut self, event_id: i64, data: StreamFlushMarkerData) {
        let progress = self
            .streams
            .entry((data.store.clone(), data.stream_id.clone()))
            .or_default();
        // A `FlushStream` that failed has pending appends before it, so only a `flushed` marker
        // has a watermark.
        if let Some(stream_flush_marker_data::Result::Flushed(flushed)) = &data.result {
            progress.recorded = progress.recorded.max(data.appended_through);
            if !flushed.last_offset.is_empty() {
                progress.last_offset = Some((data.appended_through, flushed.last_offset.clone()));
            }
        }
        let recorded = progress.recorded;
        // Replay doesn't send these appends, so drop their bodies now.
        self.waiting.retain(|Waiting { seq, stream, .. }| {
            *seq > recorded || stream.store != data.store || stream.id != data.stream_id
        });
        if data.seq != 0 {
            self.peeked_flushes.insert(data.seq, (event_id, data));
        } else {
            self.peeked_markers
                .insert(event_id, PeekedMarker::Appends(data));
        }
    }

    /// Takes the markers of completions that lookahead found after event `after` and up to event
    /// `through`, in event order.
    ///
    /// A marker with `seq` 0 comes with the replayed appends that it checks. An abandoned run has
    /// no appends to check.
    pub(in crate::worker::workflow) fn take_peeked_markers(
        &mut self,
        after: i64,
        through: i64,
    ) -> Vec<(PeekedMarker, Option<ReplayedAppends>)> {
        // A marker whose event the run already applied needs no machine.
        self.peeked_markers.retain(|event_id, _| *event_id > after);
        let later = self.peeked_markers.split_off(&(through + 1));
        let markers = mem::replace(&mut self.peeked_markers, later);
        let markers = markers.into_values().map(|marker| {
            let PeekedMarker::Appends(data) = &marker else {
                return (marker, None);
            };
            let replayed = (self.work != Work::Abandoned).then(|| {
                let stream = (data.store.clone(), data.stream_id.clone());
                let progress = self.streams.entry(stream).or_default();
                let (count, append_hash) = progress.count_through(u32::MAX);
                ReplayedAppends {
                    issued: progress.issued,
                    count,
                    append_hash,
                }
            });
            (marker, replayed)
        });
        markers.collect()
    }

    /// Returns true if lookahead found the result of `FlushStream` `seq` in History.
    pub(in crate::worker::workflow) fn has_peeked_flush(&self, seq: u32) -> bool {
        self.peeked_flushes.contains_key(&seq)
    }

    /// Takes the `FlushStream` results from History that are due at or before the activation with
    /// index `activation`, in the order of their markers. It leaves the result of a `FlushStream`
    /// that Workflow code hasn't issued yet.
    pub(in crate::worker::workflow) fn take_due_flushes(
        &mut self,
        activation: u64,
    ) -> Vec<StreamFlushMarkerData> {
        let flushes = self.peeked_flushes.range(..=self.last_flush);
        let due = flushes.filter(|(_, (_, data))| data.activation_index <= activation);
        let due: BTreeMap<i64, u32> = due.map(|(seq, (event_id, _))| (*event_id, *seq)).collect();
        let due = due.values();
        due.filter_map(|seq| self.peeked_flushes.remove(seq))
            .map(|(_, data)| data)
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
            sequence,
        } in mem::take(&mut self.waiting)
        {
            self.live_task(&stream, || format!("Stream append {seq}"))?;
            self.push_append(seq, stream, bodies, task, sequence)?;
        }
        // If the run already holds unsent calls, these calls queue after them and wait for the same
        // limit check.
        if self.replayed == queued {
            self.replayed = self.calls.len();
        }
        Ok(())
    }

    /// Stops the Stream work of Workflow code when a command ends the Workflow, and drops the calls
    /// that the run holds for `max_pending_append_bytes`.
    pub(crate) fn end_workflow(&mut self) {
        if self.work != Work::Running {
            return;
        }
        self.work = Work::Ended;
        self.peeked_flushes.clear();
        // Drop the held calls. A Store result in the last activation could make room for them, and
        // the run would send them after the end.
        if self.held_for.take().is_none() {
            return;
        }
        for call in self.calls.drain(self.replayed..) {
            if let StreamCall::Append { stream, seq, .. } = call
                && let Some(progress) = self.streams.get_mut(&stream)
            {
                progress.pending.retain(|&(pending, bytes)| {
                    let held = pending == seq;
                    progress.pending_bytes -= if held { bytes } else { 0 };
                    !held
                });
            }
        }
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
        self.read_calls.clear();
        self.reads = Reads::default();
    }

    /// Returns 1 while the run holds appends for `max_pending_append_bytes`, and 0 otherwise. The
    /// hold keeps the Workflow Task open, and a pending append doesn't.
    pub(crate) fn outstanding(&self) -> usize {
        usize::from(self.holding_store().is_some())
    }

    /// Returns the Store that is over its `max_pending_append_bytes`, while the run holds appends
    /// for it. Returns `None` after the Workflow ends, because Core doesn't wait for held appends
    /// then.
    fn holding_store(&self) -> Option<&str> {
        let held_for = self.held_for.as_deref();
        held_for.filter(|_| self.work == Work::Running)
    }

    /// Returns the failure of a Workflow Task that still holds appends for
    /// `max_pending_append_bytes` at its heartbeat.
    pub(crate) fn limit_failure(&self) -> Option<WFMachinesError> {
        let store = self.holding_store()?;
        let limit = self.runtimes.settings(store).max_pending_append_bytes;
        Some(WFMachinesError::Stream(format!(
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

    /// Returns true if Workflow code sent a Stream command in the run. The completion of an open
    /// Workflow Task can have a Stream marker for such a run.
    pub(crate) fn has_commands(&self) -> bool {
        self.last_append > 0 || self.last_flush > 0 || self.reads.last_seq() > 0
    }

    /// Returns the index of the first activation with a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        let issued = self.peeked_flushes.range(..=self.last_flush);
        let flushes = issued.map(|(_, (_, data))| data.activation_index);
        flushes.chain(self.next_recorded_read()).min()
    }

    /// Returns true if a completion needs a marker with `seq` 0. The completion that ends the
    /// Workflow records them too, so History shows which of the last appends the Store wrote.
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
                let last_offset = progress.last_offset.as_ref();
                let flushed = StreamFlushOffset {
                    last_offset: last_offset.map_or(vec![], |(_, offset)| offset.clone()),
                };
                let (count, append_hash) = progress.count_through(u32::MAX);
                markers.push(StreamFlushMarkerData {
                    seq: 0,
                    stream_id: id.clone(),
                    store: store.clone(),
                    activation_index: 0,
                    result: Some(stream_flush_marker_data::Result::Flushed(flushed)),
                    appended_through: progress.recorded,
                    count,
                    append_hash: append_hash.to_vec(),
                });
            }
        }
        markers
    }

    /// Fails as nondeterministic if the replayed Workflow code issued an append that no marker in
    /// History counts.
    ///
    /// Call it after the run applied the events of every completion so far. The markers of a
    /// completion count each append that Workflow code issued before it.
    pub(crate) fn appends_are_counted(&self) -> Result<(), WFMachinesError> {
        for ((_, id), progress) in &self.streams {
            if let Some((seq, _)) = progress.uncounted.front() {
                return Err(WFMachinesError::Nondeterminism(format!(
                    "Workflow code issued append {seq} to Stream `{id}` in a Workflow Task whose \
                     markers in History don't count it"
                )));
            }
        }
        Ok(())
    }

    /// Takes the calls to send to the run's tokio task now, in command order.
    ///
    /// While a Store is over its `max_pending_append_bytes`, the run holds every call that replay
    /// didn't queue, also an append that fits or goes to another Store. If the run sent it and the
    /// Workflow Task failed at its heartbeat, the retry would write its Records a second time.
    ///
    /// If the task already has the oldest pending append of a Stream, the run doesn't hold a
    /// `FlushWaits` of the Stream. If the Store refuses that append, the Store can stay over its
    /// limit, and the failed `FlushStream` tells Workflow code about the refusal.
    pub(crate) fn take_calls(&mut self) -> Vec<StreamCall> {
        let mut calls: Vec<_> = self.calls.drain(..self.replayed).collect();
        calls.append(&mut self.read_calls);
        self.replayed = 0;
        self.held_for = self.over_limit();
        if self.held_for.is_none() {
            calls.append(&mut self.calls);
            return calls;
        }
        let held: HashSet<u32> = self
            .calls
            .iter()
            .filter_map(|call| match call {
                StreamCall::Append { seq, .. } => Some(*seq),
                _ => None,
            })
            .collect();
        let streams = &self.streams;
        calls.extend(self.calls.extract_if(.., |call| match call {
            StreamCall::FlushWaits { stream, .. } => {
                let pending = streams.get(stream).and_then(|of| of.pending.front());
                pending.is_some_and(|(oldest, _)| !held.contains(oldest))
            }
            _ => false,
        }));
        calls
    }

    /// Returns a Store that the unsent appends in `calls` would put over its
    /// `max_pending_append_bytes`.
    ///
    /// A Store with no other pending append isn't over its limit, so a run can make progress with
    /// any limit.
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
            let (pending, bytes) = self.pending_in(store);
            let limit = self.runtimes.settings(store).max_pending_append_bytes;
            (pending > unsent && bytes > limit).then(|| store.to_string())
        })
    }

    /// Returns the number and the total size of the pending appends to Store `store`.
    fn pending_in(&self, store: &str) -> (usize, usize) {
        let streams = self.streams.iter();
        let of_store = streams.filter(|((name, _), _)| name == store);
        of_store.fold((0, 0), |(count, bytes), (_, progress)| {
            (
                count + progress.pending.len(),
                bytes + progress.pending_bytes,
            )
        })
    }

    /// Queues the call for an append. Fails if the append isn't valid, because the Store would
    /// refuse each call for it, and the appends after it to the Stream would wait.
    fn push_append(
        &mut self,
        seq: u32,
        stream: StreamRef,
        bodies: Vec<Payload>,
        task: WorkflowTask,
        sequence: i64,
    ) -> Result<(), WFMachinesError> {
        let producer = Producer {
            kind: Some(Kind::Workflow(WorkflowProducer {
                workflow_task_id: task.workflow_task_id,
                attempt: Some(task.attempt),
                ..self.producer.clone()
            })),
        };
        let request = AppendRecordsRequest {
            stream_id: stream.id.clone(),
            producer: Some(producer),
            records: bodies
                .into_iter()
                .map(|body| AppendRecord { body: Some(body) })
                .collect(),
            sequence,
        };
        let limits = self.runtimes.check_store(&stream)?.limits();
        limits.validate_append(&request).map_err(|error| {
            WFMachinesError::Stream(format!("Stream append {seq} is invalid: {}", error.message))
        })?;
        let stream = key(&stream);
        // Count the whole request, because a pending append keeps all of it in memory. In a small
        // append, the Producer is larger than the Records.
        let bytes = request.encoded_len();
        let progress = self.streams.entry(stream.clone()).or_default();
        progress.pending.push_back((seq, bytes));
        progress.pending_bytes += bytes;
        self.calls.push(StreamCall::Append {
            stream,
            seq,
            request,
        });
        Ok(())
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
        stream.ok_or_else(|| WFMachinesError::Stream(format!("{} has no Stream", command())))?;
    validate_stream_id(&stream.id).map_err(|error| {
        WFMachinesError::Stream(format!("{} is invalid: {}", command(), error.message))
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
    workflow_id: String,
    /// The run's tokio task, from the run's first call until the run stops its Stream work.
    calls: Option<RunCalls>,
}

impl RunStreams {
    pub(super) fn new(manager: Arc<StreamManager>, basics: &RunBasics) -> Self {
        Self {
            manager,
            run_id: basics.run_id.clone(),
            workflow_id: basics.workflow_id.clone(),
            calls: None,
        }
    }

    /// Sends `calls` to the task of the run in one message, so that one Store call can have several
    /// of the appends. Starts the task at the first call.
    pub(super) fn push(&mut self, calls: Vec<StreamCall>) {
        if calls.is_empty() {
            return;
        }
        let (manager, run_id, workflow_id) = (&self.manager, &self.run_id, &self.workflow_id);
        let task = self
            .calls
            .get_or_insert_with(|| manager.start(run_id, workflow_id));
        task.send(calls);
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

    /// Returns true if the Worker shuts down.
    pub(super) fn shuts_down(&self) -> bool {
        self.manager.shutdown.is_cancelled()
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
    /// Returns the Workflow Task attempt that started at event `started_event_id`.
    /// `previous_started_event_id` is the started event of the last completed Workflow Task before
    /// it.
    ///
    /// The other values come from the scheduled and started events of the attempt. The poll of the
    /// attempt and a later replay have these events with the same values, so an append has the
    /// same Producer in a replay as in the first run.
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

/// Returns the `response` of a Store to `call`. If the Store panics, or doesn't respond within
/// `timeout`, the result is an error too.
async fn store_response<T, R: From<AnyReason>>(
    call: &str,
    timeout: Option<Duration>,
    response: impl Future<Output = Result<T, StreamError<R>>>,
) -> Result<T, StreamError<R>> {
    let response = AssertUnwindSafe(response).catch_unwind();
    let response = response.map(|response| {
        response.unwrap_or_else(|_| {
            let message = format!("The Store panicked in {call}");
            warn!("{message}");
            Err(StreamError::store_corrupt(message))
        })
    });
    let Some(timeout) = timeout else {
        return response.await;
    };
    let response = tokio::time::timeout(timeout, response).await;
    response.unwrap_or_else(|_| {
        let message = format!("The Store hasn't responded to {call} for {timeout:?}");
        Err(StreamError::store_unavailable(message))
    })
}

/// Maximum length in bytes of a failure message in a marker. A Store can return an error message
/// of any size.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Converts `error` to the reason and message that a marker records. A message over
/// [`MAX_FAILURE_MESSAGE_BYTES`] is cut on a character boundary and ends in `...`.
pub(in crate::worker::workflow) fn recorded<R: Copy + Into<StreamErrorReason>>(
    error: &StreamError<R>,
) -> StreamFailure {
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
