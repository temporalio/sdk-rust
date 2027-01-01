//! Reads a Stream for Workflow code.
//!
//! A `SubscribeStream` command opens a subscription, which lasts across Workflow Tasks. In its
//! completions, lang lists the subscriptions that Workflow code awaits, and Core delivers Records
//! only to these. The cursor of a subscription starts at its `after_offset` and moves to the offset
//! of the last Record that Core delivered.
//!
//! These parts work together:
//!
//! - `StreamSubscriptionMachine` has the lifecycle of one subscription.
//! - `workflow_machines::stream_reads` decides when to read, when to deliver a page, and when the
//!   Workflow Task ends.
//! - This module keeps the values that all subscriptions of the run share, and checks the commands.
//! - `manager` calls the Store.
//! - `replay` reads the Records of a read marker again.
//! - `notifier` wakes a parked run.
//!
//! # Example
//!
//! Workflow code reads Stream `orders`, which has two Records:
//!
//! 1. The first Workflow Task opens the subscription. Core reads and delivers both Records in an
//!    activation of the same Workflow Task.
//! 2. Workflow code awaits the next Record. Core reads again, and the Store waits up to 2 seconds
//!    for a Record. This wait is the read window.
//! 3. A client appends a Record after 1 second. Core delivers it, and the read window starts again.
//! 4. The next read window ends without a Record. Core makes a last read, which leaves a watch in
//!    the Store. Then it completes the Workflow Task with a `core_stream_read` marker. The run is
//!    now parked, and it doesn't add any event to History while it waits.
//! 5. After an hour, a client appends a Record. The notifier wakes the run, and Core reads the
//!    Record in a new Workflow Task.
//!
//! # The end of a Workflow Task
//!
//! While Workflow code awaits a subscription, the Workflow Task stays open. It ends for one of the
//! reasons in [`TaskEnd`]. In a read window, only these reasons end it:
//!
//! - The Workflow Task reached its limit, for example 8 seconds or 16 MiB of Records.
//! - Workflow code issued a command or responded to an Update, and Core has to send that to the
//!   server. A Timer command can wait until the Timer is due.
//! - The Worker shuts down, or the run has to leave the cache.
//!
//! A Local Activity or a `FlushStream` keeps the Workflow Task open too. Then only the limit ends
//! it, as for a run without reads.
//!
//! # Failures
//!
//! - If the Store refuses a read, for example because the Stream expired, Workflow code receives
//!   the error and the subscription ends. An expiry doesn't wake a parked run, so the run receives
//!   the error in its next Workflow Task. Workflow code can limit that wait with a Timer.
//! - During an outage of the storage service, lang receives a backoff. It starts a Timer and awaits
//!   the subscription again when the Timer fires. Workflow code doesn't receive an error.
//! - If the setup is wrong, for example the Store doesn't support watches, Core fails the Workflow
//!   Task. The run continues after a deploy fixes the setup.
//!
//! # Replay
//!
//! Core records one `core_stream_read` marker for each Workflow Task that delivered Records, a
//! refusal or a backoff. The marker has the activation index of each delivery and a hash of the
//! Records, but it doesn't contain any Record data. The hash is over the offset and the body of
//! each Record, and not over its Producer (see `RecordHash`).
//!
//! Before the run replays such a Workflow Task, Core reads the Records from the Store again and
//! checks the hash. If a Record is missing or changed, Core fails the Workflow Task. Otherwise
//! Workflow code receives the same results in the same activations. If it can't receive one of
//! them, for example because it reads another Stream, the replay fails as nondeterministic.
//!
//! A replay keeps the last page of each Stream in memory until the replay ends, because the next
//! markers often need Records of the same page. Core asks for pages of up to 4 MiB. Once the replay
//! has read from more than 16 Streams, Core asks for smaller ones, of at most 64 MiB divided by the
//! number of Streams so far. The pages that it already has keep their size. A single larger Record
//! can exceed both limits.

use super::{PeekedMarker, Work, WorkflowStreamState, checked, manager::StreamCall};
use crate::worker::workflow::{WFMachinesError, WFT_HEARTBEAT_TIMEOUT_FRACTION, nondeterminism};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    mem,
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::coresdk::{
    external_data::{StreamReadEntry, StreamReadMarkerData, stream_read_delivery},
    workflow_commands::SubscribeStream,
};
use temporalio_streams::{
    AnyReason,
    ids::validate_offset,
    proto::{StreamRecord, sdk::StreamRef},
};

/// Maximum number of Records in one page.
const MAX_PAGE_RECORDS: u32 = 256;
/// Maximum size of the Records in one page, except for a single larger Record.
const MAX_PAGE_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum time that a Workflow Task stays open for reads, from the end of its replay.
///
/// A Signal, an Update, an Activity result and a Query of the run wait for the end of the Workflow
/// Task, so this is also the longest delay that a busy Stream causes for them.
const MAX_TASK_TIME: Duration = Duration::from_secs(8);
/// Maximum size of the Records that a Workflow Task delivers, except for its first page. A replay
/// needs them all in memory at the same time.
const MAX_TASK_BYTES: usize = 16 * 1024 * 1024;
/// Maximum size of the read marker of a Workflow Task. It's far below the 4 MiB that the server
/// accepts for a completion, because the commands of Workflow code go in it too.
const MAX_MARKER_BYTES: usize = 1024 * 1024;

/// The part of the Workflow Task timeout that the reads get after a long replay. Without this time,
/// a Workflow Task whose replay ends after the heartbeat would deliver no page.
const MIN_TIME_FRACTION: f64 = 0.1;
/// The part of the Workflow Task timeout after which the reads end. The server refuses a completion
/// that comes after the timeout.
///
/// After a late replay, this would leave no time for the reads, and a run that replays in each
/// Workflow Task would make no progress. So the reads get more time in two cases, up to
/// [`MAX_TASK_TIME`], or [`MAX_RETRY_TIME`] in a retry:
///
/// - If the replay ends after 80% of the timeout, they get half of the time that is left.
/// - If the replay ends after the timeout, they get [`MIN_TIME_FRACTION`] of it. After several
///   failures, the server gives a Workflow Task more time than the timeout, and Core doesn't know
///   how much.
const MAX_LIMIT_FRACTION: f64 = 0.9;

/// The limits of a Workflow Task whose last attempt failed or timed out. Reads can be the reason,
/// for example if Workflow code needs too long for a page. So the retry records its progress
/// sooner.
const MAX_RETRY_TIME: Duration = Duration::from_secs(1);
const MAX_RETRY_RECORDS: i32 = 16;

/// How much a run can read before Core suggests Continue-As-New, in deliveries, Records and bytes.
/// After a cache miss, a replay repeats all deliveries before the run receives the next Record.
const SUGGESTED_DELIVERIES: usize = 4096;
const SUGGESTED_RECORDS: usize = 100_000;
const SUGGESTED_BYTES: usize = 64 * 1024 * 1024;

/// A valid `SubscribeStream` command.
#[derive(Clone, Debug)]
pub(in crate::worker::workflow) struct Subscription {
    pub(in crate::worker::workflow) seq: u32,
    pub(in crate::worker::workflow) stream: StreamRef,
    pub(in crate::worker::workflow) after_offset: Vec<u8>,
    pub(in crate::worker::workflow) max_records: i32,
    pub(in crate::worker::workflow) max_bytes: i64,
}

/// Why a Workflow Task in which Workflow code awaits a subscription has to complete.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::worker::workflow) enum TaskEnd {
    /// The Workflow Task took too long, the next page doesn't fit into it, or Core can't read at
    /// all. Core makes no last read and asks for a new Workflow Task.
    Limit,
    /// A Timer whose command waits for the completion is due. It fires immediately after the
    /// completion and starts the next Workflow Task. So Core skips the last read and doesn't ask
    /// for another Workflow Task.
    DueTimer,
    /// A command, an Update response, an eviction or the shutdown of the Worker is waiting for the
    /// completion. Core makes the last reads immediately. If one finds a Record, Core asks for a
    /// new Workflow Task to deliver it.
    Hurry,
    /// The Streams are quiet, so Core makes the last reads. If one finds a Record, Core delivers it
    /// and the Workflow Task goes on.
    Quiet,
}

/// What else the run has to do in its Workflow Task. It can end the wait for Records.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::worker::workflow) struct RunState {
    /// A Query is waiting for lang. Its answer completes the Workflow Task, so Core doesn't deliver
    /// a page before it.
    pub(in crate::worker::workflow) query_waits: bool,
    /// The run has to leave the cache.
    pub(in crate::worker::workflow) evicts: bool,
    /// The Worker shuts down.
    pub(in crate::worker::workflow) shuts_down: bool,
}

/// The values that all subscriptions of a run share.
#[derive(Default)]
pub(in crate::worker::workflow) struct Reads {
    /// The `seq` of each subscription that Workflow code opened, including the ones that ended.
    /// Each new `seq` must be greater than the previous one.
    opened: BTreeSet<u32>,
    pub(in crate::worker::workflow) run: RunState,
    /// When Core received the last Workflow Task.
    received_at: Option<Instant>,
    /// The number of the attempt of that Workflow Task.
    attempt: u32,
    /// When the live Workflow Task has to complete, if Workflow code awaits a subscription. `None`
    /// until the replay before it ends.
    pub(in crate::worker::workflow) limit: Option<Instant>,
    /// The end of the read window. Until then, Core waits for a Record of a quiet Stream. The
    /// window goes on in the next Workflow Task if Core asked for that one. `None` means that it
    /// ended.
    ///
    /// The run has one window, and each awaited subscription can only extend it. So the window
    /// doesn't end sooner when Workflow code stops awaiting the subscription that extended it. Each
    /// Workflow Task still ends at its limit.
    window: Option<Instant>,
    /// The Workflow Task delivered at least one page, refusal or backoff.
    pub(in crate::worker::workflow) delivered: bool,
    /// The size of the Records that the Workflow Task delivered.
    bytes: usize,
    /// An upper bound of the size of its read marker.
    marker_bytes: usize,
    /// The next page doesn't fit into the Workflow Task.
    full: bool,
    /// What the run delivered so far, also in the replayed Workflow Tasks.
    total: ReadTotal,
    /// A read marker of the run suggests Continue-As-New.
    pub(in crate::worker::workflow) suggests_continue_as_new: bool,
    /// Core made the last reads because of [`TaskEnd::Hurry`], and makes no other read in the
    /// Workflow Task until it delivers a page.
    pub(in crate::worker::workflow) made_last_reads: bool,
    /// Why Core can't read a Stream until a deploy fixes it. Core fails the Workflow Task with it.
    pub(in crate::worker::workflow) setup_failure: Option<String>,
    /// Maps the `seq` of each subscription in the read marker of the replayed Workflow Task to its
    /// deliveries.
    recorded: BTreeMap<u32, RecordedReads>,
    /// The tokio task of the run has pages in memory from the replay.
    has_replay_pages: bool,
}

/// What the reads of a run delivered.
#[derive(Default)]
struct ReadTotal {
    deliveries: usize,
    records: usize,
    bytes: usize,
}

/// How much a page adds to its Workflow Task.
pub(in crate::worker::workflow) struct PageSize {
    pub(in crate::worker::workflow) records: usize,
    /// The size of the Records.
    pub(in crate::worker::workflow) bytes: usize,
    /// An upper bound of the size of the JSON that the page adds to the read marker.
    pub(in crate::worker::workflow) marker_bytes: usize,
}

/// What a read marker says about one subscription, without the deliveries that the replay made.
struct RecordedReads {
    entry: StreamReadEntry,
    /// The Records of the deliveries, or `None` until the Store returned them. They're in a queue,
    /// because each delivery takes its Records from the front.
    records: Option<VecDeque<StreamRecord>>,
}

/// A delivery that a replay repeats.
#[derive(Debug)]
pub(in crate::worker::workflow) struct RecordedDelivery {
    pub(in crate::worker::workflow) stream_id: String,
    pub(in crate::worker::workflow) store: String,
    /// The cursor of the subscription before the delivery.
    pub(in crate::worker::workflow) after_offset: Vec<u8>,
    pub(in crate::worker::workflow) time: Option<SystemTime>,
    pub(in crate::worker::workflow) result: stream_read_delivery::Result,
    /// The Records of the delivery, or none for a backoff or a refusal.
    pub(in crate::worker::workflow) records: Vec<StreamRecord>,
}

impl Reads {
    pub(in crate::worker::workflow) fn task_received(&mut self, at: Instant, attempt: u32) {
        self.received_at = Some(at);
        self.attempt = attempt;
        self.limit = None;
    }

    /// Returns the maximum number of Records in the next page.
    pub(in crate::worker::workflow) fn max_records(&self) -> i32 {
        if self.attempt > 1 {
            MAX_RETRY_RECORDS
        } else {
            MAX_PAGE_RECORDS as i32
        }
    }

    pub(in crate::worker::workflow) fn time_since_received(&self, now: Instant) -> Duration {
        self.received_at.map_or(Duration::ZERO, |at| now - at)
    }

    /// Starts the time for reads in a Workflow Task with this `timeout`, once the replay before it
    /// ended. Returns false if it already started.
    pub(in crate::worker::workflow) fn task_went_live(
        &mut self,
        now: Instant,
        timeout: Option<Duration>,
    ) -> bool {
        let (Some(received_at), None) = (self.received_at, self.limit) else {
            return false;
        };
        let limit = if self.attempt > 1 {
            now + MAX_RETRY_TIME
        } else {
            now + MAX_TASK_TIME
        };
        let limit = timeout.map_or(limit, |timeout| {
            let heartbeat = received_at + timeout.mul_f32(WFT_HEARTBEAT_TIMEOUT_FRACTION);
            let after_replay = now + timeout.mul_f64(MIN_TIME_FRACTION);
            let times_out = received_at + timeout;
            let latest = if now < times_out {
                let latest = received_at + timeout.mul_f64(MAX_LIMIT_FRACTION);
                latest.max(now + (times_out - now) / 2)
            } else {
                after_replay
            };
            limit.min(heartbeat.max(after_replay).min(latest))
        });
        self.limit = Some(limit);
        self.delivered = false;
        self.bytes = 0;
        self.marker_bytes = 0;
        self.full = false;
        self.made_last_reads = false;
        true
    }

    /// Counts a page with this size for the Workflow Task. Returns false if the page doesn't fit.
    /// The Workflow Task then ends, and the next one delivers the page.
    pub(in crate::worker::workflow) fn count_page(&mut self, size: PageSize) -> bool {
        let bytes = self.bytes + size.bytes;
        let marker_bytes = self.marker_bytes + size.marker_bytes;
        if self.delivered && (bytes > MAX_TASK_BYTES || marker_bytes > MAX_MARKER_BYTES) {
            self.full = true;
            return false;
        }
        self.bytes = bytes;
        self.marker_bytes = marker_bytes;
        self.delivered = true;
        self.made_last_reads = false;
        self.count_delivery(size.records, size.bytes);
        true
    }

    /// Counts a delivery of `records` Records with a size of `bytes`, in a first run or a replay.
    pub(in crate::worker::workflow) fn count_delivery(&mut self, records: usize, bytes: usize) {
        self.total.deliveries += 1;
        self.total.records += records;
        self.total.bytes += bytes;
    }

    /// Returns true if the run has read so much that Core suggests Continue-As-New.
    pub(in crate::worker::workflow) fn reads_much(&self) -> bool {
        let ReadTotal {
            deliveries,
            records,
            bytes,
        } = self.total;
        deliveries > SUGGESTED_DELIVERIES || records > SUGGESTED_RECORDS || bytes > SUGGESTED_BYTES
    }

    /// Extends the read window to `until`, if it ends before that.
    pub(in crate::worker::workflow) fn extend_window(&mut self, until: Instant) {
        self.window = self.window.max(Some(until));
    }

    /// Ends the read window, because the run doesn't wait for Records in the Worker any more.
    pub(in crate::worker::workflow) fn end_window(&mut self) {
        self.window = None;
    }

    /// Returns the end of the read window if it isn't over.
    pub(in crate::worker::workflow) fn open_window(&self, now: Instant) -> Option<Instant> {
        self.window.filter(|until| now < *until)
    }

    /// Returns true if the live Workflow Task has to end now. See [`TaskEnd::Limit`].
    pub(in crate::worker::workflow) fn at_limit(&self, now: Instant) -> bool {
        self.full || self.setup_failure.is_some() || self.limit.is_none_or(|limit| now >= limit)
    }

    /// Returns the `seq` of the last subscription that Workflow code opened, or 0 if there is none.
    pub(super) fn last_seq(&self) -> u32 {
        self.opened.last().copied().unwrap_or(0)
    }

    /// Fails if Workflow code hasn't opened subscription `seq`.
    pub(in crate::worker::workflow) fn check_opened(
        &self,
        seq: u32,
    ) -> Result<(), WFMachinesError> {
        if !self.opened.contains(&seq) {
            return Err(WFMachinesError::Stream(format!(
                "Lang never opened Stream subscription {seq}"
            )));
        }
        Ok(())
    }
}

impl WorkflowStreamState {
    /// Keeps the read marker that lookahead found in the completion of the replayed Workflow Task,
    /// and asks the Store for its Records. `timeout` is the time that the Workflow Task has, if it
    /// has a limit.
    pub(in crate::worker::workflow) fn peeked_reads(
        &mut self,
        event_id: i64,
        data: StreamReadMarkerData,
        timeout: Option<Duration>,
    ) -> Result<(), WFMachinesError> {
        if self.work != Work::Abandoned {
            for entry in &data.subscriptions {
                let has_records = !entry.hash.is_empty();
                if has_records {
                    self.runtimes.check_store(&StreamRef {
                        id: entry.stream_id.clone(),
                        store: entry.store.clone(),
                    })?;
                    let received_at = self.reads.received_at;
                    // After several failures, the server gives the Workflow Task more time than
                    // `timeout`. Core doesn't know how much when it starts to wait for a permit. So
                    // it waits only until `timeout`, and leaves the extra time for the replay.
                    self.read_calls.push(StreamCall::ReadAgain {
                        entry: entry.clone(),
                        turn_by: received_at.zip(timeout).map(|(at, timeout)| at + timeout),
                    });
                    self.reads.has_replay_pages = true;
                }
                let recorded = RecordedReads {
                    entry: entry.clone(),
                    records: (!has_records).then(VecDeque::new),
                };
                self.reads.recorded.insert(entry.seq, recorded);
            }
        }
        self.peeked_markers
            .insert(event_id, PeekedMarker::Reads(data));
        Ok(())
    }

    /// Returns true while the replay waits for the Records of a read marker. Workflow code runs
    /// only once Core has them all, so a missing Record isn't reported as nondeterminism.
    pub(in crate::worker::workflow) fn waits_for_recorded_reads(&self) -> bool {
        let mut recorded = self.reads.recorded.values();
        recorded.any(|recorded| recorded.records.is_none())
    }

    /// Takes the Records of subscription `seq` for the replay.
    pub(in crate::worker::workflow) fn records_read_again(
        &mut self,
        seq: u32,
        records: Result<Vec<StreamRecord>, String>,
    ) -> Result<(), WFMachinesError> {
        let records = records.map_err(WFMachinesError::Stream)?;
        if let Some(recorded) = self.reads.recorded.get_mut(&seq) {
            recorded.records = Some(records.into());
        }
        Ok(())
    }

    /// Takes the recorded deliveries that are due at or before the activation with index
    /// `activation`, in the order of the `seq` of their subscriptions. It leaves the deliveries to
    /// a subscription that Workflow code hasn't opened yet.
    pub(in crate::worker::workflow) fn take_due_reads(
        &mut self,
        activation: u64,
    ) -> Vec<(u32, RecordedDelivery)> {
        let mut due = vec![];
        let last_seq = self.reads.last_seq();
        for (seq, recorded) in self.reads.recorded.range_mut(..=last_seq) {
            let RecordedReads { entry, records } = recorded;
            let Some(records) = records else {
                continue;
            };
            let deliveries = &mut entry.deliveries;
            // As with a Local Activity result, a replay delivers a held result in the first
            // activation that can take it. So it isn't an error if Workflow code opens the
            // subscription later than in the first run. The caller fails the replay if two of its
            // deliveries are due by then.
            for delivery in deliveries.extract_if(.., |next| next.activation_index <= activation) {
                let Some(result) = delivery.result else {
                    continue;
                };
                let count = match result {
                    stream_read_delivery::Result::Records(count) => count as usize,
                    _ => 0,
                };
                let records: Vec<_> = records.drain(..count).collect();
                let last = records.last().map(|record| record.offset.clone());
                let after_offset = entry.after_offset.clone();
                entry.after_offset = last.unwrap_or_else(|| after_offset.clone());
                let time = delivery.time;
                let delivery = RecordedDelivery {
                    stream_id: entry.stream_id.clone(),
                    store: entry.store.clone(),
                    after_offset,
                    time: time.and_then(|time| time.try_into().ok()),
                    result,
                    records,
                };
                due.push((*seq, delivery));
            }
        }
        let recorded = &mut self.reads.recorded;
        recorded.retain(|_, recorded| !recorded.entry.deliveries.is_empty());
        due
    }

    /// Returns the index of the first activation with a recorded delivery to a subscription that
    /// Workflow code opened.
    pub(super) fn next_recorded_read(&self) -> Option<u64> {
        let opened = self.reads.recorded.range(..=self.reads.last_seq());
        let deliveries = opened.flat_map(|(_, recorded)| &recorded.entry.deliveries);
        deliveries.map(|delivery| delivery.activation_index).min()
    }

    /// Fails as nondeterministic if the replayed Workflow Task had a delivery for a subscription
    /// that Workflow code didn't open. Call it before the run applies the next Workflow Task.
    pub(in crate::worker::workflow) fn recorded_reads_are_delivered(
        &self,
    ) -> Result<(), WFMachinesError> {
        if let Some((seq, recorded)) = self.reads.recorded.first_key_value() {
            return Err(nondeterminism!(
                "History has a delivery of Stream `{}` to subscription {seq}, which Workflow code \
                 didn't open",
                recorded.entry.stream_id
            ));
        }
        Ok(())
    }

    /// Drops the pages of the replay once it's over.
    pub(in crate::worker::workflow) fn end_read_replay(&mut self) {
        if mem::take(&mut self.reads.has_replay_pages) {
            self.read_calls.push(StreamCall::EndReplay);
        }
    }

    /// Returns a Store for which the run has more than half of `max_pending_append_bytes` pending,
    /// if there is one. Core then delivers no Records to the run.
    ///
    /// Workflow code often appends something for each Record that it reads. If Core delivered more
    /// Records while the Store is slow, the pending appends could reach the limit. If an append
    /// still doesn't fit at the Workflow Task heartbeat, Core fails the Workflow Task.
    pub(in crate::worker::workflow) fn store_behind(&self) -> Option<&str> {
        let stores: BTreeSet<&str> = self.streams.keys().map(|(store, _)| &store[..]).collect();
        stores.into_iter().find(|store| {
            let (_, bytes) = self.pending_in(store);
            bytes > self.runtimes.settings(store).max_pending_append_bytes / 2
        })
    }

    /// Checks a new `SubscribeStream` command.
    ///
    /// Returns `None` if a command already ended the Workflow or the run stopped its Stream work.
    /// The caller then ignores the command.
    pub(in crate::worker::workflow) fn checked_subscription(
        &mut self,
        command: SubscribeStream,
    ) -> Result<Option<Subscription>, WFMachinesError> {
        if self.work != Work::Running {
            return Ok(None);
        }
        let SubscribeStream {
            seq,
            stream,
            after_offset,
            max_records,
            max_bytes,
        } = command;
        let last_seq = self.reads.last_seq();
        if seq <= last_seq {
            return Err(WFMachinesError::Stream(format!(
                "Stream subscription has seq {seq}, and it must be greater than {last_seq}"
            )));
        }
        self.reads.opened.insert(seq);
        let stream = checked(stream, || format!("Stream subscription {seq}"))?;
        // A replay reads the Records again, so it needs the Store too.
        self.runtimes.check_store(&stream)?;
        let offset = format!("The after_offset of Stream subscription {seq}");
        validate_offset(&after_offset, &offset, AnyReason::InvalidArgument)
            .map_err(|error| WFMachinesError::Stream(error.message))?;
        let max_records = match max_records {
            0 => MAX_PAGE_RECORDS,
            max => max.min(MAX_PAGE_RECORDS),
        };
        let max_bytes = match max_bytes {
            0 => MAX_PAGE_BYTES,
            max => max.min(MAX_PAGE_BYTES),
        };
        Ok(Some(Subscription {
            seq,
            stream,
            after_offset,
            max_records: max_records as i32,
            max_bytes: max_bytes as i64,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Checks that a long replay leaves time for the reads and for the completion. Without time for
    // the reads, a run that replays in each Workflow Task would make no progress. The server
    // refuses a completion after the timeout, and the next attempt would have to replay and read
    // everything again.
    //
    // The Workflow Task timeout in the test is 10 seconds, and the longest replay takes 11 seconds.
    // The server can give a retry that much time. A dev server test can't control exactly when a
    // replay ends.
    #[test]
    fn a_long_replay_leaves_time_for_the_completion() {
        let second = Duration::from_secs(1);
        let timeout = 10 * second;
        let received_at = Instant::now();
        for replay in (0..=110).map(|tenths| second * tenths / 10) {
            let mut reads = Reads::default();
            reads.task_received(received_at, 1);
            assert!(reads.task_went_live(received_at + replay, Some(timeout)));
            let limit = reads.limit.unwrap() - received_at;
            assert!(limit > replay, "{replay:?}: {limit:?}");
            if replay >= timeout {
                assert_eq!(limit - replay, second, "{replay:?}");
                continue;
            }
            if replay > 8 * second {
                assert_eq!(limit, (replay + timeout) / 2, "{replay:?}");
                continue;
            }
            assert!(limit - replay >= second, "{replay:?}: {limit:?}");
            assert!(limit <= 9 * second, "{replay:?}: {limit:?}");
        }
    }
}
