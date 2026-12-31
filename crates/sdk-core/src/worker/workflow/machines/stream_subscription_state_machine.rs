//! The state machine of one Stream subscription, from its `SubscribeStream` command to its end.
//!
//! The states say what Core does for the subscription in the Store. The run decides when to read
//! and when to deliver a page, because that depends on all its subscriptions and on the Workflow
//! Task (see `stream_reads`). A subscription has at most one read call and one page at a time.
//!
//! Workflow code can stop awaiting a subscription while its read waits. The read continues, and
//! Core uses its result if Workflow code awaits the subscription again in the same Workflow Task.
//!
//! When the Workflow Task completes, Core drops the page of a subscription that Workflow code
//! doesn't await, and stops its read. The cursor doesn't move, so the next read returns the same
//! Records again.

use super::{
    EventInfo, HistEventData, MachineError, OnEventWrapper, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError, fatal, nondeterminism,
    streams::{
        PageSize, RecordHash, RecordedDelivery, StreamEffect, Subscription,
        manager::{ReadCall, StreamCall},
        read_failure,
    },
};
use prost::Message;
use serde::Serialize;
use std::time::{Duration, Instant, SystemTime};
use temporalio_common::protos::{
    coresdk::{
        AsJsonPayloadExt,
        external_data::{
            StreamFailure, StreamReadBackoffData, StreamReadDelivery, StreamReadEntry,
            stream_read_delivery,
        },
        workflow_activation::{
            ResolveStreamRead, StreamReadBackoff, StreamRecords, resolve_stream_read,
        },
    },
    temporal::api::enums::v1::CommandType,
};
use temporalio_streams::proto::{ReadRecordsRequest, StreamRecord};

/// The minimum time between the delivery of a small page and the next read. It lets Records that
/// come one by one share an activation and a Store call. Core also pauses for this time if a Store
/// returned no Record before the end of the wait.
const SMALL_PAGE_PAUSE: Duration = Duration::from_millis(100);
/// The time between a read that found the storage service down and the next one. It doubles with
/// each failure, up to the maximum.
const FIRST_RETRY_PAUSE: Duration = Duration::from_millis(100);
const MAX_RETRY_PAUSE: Duration = Duration::from_secs(1);
/// The first backoff of a subscription. It doubles with each backoff until a read succeeds, up to
/// the maximum.
const FIRST_BACKOFF: Duration = Duration::from_secs(10);
const MAX_BACKOFF: Duration = Duration::from_secs(5 * 60);
/// The maximum size of the numbers and field names that a delivery adds to the JSON of a read
/// marker. It includes the hash of the subscription and the fields around the subscriptions.
const DELIVERY_BYTES: usize = 256;

fsm! {
    pub(super) name StreamSubscriptionMachine;
    command StreamSubscriptionCommand;
    error WFMachinesError;
    shared_state SharedState;

    // In a replay, each delivery comes from History. The first live Workflow Task ends this state.
    Replaying --(Replay(RecordedDelivery), shared on_replay) --> Replaying;
    Replaying --(Replay(RecordedDelivery), shared on_replay) --> Ended;
    Replaying --(NewTask, shared on_new_task) --> Idle;

    // Core hasn't read after the cursor in this Workflow Task.
    Idle --(Read(ReadLimits), shared on_read) --> Reading;
    // A read of this Workflow Task found no Record after the cursor.
    CaughtUp --(Read(ReadLimits), shared on_read) --> Reading;

    Reading --(Returned(ReadResult), shared on_returned) --> PageReady;
    Reading --(Returned(ReadResult), shared on_returned) --> CaughtUp;
    Reading --(Returned(ReadResult), shared on_returned) --> Idle;

    PageReady --(Deliver(Delivery), shared on_deliver) --> Idle;
    // A refusal ends the subscription.
    PageReady --(Deliver(Delivery), shared on_deliver) --> Ended;
    // The Workflow Task ends before Core delivers the page. The next one reads again, so its page
    // also has the Records that came after this read.
    PageReady --(Drop) --> Idle;
    // Workflow code doesn't await the subscription when the Workflow Task completes. If the read
    // went on, its page could stay in memory for as long as the run is parked.
    Reading --(Drop, on_drop) --> Idle;
    ReadingLast --(Drop, on_drop) --> Idle;

    // The last read before the Workflow Task ends. It leaves a watch if it finds no Record.
    Idle --(ReadLast(ReadLimits), shared on_read_last) --> ReadingLast;
    CaughtUp --(ReadLast(ReadLimits), shared on_read_last) --> ReadingLast;
    Reading --(ReadLast(ReadLimits), shared on_read_last) --> ReadingLast;

    ReadingLast --(Returned(ReadResult), shared on_returned) --> PageReady;
    ReadingLast --(Returned(ReadResult), shared on_returned) --> Watched;
    ReadingLast --(Returned(ReadResult), shared on_returned) --> Idle;

    // Another subscription received a page, so the Workflow Task goes on.
    Watched --(Read(ReadLimits), shared on_read) --> Reading;

    // The storage service has been down for too long, or the Store is behind with the appends of
    // the run. Workflow code waits with a Timer, so the run can park.
    Idle --(BackOff(StreamFailure), shared on_back_off) --> PageReady;
    Reading --(BackOff(StreamFailure), shared on_back_off) --> PageReady;
    ReadingLast --(BackOff(StreamFailure), shared on_back_off) --> PageReady;
    PageReady --(BackOff(StreamFailure), shared on_back_off) --> PageReady;

    // A new Workflow Task reads again, even if the Store still has the watch. The watch can be the
    // reason for the Workflow Task, and then the Stream has a new Record.
    CaughtUp --(NewTask) --> Idle;
    Watched --(NewTask) --> Idle;
    ReadingLast --(NewTask, on_new_task) --> Idle;

    Replaying --(Cancel) --> Ended;
    Idle --(Cancel) --> Ended;
    CaughtUp --(Cancel) --> Ended;
    Reading --(Cancel, on_cancel) --> Ended;
    ReadingLast --(Cancel, on_cancel) --> Ended;
    PageReady --(Cancel) --> Ended;
    // The Store keeps the watch. The next Record makes it due, and the notifier removes it after
    // the run rejects the wake or ends. A Store can also drop it when the Stream expires.
    Watched --(Cancel) --> Ended;
    // Workflow code can cancel a subscription twice, or after a refusal ended it.
    Ended --(Cancel) --> Ended;
}

/// What Core delivers to a subscription.
#[derive(Debug, Clone)]
pub(super) enum Page {
    /// At least one Record.
    Records(Vec<StreamRecord>),
    /// The Store refused the read.
    Refused(StreamFailure),
    /// Workflow code has to wait before it awaits the subscription again.
    Backoff(StreamReadBackoffData),
}

/// The result of a read call.
#[derive(Debug)]
pub(super) enum ReadResult {
    Page(Page),
    /// There was no Record. The `Instant` is the time of the response.
    NoRecord(Instant),
    /// There was no Record, and the Store keeps the watch of the read.
    Watched,
    /// The storage service was down or didn't respond. The `Instant` is the time of the failure.
    Unavailable(Instant, StreamFailure),
}

/// When Core delivers a page.
#[derive(Debug, Clone, Copy)]
pub(super) struct Delivery {
    /// The index of the activation with the page.
    pub(super) activation_index: u64,
    /// The Workflow time of the delivery.
    pub(super) time: SystemTime,
    pub(super) now: Instant,
}

/// How much the next read call reads, and until when it waits for a Record.
#[derive(Debug, Clone, Copy)]
pub(super) struct ReadLimits {
    pub(super) max_records: i32,
    pub(super) max_bytes: i64,
    /// `None` for the last read of the Workflow Task, which leaves a watch and doesn't wait.
    pub(super) until: Option<Instant>,
}

/// Creates the machine of a subscription. If `replays` is true, its deliveries come from History.
pub(super) fn new_stream_subscription(
    subscription: Subscription,
    replays: bool,
) -> StreamSubscriptionMachine {
    let state = if replays {
        Replaying.into()
    } else {
        Idle.into()
    };
    let shared = SharedState {
        subscription,
        awaited: false,
        waited: false,
        call: 0,
        not_before: None,
        failures: 0,
        outage: None,
        backoffs: 0,
        delivered: None,
    };
    StreamSubscriptionMachine::from_parts(state, shared)
}

impl StreamSubscriptionMachine {
    pub(super) fn subscription(&self) -> &Subscription {
        &self.shared_state.subscription
    }

    /// Returns true if Workflow code awaits the subscription and it hasn't ended.
    pub(super) fn is_awaited(&self) -> bool {
        self.shared_state.awaited && !self.has_ended()
    }

    /// Sets whether Workflow code awaits the subscription. Returns true if it starts to await the
    /// subscription for the first time since the last page.
    pub(super) fn set_awaited(&mut self, awaited: bool) -> bool {
        let shared = &mut self.shared_state;
        shared.awaited = awaited;
        let starts = awaited && !shared.waited;
        shared.waited |= awaited;
        starts
    }

    /// Returns true if the subscription received something since the last
    /// [`Self::take_marker_entry`].
    pub(super) fn has_marker_entry(&self) -> bool {
        self.shared_state.delivered.is_some()
    }

    /// Returns true if the activation with this index already has a page of the subscription.
    pub(super) fn is_delivered_in(&self, activation_index: u64) -> bool {
        let entry = self.shared_state.delivered.as_ref();
        let last = entry.and_then(|(entry, _)| entry.deliveries.last());
        last.is_some_and(|last| last.activation_index == activation_index)
    }

    /// Takes the entry of the subscription for the read marker of the Workflow Task.
    pub(super) fn take_marker_entry(&mut self) -> Option<StreamReadEntry> {
        let (entry, hash) = self.shared_state.delivered.take()?;
        Some(StreamReadEntry {
            hash: hash.finish(),
            ..entry
        })
    }

    pub(super) fn has_ended(&self) -> bool {
        matches!(self.state(), StreamSubscriptionMachineState::Ended(_))
    }

    /// Returns true while the Store hasn't responded to the read call.
    pub(super) fn is_reading(&self) -> bool {
        matches!(
            self.state(),
            StreamSubscriptionMachineState::Reading(_)
                | StreamSubscriptionMachineState::ReadingLast(_)
        )
    }

    pub(super) fn has_page(&self) -> bool {
        matches!(self.state(), StreamSubscriptionMachineState::PageReady(_))
    }

    pub(super) fn has_records(&self) -> bool {
        matches!(
            self.state(),
            StreamSubscriptionMachineState::PageReady(PageReady(Page::Records(_)))
        )
    }

    /// Returns the size of the page that Core can deliver next, or `None` if there is none.
    pub(super) fn page_size(&self) -> Option<PageSize> {
        let StreamSubscriptionMachineState::PageReady(PageReady(page)) = self.state() else {
            return None;
        };
        let shared = &self.shared_state;
        let entry = match shared.delivered {
            Some(_) => 0,
            None => json_size(&marker_entry(&shared.subscription)),
        };
        let (records, result): (&[_], _) = match page {
            Page::Records(records) => (records, 0),
            Page::Refused(failure) => (&[], json_size(failure)),
            Page::Backoff(backoff) => (&[], json_size(backoff)),
        };
        let bytes = records.iter().map(Message::encoded_len).sum();
        Some(PageSize {
            records: records.len(),
            bytes,
            marker_bytes: DELIVERY_BYTES + entry + result,
        })
    }

    /// Returns true if a read of this Workflow Task found no Record after the cursor.
    pub(super) fn has_caught_up(&self) -> bool {
        matches!(self.state(), StreamSubscriptionMachineState::CaughtUp(_))
    }

    /// Returns true if the read call waits for a Record until a time after `now`.
    pub(super) fn waits_after(&self, now: Instant) -> bool {
        matches!(
            self.state(),
            StreamSubscriptionMachineState::Reading(Reading { until }) if *until > Some(now)
        )
    }

    /// Returns true if Core has to make the last read before the Workflow Task can end.
    pub(super) fn needs_last_read(&self) -> bool {
        matches!(
            self.state(),
            StreamSubscriptionMachineState::Idle(_)
                | StreamSubscriptionMachineState::CaughtUp(_)
                | StreamSubscriptionMachineState::Reading(_)
        )
    }

    /// Returns true if the last read of this Workflow Task left a watch at the cursor.
    pub(super) fn is_watched(&self) -> bool {
        matches!(self.state(), StreamSubscriptionMachineState::Watched(_))
    }

    /// Returns true if `call` is the read call that waits for a response. The response to a call
    /// that Core stopped can still arrive.
    pub(super) fn waits_for(&self, call: u32) -> bool {
        self.is_reading() && self.shared_state.call == call
    }

    /// Returns the last failure if the storage service was down at the last read.
    pub(super) fn outage(&self) -> Option<&StreamFailure> {
        self.shared_state.outage.as_ref()
    }

    /// Returns true after a backoff, until Core delivers Records or a read finds no Record.
    pub(super) fn has_backed_off(&self) -> bool {
        self.shared_state.backoffs > 0
    }

    /// Prepares the subscription for a new live Workflow Task. It keeps a page that Core hasn't
    /// delivered, and a read that still waits for a Record.
    pub(super) fn new_task(&mut self) -> Result<Vec<MachineResponse>, WFMachinesError> {
        if matches!(
            self.state(),
            StreamSubscriptionMachineState::Replaying(_)
                | StreamSubscriptionMachineState::CaughtUp(_)
                | StreamSubscriptionMachineState::ReadingLast(_)
                | StreamSubscriptionMachineState::Watched(_)
        ) {
            return self.handle(StreamSubscriptionMachineEvents::NewTask);
        }
        Ok(vec![])
    }

    pub(super) fn handle(
        &mut self,
        event: StreamSubscriptionMachineEvents,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        let event_name = event.to_string();
        let commands = OnEventWrapper::on_event_mut(self, event).map_err(|e| match e {
            MachineError::InvalidTransition => fatal!(
                "Invalid transition of Stream subscription {} on {event_name} in {}",
                self.shared_state.subscription.seq,
                self.state()
            ),
            MachineError::Underlying(e) => e,
        })?;
        let mut responses = vec![];
        for command in commands {
            responses.extend(self.adapt_response(command, None)?);
        }
        Ok(responses)
    }
}

#[derive(Clone)]
pub(super) struct SharedState {
    /// The command of the subscription. Its `after_offset` is the cursor, which moves to the last
    /// Record of each page that Core delivers.
    subscription: Subscription,
    /// Workflow code awaits the subscription.
    awaited: bool,
    /// Workflow code awaited the subscription at least once since its last page.
    waited: bool,
    /// The number of the last read call.
    call: u32,
    /// When the next read call can start.
    not_before: Option<Instant>,
    /// The number of read calls that failed in a row because of an outage. A backoff resets it.
    failures: u32,
    /// The failure of the last one of those calls.
    outage: Option<StreamFailure>,
    /// The number of backoffs in a row. A delivery of Records or a read that finds no Record resets
    /// it.
    ///
    /// History doesn't have such a read. So a replay counts from 0 again at a recorded backoff with
    /// the first duration. It does the same when it ends, if Workflow code awaited the subscription
    /// again and got no delivery.
    backoffs: u32,
    /// The entry of the subscription in the next read marker, with the hash of its Records so far.
    delivered: Option<(StreamReadEntry, RecordHash)>,
}

impl SharedState {
    /// Adds a delivery to the entry of the subscription for the read marker. Call it before the
    /// cursor moves.
    fn record_delivery(
        &mut self,
        delivery: Delivery,
        records: &[StreamRecord],
        result: stream_read_delivery::Result,
    ) {
        let (entry, hash) = self
            .delivered
            .get_or_insert_with(|| (marker_entry(&self.subscription), RecordHash::default()));
        records.iter().for_each(|record| hash.add(record));
        entry.deliveries.push(StreamReadDelivery {
            activation_index: delivery.activation_index,
            time: Some(delivery.time.into()),
            result: Some(result),
        });
    }

    fn read_call(&mut self, limits: ReadLimits) -> StreamSubscriptionCommand {
        let ReadLimits {
            max_records,
            max_bytes,
            until,
        } = limits;
        self.call += 1;
        let subscription = &self.subscription;
        // The last read starts immediately, also after a small page or an outage.
        let not_before = self.not_before.take().filter(|_| until.is_some());
        StreamSubscriptionCommand::Read(ReadCall {
            seq: subscription.seq,
            call: self.call,
            store: subscription.stream.store.clone(),
            not_before,
            until,
            request: ReadRecordsRequest {
                stream_id: subscription.stream.id.clone(),
                after_offset: subscription.after_offset.clone(),
                max_records: max_records.min(subscription.max_records),
                max_bytes: max_bytes.min(subscription.max_bytes),
                ..Default::default()
            },
        })
    }

    /// Updates the outage and the time of the next read call from the `result` of the last one.
    fn read_returned(&mut self, result: &ReadResult) {
        let ReadResult::Unavailable(now, failure) = result else {
            self.failures = 0;
            self.outage = None;
            // Records reset the backoff only when Core delivers them. Until then, the run can hold
            // them back.
            if matches!(result, ReadResult::NoRecord(_) | ReadResult::Watched) {
                self.backoffs = 0;
            }
            return;
        };
        let pause = FIRST_RETRY_PAUSE * (1 << self.failures.min(4));
        self.failures += 1;
        self.outage = Some(failure.clone());
        self.not_before = Some(*now + pause.min(MAX_RETRY_PAUSE));
    }

    /// Returns the next backoff. Its delivery counts it, because Core can drop the page before
    /// that.
    fn back_off(&mut self, cause: StreamFailure) -> Page {
        let duration = FIRST_BACKOFF * (1 << self.backoffs.min(5));
        self.failures = 0;
        self.outage = None;
        self.not_before = None;
        Page::Backoff(StreamReadBackoffData {
            duration: duration.min(MAX_BACKOFF).try_into().ok(),
            cause: Some(cause),
        })
    }
}

/// Returns the entry of `subscription` for the next read marker, without a delivery.
fn marker_entry(subscription: &Subscription) -> StreamReadEntry {
    StreamReadEntry {
        seq: subscription.seq,
        stream_id: subscription.stream.id.clone(),
        store: subscription.stream.store.clone(),
        after_offset: subscription.after_offset.clone(),
        ..Default::default()
    }
}

fn json_size(data: &impl Serialize) -> usize {
    let json = data.as_json_payload();
    json.expect("The data of a read marker has a JSON form")
        .data
        .len()
}

fn backoff_status(backoff: &StreamReadBackoffData) -> resolve_stream_read::Status {
    resolve_stream_read::Status::Backoff(StreamReadBackoff {
        backoff_duration: backoff.duration,
    })
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamSubscriptionCommand {
    #[display("Read")]
    Read(ReadCall),
    #[display("StopRead")]
    StopRead,
    #[display("Deliver")]
    Deliver {
        status: resolve_stream_read::Status,
        /// The Workflow time of the delivery.
        time: Option<SystemTime>,
    },
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Replaying;

impl Replaying {
    fn on_replay(
        self,
        shared: &mut SharedState,
        delivery: RecordedDelivery,
    ) -> StreamSubscriptionMachineTransition<ReplayingOrEnded> {
        let subscription = &mut shared.subscription;
        let seq = subscription.seq;
        let stream = &subscription.stream;
        if (&stream.id, &stream.store) != (&delivery.stream_id, &delivery.store) {
            return TransitionResult::Err(nondeterminism!(
                "Workflow code opened Stream subscription {seq} to Stream `{}` in Store `{}`, and \
                 History has a delivery of Stream `{}` in Store `{}` to it",
                stream.id,
                stream.store,
                delivery.stream_id,
                delivery.store
            ));
        }
        if subscription.after_offset != delivery.after_offset {
            return TransitionResult::Err(nondeterminism!(
                "Stream subscription {seq} is at another offset of Stream `{}` than in History",
                stream.id
            ));
        }
        if !shared.awaited {
            return TransitionResult::Err(nondeterminism!(
                "Workflow code doesn't await Stream subscription {seq}, and History has a delivery \
                 to it"
            ));
        }
        shared.waited = false;
        if let Some(last) = delivery.records.last() {
            subscription.after_offset = last.offset.clone();
        }
        let (status, next) = match delivery.result {
            stream_read_delivery::Result::Records(_) => {
                shared.backoffs = 0;
                let records = delivery.records;
                let records = resolve_stream_read::Status::Records(StreamRecords { records });
                (records, Self.into())
            }
            stream_read_delivery::Result::Backoff(backoff) => {
                // A backoff with the first duration was the first one after a reset in the first
                // run.
                let duration = backoff.duration.and_then(|time| time.try_into().ok());
                if duration <= Some(FIRST_BACKOFF) {
                    shared.backoffs = 0;
                }
                shared.backoffs += 1;
                (backoff_status(&backoff), Self.into())
            }
            stream_read_delivery::Result::Failure(failure) => {
                let failed = resolve_stream_read::Status::Failed(read_failure(&failure));
                (failed, Ended.into())
            }
        };
        let deliver = StreamSubscriptionCommand::Deliver {
            status,
            time: delivery.time,
        };
        TransitionResult::ok([deliver], next)
    }

    // Workflow code awaited the subscription again, and History has no delivery after that. Most
    // likely the read found no Record, so the next backoff is a first one.
    //
    // History has nothing for such a read, so this is a guess. It's wrong if that Workflow Task
    // ended before a read returned, for example for a command during an outage. The next backoff
    // is then shorter than in a run that stayed in the cache, which costs one more Workflow Task.
    // Without the reset, one failed read after a long quiet time would delay a Record by the
    // backoff of the last outage.
    fn on_new_task(self, shared: &mut SharedState) -> StreamSubscriptionMachineTransition<Idle> {
        if shared.waited {
            shared.backoffs = 0;
        }
        TransitionResult::ok([], Idle)
    }
}

/// The transitions that start a read call, which are the same in each state. If the state has an
/// open call, the new call takes its place.
trait StartRead: Sized {
    fn on_read(
        self,
        shared: &mut SharedState,
        limits: ReadLimits,
    ) -> StreamSubscriptionMachineTransition<Reading> {
        let until = limits.until;
        TransitionResult::ok([shared.read_call(limits)], Reading { until })
    }

    fn on_read_last(
        self,
        shared: &mut SharedState,
        limits: ReadLimits,
    ) -> StreamSubscriptionMachineTransition<ReadingLast> {
        TransitionResult::commands([shared.read_call(limits)])
    }
}

impl StartRead for Idle {}
impl StartRead for CaughtUp {}
impl StartRead for Reading {}
impl StartRead for Watched {}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Idle;

impl Idle {
    fn on_back_off(
        self,
        shared: &mut SharedState,
        cause: StreamFailure,
    ) -> StreamSubscriptionMachineTransition<PageReady> {
        TransitionResult::ok([], PageReady(shared.back_off(cause)))
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct CaughtUp;

#[derive(Debug, Clone, derive_more::Display)]
#[display("Reading")]
pub(super) struct Reading {
    /// Until when the call waits for a Record.
    until: Option<Instant>,
}

impl Reading {
    fn on_returned(
        self,
        shared: &mut SharedState,
        result: ReadResult,
    ) -> StreamSubscriptionMachineTransition<PageReadyOrCaughtUpOrIdle> {
        shared.read_returned(&result);
        let state = match result {
            ReadResult::Page(page) => PageReady(page).into(),
            ReadResult::NoRecord(at) => {
                // A Store can return before the end of the wait. Without a pause, Core would call
                // it again and again until then.
                if self.until > Some(at) {
                    shared.not_before = Some(at + SMALL_PAGE_PAUSE);
                }
                CaughtUp.into()
            }
            ReadResult::Watched => CaughtUp.into(),
            ReadResult::Unavailable(..) => Idle.into(),
        };
        TransitionResult::ok([], state)
    }

    fn on_back_off(
        self,
        shared: &mut SharedState,
        cause: StreamFailure,
    ) -> StreamSubscriptionMachineTransition<PageReady> {
        ReadingLast.on_back_off(shared, cause)
    }

    fn on_drop(self) -> StreamSubscriptionMachineTransition<Idle> {
        TransitionResult::commands([StreamSubscriptionCommand::StopRead])
    }

    fn on_cancel(self) -> StreamSubscriptionMachineTransition<Ended> {
        TransitionResult::commands([StreamSubscriptionCommand::StopRead])
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct ReadingLast;

impl ReadingLast {
    fn on_returned(
        self,
        shared: &mut SharedState,
        result: ReadResult,
    ) -> StreamSubscriptionMachineTransition<PageReadyOrWatchedOrIdle> {
        shared.read_returned(&result);
        let state = match result {
            ReadResult::Page(page) => PageReady(page).into(),
            ReadResult::Watched => Watched.into(),
            ReadResult::NoRecord(_) | ReadResult::Unavailable(..) => Idle.into(),
        };
        TransitionResult::ok([], state)
    }

    fn on_back_off(
        self,
        shared: &mut SharedState,
        cause: StreamFailure,
    ) -> StreamSubscriptionMachineTransition<PageReady> {
        let page = PageReady(shared.back_off(cause));
        TransitionResult::ok([StreamSubscriptionCommand::StopRead], page)
    }

    // The read can still leave a watch. Core can't tell if that watch is the reason for the new
    // Workflow Task, so it stops the call and reads again.
    fn on_new_task(self) -> StreamSubscriptionMachineTransition<Idle> {
        TransitionResult::commands([StreamSubscriptionCommand::StopRead])
    }

    fn on_drop(self) -> StreamSubscriptionMachineTransition<Idle> {
        TransitionResult::commands([StreamSubscriptionCommand::StopRead])
    }

    fn on_cancel(self) -> StreamSubscriptionMachineTransition<Ended> {
        TransitionResult::commands([StreamSubscriptionCommand::StopRead])
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Watched;

#[derive(Debug, Clone, derive_more::Display)]
#[display("PageReady")]
pub(super) struct PageReady(Page);

impl PageReady {
    fn on_back_off(
        self,
        shared: &mut SharedState,
        cause: StreamFailure,
    ) -> StreamSubscriptionMachineTransition<PageReady> {
        Idle.on_back_off(shared, cause)
    }

    fn on_deliver(
        self,
        shared: &mut SharedState,
        delivery: Delivery,
    ) -> StreamSubscriptionMachineTransition<IdleOrEnded> {
        let time = Some(delivery.time);
        shared.waited = false;
        let records = match self.0 {
            Page::Records(records) => records,
            Page::Refused(failure) => {
                let status = resolve_stream_read::Status::Failed(read_failure(&failure));
                let result = stream_read_delivery::Result::Failure(failure);
                shared.record_delivery(delivery, &[], result);
                let deliver = StreamSubscriptionCommand::Deliver { status, time };
                return TransitionResult::ok([deliver], Ended.into());
            }
            Page::Backoff(backoff) => {
                shared.backoffs += 1;
                let status = backoff_status(&backoff);
                let result = stream_read_delivery::Result::Backoff(backoff);
                shared.record_delivery(delivery, &[], result);
                let deliver = StreamSubscriptionCommand::Deliver { status, time };
                return TransitionResult::ok([deliver], Idle.into());
            }
        };
        shared.backoffs = 0;
        let count = stream_read_delivery::Result::Records(records.len() as u32);
        shared.record_delivery(delivery, &records, count);
        let subscription = &mut shared.subscription;
        let bytes: usize = records.iter().map(Message::encoded_len).sum();
        let small = records.len() * 2 < subscription.max_records as usize
            && bytes as i64 * 2 < subscription.max_bytes;
        shared.not_before = small.then(|| delivery.now + SMALL_PAGE_PAUSE);
        if let Some(last) = records.last() {
            subscription.after_offset = last.offset.clone();
        }
        let status = resolve_stream_read::Status::Records(StreamRecords { records });
        let deliver = StreamSubscriptionCommand::Deliver { status, time };
        TransitionResult::ok([deliver], Idle.into())
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Ended;

impl From<Replaying> for Ended {
    fn from(_: Replaying) -> Self {
        Self
    }
}

impl From<Idle> for Ended {
    fn from(_: Idle) -> Self {
        Self
    }
}

impl From<CaughtUp> for Ended {
    fn from(_: CaughtUp) -> Self {
        Self
    }
}

impl From<PageReady> for Ended {
    fn from(_: PageReady) -> Self {
        Self
    }
}

impl From<Watched> for Ended {
    fn from(_: Watched) -> Self {
        Self
    }
}

impl From<CaughtUp> for Idle {
    fn from(_: CaughtUp) -> Self {
        Self
    }
}

impl From<Watched> for Idle {
    fn from(_: Watched) -> Self {
        Self
    }
}

impl From<PageReady> for Idle {
    fn from(_: PageReady) -> Self {
        Self
    }
}

impl WFMachinesAdapter for StreamSubscriptionMachine {
    fn adapt_response(
        &self,
        my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        let seq = self.shared_state.subscription.seq;
        Ok(match my_command {
            StreamSubscriptionCommand::Read(call) => {
                let call = StreamCall::Read(call);
                vec![MachineResponse::Stream(StreamEffect::Read(call))]
            }
            StreamSubscriptionCommand::StopRead => {
                let call = StreamCall::StopRead { seq };
                vec![MachineResponse::Stream(StreamEffect::Read(call))]
            }
            StreamSubscriptionCommand::Deliver { status, time } => {
                let read = ResolveStreamRead {
                    seq,
                    status: Some(status),
                };
                vec![
                    read.into(),
                    // Workflow code measures the wait for a Record with the Workflow time.
                    MachineResponse::UpdateWFTime(time),
                ]
            }
        })
    }
}

// A subscription has no command for the server and no event in History.
impl TryFrom<HistEventData> for StreamSubscriptionMachineEvents {
    type Error = WFMachinesError;

    fn try_from(e: HistEventData) -> Result<Self, Self::Error> {
        Err(nondeterminism!(
            "StreamSubscriptionMachine does not handle {}",
            e.event
        ))
    }
}

impl TryFrom<CommandType> for StreamSubscriptionMachineEvents {
    type Error = WFMachinesError;

    fn try_from(c: CommandType) -> Result<Self, Self::Error> {
        Err(nondeterminism!(
            "StreamSubscriptionMachine does not handle command type {c:?}"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{StreamSubscriptionMachineEvents as Event, *};
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use temporalio_common::protos::coresdk::external_data::StreamReadMarkerData;
    use temporalio_streams::{
        ids::MAX_OFFSET_BYTES,
        proto::{StreamErrorReason, sdk::StreamRef},
    };

    // Core never counts fewer bytes for the pages of a Workflow Task than their read marker has.
    // The server refuses a completion that is too large, and the retry would deliver the same pages
    // again. The JSON of a string can be much longer than the string.
    //
    // An integration test would have to compare the sizes too, and it can't try so many strings.
    #[test]
    fn the_counted_size_covers_the_read_marker() {
        let limits = ReadLimits {
            max_records: 1,
            max_bytes: 1,
            until: None,
        };
        for seed in 0..500 {
            let mut rng = StdRng::seed_from_u64(seed);
            let text = |rng: &mut StdRng| {
                let letters = ['a', '"', '\\', '\n', '\u{1}', '\u{2028}', 'é'];
                let size = rng.random_range(1..1000);
                let text = (0..size).map(|_| letters[rng.random_range(0..letters.len())]);
                text.collect::<String>()
            };
            let offset = |rng: &mut StdRng| vec![255; rng.random_range(0..=MAX_OFFSET_BYTES)];
            let mut counted = 0;
            let mut subscriptions = vec![];
            for seq in 1..=rng.random_range(1..=4) {
                let subscription = Subscription {
                    seq,
                    stream: StreamRef {
                        id: text(&mut rng),
                        store: text(&mut rng),
                    },
                    after_offset: offset(&mut rng),
                    max_records: 1,
                    max_bytes: 1,
                };
                let mut machine = new_stream_subscription(subscription, false);
                for _ in 0..rng.random_range(1..5) {
                    let failure = StreamFailure {
                        reason: StreamErrorReason::StoreUnavailable
                            .as_str_name()
                            .to_string(),
                        message: text(&mut rng),
                    };
                    let page = match rng.random_range(0..3) {
                        0 => Page::Refused(failure),
                        1 => machine.shared_state.back_off(failure),
                        _ => Page::Records(vec![StreamRecord {
                            offset: offset(&mut rng),
                            ..Default::default()
                        }]),
                    };
                    let delivery = Delivery {
                        activation_index: rng.random(),
                        time: SystemTime::now(),
                        now: Instant::now(),
                    };
                    for event in [Event::Read(limits), Event::Returned(ReadResult::Page(page))] {
                        machine.handle(event).unwrap();
                    }
                    counted += machine.page_size().unwrap().marker_bytes;
                    machine.handle(Event::Deliver(delivery)).unwrap();
                    if machine.has_ended() {
                        break;
                    }
                }
                subscriptions.extend(machine.take_marker_entry());
            }
            let marker = json_size(&StreamReadMarkerData {
                subscriptions,
                suggest_continue_as_new: false,
            });
            assert!(marker <= counted, "seed {seed}: {marker} > {counted}");
        }
    }
}
