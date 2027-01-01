//! Schedules the reads and the page deliveries of all Stream subscriptions of a run, and decides
//! how long they keep the Workflow Task open.
//!
//! `StreamSubscriptionMachine` tracks the read call and the page of one subscription. The decisions
//! here depend on all subscriptions of the run and on its Workflow Task.

use super::{MachineKey, Machines, ProtoCmdAttrs, Result, WFMachinesError, WorkflowMachines};
use crate::worker::workflow::{
    machines::{
        NewMachineWithCommand,
        stream_marker_state_machine::stream_read_marker,
        stream_subscription_state_machine::{
            Delivery, Page, ReadLimits, ReadResult, StreamSubscriptionMachine,
            StreamSubscriptionMachineEvents as Event, new_stream_subscription,
        },
    },
    nondeterminism,
    streams::{TaskEnd, recorded},
};
use prost::Message;
use std::{
    collections::BTreeSet,
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::{
    coresdk::{
        external_data::StreamReadMarkerData, workflow_activation::workflow_activation_job,
        workflow_commands::SubscribeStream,
    },
    temporal::api::{command::v1::Command as ProtoCommand, enums::v1::CommandType},
};
use temporalio_streams::{
    AnyError, AnyReason, ReadError, ReadReason,
    proto::{ReadRecordsResponse, StreamRecord},
};

/// The number of bytes that the new read calls of a run share. Each awaited subscription gets an
/// equal part as the limit of its page.
const MAX_RUN_READ_BYTES: i64 = 16 * 1024 * 1024;
/// The longest read window. A user can set `Duration::MAX`, and the sum of an `Instant` and
/// `Duration::MAX` overflows.
const MAX_READ_WINDOW: Duration = Duration::from_secs(365 * 24 * 60 * 60);
/// The minimum time by which Core shortens a Timer. A shorter delay is normal for a Workflow Task
/// without reads, and a Timer isn't that exact.
const MIN_HELD_TIME: Duration = Duration::from_millis(10);
/// How long a run can keep its Workflow Task slot for reads, across Workflow Tasks. After that, the
/// next Workflow Task comes through the Task Queue, so another run can use the slot first.
const MAX_SLOT_TIME: Duration = Duration::from_secs(8);

impl WorkflowMachines {
    pub(super) fn subscribe_stream(&mut self, command: SubscribeStream) -> Result<()> {
        if let Some(subscription) = self.streams.checked_subscription(command)? {
            let seq = subscription.seq;
            let machine = new_stream_subscription(subscription, !self.can_read_streams());
            let mkey = self.all_machines.insert(machine.into());
            self.stream_subscriptions.insert(seq, mkey);
        }
        Ok(())
    }

    /// Ends subscription `seq`. Does nothing if it already ended.
    pub(super) fn cancel_stream_subscription(&mut self, seq: u32) -> Result<()> {
        self.streams.reads.check_opened(seq)?;
        match self.stream_subscriptions.get(&seq) {
            Some(mkey) => self.subscription_event(*mkey, Event::Cancel),
            None => Ok(()),
        }
    }

    /// Ends every subscription, because a command ended the Workflow.
    pub(super) fn end_stream_subscriptions(&mut self) -> Result<()> {
        for mkey in self.stream_subscriptions.clone().into_values() {
            self.subscription_event(mkey, Event::Cancel)?;
        }
        Ok(())
    }

    pub(super) fn has_stream_subscriptions(&self) -> bool {
        !self.stream_subscriptions.is_empty()
    }

    /// Sets the subscriptions that Workflow code awaits. The read window starts if Workflow code
    /// awaits one for the first time since its last page.
    pub(crate) fn await_stream_subscriptions(&mut self, seqs: Vec<u32>) -> Result<()> {
        for seq in &seqs {
            self.streams.reads.check_opened(*seq)?;
        }
        let awaited = BTreeSet::from_iter(seqs);
        for (seq, mkey) in self.stream_subscriptions.clone() {
            let subscription = self.subscription(mkey);
            if subscription.has_ended() && !subscription.has_marker_entry() {
                // Core walks this map at each completion, so an ended subscription leaves it. The
                // machine itself stays in `all_machines` until the run leaves the cache.
                self.stream_subscriptions.remove(&seq);
                continue;
            }
            let starts = self
                .subscription_mut(mkey)
                .set_awaited(awaited.contains(&seq));
            // A wait that started in a replayed Workflow Task gets no read window.
            if starts && self.can_read_streams() {
                self.extend_read_window(mkey, Instant::now());
            }
        }
        // Workflow code can cancel its last subscription before the Workflow Task completes.
        if self.has_stream_subscriptions() {
            for timer in self.held_timers.values_mut() {
                timer.beside_read = true;
            }
        }
        Ok(())
    }

    /// Handles the Records that Core read again for subscription `seq`. The replay goes on when
    /// Core has the Records of each subscription in the marker.
    pub(super) fn stream_records_read_again(
        &mut self,
        seq: u32,
        records: Result<Vec<StreamRecord>, String>,
    ) -> Result<()> {
        self.streams.records_read_again(seq, records)?;
        self.release_held_local_activity_resolutions_if_idle()?;
        self.replay_stream_reads()?;
        // If lang gets no activation now, no completion would find a delivery that is left over.
        if !self.streams.waits_for_recorded_reads() && !self.activation_needed() {
            self.streams.recorded_reads_are_delivered()?;
        }
        Ok(())
    }

    /// Repeats the deliveries that History has for the next activation. Call it after
    /// [`Self::await_stream_subscriptions`], because Core delivers only to an awaited subscription.
    pub(crate) fn replay_stream_reads(&mut self) -> Result<()> {
        if self.streams.waits_for_recorded_reads() {
            return Ok(());
        }
        let activation = self.activation_order.current_index();
        let mut last_seq = None;
        for (seq, delivery) in self.streams.take_due_reads(activation) {
            // Lang gets at most one page of a subscription in an activation.
            if last_seq.replace(seq) == Some(seq) {
                return Err(nondeterminism!(
                    "History has two deliveries to Stream subscription {seq} that are due in one \
                     activation, so Workflow code opened it later than in History"
                ));
            }
            let open = self.stream_subscriptions.get(&seq).copied();
            let open = open.filter(|mkey| !self.subscription(*mkey).has_ended());
            let Some(mkey) = open else {
                return Err(nondeterminism!(
                    "Stream subscription {seq} has ended, and History has a delivery to it"
                ));
            };
            let records = &delivery.records;
            let bytes = records.iter().map(Message::encoded_len).sum();
            self.streams.reads.count_delivery(records.len(), bytes);
            self.subscription_event(mkey, Event::Replay(delivery))?;
        }
        Ok(())
    }

    /// Starts a new live Workflow Task for the subscriptions. It does this without a subscription
    /// too, because Workflow code can open the first one later in the Workflow Task.
    pub(super) fn stream_reads_go_live(&mut self) -> Result<()> {
        if !self.can_read_streams() {
            return Ok(());
        }
        self.streams.end_read_replay();
        let timeout = self.workflow_task_timeout();
        if !self.streams.reads.task_went_live(Instant::now(), timeout) {
            return Ok(());
        }
        for mkey in self.stream_subscriptions.clone().into_values() {
            let responses = self.subscription_mut(mkey).new_task()?;
            self.process_machine_responses(mkey, responses)?;
        }
        Ok(())
    }

    /// Handles the response of the Store to read call `call` of subscription `seq`.
    pub(super) fn stream_read_returned(
        &mut self,
        seq: u32,
        call: u32,
        response: Result<ReadRecordsResponse, ReadError>,
    ) -> Result<()> {
        let Some(mkey) = self.stream_subscriptions.get(&seq).copied() else {
            return Ok(());
        };
        if !self.subscription(mkey).waits_for(call) {
            return Ok(());
        }
        let result = match response {
            Ok(page) if !page.records.is_empty() => ReadResult::Page(Page::Records(page.records)),
            Ok(page) if page.watched => ReadResult::Watched,
            Ok(_) => ReadResult::NoRecord(Instant::now()),
            Err(error) => match error.reason {
                ReadReason::NotFound
                | ReadReason::Expired
                | ReadReason::OffsetTooHigh
                | ReadReason::Other(AnyReason::StoreCorrupt) => {
                    ReadResult::Page(Page::Refused(recorded(&error)))
                }
                ReadReason::Other(AnyReason::StoreUnavailable) => {
                    ReadResult::Unavailable(Instant::now(), recorded(&error))
                }
                // The setup of the Worker or the Store is wrong. A deploy can fix it, so Workflow
                // code must not get an error for it.
                _ => {
                    let id = &self.subscription(mkey).subscription().stream.id;
                    let failure = format!("Core can't read Stream `{id}`: {error}");
                    self.streams.reads.setup_failure = Some(failure);
                    ReadResult::NoRecord(Instant::now())
                }
            },
        };
        self.subscription_event(mkey, Event::Returned(result))
    }

    /// Queues the page of each awaited subscription for the next activation, and starts the next
    /// reads. If there is no page and the Workflow Task has to end, makes the last reads as
    /// [`TaskEnd`] describes.
    ///
    /// Call it when lang has no outstanding activation and something changed, for example when a
    /// read returned.
    pub(crate) fn drive_stream_reads(&mut self) -> Result<()> {
        if !self.has_live_subscriptions() {
            return Ok(());
        }
        // A retry of a failed Workflow Task sends its appends again. So Core first completes a
        // Workflow Task that already has something for History, and fails the next one.
        if !self.has_output()
            && let Some(failure) = self.streams.reads.setup_failure.take()
        {
            return Err(WFMachinesError::Stream(failure));
        }
        let now = Instant::now();
        let end = self.stream_task_end(now);
        self.back_off_stream_reads(end)?;
        if self.delivers_stream_pages(end) {
            // The clock of the Worker can differ from the server's, so the Workflow time starts at
            // the start time that the server gave the Workflow Task.
            let started = self.wft_start_time.unwrap_or(SystemTime::UNIX_EPOCH);
            let delivery = Delivery {
                activation_index: self.activation_order.current_index(),
                time: started + self.streams.reads.time_since_received(now),
                now,
            };
            let holds_records = self.streams.store_behind().is_some();
            for mkey in self.awaited_subscriptions() {
                let subscription = self.subscription(mkey);
                let Some(size) = subscription.page_size() else {
                    continue;
                };
                // An activation has at most one page for each subscription. The next activation can
                // already have one that lang hasn't received.
                if subscription.is_delivered_in(delivery.activation_index)
                    || (holds_records && subscription.has_records())
                {
                    continue;
                }
                if !self.streams.reads.count_page(size) {
                    break;
                }
                // The completion will have a read marker, so the server can't drop the Workflow
                // Task.
                if self.update_only_task {
                    self.update_only_task_goes_on()?;
                }
                self.subscription_event(mkey, Event::Deliver(delivery))?;
                self.extend_read_window(mkey, now);
            }
        }
        // A delivery started a new read window, so Core reads on while lang handles the page.
        if self.activation_needed() {
            return self.start_stream_reads();
        }
        match self.stream_task_end(now) {
            None => self.start_stream_reads(),
            Some(TaskEnd::Limit | TaskEnd::DueTimer) => Ok(()),
            Some(TaskEnd::Quiet) => {
                self.start_stream_reads()?;
                // A read that started beside other local work can wait past the read window.
                self.make_last_reads(|read| read.has_caught_up() || read.waits_after(now))
            }
            Some(TaskEnd::Hurry) => {
                for mkey in self.awaited_subscriptions() {
                    if self.subscription(mkey).has_page() {
                        self.subscription_event(mkey, Event::Drop)?;
                    }
                }
                if self.streams.reads.made_last_reads {
                    return Ok(());
                }
                self.streams.reads.made_last_reads = true;
                self.make_last_reads(StreamSubscriptionMachine::needs_last_read)
            }
        }
    }

    /// Prepares a backoff for each awaited subscription that can't read because of a Store outage,
    /// or whose Records wait for the pending appends of the run. Workflow code then waits for a
    /// Timer and doesn't receive an error.
    ///
    /// Core first retries until the limit of the Workflow Task. If the last result of the
    /// subscription was a backoff, Core retries for only one read window.
    fn back_off_stream_reads(&mut self, end: Option<TaskEnd>) -> Result<()> {
        let behind = self.streams.store_behind().map(|store| {
            let message = format!(
                "The pending appends of the run to Store `{store}` have more than half of its \
                 max_pending_append_bytes"
            );
            recorded(&AnyError::store_unavailable(message))
        });
        for mkey in self.awaited_subscriptions() {
            let subscription = self.subscription(mkey);
            let gives_up = match end {
                Some(TaskEnd::Limit) => true,
                Some(TaskEnd::Quiet) => subscription.has_backed_off(),
                _ => false,
            };
            let held = behind.as_ref().filter(|_| subscription.has_records());
            if gives_up && let Some(cause) = subscription.outage().or(held).cloned() {
                self.subscription_event(mkey, Event::BackOff(cause))?;
            }
        }
        Ok(())
    }

    /// Starts a read for each awaited subscription that has no read and no page. The read waits for
    /// a Record until the end of the read window. If the window is over, it doesn't wait.
    pub(crate) fn start_stream_reads(&mut self) -> Result<()> {
        if !self.has_live_subscriptions() {
            return Ok(());
        }
        let now = Instant::now();
        let end = self.stream_task_end(now);
        if !matches!(end, None | Some(TaskEnd::Quiet)) {
            return Ok(());
        }
        let limit = self.streams.reads.limit.unwrap_or(now);
        let until = match end {
            Some(_) => now,
            // Something else keeps the Workflow Task open until its limit.
            None => self.streams.reads.open_window(now).unwrap_or(limit),
        };
        let limits = self.read_limits(Some(until.min(limit)));
        for mkey in self.awaited_subscriptions() {
            let subscription = self.subscription(mkey);
            let has_read = subscription.is_reading()
                || subscription.has_page()
                // After the read window, this subscription needs only its last read, or already
                // made it.
                || (end.is_some() && (subscription.has_caught_up() || subscription.is_watched()));
            if !has_read {
                self.subscription_event(mkey, Event::Read(limits))?;
            }
        }
        Ok(())
    }

    /// Makes the last read of the Workflow Task for each awaited subscription that `needs_read`.
    fn make_last_reads(
        &mut self,
        needs_read: impl Fn(&StreamSubscriptionMachine) -> bool,
    ) -> Result<()> {
        let limits = self.read_limits(None);
        for mkey in self.awaited_subscriptions() {
            if needs_read(self.subscription(mkey)) {
                self.subscription_event(mkey, Event::ReadLast(limits))?;
            }
        }
        Ok(())
    }

    /// Returns the limits of the next read of each awaited subscription.
    fn read_limits(&self, until: Option<Instant>) -> ReadLimits {
        ReadLimits {
            max_records: self.streams.reads.max_records(),
            max_bytes: MAX_RUN_READ_BYTES / self.awaited_subscriptions().len().max(1) as i64,
            until,
        }
    }

    fn extend_read_window(&mut self, mkey: MachineKey, now: Instant) {
        let store = &self.subscription(mkey).subscription().stream.store;
        let window = self.streams.runtimes.settings(store).read_window;
        let window = window.min(MAX_READ_WINDOW);
        self.streams.reads.extend_window(now + window);
    }

    /// Returns why the live Workflow Task has to end, or `None` if Core can wait for Records in it.
    fn stream_task_end(&self, now: Instant) -> Option<TaskEnd> {
        let reads = &self.streams.reads;
        if reads.at_limit(now) {
            return Some(TaskEnd::Limit);
        }
        // A Local Activity or a flush keeps the Workflow Task open, and everything else waits for
        // it. So only the limit ends the Workflow Task.
        if self.other_local_work() > 0 {
            return None;
        }
        if self.next_held_timer().is_some_and(|due| due <= now) {
            return Some(TaskEnd::DueTimer);
        }
        if reads.run.shuts_down || reads.run.evicts || self.has_urgent_output() {
            return Some(TaskEnd::Hurry);
        }
        reads.open_window(now).is_none().then_some(TaskEnd::Quiet)
    }

    /// Returns true if Core delivers pages in the live Workflow Task, which ends because of `end`.
    fn delivers_stream_pages(&self, end: Option<TaskEnd>) -> bool {
        let reads = &self.streams.reads;
        // Workflow code can reject an Update. History then doesn't have the Update, and a replay
        // has the page alone in its activation.
        let has_update = self
            .drive_me
            .peek_pending_jobs()
            .iter()
            .any(|job| matches!(job.variant, workflow_activation_job::Variant::DoUpdate(_)));
        if reads.run.query_waits || reads.run.shuts_down || has_update {
            return false;
        }
        match end {
            None | Some(TaskEnd::Quiet) => true,
            // A command doesn't wait for lang to handle a page.
            Some(TaskEnd::Hurry) if self.has_urgent_output() => false,
            // Deliver at least once in each Workflow Task that Core asked for. Otherwise a run
            // makes no progress if it has a long replay each time.
            Some(TaskEnd::Limit | TaskEnd::DueTimer | TaskEnd::Hurry) => !reads.delivered,
        }
    }

    /// Returns when the first Timer that waits for the completion is due. A Timer that Workflow
    /// code cancelled has no command, so it doesn't count.
    fn next_held_timer(&self) -> Option<Instant> {
        let commands = self.commands.iter();
        let timers = commands.filter_map(|command| self.held_timers.get(&command.machine));
        // A due time that `Instant` can't represent is too far away to end a Workflow Task.
        let due = timers.filter_map(|timer| timer.issued_at.checked_add(timer.time));
        due.min()
    }

    /// Shortens each Timer whose command waited for a Stream read by the time that it waited. The
    /// Timer then fires close to the time that Workflow code asked for. A wait shorter than
    /// `MIN_HELD_TIME` doesn't count.
    pub(super) fn shorten_held_timers(&mut self) {
        let mut held_timers = std::mem::take(&mut self.held_timers);
        held_timers.retain(|_, timer| timer.beside_read);
        for command in &mut self.commands {
            let Some(timer) = held_timers.get(&command.machine) else {
                continue;
            };
            let held = timer.issued_at.elapsed();
            if held >= MIN_HELD_TIME
                && let Some(command) = &mut command.command
                && let Some(ProtoCmdAttrs::StartTimerCommandAttributes(start)) =
                    &mut command.attributes
            {
                start.start_to_fire_timeout = timer.time.saturating_sub(held).try_into().ok();
            }
        }
    }

    /// Returns true if the completion has a command or a message that doesn't wait for the end of
    /// the read window.
    ///
    /// A Timer waits, because Workflow code often limits a read with it. A marker waits too,
    /// because it changes nothing outside the run.
    fn has_urgent_output(&self) -> bool {
        let waits = |command: &ProtoCommand| {
            matches!(
                command.command_type(),
                CommandType::RecordMarker | CommandType::StartTimer | CommandType::CancelTimer
            )
        };
        let mut commands = self
            .commands
            .iter()
            .filter(|c| c.is_reportable(&self.all_machines))
            .filter_map(|c| c.command.as_ref());
        !self.message_outbox.is_empty() || commands.any(|command| !waits(command))
    }

    /// Returns true while the Workflow Task stays open for a read, or for Records that wait for the
    /// appends of the run.
    pub(crate) fn stream_reads_hold_task(&self) -> bool {
        self.has_live_subscriptions()
            && !matches!(
                self.stream_task_end(Instant::now()),
                Some(TaskEnd::Limit | TaskEnd::DueTimer)
            )
            && self.awaited_subscriptions().into_iter().any(|mkey| {
                let subscription = self.subscription(mkey);
                subscription.is_reading() || subscription.has_records()
            })
    }

    /// Returns true if Workflow code still awaits Records after this Workflow Task, and neither a
    /// watch nor a due Timer starts the next Workflow Task.
    pub(super) fn stream_reads_need_next_task(&self) -> bool {
        self.can_read_streams()
            && !self.held_timer_is_due()
            && self
                .awaited_subscriptions()
                .into_iter()
                .any(|mkey| !self.subscription(mkey).is_watched())
    }

    /// Returns true if a Timer ends the Workflow Task and starts the next one.
    pub(crate) fn held_timer_is_due(&self) -> bool {
        self.has_live_subscriptions()
            && self.stream_task_end(Instant::now()) == Some(TaskEnd::DueTimer)
    }

    /// Returns true if the next Workflow Task has to come through the Task Queue, and not in the
    /// response to the completion.
    ///
    /// That's the case if the run asks for it only because Workflow code waits for Records, and the
    /// run has to leave this Worker or kept its slot for `MAX_SLOT_TIME`. Another run can then use
    /// the slot.
    pub(crate) fn stream_reads_hand_over(&self, kept_slot: Duration) -> bool {
        let run = &self.streams.reads.run;
        (run.evicts || run.shuts_down || kept_slot >= MAX_SLOT_TIME)
            && self.other_local_work() == 0
            && self.stream_reads_need_next_task()
    }

    /// Returns the latest time at which Core completes a Workflow Task that waits for Records.
    /// Returns `None` if the reads don't limit the Workflow Task.
    pub(crate) fn stream_reads_limit(&self) -> Option<Instant> {
        // If the run still holds appends when the Workflow Task ends, Core fails it. So the Store
        // has the time until the heartbeat to make room for them.
        let holds_appends = self.streams.outstanding() > 0;
        if !self.can_read_streams() || self.awaited_subscriptions().is_empty() || holds_appends {
            return None;
        }
        let limit = self.streams.reads.limit;
        // Other local work keeps the Workflow Task open, even if a Timer is due.
        let timer = self
            .next_held_timer()
            .filter(|_| self.other_local_work() == 0);
        limit.into_iter().chain(timer).min()
    }

    /// Returns true if any Stream read delivery still needs a marker.
    pub(super) fn has_read_marker(&self) -> bool {
        let mut subscriptions = self.stream_subscriptions.values();
        subscriptions.any(|mkey| self.subscription(*mkey).has_marker_entry())
    }

    /// Drops the page of each subscription that Workflow code isn't waiting for, and stops its
    /// read. Call it when the Workflow Task completes. A parked run can stay in the cache for a
    /// long time, and a page has up to 4 MiB or a single larger Record.
    pub(super) fn drop_unawaited_reads(&mut self) -> Result<()> {
        for mkey in self.stream_subscriptions.clone().into_values() {
            let subscription = self.subscription(mkey);
            if !subscription.is_awaited() && (subscription.has_page() || subscription.is_reading())
            {
                self.subscription_event(mkey, Event::Drop)?;
            }
        }
        Ok(())
    }

    /// Takes the read marker of the completed Workflow Task, if it delivered a Stream read result.
    pub(super) fn take_read_marker(&mut self) -> Option<NewMachineWithCommand> {
        let mut subscriptions = vec![];
        for mkey in self.stream_subscriptions.clone().into_values() {
            subscriptions.extend(self.subscription_mut(mkey).take_marker_entry());
        }
        if subscriptions.is_empty() {
            return None;
        }
        let suggest_continue_as_new = self.streams.reads.reads_much();
        self.streams.reads.suggests_continue_as_new |= suggest_continue_as_new;
        Some(stream_read_marker(&StreamReadMarkerData {
            subscriptions,
            suggest_continue_as_new,
        }))
    }

    /// Returns true if the run can have work for reads now. Core checks this first, so reads don't
    /// change how the Workflow Tasks of a run without a subscription end.
    fn has_live_subscriptions(&self) -> bool {
        self.has_stream_subscriptions() && self.can_read_streams()
    }

    /// Returns true if the run can read a Stream for Workflow code now. The deliveries of a replay
    /// come from History, and a replay Worker can't complete a live Workflow Task.
    fn can_read_streams(&self) -> bool {
        !self.replaying && !self.worker_config.replay_only && !self.workflow_is_finished()
    }

    /// Returns the open subscriptions that Workflow code awaits, in the order of their `seq`.
    fn awaited_subscriptions(&self) -> Vec<MachineKey> {
        let subscriptions = self.stream_subscriptions.values().copied();
        subscriptions
            .filter(|mkey| self.subscription(*mkey).is_awaited())
            .collect()
    }

    fn subscription_event(&mut self, mkey: MachineKey, event: Event) -> Result<()> {
        let responses = self.subscription_mut(mkey).handle(event)?;
        self.process_machine_responses(mkey, responses)
    }

    fn subscription(&self, mkey: MachineKey) -> &StreamSubscriptionMachine {
        let Machines::StreamSubscriptionMachine(machine) = self.machine(mkey) else {
            unreachable!("The machine is a Stream subscription machine");
        };
        machine
    }

    fn subscription_mut(&mut self, mkey: MachineKey) -> &mut StreamSubscriptionMachine {
        let Machines::StreamSubscriptionMachine(machine) = self.machine_mut(mkey) else {
            unreachable!("The machine is a Stream subscription machine");
        };
        machine
    }
}
