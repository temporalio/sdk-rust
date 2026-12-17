//! The activation index, and the order of the Stream flush results and Local Activity results
//! inside one activation.
//!
//! Core counts the activations of each Workflow Task from 0. Every activation counts except
//! query-only ones. That includes one that leaves no History event, such as one for a rejected
//! update. The count restarts at each Workflow Task, so such an activation doesn't shift the
//! indexes in later tasks. When an activation delivers a Local Activity result or a Stream flush
//! result, the marker of that result records the index. A replay holds each result until the
//! activation with that index.
//!
//! With chunking on, a Worker with no cached run applies Workflow Tasks that have no command and
//! the next Workflow Task as one batch, and counts from the start of that batch. A Stream marker
//! records whether its Worker counted that way. If it didn't, that Worker applied the last Workflow
//! Task alone. A replay of such a batch then holds every result and the jobs of the last Workflow
//! Task until the jobs of the earlier Workflow Tasks are delivered. Then it restarts the count and
//! delivers the held jobs with the results of activation 0, as that Worker did.
//!
//! When no job needs an activation, a replay looks at the results that it still holds. If the
//! Workflow Task has a Stream marker or the History has chunking off, the replay raises the index
//! to the next held result, so Workflow code receives the same results together as in the first
//! run. It doesn't send any empty activation. Otherwise the replay delivers every held Local
//! Activity result in the current activation. Markers from older Core versions have no index, so
//! their results are delivered as soon as possible.
//!
//! Within an activation, Stream flush and Local Activity results share one slot of the job order
//! and keep the order they arrived in, because Workflow code that races the two can branch on
//! which one comes first. Each marker records its result's position in that slot as
//! `activation_sub_index`, and replay puts the result back there. For example, if Local Activity
//! 1, flush 1 and Local Activity 2 complete in that order, Workflow code receives them in that
//! order and their markers record positions 0, 1 and 2.
//!
//! In a Workflow Task without a Stream marker, replay can merge the results of several activations,
//! so it ignores positions and queues Local Activity results in marker order. Markers from older
//! Core versions have no position either.

use super::OutgoingJob;
use temporalio_common::protos::{
    coresdk::external_data::StreamFlushMarkerData,
    temporal::api::{enums::v1::EventType, history::v1::HistoryEvent},
};

/// Counts the activations of the current Workflow Task. See the module docs.
#[derive(Default)]
pub(super) struct ActivationOrder {
    /// Index of the next activation in the current Workflow Task.
    index: u64,
    /// Set if History has a Stream marker in the current Workflow Task, even one without results.
    /// Replay then delivers every result of the task in its recorded activation.
    has_stream_marker: bool,
    /// Lowest recorded activation index among the Local Activity results queued for the next
    /// activation.
    local_result: Option<u64>,
    /// Set if the current batch of events has Workflow Tasks before its last one.
    earlier_tasks: bool,
    /// Set while a replay holds every result for the last Workflow Task of the batch.
    holds_results: bool,
    /// Jobs of the last Workflow Task of the batch, held with its results.
    held_jobs: Vec<OutgoingJob>,
}

impl ActivationOrder {
    /// Restarts the count for a batch of events.
    pub(super) fn start_task(&mut self, events: &[HistoryEvent]) {
        debug_assert!(
            self.held_jobs.is_empty(),
            "A new batch would lose held jobs"
        );
        // `local_result` stays, because queued Local Activity results keep their recorded index
        // until they're delivered.
        self.index = 0;
        self.has_stream_marker = false;
        self.holds_results = false;
        // A Workflow Task that completes inside the batch isn't the last one.
        self.earlier_tasks = events.windows(2).any(|pair| {
            pair[0].event_type() == EventType::WorkflowTaskStarted
                && pair[1].event_type() == EventType::WorkflowTaskCompleted
        });
    }

    /// Restarts the count for the last Workflow Task of a batch, when no job of the earlier
    /// Workflow Tasks is left. Returns the held jobs of the last Workflow Task.
    pub(super) fn start_last_task(&mut self) -> Vec<OutgoingJob> {
        if std::mem::take(&mut self.holds_results) {
            self.index = 0;
        }
        std::mem::take(&mut self.held_jobs)
    }

    pub(super) fn holds_results(&self) -> bool {
        self.holds_results
    }

    pub(super) fn hold_jobs(&mut self, jobs: Vec<OutgoingJob>) {
        debug_assert!(self.held_jobs.is_empty(), "Held jobs would be lost");
        self.held_jobs = jobs;
    }

    pub(super) fn drop_held_jobs(&mut self) {
        self.held_jobs.clear();
    }

    pub(super) fn observe_stream_marker(&mut self, marker: &StreamFlushMarkerData) {
        self.has_stream_marker = true;
        // A cached run delivered the results of this Workflow Task after the jobs of the earlier
        // Workflow Tasks. A Worker that applied the same batch delivered them at their indexes.
        self.holds_results = self.earlier_tasks && !marker.counts_earlier_tasks;
    }

    /// True if the indexes that this Workflow Task records count earlier Workflow Tasks too.
    pub(super) fn counts_earlier_tasks(&self) -> bool {
        self.earlier_tasks
    }

    pub(super) fn has_stream_marker(&self) -> bool {
        self.has_stream_marker
    }

    pub(super) fn current_index(&self) -> u64 {
        self.index
    }

    pub(super) fn activation_emitted(&mut self, all_query: bool) {
        // Query-only activations are never recorded in history, so replay can't count them. Any
        // other activation delivers every queued result.
        if !all_query {
            self.index += 1;
            self.local_result = None;
        }
    }

    /// Raises the index to the activation of the next recorded Local Activity or Stream result, so
    /// replay sends no empty activation before it.
    pub(super) fn advance_to_next_result(&mut self, local: Option<u64>, stream: Option<u64>) {
        if let Some(next) = local.into_iter().chain(stream).min() {
            self.index = self.index.max(next);
        }
    }

    /// Index of the activation that delivers the next results. Results recorded for a later
    /// activation keep waiting. `None` if every result waits for the last Workflow Task.
    pub(super) fn result_activation(
        &self,
        next_local_marker: Option<u64>,
        ready_stream: Option<u64>,
    ) -> Option<u64> {
        if !self.has_stream_marker {
            return Some(self.index);
        }
        if self.holds_results {
            return None;
        }
        // One chunk of History can raise the index past several recorded activations. Only the
        // earliest one's results go in this activation.
        let earliest = [next_local_marker, ready_stream, self.local_result]
            .into_iter()
            .flatten()
            .fold(self.index, u64::min);
        Some(earliest)
    }

    pub(super) fn queue_local_result(&mut self, index: Option<u64>) {
        self.local_result = self.local_result.into_iter().chain(index).min();
    }
}

/// Where a live resolution is delivered: the activation index, and the position among that
/// activation's Local Activity resolutions and Stream results.
#[derive(Clone, Copy, Debug)]
pub(super) struct LocalResultSlot {
    pub(super) activation_index: u64,
    pub(super) sub_index: u32,
}
