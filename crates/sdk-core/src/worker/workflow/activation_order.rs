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
//! When no job needs an activation, a replay looks at the results that it still holds. If the
//! History has chunking off, the replay raises the index to the next held result, so Workflow code
//! receives the same results together as in the first run. It doesn't send any empty activation.
//! Otherwise the replay delivers every held Local Activity result in the current activation.
//! Markers from older Core versions have no index, so their results are delivered as soon as
//! possible.
//!
//! Within an activation, Stream flush and Local Activity results share one slot of the job order.
//! They keep the order they arrived in, because Workflow code that races the two can branch on
//! which one comes first. Each marker records its result's position in that slot as
//! `activation_sub_index`, and replay puts the result back there.
//!
//! For example, if Local Activity 1, flush 1 and Local Activity 2 complete in that order, Workflow
//! code receives them in that order, and their markers record positions 0, 1 and 2.
//!
//! Replay queues Local Activity results in marker order in two cases:
//!
//! - The Workflow Task has no Stream marker. Replay can then merge the results of several
//!   activations, whose positions would clash.
//! - The markers come from an older Core version that didn't record positions.

/// Counts the activations of the current Workflow Task. See the module docs.
#[derive(Default)]
pub(super) struct ActivationOrder {
    /// Index of the next activation in the current Workflow Task.
    index: u64,
    /// Set if History has a Stream marker in the current Workflow Task, including a marker with
    /// `seq` 0. Replay then puts each Local Activity result at its recorded position.
    has_stream_marker: bool,
}

impl ActivationOrder {
    /// Restarts the count for the next Workflow Task.
    pub(super) fn start_task(&mut self) {
        self.index = 0;
        self.has_stream_marker = false;
    }

    pub(super) fn observe_stream_marker(&mut self) {
        self.has_stream_marker = true;
    }

    pub(super) fn has_stream_marker(&self) -> bool {
        self.has_stream_marker
    }

    pub(super) fn current_index(&self) -> u64 {
        self.index
    }

    pub(super) fn activation_emitted(&mut self, all_query: bool) {
        // Query-only activations are never recorded in history, so replay can't count them.
        if !all_query {
            self.index += 1;
        }
    }

    /// Raises the index to the activation of the next recorded Local Activity or Stream result, so
    /// replay sends no empty activation before it.
    pub(super) fn advance_to_next_result(&mut self, local: Option<u64>, stream: Option<u64>) {
        if let Some(next) = local.into_iter().chain(stream).min() {
            self.index = self.index.max(next);
        }
    }
}

/// Where a live resolution is delivered: the activation index, and the position among that
/// activation's Local Activity resolutions and Stream results.
#[derive(Clone, Copy, Debug)]
pub(super) struct LocalResultSlot {
    pub(super) activation_index: u64,
    pub(super) sub_index: u32,
}
