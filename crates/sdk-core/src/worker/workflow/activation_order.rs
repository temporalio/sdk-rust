//! The activation index of the Local Activity results, Stream flush results and Stream read results
//! inside one Workflow Task.
//!
//! Core counts the activations of each Workflow Task from 0. Every activation counts except
//! query-only ones. That includes one that leaves no History event, such as one for a rejected
//! update. The count restarts at each Workflow Task, so such an activation doesn't shift the
//! indexes in later tasks. For each Local Activity result, Stream flush result and Stream read
//! result, Core records the activation index in the marker of the result. Replay holds the result
//! until the activation with that index.
//!
//! When no job needs an activation, a replay looks at the results that it still holds. If the
//! History has chunking off, the replay raises the index to the next held result, so Workflow code
//! receives the same results together as in the first run. It doesn't send any empty activation.
//! Otherwise the replay delivers every held Local Activity result in the current activation.
//! Markers from older Core versions have no index, so their results are delivered as soon as
//! possible.
//!
//! Within an activation, the Stream flush results come right after the Local Activity results. The
//! results of each kind keep the order that Core received them in. Core records their markers in
//! that order, and a replay delivers the results in the order of the markers.
//!
//! The Stream read results come last, sorted by the `seq` of their subscriptions. An activation has
//! at most one read result for each subscription. An activation with an Update doesn't have any.

/// Counts the activations of the current Workflow Task. See the module docs.
#[derive(Default)]
pub(super) struct ActivationOrder {
    /// Index of the next activation in the current Workflow Task.
    index: u64,
}

impl ActivationOrder {
    pub(super) fn start_task(&mut self) {
        self.index = 0;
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
/// activation's Local Activity resolutions.
#[derive(Clone, Copy, Debug)]
pub(super) struct LocalResultSlot {
    pub(super) activation_index: u64,
    pub(super) sub_index: u32,
}
