/// Counts the activations of the current Workflow Task. A marker records the index of the
/// activation that gave Workflow code a Local Activity result or a Stream result. A replay gives
/// the result in the activation with the same index.
#[derive(Default)]
pub(super) struct ActivationOrder {
    /// The index of the next activation of the Workflow Task. The first one has index 0.
    index: u64,
    /// True if History has a Stream marker in the current Workflow Task, also one with no result.
    /// A replay then gives each result of the task in its recorded activation.
    has_stream_marker: bool,
    /// The lowest recorded index of the Local Activity results that wait for the next activation.
    local_result: Option<u64>,
}

impl ActivationOrder {
    pub(super) fn start_task(&mut self) {
        // Already queued Local Activity jobs keep their recorded indexes until delivery.
        self.index = 0;
        self.has_stream_marker = false;
    }

    pub(super) fn observe_stream_marker(&mut self) {
        self.has_stream_marker = true;
    }

    /// Returns true if a replay must give the results of the task in their recorded activations.
    pub(super) fn preserves_groups(&self, chunking_disabled: bool) -> bool {
        chunking_disabled || self.has_stream_marker
    }

    pub(super) fn current_index(&self) -> u64 {
        self.index
    }

    pub(super) fn activation_emitted(&mut self, all_query: bool) {
        // Empty and query-only activations leave no History event for replay to count.
        if !all_query {
            self.index += 1;
        }
    }

    /// Moves the index up to the first activation that has a recorded result. Core then sends no
    /// empty activation before that one.
    pub(super) fn advance_to_next_result(&mut self, local: Option<u64>, stream: Option<u64>) {
        if let Some(next) = local.into_iter().chain(stream).min() {
            self.index = self.index.max(next);
        }
    }

    /// Returns the index of the activation that gets the next results. A result that History has
    /// for a later activation waits.
    pub(super) fn result_activation(
        &self,
        next_local_marker: Option<u64>,
        ready_stream: Option<u64>,
    ) -> u64 {
        if !self.has_stream_marker {
            return self.index;
        }
        // One chunk of History can move the index past several recorded activations. Only the
        // results of the earliest one go into this activation.
        [next_local_marker, ready_stream, self.local_result]
            .into_iter()
            .flatten()
            .fold(self.index, u64::min)
    }

    pub(super) fn queue_local_result(&mut self, index: Option<u64>) {
        self.local_result = self.local_result.into_iter().chain(index).min();
    }

    pub(super) fn results_given(&mut self) {
        self.local_result = None;
    }
}
