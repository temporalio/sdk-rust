#[derive(Default)]
pub(super) struct ActivationOrder {
    index: u64,
    // True if the task has a Stream marker, also one with no result. Its results then replay in
    // their recorded activations.
    has_stream_marker: bool,
    // The recorded activation of the Local Activity results that wait for the next activation.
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
        // A History chunk can advance the index past several recorded activations.
        // Releasing just the earliest group keeps later results out of this activation.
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
