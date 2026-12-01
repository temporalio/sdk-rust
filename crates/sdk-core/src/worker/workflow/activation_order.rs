use super::OutgoingJob;
use std::collections::HashMap;
use temporalio_common::protos::coresdk::workflow_activation::workflow_activation_job;

#[derive(Default)]
pub(super) struct ActivationOrder {
    index: u64,
    // An empty or already consumed Stream marker still preserves this task's activation groups.
    has_stream_marker: bool,
    local_results: HashMap<u32, u64>,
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

    pub(super) fn result_activation(
        &self,
        next_local_marker: Option<u64>,
        ready_stream: Option<u64>,
        held_stream: Option<u64>,
    ) -> ResultActivation {
        let mut index = self.index;
        if self.has_stream_marker {
            // A History chunk can advance the index past several recorded activations.
            // Releasing just the earliest group keeps later results out of this activation.
            for recorded in [
                next_local_marker,
                ready_stream,
                held_stream,
                self.local_results.values().copied().min(),
            ]
            .into_iter()
            .flatten()
            {
                index = index.min(recorded);
            }
        }
        ResultActivation {
            index,
            next_local_marker,
        }
    }

    pub(super) fn queue_local_result(&mut self, seq: u32, index: Option<u64>) {
        if let Some(index) = index {
            self.local_results.insert(seq, index);
        }
    }

    pub(super) fn order_results(
        &mut self,
        jobs: Vec<OutgoingJob>,
        streams: Vec<(u64, workflow_activation_job::Variant)>,
        activation: u64,
    ) -> Vec<OutgoingJob> {
        let locals = std::mem::take(&mut self.local_results);
        let (mut others, mut results) = (vec![], vec![]);
        for job in jobs {
            match &job.variant {
                workflow_activation_job::Variant::ResolveActivity(resolved)
                    if resolved.is_local =>
                {
                    // A missing recorded index must not delay a result that's ready for delivery.
                    let index = locals.get(&resolved.seq).copied().unwrap_or(activation);
                    results.push((index, true, job));
                }
                _ => others.push(job),
            }
        }
        results.extend((streams.into_iter()).map(|(index, job)| (index, false, job.into())));
        // A stable sort preserves the order of each kind within its recorded activation.
        results.sort_by_key(|(index, local, _)| (*index, *local));
        others.extend(results.into_iter().map(|(_, _, job)| job));
        others
    }
}

#[derive(Clone, Copy)]
pub(super) struct ResultActivation {
    pub(super) index: u64,
    pub(super) next_local_marker: Option<u64>,
}

impl ResultActivation {
    pub(super) fn stream_is_due(self, index: u64) -> bool {
        index <= self.index && self.next_local_marker.is_none_or(|local| index < local)
    }

    pub(super) fn holds_local(self, recorded_index: Option<u64>) -> bool {
        recorded_index.is_some_and(|index| index > self.index)
    }

    pub(super) fn local_is_due(
        self,
        local: Option<u64>,
        include_held: bool,
        ready_stream: Option<u64>,
        held_stream: Option<u64>,
    ) -> bool {
        // Stream jobs are delivered first in the same group. An unmatched Stream result
        // must wait for its command before the Local Activity can be released.
        (include_held || !self.holds_local(local))
            && local.is_none_or(|index| {
                ready_stream.is_none_or(|stream| stream >= index)
                    && held_stream.is_none_or(|stream| stream > index)
            })
    }
}
