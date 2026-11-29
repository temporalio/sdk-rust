use super::local_acts::LocalActivityData;
use crate::worker::workflow::{OutgoingJob, streams::WorkflowStreamState};
use std::collections::HashMap;
use temporalio_common::protos::coresdk::workflow_activation::workflow_activation_job;

pub(super) struct LocalWork {
    pub(super) activities: LocalActivityData,
    pub(super) streams: WorkflowStreamState,
    pub(super) groups: ActivationGroups,
}

impl LocalWork {
    pub(super) fn new(streams: WorkflowStreamState) -> Self {
        Self {
            activities: Default::default(),
            streams,
            groups: Default::default(),
        }
    }

    pub(super) fn outstanding(&self, has_work_for_server: bool) -> usize {
        self.activities.outstanding_la_count() + self.streams.outstanding(has_work_for_server)
    }

    pub(super) fn terminate(&mut self) {
        self.activities.indicate_terminating();
        self.streams.stop_for_terminal();
    }

    pub(super) fn next_local_resolution(&self, activation: u64, include_held: bool) -> Option<u32> {
        let marker = self
            .activities
            .next_due_resolution(activation, include_held)?;
        if let Some(index) = marker.activation_index {
            // Stream results precede Local Activities in the same group. An unmatched result
            // must wait for its command before the Local Activity can be released.
            let ready = self.streams.next_ready_activation();
            let held = self.streams.first_held_activation();
            if ready.is_some_and(|at| at < index) || held.is_some_and(|at| at <= index) {
                return None;
            }
        }
        Some(marker.seq)
    }

    pub(super) fn result_activation(&self) -> ResultActivation {
        let next_local = self
            .activities
            .next_resolution()
            .and_then(|marker| marker.activation_index);
        let mut activation = self.groups.index;
        if self.groups.has_stream_marker {
            // A History chunk can advance the index past several recorded activations.
            // Releasing just the earliest group keeps later results out of this activation.
            for index in [
                next_local,
                self.streams.next_ready_activation(),
                self.streams.first_held_activation(),
                self.groups.local_results.values().copied().min(),
            ]
            .into_iter()
            .flatten()
            {
                activation = activation.min(index);
            }
        }
        ResultActivation {
            index: activation,
            next_local_marker: next_local,
        }
    }
}

pub(super) struct ResultActivation {
    pub(super) index: u64,
    pub(super) next_local_marker: Option<u64>,
}

#[derive(Default)]
pub(super) struct ActivationGroups {
    pub(super) index: u64,
    // An empty or already consumed Stream marker still preserves this task's activation groups.
    pub(super) has_stream_marker: bool,
    pub(super) local_results: HashMap<u32, u64>,
}

impl ActivationGroups {
    pub(super) fn start_task(&mut self) {
        // Already queued Local Activity jobs keep their recorded indexes until delivery.
        self.index = 0;
        self.has_stream_marker = false;
    }

    pub(super) fn advance_to(&mut self, index: u64) {
        self.index = self.index.max(index);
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
