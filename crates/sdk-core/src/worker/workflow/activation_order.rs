//! The activation index, and the place of each result among the Local Activity results of its
//! activation.
//!
//! Core counts the activations of each Workflow Task from 0. Only an activation that leaves a trace
//! in History counts, so empty and query-only ones don't. When an activation gives Workflow code a
//! Local Activity result or a Stream result, the marker of that result records the index. A replay
//! holds each result until the activation with that index. When nothing else needs an activation,
//! Core moves the index up to the next held result in a Workflow Task that has a Stream marker, or
//! when chunking is off, so Workflow code gets the same results together as in the first run. In
//! any other task, it releases every held Local Activity result into the current activation.
//!
//! Inside one activation, Stream results and Local Activity results share one slot of the job
//! order. Live, Core places each Stream result by when it arrived: right before the first Local
//! Activity result that arrived after it. Its marker entry records that Local Activity's `seq` as
//! `before_local_activity`, and a replay puts the result back in the same place. Stream results
//! with the same place go in `seq` order. For example, if Core gets Local Activity 1, then append
//! 1, then Local Activity 2, Workflow code gets them in that order, and the marker entry of append
//! 1 records 2.

use std::collections::HashMap;

/// Counts the activations of the current Workflow Task, and keeps the order in which live results
/// arrive. See the module docs.
#[derive(Default)]
pub(super) struct ActivationOrder {
    /// The index of the next activation of the Workflow Task. The first one has index 0.
    index: u64,
    /// True if History has a Stream marker in the current Workflow Task, also one with no result.
    /// A replay then gives each result of the task in its recorded activation.
    has_stream_marker: bool,
    /// The lowest recorded index of the Local Activity results that wait for the next activation.
    local_result: Option<u64>,
    /// The live results that no activation gave yet, in the order that Core got them. They decide
    /// the place of each live Stream result among the Local Activity results of its activation.
    arrivals: Vec<Arrival>,
}

/// A live result that Core got, by the kind and the `seq` of its command.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Arrival {
    Local(u32),
    Stream(u32),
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

    /// Records a live result that Core got. The activation that gives it forgets it.
    pub(super) fn arrived(&mut self, arrival: Arrival) {
        self.arrivals.push(arrival);
    }

    /// Returns the `seq` of the first Local Activity result in `locals` that Core got after the
    /// live result of Stream append `stream`, if any.
    pub(super) fn live_place(&self, stream: u32, locals: &[u32]) -> Option<u32> {
        let at = (self.arrivals.iter()).position(|arrival| *arrival == Arrival::Stream(stream))?;
        self.arrivals[at + 1..]
            .iter()
            .find_map(|arrival| match arrival {
                Arrival::Local(seq) if locals.contains(seq) => Some(*seq),
                _ => None,
            })
    }

    /// Forgets the arrivals of the results that an activation gave.
    pub(super) fn forget(&mut self, streams: &[u32], locals: &[u32]) {
        self.arrivals.retain(|arrival| match arrival {
            Arrival::Local(seq) => !locals.contains(seq),
            Arrival::Stream(seq) => !streams.contains(seq),
        });
    }
}

/// Puts each Stream result in `results` right before the Local Activity result whose `seq` it
/// names, or after the Local Activity results of `jobs` if it names none. Stream results with the
/// same place go in `seq` order. The other jobs keep their order. Fails with the Stream `seq` and
/// the Local Activity `seq` of a result that names a Local Activity result that `jobs` doesn't
/// have.
pub(super) fn place<J>(
    jobs: Vec<J>,
    local_seq: impl Fn(&J) -> Option<u32>,
    mut results: Vec<(u32, Option<u32>, J)>,
) -> Result<Vec<J>, (u32, u32)> {
    results.sort_by_key(|(seq, ..)| *seq);
    let mut out = Vec::with_capacity(jobs.len() + results.len());
    let mut before: HashMap<u32, Vec<(u32, J)>> = HashMap::new();
    let mut last = vec![];
    for (seq, place, job) in results {
        match place {
            Some(local) => before.entry(local).or_default().push((seq, job)),
            None => last.push(job),
        }
    }
    for job in jobs {
        if let Some(group) = local_seq(&job).and_then(|local| before.remove(&local)) {
            out.extend(group.into_iter().map(|(_, job)| job));
        }
        out.push(job);
    }
    if let Some((seq, local)) = (before.into_iter())
        .map(|(local, group)| (group[0].0, local))
        .min()
    {
        return Err((seq, local));
    }
    out.extend(last);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns the `seq` of a Local Activity job. A test names a Local Activity result `L<seq>` and
    /// a Stream result `S<seq>`.
    fn local(job: &&str) -> Option<u32> {
        job.strip_prefix('L').map(|seq| seq.parse().unwrap())
    }

    #[test]
    fn each_stream_result_goes_before_the_local_activity_result_that_it_names() {
        let jobs = vec!["signal", "L1", "L2"];
        let results = vec![(3, None, "S3"), (2, Some(2), "S2"), (1, Some(2), "S1")];
        let placed = place(jobs, local, results).unwrap();
        assert_eq!(placed, ["signal", "L1", "S1", "S2", "L2", "S3"]);
    }

    #[test]
    fn a_place_that_the_activation_does_not_have_fails() {
        let error = place(vec!["L1"], local, vec![(4, Some(9), "S4")]).unwrap_err();
        assert_eq!(error, (4, 9));
    }

    #[test]
    fn an_activation_with_only_local_activity_results_forgets_them() {
        let mut order = ActivationOrder::default();
        order.arrived(Arrival::Local(1));
        order.arrived(Arrival::Local(2));
        order.forget(&[], &[1, 2]);
        assert!(order.arrivals.is_empty());
    }

    #[test]
    fn a_live_stream_result_goes_before_the_next_local_activity_result_of_its_activation() {
        let mut order = ActivationOrder::default();
        for arrival in [
            Arrival::Local(1),
            Arrival::Stream(1),
            Arrival::Local(2),
            Arrival::Stream(2),
            Arrival::Stream(3),
            Arrival::Local(3),
        ] {
            order.arrived(arrival);
        }
        // Local Activity 3 is in a later activation.
        let locals = [1, 2];
        assert_eq!(order.live_place(1, &locals), Some(2));
        assert_eq!(order.live_place(2, &locals), None);
        order.forget(&[1, 2], &locals);
        assert_eq!(order.arrivals, [Arrival::Stream(3), Arrival::Local(3)]);
        assert_eq!(order.live_place(3, &[3]), Some(3));
    }
}
