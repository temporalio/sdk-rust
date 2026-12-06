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
//! with the same place go appends first, then reads, each kind in `seq` order. For example, if Core
//! gets Local Activity 1, then append 1, then Local Activity 2, Workflow code gets them in that
//! order, and the marker entry of append 1 records 2.

use super::streams::CallKey;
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

/// A live result that Core got, by the kind and the `seq` of its command. A read and an append
/// can have the same `seq`, so a Stream result has its whole call.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Arrival {
    Local(u32),
    Stream(CallKey),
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

    /// Returns true if Core got the live result of the Stream call `stream`, and no activation
    /// gave it yet.
    pub(super) fn has_arrival(&self, stream: CallKey) -> bool {
        self.arrivals.contains(&Arrival::Stream(stream))
    }

    /// Returns the `seq` of the first Local Activity result in `locals` that Core got after the
    /// live result of the Stream call `stream`, if any.
    pub(super) fn live_place(&self, stream: CallKey, locals: &[u32]) -> Option<u32> {
        let at = (self.arrivals.iter()).position(|arrival| *arrival == Arrival::Stream(stream))?;
        self.arrivals[at + 1..]
            .iter()
            .find_map(|arrival| match arrival {
                Arrival::Local(seq) if locals.contains(seq) => Some(*seq),
                _ => None,
            })
    }

    /// Forgets the arrivals of the results that an activation gave, or that no activation gives.
    pub(super) fn forget(&mut self, streams: &[CallKey], locals: &[u32]) {
        self.arrivals.retain(|arrival| match arrival {
            Arrival::Local(seq) => !locals.contains(seq),
            Arrival::Stream(call) => !streams.contains(call),
        });
    }

    /// Forgets the arrivals of all the Stream results, because the run stopped its Stream calls
    /// and no activation gives their results.
    pub(super) fn forget_streams(&mut self) {
        (self.arrivals).retain(|arrival| matches!(arrival, Arrival::Local(_)));
    }
}

/// Puts each Stream result in `results` right before the Local Activity result whose `seq` it
/// names, or after the Local Activity results of `jobs` if it names none. Stream results with the
/// same place go in the order of their keys. The other jobs keep their order. Fails with the key
/// of a result that names a Local Activity result that `jobs` doesn't have, and the `seq` of that
/// Local Activity.
pub(super) fn place<K: Copy + Ord, J>(
    jobs: Vec<J>,
    local_seq: impl Fn(&J) -> Option<u32>,
    mut results: Vec<(K, Option<u32>, J)>,
) -> Result<Vec<J>, (K, u32)> {
    results.sort_by_key(|(key, ..)| *key);
    let mut out = Vec::with_capacity(jobs.len() + results.len());
    let mut before: HashMap<u32, Vec<(K, J)>> = HashMap::new();
    let mut last = vec![];
    for (key, place, job) in results {
        match place {
            Some(local) => before.entry(local).or_default().push((key, job)),
            None => last.push(job),
        }
    }
    for job in jobs {
        if let Some(group) = local_seq(&job).and_then(|local| before.remove(&local)) {
            out.extend(group.into_iter().map(|(_, job)| job));
        }
        out.push(job);
    }
    if let Some((key, local)) = (before.into_iter())
        .map(|(local, group)| (group[0].0, local))
        .min()
    {
        return Err((key, local));
    }
    out.extend(last);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns the `seq` of a Local Activity job. A test names a Local Activity result `L<seq>`,
    /// and a Stream result with any other letter.
    fn local(job: &&str) -> Option<u32> {
        job.strip_prefix('L').map(|seq| seq.parse().unwrap())
    }

    #[test]
    fn each_stream_result_goes_before_the_local_activity_result_that_it_names() {
        let jobs = vec!["signal", "L1", "L2"];
        let append = CallKey::Append;
        let results = vec![
            (append(3), None, "S3"),
            (append(2), Some(2), "S2"),
            (append(1), Some(2), "S1"),
        ];
        let placed = place(jobs, local, results).unwrap();
        assert_eq!(placed, ["signal", "L1", "S1", "S2", "L2", "S3"]);
    }

    #[test]
    fn a_place_that_the_activation_does_not_have_fails() {
        let results = vec![(CallKey::Read(4), Some(9), "S4")];
        let error = place(vec!["L1"], local, results).unwrap_err();
        assert_eq!(error, (CallKey::Read(4), 9));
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
    fn an_append_result_goes_before_a_read_result_with_the_same_place() {
        let results = vec![
            (CallKey::Read(1), Some(1), "R1"),
            (CallKey::Append(2), None, "A2"),
            (CallKey::Append(1), Some(1), "A1"),
        ];
        let placed = place(vec!["L1"], local, results).unwrap();
        assert_eq!(placed, ["A1", "R1", "L1", "A2"]);
    }

    #[test]
    fn a_live_stream_result_goes_before_the_next_local_activity_result_of_its_activation() {
        let mut order = ActivationOrder::default();
        let append = CallKey::Append;
        for arrival in [
            Arrival::Local(1),
            Arrival::Stream(append(1)),
            Arrival::Local(2),
            Arrival::Stream(append(2)),
            Arrival::Stream(append(3)),
            Arrival::Local(3),
        ] {
            order.arrived(arrival);
        }
        // Local Activity 3 is in a later activation.
        let locals = [1, 2];
        assert_eq!(order.live_place(append(1), &locals), Some(2));
        assert_eq!(order.live_place(append(2), &locals), None);
        order.forget(&[append(1), append(2)], &locals);
        assert_eq!(
            order.arrivals,
            [Arrival::Stream(append(3)), Arrival::Local(3)]
        );
        assert_eq!(order.live_place(append(3), &[3]), Some(3));
    }

    // Reads and appends count their seqs apart, so read 1 and append 1 are two calls.
    #[test]
    fn a_read_and_an_append_with_the_same_seq_each_get_their_own_place() {
        let mut order = ActivationOrder::default();
        let (read, append) = (CallKey::Read(1), CallKey::Append(1));
        for arrival in [
            Arrival::Stream(read),
            Arrival::Local(1),
            Arrival::Stream(append),
        ] {
            order.arrived(arrival);
        }
        assert_eq!(order.live_place(read, &[1]), Some(1));
        assert_eq!(order.live_place(append, &[1]), None);
        order.forget(&[read], &[]);
        assert_eq!(order.arrivals, [Arrival::Local(1), Arrival::Stream(append)]);
    }

    #[test]
    fn a_stop_of_the_stream_calls_forgets_only_their_arrivals() {
        let mut order = ActivationOrder::default();
        for arrival in [
            Arrival::Stream(CallKey::Read(1)),
            Arrival::Local(1),
            Arrival::Stream(CallKey::Append(1)),
        ] {
            order.arrived(arrival);
        }
        order.forget_streams();
        assert_eq!(order.arrivals, [Arrival::Local(1)]);
        assert!(!order.has_arrival(CallKey::Read(1)));
    }
}
