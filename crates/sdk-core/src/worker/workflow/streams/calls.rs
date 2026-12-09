//! The Stream calls of one run.
//!
//! [`WorkflowStreamState`] holds the state machine of each append, and decides which append to a
//! Stream starts next, which activation delivers each result, and what each activation's marker
//! records. It does no I/O. The Worker's [`StreamManager`](super::StreamManager) runs the Store
//! calls that it requests.
//!
//! # Order
//!
//! Appends to one Stream go to the Store one at a time, in command order. Each Stream has a queue,
//! keyed by Store name and Stream id, and only the head of a queue runs. Appends to different
//! Streams run concurrently.
//!
//! # Activation index
//!
//! Replay must deliver each result in the same activation as the original run, or a Workflow that
//! races two appends could take a different branch. So each marker entry records the index of its
//! activation. The `activation_order` module defines how the index is counted, and how Stream and
//! Local Activity results within one activation are ordered.
//!
//! # Replay
//!
//! Before the first activation of a Workflow Task, the run looks ahead in History for the task's
//! markers and passes them to [`WorkflowStreamState::peeked`]. A result whose command Workflow code
//! hasn't issued yet waits for that command. Once replay is over, every append whose result isn't
//! in History goes live, in `seq` order.
//!
//! The live appends of a cached run can't take a result recorded by another attempt or Worker.
//! They wait for their own Store calls, and only replaying appends take results from History. So
//! when another attempt or Worker completes a Workflow Task of the run and records a Stream marker,
//! the run is evicted and its replacement replays from History.

use super::{
    StreamRuntimes, TaskState, WorkflowTask,
    manager::{Outcome, Request, StreamResolution},
    marker::PeekedMarker,
};
use crate::worker::workflow::{
    WFMachinesError, machines::stream_append_state_machine::StreamAppendMachine,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fmt,
};
use temporalio_common::protos::coresdk::{
    external_data::{StreamAppendMarkerData, StreamAppendOrigin, StreamAppendResult},
    workflow_activation::workflow_activation_job,
    workflow_commands::AppendToStream,
};
use temporalio_streams::{
    ids::validate_stream_id,
    proto::{WorkflowProducer, sdk::StreamRef},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CallKey {
    Append(u32),
}

impl fmt::Display for CallKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallKey::Append(seq) => write!(f, "append {seq}"),
        }
    }
}

/// A Stream result for an activation, with its position among the Stream results and Local
/// Activity resolutions of that activation.
pub(in crate::worker::workflow) struct StreamJob {
    pub(in crate::worker::workflow) sub_index: u32,
    pub(in crate::worker::workflow) job: workflow_activation_job::Variant,
}

/// Results from the Stream markers in History that replay hasn't delivered yet.
#[derive(Default)]
struct ReplayResults {
    /// Maps `seq` to the recorded result of an append that Workflow code hasn't issued yet.
    unmatched_appends: HashMap<u32, StreamAppendResult>,
    /// Results whose command Workflow code has issued, as (index of the activation that delivers
    /// the result, call), so the earliest activation comes first.
    ready: BTreeSet<(u64, CallKey)>,
    /// Maps a marker's event id to the marker. When replay reaches one of these events, the event
    /// goes to the marker's appends instead of matching a command in the queue, because replay
    /// sends no marker command.
    markers: HashMap<i64, PeekedMarker>,
}

impl ReplayResults {
    fn has_due_result(&self, activation: u64) -> bool {
        self.ready
            .first()
            .is_some_and(|(index, _)| *index <= activation)
    }
}

/// The Stream calls of one run. See the module docs.
pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// The run's Producer ids. Each append fills in the Workflow Task it started in.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    /// Set once a command ends the Workflow or another attempt or Worker overtakes the cached run.
    /// After that, no call starts and no result is delivered.
    stopped: bool,
    task: TaskState,
    /// Maps `seq` to its append, until History has the marker event with the append's result. A
    /// delivered append stays after a command ends the Workflow, because its marker event can
    /// still arrive.
    appends: BTreeMap<u32, StreamAppendMachine>,
    /// Maps (Store name, Stream id) to the live appends to that Stream, in command order. Only the
    /// head of a queue runs.
    queues: HashMap<(String, String), VecDeque<CallKey>>,
    /// The `seq` of the last append command. A new append's `seq` must be greater.
    last_append: u32,
    /// Live calls whose result is waiting for an activation.
    done: BTreeSet<CallKey>,
    replay: ReplayResults,
    /// Live results of the current activation, for its marker.
    marker: StreamAppendMarkerData,
    /// True once the current Workflow Task has a Stream marker.
    marked: bool,
    /// Calls to start and stop, until the run hands them to the manager.
    requests: Vec<Request>,
}

impl WorkflowStreamState {
    /// Creates the state for a new run, which writes as the Workflow Producer with these ids.
    pub(crate) fn new(
        namespace: &str,
        workflow_id: &str,
        run_id: &str,
        runtimes: StreamRuntimes,
    ) -> Self {
        Self {
            producer: WorkflowProducer {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
                run_id: run_id.to_string(),
                ..Default::default()
            },
            runtimes,
            stopped: false,
            task: TaskState::NoTask,
            appends: BTreeMap::new(),
            queues: HashMap::new(),
            last_append: 0,
            done: BTreeSet::new(),
            replay: ReplayResults::default(),
            marker: StreamAppendMarkerData::default(),
            marked: false,
            requests: vec![],
        }
    }

    /// Opening a task starts the head of each queue.
    pub(crate) fn set_task(&mut self, state: TaskState) {
        if state == TaskState::NoTask {
            self.marked = false;
        }
        self.task = state;
        self.start_heads();
    }

    /// Handles a new `AppendToStream` command. A `held` append can't start a Store call. During
    /// replay it waits for its result from History or for replay to end, and on a replay Worker it
    /// never runs.
    pub(crate) fn append(
        &mut self,
        command: AppendToStream,
        held: bool,
    ) -> Result<(), WFMachinesError> {
        if self.stopped {
            return Ok(());
        }
        let AppendToStream {
            seq,
            stream,
            bodies,
        } = command;
        // A repeated seq would give two appends one request id, and a Store would treat the
        // second as a resend of the first.
        if seq == 0 {
            return Err(WFMachinesError::Fatal(
                "Stream append has seq 0, and a seq starts at 1".to_string(),
            ));
        }
        if seq <= self.last_append {
            return Err(WFMachinesError::Fatal(format!(
                "Stream append {seq} came after append {}",
                self.last_append
            )));
        }
        self.last_append = seq;
        let call = CallKey::Append(seq);
        let stream =
            stream.ok_or_else(|| WFMachinesError::Fatal(format!("Stream {call} has no Stream")))?;
        validate_stream_id(&stream.id).map_err(|error| {
            WFMachinesError::Fatal(format!("Stream {call} is invalid: {}", error.message))
        })?;
        let recorded = self.replay.unmatched_appends.remove(&seq);
        let append = if let Some(entry) = recorded {
            // Lookahead found the result before Workflow code issued the command.
            let mut append = StreamAppendMachine::replaying(seq, stream, bodies);
            let index = append.peek(entry)?;
            self.replay.ready.insert((index, call));
            append
        } else if held {
            StreamAppendMachine::replaying(seq, stream, bodies)
        } else {
            let append = StreamAppendMachine::executing(
                seq,
                stream,
                bodies,
                self.task.task(),
                &self.runtimes,
            )?;
            let queue = self.queues.entry(key(append.stream())).or_default();
            queue.push_back(call);
            append
        };
        let queue = key(append.stream());
        self.appends.insert(seq, append);
        self.start_head(&queue);
        Ok(())
    }

    /// Applies a Store call's result, at position `sub_index` among its activation's results, and
    /// starts the next append to the same Stream. Returns false if no append is waiting for the
    /// result.
    pub(crate) fn resolve(&mut self, resolution: StreamResolution, sub_index: u32) -> bool {
        let StreamResolution {
            call_id,
            seq,
            outcome: Outcome::Append(result),
        } = resolution;
        let Some(append) = self.appends.get_mut(&seq) else {
            return false;
        };
        if !append.resolve(call_id, result, sub_index) {
            return false;
        }
        let queue = key(append.stream());
        self.done.insert(CallKey::Append(seq));
        // Only the head of a queue runs, so this append is the head.
        if let Some(calls) = self.queues.get_mut(&queue) {
            calls.pop_front();
            if calls.is_empty() {
                self.queues.remove(&queue);
            }
        }
        self.start_head(&queue);
        true
    }

    /// The number of live results waiting for the next activation.
    pub(in crate::worker::workflow) fn waiting_results(&self) -> usize {
        self.done.len()
    }

    /// Whether the activation with index `activation` has a Stream result to deliver.
    pub(in crate::worker::workflow) fn has_jobs(&self, activation: u64) -> bool {
        // A stopped run delivers no result, not even one from History.
        !self.stopped
            && (self.replay.has_due_result(activation)
                || (self.task.is_open() && !self.done.is_empty()))
    }

    /// Takes the Stream results for the activation with index `activation`. The caller queues each
    /// one at its `sub_index`.
    pub(in crate::worker::workflow) fn take_jobs(&mut self, activation: u64) -> Vec<StreamJob> {
        // Other jobs can still cause activations after a command ends the Workflow.
        if self.stopped {
            return vec![];
        }
        let mut jobs = vec![];
        while self.replay.has_due_result(activation)
            && let Some((index, CallKey::Append(seq))) = self.replay.ready.pop_first()
        {
            jobs.push(self.deliver_append(seq, index));
        }
        if self.task.is_open() {
            // Each result has a bounded size, but one activation can deliver any number of them,
            // and Core doesn't limit the size of their marker. If the marker is larger than the
            // server's blob size limit, 2 MiB by default, the server terminates the Workflow. This
            // is a known limit for now.
            while let Some(CallKey::Append(seq)) = self.done.pop_first() {
                jobs.push(self.deliver_append(seq, activation));
            }
        }
        jobs
    }

    /// Takes a marker found at event `event_id` during History lookahead. Each result goes to its
    /// append, or waits for the command if Workflow code hasn't issued it yet.
    pub(crate) fn peeked(
        &mut self,
        event_id: i64,
        marker: PeekedMarker,
    ) -> Result<(), WFMachinesError> {
        let PeekedMarker::Append(data) = &marker;
        for append in &data.appends {
            let seq = append.seq;
            if let Some(machine) = self.appends.get_mut(&seq) {
                let index = machine.peek(append.clone())?;
                self.replay.ready.insert((index, CallKey::Append(seq)));
            } else if self
                .replay
                .unmatched_appends
                .insert(seq, append.clone())
                .is_some()
            {
                return Err(WFMachinesError::Fatal(format!(
                    "History has two results of Stream append {seq}"
                )));
            }
        }
        self.replay.markers.insert(event_id, marker);
        Ok(())
    }

    /// Consumes event `event_id` and returns true if lookahead found a Stream marker there. Replay
    /// sends no command for that marker, so the event must not be matched against the command
    /// queue.
    pub(crate) fn replayed_marker_event(&mut self, event_id: i64) -> Result<bool, WFMachinesError> {
        let Some(marker) = self.replay.markers.remove(&event_id) else {
            return Ok(false);
        };
        self.marker_recorded(&marker)?;
        Ok(true)
    }

    /// Applies a marker event from History. Fails if Workflow code didn't receive every result in
    /// the marker, which means the Workflow code changed.
    pub(crate) fn marker_recorded(&mut self, data: &PeekedMarker) -> Result<(), WFMachinesError> {
        let PeekedMarker::Append(data) = data;
        if let Some(origin) = data.pending_origin {
            let task = WorkflowTask::from(origin);
            // An append from an earlier Workflow Task already has an origin, and keeps it.
            for append in self.appends.values_mut() {
                append.restore_origin(task);
            }
        }
        for entry in &data.appends {
            // The append is missing if Workflow code never issued it, or ended the Workflow
            // before receiving its result.
            let mut append = self.appends.remove(&entry.seq).ok_or_else(|| {
                WFMachinesError::Nondeterminism(format!(
                    "History has a result of Stream append {} that Workflow code never received",
                    entry.seq
                ))
            })?;
            append.marker_recorded()?;
        }
        Ok(())
    }

    /// Once replay is over, makes every append whose result isn't in History live. An append that
    /// started in an earlier Workflow Task keeps that task as its origin.
    pub(crate) fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
        // Appends to one Stream must enter its queue in command order, and `appends` iterates in
        // `seq` order.
        for (&seq, append) in &mut self.appends {
            if append.encountered_non_replay_wft(self.task.task(), &self.runtimes)? {
                self.queues
                    .entry(key(append.stream()))
                    .or_default()
                    .push_back(CallKey::Append(seq));
            }
        }
        self.start_heads();
        Ok(())
    }

    /// Drops every append whose result Workflow code hasn't received, and stops its Store call, if
    /// any. Called when a command ends the Workflow, as for a running Local Activity, and when the
    /// run is evicted because a new Workflow Task has a Stream marker from another attempt or
    /// Worker. The run's replacement then replays History and resends the dropped appends that
    /// have no result there. Delivered appends stay until History has their marker event. Other
    /// evictions only cancel the Store calls.
    pub(crate) fn stop(&mut self) {
        // A call not yet handed to the manager must not start.
        self.requests
            .retain(|request| matches!(request, Request::Stop(_)));
        let requests = &mut self.requests;
        self.appends.retain(|_, append| {
            requests.extend(append.call_id().map(Request::Stop));
            append.is_delivered()
        });
        self.stopped = true;
        self.queues.clear();
        self.done.clear();
    }

    /// Whether Workflow code is still waiting for an append result, so the run needs another
    /// Workflow Task.
    pub(crate) fn needs_next_task(&self) -> bool {
        self.appends.values().any(|append| !append.is_delivered())
    }

    /// The number of live calls holding the Workflow Task open, as a running Local Activity does.
    pub(crate) fn outstanding(&self) -> usize {
        self.appends
            .values()
            .filter(|append| append.holds_task())
            .count()
    }

    /// The index of the first activation with a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        self.replay.ready.first().map(|(at, _)| *at)
    }

    /// Takes the marker for the live results delivered by the last [`Self::take_jobs`], if any.
    pub(crate) fn take_marker(&mut self) -> Option<StreamAppendMarkerData> {
        (!self.marker.appends.is_empty()).then(|| std::mem::take(&mut self.marker))
    }

    /// The current Workflow Task as an origin, if Workflow code is still waiting for the result
    /// of an append that started in it.
    fn pending_origin(&self) -> Option<StreamAppendOrigin> {
        let task = self.task.task()?;
        self.appends
            .values()
            .any(|append| !append.is_delivered() && append.origin() == Some(task))
            .then(|| task.into())
    }

    /// Returns the marker with no results that a Workflow Task completion needs while a live
    /// append is unfinished, in two cases:
    ///
    /// * An append started in this task: The marker records the task as that append's origin, so
    ///   another Worker can resend it as the same request.
    /// * The task has no Stream marker yet: The marker gives the completion an event. With
    ///   chunking on, replay can merge a completion that has no event into the next Workflow Task,
    ///   and would then deliver one of that task's results one activation early.
    pub(crate) fn take_completion_marker(&mut self) -> Option<PeekedMarker> {
        if self.done.is_empty() && self.outstanding() == 0 {
            return None;
        }
        let pending_origin = self.pending_origin();
        if self.marked && pending_origin.is_none() {
            return None;
        }
        Some(PeekedMarker::Append(StreamAppendMarkerData {
            pending_origin,
            appends: vec![],
        }))
    }

    pub(crate) fn take_requests(&mut self) -> Vec<Request> {
        std::mem::take(&mut self.requests)
    }

    fn deliver_append(&mut self, seq: u32, index: u64) -> StreamJob {
        let append = self
            .appends
            .get_mut(&seq)
            .expect("A ready append has a machine");
        let (job, sub_index, entry) = append.deliver(index);
        if let Some(entry) = entry {
            self.marker.appends.push(entry);
            self.marked = true;
        }
        StreamJob {
            sub_index,
            job: job.into(),
        }
    }

    /// Starts the head of each queue. Called when a Workflow Task opens and when replay ends.
    fn start_heads(&mut self) {
        if !self.task.is_open() {
            return;
        }
        let heads: Vec<CallKey> = self
            .queues
            .values()
            .filter_map(|queue| queue.front().copied())
            .collect();
        for call in heads {
            self.start(call);
        }
    }

    fn start_head(&mut self, queue: &(String, String)) {
        if !self.task.is_open() {
            return;
        }
        if let Some(&call) = self.queues.get(queue).and_then(VecDeque::front) {
            self.start(call);
        }
    }

    fn start(&mut self, call: CallKey) {
        let CallKey::Append(seq) = call;
        if let Some(call) = self
            .appends
            .get_mut(&seq)
            .and_then(|append| append.start(&self.producer))
        {
            self.requests.push(Request::Run(call));
        }
    }
}

fn key(stream: &StreamRef) -> (String, String) {
    (stream.store.clone(), stream.id.clone())
}
