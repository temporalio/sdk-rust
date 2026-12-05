//! The Stream calls of one run.
//!
//! [`WorkflowStreamState`] owns the state machine of each append. It decides which append to a
//! Stream starts next, which activation gets each result, and what the marker of an activation
//! records. It does no I/O. The Worker's [`StreamManager`](super::StreamManager) runs the Store
//! calls that it asks for.

use super::{
    MAX_STORE_NAME_BYTES, StreamRuntimes, TaskState, WorkflowTask,
    manager::{Chain, Outcome, Request, StreamResolution},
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
    AnyError,
    ids::validate_stream_id,
    proto::{WorkflowProducer, sdk::StreamRef},
};

/// The kind and seq of a call. Core gives the results of one activation in this order.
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

/// A Stream result for an activation, with what decides its place among the Local Activity
/// results of that activation.
pub(in crate::worker::workflow) struct StreamJob {
    pub(in crate::worker::workflow) seq: u32,
    pub(in crate::worker::workflow) place: Place,
    pub(in crate::worker::workflow) job: workflow_activation_job::Variant,
}

/// What decides the place of a Stream result among the Local Activity results of its activation.
pub(in crate::worker::workflow) enum Place {
    /// A live result. The order in which Core got the results decides its place, and the marker
    /// of the activation records it.
    Live,
    /// A result from History. It goes right before the result of this Local Activity, or after
    /// the Local Activity results.
    Recorded(Option<u32>),
}

/// The results that Core found in the markers of History, until an activation gives them.
#[derive(Default)]
struct ReplayResults {
    /// The results whose command Workflow code hasn't issued yet, by seq.
    unmatched_appends: HashMap<u32, StreamAppendResult>,
    /// The results whose command came, by the index of the activation that gives them.
    ready: BTreeSet<(u64, CallKey)>,
}

impl ReplayResults {
    fn insert_append(&mut self, entry: StreamAppendResult) -> Result<(), WFMachinesError> {
        let seq = entry.seq;
        if self.unmatched_appends.insert(seq, entry).is_some() {
            return Err(second("result", CallKey::Append(seq)));
        }
        Ok(())
    }

    fn has_due_result(&self, activation: u64) -> bool {
        (self.ready.first()).is_some_and(|(index, _)| *index <= activation)
    }

    fn take_due_result(&mut self, activation: u64) -> Option<(u64, CallKey)> {
        if self.has_due_result(activation) {
            self.ready.pop_first()
        } else {
            None
        }
    }

    fn validate_consumed(&self) -> Result<(), WFMachinesError> {
        if let Some(seq) = self.unmatched_appends.keys().min() {
            return Err(WFMachinesError::Nondeterminism(format!(
                "History has a result of Stream {} that Workflow code never issued",
                CallKey::Append(*seq)
            )));
        }
        if let Some((_, call)) = self.ready.first() {
            return Err(WFMachinesError::Nondeterminism(format!(
                "History has a result of Stream {call} that Workflow code never got"
            )));
        }
        Ok(())
    }
}

/// The Stream calls of one run. See the module docs.
pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// The ids of the run. Each append adds the Workflow Task in which it started.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    /// True once a command ended the Workflow or Core evicts the run. The run then starts no call
    /// and gives no result.
    stopped: bool,
    task: TaskState,
    /// The appends whose result Workflow code doesn't have yet, by seq.
    appends: BTreeMap<u32, StreamAppendMachine>,
    /// The appends whose result Workflow code has, until History has their marker event. They
    /// stay when a command ends the Workflow, because the marker event can still come.
    notified_appends: BTreeMap<u32, StreamAppendMachine>,
    /// The live appends to each Stream, in command order. Only the first one of a queue runs.
    queues: HashMap<(String, String), VecDeque<CallKey>>,
    /// The seq of the last append command.
    last_append: u32,
    /// The live calls whose result waits for an activation.
    done: BTreeSet<CallKey>,
    replay: ReplayResults,
    /// The live results of the current activation, which its marker records.
    marker: StreamAppendMarkerData,
    /// True once the current Workflow Task has a Stream marker.
    marked: bool,
    /// The calls to start and to stop, and the appends to finish, until the run gives them to the
    /// manager.
    requests: Vec<Request>,
}

impl WorkflowStreamState {
    /// Creates the calls of a new run, which writes as the Workflow Producer with these ids.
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
            notified_appends: BTreeMap::new(),
            queues: HashMap::new(),
            last_append: 0,
            done: BTreeSet::new(),
            replay: ReplayResults::default(),
            marker: StreamAppendMarkerData::default(),
            marked: false,
            requests: vec![],
        }
    }

    /// Sets the Workflow Task of the run. When a task opens, the first append of each queue
    /// starts.
    pub(crate) fn set_task(&mut self, state: TaskState) {
        if state == TaskState::NoTask {
            self.marked = false;
        }
        self.task = state;
        self.start_heads();
    }

    /// Takes a new `AppendToStream` command. With `replaying`, the run can't start a Store call
    /// now, so the append waits for History.
    pub(crate) fn append(
        &mut self,
        command: AppendToStream,
        replaying: bool,
    ) -> Result<(), WFMachinesError> {
        if self.stopped {
            return Ok(());
        }
        let AppendToStream {
            seq,
            stream,
            bodies,
        } = command;
        next_seq("append", seq, &mut self.last_append)?;
        let call = CallKey::Append(seq);
        let stream = valid_stream(call, stream)?;
        let recorded = self.replay.unmatched_appends.remove(&seq);
        let append = if let Some(entry) = recorded {
            // Lookahead found the result before Workflow code issued the command.
            let mut append = StreamAppendMachine::replaying(seq, stream, bodies);
            let index = append.peek(entry)?;
            self.replay.ready.insert((index, call));
            append
        } else if replaying {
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

    /// Takes the result of a Store call, and starts the next append to the same Stream. Returns
    /// false for a result that no append waits for.
    pub(crate) fn resolve(&mut self, resolution: StreamResolution) -> bool {
        let StreamResolution {
            call_id,
            seq,
            outcome: Outcome::Append(result),
        } = resolution;
        let Some(append) = self.appends.get_mut(&seq) else {
            return false;
        };
        if !append.resolve(call_id, result) {
            return false;
        }
        let queue = key(append.stream());
        self.done.insert(CallKey::Append(seq));
        // Only the first append of a queue runs, so this one is the first.
        if let Some(calls) = self.queues.get_mut(&queue) {
            calls.pop_front();
            if calls.is_empty() {
                self.queues.remove(&queue);
            }
        }
        self.start_head(&queue);
        true
    }

    /// Returns true if the activation with the index `activation` has a Stream result to give.
    pub(in crate::worker::workflow) fn has_jobs(&self, activation: u64) -> bool {
        // A run that stopped its calls gives no result, even one that History has.
        !self.stopped
            && (self.replay.has_due_result(activation)
                || (self.task.is_open() && !self.done.is_empty()))
    }

    /// Returns the Stream results for the activation with the index `activation`, each with what
    /// decides its place among the Local Activity results of the activation.
    pub(in crate::worker::workflow) fn take_jobs(&mut self, activation: u64) -> Vec<StreamJob> {
        // Another job can need an activation after a command ended the Workflow.
        if self.stopped {
            return vec![];
        }
        let mut jobs = vec![];
        while let Some((index, CallKey::Append(seq))) = self.replay.take_due_result(activation) {
            jobs.push(self.deliver_append(seq, index));
        }
        if self.task.is_open() {
            while let Some(CallKey::Append(seq)) = self.done.pop_first() {
                jobs.push(self.deliver_append(seq, activation));
            }
        }
        jobs
    }

    /// Takes the results of a marker that Core found when it looked ahead in History. Each result
    /// goes to its append. If Workflow code hasn't issued the command yet, the result waits for
    /// it.
    pub(crate) fn peeked(&mut self, data: PeekedMarker) -> Result<(), WFMachinesError> {
        let PeekedMarker::Append(data) = data;
        for append in data.appends {
            let seq = append.seq;
            if let Some(machine) = self.appends.get_mut(&seq) {
                let index = machine.peek(append)?;
                self.replay.ready.insert((index, CallKey::Append(seq)));
            } else {
                self.replay.insert_append(append)?;
            }
        }
        Ok(())
    }

    /// Takes a marker event of History. Fails if Workflow code doesn't have each result that the
    /// markers of the Workflow Task have, because Workflow code then changed.
    pub(crate) fn marker_recorded(&mut self, data: &PeekedMarker) -> Result<(), WFMachinesError> {
        self.replay.validate_consumed()?;
        let PeekedMarker::Append(data) = data;
        if let Some(origin) = data.pending_origin {
            let task = WorkflowTask::from(origin);
            // An append from an earlier Workflow Task has its origin already, and keeps it.
            for append in self.appends.values_mut() {
                append.restore_origin(task);
            }
        }
        for entry in &data.appends {
            self.notified_appends
                .remove(&entry.seq)
                .expect("Workflow code got each result of the marker")
                .marker_recorded();
        }
        Ok(())
    }

    /// Gives the marker command to the machine of each append in `data`.
    pub(crate) fn command_record_marker(
        &mut self,
        data: &PeekedMarker,
    ) -> Result<(), WFMachinesError> {
        let PeekedMarker::Append(data) = data;
        for entry in &data.appends {
            self.notified_appends
                .get_mut(&entry.seq)
                .ok_or_else(|| {
                    WFMachinesError::Nondeterminism(format!(
                        "A Stream marker has no append {}",
                        entry.seq
                    ))
                })?
                .command_record_marker()?;
        }
        Ok(())
    }

    /// Makes each append live that History has no result for, once the replay is over. An append
    /// that started in an earlier Workflow Task keeps that task as its origin.
    pub(crate) fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
        // A command with a Store name and one without can be for the same Stream, so the appends
        // enter the queues in seq order.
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

    /// Hands each append that has no result to the manager to finish, because a command ended the
    /// Workflow. Others can read the Stream, so once the server accepts that command, Core still
    /// writes those Records, the appends of each Stream one at a time in command order. Workflow
    /// code gets no result and History records no marker for them, as for a Local Activity that
    /// is still running at the end.
    pub(crate) fn finish(&mut self) {
        // A call that Core didn't send yet goes into its chain instead.
        let mut unsent = HashMap::new();
        for request in std::mem::take(&mut self.requests) {
            match request {
                Request::Run(call) => {
                    unsent.insert(call.call_id, call);
                }
                other => self.requests.push(other),
            }
        }
        let mut chains = vec![];
        for (_, calls) in self.queues.drain() {
            let mut chain = Chain::default();
            for CallKey::Append(seq) in calls {
                let Some(append) = self.appends.get_mut(&seq) else {
                    continue;
                };
                match append.call_id() {
                    Some(call_id) => match unsent.remove(&call_id) {
                        Some(call) => chain.queued.push(call),
                        None => chain.running = Some(call_id),
                    },
                    None => chain.queued.extend(append.start(&self.producer)),
                }
            }
            chains.push(chain);
        }
        debug_assert!(unsent.is_empty(), "Each unsent call is the head of a queue");
        if !chains.is_empty() {
            self.requests.push(Request::Finish(chains));
        }
        self.appends.clear();
        self.stopped = true;
        self.done.clear();
    }

    /// Drops each call that has no result, because Core evicts the run and another run replays it.
    /// The other run sends those appends again, as the same requests if a marker recorded the
    /// Workflow Task that started them.
    pub(crate) fn stop(&mut self) {
        // A call that Core didn't send yet must not start, and a finish doesn't go either, because
        // the other run sends those appends.
        self.requests
            .retain(|request| matches!(request, Request::Stop(_)));
        let running = std::mem::take(&mut self.appends)
            .into_values()
            .filter_map(|append| append.call_id());
        self.requests.extend(running.map(Request::Stop));
        self.stopped = true;
        self.queues.clear();
        self.done.clear();
    }

    /// Returns true while Workflow code waits for the result of an append. The run then needs
    /// another Workflow Task.
    pub(crate) fn needs_next_task(&self) -> bool {
        !self.appends.is_empty()
    }

    /// Returns the number of live calls that keep the Workflow Task open, as a running Local
    /// Activity does.
    pub(crate) fn outstanding(&self) -> usize {
        self.appends
            .values()
            .filter(|append| append.holds_task())
            .count()
    }

    /// Returns the index of the first activation that has a result from History to give.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        self.replay.ready.first().map(|(at, _)| *at)
    }

    /// Records in the marker of the activation that the live result of append `seq` goes right
    /// before the result of Local Activity `before`, if any.
    pub(in crate::worker::workflow) fn place_live(&mut self, seq: u32, before: Option<u32>) {
        if let Some(entry) = (self.marker.appends.iter_mut()).find(|entry| entry.seq == seq) {
            entry.before_local_activity = before;
        }
    }

    /// Returns the marker of the live results that the last [`Self::take_jobs`] gave, if it gave
    /// any.
    pub(crate) fn take_marker(&mut self) -> Option<StreamAppendMarkerData> {
        (!self.marker.appends.is_empty()).then(|| std::mem::take(&mut self.marker))
    }

    /// Returns the current Workflow Task as an origin, if Workflow code still waits for the
    /// result of an append that started in it.
    fn pending_origin(&self) -> Option<StreamAppendOrigin> {
        let task = self.task.task()?;
        (self.appends.values())
            .any(|append| append.origin() == Some(task))
            .then(|| task.into())
    }

    /// Returns the marker with no result that a completion of the Workflow Task needs while a
    /// live append has no result. The marker records the task as the origin of the appends that
    /// started in it, so that another Worker can send them again as the same requests. It also
    /// gives the completion an event, so that a replay sees where the task ended.
    pub(crate) fn take_completion_marker(&mut self) -> Option<PeekedMarker> {
        if self.done.is_empty() && self.outstanding() == 0 {
            return None;
        }
        let pending_origin = self.pending_origin();
        if self.marked && pending_origin.is_none() {
            return None;
        }
        self.marked = true;
        Some(PeekedMarker::Append(StreamAppendMarkerData {
            pending_origin,
            appends: vec![],
        }))
    }

    pub(crate) fn take_requests(&mut self) -> Vec<Request> {
        std::mem::take(&mut self.requests)
    }

    fn deliver_append(&mut self, seq: u32, index: u64) -> StreamJob {
        let mut append = self
            .appends
            .remove(&seq)
            .expect("A ready append has a machine");
        let recorded = append.recorded_before_local_activity();
        let (job, entry) = append.deliver(index);
        self.notified_appends.insert(seq, append);
        let place = match entry {
            Some(entry) => {
                self.marker.appends.push(entry);
                self.marked = true;
                Place::Live
            }
            None => Place::Recorded(recorded),
        };
        StreamJob {
            seq,
            place,
            job: job.into(),
        }
    }

    /// Starts the first append of each queue. The run does this when a Workflow Task opens and
    /// when the replay is over.
    fn start_heads(&mut self) {
        if !self.task.is_open() {
            return;
        }
        let heads: Vec<CallKey> = (self.queues.values())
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

/// Checks that `seq` is above the last one of its kind. A repeated seq would give two appends one
/// request id, and a Store would treat the second as a resend of the first.
fn next_seq(kind: &str, seq: u32, last: &mut u32) -> Result<(), WFMachinesError> {
    if seq == 0 {
        return Err(WFMachinesError::Fatal(format!(
            "Stream {kind} has seq 0, and a seq starts at 1"
        )));
    }
    if seq <= *last {
        return Err(WFMachinesError::Fatal(format!(
            "Stream {kind} {seq} came after {kind} {last}"
        )));
    }
    *last = seq;
    Ok(())
}

fn check_store_name(store: &str) -> Result<(), AnyError> {
    if store.len() > MAX_STORE_NAME_BYTES {
        return Err(AnyError::invalid_argument(format!(
            "The Store name has {} bytes, more than {MAX_STORE_NAME_BYTES}",
            store.len()
        )));
    }
    Ok(())
}

/// Returns the Stream of a command. A command with no Stream, with a Stream id that isn't valid,
/// or with a Store name that is too long fails its Workflow Task.
fn valid_stream(call: CallKey, stream: Option<StreamRef>) -> Result<StreamRef, WFMachinesError> {
    let stream =
        stream.ok_or_else(|| WFMachinesError::Fatal(format!("Stream {call} has no Stream")))?;
    validate_stream_id(&stream.id)
        .and_then(|()| check_store_name(&stream.store))
        .map_err(|error| {
            WFMachinesError::Fatal(format!("Stream {call} is invalid: {}", error.message))
        })?;
    Ok(stream)
}

fn second(what: &str, call: CallKey) -> WFMachinesError {
    WFMachinesError::Nondeterminism(format!("History has a second {what} of Stream {call}"))
}

fn key(stream: &StreamRef) -> (String, String) {
    (stream.store.clone(), stream.id.clone())
}

#[cfg(test)]
mod tests {
    use super::{
        super::{StreamManager, manager::recorded},
        *,
    };
    use crate::test_help::stream_store::{MemoryStore, Request as StoreRequest};
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::sync::Arc;
    use temporalio_common::protos::coresdk::{
        external_data::{StreamAppendOffsets, StreamFailure, stream_append_result},
        workflow_activation::{ResolveStreamAppend, resolve_stream_append},
    };
    use temporalio_streams::{AnyError, StreamRuntime, record::StoreLimits};
    use tokio::{
        runtime::Handle,
        sync::mpsc,
        time::{Duration, timeout},
    };
    use workflow_activation_job::Variant;

    use crate::worker::workflow::{
        machines::stream_append_state_machine::producer,
        streams::manager::{Call, Op},
    };
    use temporalio_common::protos::temporal::api::common::v1::Payload;
    use temporalio_streams::proto::{WorkflowTaskAttempt, producer::Kind};

    #[derive(Clone, Copy, PartialEq)]
    enum Phase {
        Live,
        Replaying,
    }

    struct TestCalls {
        inner: super::WorkflowStreamState,
        replaying: bool,
    }

    impl std::ops::Deref for TestCalls {
        type Target = super::WorkflowStreamState;
        fn deref(&self) -> &Self::Target {
            &self.inner
        }
    }

    impl std::ops::DerefMut for TestCalls {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.inner
        }
    }

    impl TestCalls {
        fn new(runtimes: StreamRuntimes, phase: Phase) -> Self {
            Self {
                inner: super::WorkflowStreamState::new("n", "w", "r", runtimes),
                replaying: phase == Phase::Replaying,
            }
        }

        fn append(&mut self, command: AppendToStream) -> Result<(), WFMachinesError> {
            self.inner.append(command, self.replaying)
        }

        fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
            self.replaying = false;
            self.inner.start_unrecorded_operations()
        }
    }

    const SEEDS: u64 = 400;

    fn runtimes(stores: &[&str]) -> StreamRuntimes {
        StreamRuntimes::new(stores.iter().map(|name| {
            let store = Arc::new(MemoryStore::default());
            let runtime = StreamRuntime::new(store, StoreLimits::default());
            (name.to_string(), Arc::new(runtime))
        }))
    }

    fn calls(phase: Phase, task: i64) -> TestCalls {
        let mut calls = TestCalls::new(runtimes(&["mem"]), phase);
        calls.set_task(TaskState::Open(task_attempt(task)));
        calls
    }

    /// Returns the calls of a new run with a runtime for each of `stores`, in its first Workflow
    /// Task.
    fn calls_with(stores: &[&str], phase: Phase) -> TestCalls {
        let mut calls = TestCalls::new(runtimes(stores), phase);
        calls.set_task(TaskState::Open(task_attempt(3)));
        calls
    }

    fn next_task(calls: &mut TestCalls, task: i64) {
        calls.set_task(TaskState::NoTask);
        calls.set_task(TaskState::Open(task_attempt(task)));
    }

    fn task_attempt(started_event_id: i64) -> WorkflowTask {
        WorkflowTask {
            workflow_task_id: (started_event_id - 4).max(0),
            attempt: WorkflowTaskAttempt {
                started_event_id,
                attempt: 1,
                started_time: None,
            },
        }
    }

    fn stream(id: &str) -> StreamRef {
        StreamRef {
            id: id.to_string(),
            store: "mem".to_string(),
        }
    }

    fn append(seq: u32, id: &str) -> AppendToStream {
        AppendToStream {
            seq,
            stream: Some(stream(id)),
            bodies: vec![Payload::default()],
        }
    }

    /// Returns an append to the Stream `s` with no Store name.
    fn nameless(seq: u32) -> AppendToStream {
        let mut command = append(seq, "s");
        command.stream.as_mut().unwrap().store.clear();
        command
    }

    fn appended(seq: u32) -> stream_append_result::Result {
        stream_append_result::Result::Appended(StreamAppendOffsets {
            first_offset: vec![seq as u8],
            last_offset: vec![seq as u8],
        })
    }

    /// Returns the marker of an activation at `activation` that has the result of append `seq` to
    /// the Stream `id`.
    fn marker(activation: u64, seq: u32, id: &str) -> PeekedMarker {
        let entry = StreamAppendResult {
            seq,
            stream_id: id.to_string(),
            store: "mem".to_string(),
            activation_index: activation,
            before_local_activity: None,
            result: Some(appended(seq)),
        };
        PeekedMarker::Append(StreamAppendMarkerData {
            pending_origin: None,
            appends: vec![entry],
        })
    }

    /// Returns the seq and the activation index of each entry of `marker`.
    fn entries(marker: Option<StreamAppendMarkerData>) -> Vec<(u32, u64)> {
        (marker.into_iter().flat_map(|marker| marker.appends))
            .map(|append| (append.seq, append.activation_index))
            .collect()
    }

    fn refused(message: impl Into<String>) -> StreamFailure {
        recorded(&AnyError::invalid_argument(message))
    }

    /// Returns the calls that started since the last look, as `append 1 of s at 3`, with the
    /// started event id of their attempt.
    fn started(calls: &mut TestCalls) -> Vec<String> {
        let mut started: Vec<String> = (calls.take_requests().into_iter())
            .map(|request| {
                let (call, stream, producer) = match request {
                    Request::Run(Call {
                        seq,
                        op: Op::Append(r, _),
                        ..
                    }) => (CallKey::Append(seq), r.r#ref, r.producer),
                    Request::Stop(_) => return "stop".to_string(),
                    Request::Finish(_) => return "finish".to_string(),
                };
                let Some(Kind::Workflow(workflow)) = producer.unwrap().kind else {
                    panic!("{call} has no Workflow Producer");
                };
                let at = workflow.attempt.unwrap().started_event_id;
                assert_eq!(workflow.workflow_task_id, task_attempt(at).workflow_task_id);
                format!("{call} of {} at {at}", stream.unwrap().id)
            })
            .collect();
        started.sort();
        started
    }

    /// Returns the seq and the Store of each call that started since the last look.
    fn stores_of(calls: &mut TestCalls) -> Vec<(u32, String)> {
        (calls.take_requests().into_iter())
            .map(|request| match request {
                Request::Run(call) => (call.seq, call.store),
                Request::Stop(_) | Request::Finish(_) => panic!("Nothing stops"),
            })
            .collect()
    }

    /// Gives a running append its result, a failure with `message` if there is one.
    fn finish(calls: &mut TestCalls, seq: u32, message: Option<&str>) {
        let failed = message.map(refused);
        let Some(call_id) = calls.appends[&seq].call_id() else {
            panic!("append {seq} doesn't run");
        };
        let result = match failed {
            Some(failure) => stream_append_result::Result::Failure(failure),
            None => appended(seq),
        };
        calls.resolve(StreamResolution {
            call_id,
            seq,
            outcome: Outcome::Append(result),
        });
    }

    /// Returns the results of the activation at `activation`, as `append 1` or `append 2: <text>`.
    fn jobs(calls: &mut TestCalls, activation: u64) -> Vec<String> {
        (calls.take_jobs(activation).into_iter())
            .map(|job| match job.job {
                Variant::ResolveStreamAppend(ResolveStreamAppend {
                    seq,
                    status: Some(resolve_stream_append::Status::Failed(failure)),
                }) => format!("append {seq}: {}", failure.message),
                Variant::ResolveStreamAppend(append) => format!("append {}", append.seq),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    /// Returns the key of a running call, and the id of its Stream.
    fn target(call: &Call) -> (CallKey, &str) {
        let Op::Append(request, _) = &call.op;
        (
            CallKey::Append(call.seq),
            &request.r#ref.as_ref().unwrap().id,
        )
    }

    /// Moves the calls that the run starts into `in_flight`, and drops the ones that it stops or
    /// hands over to finish.
    fn dispatch(calls: &mut TestCalls, in_flight: &mut Vec<Call>) {
        for request in calls.take_requests() {
            match request {
                Request::Run(call) => in_flight.push(call),
                Request::Stop(call_id) => in_flight.retain(|call| call.call_id != call_id),
                Request::Finish(chains) => {
                    let running: Vec<_> = chains.iter().filter_map(|c| c.running).collect();
                    in_flight.retain(|call| !running.contains(&call.call_id));
                }
            }
        }
    }

    /// Returns the Store's answer to `call`, which is `failure` if there is one.
    fn answer(call: &Call, failure: Option<StreamFailure>) -> StreamResolution {
        let outcome = match failure {
            None => Outcome::Append(appended(call.seq)),
            Some(failure) => Outcome::Append(stream_append_result::Result::Failure(failure)),
        };
        StreamResolution {
            call_id: call.call_id,
            seq: call.seq,
            outcome,
        }
    }

    #[test]
    fn an_append_writes_as_the_workflow_task_in_which_it_started() {
        let mut calls = calls(Phase::Live, 3);
        calls.append(append(1, "s")).unwrap();
        calls.append(append(2, "s")).unwrap();
        assert_eq!(started(&mut calls), ["append 1 of s at 3"]);
        // Append 2 waits behind append 1 past the end of the Workflow Task in which it started.
        next_task(&mut calls, 7);
        calls.append(append(3, "s")).unwrap();
        finish(&mut calls, 1, None);
        assert_eq!(started(&mut calls), ["append 2 of s at 3"]);
        finish(&mut calls, 2, None);
        assert_eq!(started(&mut calls), ["append 3 of s at 7"]);
    }

    // A Store call of an evicted run can answer after the new run started the same append.
    #[test]
    fn a_result_of_an_evicted_run_matches_no_call_of_its_replacement() {
        let (mut evicted, mut replacement) = (calls(Phase::Live, 3), calls(Phase::Live, 3));
        let (mut old, mut new) = (vec![], vec![]);
        evicted.append(append(1, "s")).unwrap();
        dispatch(&mut evicted, &mut old);
        replacement.append(append(1, "s")).unwrap();
        dispatch(&mut replacement, &mut new);
        assert!(!replacement.resolve(answer(&old[0], None)));
        assert!(replacement.resolve(answer(&new[0], None)));
    }

    #[test]
    fn pending_appends_from_two_completed_tasks_resume_with_their_original_requests() {
        let requests = |calls: &mut TestCalls| -> BTreeMap<_, _> {
            calls
                .take_requests()
                .into_iter()
                .map(|request| {
                    let Request::Run(Call {
                        seq,
                        op: Op::Append(append, id),
                        ..
                    }) = request
                    else {
                        panic!("expected an append")
                    };
                    (seq, (append, id))
                })
                .collect()
        };
        let mut live = calls(Phase::Live, 3);
        live.append(append(1, "s")).unwrap();
        let first = live.take_completion_marker().unwrap();
        next_task(&mut live, 7);
        live.append(append(2, "t")).unwrap();
        let second = live.take_completion_marker().unwrap();
        next_task(&mut live, 11);
        let heartbeat = live.take_completion_marker().unwrap();
        let original = requests(&mut live);
        assert_eq!(original.len(), 2);

        let mut replay = calls(Phase::Replaying, 15);
        replay.peeked(first.clone()).unwrap();
        replay.append(append(1, "s")).unwrap();
        replay.marker_recorded(&first).unwrap();
        replay.peeked(second.clone()).unwrap();
        replay.append(append(2, "t")).unwrap();
        replay.marker_recorded(&second).unwrap();
        replay.peeked(heartbeat.clone()).unwrap();
        replay.marker_recorded(&heartbeat).unwrap();
        assert!(requests(&mut replay).is_empty());
        replay.start_unrecorded_operations().unwrap();
        assert_eq!(requests(&mut replay), original);
    }

    #[test]
    fn a_result_waits_with_its_call_until_an_activation_takes_it() {
        let mut live = calls(Phase::Live, 3);
        live.append(append(1, "s")).unwrap();
        live.append(append(2, "t")).unwrap();
        started(&mut live);
        finish(&mut live, 2, None);
        finish(&mut live, 1, None);
        live.set_task(TaskState::NoTask);
        assert!(!live.has_jobs(4));
        assert_eq!(jobs(&mut live, 4), Vec::<String>::new());
        assert_eq!(live.take_marker(), None);
        next_task(&mut live, 7);
        assert!(live.has_jobs(0));
        assert_eq!(jobs(&mut live, 0), ["append 1", "append 2"]);
        assert_eq!(entries(live.take_marker()), [(1, 0), (2, 0)]);
        live.append(append(3, "s")).unwrap();
        started(&mut live);
        finish(&mut live, 3, None);
        assert_eq!(jobs(&mut live, 2), ["append 3"]);
        assert_eq!(entries(live.take_marker()), [(3, 2)]);
    }

    /// A command of Workflow code in a generated script.
    #[derive(Clone, Debug)]
    enum Command {
        Append(AppendToStream),
        /// A command that ends the Workflow.
        Terminal,
    }

    /// One activation, as the first run gave it.
    #[derive(Clone, Debug)]
    struct Activation {
        index: u64,
        jobs: Vec<Variant>,
        commands: Vec<Command>,
    }

    /// A Workflow Task that History has, with what the first run did in it.
    #[derive(Clone, Debug, Default)]
    struct Task {
        /// True if the events of the Workflow Task give Workflow code a job, so the task has a
        /// first activation even with no Stream result.
        has_events: bool,
        activations: Vec<Activation>,
        /// The marker of each activation that got a live result, in order.
        markers: Vec<PeekedMarker>,
        /// True if this Workflow Task sent the last command of the Workflow.
        ends_workflow: bool,
    }

    /// The jobs of each activation of one Workflow Task, with the index of the activation.
    type TaskJobs = Vec<(u64, Vec<Variant>)>;

    impl Task {
        /// Returns true if an activation of the Workflow Task issued append `seq`.
        fn issued(&self, seq: u32) -> bool {
            let mut commands =
                (self.activations.iter()).flat_map(|activation| &activation.commands);
            commands.any(|command| is_command_of(command, CallKey::Append(seq)))
        }

        fn jobs(&self) -> TaskJobs {
            (self.activations.iter())
                .map(|activation| (activation.index, activation.jobs.clone()))
                .collect()
        }

        fn commands_at(&self, index: u64) -> Vec<Command> {
            (self.activations.iter())
                .find(|activation| activation.index == index)
                .map_or(vec![], |activation| activation.commands.clone())
        }
    }

    /// A run that a generated test drives as the machines of Core do.
    struct Run {
        calls: TestCalls,
        /// The index of the next activation of the current Workflow Task.
        activation: u64,
        /// True once Workflow code sent its last command.
        ended: bool,
    }

    impl Run {
        /// Gives Workflow code an activation, and takes its commands. Returns the jobs and the
        /// marker of the activation.
        fn activate(
            &mut self,
            commands: &[Command],
        ) -> Result<(Vec<Variant>, Option<PeekedMarker>), WFMachinesError> {
            let jobs = (self.calls.take_jobs(self.activation).into_iter())
                .map(|job| job.job)
                .collect();
            let marker = self.calls.take_marker().map(PeekedMarker::Append);
            self.activation += 1;
            for command in commands {
                match command {
                    Command::Append(append) => self.calls.append(append.clone())?,
                    Command::Terminal => {
                        self.calls.finish();
                        self.ended = true;
                    }
                }
            }
            if let Some(data) = &marker {
                self.calls.command_record_marker(data)?;
            }
            Ok((jobs, marker))
        }

        /// Returns the appends that the run still tracks.
        fn tracked(&self) -> BTreeSet<CallKey> {
            (self.calls.appends.keys().map(|seq| CallKey::Append(*seq))).collect()
        }
    }

    /// What a replay gives.
    struct Replayed {
        jobs: Vec<TaskJobs>,
        /// The Workflow Task that sent the last command of the Workflow.
        sent_in: Option<usize>,
        run: Run,
    }

    /// Replays `history` with the commands of the first run of `seed`, and goes live in the
    /// Workflow Task `live`, as a new run of Core does.
    fn replay(
        seed: u64,
        history: &[Task],
        live: WorkflowTask,
    ) -> Result<Replayed, WFMachinesError> {
        let calls = TestCalls::new(runtimes(&["mem"]), Phase::Replaying);
        let mut run = Run {
            calls,
            activation: 0,
            ended: false,
        };
        run.calls.set_task(TaskState::Open(live));
        let mut replayed = vec![];
        let mut sent_in = None;
        for (index, task) in history.iter().enumerate() {
            if index > 0 {
                for marker in &history[index - 1].markers {
                    run.calls.marker_recorded(marker)?;
                }
            }
            // Core looks ahead at the markers of the Workflow Task before its first activation.
            for marker in &task.markers {
                run.calls.peeked(marker.clone())?;
            }
            run.activation = 0;
            let mut activations = vec![];
            let mut first = task.has_events;
            while !run.ended {
                if !first && !run.calls.has_jobs(run.activation) {
                    // For a History with chunking off, Core sets its activation index to that of
                    // the next result from History when nothing else needs an activation.
                    match run.calls.next_ready_activation() {
                        Some(at) if at > run.activation => run.activation = at,
                        _ => break,
                    }
                    continue;
                }
                first = false;
                let at = run.activation;
                let (jobs, marker) = run.activate(&task.commands_at(at))?;
                assert_eq!(marker, None, "seed {seed}: a replay records a result");
                activations.push((at, jobs));
            }
            if run.ended && sent_in.is_none() {
                sent_in = Some(index);
            }
            let requests = run.calls.take_requests();
            assert!(requests.is_empty(), "seed {seed}: {requests:?}");
            replayed.push(activations);
        }
        if let Some(task) = history.last() {
            for marker in &task.markers {
                run.calls.marker_recorded(marker)?;
            }
        }
        run.activation = 0;
        run.calls.start_unrecorded_operations()?;
        Ok(Replayed {
            jobs: replayed,
            sent_in,
            run,
        })
    }

    /// The cases that the generated scripts reached, over all seeds.
    #[derive(Default)]
    struct Seen {
        heartbeats: usize,
        failed_tasks: usize,
        /// The last commands that Workflow code sent while a call had no result in a marker.
        ended_with_open_calls: usize,
        /// The commands with a Stream id or a Store name out of range.
        invalid: usize,
        bad_seqs: usize,
    }

    /// The first run of a generated script. It writes History, and checks a replay of it at each
    /// failed Workflow Task and at the end.
    struct FirstRun<'a> {
        seed: u64,
        rng: StdRng,
        seen: &'a mut Seen,
        run: Run,
        history: Vec<Task>,
        task: Task,
        task_attempt: WorkflowTask,
        /// The Store calls in flight, which the Store answers in any order.
        in_flight: Vec<Call>,
        /// Results that arrived while the run had no Workflow Task. Core applies them after the
        /// events of the next task.
        deferred: Vec<StreamResolution>,
        last_append: u32,
        /// The calls whose result no marker has.
        unresolved: BTreeSet<CallKey>,
        /// The state as of the last Workflow Task in History, which a failed task goes back to.
        committed: (u32, BTreeSet<CallKey>),
        /// True if the last completion asked for a new Workflow Task, which can then have no
        /// event.
        forced: bool,
    }

    impl<'a> FirstRun<'a> {
        fn new(seed: u64, seen: &'a mut Seen) -> Self {
            let run = Run {
                calls: TestCalls::new(runtimes(&["mem"]), Phase::Live),
                activation: 0,
                ended: false,
            };
            Self {
                seed,
                rng: StdRng::seed_from_u64(seed),
                seen,
                run,
                history: vec![],
                task: Task::default(),
                task_attempt: task_attempt(3),
                in_flight: vec![],
                deferred: vec![],
                last_append: 0,
                unresolved: BTreeSet::new(),
                committed: Default::default(),
                forced: false,
            }
        }

        /// Runs the script for up to `tasks` Workflow Tasks, or until the Workflow ends.
        fn play(&mut self, tasks: usize) {
            let mut started = false;
            for _ in 0..tasks {
                if !started {
                    self.start_task();
                }
                match self.run_task() {
                    Ok(()) => {
                        if self.history.last().unwrap().ends_workflow {
                            return;
                        }
                        self.between_tasks();
                        self.task_attempt =
                            task_attempt(self.task_attempt.attempt.started_event_id + 4);
                        started = false;
                    }
                    Err(()) => {
                        self.retry();
                        started = true;
                    }
                }
            }
        }

        fn start_task(&mut self) {
            self.run.calls.set_task(TaskState::Open(self.task_attempt));
            if let Some(task) = self.history.last() {
                for marker in &task.markers {
                    self.run.calls.marker_recorded(marker).unwrap();
                }
            }
            self.run.activation = 0;
            for resolution in std::mem::take(&mut self.deferred) {
                self.run.calls.resolve(resolution);
            }
            self.dispatch();
        }

        /// Runs the current Workflow Task until it completes, and returns an error if it fails.
        fn run_task(&mut self) -> Result<(), ()> {
            self.task.has_events = !self.forced || self.rng.random_bool(0.6);
            if self.task.has_events || self.run.calls.has_jobs(self.run.activation) {
                self.activate()?;
            }
            loop {
                if self.run.ended {
                    self.complete();
                    return Ok(());
                }
                if self.run.calls.has_jobs(self.run.activation) {
                    self.activate()?;
                    continue;
                }
                if self.run.calls.outstanding() == 0 {
                    self.complete();
                    return Ok(());
                }
                let seed = self.seed;
                assert!(
                    !self.in_flight.is_empty(),
                    "seed {seed}: a call waits, and none runs"
                );
                match self.rng.random_range(0..40) {
                    // Core gives an activation for the first answer that arrives.
                    0..=35 => {
                        let resolution = self.answer();
                        self.run.calls.resolve(resolution);
                        self.dispatch();
                    }
                    36..=38 => {
                        // The heartbeat completes the Workflow Task while calls run.
                        self.seen.heartbeats += 1;
                        self.complete();
                        return Ok(());
                    }
                    _ => return Err(()),
                }
            }
        }

        /// Gives Workflow code an activation with commands that the script makes up.
        fn activate(&mut self) -> Result<(), ()> {
            let index = self.run.activation;
            let (commands, fatal) = self.commands();
            // The answers that arrived while Workflow code had the activation. Core handles them
            // after the commands of the completion.
            let came = [0, 0, 1, 2, 3, 8][self.rng.random_range(0..6)].min(self.in_flight.len());
            let late: Vec<StreamResolution> = (0..came).map(|_| self.answer()).collect();
            let result = self.run.activate(&commands);
            if let Some(expected) = fatal {
                assert_eq!(result, Err(expected), "seed {}", self.seed);
                return Err(());
            }
            let (jobs, marker) =
                result.unwrap_or_else(|error| panic!("seed {}: {error:?}", self.seed));
            self.task.markers.extend(marker);
            for resolution in late {
                self.run.calls.resolve(resolution);
            }
            for command in &commands {
                match command {
                    Command::Append(append) => {
                        self.unresolved.insert(CallKey::Append(append.seq));
                    }
                    Command::Terminal => {
                        self.seen.ended_with_open_calls += usize::from(!self.unresolved.is_empty());
                        self.unresolved.clear();
                    }
                }
            }
            self.task.activations.push(Activation {
                index,
                jobs,
                commands,
            });
            self.dispatch();
            Ok(())
        }

        /// Returns the commands of an activation. If the last one isn't valid, it also returns the
        /// error that fails the Workflow Task.
        fn commands(&mut self) -> (Vec<Command>, Option<WFMachinesError>) {
            let mut commands = vec![];
            for _ in 0..self.rng.random_range(0..=3) {
                let id = format!("s{}", self.rng.random_range(0..3));
                match self.rng.random_range(0..100) {
                    0..=69 => {
                        self.last_append += 1;
                        commands.push(Command::Append(append(self.last_append, &id)));
                    }
                    70..=72 => {
                        self.seen.invalid += 1;
                        let long = "x".repeat(4097);
                        let (command, error) = match self.rng.random_range(0..3) {
                            0 => {
                                self.last_append += 1;
                                let seq = self.last_append;
                                let error = format!(
                                    "Stream append {seq} is invalid: The Stream id has 4097 \
                                     bytes, more than 4096"
                                );
                                (Command::Append(append(seq, &long)), error)
                            }
                            1 => {
                                self.last_append += 1;
                                let seq = self.last_append;
                                let error = format!(
                                    "Stream append {seq} is invalid: The Stream id is empty"
                                );
                                (Command::Append(append(seq, "")), error)
                            }
                            _ => {
                                self.last_append += 1;
                                let seq = self.last_append;
                                let mut long_store = append(seq, &id);
                                long_store.stream.as_mut().unwrap().store = long;
                                let error = format!(
                                    "Stream append {seq} is invalid: The Store name has 4097 \
                                     bytes, more than 4096"
                                );
                                (Command::Append(long_store), error)
                            }
                        };
                        commands.push(command);
                        return (commands, Some(WFMachinesError::Fatal(error)));
                    }
                    80..=82 => {
                        self.seen.bad_seqs += 1;
                        let seq = self.last_append;
                        let error = match seq {
                            0 => "Stream append has seq 0, and a seq starts at 1".to_string(),
                            _ => format!("Stream append {seq} came after append {seq}"),
                        };
                        commands.push(Command::Append(append(seq, &id)));
                        return (commands, Some(WFMachinesError::Fatal(error)));
                    }
                    83..=86 => {
                        commands.push(Command::Terminal);
                        return (commands, None);
                    }
                    _ => {}
                }
            }
            (commands, None)
        }

        /// Takes a random call in flight, and returns the Store's answer to it.
        fn answer(&mut self) -> StreamResolution {
            let call = (self.in_flight).swap_remove(self.rng.random_range(0..self.in_flight.len()));
            let failure = self.rng.random_bool(0.2).then(|| refused("refused"));
            answer(&call, failure)
        }

        fn dispatch(&mut self) {
            dispatch(&mut self.run.calls, &mut self.in_flight);
        }

        /// Completes the current Workflow Task, and checks that the run tracks exactly the calls
        /// whose result no marker has.
        fn complete(&mut self) {
            self.forced = self.run.calls.needs_next_task();
            let open = self.run.calls.take_completion_marker();
            self.task.markers.extend(open);
            self.run.calls.set_task(TaskState::NoTask);
            for PeekedMarker::Append(marker) in &self.task.markers {
                for append in &marker.appends {
                    self.unresolved.remove(&CallKey::Append(append.seq));
                }
            }
            let mut task = std::mem::take(&mut self.task);
            task.ends_workflow = self.run.ended;
            self.history.push(task);
            self.committed = (self.last_append, self.unresolved.clone());
            let seed = self.seed;
            assert_eq!(self.run.tracked(), self.unresolved, "seed {seed}");
            let in_flight = &self.in_flight;
            assert!(
                !self.run.ended || in_flight.is_empty(),
                "seed {seed}: {in_flight:?}"
            );
            assert!(self.run.calls.replay.ready.is_empty(), "seed {seed}");
            let queued = self.run.calls.queues.values().flatten();
            let waiting = self.run.calls.done.iter().chain(queued);
            assert!(
                waiting
                    .into_iter()
                    .all(|call| self.unresolved.contains(call)),
                "seed {seed}"
            );
        }

        /// Lets the Store answer some calls while the run has no Workflow Task. The answers wait
        /// in `deferred`.
        fn between_tasks(&mut self) {
            for _ in 0..self.rng.random_range(0..=2) {
                if !self.in_flight.is_empty() {
                    let resolution = self.answer();
                    self.deferred.push(resolution);
                }
            }
        }

        /// Fails the current Workflow Task. A new run replays History and goes live in the next
        /// attempt.
        fn retry(&mut self) {
            self.seen.failed_tasks += 1;
            // The server writes the failure of a first attempt, so the second attempt starts at a
            // new event. Each later attempt has the events of the second one.
            if self.task_attempt.attempt.attempt == 1 {
                self.task_attempt.attempt.started_event_id += 3;
            }
            self.run.calls.stop();
            self.in_flight.clear();
            self.deferred.clear();
            (self.last_append, self.unresolved) = self.committed.clone();
            self.task = Task::default();
            self.task_attempt.attempt.attempt += 1;
            self.run = self.check_replay(self.task_attempt);
            self.dispatch();
        }

        /// Replays History, checks it against the first run, and returns the replayed run.
        fn check_replay(&self, live: WorkflowTask) -> Run {
            let seed = self.seed;
            let Replayed {
                jobs: replayed,
                sent_in,
                mut run,
            } = replay(seed, &self.history, live)
                .unwrap_or_else(|error| panic!("seed {seed}: {error:?}"));
            let first: Vec<_> = self.history.iter().map(Task::jobs).collect();
            assert_eq!(replayed, first, "seed {seed}");
            let ended = self.history.iter().position(|task| task.ends_workflow);
            assert_eq!(sent_in, ended, "seed {seed}");
            // The replay resumes each call whose result no marker has, and only those.
            assert_eq!(run.tracked(), self.unresolved, "seed {seed}");
            let recorded: BTreeSet<CallKey> = (self.history.iter())
                .flat_map(|task| task.markers.iter())
                .flat_map(|PeekedMarker::Append(marker)| marker.appends.iter())
                .map(|append| CallKey::Append(append.seq))
                .collect();
            for request in run.calls.take_requests() {
                let Request::Run(Call {
                    seq,
                    op: Op::Append(append, _),
                    ..
                }) = &request
                else {
                    panic!("seed {seed}: {request:?}");
                };
                let (key, sent) = (CallKey::Append(*seq), &append.producer);
                assert!(!recorded.contains(&key), "seed {seed}: {key} ran again");
                let original = (self.history.iter())
                    .find(|task| task.issued(*seq))
                    .and_then(|task| {
                        task.markers
                            .iter()
                            .find_map(|PeekedMarker::Append(m)| m.pending_origin)
                    });
                let mut expected = live;
                if let Some(o) = original {
                    expected.workflow_task_id = o.workflow_task_id;
                    expected.attempt = WorkflowTaskAttempt {
                        started_event_id: o.started_event_id,
                        attempt: o.attempt,
                        started_time: o.started_time,
                    };
                }
                let expected = producer(&run.calls.producer, expected);
                assert_eq!(*sent, Some(expected), "seed {seed}");
                run.calls.requests.push(request);
            }
            run
        }
    }

    #[test]
    fn a_replay_of_history_gives_workflow_code_the_same_jobs_in_the_same_activations() {
        let mut seen = Seen::default();
        for seed in 0..SEEDS {
            let mut first = FirstRun::new(seed, &mut seen);
            first.play(12);
            let live = task_attempt(first.task_attempt.attempt.started_event_id + 4);
            first.check_replay(live);
        }
        // The scripts reach each case that the test is for.
        let Seen {
            heartbeats,
            failed_tasks,
            ended_with_open_calls,
            invalid,
            bad_seqs,
        } = seen;
        let counts = [
            heartbeats,
            failed_tasks,
            ended_with_open_calls,
            invalid,
            bad_seqs,
        ];
        assert!(counts.iter().all(|count| *count > 0), "{counts:?}");
    }

    #[test]
    fn the_calls_of_one_stream_go_to_the_store_one_at_a_time_in_call_order() {
        let mut together = 0;
        for seed in 0..SEEDS {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut calls = calls(Phase::Live, 3);
            // The calls of each Stream that have no result yet, in the order of their commands.
            let mut queues: BTreeMap<String, VecDeque<CallKey>> = BTreeMap::new();
            let mut in_flight: Vec<Call> = vec![];
            let (mut appends, mut task, mut ended) = (0, 3, false);
            for _ in 0..60 {
                let id = format!("s{}", rng.random_range(0..4));
                match rng.random_range(0..20) {
                    _ if ended => {}
                    0..=15 => {
                        appends += 1;
                        calls.append(append(appends, &id)).unwrap();
                        queues
                            .entry(id)
                            .or_default()
                            .push_back(CallKey::Append(appends));
                    }
                    16 => {
                        calls.finish();
                        queues.clear();
                        ended = true;
                    }
                    _ => {}
                }
                if rng.random_bool(0.15) {
                    task += 4;
                    next_task(&mut calls, task);
                }
                dispatch(&mut calls, &mut in_flight);
                // The Store answers some of the calls in flight, in any order.
                for _ in 0..rng.random_range(0..=2) {
                    if in_flight.is_empty() {
                        break;
                    }
                    let call = in_flight.swap_remove(rng.random_range(0..in_flight.len()));
                    let (key, id) = target(&call);
                    let oldest = queues.get_mut(id).and_then(VecDeque::pop_front);
                    assert_eq!(oldest, Some(key), "seed {seed}: Stream {id}");
                    let failure = rng.random_bool(0.3).then(|| refused("no"));
                    calls.resolve(answer(&call, failure));
                    dispatch(&mut calls, &mut in_flight);
                }
                // Each Stream with calls that wait has its oldest one in flight, and only that
                // one, whatever the other Streams do.
                for id in (0..4).map(|index| format!("s{index}")) {
                    let of_stream = in_flight.iter().map(target).filter(|(_, of)| *of == id);
                    let running: Vec<CallKey> = of_stream.map(|(key, _)| key).collect();
                    let oldest = queues.get(&id).and_then(|queue| queue.front().copied());
                    assert_eq!(running, Vec::from_iter(oldest), "seed {seed}: Stream {id}");
                }
                let streams: std::collections::HashSet<&str> =
                    in_flight.iter().map(|call| target(call).1).collect();
                together += usize::from(streams.len() > 1);
            }
        }
        assert!(together > 0);
    }

    /// A change of History or of Workflow code that a replay must not take for the first run.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Change {
        /// The command of a call is on another Stream.
        Stream,
        /// The command of a call is on another Store.
        Store,
        /// Workflow code never issues a call that History has an entry of.
        Missing,
        /// History has an entry twice.
        Twice,
        /// History has an entry for a seq that no command has.
        Seq,
        /// History has an entry at another activation.
        Activation,
    }

    /// Makes a random change to `history`, if it has an entry to change.
    fn mutate(rng: &mut StdRng, history: &mut [Task]) -> Option<Change> {
        let entries: Vec<(usize, usize, CallKey)> = (history.iter().enumerate())
            .flat_map(|(index, task)| task.markers.iter().enumerate().map(move |m| (index, m)))
            .flat_map(|(index, (at, PeekedMarker::Append(marker)))| {
                (marker.appends.iter()).map(move |append| (index, at, CallKey::Append(append.seq)))
            })
            .collect();
        if entries.is_empty() {
            return None;
        }
        let (task, at_marker, call) = entries[rng.random_range(0..entries.len())];
        let change = [
            Change::Stream,
            Change::Store,
            Change::Missing,
            Change::Twice,
            Change::Seq,
            Change::Activation,
        ][rng.random_range(0..6)];
        if let Change::Stream | Change::Store | Change::Missing = change {
            let commands = (history.iter_mut())
                .flat_map(|task| task.activations.iter_mut())
                .map(|activation| &mut activation.commands)
                .find(|commands| commands.iter().any(|command| is_command_of(command, call)))?;
            let at = commands
                .iter()
                .position(|command| is_command_of(command, call))?;
            match (change, &mut commands[at]) {
                (Change::Missing, _) => {
                    commands.remove(at);
                }
                (Change::Store, Command::Append(append)) => {
                    append.stream.as_mut().unwrap().store.push('!')
                }
                (_, Command::Append(append)) => append.stream.as_mut().unwrap().id.push('!'),
                (_, Command::Terminal) => return None,
            }
            return Some(change);
        }
        let PeekedMarker::Append(marker) = &mut history[task].markers[at_marker];
        let appends = &mut marker.appends;
        let CallKey::Append(seq) = call;
        let at = appends.iter().position(|append| append.seq == seq)?;
        match change {
            Change::Twice => appends.push(appends[at].clone()),
            Change::Seq => appends[at].seq = 999,
            Change::Activation => appends[at].activation_index += 1,
            Change::Stream | Change::Store | Change::Missing => unreachable!("Handled above"),
        }
        Some(change)
    }

    fn is_command_of(command: &Command, call: CallKey) -> bool {
        match (command, call) {
            (Command::Append(append), CallKey::Append(seq)) => append.seq == seq,
            (Command::Terminal, _) => false,
        }
    }

    #[test]
    fn changed_workflow_code_is_a_nondeterminism_error() {
        let mut seen = Seen::default();
        let mut mutated = 0;
        for seed in 0..SEEDS {
            let mut first = FirstRun::new(seed, &mut seen);
            first.play(6);
            let mut rng = StdRng::seed_from_u64(seed);
            let mut history = first.history.clone();
            let Some(change) = mutate(&mut rng, &mut history) else {
                continue;
            };
            mutated += 1;
            let first_jobs: Vec<_> = first.history.iter().map(Task::jobs).collect();
            match replay(seed, &history, task_attempt(1000)) {
                Err(WFMachinesError::Nondeterminism(_)) => {}
                // An entry at another activation can match a call. Then Workflow code gets other
                // jobs, which is as wrong as an error.
                Ok(replayed) if change == Change::Activation => {
                    assert_ne!(replayed.jobs, first_jobs, "seed {seed}: {change:?}");
                }
                other => panic!("seed {seed}: {change:?}: {:?}", other.map(|r| r.jobs)),
            }
        }
        assert!(mutated > SEEDS / 2, "{mutated}");
    }

    #[test]
    fn a_last_command_before_a_recorded_result_is_a_nondeterminism_error() {
        let mut replay = calls(Phase::Replaying, 3);
        replay.append(append(1, "s")).unwrap();
        replay.peeked(marker(1, 1, "s")).unwrap();
        replay.finish();
        assert!(jobs(&mut replay, 1).is_empty());
        assert!(matches!(
            replay.marker_recorded(&marker(1, 1, "s")),
            Err(WFMachinesError::Nondeterminism(_))
        ));
    }

    #[test]
    fn an_append_with_no_store_name_gets_its_store_when_it_goes_live() {
        // A live append gets its Store with its command, and its marker entry records that Store.
        let mut live = calls(Phase::Live, 3);
        live.append(nameless(1)).unwrap();
        assert_eq!(stores_of(&mut live), [(1, "mem".to_string())]);
        finish(&mut live, 1, None);
        assert_eq!(jobs(&mut live, 0), ["append 1"]);
        assert_eq!(live.take_marker().unwrap().appends[0].store, "mem");

        // A replayed append gets its Store once the replay is over. It then waits in one queue
        // with the named appends to the same Stream, in seq order.
        let mut replaying = calls(Phase::Replaying, 3);
        replaying.append(nameless(1)).unwrap();
        replaying.append(append(2, "s")).unwrap();
        replaying.append(nameless(3)).unwrap();
        replaying.start_unrecorded_operations().unwrap();
        for seq in 1..=3 {
            assert_eq!(stores_of(&mut replaying), [(seq, "mem".to_string())]);
            finish(&mut replaying, seq, None);
        }
    }

    #[test]
    fn an_append_needs_its_runtime_only_when_it_goes_live() {
        let missing = Err(WFMachinesError::Stream(
            "This Worker has no Stream runtime for the Store `mem`".to_string(),
        ));
        let mut live = calls_with(&[], Phase::Live);
        assert_eq!(live.append(append(1, "s")), missing);
        assert!(live.appends.is_empty());
        assert!(live.take_requests().is_empty());

        let mut replaying = calls_with(&[], Phase::Replaying);
        replaying.append(append(1, "s")).unwrap();
        assert_eq!(replaying.start_unrecorded_operations(), missing);
        assert!(replaying.take_requests().is_empty());

        // An append whose result is in History makes no Store call, so it needs no runtime.
        for stores in [&[][..], &["other"][..], &["mem", "other"][..]] {
            for command in [append(1, "s"), nameless(1)] {
                let mut replay = calls_with(stores, Phase::Replaying);
                replay.append(command).unwrap();
                replay.peeked(marker(0, 1, "s")).unwrap();
                assert_eq!(jobs(&mut replay, 0), ["append 1"]);
                assert!(replay.take_requests().is_empty());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_named_append_reaches_its_store() {
        let stores = [
            ("mem", Arc::new(MemoryStore::default())),
            ("other", Arc::new(MemoryStore::default())),
        ];
        let runtimes = StreamRuntimes::new(stores.iter().map(|(name, store)| {
            let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
            (name.to_string(), Arc::new(runtime))
        }));
        let mut calls = TestCalls::new(runtimes.clone(), Phase::Live);
        calls.set_task(TaskState::Open(task_attempt(3)));
        calls.append(append(1, "first")).unwrap();
        let mut second = append(2, "second");
        second.stream.as_mut().unwrap().store = "other".into();
        calls.append(second).unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        let manager = StreamManager::new(runtimes, Handle::current(), move |_, _| {
            tx.send(()).unwrap();
        });
        manager.dispatch("r", calls.take_requests());
        for _ in 0..2 {
            timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap();
        }
        for ((_, store), stream) in stores.iter().zip(["first", "second"]) {
            let requests = store.requests();
            let [StoreRequest::Append(request, _)] = &requests[..] else {
                panic!("expected one append for {stream}, got {requests:?}");
            };
            assert_eq!(request.stream_id, stream);
        }
    }
}
