//! The Stream calls of one run. Nothing here does I/O. The machines of the run drive the calls,
//! and the Worker's [`StreamManager`](super::StreamManager) runs the requests that they start.

use super::{
    MAX_STORE_NAME_BYTES, StreamRuntimes, TaskState, WorkflowTask,
    manager::{Call, Op, Outcome, Request, StreamResolution},
    marker::append_job,
};
use crate::worker::workflow::WFMachinesError;
use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    fmt,
    sync::atomic::{AtomicU64, Ordering},
};
use temporalio_common::protos::{
    coresdk::{
        external_data::{StreamAppendMarkerData, StreamAppendResult},
        workflow_activation::workflow_activation_job,
        workflow_commands::AppendToStream,
    },
    temporal::api::common::v1::Payload,
};
use temporalio_streams::{
    AnyError,
    attempt::attempt_key,
    ids::validate_stream_id,
    proto::{
        AppendRecord, Producer, WorkflowProducer,
        producer::Kind,
        sdk::{AppendRecordsRequest, StreamRef},
    },
};

/// One counter for the whole process, so a late result of an evicted run never matches a call of
/// the run that replaces it.
static CALL_IDS: AtomicU64 = AtomicU64::new(0);

/// How far a run is through its History.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Replaying,
    /// The replay is over, so calls run.
    Live,
    /// The run is on a replay Worker, which makes no live calls.
    ReplayOnly,
    /// The run stopped its calls, at a failed task or at the command that ends the Workflow, so it
    /// records no new call.
    Stopped,
}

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

struct Append {
    stream: StreamRef,
    task: Option<WorkflowTask>,
    state: AppendState,
}

enum AppendState {
    Waiting {
        bodies: Vec<Payload>,
    },
    Running(u64),
    /// The result waits for an activation, in the form that the marker records it.
    Done(StreamAppendResult),
}

pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// Queued appends share these run ids but keep the task that issued each command.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    phase: Phase,
    task: TaskState,
    appends: HashMap<u32, Append>,
    /// The appends of each Stream, in the order that they were queued. Only the head runs.
    queues: HashMap<(String, String), VecDeque<CallKey>>,
    last_append: u32,
    /// The live calls whose result waits for an activation.
    done: BTreeSet<CallKey>,
    /// The live results of the current activation, which its marker records.
    marker: StreamAppendMarkerData,
    requests: Vec<Request>,
}

impl WorkflowStreamState {
    /// Creates the calls of a new run, which writes as the Workflow Producer with these ids.
    pub(crate) fn new(
        namespace: &str,
        workflow_id: &str,
        run_id: &str,
        runtimes: StreamRuntimes,
        phase: Phase,
    ) -> Self {
        debug_assert_ne!(phase, Phase::Stopped);
        Self {
            producer: WorkflowProducer {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
                run_id: run_id.to_string(),
                ..Default::default()
            },
            runtimes,
            phase,
            task: TaskState::NoTask,
            appends: HashMap::new(),
            queues: HashMap::new(),
            last_append: 0,
            done: BTreeSet::new(),
            marker: StreamAppendMarkerData::default(),
            requests: vec![],
        }
    }

    /// When the task opens, the head of each queue starts.
    pub(crate) fn set_task(&mut self, state: TaskState) {
        self.task = state;
        self.start_heads();
    }

    pub(crate) fn append(&mut self, command: AppendToStream) -> Result<(), WFMachinesError> {
        if self.phase == Phase::Stopped {
            return Ok(());
        }
        let AppendToStream {
            seq,
            stream,
            bodies,
        } = command;
        next_seq("append", seq, &mut self.last_append)?;
        let mut stream = valid_stream(CallKey::Append(seq), stream)?;
        if self.phase == Phase::Live {
            self.resolve_store(&mut stream)?;
            if self.runtimes.get(&stream.store).is_none() {
                return Err(no_runtime(&stream));
            }
        }
        let task = match self.phase {
            Phase::Live => self.task.task(),
            Phase::Replaying | Phase::ReplayOnly | Phase::Stopped => None,
        };
        let state = AppendState::Waiting { bodies };
        let queue = key(&stream);
        if self.phase == Phase::Live {
            self.queues
                .entry(queue.clone())
                .or_default()
                .push_back(CallKey::Append(seq));
        }
        self.appends.insert(
            seq,
            Append {
                stream,
                task,
                state,
            },
        );
        self.start_head(&queue);
        Ok(())
    }

    /// Handles the result of a running call, and starts the next call of its Stream. It ignores the
    /// result of a call that was stopped.
    pub(crate) fn resolve(&mut self, resolution: StreamResolution) {
        let StreamResolution {
            call_id,
            seq,
            outcome,
        } = resolution;
        let (call, queue) = match outcome {
            Outcome::Append(result) => {
                let Some(append) = self.appends.get_mut(&seq) else {
                    return;
                };
                if !matches!(append.state, AppendState::Running(id) if id == call_id) {
                    return;
                }
                append.state = AppendState::Done(StreamAppendResult {
                    seq,
                    stream_id: append.stream.id.clone(),
                    store: append.stream.store.clone(),
                    activation_index: 0,
                    result: Some(result),
                });
                (CallKey::Append(seq), key(&append.stream))
            }
        };
        self.done.insert(call);
        self.leave_queue(&queue, call);
    }

    pub(in crate::worker::workflow) fn has_jobs(&self) -> bool {
        self.phase != Phase::Stopped && self.task.is_open() && !self.done.is_empty()
    }

    pub(in crate::worker::workflow) fn take_jobs(
        &mut self,
        activation: u64,
    ) -> Vec<(u64, workflow_activation_job::Variant)> {
        let mut jobs = vec![];
        if !self.task.is_open() {
            return jobs;
        }
        while let Some(&call) = self.done.first() {
            let Some(job) = self.record(call, activation) else {
                break;
            };
            self.done.remove(&call);
            self.leave(call);
            jobs.push((activation, job));
        }
        jobs
    }

    pub(crate) fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
        if self.phase != Phase::Replaying {
            return Ok(());
        }
        // Implicit and explicit refs can resolve to the same queue when replay goes live.
        let mut pending: Vec<_> = self
            .appends
            .iter()
            .filter_map(|(&seq, append)| {
                matches!(append.state, AppendState::Waiting { .. }).then_some(seq)
            })
            .collect();
        pending.sort_unstable();
        let mut resolved = Vec::with_capacity(pending.len());
        for seq in pending {
            let mut stream = self.appends[&seq].stream.clone();
            self.resolve_store(&mut stream)?;
            if self.runtimes.get(&stream.store).is_none() {
                return Err(no_runtime(&stream));
            }
            resolved.push((seq, stream));
        }
        let task = self.task.task();
        for (seq, stream) in resolved {
            let append = self
                .appends
                .get_mut(&seq)
                .expect("The waiting append is present");
            append.task = append.task.or(task);
            self.queues
                .entry(key(&stream))
                .or_default()
                .push_back(CallKey::Append(seq));
            append.stream = stream;
        }
        self.phase = Phase::Live;
        self.start_heads();
        Ok(())
    }

    /// Drops each call at a command that ends the Workflow, as Core drops a Local Activity there.
    /// The markers keep the results that Workflow code already got in the task.
    pub(crate) fn stop_for_terminal(&mut self) {
        let mut unsent = HashSet::new();
        self.requests.retain(|request| match request {
            Request::Run(call) => {
                unsent.insert(call.call_id);
                false
            }
            Request::Stop(_) => true,
        });
        let running = (self.appends.values())
            .filter_map(|append| match append.state {
                AppendState::Running(call_id) => Some(call_id),
                _ => None,
            })
            .filter(|call_id| !unsent.contains(call_id));
        self.requests.extend(running.map(Request::Stop));
        self.phase = Phase::Stopped;
        self.appends.clear();
        self.queues.clear();
        self.done.clear();
    }

    /// Returns true while a call has no result in a marker, so the run needs another task.
    pub(crate) fn needs_next_task(&self) -> bool {
        !self.appends.is_empty()
    }

    /// Returns the number of live calls that hold the task open, as a Local Activity does.
    pub(crate) fn outstanding(&self) -> usize {
        if self.phase != Phase::Live {
            return 0;
        }
        (self.appends.values())
            .filter(|append| {
                matches!(
                    append.state,
                    AppendState::Waiting { .. } | AppendState::Running(_)
                )
            })
            .count()
    }

    /// Returns the marker of the live results that the last [`Self::take_jobs`] gave, if it gave
    /// any.
    pub(crate) fn take_marker(&mut self) -> Option<StreamAppendMarkerData> {
        (!self.marker.appends.is_empty()).then(|| std::mem::take(&mut self.marker))
    }

    pub(crate) fn take_requests(&mut self) -> Vec<Request> {
        std::mem::take(&mut self.requests)
    }

    pub(crate) fn stop(&mut self) {
        self.stop_for_terminal();
        self.task = TaskState::NoTask;
        self.marker = StreamAppendMarkerData::default();
        self.requests.clear();
    }

    /// Gives a ref with no Store name the Store of the Worker's runtime under the empty name, else
    /// of its only runtime. Only a live write needs to resolve a Store.
    fn resolve_store(&self, stream: &mut StreamRef) -> Result<(), WFMachinesError> {
        if !stream.store.is_empty() {
            return Ok(());
        }
        let Some(store) = self.runtimes.default_store() else {
            return Err(WFMachinesError::Stream(format!(
                "A Stream call with no Store name needs a Stream runtime under the empty name or \
                 exactly one Stream runtime, and this Worker has {}",
                self.runtimes.count()
            )));
        };
        stream.store = store.to_string();
        Ok(())
    }

    /// Records a live result in the marker of the activation at `activation`, and returns its
    /// job.
    fn record(
        &mut self,
        call: CallKey,
        activation: u64,
    ) -> Option<workflow_activation_job::Variant> {
        let CallKey::Append(seq) = call;
        let AppendState::Done(result) = &self.appends[&seq].state else {
            return None;
        };
        let entry = StreamAppendResult {
            activation_index: activation,
            ..result.clone()
        };
        let job = append_job(&entry).into();
        self.marker.appends.push(entry);
        Some(job)
    }

    /// Starts the call at the head of each queue, once the run is live and its task is open. It
    /// runs only when the task opens and at go-live, because any other change starts the head of
    /// its own queue.
    fn start_heads(&mut self) {
        if self.phase != Phase::Live || !self.task.is_open() {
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
        if self.phase != Phase::Live || !self.task.is_open() {
            return;
        }
        if let Some(&call) = self.queues.get(queue).and_then(VecDeque::front) {
            self.start(call);
        }
    }

    /// Starts `call` if it waits with an attempt. A call that already runs, or that has no attempt
    /// yet, stays as it is.
    fn start(&mut self, call: CallKey) {
        let (seq, call_id, stream, op) = match call {
            CallKey::Append(seq) => {
                let Some(append) = self.appends.get_mut(&seq) else {
                    return;
                };
                let Some(task) = append.task else {
                    return;
                };
                if !matches!(append.state, AppendState::Waiting { .. }) {
                    return;
                }
                let call_id = CALL_IDS.fetch_add(1, Ordering::Relaxed);
                let running = AppendState::Running(call_id);
                let AppendState::Waiting { bodies, .. } =
                    std::mem::replace(&mut append.state, running)
                else {
                    return;
                };
                let producer = producer(&self.producer, task);
                let request_id = request_id(&self.producer.run_id, &producer, seq);
                let request = AppendRecordsRequest {
                    r#ref: Some(append.stream.clone()),
                    producer: Some(producer),
                    records: (bodies.into_iter())
                        .map(|body| AppendRecord { body: Some(body) })
                        .collect(),
                };
                (
                    seq,
                    call_id,
                    &append.stream,
                    Op::Append(request, request_id),
                )
            }
        };
        let call = Call {
            call_id,
            seq,
            store: stream.store.clone(),
            op,
        };
        self.requests.push(Request::Run(call));
    }

    fn leave(&mut self, call: CallKey) {
        let CallKey::Append(seq) = call;
        self.appends.remove(&seq);
    }

    /// Removes `call` from its queue. If it was the head, the next call of the queue starts.
    fn leave_queue(&mut self, queue: &(String, String), call: CallKey) {
        let Some(calls) = self.queues.get_mut(queue) else {
            return;
        };
        let was_head = calls.front() == Some(&call);
        if was_head {
            calls.pop_front();
        } else {
            calls.retain(|queued| *queued != call);
        }
        if calls.is_empty() {
            self.queues.remove(queue);
        } else if was_head {
            self.start_head(queue);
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

/// A command with no Stream, or with an id or a Store name out of range, fails its Workflow Task.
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

fn no_runtime(stream: &StreamRef) -> WFMachinesError {
    WFMachinesError::Stream(format!(
        "This Worker has no Stream runtime for the Store `{}`",
        stream.store
    ))
}

fn producer(run: &WorkflowProducer, task: WorkflowTask) -> Producer {
    Producer {
        kind: Some(Kind::Workflow(WorkflowProducer {
            workflow_task_id: task.workflow_task_id,
            attempt: Some(task.attempt),
            ..run.clone()
        })),
    }
}

/// Returns `<run id>/<attempt key in hex>/<seq>`. A new try of an append has the same id, so the
/// Store writes its batch once. A later attempt of the task has another id.
fn request_id(run_id: &str, producer: &Producer, seq: u32) -> String {
    let key: String = (attempt_key(producer.kind.as_ref()).iter())
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{run_id}/{key}/{seq}")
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
    use std::{collections::BTreeMap, sync::Arc};
    use temporalio_common::protos::coresdk::{
        external_data::{StreamAppendOffsets, StreamFailure, stream_append_result},
        workflow_activation::{ResolveStreamAppend, resolve_stream_append},
    };
    use temporalio_streams::{
        AnyError, StreamRuntime, proto::WorkflowTaskAttempt, record::StoreLimits,
    };
    use tokio::{
        runtime::Handle,
        sync::mpsc,
        time::{Duration, timeout},
    };
    use workflow_activation_job::Variant;

    const SEEDS: u64 = 400;

    fn runtimes(stores: &[&str]) -> StreamRuntimes {
        StreamRuntimes::new(stores.iter().map(|name| {
            let store = Arc::new(MemoryStore::default());
            let runtime = StreamRuntime::new(store, StoreLimits::default());
            (name.to_string(), Arc::new(runtime))
        }))
    }

    fn calls(phase: Phase, task: i64) -> WorkflowStreamState {
        let mut calls = WorkflowStreamState::new("n", "w", "r", runtimes(&["mem"]), phase);
        calls.set_task(TaskState::Open(task_attempt(task)));
        calls
    }

    /// Completes the current task, and opens the next one.
    fn next_task(calls: &mut WorkflowStreamState, task: i64) {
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

    fn appended(seq: u32) -> stream_append_result::Result {
        stream_append_result::Result::Appended(StreamAppendOffsets {
            first_offset: vec![seq as u8],
            last_offset: vec![seq as u8],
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
    fn started(calls: &mut WorkflowStreamState) -> Vec<String> {
        let mut started: Vec<String> = (calls.take_requests().into_iter())
            .map(|request| {
                let (call, stream, producer) = match request {
                    Request::Run(Call {
                        seq,
                        op: Op::Append(r, _),
                        ..
                    }) => (CallKey::Append(seq), r.r#ref, r.producer),
                    Request::Stop(_) => return "stop".to_string(),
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

    /// Gives a running call its result, a failure with `message` if there is one.
    fn finish(calls: &mut WorkflowStreamState, call: CallKey, message: Option<&str>) {
        let failed = message.map(refused);
        let CallKey::Append(seq) = call;
        let AppendState::Running(call_id) = calls.appends[&seq].state else {
            panic!("{call} doesn't run");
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
    fn jobs(calls: &mut WorkflowStreamState, activation: u64) -> Vec<String> {
        (calls.take_jobs(activation).into_iter())
            .map(|(_, job)| match job {
                Variant::ResolveStreamAppend(ResolveStreamAppend {
                    seq,
                    status: Some(resolve_stream_append::Status::Failed(failure)),
                }) => format!("append {seq}: {}", failure.message),
                Variant::ResolveStreamAppend(append) => format!("append {}", append.seq),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    /// Returns the key of a call that runs, and the id of its Stream.
    fn target(call: &Call) -> (CallKey, &str) {
        let Op::Append(request, _) = &call.op;
        (
            CallKey::Append(call.seq),
            &request.r#ref.as_ref().unwrap().id,
        )
    }

    /// Moves the calls that the run starts into `in_flight`, and drops the ones that it stops.
    fn dispatch(calls: &mut WorkflowStreamState, in_flight: &mut Vec<Call>) {
        for request in calls.take_requests() {
            match request {
                Request::Run(call) => in_flight.push(call),
                Request::Stop(call_id) => in_flight.retain(|call| call.call_id != call_id),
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
    fn a_live_call_keeps_the_attempt_of_the_task_in_hand() {
        let mut calls = calls(Phase::Live, 3);
        calls.append(append(1, "s")).unwrap();
        calls.append(append(2, "s")).unwrap();
        assert_eq!(started(&mut calls), ["append 1 of s at 3"]);
        // Append 2 waits in the queue of its Stream past the end of its task.
        next_task(&mut calls, 7);
        calls.append(append(3, "s")).unwrap();
        finish(&mut calls, CallKey::Append(1), None);
        assert_eq!(started(&mut calls), ["append 2 of s at 3"]);
        finish(&mut calls, CallKey::Append(2), None);
        assert_eq!(started(&mut calls), ["append 3 of s at 7"]);
    }

    #[test]
    fn a_result_waits_with_its_call_until_an_activation_takes_it() {
        let mut live = calls(Phase::Live, 3);
        live.append(append(1, "s")).unwrap();
        live.append(append(2, "t")).unwrap();
        started(&mut live);
        finish(&mut live, CallKey::Append(2), None);
        finish(&mut live, CallKey::Append(1), None);
        live.set_task(TaskState::Completing(task_attempt(3)));
        assert!(!live.has_jobs());
        assert_eq!(jobs(&mut live, 4), Vec::<String>::new());
        assert_eq!(live.take_marker(), None);
        next_task(&mut live, 7);
        assert!(live.has_jobs());
        assert_eq!(jobs(&mut live, 0), ["append 1", "append 2"]);
        assert_eq!(entries(live.take_marker()), [(1, 0), (2, 0)]);
        live.append(append(3, "s")).unwrap();
        started(&mut live);
        finish(&mut live, CallKey::Append(3), None);
        assert_eq!(jobs(&mut live, 2), ["append 3"]);
        assert_eq!(entries(live.take_marker()), [(3, 2)]);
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
                        // The last command of the Workflow stops each call.
                        calls.stop_for_terminal();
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
                let streams: HashSet<&str> = in_flight.iter().map(|call| target(call).1).collect();
                together += usize::from(streams.len() > 1);
            }
        }
        assert!(together > 0);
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
        let mut calls = WorkflowStreamState::new("n", "w", "r", runtimes.clone(), Phase::Live);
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
