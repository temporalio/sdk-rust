//! The Stream calls of one run.
//!
//! [`WorkflowStreamState`] owns the state machine of each append. It decides which append to a
//! Stream starts next, which activation gets each result, and what the marker of an activation
//! records. It does no I/O, so a test can drive it step by step. The Worker's
//! [`StreamManager`](super::StreamManager) runs the Store calls that it asks for.
//!
//! # Order
//!
//! The appends to one Stream go to the Store one at a time, in command order. Each Stream, named by
//! its Store and its id, has a queue, and only the first append of a queue runs. The appends to
//! different Streams run side by side.
//!
//! # Activation index
//!
//! A replay must give each result in the same activation as the first run, or a Workflow that
//! races two appends could take another branch. So each marker entry records the index of its
//! activation. The `activation_order` module says how Core counts the index and places each result
//! among the Local Activity results.
//!
//! # Replay
//!
//! Before the first activation of a Workflow Task, Core looks ahead in History for the markers of
//! the task and gives them to [`WorkflowStreamState::peeked`]. A result whose command Workflow code
//! hasn't issued yet waits for the command. When the replay is over, each append that has no
//! result in History goes live, in `seq` order.
//!
//! A cached run can't take a result that another attempt or Worker recorded. Its live appends wait
//! for the answers of their own Store calls, and only a replaying append takes a result from
//! History. So when a new Workflow Task brings a marker that this run didn't write, Core evicts the
//! run, and the run that replaces it replays from History.

use super::{
    DEFAULT_PAGE_BYTES, DEFAULT_PAGE_RECORDS, MAX_STORE_NAME_BYTES, MarkerReads, StreamRuntimes,
    StreamSettings, TaskState, WorkflowTask,
    manager::{Call, LastTry, Op, Outcome, ReadCall, Request, StreamResolution},
    marker::PeekedMarker,
    read::{After, ReadDone, read_job},
    replay::{ReplayError, needs_records, offset_text},
};
use crate::worker::workflow::{
    WFMachinesError, machines::stream_append_state_machine::StreamAppendMachine,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fmt, mem,
    time::Duration,
};
use temporalio_common::protos::coresdk::{
    external_data::{
        StreamAppendMarkerData, StreamAppendOrigin, StreamAppendResult, StreamFailure,
        StreamReadMarkerData, StreamReadResult,
    },
    workflow_activation::workflow_activation_job,
    workflow_commands::{AppendToStream, ReadStream},
};
use temporalio_streams::{
    AnyError, AnyReason, ReadError,
    ids::{validate_offset, validate_stream_id},
    proto::{
        StreamErrorReason, StreamRecord, WorkflowProducer,
        sdk::{ReadRecordsRequest, StreamRef},
    },
};

impl From<ReplayError> for WFMachinesError {
    fn from(error: ReplayError) -> Self {
        match error {
            ReplayError::Unavailable(message) => WFMachinesError::Stream(message),
        }
    }
}

/// The kind and seq of a call. Core gives the results of one activation in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CallKey {
    Append(u32),
    Read(u32),
}

impl fmt::Display for CallKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallKey::Append(seq) => write!(f, "append {seq}"),
            CallKey::Read(seq) => write!(f, "read {seq}"),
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

struct Read {
    stream: StreamRef,
    /// The request of each start of the read, with the page size of the read.
    request: ReadRecordsRequest,
    /// How long the read waits for a Record, as its command asks.
    wait: Duration,
    /// How long the call that runs asks the Store to wait, which the read limit can cut.
    sent_wait: Duration,
    /// True once the read had a check in the task in hand. A read that its check parked doesn't
    /// start again in that task.
    checked: bool,
    state: ReadState,
}

enum ReadState {
    WaitingForHistory,
    Waiting,
    /// The read runs, and has the failure of its last try while it waits to try again. A check
    /// (true) is one Store call with no wait.
    Running(u64, LastTry, bool),
    /// The result waits for an activation.
    Done(ReadDone),
    /// History has the result, which waits for its activation.
    Replayed,
}

/// A read entry of History, with the Records that the replay read for its page.
struct HeldRead {
    entry: StreamReadResult,
    records: Result<Vec<StreamRecord>, ReplayError>,
}

/// The results that Core found in the markers of History, until an activation gives them.
#[derive(Default)]
struct ReplayResults {
    /// The results whose command Workflow code hasn't issued yet, by seq.
    unmatched_appends: HashMap<u32, StreamAppendResult>,
    unmatched_reads: HashMap<u32, HeldRead>,
    /// The results whose command came, by the index of the activation that gives them.
    ready: BTreeMap<(u64, CallKey), Ready>,
}

impl ReplayResults {
    fn insert_append(&mut self, entry: StreamAppendResult) -> Result<(), WFMachinesError> {
        let seq = entry.seq;
        if self.unmatched_appends.insert(seq, entry).is_some() {
            return Err(second("result", CallKey::Append(seq)));
        }
        Ok(())
    }

    fn insert_read(&mut self, read: HeldRead) -> Result<(), WFMachinesError> {
        let seq = read.entry.seq;
        if self.unmatched_reads.insert(seq, read).is_some() {
            return Err(second("result", CallKey::Read(seq)));
        }
        Ok(())
    }

    fn match_read(&mut self, seq: u32, read: &mut Read) -> Result<(), WFMachinesError> {
        let Some(held) = self.unmatched_reads.remove(&seq) else {
            return Ok(());
        };
        let (call, entry) = (CallKey::Read(seq), &held.entry);
        if read.stream.store.is_empty() {
            read.stream.store.clone_from(&entry.store);
        }
        check_stream(call, &read.stream, &entry.stream_id, &entry.store)?;
        let after_offset = &read.request.after_offset;
        if entry.after_offset != *after_offset {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream read {seq} gives the Records after {}, and History has them after {}",
                offset_text(after_offset),
                offset_text(&entry.after_offset)
            )));
        }
        if !matches!(read.state, ReadState::WaitingForHistory) {
            return Err(second("result", call));
        }
        let records = held.records?;
        read.state = ReadState::Replayed;
        let at = (entry.activation_index, call);
        self.ready.insert(at, Ready::Read(held.entry, records));
        Ok(())
    }

    fn has_due_result(&self, activation: u64) -> bool {
        (self.ready.first_key_value()).is_some_and(|((index, _), _)| *index <= activation)
    }

    fn take_due_result(&mut self, activation: u64) -> Option<((u64, CallKey), Ready)> {
        if self.has_due_result(activation) {
            self.ready.pop_first()
        } else {
            None
        }
    }

    fn validate_consumed(&self) -> Result<(), WFMachinesError> {
        let appends = self
            .unmatched_appends
            .keys()
            .map(|seq| CallKey::Append(*seq));
        let reads = self.unmatched_reads.keys().map(|seq| CallKey::Read(*seq));
        if let Some(call) = appends.chain(reads).min() {
            return Err(WFMachinesError::Nondeterminism(format!(
                "History has a result of Stream {call} that Workflow code never issued"
            )));
        }
        if let Some((_, call)) = self.ready.keys().next() {
            return Err(WFMachinesError::Nondeterminism(format!(
                "History has a result of Stream {call} that Workflow code never got"
            )));
        }
        Ok(())
    }
}

/// A result from History whose call Workflow code issued, with the Records of a read.
enum Ready {
    Append(u32),
    Read(StreamReadResult, Vec<StreamRecord>),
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
    reads: HashMap<u32, Read>,
    /// The live appends to each Stream, in command order. Only the first one of a queue runs.
    queues: HashMap<(String, String), VecDeque<CallKey>>,
    /// The seq of the last append command. `next_seq` refuses a seq that isn't above it.
    last_append: u32,
    last_read: u32,
    /// True once the task in hand passed its read limit, so its reads hold it no longer.
    read_limit_passed: bool,
    /// A read from the last delivered Record can skip the wait if the Store had another Record.
    more_after: HashMap<(String, String), Vec<u8>>,
    /// The live calls whose result waits for an activation.
    done: BTreeSet<CallKey>,
    replay: ReplayResults,
    /// The live results of the activation in hand, which its markers record.
    marker: StreamAppendMarkerData,
    read_marker: StreamReadMarkerData,
    /// True once the current Workflow Task has a Stream marker.
    marked: bool,
    /// The calls to start and to stop, until the run gives them to the manager.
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
            reads: HashMap::new(),
            queues: HashMap::new(),
            last_append: 0,
            last_read: 0,
            read_limit_passed: false,
            more_after: HashMap::new(),
            done: BTreeSet::new(),
            replay: ReplayResults::default(),
            marker: StreamAppendMarkerData::default(),
            read_marker: StreamReadMarkerData::default(),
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
        if !matches!(state, TaskState::Completing(_)) {
            self.read_limit_passed = false;
        }
        if state.is_open() {
            for read in self.reads.values_mut() {
                read.checked = false;
            }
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
            self.replay.ready.insert((index, call), Ready::Append(seq));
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

    pub(crate) fn read(
        &mut self,
        command: ReadStream,
        replaying: bool,
    ) -> Result<(), WFMachinesError> {
        if self.stopped {
            return Ok(());
        }
        let ReadStream {
            seq,
            stream,
            after_offset,
            wait,
            max_records,
            max_bytes,
        } = command;
        next_seq("read", seq, &mut self.last_read)?;
        let call = CallKey::Read(seq);
        let replaying = replaying || self.replay.unmatched_reads.contains_key(&seq);
        let mut stream = valid_stream(call, stream)?;
        if !replaying {
            stream.store = self.runtimes.store_of(&stream)?;
        }
        let wait = validate_offset(&after_offset, "The offset", AnyReason::InvalidArgument)
            .and_then(|()| check_page_size(max_records, max_bytes))
            .and_then(|()| wait.map_or(Ok(Duration::ZERO), wait_duration))
            .map_err(|error| {
                WFMachinesError::Fatal(format!("Stream {call} is invalid: {}", error.message))
            })?;
        let max_bytes = match max_bytes {
            0 => DEFAULT_PAGE_BYTES,
            max => max,
        };
        let request = ReadRecordsRequest {
            r#ref: Some(stream.clone()),
            after_offset,
            max_records: match max_records {
                0 => DEFAULT_PAGE_RECORDS,
                max => max,
            },
            max_bytes,
            wait: None,
        };
        let read = Read {
            stream,
            request,
            wait,
            sent_wait: wait,
            checked: false,
            state: if replaying {
                ReadState::WaitingForHistory
            } else {
                ReadState::Waiting
            },
        };
        self.reads.insert(seq, read);
        self.match_read(seq)?;
        self.run_read(seq);
        Ok(())
    }

    /// Handles the result of a running call, and starts the next call of its Stream. It ignores the
    /// result of a call that was stopped. A check of the task in hand that meets an outage fails
    /// the task, as an append that meets one does at the heartbeat. A check of an earlier task that
    /// met an outage, or a check with no Record of a read that waits, parks the read, which starts
    /// again when a task opens.
    pub(crate) fn resolve(
        &mut self,
        resolution: StreamResolution,
    ) -> Result<bool, WFMachinesError> {
        let StreamResolution {
            call_id,
            seq,
            outcome,
        } = resolution;
        let (call, queue) = match outcome {
            // A read is in no queue.
            Outcome::Read(mut result) => {
                let Some(read) = self.reads.get_mut(&seq) else {
                    return Ok(false);
                };
                let ReadState::Running(id, _, check) = read.state else {
                    return Ok(false);
                };
                if id != call_id {
                    return Ok(false);
                }
                let outage = result.failure().filter(|failure| is_outage(failure));
                if check && let Some(failure) = outage {
                    if read.checked && self.task.is_open() {
                        return Err(read_outage(&read.stream, failure));
                    }
                    read.state = ReadState::Waiting;
                    self.run_read(seq);
                    return Ok(true);
                }
                if result.is_empty_page() && read.sent_wait < read.wait {
                    result.set_wait_cut();
                }
                if check && result.is_empty_page() && !read.wait.is_zero() {
                    read.state = ReadState::Waiting;
                    self.run_read(seq);
                    return Ok(true);
                }
                read.state = ReadState::Done(result);
                self.done.insert(CallKey::Read(seq));
                return Ok(true);
            }
            Outcome::Append(result) => {
                let Some(append) = self.appends.get_mut(&seq) else {
                    return Ok(false);
                };
                if !append.resolve(call_id, result) {
                    return Ok(false);
                }
                (CallKey::Append(seq), key(append.stream()))
            }
        };
        self.done.insert(call);
        // Only the first append of a queue runs, so this one is the first.
        if let Some(calls) = self.queues.get_mut(&queue) {
            calls.pop_front();
            if calls.is_empty() {
                self.queues.remove(&queue);
            }
        }
        self.start_head(&queue);
        Ok(true)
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
        while let Some(((index, call), ready)) = self.replay.take_due_result(activation) {
            let job = match ready {
                Ready::Append(seq) => self.deliver_append(seq, index),
                Ready::Read(entry, records) => StreamJob {
                    seq: entry.seq,
                    place: Place::Recorded(None),
                    job: read_job(&entry, records).into(),
                },
            };
            self.leave(call);
            jobs.push(job);
        }
        if !self.task.is_open() {
            return jobs;
        }
        while let Some(&call) = self.done.first() {
            let Some(job) = self.record(call, activation) else {
                break;
            };
            self.done.remove(&call);
            self.leave(call);
            jobs.push(job);
        }
        jobs
    }

    /// Holds the entries of a marker from History, each for its call. `records` has the Records
    /// that the replay read for the read entries of a read marker, by the index of each entry.
    pub(crate) fn peeked(
        &mut self,
        data: PeekedMarker,
        mut records: MarkerReads,
    ) -> Result<(), WFMachinesError> {
        match data {
            PeekedMarker::Append(data) => {
                for append in data.appends {
                    let seq = append.seq;
                    if let Some(machine) = self.appends.get_mut(&seq) {
                        let index = machine.peek(append)?;
                        self.replay
                            .ready
                            .insert((index, CallKey::Append(seq)), Ready::Append(seq));
                    } else {
                        self.replay.insert_append(append)?;
                    }
                }
            }
            PeekedMarker::Read(data) => {
                for (index, entry) in data.reads.into_iter().enumerate() {
                    let seq = entry.seq;
                    let records = if needs_records(&entry) {
                        (records.get_mut(index).and_then(Option::take)).unwrap_or_else(|| {
                            Err(ReplayError::Unavailable(format!(
                                "Core read no Records of Stream read {seq} for its replay"
                            )))
                        })
                    } else {
                        Ok(vec![])
                    };
                    let held = HeldRead { entry, records };
                    self.replay.insert_read(held)?;
                    self.match_read(seq)?;
                }
            }
        }
        Ok(())
    }

    /// Takes a marker event of History. Fails if Workflow code doesn't have each result that the
    /// markers of the Workflow Task have, because Workflow code then changed.
    pub(crate) fn marker_recorded(&mut self, data: &PeekedMarker) -> Result<(), WFMachinesError> {
        self.replay.validate_consumed()?;
        let PeekedMarker::Append(data) = data else {
            return Ok(());
        };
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
        let PeekedMarker::Append(data) = data else {
            return Ok(());
        };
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
        if self.stopped {
            return Ok(());
        }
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
        let mut pending: Vec<_> = self
            .reads
            .iter()
            .filter(|(_, read)| matches!(read.state, ReadState::WaitingForHistory))
            .map(|(&seq, read)| (seq, read.stream.clone()))
            .collect();
        pending.sort_unstable_by_key(|(seq, _)| *seq);
        for (seq, mut stream) in pending {
            stream.store = self.runtimes.store_of(&stream)?;
            let read = self
                .reads
                .get_mut(&seq)
                .expect("The waiting read is present");
            read.request.r#ref = Some(stream.clone());
            read.stream = stream;
            read.state = ReadState::Waiting;
        }
        self.start_heads();
        Ok(())
    }

    /// Drops each call that has no result, because a command ended the Workflow or Core evicts the
    /// run. Core drops a running Local Activity in the same way. After an eviction, the run that
    /// replays sends those appends again. The results that Workflow code got before stay in their
    /// markers.
    pub(crate) fn stop(&mut self) {
        // A call that Core didn't send yet must not start.
        self.requests
            .retain(|request| matches!(request, Request::Stop(_)));
        let appends = mem::take(&mut self.appends)
            .into_values()
            .filter_map(|append| append.call_id());
        let reads = (self.reads.values()).filter_map(|read| match read.state {
            ReadState::Running(call_id, ..) => Some(call_id),
            _ => None,
        });
        let running = appends.chain(reads);
        self.requests.extend(running.map(Request::Stop));
        self.stopped = true;
        self.reads.clear();
        self.queues.clear();
        self.done.clear();
    }

    /// Returns true while Workflow code waits for the result of an append. The run then needs
    /// another Workflow Task.
    pub(crate) fn needs_next_task(&self) -> bool {
        !self.appends.is_empty() || (self.reads.values()).any(|read| self.knows_more(read))
    }

    fn knows_more(&self, read: &Read) -> bool {
        match &read.state {
            ReadState::Done(done) => !done.records.is_empty(),
            ReadState::Waiting | ReadState::Running(..) => {
                (self.more_after.get(&key(&read.stream)))
                    .is_some_and(|after| *after == read.request.after_offset)
            }
            ReadState::WaitingForHistory | ReadState::Replayed => false,
        }
    }

    pub(crate) fn check_open_reads(&mut self) -> Result<(), WFMachinesError> {
        if !self.task.is_open() {
            return Ok(());
        }
        self.check_read_outage()?;
        let mut stopped: Vec<u32> = (self.reads.iter())
            .filter(|(_, read)| matches!(read.state, ReadState::Running(_, _, false)))
            .filter(|(_, read)| !read.checked)
            .map(|(seq, _)| *seq)
            .collect();
        stopped.sort_unstable();
        for seq in stopped {
            let read = self.reads.get_mut(&seq).expect("The read was just listed");
            if let ReadState::Running(call_id, ..) = read.state {
                stop_call(&mut self.requests, call_id);
            }
            read.state = ReadState::Waiting;
            self.start_read(seq, true);
        }
        Ok(())
    }

    /// Fails the task if a live read waits to try again after a try that failed. A failure of the
    /// Store is no answer, so Workflow code never gets it as a page or as a failure.
    pub(crate) fn check_read_outage(&self) -> Result<(), WFMachinesError> {
        let mut reads: Vec<(&u32, &Read)> = self.reads.iter().collect();
        reads.sort_unstable_by_key(|(seq, _)| **seq);
        for (_, read) in reads {
            if let ReadState::Running(_, last_try, _) = &read.state
                && let Some(failure) = last_try.lock().as_ref()
            {
                return Err(read_outage(&read.stream, failure));
            }
        }
        Ok(())
    }

    /// Returns the number of live calls that hold the task open, as a Local Activity does.
    pub(crate) fn outstanding(&self, has_work_for_server: bool) -> usize {
        let appends = self.appends.values().filter(|a| a.holds_task()).count();
        let reads_hold = !has_work_for_server && !self.read_limit_passed;
        let reads = (self.reads.values())
            .filter(|read| match read.state {
                ReadState::Running(_, _, check) => check || reads_hold,
                _ => false,
            })
            .count();
        appends + reads
    }

    pub(crate) fn settings(&self) -> &StreamSettings {
        &self.runtimes.settings
    }

    pub(crate) fn read_runs(&self) -> bool {
        self.task.is_open()
            && (self.reads.values()).any(|read| matches!(read.state, ReadState::Running(..)))
    }

    /// Ends the task's reads that wait and have no answer, at its read limit. A read that waits to
    /// try again after a failed try fails the task. From the limit on only a check holds the task,
    /// and each later read of the task is a check.
    pub(crate) fn read_limit(&mut self) -> Result<(), WFMachinesError> {
        if !self.task.is_open() {
            return Ok(());
        }
        self.check_read_outage()?;
        self.read_limit_passed = true;
        let mut reads: Vec<u32> = self.reads.keys().copied().collect();
        reads.sort_unstable();
        for seq in reads {
            self.end_read(seq);
        }
        Ok(())
    }

    /// Returns the index of the first activation that has a result from History to give.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        self.replay.ready.keys().next().map(|(at, _)| *at)
    }

    /// Records in the marker of the activation that the live result of append `seq` goes right
    /// before the result of Local Activity `before`, if any.
    pub(in crate::worker::workflow) fn place_live(&mut self, seq: u32, before: Option<u32>) {
        if let Some(entry) = (self.marker.appends.iter_mut()).find(|entry| entry.seq == seq) {
            entry.before_local_activity = before;
        }
    }

    /// Returns the append marker of the live results that the last [`Self::take_jobs`] gave, if it
    /// gave any.
    pub(crate) fn take_marker(&mut self) -> Option<StreamAppendMarkerData> {
        (!self.marker.appends.is_empty()).then(|| mem::take(&mut self.marker))
    }

    pub(crate) fn take_read_marker(&mut self) -> Option<StreamReadMarkerData> {
        (!self.read_marker.reads.is_empty()).then(|| mem::take(&mut self.read_marker))
    }

    /// Returns the current Workflow Task as an origin, if Workflow code still waits for the
    /// result of an append that started in it.
    fn pending_origin(&self) -> Option<StreamAppendOrigin> {
        let task = self.task.task()?;
        (self.appends.values())
            .any(|append| append.origin() == Some(task))
            .then(|| task.into())
    }

    // An empty marker preserves the task boundary so replay keeps activation indexes intact.
    pub(crate) fn take_completion_marker(
        &mut self,
        forced: bool,
        has_command_event: bool,
        chunking_disabled: bool,
    ) -> Option<PeekedMarker> {
        if let Some(origin) = self.pending_origin() {
            self.marked = true;
            return Some(PeekedMarker::Append(StreamAppendMarkerData {
                pending_origin: Some(origin),
                appends: vec![],
            }));
        }
        if self.marked || !forced || has_command_event || chunking_disabled {
            return None;
        }
        let marker = if !self.appends.is_empty() {
            PeekedMarker::Append(StreamAppendMarkerData::default())
        } else if !self.reads.is_empty() {
            PeekedMarker::Read(StreamReadMarkerData::default())
        } else {
            return None;
        };
        self.marked = true;
        Some(marker)
    }

    pub(crate) fn limit_read_waits(&mut self, max_wait: Duration) {
        for request in &mut self.requests {
            let Request::Run(Call {
                seq,
                op: Op::Read(call),
                ..
            }) = request
            else {
                continue;
            };
            call.wait = call.wait.min(max_wait);
            if let Some(read) = self.reads.get_mut(seq) {
                read.sent_wait = call.wait;
            }
        }
    }

    pub(crate) fn take_requests(&mut self) -> Vec<Request> {
        mem::take(&mut self.requests)
    }

    /// Gives a replayed read the result that History has for it. An entry of another read is a
    /// nondeterminism error, and so is an entry whose Records the replay doesn't have.
    fn match_read(&mut self, seq: u32) -> Result<(), WFMachinesError> {
        let Some(read) = self.reads.get_mut(&seq) else {
            return Ok(());
        };
        self.replay.match_read(seq, read)
    }

    fn run_read(&mut self, seq: u32) {
        if !self.task.is_open() {
            return;
        }
        let Some(read) = self.reads.get(&seq) else {
            return;
        };
        if !matches!(read.state, ReadState::Waiting) || read.checked {
            return;
        }
        self.start_read(seq, self.read_limit_passed);
    }

    fn start_read(&mut self, seq: u32, check: bool) {
        let read = self.reads.get_mut(&seq).expect("The caller found the read");
        let call_id = Call::next_id();
        let last_try = LastTry::default();
        read.state = ReadState::Running(call_id, last_try.clone(), check);
        read.sent_wait = if check { Duration::ZERO } else { read.wait };
        read.checked |= check;
        let call = Call {
            call_id,
            seq,
            store: read.stream.store.clone(),
            op: Op::Read(ReadCall {
                request: read.request.clone(),
                wait: read.sent_wait,
                check,
                last_try,
            }),
        };
        self.requests.push(Request::Run(call));
    }

    /// Ends read `seq` if it waits for a Record and has no answer, with a page with no Record. A
    /// read that doesn't wait goes on, since only the Store can say that the Stream has no Record
    /// after its offset.
    fn end_read(&mut self, seq: u32) {
        let Some(read) = self.reads.get_mut(&seq) else {
            return;
        };
        let ReadState::Running(call_id, _, false) = read.state else {
            return;
        };
        if read.sent_wait.is_zero() {
            return;
        }
        stop_call(&mut self.requests, call_id);
        let after_offset = read.request.after_offset.clone();
        read.state = ReadState::Done(ReadDone::cut(&read.stream, seq, after_offset));
        self.done.insert(CallKey::Read(seq));
    }

    /// Records a live result in the marker of the activation at `activation`, and returns its
    /// job.
    fn record(&mut self, call: CallKey, activation: u64) -> Option<StreamJob> {
        let job = match call {
            CallKey::Append(seq) => return Some(self.deliver_append(seq, activation)),
            CallKey::Read(seq) => {
                let read = self.reads.get_mut(&seq)?;
                let ReadState::Done(done) = mem::replace(&mut read.state, ReadState::Replayed)
                else {
                    return None;
                };
                let entry = StreamReadResult {
                    activation_index: activation,
                    ..done.entry
                };
                let stream = key(&read.stream);
                match (done.after, done.records.last()) {
                    (After::More, Some(last)) => {
                        self.more_after.insert(stream, last.offset.clone());
                    }
                    (After::AsBefore, _) => {}
                    _ => {
                        self.more_after.remove(&stream);
                    }
                }
                let job = read_job(&entry, done.records).into();
                self.read_marker.reads.push(entry);
                StreamJob {
                    seq,
                    place: Place::Recorded(None),
                    job,
                }
            }
        };
        self.marked = true;
        Some(job)
    }

    /// Starts the head of each queue and each read that waits, when the task opens and when the
    /// run goes live. Any other change starts its own calls.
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
        let mut reads: Vec<u32> = self.reads.keys().copied().collect();
        reads.sort_unstable();
        for seq in reads {
            self.run_read(seq);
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

    /// Starts `call` if it waits with an attempt. A call that already runs, or that has no attempt
    /// yet, stays as it is.
    fn start(&mut self, call: CallKey) {
        if let CallKey::Append(seq) = call
            && let Some(call) = self
                .appends
                .get_mut(&seq)
                .and_then(|append| append.start(&self.producer))
        {
            self.requests.push(Request::Run(call));
        }
    }

    fn deliver_append(&mut self, seq: u32, index: u64) -> StreamJob {
        let append = self
            .appends
            .get_mut(&seq)
            .expect("A ready append has a machine");
        let recorded = append.recorded_before_local_activity();
        let (job, entry) = append.deliver(index);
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

    fn leave(&mut self, call: CallKey) {
        match call {
            CallKey::Append(seq) => {
                let append = self
                    .appends
                    .remove(&seq)
                    .expect("A notified append has a machine");
                self.notified_appends.insert(seq, append);
            }
            CallKey::Read(seq) => {
                self.reads.remove(&seq);
            }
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

fn check_page_size(max_records: i32, max_bytes: i64) -> Result<(), AnyError> {
    let maximums = [
        ("max_records", i64::from(max_records)),
        ("max_bytes", max_bytes),
    ];
    match maximums.into_iter().find(|(_, max)| *max < 0) {
        Some((field, max)) => Err(AnyError::invalid_argument(format!(
            "The `{field}` of the read is {max}, which is negative"
        ))),
        None => Ok(()),
    }
}

/// Returns the wait of a read, or a failure for a duration that is negative or that has its
/// nanoseconds out of range.
fn wait_duration(wait: prost_types::Duration) -> Result<Duration, AnyError> {
    let prost_types::Duration { seconds, nanos } = wait;
    match (u64::try_from(seconds), u32::try_from(nanos)) {
        (Ok(whole), Ok(part)) if part < 1_000_000_000 => Ok(Duration::new(whole, part)),
        _ => Err(AnyError::invalid_argument(format!(
            "The wait of the read has {seconds} seconds and {nanos} nanoseconds, which is \
             negative or has its nanoseconds out of range"
        ))),
    }
}

/// Stops the call `call_id`. A call that the Worker didn't start yet never starts.
fn stop_call(requests: &mut Vec<Request>, call_id: u64) {
    let queued = (requests.iter())
        .position(|request| matches!(request, Request::Run(call) if call.call_id == call_id));
    match queued {
        Some(at) => {
            requests.remove(at);
        }
        None => requests.push(Request::Stop(call_id)),
    }
}

fn is_outage(failure: &StreamFailure) -> bool {
    failure.reason == StreamErrorReason::StoreUnavailable.as_str_name()
}

fn read_outage(stream: &StreamRef, failure: &StreamFailure) -> WFMachinesError {
    let error = ReadError::store_unavailable(failure.message.clone());
    WFMachinesError::Stream(format!(
        "StreamStoreUnavailable: read of Stream \"{}\" on Store \"{}\": {error}",
        stream.id, stream.store
    ))
}

/// Checks that a call is for the Stream that History has, in the Store that History has.
fn check_stream(
    call: CallKey,
    sent: &StreamRef,
    id: &str,
    store: &str,
) -> Result<(), WFMachinesError> {
    if sent.id == id && sent.store == store {
        return Ok(());
    }
    Err(WFMachinesError::Nondeterminism(format!(
        "Stream {call} is for Stream `{}` in Store `{}`, and History has it for Stream `{id}` in \
         Store `{store}`",
        sent.id, sent.store
    )))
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
        external_data::{
            StreamAppendOffsets, StreamFailure, stream_append_result, stream_read_result,
        },
        workflow_activation::{
            ResolveStreamAppend, ResolveStreamRead, resolve_stream_append, resolve_stream_read,
        },
    };
    use temporalio_streams::{AnyError, StreamRuntime, record::StoreLimits};
    use tokio::{
        runtime::Handle,
        sync::mpsc,
        time::{Duration, timeout},
    };
    use workflow_activation_job::Variant;

    use crate::worker::workflow::machines::stream_append_state_machine::producer;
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
            let inner = super::WorkflowStreamState::new("n", "w", "r", runtimes);
            Self {
                inner,
                replaying: phase == Phase::Replaying,
            }
        }

        fn take_completion_marker(
            &mut self,
            forced: bool,
            commands: bool,
            unchunked: bool,
        ) -> Option<PeekedMarker> {
            if self.replaying {
                return None;
            }
            self.inner
                .take_completion_marker(forced, commands, unchunked)
        }

        fn read(&mut self, command: ReadStream) -> Result<(), WFMachinesError> {
            self.inner.read(command, self.replaying)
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

    fn read(seq: u32, id: &str, after_offset: &[u8]) -> ReadStream {
        ReadStream {
            seq,
            stream: Some(stream(id)),
            after_offset: after_offset.to_vec(),
            ..Default::default()
        }
    }

    /// Returns a read of the Stream `s` from its start, with no Store name.
    fn nameless_read(seq: u32) -> ReadStream {
        let mut command = read(seq, "s", &[]);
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

    /// Returns the calls that started since the last look, as `append 1 of s at 3` with the
    /// started event id of their attempt, or as `read 1 of s`.
    fn started(calls: &mut TestCalls) -> Vec<String> {
        let mut started: Vec<String> = (calls.take_requests().into_iter())
            .map(|request| {
                let (call, stream, producer) = match request {
                    Request::Run(Call {
                        seq,
                        op: Op::Append(r, _),
                        ..
                    }) => (CallKey::Append(seq), r.r#ref, r.producer),
                    Request::Run(Call {
                        seq,
                        op: Op::Read(r),
                        ..
                    }) => return format!("read {seq} of {}", r.request.r#ref.unwrap().id),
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

    /// Returns the seq and the Store of each call that started since the last look.
    fn stores_of(calls: &mut TestCalls) -> Vec<(u32, String)> {
        (calls.take_requests().into_iter())
            .map(|request| match request {
                Request::Run(call) => (call.seq, call.store),
                Request::Stop(_) => panic!("Nothing stops"),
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
        calls
            .resolve(StreamResolution {
                call_id,
                seq,
                outcome: Outcome::Append(result),
            })
            .unwrap();
    }

    /// Returns the results of the activation at `activation`, as `append 1`, `append 2: <text>` or
    /// `read 3 of 2`, with the number of its Records.
    fn jobs(calls: &mut TestCalls, activation: u64) -> Vec<String> {
        (calls.take_jobs(activation).into_iter())
            .map(|job| match job.job {
                Variant::ResolveStreamAppend(ResolveStreamAppend {
                    seq,
                    status: Some(resolve_stream_append::Status::Failed(failure)),
                }) => format!("append {seq}: {}", failure.message),
                Variant::ResolveStreamAppend(append) => format!("append {}", append.seq),
                Variant::ResolveStreamRead(ResolveStreamRead {
                    seq,
                    status: Some(resolve_stream_read::Status::Page(page)),
                }) => format!("read {seq} of {}", page.records.len()),
                Variant::ResolveStreamRead(read) => format!("read {}: failed", read.seq),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    /// Returns the key of a running call, and the id of its Stream.
    fn target(call: &Call) -> (CallKey, &str) {
        match &call.op {
            Op::Append(request, _) => (
                CallKey::Append(call.seq),
                &request.r#ref.as_ref().unwrap().id,
            ),
            Op::Read(read) => (
                CallKey::Read(call.seq),
                &read.request.r#ref.as_ref().unwrap().id,
            ),
        }
    }

    /// Moves the calls that the run starts into `in_flight`, and drops the ones that it stops.
    fn dispatch(calls: &mut TestCalls, in_flight: &mut Vec<Call>) {
        for request in calls.take_requests() {
            match request {
                Request::Run(call) => in_flight.push(call),
                Request::Stop(call_id) => in_flight.retain(|call| call.call_id != call_id),
            }
        }
    }

    /// Returns the Store's answer to an append `call`, which is `failure` if there is one.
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
        assert!(!replacement.resolve(answer(&old[0], None)).unwrap());
        assert!(replacement.resolve(answer(&new[0], None)).unwrap());
    }

    // A replay sends each append that ran past its Workflow Task with the request of the first
    // run, so the Store can answer it as a resend instead of writing it twice.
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
        let first = live.take_completion_marker(true, false, false).unwrap();
        next_task(&mut live, 7);
        live.append(append(2, "t")).unwrap();
        let second = live.take_completion_marker(true, false, false).unwrap();
        next_task(&mut live, 11);
        let heartbeat = live.take_completion_marker(true, false, false).unwrap();
        let original = requests(&mut live);
        assert_eq!(original.len(), 2);

        let mut replay = calls(Phase::Replaying, 15);
        replay.peeked(first.clone(), vec![]).unwrap();
        replay.append(append(1, "s")).unwrap();
        replay.marker_recorded(&first).unwrap();
        replay.peeked(second.clone(), vec![]).unwrap();
        replay.append(append(2, "t")).unwrap();
        replay.marker_recorded(&second).unwrap();
        replay.peeked(heartbeat.clone(), vec![]).unwrap();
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
        live.set_task(TaskState::Completing(task_attempt(3)));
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

    /// The calls of the entries of `marker`.
    fn calls_of(marker: &PeekedMarker) -> Vec<CallKey> {
        match marker {
            PeekedMarker::Append(data) => (data.appends.iter())
                .map(|append| CallKey::Append(append.seq))
                .collect(),
            PeekedMarker::Read(data) => (data.reads.iter())
                .map(|read| CallKey::Read(read.seq))
                .collect(),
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
        /// markers of the activation.
        fn activate(
            &mut self,
            commands: &[Command],
        ) -> Result<(Vec<Variant>, Vec<PeekedMarker>), WFMachinesError> {
            let jobs = (self.calls.take_jobs(self.activation).into_iter())
                .map(|job| job.job)
                .collect();
            let appends = self.calls.take_marker().map(PeekedMarker::Append);
            let reads = self.calls.take_read_marker().map(PeekedMarker::Read);
            self.activation += 1;
            for command in commands {
                match command {
                    Command::Append(append) => self.calls.append(append.clone())?,
                    Command::Terminal => {
                        self.calls.stop();
                        self.ended = true;
                    }
                }
            }
            if let Some(marker) = &appends {
                self.calls.command_record_marker(marker)?;
            }
            Ok((jobs, appends.into_iter().chain(reads).collect()))
        }

        /// Returns the calls that the run still tracks.
        fn tracked(&self) -> BTreeSet<CallKey> {
            let appends = self.calls.appends.keys().map(|seq| CallKey::Append(*seq));
            let reads = self.calls.reads.keys().map(|seq| CallKey::Read(*seq));
            appends.chain(reads).collect()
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
                run.calls.peeked(marker.clone(), vec![])?;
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
                let (jobs, markers) = run.activate(&task.commands_at(at))?;
                assert_eq!(markers, vec![], "seed {seed}: a replay records a result");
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
        dropped: usize,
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
                let seed = self.seed;
                (self.run.calls.resolve(resolution))
                    .unwrap_or_else(|e| panic!("seed {seed}: {e:?}"));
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
                    self.complete(false);
                    return Ok(());
                }
                if self.run.calls.has_jobs(self.run.activation) {
                    self.activate()?;
                    continue;
                }
                if self.run.calls.outstanding(false) == 0 {
                    self.complete(false);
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
                        self.run.calls.resolve(resolution).unwrap();
                        self.dispatch();
                    }
                    36..=38 => {
                        // The heartbeat completes the Workflow Task while calls run.
                        self.seen.heartbeats += 1;
                        self.run
                            .calls
                            .set_task(TaskState::Completing(self.task_attempt));
                        for _ in 0..self.rng.random_range(0..=2) {
                            if !self.in_flight.is_empty() {
                                let resolution = self.answer();
                                self.run.calls.resolve(resolution).unwrap();
                                self.dispatch();
                            }
                        }
                        self.complete(true);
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
            let (jobs, markers) =
                result.unwrap_or_else(|error| panic!("seed {}: {error:?}", self.seed));
            self.task.markers.extend(markers);
            for resolution in late {
                self.run.calls.resolve(resolution).unwrap();
            }
            for command in &commands {
                match command {
                    Command::Append(append) => {
                        self.unresolved.insert(CallKey::Append(append.seq));
                    }
                    Command::Terminal => {
                        self.seen.dropped += usize::from(!self.unresolved.is_empty());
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

        /// Completes the task in hand as Core does, with a new task if a heartbeat forces it or a
        /// call needs it. Checks that the run tracks exactly the calls whose result no marker has.
        fn complete(&mut self, heartbeat: bool) {
            let needs_next_task = self.run.calls.needs_next_task();
            let forced = heartbeat || needs_next_task;
            self.forced = forced;
            let open = self.run.calls.take_completion_marker(forced, false, false);
            self.task.markers.extend(open);
            self.run.calls.set_task(TaskState::NoTask);
            for marker in &self.task.markers {
                for call in calls_of(marker) {
                    self.unresolved.remove(&call);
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
                .flat_map(calls_of)
                .collect();
            for request in run.calls.take_requests() {
                let Request::Run(call) = &request else {
                    panic!("seed {seed}: {request:?}");
                };
                let (key, _) = target(call);
                assert!(!recorded.contains(&key), "seed {seed}: {key} ran again");
                if let Op::Append(append, _) = &call.op {
                    let origin = |task: &Task| {
                        task.markers.iter().find_map(|m| match m {
                            PeekedMarker::Append(m) => m.pending_origin,
                            _ => None,
                        })
                    };
                    let issued = |task: &&Task| task.issued(call.seq);
                    let original = self.history.iter().find(issued).and_then(origin);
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

                    assert_eq!(append.producer, Some(expected), "seed {seed}");
                }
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
            dropped,
            invalid,
            bad_seqs,
        } = seen;
        let counts = [heartbeats, failed_tasks, dropped, invalid, bad_seqs];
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
                        calls.stop();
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
                    calls.resolve(answer(&call, failure)).unwrap();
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
            .flat_map(|(index, (at, marker))| {
                calls_of(marker)
                    .into_iter()
                    .map(move |call| (index, at, call))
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
        match (&mut history[task].markers[at_marker], call) {
            (PeekedMarker::Append(data), CallKey::Append(seq)) => {
                let appends = &mut data.appends;
                let at = appends.iter().position(|append| append.seq == seq)?;
                match change {
                    Change::Twice => appends.push(appends[at].clone()),
                    Change::Seq => appends[at].seq = 999,
                    Change::Activation => appends[at].activation_index += 1,
                    Change::Stream | Change::Store | Change::Missing => {
                        unreachable!("Handled above")
                    }
                }
            }
            _ => unreachable!("A marker has the calls of its kind"),
        }
        Some(change)
    }

    fn is_command_of(command: &Command, call: CallKey) -> bool {
        match (command, call) {
            (Command::Append(append), CallKey::Append(seq)) => append.seq == seq,
            _ => false,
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
        replay.peeked(marker(1, 1, "s"), vec![]).unwrap();
        replay.stop();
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
    fn a_read_gets_its_store_when_it_goes_live_and_from_history_in_a_replay() {
        // The request of a live read has the Store that the lookup gives, also in its ref.
        for phase in [Phase::Live, Phase::Replaying] {
            let mut calls = calls(phase, 3);
            calls.read(nameless_read(1)).unwrap();
            calls.start_unrecorded_operations().unwrap();
            let requests = calls.take_requests();
            let [
                Request::Run(Call {
                    store,
                    op: Op::Read(read),
                    ..
                }),
            ] = requests.as_slice()
            else {
                panic!("Expected one read, got {requests:?}");
            };
            assert_eq!(store, "mem");
            assert_eq!(read.request.r#ref.as_ref().unwrap().store, "mem");
        }
        let mut live = calls_with(&[], Phase::Live);
        assert!(matches!(
            live.read(nameless_read(1)),
            Err(WFMachinesError::Stream(_))
        ));
        assert!(live.reads.is_empty());

        // A replayed read takes the Store that History recorded, and needs no runtime for it.
        let recorded = |store: &str| {
            PeekedMarker::Read(StreamReadMarkerData {
                reads: vec![StreamReadResult {
                    seq: 1,
                    stream_id: "s".to_string(),
                    store: store.to_string(),
                    result: Some(stream_read_result::Result::Failure(refused("down"))),
                    ..Default::default()
                }],
            })
        };
        for stores in [&[][..], &["other"][..], &["", "mem"][..]] {
            let mut replay = calls_with(stores, Phase::Replaying);
            replay.read(nameless_read(1)).unwrap();
            replay.peeked(recorded("mem"), vec![]).unwrap();
            assert_eq!(jobs(&mut replay, 0), ["read 1: failed"]);
            assert!(replay.take_requests().is_empty());
        }
        // A read with a Store name must have the Store that History recorded.
        let mut named = calls(Phase::Replaying, 9);
        let mut command = read(1, "s", &[]);
        command.stream.as_mut().unwrap().store = "other".into();
        named.read(command).unwrap();
        assert!(matches!(
            named.peeked(recorded("mem"), vec![]),
            Err(WFMachinesError::Nondeterminism(_))
        ));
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
                replay.peeked(marker(0, 1, "s"), vec![]).unwrap();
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
