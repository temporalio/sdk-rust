//! The Stream calls of one run.
//!
//! [`WorkflowStreamState`] holds the state machine of each append and the state of each read, and
//! decides which call starts next, which activation delivers each result, and what each
//! activation's markers record. It does no I/O. The Worker's
//! [`StreamManager`](super::StreamManager) runs the Store calls that it requests.
//!
//! # Order
//!
//! Appends to one Stream go to the Store one at a time, in command order. Each Stream has a queue,
//! keyed by Store name and Stream id, and only the head of a queue runs. Appends to different
//! Streams run concurrently. Reads are in no queue.
//!
//! # Activation index
//!
//! Replay must deliver each result in the same activation as the original run, or a Workflow that
//! races two appends could take a different branch. So each marker entry records the index of its
//! activation. The `activation_order` module defines how the index is counted, and how Stream and
//! Local Activity results within one activation are ordered. Reads and appends count their `seq`s
//! separately, so [`CallKey`] keys a call by both.
//!
//! # Replay
//!
//! Before the first activation of a Workflow Task, the run looks ahead in History for the task's
//! markers and passes them to [`WorkflowStreamState::peeked`]. A result whose command Workflow code
//! hasn't issued yet waits for that command. Once replay is over, every append whose result isn't
//! in History goes live, in `seq` order, and so does every read.
//!
//! The live calls of a cached run can't take a result recorded by another attempt or Worker.
//! They wait for their own Store calls, and only replaying calls take results from History. So
//! when another attempt or Worker completes a Workflow Task of the run and records a Stream marker,
//! the run is evicted and its replacement replays from History.
//!
//! # Reads
//!
//! A read asks the Store for one page: the Records after `after_offset`, up to `max_records` of
//! them and `max_bytes` of their size. A page can hold one Record over `max_bytes`, so that a large
//! Record still reaches Workflow code. To read on, Workflow code sends the next read from the
//! offset of the last Record it received. Offsets are bytes the Store picks, and can have gaps.
//!
//! A read can wait for a Record, so Workflow code sees a new Record soon after a writer appends it,
//! without a timer or a new Workflow Task for each look. Such a read can wait a long time, so it
//! must neither hold its Workflow Task open for the whole wait nor make new Workflow Tasks while
//! its Stream has nothing new:
//!
//! * Read time: The reads of a Workflow Task hold it open only for its read time
//!   (`StreamRuntimes::with_read_time`), which ends before the task's heartbeat, so a read alone
//!   never holds a task until its heartbeat.
//! * Cut read: When the read time ends, a read that is waiting for a Record and has no answer yet
//!   gets a page with no Records and `wait_cut` set, so Workflow code has an answer in this task
//!   and can carry on. It reads again from the same offset if it still wants a Record. The Store
//!   call of the read stops. If lang is working on an activation when the read time ends, the cut
//!   waits behind the results that arrived before it, so an answer from that Store call that came
//!   first still wins. A read with no wait isn't cut, because only the Store can say that the
//!   Stream has no Record after the offset. It carries on, but no longer holds the task open.
//! * Check: One Store call with no wait and a short deadline. A read with no answer gets a check
//!   when its Workflow Task is about to complete, so the completion stops no read the Store has
//!   Records for. Every read that starts after the read time is a check too. A check always holds
//!   the task open, because it's short.
//! * Parked read: A read with a wait whose check finds no Record stops until the next Workflow
//!   Task opens, and asks for none, so a Stream with no new Records costs no Workflow Tasks.
//! * More Records: A completion asks for a new Workflow Task right away if a read is known to have
//!   a result for it: a result is waiting, the read starts at the end of a page the Store had more
//!   Records after, or the result budget held the read back.
//! * Heartbeat: Once a task's heartbeat fires, no read starts or delivers a live result until the
//!   next task, so a read result doesn't hold up the completion. A completion with a live read
//!   then asks for the next task, which finishes the read. So after a heartbeat that goes
//!   unreported, any live read, even a parked one, costs one extra Workflow Task, which is the
//!   price of never leaving a read stranded.
//! * Budgets: One Workflow Task delivers at most `MAX_TASK_RECORD_BYTES` of Records, and a page
//!   that doesn't fit waits for the next task. Replay reads History's Records in parts of this
//!   size, so a part has room for a whole task's Records (see `replay`). One Workflow Task also
//!   delivers at most `MAX_TASK_READ_RESULTS` read results, and a new read past that waits for the
//!   next task. Without that, Workflow code reading an empty Stream in a loop with no wait would
//!   get result after result in one task. A read marker holds at most `MAX_READ_MARKER_BYTES`, and
//!   results past that wait for the next task too.
//! * Outage: A read that is waiting to retry after a failed try fails its Workflow Task when the
//!   read time ends, at the completion and at the heartbeat. A Store outage isn't an answer, so
//!   Workflow code never receives it as a result.
//!
//! A live result's position among its activation's results is the order it arrived in, as for an
//! append. A read result that waits past the end of its Workflow Task, such as a page over the
//! budget, is renumbered when the next task opens, ahead of anything that arrives in that task.

use super::{
    DEFAULT_PAGE_BYTES, DEFAULT_PAGE_RECORDS, MAX_READ_MARKER_BYTES, MarkerReads, READ_WAIT_SHARE,
    StreamRuntimes, TaskState, WorkflowTask,
    manager::{Call, LastTry, Op, Outcome, ReadCall, StreamResolution},
    marker::PeekedMarker,
    read::{After, ReadDone, read_job},
    replay::{ReplayError, offset_text, unread_page},
};
use crate::worker::workflow::{
    WFMachinesError, activation_order::LocalResultSlot,
    machines::stream_append_state_machine::StreamAppendMachine,
};
use futures_util::future::AbortHandle;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fmt, mem,
    time::Duration,
};
use temporalio_common::protos::{
    coresdk::{
        external_data::{
            StreamAppendMarkerData, StreamAppendResult, StreamFailure, StreamReadMarkerData,
            StreamReadResult,
        },
        workflow_activation::workflow_activation_job,
        workflow_commands::{AppendToStream, ReadStream},
        workflow_completion,
    },
    temporal::api::failure::v1::failure::FailureInfo,
};
use temporalio_streams::{
    AnyReason, ReadError,
    ids::{validate_offset, validate_stream_id},
    proto::{
        ReadRecordsRequest, StreamErrorReason, StreamRecord, WorkflowProducer, sdk::StreamRef,
    },
};

impl From<ReplayError> for WFMachinesError {
    fn from(error: ReplayError) -> Self {
        match error {
            ReplayError::Gone(message) => WFMachinesError::StreamReplay(message),
            ReplayError::Unavailable(message) | ReplayError::NoRuntime(message) => {
                WFMachinesError::Stream(message)
            }
        }
    }
}

/// The failure type of a [`WFMachinesError::StreamReplay`], which a Worker can be configured to
/// fail the Workflow for. History keeps the type, so it must never change.
const STREAM_REPLAY_ERROR_TYPE: &str = "StreamReplayError";

pub(crate) fn set_replay_failure_type(failure: &mut workflow_completion::Failure) {
    if let Some(FailureInfo::ApplicationFailureInfo(info)) = failure
        .failure
        .as_mut()
        .and_then(|failure| failure.failure_info.as_mut())
    {
        info.r#type = STREAM_REPLAY_ERROR_TYPE.to_string();
    }
}

pub(crate) fn is_stream_replay_failure(failure: &workflow_completion::Failure) -> bool {
    let info = failure
        .failure
        .as_ref()
        .and_then(|failure| failure.failure_info.as_ref());
    matches!(info, Some(FailureInfo::ApplicationFailureInfo(info))
        if info.r#type == STREAM_REPLAY_ERROR_TYPE)
}

/// A read and an append can have the same `seq`, so a call is keyed by both its kind and `seq`.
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

/// A Stream result for an activation, with its position among the Stream results and Local
/// Activity resolutions of that activation.
pub(in crate::worker::workflow) struct StreamJob {
    pub(in crate::worker::workflow) sub_index: u32,
    pub(in crate::worker::workflow) job: workflow_activation_job::Variant,
}

/// One `ReadStream` command and the state of its read.
struct Read {
    stream: StreamRef,
    /// Sent by each Store call of the read.
    request: ReadRecordsRequest,
    /// How long the command asks the read to wait for a Record.
    wait: Duration,
    /// How long the running Store call waits, which the read time can make shorter than `wait`.
    sent_wait: Duration,
    /// Set once the read had a check in the current Workflow Task. A read whose check found no
    /// Record doesn't start again in the same task.
    checked: bool,
    state: ReadState,
}

/// A live read goes from `Waiting` to `Running` to `Done`, through `Cut` when the read time stops
/// its Store call. It goes back to `Waiting` when a completion stops it, when its check finds no
/// Record, and when the Workflow Task whose read time cut it is over.
enum ReadState {
    /// Not yet known whether History has a result for the read.
    WaitingForHistory,
    /// A live read with no Store call, which starts when a Workflow Task opens.
    Waiting,
    Running(RunningCall),
    /// The read time stopped the Store call with this id, and the read is waiting for its cut (see
    /// [`WorkflowStreamState::cut_reads`]). An answer from that call that arrived before the read
    /// time ended still counts.
    Cut(u64),
    /// The Store answered, and the result is waiting for an activation.
    Done(ReadDone),
    /// History has the result, which is waiting for the activation its marker records.
    Replayed,
}

/// The running Store call of a live read.
struct RunningCall {
    id: u64,
    /// The failure of the call's last try while it's waiting to retry.
    last_try: LastTry,
    /// Set for a check.
    check: bool,
    /// Stops the call. A read stops its call alone when the read time ends, when it gets a check,
    /// and when a completion parks it. A stopped run cancels all its calls instead.
    stop: AbortHandle,
}

/// A read entry from History, with the Records that replay read again for its page.
struct HeldRead {
    entry: StreamReadResult,
    records: Result<Vec<StreamRecord>, ReplayError>,
}

/// A result from History whose command Workflow code has issued.
enum Ready {
    /// The append's machine holds the result.
    Append(u32),
    Read(StreamReadResult, Vec<StreamRecord>),
}

/// Results from the Stream markers in History that replay hasn't delivered yet.
#[derive(Default)]
struct ReplayResults {
    /// Maps `seq` to the recorded result of an append that Workflow code hasn't issued yet.
    unmatched_appends: HashMap<u32, StreamAppendResult>,
    /// Maps `seq` to the recorded result of a read that Workflow code hasn't issued yet.
    unmatched_reads: HashMap<u32, HeldRead>,
    /// Maps (index of the activation that delivers the result, call) to a result whose command
    /// Workflow code has issued, so the earliest activation comes first.
    ready: BTreeMap<(u64, CallKey), Ready>,
}

impl ReplayResults {
    fn has_due_result(&self, activation: u64) -> bool {
        self.ready
            .first_key_value()
            .is_some_and(|((index, _), _)| *index <= activation)
    }

    /// Gives a replayed read the result History has for it. Fails as nondeterministic if History
    /// has another Stream, Store or offset for the read, and with the replay's error if it couldn't
    /// read the entry's Records.
    fn match_read(&mut self, seq: u32, read: &mut Read) -> Result<(), WFMachinesError> {
        let Some(held) = self.unmatched_reads.remove(&seq) else {
            return Ok(());
        };
        let entry = &held.entry;
        if read.stream.id != entry.stream_id || read.stream.store != entry.store {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream read {seq} is for Stream `{}` in Store `{}`, and History has it for \
                 Stream `{}` in Store `{}`",
                read.stream.id, read.stream.store, entry.stream_id, entry.store
            )));
        }
        let after_offset = &read.request.after_offset;
        if entry.after_offset != *after_offset {
            return Err(WFMachinesError::Nondeterminism(format!(
                "Stream read {seq} reads the Records after {}, and History has them after {}",
                offset_text(after_offset),
                offset_text(&entry.after_offset)
            )));
        }
        // Changed Workflow code can't cause this. Only a cached run that another attempt or
        // Worker overtook has a live call for the read, so fail the Workflow Task and let the run
        // replay.
        if !matches!(read.state, ReadState::WaitingForHistory) {
            return Err(WFMachinesError::Fatal(format!(
                "History has a result of Stream read {seq}, which isn't waiting for one"
            )));
        }
        let records = held.records?;
        read.state = ReadState::Replayed;
        let at = (held.entry.activation_index, CallKey::Read(seq));
        self.ready.insert(at, Ready::Read(held.entry, records));
        Ok(())
    }
}

/// The Stream calls of one run. See the module docs.
pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// The run's Producer ids. Each append fills in the Workflow Task it started in.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    /// Set by [`Self::stop`]. After that, no call starts and no result is delivered, and the run
    /// cancels its Store calls.
    stopped: bool,
    task: TaskState,
    /// The Workflow Task whose activations the run is processing, read from History. It's the
    /// origin of an append that Workflow code issues during replay.
    history_task: Option<WorkflowTask>,
    /// Maps `seq` to its append, until Workflow code receives its result.
    appends: BTreeMap<u32, StreamAppendMachine>,
    /// Maps `seq` to its read, until Workflow code receives the result.
    reads: HashMap<u32, Read>,
    /// Maps (Store name, Stream id) to the live appends to that Stream, in command order. Only the
    /// head of a queue runs.
    queues: HashMap<(String, String), VecDeque<CallKey>>,
    /// The `seq` of the last append command. A new append's `seq` must be greater.
    last_append: u32,
    /// The `seq` of the last read command. A new read's `seq` must be greater.
    last_read: u32,
    /// Set once the read time of the current Workflow Task is over. From then on, a read holds the
    /// task open only while it's a check.
    read_limit_passed: bool,
    /// The Record bytes delivered to Workflow code in the current Workflow Task.
    task_record_bytes: usize,
    /// The read results delivered to Workflow code in the current Workflow Task.
    task_read_results: usize,
    /// Set if the current Workflow Task completes with a command for the server. A page with
    /// Records from a check then waits for the next task, so the command goes out right away.
    hold_checks: bool,
    /// The reads whose page is waiting for the next Workflow Task.
    held_pages: BTreeSet<u32>,
    /// Maps (Store name, Stream id) to the offset of the last Record delivered from that Stream,
    /// if the Store had more Records after it. A read from that offset is sure to have a result.
    more_after: HashMap<(String, String), Vec<u8>>,
    /// Maps each live call whose result is waiting for an activation to the result's position
    /// among the Local Activity resolutions and Stream results of that activation.
    done: BTreeMap<CallKey, u32>,
    replay: ReplayResults,
    /// Append results of the current activation, for its marker.
    marker: StreamAppendMarkerData,
    /// Read results of the current activation, for its marker.
    read_marker: StreamReadMarkerData,
    /// True once the current Workflow Task has a Stream marker.
    marked: bool,
    /// Calls to start, until the run hands them to the manager.
    calls: Vec<Call>,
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
            history_task: None,
            appends: BTreeMap::new(),
            reads: HashMap::new(),
            queues: HashMap::new(),
            last_append: 0,
            last_read: 0,
            read_limit_passed: false,
            task_record_bytes: 0,
            task_read_results: 0,
            hold_checks: false,
            held_pages: BTreeSet::new(),
            more_after: HashMap::new(),
            done: BTreeMap::new(),
            replay: ReplayResults::default(),
            marker: StreamAppendMarkerData::default(),
            read_marker: StreamReadMarkerData::default(),
            marked: false,
            calls: vec![],
        }
    }

    pub(crate) fn set_task(&mut self, state: TaskState) {
        if state == TaskState::NoTask {
            self.marked = false;
            self.task_record_bytes = 0;
            self.task_read_results = 0;
        }
        if !matches!(state, TaskState::Completing(_)) {
            self.read_limit_passed = false;
            self.hold_checks = false;
            // The read time that cut these reads is over, so they start again.
            for read in self.reads.values_mut() {
                if matches!(read.state, ReadState::Cut(_)) {
                    read.state = ReadState::Waiting;
                }
            }
        }
        if state.is_open() {
            self.held_pages.clear();
            for read in self.reads.values_mut() {
                read.checked = false;
            }
            // Results still waiting arrived before anything in the new task, so they go first,
            // keeping their order.
            let mut waiting: Vec<(u32, CallKey)> = self
                .done
                .iter()
                .map(|(&call, &position)| (position, call))
                .collect();
            waiting.sort_unstable();
            for (position, (_, call)) in (0..).zip(waiting) {
                self.done.insert(call, position);
            }
        }
        self.task = state;
        self.start_heads();
    }

    /// Moves an open task to [`TaskState::Completing`]. A heartbeat can fire after the task's
    /// completion went out, and then there's no task to close.
    pub(crate) fn complete_task(&mut self) {
        if let TaskState::Open(task) = self.task {
            self.set_task(TaskState::Completing(task));
        }
    }

    /// Sets the Workflow Task whose activations come next, from its started event in History.
    pub(crate) fn history_task_started(&mut self, task: WorkflowTask) {
        self.history_task = Some(task);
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
        next_seq("append", seq, &mut self.last_append)?;
        let call = CallKey::Append(seq);
        let stream = valid_stream(call, stream)?;
        let recorded = self.replay.unmatched_appends.remove(&seq);
        let append = if recorded.is_some() || held {
            let origin = self.history_task.ok_or_else(|| {
                WFMachinesError::Fatal(format!("Stream {call} came before any Workflow Task"))
            })?;
            let mut append = StreamAppendMachine::replaying(seq, stream, bodies, origin);
            // Lookahead found the result before Workflow code issued the command.
            if let Some(entry) = recorded {
                let index = append.peek(entry)?;
                self.replay.ready.insert((index, call), Ready::Append(seq));
            }
            append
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

    /// Handles a new `ReadStream` command. A `held` read can't start a Store call, as for
    /// [`Self::append`].
    pub(crate) fn read(&mut self, command: ReadStream, held: bool) -> Result<(), WFMachinesError> {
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
        let held = held || self.replay.unmatched_reads.contains_key(&seq);
        let stream = valid_stream(call, stream)?;
        if !held {
            self.runtimes.check_store(&stream)?;
        }
        let invalid = |message: String| {
            WFMachinesError::Fatal(format!("Stream {call} is invalid: {message}"))
        };
        validate_offset(&after_offset, "The offset", AnyReason::InvalidArgument)
            .map_err(|error| invalid(error.message))?;
        let maximums = [
            ("max_records", i64::from(max_records)),
            ("max_bytes", max_bytes),
        ];
        if let Some((field, max)) = maximums.into_iter().find(|(_, max)| *max < 0) {
            return Err(invalid(format!(
                "The `{field}` of the read is {max}, which is negative"
            )));
        }
        let wait = match wait {
            None => Duration::ZERO,
            Some(prost_types::Duration { seconds, nanos }) => {
                match (u64::try_from(seconds), u32::try_from(nanos)) {
                    (Ok(whole), Ok(part)) if part < 1_000_000_000 => Duration::new(whole, part),
                    _ => {
                        return Err(invalid(format!(
                            "The wait of the read has {seconds} seconds and {nanos} nanoseconds, \
                             which is negative or has its nanoseconds out of range"
                        )));
                    }
                }
            }
        };
        // A page must fit a task that has delivered no Records yet.
        let room = self.runtimes.read_bounds.max_task_record_bytes;
        let max_bytes = match max_bytes {
            0 => DEFAULT_PAGE_BYTES,
            max => max,
        };
        let request = ReadRecordsRequest {
            stream_id: stream.id.clone(),
            after_offset,
            max_records: match max_records {
                0 => DEFAULT_PAGE_RECORDS,
                max => max,
            },
            max_bytes: max_bytes.min(i64::try_from(room).unwrap_or(i64::MAX)),
            wait: None,
        };
        let mut read = Read {
            stream,
            request,
            wait,
            sent_wait: wait,
            checked: false,
            state: if held {
                ReadState::WaitingForHistory
            } else {
                ReadState::Waiting
            },
        };
        self.replay.match_read(seq, &mut read)?;
        self.reads.insert(seq, read);
        self.run_read(seq);
        Ok(())
    }

    /// Applies a Store call's result, at position `sub_index` among its activation's results. For
    /// an append, starts the next append to the same Stream. Returns false if no call is waiting
    /// for the result.
    ///
    /// A check has three special results. A check of the current Workflow Task that hits an
    /// outage fails the task. A check of an earlier task that hits an outage starts again when a
    /// task opens, and so does a check that finds no Record for a read with a wait.
    pub(crate) fn resolve(
        &mut self,
        resolution: StreamResolution,
        sub_index: u32,
    ) -> Result<bool, WFMachinesError> {
        let StreamResolution {
            call_id,
            seq,
            outcome,
        } = resolution;
        let mut result = match outcome {
            Outcome::Append(result) => {
                let Some(append) = self.appends.get_mut(&seq) else {
                    return Ok(false);
                };
                if !append.resolve(call_id, result) {
                    return Ok(false);
                }
                let queue = key(append.stream());
                self.done.insert(CallKey::Append(seq), sub_index);
                // Only the head of a queue runs, so this append is the head.
                if let Some(calls) = self.queues.get_mut(&queue) {
                    calls.pop_front();
                    if calls.is_empty() {
                        self.queues.remove(&queue);
                    }
                }
                self.start_head(&queue);
                return Ok(true);
            }
            Outcome::Read(result) => result,
        };
        let Some(read) = self.reads.get_mut(&seq) else {
            return Ok(false);
        };
        let (id, check) = match read.state {
            ReadState::Running(ref call) => (call.id, call.check),
            // Local inputs are applied in arrival order, so this answer arrived before the read
            // time stopped the call, and it wins over the cut.
            ReadState::Cut(id) => (id, false),
            _ => return Ok(false),
        };
        if id != call_id {
            return Ok(false);
        }
        let outage = result
            .failure()
            .filter(|failure| failure.reason == StreamErrorReason::StoreUnavailable.as_str_name());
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
        if check && self.hold_checks && !result.records.is_empty() {
            self.held_pages.insert(seq);
        }
        read.state = ReadState::Done(result);
        self.done.insert(CallKey::Read(seq), sub_index);
        Ok(true)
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
                || (self.task.task().is_some() && !self.deliverable().is_empty()))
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
            && let Some(((index, _), ready)) = self.replay.ready.pop_first()
        {
            jobs.push(match ready {
                Ready::Append(seq) => self.deliver_append(seq, index, 0),
                Ready::Read(entry, records) => {
                    self.reads.remove(&entry.seq);
                    let job = StreamJob {
                        sub_index: entry.activation_sub_index,
                        job: read_job(&entry, records).into(),
                    };
                    // Replay sends the recorded entry unchanged, so the marker command equals the
                    // marker in History.
                    self.read_marker.reads.push(entry);
                    self.marked = true;
                    job
                }
            });
        }
        if self.task.task().is_some() {
            // `deliverable` keeps each read marker under its size limit, but Core doesn't limit the
            // size of the append marker. Each append result has a bounded size, and one activation
            // delivers only a few results per Stream. A marker over the namespace's payload size
            // limit fails the Workflow Task when Core sends the completion.
            for (call, sub_index) in self.deliverable() {
                self.done.remove(&call);
                jobs.push(match call {
                    CallKey::Append(seq) => self.deliver_append(seq, activation, sub_index),
                    CallKey::Read(seq) => self.deliver_read(seq, activation, sub_index),
                });
            }
        }
        jobs
    }

    /// Takes a marker found during History lookahead. Each result goes to its call, or waits for
    /// the command if Workflow code hasn't issued it yet. `records` holds the Records replay read
    /// for each entry of a read marker, by the entry's index.
    pub(crate) fn peeked(
        &mut self,
        marker: PeekedMarker,
        mut records: MarkerReads,
    ) -> Result<(), WFMachinesError> {
        match marker {
            PeekedMarker::Append(data) => {
                for append in data.appends {
                    let seq = append.seq;
                    if let Some(machine) = self.appends.get_mut(&seq) {
                        let index = machine.peek(append)?;
                        let at = (index, CallKey::Append(seq));
                        self.replay.ready.insert(at, Ready::Append(seq));
                    } else if self.replay.unmatched_appends.insert(seq, append).is_some() {
                        return Err(WFMachinesError::Fatal(format!(
                            "History has two results of Stream append {seq}"
                        )));
                    }
                }
            }
            PeekedMarker::Read(data) => {
                for (index, entry) in data.reads.into_iter().enumerate() {
                    let seq = entry.seq;
                    let records = if unread_page(&entry).is_some() {
                        records
                            .get_mut(index)
                            .and_then(Option::take)
                            .unwrap_or_else(|| {
                                Err(ReplayError::Unavailable(format!(
                                    "Replay read no Records of Stream read {seq}"
                                )))
                            })
                    } else {
                        Ok(vec![])
                    };
                    let held = HeldRead { entry, records };
                    if self.replay.unmatched_reads.insert(seq, held).is_some() {
                        return Err(WFMachinesError::Fatal(format!(
                            "History has two results of Stream read {seq}"
                        )));
                    }
                    if let Some(read) = self.reads.get_mut(&seq) {
                        self.replay.match_read(seq, read)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Once replay is over, makes every append whose result isn't in History live, and every read.
    /// An append that started in an earlier Workflow Task keeps that task as its origin.
    pub(crate) fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
        if self.stopped {
            return Ok(());
        }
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
        let mut waiting: Vec<_> = self
            .reads
            .iter_mut()
            .filter(|(_, read)| matches!(read.state, ReadState::WaitingForHistory))
            .collect();
        // The first read without a runtime fails the task, so it's the same one each time.
        waiting.sort_unstable_by_key(|(seq, _)| **seq);
        for (_, read) in waiting {
            self.runtimes.check_store(&read.stream)?;
            read.state = ReadState::Waiting;
        }
        self.start_heads();
        Ok(())
    }

    /// Drops every read and every append whose result Workflow code hasn't received. The run then
    /// cancels its Store calls.
    pub(crate) fn stop(&mut self) {
        self.calls.clear();
        self.appends.clear();
        self.stopped = true;
        self.reads.clear();
        self.queues.clear();
        self.done.clear();
    }

    /// Whether the run needs another Workflow Task right away: Workflow code is still waiting for
    /// an append result, or a read needs one (see [`Self::reads_need_next_task`]).
    pub(crate) fn needs_next_task(&self) -> bool {
        !self.appends.is_empty() || self.reads_need_next_task()
    }

    /// Whether a read needs another Workflow Task right away. That's when a read is known to have a
    /// result for it (see [`Self::knows_more`]), and when the task is completing with a live read:
    /// after a heartbeat no read starts or delivers its result, and none gets its check, so only
    /// the next task can finish it.
    pub(crate) fn reads_need_next_task(&self) -> bool {
        let completing = matches!(self.task, TaskState::Completing(_));
        self.reads.values().any(|read| {
            self.knows_more(read)
                || (completing
                    && !matches!(
                        read.state,
                        ReadState::WaitingForHistory | ReadState::Replayed
                    ))
        })
    }

    /// Whether `read` is known to have a result for the next Workflow Task: its result is waiting,
    /// it starts at the end of a page the Store had more Records after, or the result budget is
    /// holding it back.
    fn knows_more(&self, read: &Read) -> bool {
        match &read.state {
            ReadState::Done(_) => true,
            ReadState::Waiting if self.budget_holds(read) => true,
            ReadState::Waiting | ReadState::Running(..) | ReadState::Cut(_) => self
                .more_after
                .get(&key(&read.stream))
                .is_some_and(|after| *after == read.request.after_offset),
            ReadState::WaitingForHistory | ReadState::Replayed => false,
        }
    }

    /// Whether `read` is waiting only because the current Workflow Task delivered as many read
    /// results as it can. A read whose check found no Record is waiting for a Record instead. The
    /// next task counts from zero, so such a read asks for one new task at most.
    fn budget_holds(&self, read: &Read) -> bool {
        matches!(read.state, ReadState::Waiting)
            && !read.checked
            && self.task_read_results >= self.runtimes.read_bounds.max_task_read_results
    }

    /// Stops each live read with no result for the next Workflow Task, before the current task
    /// completes without asking for one. The read starts again when the next task opens, so a
    /// read of a Stream with no new Records asks the server for no task.
    pub(crate) fn stop_idle_reads(&mut self) {
        let idle: Vec<u32> = self
            .reads
            .iter()
            .filter(|(_, read)| {
                !self.knows_more(read)
                    && !matches!(
                        read.state,
                        ReadState::WaitingForHistory | ReadState::Replayed
                    )
            })
            .map(|(seq, _)| *seq)
            .collect();
        for seq in idle {
            let read = self.reads.get_mut(&seq).expect("The read was just listed");
            if let ReadState::Running(call) = &read.state {
                stop_call(&mut self.calls, call);
            }
            read.state = ReadState::Waiting;
        }
    }

    /// Records, if `hold`, that the current Workflow Task completes with a command for the
    /// server. Records from a check then wait for the next task, so the command goes out right
    /// away.
    pub(crate) fn hold_check_pages(&mut self, hold: bool) {
        self.hold_checks |= hold;
    }

    /// Readies the live reads for a completion of the current Workflow Task. A read with no answer
    /// in this task gets a check first, so the completion stops no read the Store has Records for,
    /// and asks for no new task while a Store is down. A read that is waiting to retry after a
    /// failed try fails the task.
    pub(crate) fn check_open_reads(&mut self) -> Result<(), WFMachinesError> {
        if !self.task.is_open() {
            return Ok(());
        }
        self.check_read_outage()?;
        let mut stopped: Vec<u32> = self
            .reads
            .iter()
            .filter(|(_, read)| matches!(&read.state, ReadState::Running(call) if !call.check))
            .filter(|(_, read)| !read.checked)
            .map(|(seq, _)| *seq)
            .collect();
        stopped.sort_unstable();
        for seq in stopped {
            let read = self.reads.get_mut(&seq).expect("The read was just listed");
            if let ReadState::Running(call) = &read.state {
                stop_call(&mut self.calls, call);
            }
            read.state = ReadState::Waiting;
            self.start_read(seq, true);
        }
        Ok(())
    }

    /// Fails the Workflow Task if a live read is waiting to retry after a failed try. A Store
    /// outage isn't an answer to a read, so Workflow code never receives it as a page or a failure.
    pub(crate) fn check_read_outage(&self) -> Result<(), WFMachinesError> {
        let mut reads: Vec<(&u32, &Read)> = self.reads.iter().collect();
        reads.sort_unstable_by_key(|(seq, _)| **seq);
        for (_, read) in reads {
            if let ReadState::Running(call) = &read.state
                && let Some(failure) = call.last_try.lock().as_ref()
            {
                return Err(read_outage(&read.stream, failure));
            }
        }
        Ok(())
    }

    /// The number of live calls holding the Workflow Task open, as a running Local Activity does.
    /// A read holds it only until the read time is over, and only while the task has no command
    /// or message for the server. A check always holds it, so a command waits for one check at
    /// most. A page waiting for the next task holds nothing.
    pub(crate) fn outstanding(&self, has_work_for_server: bool) -> usize {
        let appends = self
            .appends
            .values()
            .filter(|append| append.holds_task())
            .count();
        let reads_hold = !has_work_for_server && !self.read_limit_passed;
        let reads = self
            .reads
            .values()
            .filter(|read| match read.state {
                ReadState::Running(ref call) => call.check || reads_hold,
                _ => false,
            })
            .count();
        appends + reads
    }

    pub(crate) fn read_runs(&self) -> bool {
        self.task.is_open()
            && self
                .reads
                .values()
                .any(|read| matches!(read.state, ReadState::Running(..)))
    }

    /// Ends the read time of the Workflow Task. A read that is waiting to retry after a failed
    /// try fails the task. From then on, a read holds the task open only while it's a check, and
    /// every new read of the task is a check. This also stops the Store call of each read that is
    /// waiting for a Record, so none runs past the read time, and [`Self::cut_reads`] then ends
    /// those reads. A read with no wait carries on.
    pub(crate) fn read_limit(&mut self) -> Result<(), WFMachinesError> {
        if !self.task.is_open() {
            return Ok(());
        }
        self.check_read_outage()?;
        self.read_limit_passed = true;
        for read in self.reads.values_mut() {
            // Only the Store can say that a Stream has no Record after the offset of a read with
            // no wait, so such a read carries on.
            if let ReadState::Running(call) = &read.state
                && !call.check
                && !read.sent_wait.is_zero()
            {
                stop_call(&mut self.calls, call);
                read.state = ReadState::Cut(call.id);
            }
        }
        Ok(())
    }

    /// Ends each read whose Store call the read time stopped with a page that has no Records, the
    /// first at position `sub_index` and each later one at the next. The run calls this when the
    /// end of the read time takes its turn among the local inputs, so a cut read keeps the order
    /// in which the inputs arrived. The read time stays over while the task completes, so a
    /// heartbeat that closes the task doesn't keep a read from its cut.
    pub(crate) fn cut_reads(&mut self, mut sub_index: u32) {
        if self.task.task().is_none() || !self.read_limit_passed {
            return;
        }
        let mut cut: Vec<u32> = self
            .reads
            .iter()
            .filter(|(_, read)| matches!(read.state, ReadState::Cut(_)))
            .map(|(seq, _)| *seq)
            .collect();
        cut.sort_unstable();
        for seq in cut {
            let read = self.reads.get_mut(&seq).expect("The read was just listed");
            let after_offset = read.request.after_offset.clone();
            read.state = ReadState::Done(ReadDone::cut(&read.stream, seq, after_offset));
            self.done.insert(CallKey::Read(seq), sub_index);
            sub_index += 1;
        }
    }

    /// The index of the first activation with a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        self.replay.ready.keys().next().map(|(at, _)| *at)
    }

    /// Takes the markers for the results the last [`Self::take_jobs`] delivered: one for its append
    /// results, then one for its read results, each only if it delivered any.
    pub(crate) fn take_markers(&mut self) -> impl Iterator<Item = PeekedMarker> + use<> {
        let appends = (!self.marker.appends.is_empty())
            .then(|| PeekedMarker::Append(mem::take(&mut self.marker)));
        let reads = (!self.read_marker.reads.is_empty())
            .then(|| PeekedMarker::Read(mem::take(&mut self.read_marker)));
        appends.into_iter().chain(reads)
    }

    /// Returns the marker with no results that a Workflow Task completion needs when the task has
    /// no Stream marker yet. The marker gives the completion an event. With chunking on, replay can
    /// merge a completion that has no event into the next Workflow Task. A completion needs one in
    /// two cases:
    ///
    /// * An append is unfinished: The merge would deliver one of the next task's results one
    ///   activation early.
    /// * Workflow code is waiting for a read and the completion is `forced` and has no event of its
    ///   own, with chunking on: The merge would count the next task's activations from the wrong
    ///   start. A read rarely holds a task open, so an unforced completion doesn't record one, or a
    ///   parked read would add an event to every Workflow Task.
    pub(crate) fn take_completion_marker(
        &mut self,
        forced: bool,
        has_command_event: bool,
        chunking_disabled: bool,
    ) -> Option<PeekedMarker> {
        if self.marked {
            return None;
        }
        let appends_unfinished = self
            .done
            .keys()
            .any(|call| matches!(call, CallKey::Append(_)))
            || self.appends.values().any(StreamAppendMachine::holds_task);
        let marker = if appends_unfinished {
            PeekedMarker::Append(StreamAppendMarkerData::default())
        } else if forced && !has_command_event && !chunking_disabled && !self.reads.is_empty() {
            PeekedMarker::Read(StreamReadMarkerData::default())
        } else {
            return None;
        };
        self.marked = true;
        Some(marker)
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped
    }

    /// Takes the calls to start. Each read waits for at most a share of `read_time_left`, the read
    /// time the Workflow Task has left, so the Store answers before the read time ends.
    pub(crate) fn take_calls(&mut self, read_time_left: Duration) -> Vec<Call> {
        let max_wait = read_time_left.mul_f32(READ_WAIT_SHARE);
        for call in &mut self.calls {
            let Op::Read(read_call) = &mut call.op else {
                continue;
            };
            read_call.wait = read_call.wait.min(max_wait);
            if let Some(read) = self.reads.get_mut(&call.seq) {
                read.sent_wait = read_call.wait;
            }
        }
        mem::take(&mut self.calls)
    }

    /// The live results the next activation delivers, with their positions. Appends always fit.
    /// Reads are only delivered while the task is open, and fit in arrival order until the first
    /// one over the Record budget, the read result budget or [`MAX_READ_MARKER_BYTES`]. The rest
    /// wait for the next Workflow Task.
    fn deliverable(&self) -> Vec<(CallKey, u32)> {
        let mut waiting: Vec<(u32, CallKey)> = self
            .done
            .iter()
            .map(|(&call, &position)| (position, call))
            .collect();
        waiting.sort_unstable();
        let mut bytes = self.task_record_bytes;
        let mut results = self.task_read_results;
        let mut marker_bytes = 0;
        let mut full = !self.task.is_open();
        let mut deliverable = vec![];
        for (position, call) in waiting {
            if let CallKey::Read(seq) = call {
                let (page, entry) = match self.reads.get(&seq).map(|read| &read.state) {
                    Some(ReadState::Done(done)) => (done.bytes, done.marker_bytes),
                    _ => (0, 0),
                };
                let max = self.runtimes.read_bounds.max_task_record_bytes;
                // A task that has delivered no Records yet takes a page of any size the manager
                // accepted.
                let fits = page == 0 || bytes == 0 || (bytes <= max && page <= max - bytes);
                full |= self.held_pages.contains(&seq)
                    || !fits
                    || results >= self.runtimes.read_bounds.max_task_read_results
                    || marker_bytes + entry > MAX_READ_MARKER_BYTES;
                if full {
                    continue;
                }
                bytes += page;
                results += 1;
                marker_bytes += entry;
            }
            deliverable.push((call, position));
        }
        // Markers list their results by `seq`.
        deliverable.sort_unstable();
        deliverable
    }

    fn run_read(&mut self, seq: u32) {
        if !self.task.is_open() {
            return;
        }
        let Some(read) = self.reads.get(&seq) else {
            return;
        };
        if !matches!(read.state, ReadState::Waiting) || read.checked || self.budget_holds(read) {
            return;
        }
        self.start_read(seq, self.read_limit_passed);
    }

    fn start_read(&mut self, seq: u32, check: bool) {
        let read = self.reads.get_mut(&seq).expect("The caller found the read");
        let call_id = Call::next_id();
        let last_try = LastTry::default();
        let (stop, registration) = AbortHandle::new_pair();
        read.state = ReadState::Running(RunningCall {
            id: call_id,
            last_try: last_try.clone(),
            check,
            stop,
        });
        read.sent_wait = if check { Duration::ZERO } else { read.wait };
        read.checked |= check;
        let call = Call {
            call_id,
            seq,
            store: read.stream.store.clone(),
            op: Op::Read(ReadCall {
                stream: read.stream.clone(),
                request: read.request.clone(),
                wait: read.sent_wait,
                check,
                last_try,
                stop: Some(registration),
            }),
        };
        self.calls.push(call);
    }

    fn start_heads(&mut self) {
        if self.task.task().is_none() {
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
        let mut reads: Vec<u32> = self.reads.keys().copied().collect();
        reads.sort_unstable();
        for seq in reads {
            self.run_read(seq);
        }
    }

    fn start_head(&mut self, queue: &(String, String)) {
        if self.task.task().is_none() {
            return;
        }
        if let Some(&call) = self.queues.get(queue).and_then(VecDeque::front) {
            self.start(call);
        }
    }

    fn start(&mut self, call: CallKey) {
        if let CallKey::Append(seq) = call
            && let Some(call) = self
                .appends
                .get_mut(&seq)
                .and_then(|append| append.start(&self.producer))
        {
            self.calls.push(call);
        }
    }

    fn deliver_append(&mut self, seq: u32, index: u64, sub_index: u32) -> StreamJob {
        let append = self
            .appends
            .remove(&seq)
            .expect("A ready append has a machine");
        let slot = LocalResultSlot {
            activation_index: index,
            sub_index,
        };
        let (job, sub_index, entry) = append.deliver(slot);
        self.marker.appends.push(entry);
        self.marked = true;
        StreamJob {
            sub_index,
            job: job.into(),
        }
    }

    fn deliver_read(&mut self, seq: u32, index: u64, sub_index: u32) -> StreamJob {
        let mut read = self.reads.remove(&seq).expect("A done read is present");
        let ReadState::Done(done) = mem::replace(&mut read.state, ReadState::Replayed) else {
            unreachable!("A deliverable read is done");
        };
        let entry = StreamReadResult {
            activation_index: index,
            activation_sub_index: sub_index,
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
        self.task_record_bytes += done.bytes;
        self.task_read_results += 1;
        let job = read_job(&entry, done.records).into();
        self.read_marker.reads.push(entry);
        self.marked = true;
        StreamJob { sub_index, job }
    }
}

/// Checks that `seq` is above the last one of its kind. A repeated `seq` would give two appends
/// one request id, and a Store would treat the second as a resend of the first.
fn next_seq(kind: &str, seq: u32, last: &mut u32) -> Result<(), WFMachinesError> {
    if seq <= *last {
        return Err(WFMachinesError::Fatal(format!(
            "Stream {kind} has seq {seq}, and it must be greater than {last}"
        )));
    }
    *last = seq;
    Ok(())
}

fn valid_stream(call: CallKey, stream: Option<StreamRef>) -> Result<StreamRef, WFMachinesError> {
    let stream =
        stream.ok_or_else(|| WFMachinesError::Fatal(format!("Stream {call} has no Stream")))?;
    validate_stream_id(&stream.id).map_err(|error| {
        WFMachinesError::Fatal(format!("Stream {call} is invalid: {}", error.message))
    })?;
    Ok(stream)
}

/// Stops the Store call of a read. A call not yet handed to the run's Store calls never starts.
fn stop_call(calls: &mut Vec<Call>, call: &RunningCall) {
    calls.retain(|queued| queued.call_id != call.id);
    call.stop.abort();
}

fn read_outage(stream: &StreamRef, failure: &StreamFailure) -> WFMachinesError {
    let error = ReadError::store_unavailable(failure.message.clone());
    WFMachinesError::Stream(format!(
        "StreamStoreUnavailable: read of Stream \"{}\" on Store \"{}\": {error}",
        stream.id, stream.store
    ))
}

fn key(stream: &StreamRef) -> (String, String) {
    (stream.store.clone(), stream.id.clone())
}

#[cfg(test)]
mod tests {
    use super::{
        super::{manager::recorded, marker::marker_details},
        *,
    };
    use crate::test_help::stream_store::MemoryStore;
    use std::{cell::RefCell, iter, sync::Arc};
    use temporalio_common::protos::{
        coresdk::{
            external_data::{StreamAppendOffsets, stream_append_result, stream_read_result},
            workflow_activation::{
                ResolveStreamRead, resolve_stream_read, workflow_activation_job::Variant,
            },
        },
        temporal::api::common::v1::Payload,
    };
    use temporalio_streams::{
        AnyError, ReadPage, StreamRuntime,
        proto::{ReadRecordsResponse, WorkflowTaskAttempt},
        record::StoreLimits,
    };

    fn runtimes(stores: &[&str]) -> StreamRuntimes {
        StreamRuntimes::new(stores.iter().map(|name| {
            let store = Arc::new(MemoryStore::default());
            let runtime = StreamRuntime::new(store, StoreLimits::default());
            (name.to_string(), Arc::new(runtime))
        }))
        .unwrap()
    }

    /// The calls of a new run with a runtime for each of `stores`, in the Workflow Task that
    /// started at event `task`.
    fn calls_with(stores: &[&str], task: i64) -> WorkflowStreamState {
        let mut calls = WorkflowStreamState::new("n", "w", "r", runtimes(stores));
        calls.set_task(TaskState::Open(task_attempt(task)));
        calls
    }

    fn calls(task: i64) -> WorkflowStreamState {
        calls_with(&["mem"], task)
    }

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

    fn read(seq: u32, id: &str, after_offset: &[u8]) -> ReadStream {
        ReadStream {
            seq,
            stream: Some(stream(id)),
            after_offset: after_offset.to_vec(),
            ..Default::default()
        }
    }

    /// A read of Stream `id` from its start that waits up to a second for a Record.
    fn waiting_read(seq: u32, id: &str) -> ReadStream {
        ReadStream {
            wait: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            ..read(seq, id, b"")
        }
    }

    /// `count` Records after `after_offset`, each with `size` bytes of data.
    fn records(after_offset: &[u8], count: u8, size: usize) -> Vec<StreamRecord> {
        let start = after_offset.first().copied().unwrap_or(0);
        (1..=count)
            .map(|at| StreamRecord {
                offset: vec![start + at],
                body: Some(Payload {
                    data: vec![0; size],
                    ..Default::default()
                }),
                producer: None,
            })
            .collect()
    }

    /// The Store's answer to read `seq` of `id` after `after_offset`: a page of `records`, with
    /// more Records after it if `more`.
    fn page(
        seq: u32,
        id: &str,
        after_offset: &[u8],
        records: Vec<StreamRecord>,
        more: bool,
    ) -> ReadDone {
        let response = ReadRecordsResponse { records };
        let answer = Ok(ReadPage { response, more });
        ReadDone::new(&stream(id), seq, after_offset.to_vec(), answer)
    }

    fn refused(message: &str) -> StreamFailure {
        recorded(&AnyError::invalid_argument(message))
    }

    thread_local! {
        /// The stop handle of each read call that [`started`] returned and that hasn't stopped.
        static RUNNING: RefCell<Vec<AbortHandle>> = const { RefCell::new(vec![]) };
    }

    /// The calls started and stopped since the last look, as `append 1 of s`, `read 1 of s` or
    /// `stop`.
    fn started(calls: &mut WorkflowStreamState) -> Vec<String> {
        let mut running = RUNNING.take();
        let mut started: Vec<String> = calls
            .take_calls(Duration::MAX)
            .into_iter()
            .map(|call| match call.op {
                Op::Append(append, _) => format!("append {} of {}", call.seq, append.stream_id),
                Op::Read(read) => {
                    let stop = read.stop.as_ref().expect("A read call can be stopped");
                    running.push(stop.handle());
                    format!("read {} of {}", call.seq, read.request.stream_id)
                }
            })
            .collect();
        let stopped = running.iter().filter(|stop| stop.is_aborted()).count();
        running.retain(|stop| !stop.is_aborted());
        RUNNING.set(running);
        started.extend(iter::repeat_n("stop".to_string(), stopped));
        started.sort();
        started
    }

    fn call_of(calls: &WorkflowStreamState, seq: u32) -> u64 {
        let ReadState::Running(call) = &calls.reads[&seq].state else {
            panic!("read {seq} isn't running");
        };
        call.id
    }

    fn answer_read(calls: &mut WorkflowStreamState, seq: u32, done: ReadDone, sub_index: u32) {
        let resolution = StreamResolution {
            call_id: call_of(calls, seq),
            seq,
            outcome: Outcome::Read(done),
        };
        assert!(calls.resolve(resolution, sub_index).unwrap());
    }

    fn finish(calls: &mut WorkflowStreamState, seq: u32, sub_index: u32) {
        let call_id = calls.appends[&seq]
            .call_id()
            .expect("The append is running");
        let result = stream_append_result::Result::Appended(StreamAppendOffsets {
            first_offset: vec![seq as u8],
            last_offset: vec![seq as u8],
        });
        let resolution = StreamResolution {
            call_id,
            seq,
            outcome: Outcome::Append(result),
        };
        assert!(calls.resolve(resolution, sub_index).unwrap());
    }

    /// The results of the activation with index `activation`, as `append 1 at 0`, `read 3 of 2 at
    /// 1` with the page's Record count, or `read 4 failed at 2`.
    fn jobs(calls: &mut WorkflowStreamState, activation: u64) -> Vec<String> {
        let mut jobs: Vec<(u32, String)> = calls
            .take_jobs(activation)
            .into_iter()
            .map(|StreamJob { sub_index, job }| {
                let job = match job {
                    Variant::ResolveStreamAppend(append) => format!("append {}", append.seq),
                    Variant::ResolveStreamRead(ResolveStreamRead {
                        seq,
                        status: Some(resolve_stream_read::Status::Page(page)),
                    }) => format!("read {seq} of {}", page.records.len()),
                    Variant::ResolveStreamRead(read) => format!("read {} failed", read.seq),
                    other => panic!("{other:?}"),
                };
                (sub_index, format!("{job} at {sub_index}"))
            })
            .collect();
        jobs.sort();
        jobs.into_iter().map(|(_, job)| job).collect()
    }

    // When the read time ends, the Store call of each read that is waiting for a Record stops.
    // Local inputs are applied in arrival order, so an answer from that call that arrived first
    // still wins over the cut, and one that arrives after the cut is too late.
    #[test]
    fn the_read_limit_stops_the_call_and_an_earlier_answer_wins() {
        let mut live = calls(3);
        live.read(waiting_read(1, "s"), false).unwrap();
        live.read(waiting_read(2, "t"), false).unwrap();
        started(&mut live);
        let (first, second) = (call_of(&live, 1), call_of(&live, 2));
        live.read_limit().unwrap();
        assert_eq!(started(&mut live), ["stop", "stop"]);
        let answer = |seq, call_id, id| StreamResolution {
            call_id,
            seq,
            outcome: Outcome::Read(page(seq, id, b"", records(b"", 1, 1), false)),
        };
        assert!(live.resolve(answer(1, first, "s"), 0).unwrap());
        live.cut_reads(1);
        assert!(!live.resolve(answer(2, second, "t"), 2).unwrap());
        assert_eq!(jobs(&mut live, 0), ["read 1 of 1 at 0", "read 2 of 0 at 1"]);
    }

    // The read time stays over until the next Workflow Task. A heartbeat closes the task while lang
    // is still working on an activation, and the cut waiting for that activation still ends the
    // read. Once a new task opens, a late cut does nothing, and a read the last read time stopped
    // starts again.
    #[test]
    fn the_read_time_stays_over_until_the_next_task() {
        let mut live = calls(3);
        live.read(waiting_read(1, "s"), false).unwrap();
        started(&mut live);
        live.read_limit().unwrap();
        live.complete_task();
        live.cut_reads(0);
        assert_eq!(started(&mut live), ["stop"]);
        assert_eq!(live.waiting_results(), 1);

        next_task(&mut live, 7);
        assert_eq!(jobs(&mut live, 0), ["read 1 of 0 at 0"]);
        live.read(waiting_read(2, "t"), false).unwrap();
        started(&mut live);
        live.read_limit().unwrap();
        assert_eq!(started(&mut live), ["stop"]);
        next_task(&mut live, 11);
        live.cut_reads(0);
        assert_eq!(live.waiting_results(), 0);
        assert_eq!(started(&mut live), ["read 2 of t"]);
    }

    // A live result keeps the position it arrived at, whether a Store answer or the read time ends
    // its call. A check that finds no Record parks its read, and delivers nothing.
    #[test]
    fn a_live_result_keeps_the_position_it_arrived_at() {
        let mut live = calls(3);
        live.append(append(1, "s"), false).unwrap();
        live.read(read(1, "s", b""), false).unwrap();
        live.read(waiting_read(2, "t"), false).unwrap();
        started(&mut live);
        answer_read(
            &mut live,
            1,
            page(1, "s", b"", records(b"", 1, 1), false),
            0,
        );
        finish(&mut live, 1, 1);
        live.read_limit().unwrap();
        live.cut_reads(2);
        assert_eq!(started(&mut live), ["stop"]);
        assert_eq!(
            jobs(&mut live, 0),
            ["read 1 of 1 at 0", "append 1 at 1", "read 2 of 0 at 2"]
        );
        let Some(PeekedMarker::Read(marker)) = live.take_markers().last() else {
            panic!("The activation has a read marker");
        };
        let entries: Vec<(u32, u32)> = marker
            .reads
            .iter()
            .map(|entry| (entry.seq, entry.activation_sub_index))
            .collect();
        assert_eq!(entries, [(1, 0), (2, 2)]);

        next_task(&mut live, 7);
        live.read(waiting_read(3, "u"), false).unwrap();
        live.check_open_reads().unwrap();
        assert_eq!(started(&mut live), ["read 3 of u"]);
        answer_read(&mut live, 3, page(3, "u", b"", vec![], false), 0);
        assert_eq!(live.waiting_results(), 0);
    }

    // After a heartbeat, an append result is still delivered, but a read result waits. It arrived
    // before anything in the next task, so it goes first there.
    #[test]
    fn a_read_result_that_waits_past_its_task_goes_first_in_the_next_one() {
        let mut live = calls(3);
        live.append(append(1, "s"), false).unwrap();
        live.read(read(1, "t", b""), false).unwrap();
        started(&mut live);
        live.complete_task();
        answer_read(
            &mut live,
            1,
            page(1, "t", b"", records(b"", 1, 1), false),
            4,
        );
        finish(&mut live, 1, 5);
        assert_eq!(jobs(&mut live, 2), ["append 1 at 5"]);
        assert!(live.needs_next_task());
        next_task(&mut live, 7);
        assert_eq!(jobs(&mut live, 0), ["read 1 of 1 at 0"]);
    }

    // A read issued after a heartbeat doesn't start, and a completion with it asks for the next
    // Workflow Task, which starts it.
    #[test]
    fn a_read_issued_after_a_heartbeat_needs_the_next_task() {
        let mut live = calls(3);
        live.complete_task();
        live.read(read(1, "s", b""), false).unwrap();
        assert_eq!(started(&mut live), Vec::<String>::new());
        assert!(live.needs_next_task());
        assert_eq!(live.outstanding(false), 0);
        next_task(&mut live, 7);
        assert_eq!(started(&mut live), ["read 1 of s"]);
    }

    // Only a Store answer that ends its call delivers a result. A check from an earlier Workflow
    // Task that hits an outage starts its read again, an answer for a call a completion stopped is
    // too late, and a completion drops a result it can't deliver.
    #[test]
    fn only_an_answer_that_ends_its_call_delivers_a_result() {
        let mut live = calls(3);
        live.read(read(1, "s", b""), false).unwrap();
        live.check_open_reads().unwrap();
        assert_eq!(started(&mut live), ["read 1 of s"]);
        next_task(&mut live, 7);
        let down = StreamFailure {
            reason: StreamErrorReason::StoreUnavailable
                .as_str_name()
                .to_string(),
            message: "Down".to_string(),
        };
        answer_read(
            &mut live,
            1,
            ReadDone::new(&stream("s"), 1, vec![], Err(down)),
            0,
        );
        assert_eq!(started(&mut live), ["read 1 of s"]);
        assert_eq!(live.waiting_results(), 0);

        live.read(read(2, "t", b""), false).unwrap();
        started(&mut live);
        let call_id = call_of(&live, 2);
        live.stop_idle_reads();
        let late = StreamResolution {
            call_id,
            seq: 2,
            outcome: Outcome::Read(page(2, "t", b"", records(b"", 1, 1), false)),
        };
        assert!(!live.resolve(late, 0).unwrap());
        assert_eq!(live.waiting_results(), 0);

        live.set_task(TaskState::Open(task_attempt(11)));
        started(&mut live);
        answer_read(&mut live, 2, page(2, "t", b"", vec![], false), 0);
        assert_eq!(live.waiting_results(), 1);
        live.stop_idle_reads();
        assert_eq!(live.waiting_results(), 1);
        assert!(live.needs_next_task());
    }

    #[test]
    fn a_read_needs_the_next_task_only_when_its_stream_has_more_for_it() {
        let mut live = calls(3);
        live.read(read(1, "s", b""), false).unwrap();
        assert_eq!(started(&mut live), ["read 1 of s"]);
        // The Store had no Record after this page, so a read from its end doesn't need the next
        // Workflow Task.
        answer_read(
            &mut live,
            1,
            page(1, "s", b"", records(b"", 2, 1), false),
            0,
        );
        assert_eq!(jobs(&mut live, 0), ["read 1 of 2 at 0"]);
        live.read(read(2, "s", &[2]), false).unwrap();
        assert_eq!(started(&mut live), ["read 2 of s"]);
        assert!(!live.needs_next_task());
        // The completion stops the read, and the next Workflow Task starts it again.
        live.stop_idle_reads();
        assert_eq!(started(&mut live), ["stop"]);
        assert_eq!(live.take_completion_marker(false, false, false), None);
        next_task(&mut live, 7);
        assert_eq!(started(&mut live), ["read 2 of s"]);
        // The Store has more Records after this page. A read from the end of the page needs the
        // next Workflow Task, and a read from another offset doesn't.
        answer_read(
            &mut live,
            2,
            page(2, "s", &[2], records(&[2], 1, 1), true),
            0,
        );
        assert_eq!(jobs(&mut live, 0), ["read 2 of 1 at 0"]);
        live.read(read(3, "s", &[9]), false).unwrap();
        assert!(!live.needs_next_task());
        let mut waiting = read(4, "s", &[3]);
        waiting.wait = Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        });
        live.read(waiting, false).unwrap();
        assert_eq!(started(&mut live), ["read 3 of s", "read 4 of s"]);
        assert!(live.needs_next_task());
        live.stop_idle_reads();
        assert_eq!(started(&mut live), ["stop"]);
        // A forced completion records an empty read marker only if its task has no Stream marker.
        assert_eq!(live.take_completion_marker(true, false, false), None);
        next_task(&mut live, 11);
        started(&mut live);
        assert_eq!(
            live.take_completion_marker(true, false, false),
            Some(PeekedMarker::Read(Default::default()))
        );
        next_task(&mut live, 15);
        started(&mut live);
        // The read time cuts read 4 with an empty page. The Stream is still known to have Records
        // after that offset, so the next read from it needs the next Workflow Task.
        live.read_limit().unwrap();
        live.cut_reads(0);
        // Read 3 has no wait, so the read time doesn't cut it.
        assert_eq!(jobs(&mut live, 0), ["read 4 of 0 at 0"]);
        live.read(read(5, "s", &[3]), false).unwrap();
        assert!(live.needs_next_task());
        // A failed read forgets that.
        started(&mut live);
        let failed = ReadDone::new(&stream("s"), 5, vec![3], Err(refused("down")));
        answer_read(&mut live, 5, failed, 0);
        assert_eq!(jobs(&mut live, 1), ["read 5 failed at 0"]);
        live.read(read(6, "s", &[3]), false).unwrap();
        assert!(!live.needs_next_task());
    }

    // A live read needs a runtime for its Store, and a nameless one uses the runtime under the
    // empty name. A replayed read needs no runtime, but must name the Store History recorded.
    #[test]
    fn a_read_needs_its_runtime_only_when_it_goes_live() {
        let nameless = || {
            let mut command = read(1, "s", b"");
            command.stream.as_mut().unwrap().store.clear();
            command
        };
        let mut live = calls_with(&["", "mem"], 3);
        live.read(nameless(), false).unwrap();
        let taken = live.take_calls(Duration::MAX);
        let [Call { store, .. }] = taken.as_slice() else {
            panic!("Expected one read, got {taken:?}");
        };
        assert_eq!(store, "");
        let mut live = calls(3);
        let Err(WFMachinesError::Stream(message)) = live.read(nameless(), false) else {
            panic!("A nameless read with no runtime under the empty name fails");
        };
        assert_eq!(
            message,
            "A Stream call with no Store name needs a Stream runtime under the empty name"
        );
        assert!(live.reads.is_empty());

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
        let mut replay = calls_with(&[], 9);
        replay.read(read(1, "s", b""), true).unwrap();
        replay.peeked(recorded("mem"), vec![]).unwrap();
        assert_eq!(jobs(&mut replay, 0), ["read 1 failed at 0"]);
        assert!(replay.take_calls(Duration::MAX).is_empty());
        let mut replay = calls(9);
        replay.read(nameless(), true).unwrap();
        assert!(matches!(
            replay.peeked(recorded("mem"), vec![]),
            Err(WFMachinesError::Nondeterminism(_))
        ));
    }

    /// A read marker with a failed result for read `seq` of Stream `id` after `after_offset`, so
    /// replay reads no Records for it.
    fn recorded_read(seq: u32, id: &str, after_offset: &[u8]) -> PeekedMarker {
        PeekedMarker::Read(StreamReadMarkerData {
            reads: vec![StreamReadResult {
                seq,
                stream_id: id.to_string(),
                store: "mem".to_string(),
                after_offset: after_offset.to_vec(),
                result: Some(stream_read_result::Result::Failure(refused("down"))),
                ..Default::default()
            }],
        })
    }

    // Replaying Workflow code that reads another Stream or offset than History has, in either
    // order of command and lookahead, is a nondeterminism error.
    #[test]
    fn a_read_that_differs_from_history_is_a_nondeterminism_error() {
        let nondeterministic = |result: Result<(), WFMachinesError>| {
            matches!(result, Err(WFMachinesError::Nondeterminism(_)))
        };
        let peeked_first = |command: ReadStream| {
            let mut replay = calls(9);
            replay.peeked(recorded_read(1, "s", &[2]), vec![]).unwrap();
            replay.read(command, true)
        };
        let issued_first = |command: ReadStream| {
            let mut replay = calls(9);
            replay.read(command, true).unwrap();
            replay.peeked(recorded_read(1, "s", &[2]), vec![])
        };
        assert!(peeked_first(read(1, "s", &[2])).is_ok());
        assert!(issued_first(read(1, "s", &[2])).is_ok());
        for changed in [read(1, "s", &[3]), read(1, "t", &[2])] {
            assert!(nondeterministic(peeked_first(changed.clone())));
            assert!(nondeterministic(issued_first(changed)));
        }
    }

    // A second result of one read can only come from another attempt or Worker, so it fails the
    // Workflow Task.
    #[test]
    fn a_second_result_of_one_read_fails_the_task() {
        let mut replay = calls(9);
        replay.peeked(recorded_read(1, "s", &[2]), vec![]).unwrap();
        let second = replay.peeked(recorded_read(1, "s", &[2]), vec![]);
        assert!(matches!(second, Err(WFMachinesError::Fatal(_))));
        let mut live = calls(3);
        live.read(read(1, "s", &[2]), false).unwrap();
        let recorded = live.peeked(recorded_read(1, "s", &[2]), vec![]);
        assert!(matches!(recorded, Err(WFMachinesError::Fatal(_))));
    }

    // Reads started before any result can all fail with long messages in one activation, and the
    // marker still stays within its bound. The results that don't fit wait for the next task.
    #[test]
    fn a_read_marker_stays_within_its_bound() {
        let mut live = calls(3);
        live.runtimes.read_bounds.max_task_read_results = 1000;
        let id = "s".repeat(4000);
        for seq in 1..=300 {
            live.read(read(seq, &id, b""), false).unwrap();
        }
        for seq in 1..=300 {
            let failed = ReadDone::new(&stream(&id), seq, vec![], Err(refused(&"x".repeat(4096))));
            answer_read(&mut live, seq, failed, seq - 1);
        }
        let delivered = live.take_jobs(0).len();
        let Some(PeekedMarker::Read(marker)) = live.take_markers().last() else {
            panic!("The activation has a read marker");
        };
        let json = &marker_details(&marker)["data"].payloads[0].data;
        assert!(json.len() <= MAX_READ_MARKER_BYTES, "{}", json.len());
        assert!(delivered < 300, "{delivered}");
        assert_eq!(live.waiting_results(), 300 - delivered);
        assert!(live.needs_next_task());
    }

    // A running append gets its marker with no results whatever the completion has, unlike a
    // waiting read.
    #[test]
    fn a_completion_marks_a_running_append_in_each_chunking_mode() {
        for (has_command_event, chunking_disabled) in [(true, false), (false, true)] {
            let mut live = calls(3);
            live.append(append(1, "s"), false).unwrap();
            let marker = live.take_completion_marker(true, has_command_event, chunking_disabled);
            assert_eq!(marker, Some(PeekedMarker::Append(Default::default())));
        }
    }
}
