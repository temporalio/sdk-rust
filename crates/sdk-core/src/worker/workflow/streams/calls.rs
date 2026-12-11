//! The Stream commands of one run.
//!
//! [`WorkflowStreamState`] turns `AppendToStream` and `FlushStream` commands into the items that
//! the run pushes into the append queue of each Stream, in command order. It holds the state
//! machine of each `FlushStream`, takes the answers of the flushes, and decides which activation
//! delivers each `FlushStream` result. It does no I/O. The run's
//! [`RunStreams`](super::RunStreams) pushes the items.
//!
//! # Workflow Task
//!
//! After the commands of an activation, and after every 256 appends to one Stream within it, each
//! Stream with an append after its last flush gets an implicit flush, which has no job and no
//! marker. Each pushed flush counts as outstanding work until its answer arrives, as a running
//! Local Activity does. So a normal completion waits until the Store has answered every append.
//! At the task heartbeat the run completes the task with a forced new task, and the flushes that
//! are still unanswered carry over to it. The task with the command that ends the Workflow fails
//! at its heartbeat instead, since its completion would send that command first.
//!
//! # Marks
//!
//! Each Stream has a mark: every append to it with a `seq` up to the mark is settled. An append is
//! settled once the Store wrote it, or refused it and a `FlushStream` result delivered the
//! refusal. A flush answer settles the appends before its flush, unless it has a refusal, which
//! holds the mark back until a `FlushStream` result delivers it. A flush marker records the last
//! append to its Stream before the flush, which is settled once the result is delivered. A
//! completion records, in a `core_stream_append` marker, the mark of each Stream with an append
//! above the mark that History has. The marks are per Stream because the answer of one Stream's
//! flush says nothing about the appends to another.
//!
//! # `FlushStream` results
//!
//! The answers of one queue arrive in queue order. Each Stream keeps the first refusal that no
//! `FlushStream` answer took, and the offset of the last Record written since its queue opened.
//! The answer of a `FlushStream` takes that refusal as its result, or else succeeds with that
//! offset. A refusal that no delivered `FlushStream` result reports fails a normal completion. A
//! completion at the heartbeat keeps it for a later `FlushStream`.
//!
//! # Activation index
//!
//! Replay must deliver each result in the same activation as the original run, or a Workflow that
//! races two flushes could take a different branch. So each marker records the index of its
//! activation. The `activation_order` module defines how the index is counted, and how flush and
//! Local Activity results within one activation are ordered.
//!
//! # Replay
//!
//! Replay pushes nothing. Before the first activation of a Workflow Task, the run looks ahead in
//! History for the task's markers and passes them to [`WorkflowStreamState::peeked`], which raises
//! the marks that History records. A replayed append up to the mark of its Stream is dropped. Any
//! other replayed command waits, and an append keeps the Workflow Task that issued it. Once replay
//! is over, each waiting command that History doesn't settle is pushed, in command order, and an
//! append writes as the attempt of its own Workflow Task with the same request id as the first
//! run. A `FlushStream` result can be in a later Workflow Task than its command, and a result
//! whose command Workflow code hasn't issued yet waits for that command.

use super::{
    StreamResolution, StreamRuntimes, TaskState, WorkflowTask, manager::recorded,
    marker::PeekedMarker,
};
use crate::worker::workflow::{
    WFMachinesError, machines::stream_flush_state_machine::StreamFlushMachine,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    mem,
    sync::atomic::{AtomicU64, Ordering},
};
use temporalio_common::protos::{
    coresdk::{
        external_data::{
            StreamAppendMarkerData, StreamAppendProgress, StreamFailure, StreamFlushMarkerData,
        },
        workflow_activation::workflow_activation_job,
        workflow_commands::{AppendToStream, FlushStream},
    },
    temporal::api::common::v1::Payload,
};
use temporalio_streams::{
    attempt::attempt_key,
    ids::validate_stream_id,
    proto::{
        AppendRecord, AppendRecordsRequest, Producer, WorkflowProducer, producer::Kind,
        sdk::StreamRef,
    },
};

/// A Stream, by Store name and Stream id.
type StreamKey = (String, String);

/// Appends to one Stream within one activation after which the run pushes an implicit flush, so
/// a long activation moves the mark forward before the heartbeat.
const APPENDS_PER_FLUSH: usize = 256;

/// The id of the next flush. A flush id is unique within the process, so a late answer to an
/// evicted run can't match a flush of the run that replaced it.
static FLUSH_IDS: AtomicU64 = AtomicU64::new(0);

/// A `FlushStream` result for an activation, with its position among the flush results and Local
/// Activity resolutions of that activation.
pub(in crate::worker::workflow) struct StreamJob {
    pub(in crate::worker::workflow) sub_index: u32,
    pub(in crate::worker::workflow) job: workflow_activation_job::Variant,
}

/// What the run pushes into the append queue of a Stream.
#[derive(Debug)]
// Each item moves once into its queue, so a box would only add an allocation per append.
#[allow(clippy::large_enum_variant)]
pub(crate) enum StreamItem {
    Append {
        stream: StreamRef,
        request: AppendRecordsRequest,
        request_id: String,
    },
    Flush {
        stream: StreamRef,
        flush_id: u64,
    },
}

/// A command that waits for replay to end.
enum Held {
    Append {
        seq: u32,
        stream: StreamRef,
        bodies: Vec<Payload>,
        /// The Workflow Task that issued the append, which it writes as.
        task: WorkflowTask,
    },
    /// A `FlushStream`, whose machine waits in `flushes`.
    Flush(u32),
}

/// A pushed flush whose answer hasn't arrived.
struct Unanswered {
    stream: StreamKey,
    /// The `seq` of the last append to the Stream pushed before the flush.
    covers: u32,
    /// The `seq` of a `FlushStream`, or none for an implicit flush.
    command: Option<u32>,
}

/// A refusal that no `FlushStream` answer has taken.
struct Refusal {
    failure: StreamFailure,
    /// What the answered flushes covered before the answer that reported the refusal.
    after: u32,
}

/// What the run knows about the appends to one Stream.
#[derive(Default)]
struct StreamProgress {
    /// The `seq` of the last append to the Stream that Workflow code issued.
    issued: u32,
    /// The `seq` of the last append to the Stream that the run pushed.
    pushed: u32,
    /// Appends pushed since the last flush of the Stream.
    unflushed: usize,
    /// The `seq` of the last append that the answered flushes cover.
    answered: u32,
    /// The mark that History has, from a flush marker or an append marker. It includes the
    /// markers that the run sent and the server hasn't recorded yet.
    recorded: u32,
    refusal: Option<Refusal>,
    /// Maps each `FlushStream` whose answer took a refusal that Workflow code hasn't received to
    /// what the answered flushes covered before that refusal.
    taken: BTreeMap<u32, u32>,
    /// The offset of the last Record written since the Stream's queue opened.
    last_offset: Option<Vec<u8>>,
}

impl StreamProgress {
    /// Every append to the Stream with a `seq` up to this one is settled.
    fn mark(&self) -> u32 {
        let refused = self.refusal.iter().map(|refusal| refusal.after);
        refused
            .chain(self.taken.values().copied())
            .min()
            .unwrap_or(self.answered)
            .max(self.recorded)
    }
}

/// Results from the Stream markers in History that replay hasn't delivered yet.
#[derive(Default)]
struct ReplayResults {
    /// Maps `seq` to the recorded result of a flush that Workflow code hasn't issued yet.
    unmatched: HashMap<u32, StreamFlushMarkerData>,
    /// Results whose command Workflow code has issued, as (index of the activation that delivers
    /// the result, `seq`), so the earliest activation comes first.
    ready: BTreeSet<(u64, u32)>,
}

impl ReplayResults {
    fn has_due_result(&self, activation: u64) -> bool {
        self.ready
            .first()
            .is_some_and(|(index, _)| *index <= activation)
    }
}

/// Whether the run still does Stream work.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Work {
    Running,
    /// A command ended the Workflow. The appends before it still get their flushes, and no
    /// result is delivered.
    Ended,
    /// The run gave up on its Stream work. Nothing is pushed or delivered.
    Abandoned,
}

/// The Stream commands of one run. See the module docs.
pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// The run's Producer ids. Each append fills in the Workflow Task that issued it.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    task: TaskState,
    /// The Workflow Task whose activations the run is processing, read from History. It's the
    /// task of an append that Workflow code issues during replay.
    history_task: Option<WorkflowTask>,
    work: Work,
    /// The `seq` of the last append command. A new append's `seq` must be greater.
    last_append: u32,
    /// The `seq` of the last `FlushStream` command. A new flush's `seq` must be greater.
    last_flush: u32,
    /// Commands that wait for replay to end, in command order.
    held: Vec<Held>,
    /// Maps `seq` to its `FlushStream`, until Workflow code receives its result.
    flushes: BTreeMap<u32, StreamFlushMachine>,
    streams: BTreeMap<StreamKey, StreamProgress>,
    /// Maps the id of each pushed flush to its Stream, until the answer arrives.
    unanswered: BTreeMap<u64, Unanswered>,
    /// Items to push, in command order, until the run takes them.
    items: Vec<StreamItem>,
    /// Live `FlushStream` results waiting for the next activation.
    done: BTreeSet<u32>,
    replay: ReplayResults,
    /// The marker data of the results that the last [`Self::take_jobs`] delivered.
    markers: Vec<StreamFlushMarkerData>,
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
            task: TaskState::NoTask,
            history_task: None,
            work: Work::Running,
            last_append: 0,
            last_flush: 0,
            held: vec![],
            flushes: BTreeMap::new(),
            streams: BTreeMap::new(),
            unanswered: BTreeMap::new(),
            items: vec![],
            done: BTreeSet::new(),
            replay: ReplayResults::default(),
            markers: vec![],
        }
    }

    pub(crate) fn set_task(&mut self, state: TaskState) {
        self.task = state;
    }

    /// Sets the Workflow Task whose activations come next, from its started event in History.
    pub(crate) fn history_task_started(&mut self, task: WorkflowTask) {
        self.history_task = Some(task);
    }

    /// Handles a new `AppendToStream` command. A `held` append can't be pushed yet. During replay
    /// it waits for a marker that settles it or for replay to end, and on a replay Worker it is
    /// never pushed.
    pub(crate) fn append(
        &mut self,
        command: AppendToStream,
        held: bool,
    ) -> Result<(), WFMachinesError> {
        if self.work != Work::Running {
            return Ok(());
        }
        let AppendToStream {
            seq,
            stream,
            bodies,
        } = command;
        // A repeated seq would give two appends one request id, and a Store would treat the
        // second as a resend of the first.
        if seq <= self.last_append {
            return Err(WFMachinesError::Fatal(format!(
                "Stream append has seq {seq}, and it must be greater than {}",
                self.last_append
            )));
        }
        self.last_append = seq;
        let stream = checked(stream, || format!("Stream append {seq}"))?;
        let progress = self.streams.entry(key(&stream)).or_default();
        progress.issued = seq;
        if seq <= progress.recorded {
            return Ok(());
        }
        if held {
            let task = self.history_task.ok_or_else(|| {
                WFMachinesError::Fatal(format!("Stream append {seq} came before any Workflow Task"))
            })?;
            self.held.push(Held::Append {
                seq,
                stream,
                bodies,
                task,
            });
            return Ok(());
        }
        let task = self.live_task(&stream, || format!("Stream append {seq}"))?;
        self.push_append(seq, stream, bodies, task);
        Ok(())
    }

    /// Handles a new `FlushStream` command. A `held` flush can't be pushed yet. During replay it
    /// waits for its result from History or for replay to end.
    pub(crate) fn flush(
        &mut self,
        command: FlushStream,
        held: bool,
    ) -> Result<(), WFMachinesError> {
        if self.work != Work::Running {
            return Ok(());
        }
        let FlushStream { seq, stream } = command;
        if seq <= self.last_flush {
            return Err(WFMachinesError::Fatal(format!(
                "Stream flush has seq {seq}, and it must be greater than {}",
                self.last_flush
            )));
        }
        self.last_flush = seq;
        let stream = checked(stream, || format!("Stream flush {seq}"))?;
        let appended_through = self
            .streams
            .get(&key(&stream))
            .map_or(0, |progress| progress.issued);
        if let Some(data) = self.replay.unmatched.remove(&seq) {
            // Lookahead found the result before Workflow code issued the command.
            let mut flush = StreamFlushMachine::replaying(seq, stream, appended_through);
            let index = flush.peek(data)?;
            self.replay.ready.insert((index, seq));
            self.flushes.insert(seq, flush);
        } else if held {
            let flush = StreamFlushMachine::replaying(seq, stream, appended_through);
            self.flushes.insert(seq, flush);
            self.held.push(Held::Flush(seq));
        } else {
            self.live_task(&stream, || format!("Stream flush {seq}"))?;
            self.push_flush(&stream, Some(seq));
            let flush = StreamFlushMachine::executing(seq, stream, appended_through);
            self.flushes.insert(seq, flush);
        }
        Ok(())
    }

    /// Pushes a flush for each Stream with an append after its last flush, so the mark of each
    /// Stream moves forward without a `FlushStream`. Called after the commands of each activation.
    pub(crate) fn flush_unflushed(&mut self) {
        let unflushed: Vec<StreamRef> = self
            .streams
            .iter()
            .filter(|(_, progress)| progress.unflushed > 0)
            .map(|((store, id), _)| StreamRef {
                id: id.clone(),
                store: store.clone(),
            })
            .collect();
        for stream in unflushed {
            self.push_flush(&stream, None);
        }
    }

    /// Takes the answer to a pushed flush. A `FlushStream` takes its result, at position
    /// `sub_index` among its activation's results. Returns false if the run pushed no flush with
    /// this id, as for an answer to a run that was evicted and replaced.
    pub(crate) fn answered(&mut self, resolution: StreamResolution, sub_index: u32) -> bool {
        let StreamResolution { flush_id, flushed } = resolution;
        let Some(Unanswered {
            stream,
            covers,
            command,
        }) = self.unanswered.remove(&flush_id)
        else {
            return false;
        };
        let progress = self.streams.entry(stream).or_default();
        if let Some(refused) = &flushed.refusal
            && progress.refusal.is_none()
        {
            progress.refusal = Some(Refusal {
                failure: recorded(refused),
                after: progress.answered.max(progress.recorded),
            });
        }
        progress.answered = covers;
        progress.last_offset = flushed.last_offset.or(progress.last_offset.take());
        // The flush of a dropped result leaves its refusal unreported.
        let Some((seq, flush)) =
            command.and_then(|seq| self.flushes.get_mut(&seq).map(|flush| (seq, flush)))
        else {
            return true;
        };
        let result = match &progress.refusal {
            Some(refusal) => Err(refusal.failure.clone()),
            None => Ok(progress.last_offset.clone().unwrap_or_default()),
        };
        if flush.resolve(result, sub_index) {
            if let Some(refusal) = progress.refusal.take() {
                progress.taken.insert(seq, refusal.after);
            }
            self.done.insert(seq);
        }
        true
    }

    /// The number of live results waiting for the next activation.
    pub(in crate::worker::workflow) fn waiting_results(&self) -> usize {
        self.done.len()
    }

    /// Whether the activation with index `activation` has a `FlushStream` result to deliver.
    pub(in crate::worker::workflow) fn has_jobs(&self, activation: u64) -> bool {
        // A run that stopped its deliveries delivers no result, not even one from History.
        self.work == Work::Running
            && (self.replay.has_due_result(activation) || !self.done.is_empty())
    }

    /// Takes the `FlushStream` results for the activation with index `activation`. The caller
    /// queues each one at its `sub_index`.
    pub(in crate::worker::workflow) fn take_jobs(&mut self, activation: u64) -> Vec<StreamJob> {
        // Other jobs can still cause activations after a command ends the Workflow.
        if self.work != Work::Running {
            return vec![];
        }
        let mut jobs = vec![];
        while self.replay.has_due_result(activation)
            && let Some((index, seq)) = self.replay.ready.pop_first()
        {
            jobs.push(self.deliver(seq, index));
        }
        while let Some(seq) = self.done.pop_first() {
            jobs.push(self.deliver(seq, activation));
        }
        jobs
    }

    /// Takes a marker found during History lookahead and raises the mark that History records for
    /// its Streams. A flush result goes to its flush, which can wait from an earlier Workflow
    /// Task, or waits for the command if Workflow code hasn't issued it yet.
    pub(crate) fn peeked(&mut self, marker: PeekedMarker) -> Result<(), WFMachinesError> {
        let data = match marker {
            PeekedMarker::Append(data) => {
                for settled in data.streams {
                    let progress = self
                        .streams
                        .entry((settled.store, settled.stream_id))
                        .or_default();
                    progress.recorded = progress.recorded.max(settled.appended_through);
                }
                return Ok(());
            }
            PeekedMarker::Flush(data) => data,
        };
        let progress = self
            .streams
            .entry((data.store.clone(), data.stream_id.clone()))
            .or_default();
        progress.recorded = progress.recorded.max(data.appended_through);
        let seq = data.seq;
        if let Some(flush) = self.flushes.get_mut(&seq) {
            let index = flush.peek(data)?;
            self.replay.ready.insert((index, seq));
        } else if seq <= self.last_flush {
            return Err(WFMachinesError::Fatal(format!(
                "History has a result of Stream flush {seq}, which isn't waiting for one"
            )));
        } else if self.replay.unmatched.insert(seq, data).is_some() {
            return Err(WFMachinesError::Fatal(format!(
                "History has two results of Stream flush {seq}"
            )));
        }
        Ok(())
    }

    /// Once replay is over, pushes each held command that History doesn't settle, in command
    /// order, and flushes their Streams.
    pub(crate) fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
        for held in mem::take(&mut self.held) {
            match held {
                Held::Append {
                    seq,
                    stream,
                    bodies,
                    task,
                } => {
                    let recorded = self
                        .streams
                        .get(&key(&stream))
                        .map_or(0, |progress| progress.recorded);
                    if seq > recorded {
                        self.live_task(&stream, || format!("Stream append {seq}"))?;
                        self.push_append(seq, stream, bodies, task);
                    }
                }
                Held::Flush(seq) => {
                    let Some(flush) = self.flushes.get_mut(&seq) else {
                        continue;
                    };
                    if !flush.go_live() {
                        continue;
                    }
                    let stream = flush.stream().clone();
                    self.live_task(&stream, || format!("Stream flush {seq}"))?;
                    self.push_flush(&stream, Some(seq));
                }
            }
        }
        self.flush_unflushed();
        Ok(())
    }

    /// Stops the deliveries when a command ends the Workflow. The flushes in the queues still
    /// keep the completion waiting. A `FlushStream` result that Workflow code hasn't received is
    /// dropped, and a refusal that it reports goes back to its Stream, unreported. It comes before
    /// any refusal that the Stream has, since its answer came first.
    pub(crate) fn end_workflow(&mut self) {
        if self.work != Work::Running {
            return;
        }
        self.work = Work::Ended;
        let mut returned = BTreeSet::new();
        for (seq, flush) in mem::take(&mut self.flushes) {
            let stream = key(flush.stream());
            let progress = self.streams.entry(stream.clone()).or_default();
            let (Some(after), Some(failure)) =
                (progress.taken.remove(&seq), flush.undelivered_refusal())
            else {
                continue;
            };
            if returned.insert(stream) {
                progress.refusal = Some(Refusal {
                    failure: failure.clone(),
                    after,
                });
            }
        }
        self.done.clear();
        self.replay = ReplayResults::default();
        self.held.retain(|held| matches!(held, Held::Append { .. }));
    }

    /// Gives up on the run's Stream work, for a run that is broken or whose Workflow Task failed.
    /// Nothing more is pushed or delivered.
    pub(crate) fn abandon(&mut self) {
        self.work = Work::Abandoned;
        self.held.clear();
        self.flushes.clear();
        self.streams.clear();
        self.unanswered.clear();
        self.items.clear();
        self.done.clear();
        self.replay = ReplayResults::default();
        self.markers.clear();
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        self.work == Work::Abandoned
    }

    /// The number of flushes without an answer, which keep the Workflow Task open as running
    /// Local Activities do.
    pub(crate) fn outstanding(&self) -> usize {
        self.unanswered.len()
    }

    /// Whether the run's Stream work goes on after a completion, so the completion must force
    /// another Workflow Task: a flush is unanswered, Workflow code still waits for a `FlushStream`
    /// result, or an append isn't settled.
    pub(crate) fn needs_next_task(&self) -> bool {
        self.work != Work::Abandoned
            && (!self.unanswered.is_empty()
                || !self.flushes.is_empty()
                || self
                    .streams
                    .values()
                    .any(|progress| progress.issued > progress.mark()))
    }

    /// Whether the command that ends the Workflow waits for the appends before it. No completion
    /// can be reported then, since it would send that command.
    pub(crate) fn last_command_waits(&self) -> bool {
        self.work == Work::Ended && !self.unanswered.is_empty()
    }

    /// The failure of the Workflow Task for a refusal that no delivered `FlushStream` result
    /// reports, if there is one. A normal completion fails with it.
    pub(crate) fn unreported_refusal(&self) -> Option<String> {
        let mut refusals = self
            .streams
            .iter()
            .filter_map(|(stream, progress)| Some((stream, &progress.refusal.as_ref()?.failure)));
        let ((store, id), failure) = refusals.next()?;
        Some(format!(
            "StreamAppendRefused: The Store \"{store}\" refused an append to Stream \"{id}\", and \
             no FlushStream result reported it: {}: {}",
            failure.reason, failure.message
        ))
    }

    /// The index of the first activation with a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        self.replay.ready.first().map(|(at, _)| *at)
    }

    /// Takes the marker data of the results that the last [`Self::take_jobs`] delivered.
    pub(crate) fn take_markers(&mut self) -> Vec<StreamFlushMarkerData> {
        mem::take(&mut self.markers)
    }

    /// Whether a completion needs an append marker: the run has an append above the mark that
    /// History records for its Stream. The completion that ends the Workflow needs none, since no
    /// Workflow Task follows it.
    pub(crate) fn needs_append_marker(&self) -> bool {
        self.work == Work::Running
            && self
                .streams
                .values()
                .any(|progress| progress.issued > progress.recorded)
    }

    /// Takes the append marker of a completion, if it needs one, with the current mark of each
    /// Stream that has an append above its recorded mark. The mark can be unchanged at a
    /// heartbeat. The marker is still written, because without an event in History a replay with
    /// chunking merges the task into the next one and takes its appends for that task's.
    pub(crate) fn take_append_marker(&mut self) -> Option<StreamAppendMarkerData> {
        if !self.needs_append_marker() {
            return None;
        }
        let mut streams = vec![];
        for ((store, id), progress) in &mut self.streams {
            if progress.issued > progress.recorded {
                progress.recorded = progress.mark();
                streams.push(StreamAppendProgress {
                    stream_id: id.clone(),
                    store: store.clone(),
                    appended_through: progress.recorded,
                });
            }
        }
        Some(StreamAppendMarkerData { streams })
    }

    /// Called when the run closes its queues, after a completion with no unanswered flush. A
    /// `FlushStream` after that returns no offset until a Record is written again.
    pub(crate) fn queues_closed(&mut self) {
        for progress in self.streams.values_mut() {
            progress.last_offset = None;
        }
    }

    pub(crate) fn take_items(&mut self) -> Vec<StreamItem> {
        mem::take(&mut self.items)
    }

    fn push_append(
        &mut self,
        seq: u32,
        stream: StreamRef,
        bodies: Vec<Payload>,
        task: WorkflowTask,
    ) {
        let producer = Producer {
            kind: Some(Kind::Workflow(WorkflowProducer {
                workflow_task_id: task.workflow_task_id,
                attempt: Some(task.attempt),
                ..self.producer.clone()
            })),
        };
        let attempt: String = attempt_key(producer.kind.as_ref())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let request_id = format!("{}/{attempt}/{seq}", self.producer.run_id);
        let request = AppendRecordsRequest {
            stream_id: stream.id.clone(),
            producer: Some(producer),
            records: bodies
                .into_iter()
                .map(|body| AppendRecord { body: Some(body) })
                .collect(),
        };
        let progress = self.streams.entry(key(&stream)).or_default();
        progress.pushed = seq;
        progress.unflushed += 1;
        let flush = progress.unflushed >= APPENDS_PER_FLUSH;
        self.items.push(StreamItem::Append {
            stream: stream.clone(),
            request,
            request_id,
        });
        if flush {
            self.push_flush(&stream, None);
        }
    }

    fn push_flush(&mut self, stream: &StreamRef, command: Option<u32>) {
        let flush_id = FLUSH_IDS.fetch_add(1, Ordering::Relaxed);
        let stream_key = key(stream);
        let progress = self.streams.entry(stream_key.clone()).or_default();
        progress.unflushed = 0;
        let unanswered = Unanswered {
            stream: stream_key,
            covers: progress.pushed,
            command,
        };
        self.unanswered.insert(flush_id, unanswered);
        self.items.push(StreamItem::Flush {
            stream: stream.clone(),
            flush_id,
        });
    }

    /// The Workflow Task that a live command writes as. A run only goes live during a Workflow
    /// Task, so a run with none has a bug, which should fail a Workflow Task and not the Worker.
    /// Also fails if the Worker has no runtime for the Store.
    fn live_task(
        &self,
        stream: &StreamRef,
        command: impl Fn() -> String,
    ) -> Result<WorkflowTask, WFMachinesError> {
        let task = self.task.task().ok_or_else(|| {
            WFMachinesError::Fatal(format!("{} went live with no Workflow Task", command()))
        })?;
        self.runtimes.check_store(stream)?;
        Ok(task)
    }

    fn deliver(&mut self, seq: u32, index: u64) -> StreamJob {
        let flush = self
            .flushes
            .remove(&seq)
            .expect("A ready flush has a machine");
        let (job, sub_index, data) = flush.deliver(index);
        let progress = self
            .streams
            .entry((data.store.clone(), data.stream_id.clone()))
            .or_default();
        // Delivering a refusal settles the appends that it covers.
        progress.taken.remove(&seq);
        progress.recorded = progress.recorded.max(data.appended_through);
        self.markers.push(data);
        StreamJob {
            sub_index,
            job: job.into(),
        }
    }
}

/// Returns the Stream of a command, which needs one with a valid id.
fn checked(
    stream: Option<StreamRef>,
    command: impl Fn() -> String,
) -> Result<StreamRef, WFMachinesError> {
    let stream =
        stream.ok_or_else(|| WFMachinesError::Fatal(format!("{} has no Stream", command())))?;
    validate_stream_id(&stream.id).map_err(|error| {
        WFMachinesError::Fatal(format!("{} is invalid: {}", command(), error.message))
    })?;
    Ok(stream)
}

fn key(stream: &StreamRef) -> StreamKey {
    (stream.store.clone(), stream.id.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::stream_store::MemoryStore;
    use std::sync::Arc;
    use temporalio_common::protos::temporal::api::stream::v1::WorkflowTaskAttempt;
    use temporalio_streams::{StreamRuntime, record::StoreLimits};

    // A long activation pushes an implicit flush after every 256 appends to one Stream, so the
    // answers move the mark forward before the activation ends.
    #[test]
    fn an_activation_flushes_a_stream_after_every_256_appends() {
        let store = Arc::new(MemoryStore::default());
        let runtime = Arc::new(StreamRuntime::new(store, StoreLimits::default()));
        let runtimes = StreamRuntimes::new([(String::new(), runtime)]).unwrap();
        let mut state = WorkflowStreamState::new("n", "w", "r", runtimes);
        state.set_task(TaskState::Open(WorkflowTask {
            workflow_task_id: 0,
            attempt: WorkflowTaskAttempt {
                started_event_id: 3,
                attempt: 1,
                started_time: None,
            },
        }));
        for seq in 1..=600 {
            let append = AppendToStream {
                seq,
                stream: Some(StreamRef {
                    id: "s".to_string(),
                    store: String::new(),
                }),
                bodies: vec![Payload::default()],
            };
            state.append(append, false).unwrap();
        }
        state.flush_unflushed();
        let (mut appends, mut flushed_after) = (0, vec![]);
        for item in state.take_items() {
            match item {
                StreamItem::Append { .. } => appends += 1,
                StreamItem::Flush { .. } => flushed_after.push(appends),
            }
        }
        assert_eq!(flushed_after, [256, 512, 600]);
    }
}
