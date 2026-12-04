//! Runs the Stream calls of Workflow code against a Stream Store. A call runs while its Workflow
//! Task is open, as a Local Activity does, and its result comes back to the run as a local input.
//!
//! `calls` decides what runs and which activation gets each result, `manager` makes the Store
//! calls, and `marker` encodes the History marker that records the results.

mod calls;
mod digest;
pub(super) mod manager;
pub(super) mod marker;
mod read;
mod replay;
#[cfg(test)]
mod test_store;

pub(in crate::worker::workflow) use calls::{Place, StreamJob, WorkflowStreamState};
pub(crate) use calls::{is_stream_replay_failure, set_replay_failure_type};
pub(in crate::worker::workflow) use manager::Request as StreamRequest;
pub(crate) use manager::{StreamManager, StreamResolution};
#[cfg(test)]
pub(crate) use marker::peeked_read_marker;
pub(crate) use marker::{PeekedMarker, is_stream_marker, marker_details, peeked_marker};
pub(super) use replay::StreamRecordsReq;
pub(crate) use replay::{MarkerReads, ReplayReader, ReplayReads};
#[cfg(test)]
pub(crate) use {digest::digest, read::record_bytes};

use crate::{
    WorkerConfig,
    worker::workflow::{
        LocalResolution, LocalResolutionMsg, RunBasics, WFMachinesError,
        WFT_HEARTBEAT_TIMEOUT_FRACTION, WorkflowTaskInfo,
        workflow_stream::{LocalInput, LocalInputs},
    },
};
use futures_util::future::{AbortHandle, AbortRegistration, Abortable};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use temporalio_common::protos::{
    coresdk::external_data::StreamAppendOrigin, temporal::api::stream::v1::WorkflowTaskAttempt,
};
use temporalio_streams::{StreamRuntime, proto::sdk::StreamRef};
use tokio::{runtime::Handle, sync::mpsc::UnboundedSender};
use tracing::Span;

/// The maximum size of the Records that one Workflow Task gives Workflow code from all of its
/// reads.
const MAX_TASK_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// The maximum size of a part of the Records that a replay reads again, by the bytes that History
/// recorded. One marker over it still makes a separate part.
const MAX_REPLAY_PART_BYTES: usize = MAX_TASK_RECORD_BYTES;

// The first task of a replay peeks each marker of a completion, so a part smaller than the
// Records of one task can leave a peeked marker with no Records.
const _: () = assert!(MAX_REPLAY_PART_BYTES >= MAX_TASK_RECORD_BYTES);

/// The maximum number of Records in the page of a read whose command has no `max_records`.
const DEFAULT_PAGE_RECORDS: i32 = 256;

/// The maximum size of the Records in the page of a read whose command has no `max_bytes`.
const DEFAULT_PAGE_BYTES: i64 = 4 * 1024 * 1024;

/// How long a check waits for the Store. A check is the one Store call with no wait that a read
/// gets before a completion stops it, and each read after the read limit. It holds the task, so it
/// is short.
const READ_CHECK_DEADLINE: Duration = Duration::from_secs(1);

/// The number of read results after which a Workflow Task starts no new read. A read that runs
/// still gives its result. A read that the budget keeps back starts when the next task opens, and
/// Core asks for that task immediately.
const MAX_TASK_READ_RESULTS: usize = 256;

/// How long a replay goes on trying a Store after its first try of that Store fails, each time it
/// reads a part of the Records of History. No try or wait goes past that time. The first try can
/// take `try_deadline` to fail, so the two together must stay under the Workflow Task timeout.
const REPLAY_RETRY_BOUND: Duration = Duration::from_secs(3);

/// The maximum number of read entries whose Records a replay reads at the same time.
const REPLAY_CONCURRENCY: usize = 8;

/// Limit simultaneous replay reads across runs. Each part uses recorded byte counts.
const REPLAY_READ_RUNS: usize = 4;

/// The share of the time to a deadline that a read uses. The rest leaves room for the answer of a
/// Store that answers at the end of its wait, before the deadline.
pub(in crate::worker::workflow) const READ_WAIT_SHARE: f32 = 0.9;

/// The maximum length of a Store name, in bytes. Each marker in History holds the Store name of
/// its call, and the bound keeps the marker small. A call with a longer name fails its Workflow
/// Task. A Worker with a longer runtime name doesn't start, so the user finds out before any call.
const MAX_STORE_NAME_BYTES: usize = 4096;

// A queued timeout must not expire a task in a replacement instance of the same run.
static READ_LIMIT_IDS: AtomicU64 = AtomicU64::new(0);

/// A Worker's Stream runtimes, keyed by the name of the Store that each one serves, and the
/// settings of its Stream calls. A live call with no Store name uses the runtime under the empty
/// name, or the only runtime if there's just one.
#[derive(Clone, Debug, Default)]
pub struct StreamRuntimes {
    runtimes: Arc<HashMap<String, Arc<StreamRuntime>>>,
    /// The retry settings of the Stream calls.
    pub settings: StreamSettings,
}

impl StreamRuntimes {
    /// Creates the runtimes, keyed by Store name, with the default settings. Give each runtime one
    /// name, or the Worker won't start.
    pub fn new(runtimes: impl IntoIterator<Item = (String, Arc<StreamRuntime>)>) -> Self {
        Self {
            runtimes: Arc::new(runtimes.into_iter().collect()),
            settings: StreamSettings::default(),
        }
    }

    pub(crate) fn get(&self, store: &str) -> Option<&Arc<StreamRuntime>> {
        self.runtimes.get(store)
    }

    /// Returns the name of the Store that serves `stream`. A ref with no Store name uses the
    /// runtime under the empty name. If the Worker has none, it uses the only runtime.
    pub(crate) fn store_of(&self, stream: &StreamRef) -> Result<String, WFMachinesError> {
        let runtimes = &self.runtimes;
        let store = if !stream.store.is_empty() || runtimes.contains_key("") {
            &stream.store
        } else if let (1, Some(only)) = (runtimes.len(), runtimes.keys().next()) {
            only
        } else {
            return Err(WFMachinesError::Stream(format!(
                "A Stream call with no Store name needs a Stream runtime under the empty name or \
                 exactly one Stream runtime, and this Worker has {}",
                runtimes.len()
            )));
        };
        if !runtimes.contains_key(store) {
            return Err(WFMachinesError::Stream(format!(
                "This Worker has no Stream runtime for the Store `{store}`"
            )));
        }
        Ok(store.clone())
    }

    /// Both the config builder and the Worker call this, because a caller can change the config
    /// after the builder checked it.
    pub(crate) fn check(&self) -> Result<(), String> {
        let longest = self.runtimes.keys().map(String::len).max().unwrap_or(0);
        if longest > MAX_STORE_NAME_BYTES {
            return Err(format!(
                "The Store name of a Stream runtime has {longest} bytes, more than \
                 {MAX_STORE_NAME_BYTES}"
            ));
        }
        // Core orders the appends of a Stream per Store name, so a runtime under two names could
        // get two appends to one Stream out of order. Sort the names, so the error names the same
        // pair for any order of the map.
        let mut runtimes: Vec<_> = self.runtimes.iter().collect();
        runtimes.sort_unstable_by_key(|(name, _)| *name);
        let mut first_names = HashMap::with_capacity(runtimes.len());
        for (name, runtime) in runtimes {
            if let Some(first) = first_names.insert(Arc::as_ptr(runtime), name) {
                let first = if first.is_empty() {
                    "the empty name".to_string()
                } else {
                    format!("`{first}`")
                };
                return Err(format!(
                    "The Stream runtime for Store `{name}` is also registered under {first}. \
                     Register each runtime under one name."
                ));
            }
        }
        self.settings.check()
    }
}

/// The settings of a Worker's Stream calls. A call tries again when the Store reports
/// [`AnyReason::StoreUnavailable`](temporalio_streams::AnyReason::StoreUnavailable), or gives no
/// answer within `try_deadline`. If an append still waits to try again at the heartbeat of its
/// Workflow Task, completing the task would force a new one, which only adds events to History
/// while the Store stays down. So Core fails the task instead, and the server retries it later.
/// A read that waits to try again at the read limit, at the completion or at the heartbeat of its
/// task fails the task too, and so does a check that fails. A replay read tries again for at most
/// 3 s after its first failed try. SDKs keep the defaults, and only tests change them. A Worker
/// with a setting that isn't valid fails to start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamSettings {
    /// The wait after the first failed try, 100 ms by default. Each later wait doubles. Core picks
    /// the actual wait at random within 20 % of it, so calls that failed together don't all retry
    /// together. It must be more than 0 and at most `retry_max_interval`.
    pub(crate) retry_initial_interval: Duration,
    /// The maximum wait between two tries before its random part, 2 s by default.
    pub(crate) retry_max_interval: Duration,
    /// How long one try waits for the Store, 5 s by default. A read's try also waits as long as the
    /// read asks the Store to wait. It must be more than 0. A replay tries a Store again for 3 s
    /// after its first failed try, so that and `try_deadline` together must stay under the
    /// Workflow Task timeout.
    pub(crate) try_deadline: Duration,
    /// How long the reads of a Workflow Task can wait, from the start of the task or the end of its
    /// replay. With `None` it's half the Workflow Task timeout. The read limit is always before the
    /// heartbeat of the task, so a read alone never makes Core send a heartbeat. At the limit a
    /// read with a wait gives a page with no Record, and a read with no wait goes on, but holds the
    /// task no longer.
    pub read_time: Option<Duration>,
    /// The bound that a test sets in place of [`MAX_TASK_RECORD_BYTES`].
    #[cfg(test)]
    pub(crate) max_task_record_bytes: usize,
    /// The bound that a test sets in place of [`READ_CHECK_DEADLINE`].
    #[cfg(test)]
    pub(crate) read_check_deadline: Duration,
    /// The bound that a test sets in place of [`MAX_TASK_READ_RESULTS`].
    #[cfg(test)]
    pub(crate) max_task_read_results: usize,
    /// The bound that a test sets in place of [`REPLAY_RETRY_BOUND`]. Zero is one try.
    #[cfg(test)]
    pub(crate) replay_retry_bound: Duration,
    /// The bound that a test sets in place of [`REPLAY_CONCURRENCY`].
    #[cfg(test)]
    pub(crate) replay_concurrency: usize,
    /// The bound that a test sets in place of [`REPLAY_READ_RUNS`].
    #[cfg(test)]
    pub(crate) replay_read_runs: usize,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self {
            retry_initial_interval: Duration::from_millis(100),
            retry_max_interval: Duration::from_secs(2),
            try_deadline: Duration::from_secs(5),
            read_time: None,
            #[cfg(test)]
            max_task_record_bytes: MAX_TASK_RECORD_BYTES,
            #[cfg(test)]
            read_check_deadline: READ_CHECK_DEADLINE,
            #[cfg(test)]
            max_task_read_results: MAX_TASK_READ_RESULTS,
            #[cfg(test)]
            replay_retry_bound: REPLAY_RETRY_BOUND,
            #[cfg(test)]
            replay_concurrency: REPLAY_CONCURRENCY,
            #[cfg(test)]
            replay_read_runs: REPLAY_READ_RUNS,
        }
    }
}

impl StreamSettings {
    /// Refuses a zero first wait, which would retry in a tight loop, and a first wait above the
    /// maximum. Also refuses a zero deadline, which would end each try before the Store can answer.
    pub(crate) fn check(&self) -> Result<(), String> {
        let first = self.retry_initial_interval;
        if first.is_zero() || first > self.retry_max_interval {
            return Err(
                "The Stream setting `retry_initial_interval` must be more than 0 and at most \
                 `retry_max_interval`"
                    .to_string(),
            );
        }
        let zeros = [
            ("try_deadline", self.try_deadline.is_zero()),
            (
                "read_time",
                self.read_time.is_some_and(|time| time.is_zero()),
            ),
        ];
        if let Some((setting, _)) = zeros.iter().find(|(_, zero)| *zero) {
            return Err(format!(
                "The Stream setting `{setting}` must be more than 0"
            ));
        }
        Ok(())
    }

    pub(crate) fn max_task_record_bytes(&self) -> usize {
        #[cfg(test)]
        let max = self.max_task_record_bytes;
        #[cfg(not(test))]
        let max = MAX_TASK_RECORD_BYTES;
        max
    }

    pub(crate) fn max_replay_part_bytes(&self) -> usize {
        #[cfg(test)]
        let max = self.max_task_record_bytes;
        #[cfg(not(test))]
        let max = MAX_REPLAY_PART_BYTES;
        max
    }

    pub(crate) fn read_check_deadline(&self) -> Duration {
        #[cfg(test)]
        let deadline = self.read_check_deadline;
        #[cfg(not(test))]
        let deadline = READ_CHECK_DEADLINE;
        deadline
    }

    pub(crate) fn max_task_read_results(&self) -> usize {
        #[cfg(test)]
        let max = self.max_task_read_results;
        #[cfg(not(test))]
        let max = MAX_TASK_READ_RESULTS;
        max
    }

    pub(crate) fn replay_retry_bound(&self) -> Duration {
        #[cfg(test)]
        let bound = self.replay_retry_bound;
        #[cfg(not(test))]
        let bound = REPLAY_RETRY_BOUND;
        bound
    }

    pub(crate) fn replay_concurrency(&self) -> usize {
        #[cfg(test)]
        let max = self.replay_concurrency;
        #[cfg(not(test))]
        let max = REPLAY_CONCURRENCY;
        max
    }

    pub(crate) fn replay_read_runs(&self) -> usize {
        #[cfg(test)]
        let max = self.replay_read_runs;
        #[cfg(not(test))]
        let max = REPLAY_READ_RUNS;
        max
    }
}

#[cfg(any(feature = "test-utilities", test))]
impl StreamSettings {
    /// Sets how long one try waits for the Store.
    pub fn set_try_deadline(&mut self, try_deadline: Duration) {
        self.try_deadline = try_deadline;
    }

    /// Sets the wait after the first failed try and the maximum wait between two tries.
    pub fn set_retry_intervals(&mut self, initial: Duration, max: Duration) {
        self.retry_initial_interval = initial;
        self.retry_max_interval = max;
    }
}

/// A Workflow Task attempt, as the Producer of an append identifies it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct WorkflowTask {
    /// The started event id of the last completed Workflow Task. Each attempt of a task has the
    /// same one, so all the attempts write as one Producer.
    pub(super) workflow_task_id: i64,
    pub(super) attempt: WorkflowTaskAttempt,
}

/// The state of the run's current Workflow Task, as its Stream calls see it.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) enum TaskState {
    /// The run has no task, so no call starts and Workflow code gets no result.
    #[default]
    NoTask,
    /// Calls start, and each new call writes with this task's attempt.
    Open(WorkflowTask),
    /// The run completes the task as soon as it can. Until the next task, no call starts and
    /// Workflow code gets no live result.
    Completing(WorkflowTask),
}

impl TaskState {
    fn is_open(&self) -> bool {
        matches!(self, TaskState::Open(_))
    }

    fn task(&self) -> Option<WorkflowTask> {
        match self {
            TaskState::Open(task) | TaskState::Completing(task) => Some(*task),
            TaskState::NoTask => None,
        }
    }
}

/// A Worker's Stream manager, with the local input channel that it and the heartbeat timer send to.
pub(super) struct Streams {
    manager: StreamManager,
    local_tx: UnboundedSender<LocalInput>,
}

impl Streams {
    /// Creates the manager, which runs calls on the caller's (the Worker's) runtime.
    pub(super) fn new(config: &WorkerConfig, local_tx: UnboundedSender<LocalInput>) -> Self {
        let results = local_tx.clone();
        let sink = move |run_id, resolution| {
            let input = LocalInputs::LocalResolution(LocalResolutionMsg {
                run_id,
                res: LocalResolution::Stream(resolution),
            });
            let span = Span::current();
            let _ = results.send(LocalInput { input, span });
        };
        Self {
            manager: StreamManager::new(config.stream_runtimes.clone(), Handle::current(), sink),
            local_tx,
        }
    }
}

/// A Worker's Stream manager, scoped to one run.
pub(super) struct RunStreams {
    streams: Arc<Streams>,
    run_id: String,
}

impl RunStreams {
    pub(super) fn new(streams: Arc<Streams>, basics: &RunBasics) -> Self {
        Self {
            streams,
            run_id: basics.run_id.clone(),
        }
    }

    pub(super) fn dispatch(&self, requests: Vec<StreamRequest>) {
        if !requests.is_empty() {
            self.streams.manager.dispatch(&self.run_id, requests);
        }
    }

    /// Stops the run's calls in the manager. The machines keep their state.
    pub(super) fn cancel(&self) {
        self.streams.manager.cancel_run(&self.run_id);
    }

    /// Returns the failure of the run's call that waits to retry after an outage.
    pub(super) fn outage(&self) -> Option<String> {
        self.streams.manager.outage(&self.run_id)
    }

    pub(super) fn check_read_tasks(&self) -> Result<(), WFMachinesError> {
        self.streams.manager.check_read_tasks(&self.run_id)
    }

    /// Sends the read limit of the task in hand to the run when the limit comes, once per task. It
    /// must be called on the thread of the runs.
    pub(super) fn read_limit_at(&self, limit: &mut ReadLimit) {
        let Some(at) = limit.at.filter(|_| limit.timer.is_none() && !limit.passed) else {
            return;
        };
        let (abort, registration) = AbortHandle::new_pair();
        limit.timer = Some(abort);
        limit.generation = READ_LIMIT_IDS.fetch_add(1, Ordering::Relaxed);
        let (run_id, generation) = (self.run_id.clone(), limit.generation);
        let local_tx = self.streams.local_tx.clone();
        let span = Span::current();
        let timer = async move {
            tokio::time::sleep_until(at.into()).await;
            let input = LocalInputs::ReadLimit(run_id, generation);
            let _ = local_tx.send(LocalInput { input, span });
        };
        tokio::spawn(Abortable::new(timer, registration));
    }

    /// Sends the run a heartbeat timeout at `deadline`. A Worker with no Local Activity manager
    /// uses this to run the timer. Call it on the thread of the runs.
    pub(super) fn heartbeat_at(&self, deadline: Instant, abort: AbortRegistration) {
        let run_id = self.run_id.clone();
        let local_tx = self.streams.local_tx.clone();
        let span = Span::current();
        let timer = async move {
            tokio::time::sleep_until(deadline.into()).await;
            let input = LocalInputs::HeartbeatTimeout(run_id);
            let _ = local_tx.send(LocalInput { input, span });
        };
        // The timer runs on the thread of the runs, so a timer that the run aborted sends nothing.
        // A timeout that it sent before the abort arrives before the run's next task.
        tokio::spawn(Abortable::new(timer, abort));
    }
}

/// The read limit of the task in hand. After it, each new read of the task is a check, and only a
/// check holds the task.
#[derive(Debug, Default)]
pub(super) struct ReadLimit {
    /// `None` until the run knows the Workflow Task timeout.
    at: Option<Instant>,
    generation: u64,
    timer: Option<AbortHandle>,
    /// True once the limit came. A read that goes on after it doesn't start the timer again.
    passed: bool,
}

impl ReadLimit {
    /// Gives the limit to a task that Core got at `start`, with the Workflow Task timeout
    /// `timeout`, if it has none. The caller sets it once the run is live, since a replay reads
    /// nothing from its task's read time.
    pub(super) fn set(&mut self, settings: &StreamSettings, start: Instant, timeout: Duration) {
        // The limit leaves time for the results of the reads before the heartbeat point.
        let latest = timeout.mul_f32(WFT_HEARTBEAT_TIMEOUT_FRACTION * READ_WAIT_SHARE);
        let time = settings.read_time.unwrap_or(timeout / 2);
        self.at
            .get_or_insert_with(|| (Instant::now() + time).min(start + latest));
    }

    pub(super) fn left(&self) -> Duration {
        (self.at).map_or(Duration::ZERO, |at| {
            at.saturating_duration_since(Instant::now())
        })
    }

    pub(super) fn reset(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
        self.at = None;
        self.passed = false;
    }

    pub(super) fn expires(&mut self, generation: u64) -> bool {
        if generation != self.generation || self.timer.take().is_none() {
            return false;
        }
        self.passed = true;
        true
    }
}

impl Drop for ReadLimit {
    fn drop(&mut self) {
        self.reset();
    }
}

impl From<&WorkflowTaskInfo> for WorkflowTask {
    fn from(info: &WorkflowTaskInfo) -> Self {
        Self {
            // An attempt that fails or times out doesn't change the last completed Workflow Task.
            workflow_task_id: info.previous_started_event_id,
            attempt: WorkflowTaskAttempt {
                started_event_id: info.started_event_id,
                attempt: i32::try_from(info.attempt).unwrap_or(i32::MAX),
                started_time: info.started_time.map(Into::into),
            },
        }
    }
}

impl From<StreamAppendOrigin> for WorkflowTask {
    fn from(origin: StreamAppendOrigin) -> Self {
        Self {
            workflow_task_id: origin.workflow_task_id,
            attempt: WorkflowTaskAttempt {
                started_event_id: origin.started_event_id,
                attempt: origin.attempt,
                started_time: origin.started_time,
            },
        }
    }
}

impl From<WorkflowTask> for StreamAppendOrigin {
    fn from(task: WorkflowTask) -> Self {
        Self {
            workflow_task_id: task.workflow_task_id,
            started_event_id: task.attempt.started_event_id,
            attempt: task.attempt.attempt,
            started_time: task.attempt.started_time,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        test_store::{Fault, Model, ModelStore},
        *,
    };
    use crate::{
        abstractions::tests::fixed_size_permit_dealer,
        replay::TestHistoryBuilder,
        test_help::{ResponseType, hist_to_poll_resp, stream_store::MemoryStore},
        worker::{
            client::mocks::mock_worker_client,
            workflow::{
                PermittedWFT,
                history_update::HistoryPaginator,
                wft_extraction::{HistfetchRC, WFTExtractor, WFTExtractorOutput},
            },
        },
    };
    use futures_util::{FutureExt, StreamExt, stream};
    use temporalio_common::protos::{
        constants::STREAM_READ_MARKER_NAME,
        coresdk::{
            WorkflowSlotInfo,
            external_data::{
                StreamReadMarkerData, StreamReadPage, StreamReadResult, stream_read_result,
            },
        },
        temporal::api::history::v1::MarkerRecordedEventAttributes,
    };
    use temporalio_streams::record::StoreLimits;
    use tokio::sync::{
        Notify,
        mpsc::{UnboundedReceiver, unbounded_channel},
    };

    fn timer_run() -> (RunStreams, UnboundedReceiver<LocalInput>) {
        let (local_tx, local_rx) = unbounded_channel();
        let streams = Arc::new(Streams {
            manager: StreamManager::new(StreamRuntimes::default(), Handle::current(), |_, _| {}),
            local_tx,
        });
        (
            RunStreams {
                streams,
                run_id: "run".to_string(),
            },
            local_rx,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_read_limit_cancels_its_timer() {
        let (run, mut inputs) = timer_run();
        let mut limit = ReadLimit {
            at: Some((tokio::time::Instant::now() + Duration::from_secs(1)).into_std()),
            generation: 0,
            timer: None,
            passed: false,
        };
        run.read_limit_at(&mut limit);
        tokio::task::yield_now().await;
        drop(limit);
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(inputs.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn queued_read_limit_does_not_expire_a_replacement_run() {
        let (old_run, mut inputs) = timer_run();
        let mut old_limit = ReadLimit {
            at: Some(tokio::time::Instant::now().into_std()),
            generation: 0,
            timer: None,
            passed: false,
        };
        old_run.read_limit_at(&mut old_limit);
        let queued = inputs.recv().await.unwrap();
        let replacement = RunStreams {
            streams: old_run.streams.clone(),
            run_id: old_run.run_id.clone(),
        };
        drop(old_limit);
        drop(old_run);
        let mut limit = ReadLimit {
            at: Some((tokio::time::Instant::now() + Duration::from_secs(1)).into_std()),
            generation: 0,
            timer: None,
            passed: false,
        };
        replacement.read_limit_at(&mut limit);
        let LocalInputs::ReadLimit(run_id, generation) = queued.input else {
            panic!("Expected a read limit");
        };
        assert_eq!(run_id, replacement.run_id);
        assert!(!limit.expires(generation));
        let LocalInputs::ReadLimit(_, generation) = inputs.recv().await.unwrap().input else {
            panic!("Expected the replacement read limit");
        };
        assert!(limit.expires(generation));
    }

    #[rstest::rstest]
    #[case::drop_extractor(false)]
    #[case::store_panic(true)]
    #[tokio::test(start_paused = true)]
    async fn outstanding_replay_read_at_shutdown(#[case] store_panics: bool) {
        let started = Arc::new(Notify::new());
        let notify = started.clone();
        let store = Arc::new(ModelStore::new(Model::new(0, vec![], move |_, _| {
            notify.notify_one();
            assert!(!store_panics, "test Store panic");
            Some(Fault::Silent)
        })));
        let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
        let reader = ReplayReader::new(StreamRuntimes::new([("mem".to_string(), runtime)]));
        let data = StreamReadMarkerData {
            reads: vec![StreamReadResult {
                seq: 1,
                stream_id: "stream".to_string(),
                store: "mem".to_string(),
                activation_index: 1,
                result: Some(stream_read_result::Result::Page(StreamReadPage {
                    record_count: 1,
                    digest: vec![1; 17],
                    record_bytes: 32,
                    ..Default::default()
                })),
                ..Default::default()
            }],
        };
        let mut history = TestHistoryBuilder::default();
        history.add_wfe_started_with_wft_timeout(Duration::from_secs(10));
        history.add_full_wf_task();
        history.add(MarkerRecordedEventAttributes {
            marker_name: STREAM_READ_MARKER_NAME.to_string(),
            details: marker_details(&data).unwrap(),
            workflow_task_completed_event_id: history.current_event_id(),
            ..Default::default()
        });
        history.add_workflow_task_scheduled_and_started();
        let poll = hist_to_poll_resp(&history, "workflow", ResponseType::AllHistory).resp;
        let client = Arc::new(mock_worker_client());
        let (mut paginator, work) =
            HistoryPaginator::from_poll(poll.try_into().unwrap(), client.clone())
                .await
                .unwrap();
        paginator.stream_reader = Some(reader);
        let token = work.task_token.clone();
        let permit =
            fixed_size_permit_dealer(1)
                .acquire_owned()
                .await
                .into_used(WorkflowSlotInfo {
                    workflow_type: work.workflow_type.clone(),
                    is_sticky: false,
                });
        let rc = Arc::new(HistfetchRC {});
        let request = StreamRecordsReq::NewRun(
            Box::new(PermittedWFT {
                paginator,
                work,
                permit,
            }),
            rc.clone(),
        );
        let mut extractor = Box::pin(WFTExtractor::build(
            client,
            1,
            stream::pending(),
            stream::pending(),
            stream::iter([request]),
            1,
        ));
        assert!(extractor.next().now_or_never().is_none());
        started.notified().await;
        if store_panics {
            // Shutdown can run before the extractor delivers the Store panic.
            assert!(
                Arc::strong_count(&rc) > 1,
                "Shutdown lost the pending fetch"
            );
            let Some(Ok(WFTExtractorOutput::FailedFetch {
                auto_reply_fail: Some(info),
                ..
            })) = extractor.next().await
            else {
                panic!("Expected a failure of the replaying task");
            };
            assert_eq!(info.task_token, token);
            assert_eq!(Arc::strong_count(&rc), 1);
        } else {
            assert_eq!(store.model.lock().reading.0, 1);
            drop(extractor);
            tokio::task::yield_now().await;
            assert_eq!(store.model.lock().reading.0, 0);
        }
    }

    #[test]
    fn store_of_gives_the_store_that_serves_a_ref() {
        let store_of = |names: &[&str], store: &str| {
            let runtimes = StreamRuntimes::new(names.iter().map(|name| {
                let store = Arc::new(MemoryStore::default());
                let runtime = StreamRuntime::new(store, StoreLimits::default());
                (name.to_string(), Arc::new(runtime))
            }));
            let stream = StreamRef {
                id: "s".to_string(),
                store: store.to_string(),
            };
            runtimes.store_of(&stream)
        };
        let no_default = |count: usize| {
            Err(WFMachinesError::Stream(format!(
                "A Stream call with no Store name needs a Stream runtime under the empty name or \
                 exactly one Stream runtime, and this Worker has {count}"
            )))
        };
        let missing = Err(WFMachinesError::Stream(
            "This Worker has no Stream runtime for the Store `mem`".to_string(),
        ));
        let cases = [
            (&[][..], "", no_default(0)),
            (&["mem", "other"][..], "", no_default(2)),
            (&["mem"][..], "", Ok("mem".to_string())),
            (&["", "mem"][..], "", Ok(String::new())),
            (&["mem", "other"][..], "mem", Ok("mem".to_string())),
            (&["", "other"][..], "mem", missing),
        ];
        for (names, store, expected) in cases {
            assert_eq!(store_of(names, store), expected, "{names:?}, {store:?}");
        }
    }

    #[test]
    fn the_check_refuses_a_store_name_over_4096_bytes() {
        let check = |names: &[String]| {
            let runtimes = StreamRuntimes::new(names.iter().map(|name| {
                let store = Arc::new(MemoryStore::default());
                let runtime = StreamRuntime::new(store, StoreLimits::default());
                (name.clone(), Arc::new(runtime))
            }));
            runtimes.check()
        };
        let too_long = |bytes: usize| {
            Err(format!(
                "The Store name of a Stream runtime has {bytes} bytes, more than 4096"
            ))
        };
        assert_eq!(check(&["x".repeat(4096), String::new()]), Ok(()));
        // The bound is in bytes, as in a marker, so 2049 two-byte characters are over it.
        assert_eq!(check(&["é".repeat(2049)]), too_long(4098));
        let names = ["x".repeat(4097), "x".repeat(5000), "mem".to_string()];
        assert_eq!(check(&names), too_long(5000));
    }

    #[test]
    fn the_check_refuses_one_runtime_under_two_names() {
        let runtime = || {
            let store = Arc::new(MemoryStore::default());
            Arc::new(StreamRuntime::new(store, StoreLimits::default()))
        };
        let check = |runtimes: &[(&str, &Arc<StreamRuntime>)]| {
            let runtimes = runtimes.iter();
            StreamRuntimes::new(
                runtimes.map(|&(name, runtime)| (name.to_string(), runtime.clone())),
            )
            .check()
        };
        let (mem, other) = (runtime(), runtime());
        assert_eq!(check(&[("", &mem), ("other", &other)]), Ok(()));
        assert_eq!(
            check(&[("mem", &mem), ("", &mem), ("other", &other)]),
            Err(
                "The Stream runtime for Store `mem` is also registered under the empty name. \
                 Register each runtime under one name."
                    .to_string()
            )
        );
        // The check sorts the names, so the message is the same for any order of the map.
        assert_eq!(
            check(&[("c", &mem), ("b", &other), ("a", &mem), ("d", &other)]),
            Err(
                "The Stream runtime for Store `c` is also registered under `a`. Register each \
                 runtime under one name."
                    .to_string()
            )
        );
    }

    #[test]
    fn the_settings_check_refuses_each_value_out_of_its_bounds() {
        let settings = StreamSettings::default();
        assert_eq!(settings.check(), Ok(()));
        let first_at_max = StreamSettings {
            retry_initial_interval: settings.retry_max_interval,
            ..settings
        };
        assert_eq!(first_at_max.check(), Ok(()));
        let retry = Err(
            "The Stream setting `retry_initial_interval` must be more than 0 and at most \
             `retry_max_interval`"
                .to_string(),
        );
        let zero_first = StreamSettings {
            retry_initial_interval: Duration::ZERO,
            ..settings
        };
        assert_eq!(zero_first.check(), retry);
        let first_above_max = StreamSettings {
            retry_initial_interval: settings.retry_max_interval + Duration::from_millis(1),
            ..settings
        };
        assert_eq!(first_above_max.check(), retry);
        let zeros = [
            (
                "try_deadline",
                StreamSettings {
                    try_deadline: Duration::ZERO,
                    ..settings
                },
            ),
            (
                "read_time",
                StreamSettings {
                    read_time: Some(Duration::ZERO),
                    ..settings
                },
            ),
        ];
        for (setting, zero) in zeros {
            assert_eq!(
                zero.check(),
                Err(format!(
                    "The Stream setting `{setting}` must be more than 0"
                ))
            );
        }
    }
}
