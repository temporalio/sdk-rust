//! Stream calls made by Workflow code. Like a Local Activity, a call runs against its Store while
//! the Workflow Task is open, and its result returns to the run as a local input.
//!
//! `calls` decides what runs and which activation delivers each result, `manager` makes the Store
//! calls, and `marker` encodes the History markers that record the results. A read marker holds no
//! Records, so `replay` reads them from the Store again and `digest` checks them.

mod calls;
mod digest;
pub(super) mod manager;
pub(super) mod marker;
mod read;
mod replay;
#[cfg(test)]
mod test_store;

pub(in crate::worker::workflow) use calls::{StreamJob, WorkflowStreamState};
pub(crate) use calls::{is_stream_replay_failure, set_replay_failure_type};
pub(in crate::worker::workflow) use manager::Call as StreamCall;
pub(crate) use manager::{RunCalls, StreamManager, StreamResolution};
#[cfg(test)]
pub(crate) use marker::peeked_read_marker;
pub(crate) use marker::{PeekedMarker, is_stream_marker, marker_details, peeked_marker};
pub(super) use replay::StreamRecordsReq;
pub(crate) use replay::{MarkerReads, ReplayReader, ReplayReads};
#[cfg(test)]
pub(crate) use {digest::digest, read::record_bytes};

use crate::{
    WorkerConfig,
    telemetry::metrics::{MetricsContext, stream_store},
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
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::temporal::api::stream::v1::WorkflowTaskAttempt;
use temporalio_streams::{StreamRuntime, proto::sdk::StreamRef};
use tokio::{runtime::Handle, sync::mpsc::UnboundedSender};
use tracing::Span;

/// The most Record bytes one Workflow Task delivers across all of its reads.
const MAX_TASK_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// The page size of a read whose command sets no `max_records`.
const DEFAULT_PAGE_RECORDS: i32 = 256;

/// The page size in bytes of a read whose command sets no `max_bytes`.
const DEFAULT_PAGE_BYTES: i64 = 4 * 1024 * 1024;

/// How long a check waits for the Store. A check holds the Workflow Task open, so it's short.
const READ_CHECK_DEADLINE: Duration = Duration::from_secs(1);

/// The most read results one Workflow Task delivers. Later results, and reads started after them,
/// wait for the next task. Without it, Workflow code that reads an empty Stream in a loop with no
/// wait would get result after result in one task.
const MAX_TASK_READ_RESULTS: usize = 256;

/// The most JSON bytes of read entries in one marker, half of the 2 MB a History event may hold.
/// An entry can carry 4 KiB each of Stream id, Store name and failure message, and JSON escapes can
/// make each of them up to six times longer, so no result count alone keeps a marker small enough.
const MAX_READ_MARKER_BYTES: usize = 1024 * 1024;

/// How long a replay keeps retrying a Store after its first failed try, each time it reads a part
/// of History's Records. The first try can take `try_deadline` to fail, so the two together must
/// stay under the Workflow Task timeout.
const REPLAY_RETRY_BOUND: Duration = Duration::from_secs(3);

/// The most read entries whose Records one replay reads at a time.
const REPLAY_CONCURRENCY: usize = 8;

/// The most runs whose replays read Records at a time.
const REPLAY_READ_RUNS: usize = 4;

/// The share of the time left before a deadline that a read waits for, leaving room for the answer
/// of a Store that answers at the end of the wait.
pub(in crate::worker::workflow) const READ_WAIT_SHARE: f32 = 0.9;

// A read limit still in the input queue when its run is replaced must not end the read time of the
// replacement, so each limit has an id.
static READ_LIMIT_IDS: AtomicU64 = AtomicU64::new(0);

/// Maximum Store name length in bytes. Markers in History include the Store name, so this keeps
/// them small. A call with a longer name fails its Workflow Task, and [`StreamRuntimes::new`]
/// rejects such names up front.
const MAX_STORE_NAME_BYTES: usize = 4096;

/// Errors from building [`StreamRuntimes`] or changing their [`StreamSettings`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StreamRuntimesError {
    /// A Store name is longer than 4096 bytes.
    #[error(
        "The Store name of a Stream runtime has {bytes} bytes, more than {max}",
        max = MAX_STORE_NAME_BYTES
    )]
    StoreNameTooLong {
        /// The length of the longest Store name.
        bytes: usize,
    },
    /// One runtime is registered under two Store names. Appends are ordered per Store name, so this
    /// could reorder appends to one Stream.
    #[error(
        "The Stream runtime for Store `{name}` is also registered under {first}. Register each \
         runtime under one name."
    )]
    RuntimeUnderTwoNames {
        /// The later of the two names, in sorted order.
        name: String,
        /// The earlier name, quoted, or "the empty name".
        first: String,
    },
    /// `retry_initial_interval` is zero, which would retry in a tight loop, or exceeds
    /// `retry_max_interval`.
    #[error(
        "The Stream setting `retry_initial_interval` must be more than 0 and at most \
         `retry_max_interval`"
    )]
    RetryInitialInterval,
    /// `try_deadline` is zero, which would time out every try immediately.
    #[error("The Stream setting `try_deadline` must be more than 0")]
    TryDeadline,
    /// `read_time` is zero, which would cut every read's wait at once.
    #[error("The Stream setting `read_time` must be more than 0")]
    ReadTime,
    /// `max_concurrent_requests` is zero, which would stop every call, or above the most that a
    /// semaphore can count.
    #[error(
        "The Stream setting `max_concurrent_requests` must be more than 0 and at most \
         `tokio::sync::Semaphore::MAX_PERMITS`"
    )]
    MaxConcurrentRequests,
    /// The settings are for a Store that has no runtime.
    #[error("This Worker has no Stream runtime for {store}")]
    UnknownStore {
        /// The Store name, quoted, or "the empty name".
        store: String,
    },
}

/// A Worker's Stream runtimes keyed by Store name, plus the settings for its Stream calls. A live
/// call with no Store name uses the runtime registered under the empty name. Each Store uses its
/// own settings if it has them, and the Worker's settings if not.
///
/// Core checks each value when it's set, and nothing changes one later.
#[derive(Clone, Debug, Default)]
pub struct StreamRuntimes {
    runtimes: Arc<HashMap<String, Arc<StreamRuntime>>>,
    settings: StreamSettings,
    pub(crate) read_bounds: ReadBounds,
    store_settings: Arc<HashMap<String, StreamSettings>>,
    read_time: Option<Duration>,
}

impl StreamRuntimes {
    /// Creates runtimes keyed by Store name, with default settings. If a name repeats, the last
    /// runtime wins.
    ///
    /// # Errors
    ///
    /// Returns [`StreamRuntimesError::StoreNameTooLong`] for a Store name over 4096 bytes, or
    /// [`StreamRuntimesError::RuntimeUnderTwoNames`] if one runtime is registered under two names.
    pub fn new(
        runtimes: impl IntoIterator<Item = (String, Arc<StreamRuntime>)>,
    ) -> Result<Self, StreamRuntimesError> {
        let runtimes: HashMap<_, _> = runtimes.into_iter().collect();
        let longest = runtimes.keys().map(String::len).max().unwrap_or(0);
        if longest > MAX_STORE_NAME_BYTES {
            return Err(StreamRuntimesError::StoreNameTooLong { bytes: longest });
        }
        // Sorted so the error reports the same pair regardless of map order.
        let mut sorted: Vec<_> = runtimes.iter().collect();
        sorted.sort_unstable_by_key(|(name, _)| *name);
        let mut first_names = HashMap::with_capacity(sorted.len());
        for (name, runtime) in sorted {
            if let Some(first) = first_names.insert(Arc::as_ptr(runtime), name) {
                let first = if first.is_empty() {
                    "the empty name".to_string()
                } else {
                    format!("`{first}`")
                };
                return Err(StreamRuntimesError::RuntimeUnderTwoNames {
                    name: name.clone(),
                    first,
                });
            }
        }
        Ok(Self {
            runtimes: Arc::new(runtimes),
            settings: StreamSettings::default(),
            read_bounds: ReadBounds::default(),
            store_settings: Default::default(),
            read_time: None,
        })
    }

    /// Sets the settings of every Store that has no settings of its own.
    ///
    /// # Errors
    ///
    /// Returns the [`StreamRuntimesError`] for the first out-of-range setting.
    pub fn with_settings(mut self, settings: StreamSettings) -> Result<Self, StreamRuntimesError> {
        settings.check()?;
        self.settings = settings;
        Ok(self)
    }

    /// Sets all the settings of one Store. The Store doesn't use the settings from
    /// [`Self::with_settings`], not even for fields that `settings` leaves at their defaults. To
    /// change one field, start from [`Self::settings`] for the Store.
    ///
    /// # Errors
    ///
    /// Returns [`StreamRuntimesError::UnknownStore`] if no runtime is registered under `store`,
    /// or the [`StreamRuntimesError`] for the first out-of-range setting.
    pub fn with_store_settings(
        mut self,
        store: &str,
        settings: StreamSettings,
    ) -> Result<Self, StreamRuntimesError> {
        if !self.runtimes.contains_key(store) {
            let store = if store.is_empty() {
                "the empty name".to_string()
            } else {
                format!("the Store `{store:.256}`")
            };
            return Err(StreamRuntimesError::UnknownStore { store });
        }
        settings.check()?;
        Arc::make_mut(&mut self.store_settings).insert(store.to_string(), settings);
        Ok(self)
    }

    /// The names of the registered Stores.
    pub(crate) fn stores(&self) -> impl Iterator<Item = &str> {
        self.runtimes.keys().map(String::as_str)
    }

    /// The runtime registered for `store`, if any.
    pub fn get(&self, store: &str) -> Option<&Arc<StreamRuntime>> {
        self.runtimes.get(store)
    }

    /// The settings for the Stream calls of `store`, or the Worker's settings if `store` has none
    /// of its own.
    pub fn settings(&self, store: &str) -> StreamSettings {
        self.store_settings
            .get(store)
            .copied()
            .unwrap_or(self.settings)
    }

    /// Sets how long the reads of a Workflow Task can hold it open, counted from the start of the
    /// task or the end of its replay. It's half the Workflow Task timeout by default, and it always
    /// ends before the task's heartbeat. When it ends, a read that is waiting for a Record gets a
    /// page with no Records and `wait_cut` set. A read with no wait carries on, but no longer holds
    /// the task open. It's a Worker setting, not a Store setting, because it bounds all the reads
    /// of a task, whatever their Store.
    ///
    /// # Errors
    ///
    /// Returns [`StreamRuntimesError::ReadTime`] if `read_time` is zero.
    pub fn with_read_time(mut self, read_time: Duration) -> Result<Self, StreamRuntimesError> {
        if read_time.is_zero() {
            return Err(StreamRuntimesError::ReadTime);
        }
        self.read_time = Some(read_time);
        Ok(self)
    }

    /// The read time from [`Self::with_read_time`], or `None` for the default.
    pub fn read_time(&self) -> Option<Duration> {
        self.read_time
    }

    /// Fails unless the Worker has a runtime for the Store of `stream`. An empty Store name
    /// selects the runtime registered under the empty name.
    pub(crate) fn check_store(&self, stream: &StreamRef) -> Result<(), WFMachinesError> {
        let store = &stream.store;
        if self.runtimes.contains_key(store) {
            return Ok(());
        }
        let message = if store.is_empty() {
            "A Stream call with no Store name needs a Stream runtime under the empty name"
                .to_string()
        } else {
            // Store names in commands aren't length-checked, so only the start goes in the message.
            format!("This Worker has no Stream runtime for the Store `{store:.256}`")
        };
        Err(WFMachinesError::Stream(message))
    }
}

/// Settings for how a Worker retries the Stream calls to a Store, and how many requests it has in
/// flight to that Store. [`StreamRuntimes::with_settings`] sets them for every Store that has no
/// settings of its own, and [`StreamRuntimes::with_store_settings`] sets them for one Store.
///
/// A call is retried when the Store returns
/// [`AnyReason::StoreUnavailable`](temporalio_streams::AnyReason::StoreUnavailable) or doesn't
/// respond within `try_deadline`. If a call is still retrying when its Workflow Task heartbeats,
/// Core fails the task rather than completing it, since a forced new task would only add events
/// to History while the Store is down. The server retries the failed task later. A read that is
/// still retrying when the read time ends, at the completion or at the heartbeat fails its task
/// the same way.
#[derive(Clone, Copy, Debug, PartialEq, Eq, bon::Builder)]
#[non_exhaustive]
pub struct StreamSettings {
    /// Wait after the first failed try, 100 ms by default, doubling after each further failure.
    /// Each wait is randomized by up to 20% so calls that failed together don't retry together.
    /// Must be nonzero and at most `retry_max_interval`.
    #[builder(default = Duration::from_millis(100))]
    pub retry_initial_interval: Duration,
    /// Maximum wait between tries, before jitter, 2 s by default.
    #[builder(default = Duration::from_secs(2))]
    pub retry_max_interval: Duration,
    /// How long each try waits for the Store, 5 s by default. Must be nonzero.
    #[builder(default = Duration::from_secs(5))]
    pub try_deadline: Duration,
    /// The most requests that the Worker has in flight to one Store at once, 100 by default. A call
    /// over the limit waits for a free slot, and a call that waits to retry gives its slot back.
    /// A read holds its slot while the Store holds its request, also during the read's wait, so
    /// the limit must leave room for the reads that wait on the Store. Must be nonzero and at most
    /// [`Semaphore::MAX_PERMITS`](tokio::sync::Semaphore::MAX_PERMITS).
    #[builder(default = 100)]
    pub max_concurrent_requests: usize,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Bounds on the read work of one Workflow Task and of a replay. Only tests change them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReadBounds {
    /// [`MAX_TASK_RECORD_BYTES`]. A replay also reads History's Records in parts of this size.
    /// The first Workflow Task of a replay peeks each marker of a completion, so a smaller part
    /// could leave a peeked marker with no Records.
    pub(crate) max_task_record_bytes: usize,
    /// [`READ_CHECK_DEADLINE`].
    pub(crate) read_check_deadline: Duration,
    /// [`MAX_TASK_READ_RESULTS`].
    pub(crate) max_task_read_results: usize,
    /// [`REPLAY_RETRY_BOUND`]. Zero is one try.
    pub(crate) replay_retry_bound: Duration,
    /// [`REPLAY_CONCURRENCY`].
    pub(crate) replay_concurrency: usize,
    /// [`REPLAY_READ_RUNS`].
    pub(crate) replay_read_runs: usize,
}

impl Default for ReadBounds {
    fn default() -> Self {
        Self {
            max_task_record_bytes: MAX_TASK_RECORD_BYTES,
            read_check_deadline: READ_CHECK_DEADLINE,
            max_task_read_results: MAX_TASK_READ_RESULTS,
            replay_retry_bound: REPLAY_RETRY_BOUND,
            replay_concurrency: REPLAY_CONCURRENCY,
            replay_read_runs: REPLAY_READ_RUNS,
        }
    }
}

#[cfg(test)]
impl StreamRuntimes {
    /// Clears the read time, so the default applies. Only tests use it.
    pub(crate) fn without_read_time(mut self) -> Self {
        self.read_time = None;
        self
    }
}

impl StreamSettings {
    fn check(&self) -> Result<(), StreamRuntimesError> {
        let first = self.retry_initial_interval;
        if first.is_zero() || first > self.retry_max_interval {
            return Err(StreamRuntimesError::RetryInitialInterval);
        }
        if self.try_deadline.is_zero() {
            return Err(StreamRuntimesError::TryDeadline);
        }
        let requests = self.max_concurrent_requests;
        if requests == 0 || requests > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(StreamRuntimesError::MaxConcurrentRequests);
        }
        Ok(())
    }
}

/// A Workflow Task attempt, as identified in the Producer of an append.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct WorkflowTask {
    /// The started event id of the last completed Workflow Task. All attempts of a task share it,
    /// so they write as one Producer.
    pub(super) workflow_task_id: i64,
    pub(super) attempt: WorkflowTaskAttempt,
}

/// Whether the run has a Workflow Task open, which gates its Stream calls.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) enum TaskState {
    /// No call starts and no live result is delivered. Results from History are still delivered,
    /// and calls that already run continue.
    #[default]
    NoTask,
    /// Calls start, and new calls write as this task's attempt.
    Open(WorkflowTask),
    /// The task's heartbeat fired, so the run completes it as soon as it can. Appends carry on as
    /// in an open task, but until the next task no read starts and no live read result is
    /// delivered, so a read result doesn't hold up the completion.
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

/// A Worker's [`StreamManager`], plus the local input channel that it and the heartbeat timer send
/// to.
pub(super) struct Streams {
    manager: StreamManager,
    local_tx: UnboundedSender<LocalInput>,
}

impl Streams {
    /// Must be called on the Worker's tokio runtime, which then runs the Store calls.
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

/// A Worker's Stream manager, scoped to one run, and the run's Store calls.
pub(super) struct RunStreams {
    streams: Arc<Streams>,
    run_id: String,
    calls: RunCalls,
    metrics: MetricsContext,
    store_metrics: HashMap<String, MetricsContext>,
}

impl RunStreams {
    pub(super) fn new(streams: Arc<Streams>, basics: &RunBasics) -> Self {
        Self {
            streams,
            run_id: basics.run_id.clone(),
            calls: RunCalls::default(),
            metrics: basics.metrics.clone(),
            store_metrics: HashMap::new(),
        }
    }

    pub(super) fn dispatch(&mut self, calls: Vec<StreamCall>) {
        if calls.is_empty() {
            return;
        }
        let (of_run, of_stores) = (&self.metrics, &mut self.store_metrics);
        let metrics = |store: &str| {
            let new = || of_run.with_new_attrs([stream_store(store.to_string())]);
            of_stores
                .entry(store.to_string())
                .or_insert_with(new)
                .clone()
        };
        self.calls
            .dispatch(&self.streams.manager, &self.run_id, calls, metrics);
    }

    /// Stops the run's Store calls. The run's machines keep their state.
    pub(super) fn cancel(&mut self) {
        self.calls.cancel();
    }

    /// The failure of the run's call that is waiting to retry after an outage, if any.
    pub(super) fn outage(&self) -> Option<String> {
        self.calls.outage()
    }

    pub(super) fn check_read_tasks(&self) -> Result<(), WFMachinesError> {
        self.calls.check_read_tasks()
    }

    /// Starts the timer that tells the run the read time of its current Workflow Task is over, once
    /// per task. Must be called on the thread that drives the runs.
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

    /// Sends the run a heartbeat timeout at `deadline`. Used for the timer when the Worker has no
    /// Local Activity manager. Must be called on the thread that drives the runs.
    pub(super) fn heartbeat_at(&self, deadline: Instant, abort: AbortRegistration) {
        let run_id = self.run_id.clone();
        let local_tx = self.streams.local_tx.clone();
        let span = Span::current();
        let timer = async move {
            tokio::time::sleep_until(deadline.into()).await;
            let input = LocalInputs::HeartbeatTimeout(run_id);
            let _ = local_tx.send(LocalInput { input, span });
        };
        // The timer runs on the runs' thread, so a run that aborts it can't race its send.
        tokio::spawn(Abortable::new(timer, abort));
    }
}

/// The end of the current Workflow Task's read time. After it, every new read of the task is a
/// check, and a read holds the task open only while it's a check.
#[derive(Debug, Default)]
pub(super) struct ReadLimit {
    /// `None` until the run knows the Workflow Task timeout.
    at: Option<Instant>,
    generation: u64,
    timer: Option<AbortHandle>,
    /// Set once the limit is reached, so a read that carries on doesn't start the timer again.
    passed: bool,
}

impl ReadLimit {
    /// Sets the limit of a Workflow Task received at `start` with timeout `timeout`, unless it's
    /// already set. The caller sets it once the task's replay is over, so replay takes nothing from
    /// the read time.
    pub(super) fn set(&mut self, read_time: Option<Duration>, start: Instant, timeout: Duration) {
        // Leaves time for the reads' results to arrive before the heartbeat.
        let latest = timeout.mul_f32(WFT_HEARTBEAT_TIMEOUT_FRACTION * READ_WAIT_SHARE);
        let time = read_time.unwrap_or(timeout / 2);
        self.at
            .get_or_insert_with(|| (Instant::now() + time).min(start + latest));
    }

    pub(super) fn left(&self) -> Duration {
        self.at.map_or(Duration::ZERO, |at| {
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

impl WorkflowTask {
    /// The task attempt whose started event is `started_event_id`, at `started_time`, after the
    /// last completed task started at `previous_started_event_id`. The server writes these events
    /// with the values it gives in the poll of that attempt, so this equals the task built from
    /// the poll.
    pub(crate) fn from_history(
        previous_started_event_id: i64,
        started_event_id: i64,
        attempt: i32,
        started_time: SystemTime,
    ) -> Self {
        Self {
            workflow_task_id: previous_started_event_id,
            attempt: WorkflowTaskAttempt {
                started_event_id,
                attempt,
                started_time: Some(started_time.into()),
            },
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
                calls: RunCalls::default(),
                metrics: MetricsContext::no_op(),
                store_metrics: HashMap::new(),
            },
            local_rx,
        )
    }

    // The read time counts from when the run sets the limit, once its replay is over, and not from
    // when the Workflow Task came.
    #[test]
    fn the_read_limit_counts_from_when_it_is_set() {
        let mut limit = ReadLimit::default();
        let start = Instant::now() - Duration::from_millis(400);
        limit.set(
            Some(Duration::from_millis(250)),
            start,
            Duration::from_secs(60),
        );
        let left = limit.left();
        assert!(
            !left.is_zero() && left <= Duration::from_millis(250),
            "{left:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_read_limit_cancels_its_timer() {
        let (run, mut inputs) = timer_run();
        let mut limit = ReadLimit::default();
        limit.at = Some((tokio::time::Instant::now() + Duration::from_secs(1)).into_std());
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
        let mut old_limit = ReadLimit::default();
        old_limit.at = Some(tokio::time::Instant::now().into_std());
        old_run.read_limit_at(&mut old_limit);
        let queued = inputs.recv().await.unwrap();
        let replacement = RunStreams {
            streams: old_run.streams.clone(),
            run_id: old_run.run_id.clone(),
            calls: RunCalls::default(),
            metrics: old_run.metrics.clone(),
            store_metrics: HashMap::new(),
        };
        drop(old_limit);
        drop(old_run);
        let mut limit = ReadLimit::default();
        limit.at = Some((tokio::time::Instant::now() + Duration::from_secs(1)).into_std());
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
        let reader = ReplayReader::new(
            StreamRuntimes::new([("mem".to_string(), runtime)]).unwrap(),
            MetricsContext::no_op(),
        );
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
            details: marker_details(&data),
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
    fn check_store_needs_a_runtime_for_the_store_of_a_ref() {
        let check_store = |names: &[&str], store: &str| {
            let runtimes = StreamRuntimes::new(names.iter().map(|name| {
                let store = Arc::new(MemoryStore::default());
                let runtime = StreamRuntime::new(store, StoreLimits::default());
                (name.to_string(), Arc::new(runtime))
            }))
            .unwrap();
            let stream = StreamRef {
                id: "s".to_string(),
                store: store.to_string(),
            };
            runtimes
                .check_store(&stream)
                .map_err(|error| error.to_string())
        };
        let no_default = Err(
            "A Stream call with no Store name needs a Stream runtime under the empty name"
                .to_string(),
        );
        let missing = Err("This Worker has no Stream runtime for the Store `mem`".to_string());
        let cases = [
            (&[][..], "", no_default.clone()),
            (&["mem", "other"][..], "", no_default.clone()),
            (&["mem"][..], "", no_default),
            (&["", "mem"][..], "", Ok(())),
            (&["mem", "other"][..], "mem", Ok(())),
            (&["", "other"][..], "mem", missing),
        ];
        for (names, store, expected) in cases {
            assert_eq!(check_store(names, store), expected, "{names:?}, {store:?}");
        }
    }

    #[test]
    fn a_store_uses_its_own_settings_or_else_the_workers() {
        let runtimes = StreamRuntimes::new(["a", "b"].map(|name| {
            let store = Arc::new(MemoryStore::default());
            let runtime = StreamRuntime::new(store, StoreLimits::default());
            (name.to_string(), Arc::new(runtime))
        }))
        .unwrap();
        let worker = StreamSettings {
            max_concurrent_requests: 7,
            ..Default::default()
        };
        let store = StreamSettings {
            max_concurrent_requests: 3,
            ..Default::default()
        };
        let runtimes = runtimes
            .with_store_settings("a", store)
            .unwrap()
            .with_settings(worker)
            .unwrap();
        assert_eq!(runtimes.settings("a"), store);
        assert_eq!(runtimes.settings("b"), worker);
        assert_eq!(
            runtimes.clone().with_store_settings("c", store).map(drop),
            Err(StreamRuntimesError::UnknownStore {
                store: "the Store `c`".to_string()
            })
        );
        let no_requests = StreamSettings {
            max_concurrent_requests: 0,
            ..Default::default()
        };
        assert_eq!(
            runtimes.with_store_settings("b", no_requests).map(drop),
            Err(StreamRuntimesError::MaxConcurrentRequests)
        );
    }

    #[test]
    fn a_store_name_over_4096_bytes_is_refused() {
        let new = |names: &[String]| {
            StreamRuntimes::new(names.iter().map(|name| {
                let store = Arc::new(MemoryStore::default());
                let runtime = StreamRuntime::new(store, StoreLimits::default());
                (name.clone(), Arc::new(runtime))
            }))
            .map(drop)
        };
        let too_long = |bytes| Err(StreamRuntimesError::StoreNameTooLong { bytes });
        assert_eq!(new(&["x".repeat(4096), String::new()]), Ok(()));
        // The limit is in bytes, so 2049 two-byte characters exceed it.
        assert_eq!(new(&["é".repeat(2049)]), too_long(4098));
        let names = ["x".repeat(4097), "x".repeat(5000), "mem".to_string()];
        assert_eq!(new(&names), too_long(5000));
        assert_eq!(
            too_long(4097).unwrap_err().to_string(),
            "The Store name of a Stream runtime has 4097 bytes, more than 4096"
        );
    }

    #[test]
    fn one_runtime_under_two_names_is_refused() {
        let runtime = || {
            let store = Arc::new(MemoryStore::default());
            Arc::new(StreamRuntime::new(store, StoreLimits::default()))
        };
        let shared = runtime();
        let two_names = [(String::new(), shared.clone()), ("mem".to_string(), shared)];
        let error = StreamRuntimes::new(two_names).unwrap_err();
        assert_eq!(
            error,
            StreamRuntimesError::RuntimeUnderTwoNames {
                name: "mem".to_string(),
                first: "the empty name".to_string(),
            }
        );
        assert_eq!(
            error.to_string(),
            "The Stream runtime for Store `mem` is also registered under the empty name. Register \
             each runtime under one name."
        );
        let two_runtimes = [(String::new(), runtime()), ("mem".to_string(), runtime())];
        assert!(StreamRuntimes::new(two_runtimes).is_ok());
        // A repeated name keeps the last runtime.
        let later = runtime();
        let repeated = [
            ("mem".to_string(), runtime()),
            ("mem".to_string(), later.clone()),
        ];
        let runtimes = StreamRuntimes::new(repeated).unwrap();
        assert!(Arc::ptr_eq(runtimes.get("mem").unwrap(), &later));
    }

    #[test]
    fn a_setting_out_of_its_bounds_is_refused() {
        let with = |settings| StreamRuntimes::default().with_settings(settings).map(drop);
        let settings = StreamSettings::default();
        assert_eq!(with(settings), Ok(()));
        let first_at_max = StreamSettings {
            retry_initial_interval: settings.retry_max_interval,
            ..settings
        };
        assert_eq!(with(first_at_max), Ok(()));
        let zero_first = StreamSettings {
            retry_initial_interval: Duration::ZERO,
            ..settings
        };
        assert_eq!(
            with(zero_first),
            Err(StreamRuntimesError::RetryInitialInterval)
        );
        let first_above_max = StreamSettings {
            retry_initial_interval: settings.retry_max_interval + Duration::from_millis(1),
            ..settings
        };
        assert_eq!(
            with(first_above_max),
            Err(StreamRuntimesError::RetryInitialInterval)
        );
        let zero_deadline = StreamSettings {
            try_deadline: Duration::ZERO,
            ..settings
        };
        assert_eq!(with(zero_deadline), Err(StreamRuntimesError::TryDeadline));
        let no_calls = StreamSettings {
            max_concurrent_requests: 0,
            ..settings
        };
        assert_eq!(
            with(no_calls),
            Err(StreamRuntimesError::MaxConcurrentRequests)
        );
    }

    #[test]
    fn with_read_time_refuses_zero() {
        let runtimes = || StreamRuntimes::new([]).unwrap();
        assert_eq!(
            runtimes().with_read_time(Duration::ZERO).err(),
            Some(StreamRuntimesError::ReadTime)
        );
        let set = runtimes().with_read_time(Duration::from_secs(3)).unwrap();
        assert_eq!(set.read_time(), Some(Duration::from_secs(3)));
    }
}
