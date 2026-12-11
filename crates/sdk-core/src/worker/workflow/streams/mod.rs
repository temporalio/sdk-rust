//! The Stream commands of Workflow code. Core pushes appends and flushes into one append queue
//! per Stream, and the Store, or Core's consumer, writes each queue in order. The answer of each
//! flush returns to the run as a local input. Like a running Local Activity, unanswered appends
//! keep the Workflow Task open, and carry over to the next task when it completes at its
//! heartbeat.
//!
//! `calls` turns commands into queue items and decides which activation delivers each
//! `FlushStream` result, `manager` runs the consumers of the queues, and `marker` encodes the
//! History markers.

mod calls;
pub(super) mod manager;
pub(super) mod marker;

pub(in crate::worker::workflow) use calls::{StreamItem, StreamJob, WorkflowStreamState};
pub(crate) use manager::{StreamManager, StreamResolution};
pub(crate) use marker::{PeekedMarker, is_stream_marker, peeked_marker};

use crate::{
    WorkerConfig,
    worker::workflow::{
        LocalResolution, LocalResolutionMsg, RunBasics, WFMachinesError, WorkflowTaskInfo,
        workflow_stream::{LocalInput, LocalInputs},
    },
};
use futures_util::future::{AbortRegistration, Abortable};
use manager::RunAppender;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use temporalio_common::protos::temporal::api::stream::v1::WorkflowTaskAttempt;
use temporalio_streams::{StreamRuntime, proto::sdk::StreamRef};
use tokio::{runtime::Handle, sync::mpsc::UnboundedSender};
use tracing::Span;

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
    /// `max_concurrent_requests` is zero, which would stop every append, or above the most that a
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

/// A Worker's Stream runtimes keyed by Store name, plus the settings for Core's writes to each
/// Store. A Stream command with no Store name uses the runtime registered under the empty name.
/// Each Store uses its own settings if it has them, and the Worker's settings if not.
///
/// Core checks each value when it's set, and nothing changes one later.
#[derive(Clone, Debug, Default)]
pub struct StreamRuntimes {
    runtimes: Arc<HashMap<String, Arc<StreamRuntime>>>,
    settings: StreamSettings,
    store_settings: Arc<HashMap<String, StreamSettings>>,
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
            store_settings: Default::default(),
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

    /// The settings for Core's writes to `store`, or the Worker's settings if `store` has none of
    /// its own.
    pub fn settings(&self, store: &str) -> StreamSettings {
        self.store_settings
            .get(store)
            .copied()
            .unwrap_or(self.settings)
    }

    /// Fails unless the Worker has a runtime for the Store of `stream`. An empty Store name
    /// selects the runtime registered under the empty name.
    pub(crate) fn check_store(&self, stream: &StreamRef) -> Result<(), WFMachinesError> {
        let store = &stream.store;
        if self.runtimes.contains_key(store) {
            return Ok(());
        }
        let message = if store.is_empty() {
            "A Stream command with no Store name needs a Stream runtime under the empty name"
                .to_string()
        } else {
            // Store names in commands aren't length-checked, so only the start goes in the message.
            format!("This Worker has no Stream runtime for the Store `{store:.256}`")
        };
        Err(WFMachinesError::Stream(message))
    }
}

/// Settings for Core's consumer of the append queues of a Store, which writes a queue that the
/// Store gives back. They set how it retries an append and how many requests the Worker has in
/// flight to that Store. [`StreamRuntimes::with_settings`] sets them for every Store that has no
/// settings of its own, and [`StreamRuntimes::with_store_settings`] sets them for one Store.
///
/// An append is retried when the Store returns
/// [`AnyReason::StoreUnavailable`](temporalio_streams::AnyReason::StoreUnavailable) or doesn't
/// respond within `try_deadline`, and the queue reports the outage until a try has an answer. If
/// any queue of the run reports an outage at the Workflow Task heartbeat, Core fails the task
/// rather than completing it, since a completion would only force a new task and add events to
/// History while the Store is down. The server retries the failed task later. A Store that is
/// slow but answers makes the task complete at its heartbeat, and the appends go on in the next
/// task. A task with the command that ends the Workflow fails at its heartbeat while its appends
/// are unanswered, since its completion would send that command first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, bon::Builder)]
#[non_exhaustive]
pub struct StreamSettings {
    /// Wait after the first failed try, 100 ms by default, doubling after each further failure.
    /// Each wait is randomized by up to 20% so appends that failed together don't retry together.
    /// Must be nonzero and at most `retry_max_interval`.
    #[builder(default = Duration::from_millis(100))]
    pub retry_initial_interval: Duration,
    /// Maximum wait between tries, before jitter, 2 s by default.
    #[builder(default = Duration::from_secs(2))]
    pub retry_max_interval: Duration,
    /// How long each try waits for the Store, 5 s by default. Must be nonzero.
    #[builder(default = Duration::from_secs(5))]
    pub try_deadline: Duration,
    /// The most requests that the Worker has in flight to one Store at once, 100 by default. A try
    /// over the limit waits for a free slot, and a try that waits to retry gives its slot back.
    /// Must be nonzero and at most
    /// [`Semaphore::MAX_PERMITS`](tokio::sync::Semaphore::MAX_PERMITS).
    #[builder(default = 100)]
    pub max_concurrent_requests: usize,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self::builder().build()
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

/// Whether the run has a Workflow Task open, which its live Stream commands write as.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) enum TaskState {
    /// Nothing can be pushed.
    #[default]
    NoTask,
    /// New appends write as this task's attempt.
    Open(WorkflowTask),
}

impl TaskState {
    fn task(&self) -> Option<WorkflowTask> {
        match self {
            TaskState::Open(task) => Some(*task),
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
    /// Must be called on the Worker's tokio runtime, which then runs the consumers of the queues.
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

/// A Worker's Stream manager, scoped to one run, and the run's append queues.
pub(super) struct RunStreams {
    streams: Arc<Streams>,
    run_id: String,
    /// The run's queues, by Store name and Stream id. A queue lives from its first item until a
    /// completion is reported with no unanswered flush, so it spans the Workflow Tasks of a
    /// heartbeat chain. Each append in it writes as the Workflow Task that issued it.
    appenders: HashMap<(String, String), RunAppender>,
}

impl RunStreams {
    pub(super) fn new(streams: Arc<Streams>, basics: &RunBasics) -> Self {
        Self {
            streams,
            run_id: basics.run_id.clone(),
            appenders: HashMap::new(),
        }
    }

    /// Pushes `items` into their queues, in order, and opens a queue at the first item of its
    /// Stream.
    pub(super) fn push(&mut self, items: Vec<StreamItem>) {
        for item in items {
            match item {
                StreamItem::Append {
                    stream,
                    request,
                    request_id,
                    flush_id,
                } => {
                    let appender = self.appender(&stream);
                    let refused = appender.append(request, request_id).err();
                    appender.flush(flush_id, refused);
                }
                StreamItem::Flush { stream, flush_id } => {
                    self.appender(&stream).flush(flush_id, None);
                }
            }
        }
    }

    /// Ends the run's queues and stops their consumers. Items still queued are never written. The
    /// run's machines keep their state.
    pub(super) fn close(&mut self) {
        self.appenders.clear();
    }

    /// The failure of the Workflow Task at its heartbeat, if a queue of the run reports an outage
    /// or its consumer ended, so its flushes never receive an answer.
    pub(super) fn outage(&self) -> Option<String> {
        self.appenders.iter().find_map(|((store, id), appender)| {
            if let Some(outage) = appender.outage() {
                Some(format!(
                    "StreamStoreUnavailable: append of Stream \"{id}\" on Store \"{store}\": \
                     {outage}"
                ))
            } else {
                appender.ended().then(|| {
                    format!(
                        "StreamStoreUnavailable: The consumer of Stream \"{id}\" on Store \
                         \"{store}\" ended with no answer"
                    )
                })
            }
        })
    }

    fn appender(&mut self, stream: &StreamRef) -> &RunAppender {
        let key = (stream.store.clone(), stream.id.clone());
        let manager = &self.streams.manager;
        let run_id = &self.run_id;
        self.appenders
            .entry(key)
            .or_insert_with(|| manager.open(run_id, stream))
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::stream_store::MemoryStore;
    use temporalio_streams::record::StoreLimits;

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
            "A Stream command with no Store name needs a Stream runtime under the empty name"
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
}
