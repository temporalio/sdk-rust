//! Runs the Stream calls of Workflow code against a Stream Store. A call runs while its Workflow
//! Task is open, as a Local Activity does, and its result comes back to the run as a local input.
//!
//! `calls` decides what runs and which activation gets each result, `manager` makes the Store
//! calls, and `marker` encodes the History marker that records the results.

mod calls;
pub(super) mod manager;
pub(super) mod marker;

pub(in crate::worker::workflow) use calls::{Place, StreamJob, WorkflowStreamState};
pub(in crate::worker::workflow) use manager::Request as StreamRequest;
pub(crate) use manager::{StreamManager, StreamResolution};
pub(crate) use marker::{PeekedMarker, is_stream_marker, marker_details, peeked_marker};

use crate::{
    WorkerConfig,
    worker::workflow::{
        LocalResolution, LocalResolutionMsg, RunBasics, WFMachinesError, WorkflowTaskInfo,
        workflow_stream::{LocalInput, LocalInputs},
    },
};
use futures_util::future::{AbortRegistration, Abortable};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_common::protos::{
    coresdk::external_data::StreamAppendOrigin, temporal::api::stream::v1::WorkflowTaskAttempt,
};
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
}

/// A Worker's Stream runtimes keyed by Store name, plus the settings for its Stream calls. A live
/// call with no Store name uses the runtime registered under the empty name.
///
/// Core checks each value when it's set, and nothing changes one later.
#[derive(Clone, Debug, Default)]
pub struct StreamRuntimes {
    runtimes: Arc<HashMap<String, Arc<StreamRuntime>>>,
    settings: StreamSettings,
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
        })
    }

    /// The runtime registered for `store`, if any.
    pub fn get(&self, store: &str) -> Option<&Arc<StreamRuntime>> {
        self.runtimes.get(store)
    }

    /// Retry settings for Stream calls.
    pub fn settings(&self) -> StreamSettings {
        self.settings
    }
}

/// Retry settings for a Worker's Stream calls. A call is retried when the Store returns
/// [`AnyReason::StoreUnavailable`](temporalio_streams::AnyReason::StoreUnavailable) or doesn't
/// respond within `try_deadline`. If a call is still retrying when its Workflow Task heartbeats,
/// Core fails the task rather than completing it, since a forced new task would only add events
/// to History while the Store is down. The server retries the failed task later.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamSettings {
    /// Wait after the first failed try, 100 ms by default, doubling after each further failure.
    /// Each wait is randomized by up to 20% so calls that failed together don't retry together.
    /// Must be nonzero and at most `retry_max_interval`.
    pub retry_initial_interval: Duration,
    /// Maximum wait between tries, before jitter, 2 s by default.
    pub retry_max_interval: Duration,
    /// How long each try waits for the Store, 5 s by default. Must be nonzero.
    pub try_deadline: Duration,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self {
            retry_initial_interval: Duration::from_millis(100),
            retry_max_interval: Duration::from_secs(2),
            try_deadline: Duration::from_secs(5),
        }
    }
}

#[cfg(any(feature = "test-utilities", test))]
impl StreamRuntimes {
    /// Replaces the retry settings. Only available to tests.
    ///
    /// # Errors
    ///
    /// Returns the [`StreamRuntimesError`] for the first out-of-range setting.
    pub fn with_settings(mut self, settings: StreamSettings) -> Result<Self, StreamRuntimesError> {
        let first = settings.retry_initial_interval;
        if first.is_zero() || first > settings.retry_max_interval {
            return Err(StreamRuntimesError::RetryInitialInterval);
        }
        if settings.try_deadline.is_zero() {
            return Err(StreamRuntimesError::TryDeadline);
        }
        self.settings = settings;
        Ok(self)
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
}

impl TaskState {
    fn is_open(&self) -> bool {
        matches!(self, TaskState::Open(_))
    }

    fn task(&self) -> Option<WorkflowTask> {
        match self {
            TaskState::Open(task) => Some(*task),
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

    /// Starts and stops the Stream calls that the machines decided on.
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
    use super::*;
    use crate::test_help::stream_store::MemoryStore;
    use temporalio_streams::record::StoreLimits;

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
    }
}
