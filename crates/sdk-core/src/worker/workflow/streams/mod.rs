//! Runs the Stream calls of Workflow code against a Stream Store. A call runs while its Workflow
//! Task is open, as a Local Activity does, and its result comes back to the run as a local input.
//!
//! `calls` decides what runs and which activation gets each result, `manager` makes the Store
//! calls, and `marker` encodes the History marker that records the results.

mod calls;
pub(super) mod manager;
pub(super) mod marker;
mod read;
mod replay;

pub(in crate::worker::workflow) use calls::{Place, StreamJob, WorkflowStreamState};
pub(in crate::worker::workflow) use manager::Request as StreamRequest;
pub(crate) use manager::{StreamManager, StreamResolution};
pub(crate) use marker::{PeekedMarker, is_stream_marker, marker_details, peeked_marker};
pub(crate) use replay::MarkerReads;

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

/// The maximum number of Records in the page of a read whose command has no `max_records`.
const DEFAULT_PAGE_RECORDS: i32 = 256;

/// The maximum size of the Records in the page of a read whose command has no `max_bytes`.
const DEFAULT_PAGE_BYTES: i64 = 4 * 1024 * 1024;

const READ_CHECK_DEADLINE: Duration = Duration::from_secs(1);

/// The maximum length of a Store name, in bytes. Each marker in History holds the Store name of
/// its call, and the bound keeps the marker small. A call with a longer name fails its Workflow
/// Task. A Worker with a longer runtime name doesn't start, so the user finds out before any call.
const MAX_STORE_NAME_BYTES: usize = 4096;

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

/// The retry settings of a Worker's Stream calls. A call tries again when the Store reports
/// [`AnyReason::StoreUnavailable`](temporalio_streams::AnyReason::StoreUnavailable), or gives no
/// answer within `try_deadline`. If the call still waits to try again at the heartbeat of its
/// Workflow Task, completing the task would force a new one, which only adds events to History
/// while the Store stays down. So Core fails the task instead, and the server retries it later.
/// SDKs keep the defaults, and only tests change them. A Worker with a setting that isn't valid
/// fails to start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamSettings {
    /// The wait after the first failed try, 100 ms by default. Each later wait doubles. Core picks
    /// the actual wait at random within 20 % of it, so calls that failed together don't all retry
    /// together. It must be more than 0 and at most `retry_max_interval`.
    pub(crate) retry_initial_interval: Duration,
    /// The maximum wait between two tries before its random part, 2 s by default.
    pub(crate) retry_max_interval: Duration,
    /// How long one try waits for the Store, 5 s by default. It must be more than 0.
    pub(crate) try_deadline: Duration,
    /// The bound that a test sets in place of [`READ_CHECK_DEADLINE`].
    #[cfg(test)]
    pub(crate) read_check_deadline: Duration,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self {
            retry_initial_interval: Duration::from_millis(100),
            retry_max_interval: Duration::from_secs(2),
            try_deadline: Duration::from_secs(5),
            #[cfg(test)]
            read_check_deadline: READ_CHECK_DEADLINE,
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
        if self.try_deadline.is_zero() {
            return Err("The Stream setting `try_deadline` must be more than 0".to_string());
        }
        Ok(())
    }

    pub(crate) fn read_check_deadline(&self) -> Duration {
        #[cfg(test)]
        let deadline = self.read_check_deadline;
        #[cfg(not(test))]
        let deadline = READ_CHECK_DEADLINE;
        deadline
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
        let zero_deadline = StreamSettings {
            try_deadline: Duration::ZERO,
            ..settings
        };
        assert_eq!(
            zero_deadline.check(),
            Err("The Stream setting `try_deadline` must be more than 0".to_string())
        );
    }
}
