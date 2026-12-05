//! Runs the Store calls of a Worker. Each call is a separate tokio task.

use super::{StreamRuntimes, StreamSettings};
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    fmt,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use temporalio_client::jittered;
use temporalio_common::protos::{
    coresdk::external_data::{StreamAppendOffsets, StreamFailure, stream_append_result},
    temporal::api::{
        common::v1::{Payload, Payloads},
        failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    },
};
use temporalio_streams::{
    AnyReason, AppendReason, StreamError, StreamRuntime,
    proto::{StreamErrorReason, sdk::AppendRecordsRequest},
};
use tokio::{
    runtime::Handle,
    sync::watch,
    task::{AbortHandle, JoinSet},
};
use tracing::warn;

/// Maximum length in bytes of a failure message, as Workflow code gets it and a marker records it.
/// A Store can return error text of any size.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Maximum jitter of a retry wait, as a fraction of the wait. Client call retries use the same
/// value.
const RETRY_RANDOMIZATION: f64 = 0.2;

/// A request to start, stop or finish calls of a run.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // Most requests start a call
pub(crate) enum Request {
    Run(Call),
    /// Stops the call with this id, which then gives no result.
    Stop(u64),
    /// Finishes the appends of a Workflow that ended, one chain for each Stream, once the server
    /// accepts the last command. Others can read the Stream, so its Records still matter after the
    /// Workflow is done.
    Finish(Vec<Chain>),
}

/// The appends of one Stream that have no result when the Workflow ends, in command order.
#[derive(Debug, Default)]
pub(crate) struct Chain {
    /// The running call of the Stream. The chain sends its request again first, and the Store
    /// recognizes a write that it already has by the request id.
    pub(crate) running: Option<u64>,
    /// The calls that haven't started yet.
    pub(crate) queued: Vec<Call>,
}

/// A call to start, with the request that each of its tries sends.
#[derive(Debug)]
pub(crate) struct Call {
    pub(crate) call_id: u64,
    pub(crate) seq: u32,
    /// The Store name of the call's ref, which selects its runtime.
    pub(crate) store: String,
    pub(crate) op: Op,
}

impl Call {
    /// Returns an id that no other call of the process has. A late result of an evicted run must
    /// not match a call of the run that replaced it.
    pub(in crate::worker::workflow) fn next_id() -> u64 {
        static CALL_IDS: AtomicU64 = AtomicU64::new(0);
        CALL_IDS.fetch_add(1, Ordering::Relaxed)
    }
}

#[derive(Debug)]
pub(crate) enum Op {
    /// An append, with the request id that every try sends.
    Append(AppendRecordsRequest, String),
}

/// The result of a call, for the run that started it.
#[derive(Debug)]
pub(crate) struct StreamResolution {
    pub(crate) call_id: u64,
    pub(crate) seq: u32,
    pub(crate) outcome: Outcome,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    Append(stream_append_result::Result),
}

type Sink = Arc<dyn Fn(String, StreamResolution) + Send + Sync>;

/// The running calls, keyed by run id and call id.
type Tasks = Arc<Mutex<HashMap<String, HashMap<u64, Task>>>>;

struct Task {
    abort: AbortHandle,
    /// The failure of the last try, while the call waits to try again.
    outage: Option<String>,
    /// The call, so that the end of its Workflow can send it again.
    call: Arc<Call>,
}

/// Runs a Worker's Store calls on the Worker's tokio runtime, so a slow Store never blocks the
/// thread that drives the runs. Dropping it stops every call.
pub(crate) struct StreamManager {
    runtimes: StreamRuntimes,
    handle: Handle,
    sink: Sink,
    tasks: Tasks,
    /// The chains of each run whose last command the server hasn't accepted yet. If it never
    /// does, Core evicts the run, and another run sends those appends again.
    pending: Mutex<HashMap<String, Vec<Chain>>>,
    /// The chains of Workflows that ended. An eviction doesn't stop them, and the drop of the
    /// manager does.
    finishing: Mutex<JoinSet<()>>,
    /// The number of chains that haven't ended.
    open_chains: Arc<watch::Sender<usize>>,
}

/// Counts a chain as open for as long as it lives, also when it's aborted.
struct OpenChain(Arc<watch::Sender<usize>>);

impl OpenChain {
    fn new(open: &Arc<watch::Sender<usize>>) -> Self {
        open.send_modify(|count| *count += 1);
        Self(open.clone())
    }
}

impl Drop for OpenChain {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count -= 1);
    }
}

impl StreamManager {
    /// Creates a manager that runs calls on `handle`, and gives each result to `sink` with its run
    /// id.
    pub(crate) fn new(
        runtimes: StreamRuntimes,
        handle: Handle,
        sink: impl Fn(String, StreamResolution) + Send + Sync + 'static,
    ) -> Self {
        Self {
            runtimes,
            handle,
            sink: Arc::new(sink),
            tasks: Default::default(),
            pending: Default::default(),
            finishing: Default::default(),
            open_chains: Arc::new(watch::channel(0).0),
        }
    }

    /// Starts, stops and finishes calls of the run `run_id`.
    pub(crate) fn dispatch(&self, run_id: &str, requests: Vec<Request>) {
        // The lock stays held across each spawn, so the entry of a call is there even if the call
        // ends immediately.
        let mut tasks = self.tasks.lock();
        for request in requests {
            match request {
                Request::Run(call) => {
                    let call = Arc::new(call);
                    let abort = self.spawn(run_id, call.clone());
                    let run = tasks.entry(run_id.to_string()).or_default();
                    run.insert(
                        call.call_id,
                        Task {
                            abort,
                            outage: None,
                            call,
                        },
                    );
                }
                Request::Finish(chains) => {
                    let mut pending = self.pending.lock();
                    pending
                        .entry(run_id.to_string())
                        .or_default()
                        .extend(chains);
                }
                Request::Stop(call_id) => {
                    if let Some(run) = tasks.get_mut(run_id)
                        && let Some(task) = run.remove(&call_id)
                    {
                        task.abort.abort();
                        if run.is_empty() {
                            tasks.remove(run_id);
                        }
                    }
                }
            }
        }
    }

    /// Stops every call of the run. The run ignores a result that a call already sent.
    pub(crate) fn cancel_run(&self, run_id: &str) {
        // The server didn't accept the last command, so another run sends these appends again.
        self.pending.lock().remove(run_id);
        if let Some(run) = self.tasks.lock().remove(run_id) {
            for task in run.into_values() {
                task.abort.abort();
            }
        }
    }

    /// Returns the failure of the run's call that waits to retry after an outage. If several do,
    /// it's the one with the lowest call id.
    pub(crate) fn outage(&self, run_id: &str) -> Option<String> {
        let tasks = self.tasks.lock();
        let run = tasks.get(run_id)?;
        // A finished task that is still in the map gave no result, for example after a panic.
        run.iter()
            .filter(|(_, task)| task.outage.is_some() || task.abort.is_finished())
            .min_by_key(|(call_id, _)| *call_id)
            .map(|(_, task)| {
                task.outage.clone().unwrap_or_else(|| {
                    "StreamStoreUnavailable: A Stream Store task ended without a result".to_string()
                })
            })
    }

    fn spawn(&self, run_id: &str, call: Arc<Call>) -> AbortHandle {
        let runtime = self.runtime(&call);
        let settings = self.runtimes.settings;
        let note = Note {
            tasks: self.tasks.clone(),
            run_id: run_id.to_string(),
            call_id: call.call_id,
            what: call.to_string(),
        };
        let sink = self.sink.clone();
        let task = self.handle.spawn(async move {
            let outcome = run(&runtime, &call.op, settings, &note).await;
            if note.end() {
                sink(
                    note.run_id,
                    StreamResolution {
                        call_id: call.call_id,
                        seq: call.seq,
                        outcome,
                    },
                );
            }
        });
        task.abort_handle()
    }

    /// Starts the chains of the run's last command, because the server accepted it. A running
    /// call stops, and its chain sends it again. A running call that already answered isn't sent
    /// again, because the Store wrote it or refused it for good.
    pub(crate) fn completion_accepted(&self, run_id: &str) {
        let Some(chains) = self.pending.lock().remove(run_id) else {
            return;
        };
        let mut tasks = self.tasks.lock();
        for chain in chains {
            let running = chain.running.and_then(|call_id| {
                let task = tasks.get_mut(run_id)?.remove(&call_id)?;
                task.abort.abort();
                Some(task.call)
            });
            let calls = running
                .into_iter()
                .chain(chain.queued.into_iter().map(Arc::new));
            self.finish(run_id, calls.collect());
        }
        if tasks.get(run_id).is_some_and(HashMap::is_empty) {
            tasks.remove(run_id);
        }
    }

    /// Sends the calls of one chain in order, with one try each that waits up to `try_deadline`.
    /// Their results go nowhere, because the Workflow has ended.
    fn finish(&self, run_id: &str, calls: Vec<Arc<Call>>) {
        if calls.is_empty() {
            return;
        }
        let calls: Vec<_> = (calls.into_iter())
            .map(|call| (self.runtime(&call), call))
            .collect();
        let deadline = self.runtimes.settings.try_deadline;
        let (run_id, open) = (run_id.to_string(), OpenChain::new(&self.open_chains));
        let mut finishing = self.finishing.lock();
        // A chain that ended keeps its entry until someone joins it.
        while let Some(ended) = finishing.try_join_next() {
            if let Err(error) = ended
                && error.is_panic()
            {
                warn!("A chain of Stream appends after the end of a Workflow panicked");
            }
        }
        finishing.spawn_on(
            async move {
                let _open = open;
                let total = calls.len();
                for (sent, (runtime, call)) in calls.into_iter().enumerate() {
                    let Op::Append(request, request_id) = &call.op;
                    let send = runtime.append_records(request.clone(), request_id.clone());
                    let error = match tokio::time::timeout(deadline, send).await {
                        Ok(Ok(_)) => continue,
                        // A fenced answer means that the Store has a newer attempt of this run,
                        // so another writer is active and the chain stops.
                        Ok(Err(error))
                            if !is_outage(&error) && error.reason != AppendReason::Fenced =>
                        {
                            warn!(%run_id, seq = call.seq, "The {call} failed after its Workflow \
                                  ended: {error}");
                            continue;
                        }
                        Ok(Err(error)) => error.to_string(),
                        Err(_) => format!("no answer in {deadline:?}"),
                    };
                    // That try may still take effect, so no later append of the Stream can go.
                    let skipped = total - sent - 1;
                    warn!(%run_id, seq = call.seq, skipped, "The {call} failed after its Workflow \
                          ended, and the later appends of its Stream don't go: {error}");
                    break;
                }
            },
            &self.handle,
        );
    }

    /// Waits until the chains of the Workflows that ended are done, for at most `try_deadline`. A
    /// long chain could otherwise hold a Worker shutdown for one try deadline per append. A chain
    /// that still runs then stops when the manager is dropped.
    pub(crate) async fn wait_for_finishing(&self) {
        let mut open = self.open_chains.subscribe();
        let deadline = self.runtimes.settings.try_deadline;
        if tokio::time::timeout(deadline, open.wait_for(|count| *count == 0))
            .await
            .is_err()
        {
            let count = *open.borrow();
            warn!(
                count,
                "Shutdown stops waiting for the chains of Stream appends after the end of \
                  a Workflow, and they stop when the Worker is freed"
            );
        }
    }

    fn runtime(&self, call: &Call) -> Arc<StreamRuntime> {
        (self.runtimes.get(&call.store).cloned())
            .expect("The run starts no call on a Store with no runtime")
    }
}

impl fmt::Display for Call {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Op::Append(request, _) = &self.op;
        let stream_id = request.r#ref.as_ref().map_or("", |stream| &stream.id);
        write!(
            f,
            "append of Stream \"{stream_id}\" on Store \"{}\"",
            self.store
        )
    }
}

impl Drop for StreamManager {
    fn drop(&mut self) {
        for run in self.tasks.lock().drain() {
            for task in run.1.into_values() {
                task.abort.abort();
            }
        }
    }
}

async fn run(runtime: &StreamRuntime, op: &Op, settings: StreamSettings, note: &Note) -> Outcome {
    match op {
        Op::Append(request, request_id) => {
            let send = || runtime.append_records(request.clone(), request_id.clone());
            let answer = tries(settings, note, send).await;
            Outcome::Append(match answer {
                Ok(appended) => stream_append_result::Result::Appended(StreamAppendOffsets {
                    first_offset: appended.first_offset,
                    last_offset: appended.last_offset,
                }),
                Err(error) => stream_append_result::Result::Failure(recorded(&error)),
            })
        }
    }
}

/// Sends the request, and sends it again while the Store reports an outage or gives no answer.
/// The loop has no time limit, because the run fails its Workflow Task at the heartbeat. The
/// request id lets the Store recognize a resend.
async fn tries<T, R, F>(
    settings: StreamSettings,
    note: &Note,
    mut send: impl FnMut() -> F,
) -> Result<T, StreamError<R>>
where
    R: Copy + From<AnyReason> + Into<StreamErrorReason>,
    F: Future<Output = Result<T, StreamError<R>>>,
{
    let mut waits = retry_waits(&settings);
    loop {
        let error = match tokio::time::timeout(settings.try_deadline, send()).await {
            Ok(Err(error)) if is_outage(&error) => error,
            Ok(answer) => return answer,
            Err(_) => StreamError::store_unavailable(format!(
                "The Store gave no answer in {:?}",
                settings.try_deadline
            )),
        };
        note.set(&error);
        tokio::time::sleep(next_wait(&mut waits)).await;
    }
}

/// Returns the waits between tries, which double from `retry_initial_interval` up to
/// `retry_max_interval`.
fn retry_waits(settings: &StreamSettings) -> ExponentialBackoff {
    ExponentialBuilder::new()
        .with_min_delay(settings.retry_initial_interval)
        .with_factor(2.0)
        .with_max_delay(settings.retry_max_interval)
        .without_max_times()
        .build()
}

/// Returns the next wait, with random jitter of up to [`RETRY_RANDOMIZATION`], so that many runs
/// don't retry at the same moment.
fn next_wait(waits: &mut ExponentialBackoff) -> Duration {
    jittered(waits.next().unwrap_or_default(), RETRY_RANDOMIZATION)
}

/// A call's handle to its own entry in the manager.
struct Note {
    tasks: Tasks,
    run_id: String,
    call_id: u64,
    what: String,
}

impl Note {
    /// Keeps the failure of a try while the call waits for the next one.
    fn set(&self, error: &dyn fmt::Display) {
        let mut tasks = self.tasks.lock();
        let task = tasks
            .get_mut(&self.run_id)
            .and_then(|run| run.get_mut(&self.call_id));
        if let Some(task) = task {
            task.outage = Some(format!(
                "StreamStoreUnavailable: {}: {}",
                self.what,
                cut(error.to_string())
            ));
        }
    }

    /// Removes the task. Returns false for a call that was stopped, which gives no result.
    fn end(&self) -> bool {
        let mut tasks = self.tasks.lock();
        let Some(run) = tasks.get_mut(&self.run_id) else {
            return false;
        };
        let ended = run.remove(&self.call_id).is_some();
        if run.is_empty() {
            tasks.remove(&self.run_id);
        }
        ended
    }
}

/// Returns true if `error` reports a Store outage, so a retry may succeed.
pub(super) fn is_outage<R: Copy + Into<StreamErrorReason>>(error: &StreamError<R>) -> bool {
    error.reason.into() == StreamErrorReason::StoreUnavailable
}

/// Returns the reason and message of `error`, as a marker records them.
pub(super) fn recorded<R: Copy + Into<StreamErrorReason>>(error: &StreamError<R>) -> StreamFailure {
    StreamFailure {
        reason: error.reason.into().as_str_name().to_string(),
        message: cut(error.message.clone()),
    }
}

/// Returns the failure that Workflow code gets for a recorded one. Its type is the reason's
/// token, and its details hold the encoded `StreamErrorDetails`.
pub(super) fn failure_of(recorded: &StreamFailure) -> Failure {
    let reason = StreamErrorReason::from_str_name(&recorded.reason)
        .expect("The decode of a marker checks the reason of each failure");
    let error = StreamError {
        reason,
        message: recorded.message.clone(),
    };
    Failure {
        message: recorded.message.clone(),
        failure_info: Some(FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: error.token(),
                non_retryable: !is_outage(&error),
                details: Some(Payloads {
                    payloads: vec![Payload {
                        metadata: HashMap::from([
                            ("encoding".to_string(), b"binary/protobuf".to_vec()),
                            (
                                "messageType".to_string(),
                                b"temporal.api.stream.v1.StreamErrorDetails".to_vec(),
                            ),
                        ]),
                        data: error.details(),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

/// Cuts `text` on a character boundary to at most [`MAX_FAILURE_MESSAGE_BYTES`], with `...` at the
/// end.
fn cut(text: String) -> String {
    if text.len() <= MAX_FAILURE_MESSAGE_BYTES {
        return text;
    }
    let mut end = MAX_FAILURE_MESSAGE_BYTES - "...".len();
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::stream_store::{MemoryStore, Op as StoreOp, Request as StoreRequest};
    use futures_util::future::BoxFuture;
    use prost::Message;
    use prost_types::Timestamp;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use temporalio_streams::{
        AnyError, AppendError, CreateError, DescribeError, ReadError, StreamStore,
        proto::{
            self as store_proto, AppendRecord, CreateStreamRequest, Producer, StreamErrorDetails,
            WorkflowProducer, WorkflowTaskAttempt, producer::Kind, sdk::StreamRef,
        },
        record::StoreLimits,
    };
    use tokio::sync::mpsc;

    type Results = mpsc::UnboundedReceiver<(String, StreamResolution)>;

    /// Returns a manager of a Store that has the Stream `s`.
    async fn manager() -> (Arc<MemoryStore>, StreamManager, Results) {
        let store = memory_store().await;
        let (manager, results) = manager_of(store.clone());
        (store, manager, results)
    }

    /// Returns a Store in memory that has the Stream `s`.
    async fn memory_store() -> Arc<MemoryStore> {
        let store = Arc::new(MemoryStore::default());
        let create = CreateStreamRequest {
            stream_id: "s".to_string(),
            ..Default::default()
        };
        store.create_stream(create, "c".to_string()).await.unwrap();
        store
    }

    fn manager_of(store: Arc<dyn StreamStore>) -> (StreamManager, Results) {
        let runtime = StreamRuntime::new(store, StoreLimits::default());
        let runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))]);
        let (tx, rx) = mpsc::unbounded_channel();
        let sink = move |run_id, resolution| tx.send((run_id, resolution)).unwrap();
        (StreamManager::new(runtimes, Handle::current(), sink), rx)
    }

    /// A Store that answers each append after `delay`.
    struct SlowStore {
        inner: Arc<MemoryStore>,
        delay: Duration,
    }

    impl StreamStore for SlowStore {
        fn create_stream(
            &self,
            request: CreateStreamRequest,
            request_id: String,
        ) -> BoxFuture<'_, Result<store_proto::CreateStreamResponse, CreateError>> {
            self.inner.create_stream(request, request_id)
        }

        fn append_records(
            &self,
            request: store_proto::AppendRecordsRequest,
            request_id: String,
        ) -> BoxFuture<'_, Result<store_proto::AppendRecordsResponse, AppendError>> {
            Box::pin(async move {
                tokio::time::sleep(self.delay).await;
                self.inner.append_records(request, request_id).await
            })
        }

        fn read_records(
            &self,
            request: store_proto::ReadRecordsRequest,
        ) -> BoxFuture<'_, Result<store_proto::ReadRecordsResponse, ReadError>> {
            self.inner.read_records(request)
        }

        fn describe_stream(
            &self,
            request: store_proto::DescribeStreamRequest,
        ) -> BoxFuture<'_, Result<store_proto::DescribeStreamResponse, DescribeError>> {
            self.inner.describe_stream(request)
        }
    }

    fn stream() -> StreamRef {
        StreamRef {
            id: "s".to_string(),
            store: "mem".to_string(),
        }
    }

    fn producer() -> Option<Producer> {
        Some(Producer {
            kind: Some(Kind::Workflow(WorkflowProducer {
                namespace: "n".to_string(),
                workflow_id: "w".to_string(),
                run_id: "r".to_string(),
                workflow_task_id: 0,
                attempt: Some(WorkflowTaskAttempt {
                    started_event_id: 3,
                    attempt: 1,
                    started_time: Some(Timestamp::default()),
                }),
            })),
        })
    }

    fn append(call_id: u64) -> Request {
        Request::Run(Call {
            call_id,
            seq: 1,
            store: "mem".to_string(),
            op: Op::Append(
                AppendRecordsRequest {
                    r#ref: Some(stream()),
                    producer: producer(),
                    records: vec![AppendRecord {
                        body: Some(Payload::default()),
                    }],
                },
                format!("r{call_id}"),
            ),
        })
    }

    /// Returns the call of `append(call_id)`.
    fn call(call_id: u64) -> Call {
        let Request::Run(call) = append(call_id) else {
            unreachable!("An append is a call to run");
        };
        call
    }

    fn request_ids(store: &MemoryStore) -> Vec<String> {
        (store.requests().into_iter())
            .map(|StoreRequest::Append(_, request_id)| request_id)
            .collect()
    }

    /// Starts call 1, and finishes it and call 2, which hasn't started, at the end of the run.
    async fn finish_after_a_running_call(manager: &StreamManager) {
        manager.dispatch("r", vec![append(1)]);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let chain = Chain {
            running: Some(1),
            queued: vec![call(2)],
        };
        manager.dispatch("r", vec![Request::Finish(vec![chain])]);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_finish_waits_until_the_server_accepts_the_last_command() {
        let (store, manager, mut results) = manager().await;
        store.hold(StoreOp::Append);
        finish_after_a_running_call(&manager).await;
        assert_eq!(request_ids(&store), ["r1"]);
        manager.completion_accepted("r");
        store.release();
        manager.wait_for_finishing().await;
        // The running call goes again as the same request, and the waiting one follows. The run
        // gets no result.
        assert_eq!(request_ids(&store), ["r1", "r1", "r2"]);
        assert_eq!(store.records("s").len(), 2);
        assert!(results.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn an_eviction_before_the_server_accepts_the_last_command_finishes_nothing() {
        let (store, manager, _results) = manager().await;
        store.hold(StoreOp::Append);
        finish_after_a_running_call(&manager).await;
        manager.cancel_run("r");
        manager.completion_accepted("r");
        store.release();
        manager.wait_for_finishing().await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(request_ids(&store), ["r1"]);
        assert!(store.records("s").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_chain_stops_at_a_try_with_no_answer() {
        let (store, manager, _results) = manager().await;
        store.hold(StoreOp::Append);
        let chain = Chain {
            running: None,
            queued: vec![call(1), call(2)],
        };
        manager.dispatch("r", vec![Request::Finish(vec![chain])]);
        manager.completion_accepted("r");
        manager.wait_for_finishing().await;
        // The wait and the try of call 1 end at the same moment, and the test runs first.
        tokio::time::sleep(Duration::from_millis(10)).await;
        // That try may still take effect, so the later append of the Stream doesn't go.
        assert_eq!(request_ids(&store), ["r1"]);
    }

    /// Finishes calls 1 and 2 of the Stream `s` at the end of a run, and returns the request ids
    /// that the Store got.
    async fn finish_two(store: &MemoryStore, manager: &StreamManager) -> Vec<String> {
        let chain = Chain {
            running: None,
            queued: vec![call(1), call(2)],
        };
        manager.dispatch("r", vec![Request::Finish(vec![chain])]);
        manager.completion_accepted("r");
        manager.wait_for_finishing().await;
        request_ids(store)
    }

    #[tokio::test(start_paused = true)]
    async fn a_chain_stops_at_an_outage() {
        let (store, manager, _results) = manager().await;
        store.fail(
            StoreOp::Append,
            AnyError::store_unavailable("The Store is down"),
            1,
        );
        // The Store may still write call 1, so call 2 can't go before it.
        assert_eq!(finish_two(&store, &manager).await, ["r1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_chain_stops_at_a_fenced_append() {
        let (store, manager, _results) = manager().await;
        let Some(Producer {
            kind: Some(Kind::Workflow(mut newer)),
        }) = producer()
        else {
            unreachable!("The test Producer is a Workflow");
        };
        newer.attempt.as_mut().unwrap().started_event_id = 9;
        let write = store_proto::AppendRecordsRequest {
            stream_id: "s".to_string(),
            producer: Some(Producer {
                kind: Some(Kind::Workflow(newer)),
            }),
            records: vec![AppendRecord {
                body: Some(Payload::default()),
            }],
        };
        store
            .append_records(write, "newer".to_string())
            .await
            .unwrap();
        // A newer attempt of the run wrote, so another writer is active.
        assert_eq!(finish_two(&store, &manager).await, ["newer", "r1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_chain_goes_on_after_a_final_refusal() {
        let (store, manager, _results) = manager().await;
        store.fail(
            StoreOp::Append,
            AnyError::invalid_argument("The Store refuses it"),
            1,
        );
        assert_eq!(finish_two(&store, &manager).await, ["r1", "r2"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_shutdown_waits_for_a_slow_chain_up_to_the_try_deadline_and_a_drop_stops_it() {
        let store = memory_store().await;
        let slow = SlowStore {
            inner: store.clone(),
            delay: Duration::from_secs(3),
        };
        let (manager, _results) = manager_of(Arc::new(slow));
        let chain = Chain {
            running: None,
            queued: vec![call(1), call(2), call(3)],
        };
        manager.dispatch("r", vec![Request::Finish(vec![chain])]);
        manager.completion_accepted("r");
        let started = tokio::time::Instant::now();
        manager.wait_for_finishing().await;
        // Each append takes 3 s, so the wait ends at the 5 s try deadline, after the first one.
        assert_eq!(started.elapsed(), Duration::from_secs(5));
        assert_eq!(store.records("s").len(), 1);
        // The chain goes on while the manager lives.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(store.records("s").len(), 2);
        // Call 3 runs until 9 s, but the drop stops it.
        drop(manager);
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(store.records("s").len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_try_with_no_answer_is_an_outage() {
        let (store, manager, mut results) = manager().await;
        store.hold(StoreOp::Append);
        manager.dispatch("r", vec![append(1)]);
        tokio::time::sleep(Duration::from_millis(5010)).await;
        let outage = "StreamStoreUnavailable: append of Stream \"s\" on Store \"mem\": \
                      stream_store_unavailable: The Store gave no answer in 5s";
        assert_eq!(manager.outage("r").as_deref(), Some(outage));
        store.release();
        let (run_id, resolution) = results.recv().await.unwrap();
        assert_eq!(run_id, "r");
        assert!(matches!(
            resolution.outcome,
            Outcome::Append(stream_append_result::Result::Appended(_))
        ));
        assert_eq!(manager.outage("r"), None);
        let tries = store.requests();
        assert!(tries.len() >= 2, "{tries:?}");
        assert!(tries.windows(2).all(|pair| pair[0] == pair[1]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_stops_the_calls_of_a_run_and_their_outage() {
        let (store, manager, mut results) = manager().await;
        let down = || AnyError::store_unavailable("The Store is down");
        store.fail(StoreOp::Append, down(), usize::MAX);
        manager.dispatch("a", vec![append(1), append(2), append(3)]);
        manager.dispatch("b", vec![append(4)]);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(manager.outage("a").is_some());
        manager.dispatch("a", vec![Request::Stop(3)]);
        let tries_of_3 = || {
            let requests = store.requests().into_iter();
            requests
                .filter(|StoreRequest::Append(_, id)| id == "r3")
                .count()
        };
        let tries = tries_of_3();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(tries_of_3(), tries);
        manager.cancel_run("a");
        assert_eq!(manager.outage("a"), None);
        assert!(manager.outage("b").is_some());
        store.fail(StoreOp::Append, down(), 0);
        let (run_id, resolution) = results.recv().await.unwrap();
        assert_eq!((run_id.as_str(), resolution.call_id), ("b", 4));
        assert!(matches!(
            resolution.outcome,
            Outcome::Append(stream_append_result::Result::Appended(_))
        ));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(results.try_recv().is_err());
        let after = store.requests().len();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(store.requests().len(), after);
    }

    /// Returns a failure message of at least `bytes` bytes. Its characters have 1 to 4 bytes, so
    /// a cut can fall inside one.
    fn message(rng: &mut StdRng, bytes: usize) -> String {
        let chars = ['x', 'é', '€', '𝄞'];
        let mut message: String = (0..rng.random_range(0..8))
            .map(|_| chars[rng.random_range(0..4)])
            .collect();
        let fill = chars[rng.random_range(0..4)];
        let count = bytes
            .saturating_sub(message.len())
            .div_ceil(fill.len_utf8());
        message.push_str(&fill.to_string().repeat(count));
        message
    }

    // The failure is built from what a marker records, so a replay gives the same one as the
    // first run. A long message is cut on a character boundary.
    #[test]
    fn a_failure_reads_back_as_the_failure_of_its_call() {
        let reasons: Vec<StreamErrorReason> = (0..)
            .map_while(|number| StreamErrorReason::try_from(number).ok())
            .collect();
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let reason = reasons[rng.random_range(0..reasons.len())];
            // Most messages are near the cut, and the others far below or above it.
            let bytes = match rng.random_range(0..10) {
                0..=5 => rng.random_range(4070..4100),
                6..=7 => rng.random_range(0..50),
                _ => rng.random_range(0..10_000),
            };
            let text = message(&mut rng, bytes);
            let error = StreamError {
                reason,
                message: text.clone(),
            };
            let read_back = failure_of(&recorded(&error));
            let kept = &read_back.message;
            if text.len() <= 4096 {
                assert_eq!(*kept, text, "seed {seed}");
            } else {
                let start = kept.strip_suffix("...");
                let start = start.unwrap_or_else(|| panic!("seed {seed}: no `...`"));
                assert!(text.starts_with(start) && kept.len() <= 4096, "seed {seed}");
                let next = text[start.len()..].chars().next().unwrap();
                assert!(kept.len() + next.len_utf8() > 4096, "seed {seed}");
            }
            // The type of the failure is the token of the reason, its details hold the reason,
            // and only an outage may be tried again.
            let details = StreamErrorDetails {
                reason: reason as i32,
            };
            let payload = Payload {
                metadata: HashMap::from([
                    ("encoding".to_string(), b"binary/protobuf".to_vec()),
                    (
                        "messageType".to_string(),
                        b"temporal.api.stream.v1.StreamErrorDetails".to_vec(),
                    ),
                ]),
                data: details.encode_to_vec(),
                ..Default::default()
            };
            let name = reason.as_str_name().strip_prefix("STREAM_ERROR_REASON_");
            let info = ApplicationFailureInfo {
                r#type: format!("stream_{}", name.unwrap().to_ascii_lowercase()),
                non_retryable: reason != StreamErrorReason::StoreUnavailable,
                details: Some(Payloads {
                    payloads: vec![payload],
                }),
                ..Default::default()
            };
            let expected = Failure {
                message: kept.clone(),
                failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
                ..Default::default()
            };
            assert_eq!(read_back, expected, "seed {seed}: {reason:?}");
        }
    }
}
