//! Runs the Store calls of a Worker. Each call is a separate tokio task.
//!
//! # Outages
//!
//! A try hits an outage when the Store reports `StoreUnavailable` or gives no answer within
//! `try_deadline`. The call then waits and sends the same request again, so the Store can tell the
//! resend from a new write. It has no time limit of its own, because the Workflow Task sets one.
//! At the heartbeat of the task, if a call still waits out an outage, the run fails the Workflow
//! Task with `StreamStoreUnavailable` instead of completing it. Completing the task would force a
//! new task, which only adds events to History while the Store is down. The server then retries
//! the task, and its new attempt sends the append again. A call whose task ended with no answer,
//! as after a panic, counts as an outage at the heartbeat too.
//!
//! Any other answer is final. Workflow code gets it as the result, and a marker records it.

use super::{StreamRuntimes, StreamSettings, read::ReadDone};
use crate::{
    telemetry::metrics::{FailureReason, MetricsContext, failure_reason},
    worker::workflow::WFMachinesError,
};
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    fmt,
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
    AnyReason, AppendError, ReadError, ReadPage, StreamError, StreamRuntime,
    proto::{
        AppendRecordsResponse, StreamErrorReason,
        sdk::{AppendRecordsRequest, ReadRecordsRequest},
    },
};
use tokio::{runtime::Handle, task::AbortHandle, time::Instant};

/// Maximum length in bytes of a failure message, as Workflow code gets it and a marker records it.
/// A Store can return error text of any size, and the marker must stay under its size limit.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Maximum jitter of a retry wait, as a fraction of the wait. Client call retries use the same
/// value.
const RETRY_RANDOMIZATION: f64 = 0.2;

/// The shortest time between two Store calls of a read, when the Store answers with no Record
/// before the wait of the read is over.
pub(super) const MIN_ASK_AGAIN: Duration = Duration::from_millis(100);

/// A request to start or stop a call of a run.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // Most requests start a call
pub(crate) enum Request {
    Run(Call),
    /// Stops the call with this id, which then gives no result.
    Stop(u64),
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
    Read(ReadCall),
}

/// The result of a call, for the run that started it.
#[derive(Debug)]
pub(crate) struct ReadCall {
    /// The request of each try, with the `after_offset` and the page size of the read.
    pub(crate) request: ReadRecordsRequest,
    /// How long the read waits for a Record.
    pub(crate) wait: Duration,
    /// True for a check, which is one try with no wait.
    pub(crate) check: bool,
    pub(crate) last_try: LastTry,
}

/// The failure of the last try of a read, while the read waits to try again. The run fails its
/// Workflow Task if a read has one when the read time is over, at the completion or at the
/// heartbeat.
pub(crate) type LastTry = Arc<Mutex<Option<StreamFailure>>>;

#[derive(Debug)]
pub(crate) struct StreamResolution {
    pub(crate) call_id: u64,
    pub(crate) seq: u32,
    pub(crate) outcome: Outcome,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    Append(stream_append_result::Result),
    Read(ReadDone),
}

type Sink = Arc<dyn Fn(String, StreamResolution) + Send + Sync>;

/// The running calls, keyed by run id and call id.
type Tasks = Arc<Mutex<HashMap<String, HashMap<u64, Task>>>>;

const TASK_ENDED: &str = "StreamStoreUnavailable: A Stream Store task ended without a result";

struct Task {
    is_read: bool,
    abort: AbortHandle,
    /// The failure of the last try, while the call waits to try again.
    outage: Option<String>,
}

/// Runs a Worker's Store calls on the Worker's tokio runtime, so a slow Store never blocks the
/// thread that drives the runs. Dropping it stops every call.
pub(crate) struct StreamManager {
    runtimes: StreamRuntimes,
    handle: Handle,
    sink: Sink,
    tasks: Tasks,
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
        }
    }

    /// Starts and stops calls of the run `run_id`. `metrics` returns the metrics context of a
    /// Store, so that each call counts under the label of its own Store.
    pub(crate) fn dispatch(
        &self,
        run_id: &str,
        requests: Vec<Request>,
        mut metrics: impl FnMut(&str) -> MetricsContext,
    ) {
        // Hold the lock across each spawn. A call that ends immediately removes its entry, so the
        // entry must be there first.
        let mut tasks = self.tasks.lock();
        for request in requests {
            match request {
                Request::Run(call) => {
                    let call_id = call.call_id;
                    let is_read = matches!(call.op, Op::Read(_));
                    let metrics = metrics(&call.store);
                    let abort = self.spawn(run_id, call, metrics);
                    let run = tasks.entry(run_id.to_string()).or_default();
                    run.insert(
                        call_id,
                        Task {
                            is_read,
                            abort,
                            outage: None,
                        },
                    );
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
        if let Some(run) = self.tasks.lock().remove(run_id) {
            for task in run.into_values() {
                task.abort.abort();
            }
        }
    }

    /// Returns the failure of the run's call that waits to retry after an outage. If several do,
    /// it's the one with the lowest call id, so the message doesn't depend on the order of a map.
    pub(crate) fn outage(&self, run_id: &str) -> Option<String> {
        let tasks = self.tasks.lock();
        let run = tasks.get(run_id)?;
        // A finished task that is still in the map gave no result, for example after a panic.
        run.iter()
            .filter(|(_, task)| task.outage.is_some() || task.abort.is_finished())
            .min_by_key(|(call_id, _)| *call_id)
            .map(|(_, task)| {
                task.outage
                    .clone()
                    .unwrap_or_else(|| TASK_ENDED.to_string())
            })
    }

    pub(super) fn check_read_tasks(&self, run_id: &str) -> Result<(), WFMachinesError> {
        // A read whose task ended with no result must not turn into a page with no Record when the
        // read time is over.
        if self.tasks.lock().get(run_id).is_some_and(|run| {
            run.values()
                .any(|task| task.is_read && task.abort.is_finished())
        }) {
            return Err(WFMachinesError::Stream(TASK_ENDED.to_string()));
        }
        Ok(())
    }

    fn spawn(&self, run_id: &str, call: Call, metrics: MetricsContext) -> AbortHandle {
        let Call {
            call_id,
            seq,
            store,
            op,
        } = call;
        let (what, stream) = match &op {
            Op::Append(request, _) => ("append", &request.r#ref),
            Op::Read(read) => ("read", &read.request.r#ref),
        };
        let stream_id = stream.as_ref().map_or("", |stream| &stream.id);
        let runtime = (self.runtimes.get(&store).cloned())
            .expect("The run starts no call on a Store with no runtime");
        let settings = self.runtimes.settings;
        let note = Note {
            tasks: self.tasks.clone(),
            run_id: run_id.to_string(),
            call_id,
            what: format!("{what} of Stream \"{stream_id}\" on Store \"{store}\""),
        };
        let sink = self.sink.clone();
        let task = self.handle.spawn(async move {
            let outcome = run(&runtime, seq, op, settings, &note, &metrics).await;
            if note.end() {
                sink(
                    note.run_id,
                    StreamResolution {
                        call_id,
                        seq,
                        outcome,
                    },
                );
            }
        });
        task.abort_handle()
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

async fn run(
    runtime: &StreamRuntime,
    seq: u32,
    op: Op,
    settings: StreamSettings,
    note: &Note,
    metrics: &MetricsContext,
) -> Outcome {
    match op {
        Op::Append(request, request_id) => {
            let answer = append(runtime, request, request_id, settings, note, metrics).await;
            Outcome::Append(match answer {
                Ok(appended) => stream_append_result::Result::Appended(StreamAppendOffsets {
                    first_offset: appended.first_offset,
                    last_offset: appended.last_offset,
                }),
                Err(error) => stream_append_result::Result::Failure(recorded(&error)),
            })
        }
        Op::Read(read) => {
            let stream = (read.request.r#ref.clone()).expect("A read has the ref of its command");
            let after_offset = read.request.after_offset.clone();
            let page = read_page(runtime, read, settings, metrics).await;
            let page = page
                .and_then(|page| {
                    // The runtime gives one Record also when it's over the `max_bytes` of the
                    // request. A Record over the limit of a Workflow Task fits in no task.
                    if super::read::record_bytes(&page.response.records)
                        > super::MAX_TASK_RECORD_BYTES
                    {
                        return Err(ReadError::new(
                            AnyReason::Unsupported,
                            format!(
                                "A Stream Record exceeds the {}-byte Workflow Task limit",
                                super::MAX_TASK_RECORD_BYTES
                            ),
                        ));
                    }
                    Ok(page)
                })
                .map_err(|error| recorded(&error));
            Outcome::Read(ReadDone::new(&stream, seq, after_offset, page))
        }
    }
}

/// Reads one page for a live read. A check makes one Store call with no wait. Any other read
/// asks the Store again, no sooner than [`MIN_ASK_AGAIN`] after the last call, until a Record
/// comes or the wait is over. It also tries again after an outage, and keeps the failure of that
/// try in `last_try`, where the run checks it.
async fn read_page(
    runtime: &StreamRuntime,
    read: ReadCall,
    settings: StreamSettings,
    metrics: &MetricsContext,
) -> Result<ReadPage, ReadError> {
    let ReadCall {
        mut request,
        wait,
        check,
        last_try,
    } = read;
    if check {
        request.wait = None;
        let deadline = settings.read_check_deadline;
        return read_attempt(runtime, request, deadline, metrics).await;
    }
    // A time past the end of the clock never ends the wait.
    let wait_until = Instant::now().checked_add(wait);
    let mut waits = retry_waits(&settings);
    let longest = prost_types::Duration {
        seconds: i64::MAX,
        nanos: 0,
    };
    loop {
        let wait = wait_until.map_or(wait, |at| at.saturating_duration_since(Instant::now()));
        request.wait = (!wait.is_zero()).then(|| wait.try_into().unwrap_or(longest));
        // The Store can take the whole wait to answer, so the deadline of the try adds it.
        let deadline = settings.try_deadline.saturating_add(wait);
        let asked = Instant::now();
        let answer = read_attempt(runtime, request.clone(), deadline, metrics).await;
        match answer {
            Ok(page) => {
                *last_try.lock() = None;
                let left = wait_until.map(|at| at.saturating_duration_since(Instant::now()));
                if !page.response.records.is_empty() || left.is_some_and(|left| left.is_zero()) {
                    return Ok(page);
                }
                let next = asked + MIN_ASK_AGAIN;
                match wait_until {
                    Some(at) if next >= at => {
                        tokio::time::sleep_until(at).await;
                        return Ok(page);
                    }
                    _ => tokio::time::sleep_until(next).await,
                }
                waits = retry_waits(&settings);
            }
            Err(error) if !is_outage(&error) => {
                *last_try.lock() = None;
                return Err(error);
            }
            Err(error) => {
                *last_try.lock() = Some(recorded(&error));
                tokio::time::sleep(next_wait(&mut waits)).await;
            }
        }
    }
}

/// Runs one try of a read. The metrics count the try only if its request reached the Store.
async fn read_attempt(
    runtime: &StreamRuntime,
    request: ReadRecordsRequest,
    deadline: Duration,
    metrics: &MetricsContext,
) -> Result<ReadPage, ReadError> {
    let mut started = false;
    let read = runtime.read_records_observed(
        request,
        true,
        || {
            started = true;
            metrics.stream_read_executed();
        },
        |count| metrics.stream_read_records(count as u64),
    );
    let answer = tokio::time::timeout(deadline, read)
        .await
        .unwrap_or_else(|_| {
            Err(StreamError::store_unavailable(format!(
                "The Store gave no answer in {deadline:?}"
            )))
        });
    if started && let Err(error) = &answer {
        failed(metrics, error).stream_read_execution_failed();
    }
    answer
}

/// Sends the append, and sends it again while the Store reports an outage or gives no answer.
/// The loop has no time limit, because the run fails its Workflow Task at the heartbeat. The
/// request id lets the Store recognize a resend.
async fn append(
    runtime: &StreamRuntime,
    request: AppendRecordsRequest,
    request_id: String,
    settings: StreamSettings,
    note: &Note,
    metrics: &MetricsContext,
) -> Result<AppendRecordsResponse, AppendError> {
    let mut waits = retry_waits(&settings);
    loop {
        let mut started = None;
        let send = runtime.append_records_with_start(request.clone(), request_id.clone(), || {
            started = Some(Instant::now());
            metrics.stream_append_executed();
        });
        let answer = tokio::time::timeout(settings.try_deadline, send)
            .await
            .unwrap_or_else(|_| {
                Err(StreamError::store_unavailable(format!(
                    "The Store gave no answer in {:?}",
                    settings.try_deadline
                )))
            });
        if let Some(started) = started {
            metrics.stream_append_exec_latency(started.elapsed());
            if let Err(error) = &answer {
                failed(metrics, error).stream_append_execution_failed();
            }
        }
        match &answer {
            Err(error) if is_outage(error) => {
                note.set(error);
                tokio::time::sleep(next_wait(&mut waits)).await;
            }
            _ => return answer,
        }
    }
}

/// Returns the waits between tries, which double from `retry_initial_interval` up to
/// `retry_max_interval`.
pub(super) fn retry_waits(settings: &StreamSettings) -> ExponentialBackoff {
    ExponentialBuilder::new()
        .with_min_delay(settings.retry_initial_interval)
        .with_factor(2.0)
        .with_max_delay(settings.retry_max_interval)
        .without_max_times()
        .build()
}

/// Returns the next wait, with random jitter of up to [`RETRY_RANDOMIZATION`], so that many runs
/// don't retry at the same moment.
pub(super) fn next_wait(waits: &mut ExponentialBackoff) -> Duration {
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

    /// Removes the task. Returns false for a call that the run stopped, which gives no result.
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

pub(super) fn failed<R: Copy + Into<StreamErrorReason>>(
    metrics: &MetricsContext,
    error: &StreamError<R>,
) -> MetricsContext {
    metrics.with_new_attrs([failure_reason(FailureReason::StreamError(error.token()))])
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
/// token, and its details hold the encoded `StreamErrorDetails`. Core builds it only from what the
/// marker holds, so a replay gives the same failure as the first run.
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
pub(super) fn cut(text: String) -> String {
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
pub(super) mod tests {
    use super::{
        super::{
            read::After,
            test_store::{Entry, Fault, Model, ModelStore, client},
        },
        *,
    };
    use crate::{
        telemetry::metrics::{MetricsCallBuffer, stream_store},
        test_help::stream_store::{MemoryStore, Op as StoreOp, Request as StoreRequest},
    };
    use prost::Message;
    use prost_types::Timestamp;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::any::Any;
    use temporalio_common::{
        protos::coresdk::external_data::stream_read_result,
        telemetry::{
            TelemetryOptions,
            metrics::{
                CoreMeter,
                core::{
                    BufferAttributes, BufferInstrumentRef, CustomMetricAttributes,
                    MetricCallBufferer, MetricEvent, MetricUpdateVal,
                },
            },
            telemetry_init,
        },
    };
    use temporalio_streams::{
        AnyError, ReadReason, StreamStore,
        proto::{
            AppendRecord, CreateStreamRequest, Producer, ReadRecordsRequest as StoreRead,
            StreamErrorDetails, StreamRecord, WorkflowProducer, WorkflowTaskAttempt,
            producer::Kind, sdk::StreamRef,
        },
        record::{StoreLimits, field_len},
    };
    use tokio::sync::mpsc;

    type Results = mpsc::UnboundedReceiver<(String, StreamResolution)>;

    /// Returns a manager of a Store that has the Stream `s`.
    async fn manager() -> (Arc<MemoryStore>, StreamManager, Results) {
        let store = Arc::new(MemoryStore::default());
        let create = CreateStreamRequest {
            stream_id: "s".to_string(),
            ..Default::default()
        };
        store.create_stream(create, "c".to_string()).await.unwrap();
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))]);
        let (tx, rx) = mpsc::unbounded_channel();
        let sink = move |run_id, resolution| tx.send((run_id, resolution)).unwrap();
        let manager = StreamManager::new(runtimes, Handle::current(), sink);
        (store, manager, rx)
    }

    fn no_metrics(_: &str) -> MetricsContext {
        MetricsContext::no_op()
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

    #[tokio::test(start_paused = true)]
    async fn a_try_with_no_answer_is_an_outage() {
        let (store, manager, mut results) = manager().await;
        store.hold(StoreOp::Append);
        manager.dispatch("r", vec![append(1)], no_metrics);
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
        manager.dispatch("a", vec![append(1), append(2), append(3)], no_metrics);
        manager.dispatch("b", vec![append(4)], no_metrics);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(manager.outage("a").is_some());
        manager.dispatch("a", vec![Request::Stop(3)], no_metrics);
        let tries_of_3 = || {
            let of_3 = |request: &StoreRequest| match request {
                StoreRequest::Append(_, id) => id == "r3",
                StoreRequest::Read(_) => false,
            };
            store
                .requests()
                .iter()
                .filter(|request| of_3(request))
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

    #[derive(Debug)]
    struct Labels(HashMap<String, String>);

    impl CustomMetricAttributes for Labels {
        fn as_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    #[derive(Clone, Debug)]
    pub(in crate::worker::workflow::streams) struct Instrument(String);

    impl BufferInstrumentRef for Instrument {}

    fn labels(attributes: &BufferAttributes) -> Arc<Labels> {
        (attributes.get().clone().as_any().downcast::<Labels>()).unwrap()
    }

    /// Returns the sum of each Stream counter and the sample count of each Stream histogram in
    /// `buffer`, by the name of the metric and its `failure_reason`.
    pub(in crate::worker::workflow::streams) fn totals(
        buffer: &MetricsCallBuffer<Instrument>,
    ) -> HashMap<(String, String), u64> {
        let mut totals = HashMap::new();
        for event in buffer.retrieve() {
            match event {
                MetricEvent::Create {
                    params,
                    populate_into,
                    ..
                } => populate_into
                    .set(Instrument(params.name.to_string()))
                    .unwrap(),
                MetricEvent::CreateAttributes {
                    populate_into,
                    append_from,
                    attributes,
                } => {
                    let mut set =
                        append_from.map_or_else(HashMap::new, |from| labels(&from).0.clone());
                    set.extend((attributes.into_iter()).map(|kv| (kv.key, kv.value.to_string())));
                    populate_into.set(Arc::new(Labels(set))).unwrap();
                }
                MetricEvent::Update {
                    instrument,
                    attributes,
                    update,
                } => {
                    let name = instrument.get().0.strip_prefix("temporal_");
                    let Some(name) = name.filter(|name| name.starts_with("stream_")) else {
                        continue;
                    };
                    let name = name.to_string();
                    let set = labels(&attributes);
                    assert_eq!(set.0["stream_store"], "mem", "{name}");
                    let reason = set.0.get("failure_reason").cloned().unwrap_or_default();
                    let value = match update {
                        MetricUpdateVal::Delta(value) => value,
                        MetricUpdateVal::Duration(_) => 1,
                        other => panic!("{name} has the update {other:?}"),
                    };
                    *totals.entry((name, reason)).or_default() += value;
                }
            }
        }
        totals
    }

    fn read(call_id: u64, stream: StreamRef, check: bool) -> Request {
        let request = ReadRecordsRequest {
            r#ref: Some(stream),
            max_records: 10,
            max_bytes: 1000,
            ..Default::default()
        };
        Request::Run(Call {
            call_id,
            seq: call_id as u32,
            store: "mem".to_string(),
            op: Op::Read(ReadCall {
                request,
                wait: Duration::ZERO,
                check,
                last_try: LastTry::default(),
            }),
        })
    }

    pub(in crate::worker::workflow::streams) fn metric_buffer()
    -> (Arc<MetricsCallBuffer<Instrument>>, MetricsContext) {
        let buffer = Arc::new(MetricsCallBuffer::<Instrument>::new(1000));
        let meter: Arc<dyn CoreMeter> = buffer.clone();
        let telemetry = telemetry_init(TelemetryOptions::builder().metrics(meter).build()).unwrap();
        let metrics = MetricsContext::top_level("n".to_string(), "q".to_string(), &telemetry);
        (buffer, metrics)
    }

    #[tokio::test]
    async fn an_invalid_batch_produces_no_store_metrics() {
        let (store, manager, mut results) = manager().await;
        let (buffer, metrics) = metric_buffer();
        let mut invalid = append(1);
        let Request::Run(Call {
            op: Op::Append(request, _),
            ..
        }) = &mut invalid
        else {
            unreachable!();
        };
        request.records.clear();
        manager.dispatch("r", vec![invalid], |store| {
            metrics.with_new_attrs([stream_store(store.to_string())])
        });
        let (_, resolution) = results.recv().await.unwrap();
        let Outcome::Append(stream_append_result::Result::Failure(error)) = resolution.outcome
        else {
            panic!("The empty batch should fail");
        };
        assert_eq!(
            error.reason,
            StreamErrorReason::InvalidArgument.as_str_name()
        );
        assert!(store.requests().is_empty());
        assert!(totals(&buffer).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn the_metrics_count_each_try_of_a_call() {
        let (store, manager, mut results) = manager().await;
        let (buffer, metrics) = metric_buffer();
        let of_store = |store: &str| metrics.with_new_attrs([stream_store(store.to_string())]);
        let down = || AnyError::store_unavailable("The Store is down");
        let missing = StreamRef {
            id: "missing".to_string(),
            ..stream()
        };
        let mut batch = append(1);
        let Request::Run(Call {
            op: Op::Append(append, _),
            ..
        }) = &mut batch
        else {
            unreachable!();
        };
        append.records.push(append.records[0].clone());
        let mut first = read(2, stream(), false);
        let Request::Run(Call {
            op: Op::Read(read_call),
            ..
        }) = &mut first
        else {
            unreachable!();
        };
        read_call.request.max_records = 1;
        let calls = [
            (Some(StoreOp::Append), batch),
            (Some(StoreOp::Read), first),
            (Some(StoreOp::Read), read(3, stream(), true)),
            (None, read(4, missing, true)),
        ];
        for (outage, call) in calls {
            if let Some(op) = outage {
                store.fail(op, down(), 1);
            }
            manager.dispatch("r", vec![call], of_store);
            let (_, resolution) = results.recv().await.unwrap();
            if resolution.seq == 2 {
                let Outcome::Read(page) = resolution.outcome else {
                    panic!("Expected the limited read");
                };
                assert_eq!(page.records.len(), 1);
            }
        }
        let expected = [
            ("stream_append_total", "", 2),
            (
                "stream_append_execution_failed",
                "stream_store_unavailable",
                1,
            ),
            ("stream_append_execution_latency", "", 2),
            ("stream_read_total", "", 4),
            (
                "stream_read_execution_failed",
                "stream_store_unavailable",
                2,
            ),
            ("stream_read_execution_failed", "stream_not_found", 1),
            ("stream_read_records", "", 2),
        ];
        let expected = (expected.into_iter())
            .map(|(name, reason, value)| ((name.to_string(), reason.to_string()), value))
            .collect();
        assert_eq!(totals(&buffer), expected);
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

    // Core builds the failure from what a marker records, so a replay gives the same failure as the
    // first run. Core cuts a long message on a character boundary, so the text stays valid UTF-8.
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
            // and only an outage leaves `non_retryable` unset.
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

    /// The read that a test runs. The Store checks each request against it.
    #[derive(Default)]
    struct Reading {
        after_offset: Vec<u8>,
        max_records: i32,
        /// When the wait of the read is over, unless it never is.
        wait_until: Option<Instant>,
        /// The tries of the read that the Store answered.
        answers: usize,
        violations: Vec<String>,
    }

    /// Returns up to 40 Records that arrive over time.
    fn entries(rng: &mut StdRng) -> Vec<Entry> {
        let mut at = Duration::ZERO;
        (0..rng.random_range(0..40u16))
            .map(|index| {
                at += Duration::from_millis(rng.random_range(0..30));
                let offset = (index * 2 + 1).to_be_bytes().to_vec();
                let record = StreamRecord {
                    offset,
                    body: Some(Payload {
                        data: vec![0; rng.random_range(0..100)],
                        ..Default::default()
                    }),
                    producer: Some(client()),
                };
                Entry { at, record }
            })
            .collect()
    }

    // A Store may return before its requested wait. Core polls again from the same offset to
    // avoid making Workflow code schedule another read while the wait is still open.
    #[tokio::test(start_paused = true)]
    async fn a_read_gives_one_answer_of_the_store_at_once_or_none_once_its_wait_is_over() {
        let (mut ends, mut outages, mut early, mut loops, mut more, mut again) =
            ([0; 2], 0, 0, 0, 0, 0);
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let entries = entries(&mut rng);
            let after_offset = match rng.random_range(0..=entries.len()) {
                0 => vec![],
                at => entries[at - 1].record.offset.clone(),
            };
            let wait = match rng.random_range(0..4) {
                0 => Duration::ZERO,
                // Core bounds a wait by the read limit of its task, so no wait is endless.
                1 => Duration::from_secs(100),
                _ => Duration::from_millis(rng.random_range(1..300)),
            };
            let settings = StreamSettings {
                retry_initial_interval: Duration::from_millis(1),
                retry_max_interval: Duration::from_millis(5),
                try_deadline: Duration::from_millis(20),
                ..Default::default()
            };
            let fails = rng.random_bool(0.3);
            let reading = Arc::new(Mutex::new(Reading::default()));
            let checked = reading.clone();
            let fault = move |rng: &mut StdRng, request: &StoreRead| {
                let mut reading = checked.lock();
                // The Store waits at most the time that the read has left.
                let left = (reading.wait_until).map_or(Duration::MAX, |until| {
                    until.saturating_duration_since(Instant::now())
                });
                let wait = (request.wait).map_or(Duration::ZERO, |wait| wait.try_into().unwrap());
                // The runtime asks for one Record more than the page holds. An empty answer leaves
                // the lower bound unchanged for every retry.
                let rules = [
                    request.max_records == reading.max_records + 1,
                    request.after_offset == reading.after_offset,
                    wait <= left,
                ];
                if let Some(rule) = rules.iter().position(|kept| !kept) {
                    let violation = format!("seed {seed}: rule {rule} of a request");
                    reading.violations.push(violation);
                }
                let fault = match rng.random_range(0..100) {
                    0..=4 => Some(Fault::Fails(StreamError::store_unavailable("Down"))),
                    5..=7 => Some(Fault::Silent),
                    8 if fails => {
                        let gone = ReadError::operation(ReadReason::NotFound, "Gone");
                        Some(Fault::Fails(gone))
                    }
                    _ => None,
                };
                reading.answers += usize::from(fault.is_none());
                fault
            };
            let ignores_wait = rng.random_bool(0.3);
            let store = Arc::new(ModelStore::new(Model {
                ignores_wait,
                ..Model::new(seed, entries, fault)
            }));
            let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
            let mut runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))]);
            runtimes.settings = settings;
            let (tx, mut results) = mpsc::unbounded_channel();
            let sink = move |_, resolution: StreamResolution| tx.send(resolution).unwrap();
            let manager = StreamManager::new(runtimes, Handle::current(), sink);
            let (mut cursor, mut got) = (after_offset.clone(), vec![]);
            for call_id in 1.. {
                let max_records = rng.random_range(1..=10);
                let max_bytes = rng.random_range(1..2000);
                let started = Instant::now();
                {
                    let mut reading = reading.lock();
                    reading.after_offset.clone_from(&cursor);
                    reading.max_records = max_records;
                    reading.wait_until = started.checked_add(wait);
                    reading.answers = 0;
                }
                let request = ReadRecordsRequest {
                    r#ref: Some(stream()),
                    after_offset: cursor.clone(),
                    max_records,
                    max_bytes,
                    wait: None,
                };
                let last_try = LastTry::default();
                let read = ReadCall {
                    request,
                    wait,
                    check: false,
                    last_try: last_try.clone(),
                };
                let call = Call {
                    call_id,
                    seq: call_id as u32,
                    store: "mem".to_string(),
                    op: Op::Read(read),
                };
                manager.dispatch("r", vec![Request::Run(call)], no_metrics);
                let resolution = loop {
                    let look = Duration::from_millis(rng.random_range(1..40));
                    tokio::select! {
                        resolution = results.recv() => break resolution.unwrap(),
                        () = tokio::time::sleep(look) => {
                            // While a read waits for its next try, it keeps the failure of its
                            // last try. It reports no outage through the manager, which is how
                            // an append fails its Workflow Task at the heartbeat.
                            assert_eq!(manager.outage("r"), None, "seed {seed}");
                            outages += usize::from(last_try.lock().is_some());
                        }
                    }
                };
                let Outcome::Read(done) = resolution.outcome else {
                    panic!("seed {seed}: a read gives the result of a read");
                };
                let answers = reading.lock().answers;
                match &done.entry.result {
                    Some(stream_read_result::Result::Page(_)) => {}
                    // A read ends with a failure only if its Store can fail a read.
                    other => {
                        assert!(fails, "seed {seed}: {other:?}");
                        ends[0] += 1;
                        break;
                    }
                };
                // The page is the last answer of the Store. Only a read with a wait polls the Store
                // again, and it waits at least `MIN_ASK_AGAIN` between two polls.
                assert!(answers == 1 || !wait.is_zero(), "seed {seed}");
                let spaced = MIN_ASK_AGAIN * u32::try_from(answers - 1).unwrap();
                assert!(started.elapsed() >= spaced, "seed {seed}");
                again += usize::from(answers > 1);
                let records = done.records;
                let bytes: usize = (records.iter())
                    .map(|record| field_len(record.encoded_len()))
                    .sum();
                assert!(records.len() <= max_records as usize, "seed {seed}");
                assert!(
                    bytes <= max_bytes as usize || records.len() == 1,
                    "seed {seed}"
                );
                if let Some(last) = records.last() {
                    cursor.clone_from(&last.offset);
                }
                if done.after == After::More {
                    assert!(!records.is_empty(), "seed {seed}");
                    assert!(!store.records_after(&cursor).is_empty(), "seed {seed}");
                    more += 1;
                }
                let came = !records.is_empty();
                got.extend(records);
                let all = store.records_after(&after_offset);
                assert!(all.starts_with(&got), "seed {seed}");
                // A page with no Record arrives only when the wait is over, also if the Store
                // answered earlier.
                if !came {
                    assert!(started.elapsed() >= wait, "seed {seed}");
                    if !ignores_wait {
                        let came = store.records_came_after(&after_offset);
                        assert_eq!(got, came, "seed {seed}");
                    }
                    ends[1] += 1;
                    break;
                }
                loops += usize::from(call_id > 1);
            }
            let violations = [
                reading.lock().violations.clone(),
                store.model.lock().violations.clone(),
            ];
            assert_eq!(violations.concat(), Vec::<String>::new(), "seed {seed}");
            early += store.model.lock().answered_early;
        }
        // The scripts cover each way that a read ends. They also cover an outage, a Store that
        // answers before the wait is over, a Stream that needs several reads, a page with more
        // Records after it, and a read that polls the Store again.
        let reached = [outages, early, loops, more, again];
        assert!(
            ends.iter().chain(&reached).all(|count| *count > 0),
            "{ends:?} {reached:?}"
        );
    }
}
