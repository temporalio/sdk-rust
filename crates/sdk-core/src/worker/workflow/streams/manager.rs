//! Runs a Worker's Store calls, each in its own tokio task.
//!
//! # Outages
//!
//! A try hits an outage when the Store returns `StoreUnavailable` or doesn't answer within
//! `try_deadline`. The call then backs off and resends the same request, so the Store can tell a
//! resend from a new write. An append has no time limit of its own, because the Workflow Task
//! bounds it. If a call is still in an outage at the Workflow Task heartbeat, the run fails the
//! task with `StreamStoreUnavailable` instead of completing it. [`StreamSettings`] says why. The
//! server then retries the task, and the new attempt resends the append. A call whose tokio task
//! ends without an answer, as after a panic, also counts as an outage at the heartbeat, unless
//! its read stopped it before. A read doesn't wait for the heartbeat: its call ends when the read
//! time of its Workflow Task does (see [`read_page`]), and a read that is still in an outage then
//! returns the outage, which fails the task.
//!
//! Any other answer is final. It's delivered to Workflow code and recorded in a marker.
//!
//! # Concurrency
//!
//! The Worker has at most `max_concurrent_requests` requests in flight to each Store, across all
//! its runs. Each Store has its own limit, so a slow Store can't take the slots of another one. A
//! call over the limit waits for a free slot, and a call that waits to retry gives its slot back.
//! The wait for a slot isn't an outage. A call that waits for a slot fails its Workflow Task at
//! the heartbeat only if an earlier try hit an outage. A read holds its slot for as long as the
//! Store holds its request, also during the read's wait, so a Store's limit must leave room for
//! the reads that wait on it.

use super::{READ_WAIT_SHARE, ReadBounds, StreamRuntimes, StreamSettings, read::ReadDone};
use crate::telemetry::metrics::{FailureReason, MetricsContext, failure_reason};
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use futures_util::future::{AbortRegistration, Abortable};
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
    AnyReason, AppendError, ReadError, StreamError, StreamRuntime,
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, ReadRecordsRequest, ReadRecordsResponse,
        StreamErrorReason, sdk::StreamRef,
    },
};
use tokio::{runtime::Handle, sync::Semaphore, task::AbortHandle, time::Instant};

/// Maximum failure message length in bytes, as delivered to Workflow code and recorded in a
/// marker. A Store can return error text of any size, and History keeps the message in the marker.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Maximum jitter of a retry wait, as a fraction of the wait. Client call retries use the same
/// value.
const RETRY_RANDOMIZATION: f64 = 0.2;

/// The shortest time between two Store calls of a read whose Store answers with no Records before
/// the read's wait is over.
pub(super) const MIN_ASK_AGAIN: Duration = Duration::from_millis(100);

/// A Store call to start.
#[derive(Debug)]
pub(crate) struct Call {
    pub(crate) call_id: u64,
    pub(crate) seq: u32,
    /// The Store name from the call's ref, which selects the runtime.
    pub(crate) store: String,
    pub(crate) op: Op,
}

impl Call {
    /// Returns a call id that is unique within the process, so a late result from an evicted run
    /// can't match a call of the run that replaced it.
    pub(in crate::worker::workflow) fn next_id() -> u64 {
        static CALL_IDS: AtomicU64 = AtomicU64::new(0);
        CALL_IDS.fetch_add(1, Ordering::Relaxed)
    }
}

#[derive(Debug)]
pub(crate) enum Op {
    /// An append request, and the request id that every try reuses.
    Append(AppendRecordsRequest, String),
    Read(ReadCall),
}

#[derive(Debug)]
pub(crate) struct ReadCall {
    /// The ref of the command, which the read's marker entry keeps.
    pub(crate) stream: StreamRef,
    /// Sent by each try.
    pub(crate) request: ReadRecordsRequest,
    /// How long the command asks the read to wait for a Record.
    pub(crate) wait: Duration,
    /// Set for a check, which is one try with no wait.
    pub(crate) check: bool,
    /// The read time the Workflow Task has left when the call starts. The call ends after it.
    pub(crate) stop_after: Duration,
    /// Lets the read stop this call alone. The manager takes it when it starts the call.
    pub(crate) stop: Option<AbortRegistration>,
}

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

const TASK_ENDED: &str = "StreamStoreUnavailable: A Stream Store task ended without a result";

/// Runs a Worker's Store calls on the Worker's tokio runtime, so a slow Store never blocks the
/// thread that drives the runs. Each run tracks its own calls in a [`RunCalls`].
pub(crate) struct StreamManager {
    runtimes: StreamRuntimes,
    handle: Handle,
    sink: Sink,
    /// The free request slots of each Store, keyed by Store name.
    slots: HashMap<String, Arc<Semaphore>>,
}

/// The running Store calls of one run, keyed by call id. Dropping it stops them.
#[derive(Default)]
pub(crate) struct RunCalls {
    calls: HashMap<u64, Running>,
}

struct Running {
    abort: AbortHandle,
    state: Arc<Mutex<CallState>>,
    /// The stop handle of a read call. A call that its read stopped is over, even if its tokio
    /// task died before it could end the call.
    stop: Option<futures_util::future::AbortHandle>,
}

impl Running {
    fn is_stopped(&self) -> bool {
        self.stop.as_ref().is_some_and(|stop| stop.is_aborted())
    }
}

/// What a call shares with its run. Each call has its own lock, which only the call and its run
/// take.
#[derive(Default)]
struct CallState {
    /// The failure of the last failed try. It stays set until the call ends, so a retry still in
    /// flight at the heartbeat fails the Workflow Task too.
    outage: Option<String>,
    /// Set when the call hands over its result or the run cancels it, whichever is first. So a
    /// cancelled call delivers no result.
    ended: bool,
}

impl StreamManager {
    /// Creates a manager that runs calls on `handle` and passes each result, with its run id, to
    /// `sink`.
    pub(crate) fn new(
        runtimes: StreamRuntimes,
        handle: Handle,
        sink: impl Fn(String, StreamResolution) + Send + Sync + 'static,
    ) -> Self {
        let slots = runtimes
            .stores()
            .map(|store| {
                let limit = runtimes.settings(store).max_concurrent_requests;
                (store.to_string(), Arc::new(Semaphore::new(limit)))
            })
            .collect();
        Self {
            runtimes,
            handle,
            sink: Arc::new(sink),
            slots,
        }
    }

    fn spawn(&self, run_id: &str, call: Call, metrics: MetricsContext) -> Running {
        let Call {
            call_id,
            seq,
            store,
            mut op,
        } = call;
        let stop = match &mut op {
            Op::Append(..) => None,
            Op::Read(read) => read.stop.take(),
        };
        let stop_handle = stop.as_ref().map(AbortRegistration::handle);
        let (what, stream_id) = match &op {
            Op::Append(request, _) => ("append", &request.stream_id),
            Op::Read(read) => ("read", &read.request.stream_id),
        };
        let runtime = self
            .runtimes
            .get(&store)
            .cloned()
            .expect("The run starts no call on a Store with no runtime");
        let settings = self.runtimes.settings(&store);
        let bounds = self.runtimes.read_bounds;
        let slots = self.slots[&store].clone();
        let state = Arc::new(Mutex::new(CallState::default()));
        let note = Note {
            state: state.clone(),
            what: format!("{what} of Stream \"{stream_id}\" on Store \"{store}\""),
        };
        let sink = self.sink.clone();
        let run_id = run_id.to_string();
        let task = self.handle.spawn(async move {
            let call = run(&runtime, seq, op, settings, bounds, &slots, &note, &metrics);
            // A read that stops its call ends it with no result.
            let outcome = match stop {
                Some(stop) => Abortable::new(call, stop).await.ok(),
                None => Some(call.await),
            };
            if note.end()
                && let Some(outcome) = outcome
            {
                sink(
                    run_id,
                    StreamResolution {
                        call_id,
                        seq,
                        outcome,
                    },
                );
            }
        });
        Running {
            abort: task.abort_handle(),
            state,
            stop: stop_handle,
        }
    }
}

impl RunCalls {
    /// Starts calls of the run `run_id`. `metrics` gives the metrics context of a Store, so each
    /// call counts under the label of its own Store.
    pub(crate) fn dispatch(
        &mut self,
        manager: &StreamManager,
        run_id: &str,
        calls: Vec<Call>,
        mut metrics: impl FnMut(&str) -> MetricsContext,
    ) {
        self.calls
            .retain(|_, call| !call.state.lock().ended && !call.is_stopped());
        for call in calls {
            let call_id = call.call_id;
            let metrics = metrics(&call.store);
            self.calls
                .insert(call_id, manager.spawn(run_id, call, metrics));
        }
    }

    /// Stops every call. The run ignores any result a call already sent.
    pub(crate) fn cancel(&mut self) {
        for (_, call) in self.calls.drain() {
            call.state.lock().ended = true;
            call.abort.abort();
        }
    }

    /// The failure of the call that is waiting to retry after an outage, if any. If several are,
    /// it's the one with the lowest call id, so the message doesn't depend on map order.
    pub(crate) fn outage(&self) -> Option<String> {
        self.calls
            .iter()
            .filter_map(|(call_id, call)| {
                let state = call.state.lock();
                // A tokio task that finished without ending the call produced no result, as after
                // a panic.
                let failed = state.outage.is_some() || call.abort.is_finished();
                let over = state.ended || call.is_stopped();
                (!over && failed).then(|| (*call_id, state.outage.clone()))
            })
            .min_by_key(|(call_id, _)| *call_id)
            .map(|(_, outage)| outage.unwrap_or_else(|| TASK_ENDED.to_string()))
    }
}

impl Drop for RunCalls {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    runtime: &StreamRuntime,
    seq: u32,
    op: Op,
    settings: StreamSettings,
    bounds: ReadBounds,
    slots: &Semaphore,
    note: &Note,
    metrics: &MetricsContext,
) -> Outcome {
    match op {
        Op::Append(request, request_id) => {
            let answer = append(
                runtime,
                &request,
                &request_id,
                settings,
                slots,
                note,
                metrics,
            )
            .await;
            Outcome::Append(match answer {
                Ok(appended) => stream_append_result::Result::Appended(StreamAppendOffsets {
                    first_offset: appended.first_offset,
                    last_offset: appended.last_offset,
                }),
                Err(error) => stream_append_result::Result::Failure(recorded(&error)),
            })
        }
        Op::Read(read) => {
            Outcome::Read(read_page(runtime, seq, read, settings, bounds, slots, metrics).await)
        }
    }
}

/// Reads one page for a live read. A check makes one Store call with no wait. Any other read asks
/// the Store again, no sooner than [`MIN_ASK_AGAIN`] after the last call, until a Record arrives or
/// the wait is over, since a Store may answer before the wait it was asked for. It also retries
/// after an outage.
///
/// The read time of the Workflow Task bounds the whole call, in two ways. The read waits for a
/// Record for at most a share of the time left, so a Store that answers at the end of the wait
/// still answers in time. And the call ends when the time does:
///
/// * A read that is in an outage returns the outage, because an outage isn't an answer.
/// * A read that is waiting for a Record returns a page with no Records and `wait_cut` set.
/// * A read with no wait makes one more Store call, as a check does, because only the Store can
///   say that the Stream has no Record after the offset.
async fn read_page(
    runtime: &StreamRuntime,
    seq: u32,
    read: ReadCall,
    settings: StreamSettings,
    bounds: ReadBounds,
    slots: &Semaphore,
    metrics: &MetricsContext,
) -> ReadDone {
    let ReadCall {
        stream,
        mut request,
        wait: asked,
        check,
        stop_after,
        ..
    } = read;
    let after_offset = request.after_offset.clone();
    let done = |answer: Result<ReadRecordsResponse, ReadError>| {
        let records = answer.and_then(|page| {
            // The runtime returns one Record even if it's over the request's `max_bytes`, but a
            // Record over the Workflow Task limit would fit in no task.
            if super::read::record_bytes(&page.records) > super::MAX_TASK_RECORD_BYTES {
                return Err(ReadError::new(
                    AnyReason::Unsupported,
                    format!(
                        "A Stream Record exceeds the {}-byte Workflow Task limit",
                        super::MAX_TASK_RECORD_BYTES
                    ),
                ));
            }
            Ok(page.records)
        });
        let records = records.map_err(|error| recorded(&error));
        ReadDone::new(&stream, seq, after_offset.clone(), records)
    };
    let check_deadline = bounds.read_check_deadline;
    if check {
        return done(read_once(runtime, &mut request, check_deadline, slots, metrics).await);
    }
    let wait = asked.min(stop_after.mul_f32(READ_WAIT_SHARE));
    // A time past the end of the clock never ends the wait.
    let wait_until = Instant::now().checked_add(wait);
    let mut waits = retry_waits(&settings);
    let longest = prost_types::Duration {
        seconds: i64::MAX,
        nanos: 0,
    };
    let mut outage = None;
    let tries = async {
        loop {
            // A read holds its slot while the Store holds its request, so also during its wait.
            // The slot comes first, so the Store isn't asked to wait longer than the read has
            // left.
            let slot = slots
                .acquire()
                .await
                .expect("The manager never closes its slots");
            let asked = Instant::now();
            let wait = wait_until.map_or(wait, |at| at.saturating_duration_since(asked));
            request.wait = (!wait.is_zero()).then(|| wait.try_into().unwrap_or(longest));
            // The Store can take the whole wait to answer, so the try's deadline includes it.
            let deadline = settings.try_deadline.saturating_add(wait);
            let answer = read_try(runtime, &request, deadline, metrics).await;
            drop(slot);
            let page = match answer {
                Ok(page) => page,
                Err(error) if is_outage(&error) => {
                    outage = Some(error);
                    tokio::time::sleep(next_wait(&mut waits)).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            outage = None;
            let left = wait_until.map(|at| at.saturating_duration_since(Instant::now()));
            if !page.records.is_empty() || left.is_some_and(|left| left.is_zero()) {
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
    };
    let answer = tokio::time::timeout(stop_after, tries).await;
    match (answer, outage) {
        (Ok(answer), _) => {
            let mut done = done(answer);
            if wait < asked && done.is_empty_page() {
                done.set_wait_cut();
            }
            done
        }
        (Err(_), Some(outage)) => done(Err(outage)),
        (Err(_), None) if asked.is_zero() => {
            done(read_once(runtime, &mut request, check_deadline, slots, metrics).await)
        }
        (Err(_), None) => ReadDone::cut(&stream, seq, after_offset),
    }
}

/// Makes one Store call with no wait and its own deadline. A check is one such call, and so is the
/// last call of a read with no wait.
async fn read_once(
    runtime: &StreamRuntime,
    request: &mut ReadRecordsRequest,
    deadline: Duration,
    slots: &Semaphore,
    metrics: &MetricsContext,
) -> Result<ReadRecordsResponse, ReadError> {
    request.wait = None;
    let _slot = slots
        .acquire()
        .await
        .expect("The manager never closes its slots");
    read_try(runtime, request, deadline, metrics).await
}

/// Runs one try of a live read. A try counts only if its request reaches the Store, so the count
/// reflects Store traffic. Tries aren't timed, since one can wait as long as the read asks the
/// Store to wait.
async fn read_try(
    runtime: &StreamRuntime,
    request: &ReadRecordsRequest,
    deadline: Duration,
    metrics: &MetricsContext,
) -> Result<ReadRecordsResponse, ReadError> {
    let mut started = false;
    let read = runtime.read_records_observed(
        request,
        false,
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
    answer.map(|page| page.response)
}

/// Sends the append, resending while the Store reports an outage or doesn't answer. There's no
/// time limit, because the run fails its Workflow Task at the heartbeat instead. The request id
/// lets the Store recognize a resend.
async fn append(
    runtime: &StreamRuntime,
    request: &AppendRecordsRequest,
    request_id: &str,
    settings: StreamSettings,
    slots: &Semaphore,
    note: &Note,
    metrics: &MetricsContext,
) -> Result<AppendRecordsResponse, AppendError> {
    let mut waits = retry_waits(&settings);
    loop {
        // The wait for a slot doesn't count against `try_deadline`.
        let slot = slots
            .acquire()
            .await
            .expect("The manager never closes its slots");
        let mut started = None;
        let send = runtime.append_records_with_start(request, request_id, || {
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
        drop(slot);
        // The latency leaves out the backoff, so it shows how fast the Store answers.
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

/// The waits between tries, doubling from `retry_initial_interval` up to `retry_max_interval`.
pub(super) fn retry_waits(settings: &StreamSettings) -> ExponentialBackoff {
    ExponentialBuilder::new()
        .with_min_delay(settings.retry_initial_interval)
        .with_factor(2.0)
        .with_max_delay(settings.retry_max_interval)
        .without_max_times()
        .build()
}

/// Jitter keeps many runs from retrying in lockstep.
pub(super) fn next_wait(waits: &mut ExponentialBackoff) -> Duration {
    jittered(waits.next().unwrap_or_default(), RETRY_RANDOMIZATION)
}

/// A call's handle to the state it shares with its run.
struct Note {
    state: Arc<Mutex<CallState>>,
    what: String,
}

impl Note {
    /// Records a try's failure while the call is waiting to retry.
    fn set(&self, error: &dyn fmt::Display) {
        self.state.lock().outage = Some(format!(
            "StreamStoreUnavailable: {}: {}",
            self.what,
            cut(error.to_string())
        ));
    }

    /// Ends the call. Returns false if the run cancelled it, so the call delivers no result.
    fn end(&self) -> bool {
        !std::mem::replace(&mut self.state.lock().ended, true)
    }
}

/// `metrics` labeled with the token of `error` as its `failure_reason`.
pub(super) fn failed<R: Copy + Into<StreamErrorReason>>(
    metrics: &MetricsContext,
    error: &StreamError<R>,
) -> MetricsContext {
    metrics.with_new_attrs([failure_reason(FailureReason::StreamError(error.token()))])
}

/// Whether `error` is a Store outage, which a retry may get past.
pub(super) fn is_outage<R: Copy + Into<StreamErrorReason>>(error: &StreamError<R>) -> bool {
    error.reason.into() == StreamErrorReason::StoreUnavailable
}

/// Converts `error` to the reason and message that a marker records.
pub(super) fn recorded<R: Copy + Into<StreamErrorReason>>(error: &StreamError<R>) -> StreamFailure {
    StreamFailure {
        reason: error.reason.into().as_str_name().to_string(),
        message: cut(error.message.clone()),
    }
}

/// Builds the failure Workflow code receives for `recorded`. Its type is the reason's token, and
/// its details hold the encoded `StreamErrorDetails`. It's built only from what the marker holds,
/// so replay gives the same failure as the original run.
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

/// Truncates `text` on a character boundary to at most [`MAX_FAILURE_MESSAGE_BYTES`], ending in
/// `...`.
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
        super::test_store::{Entry, Fault, Model, ModelStore, client},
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
            AppendRecord, CreateStreamRequest, Producer, StreamErrorDetails, StreamRecord,
            WorkflowProducer, WorkflowTaskAttempt, producer::Kind,
        },
        record::{StoreLimits, field_len},
    };
    use tokio::sync::mpsc;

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

    fn append(call_id: u64) -> Call {
        Call {
            call_id,
            seq: 1,
            store: "mem".to_string(),
            op: Op::Append(
                AppendRecordsRequest {
                    stream_id: "s".to_string(),
                    producer: producer(),
                    records: vec![AppendRecord {
                        body: Some(Payload::default()),
                    }],
                },
                format!("r{call_id}"),
            ),
        }
    }

    type Results = mpsc::UnboundedReceiver<(String, StreamResolution)>;

    /// Creates a manager backed by a [`MemoryStore`] that has the Stream `s`.
    async fn manager_with(settings: StreamSettings) -> (Arc<MemoryStore>, StreamManager, Results) {
        let store = Arc::new(MemoryStore::default());
        let create = CreateStreamRequest {
            stream_id: "s".to_string(),
            ..Default::default()
        };
        store.create_stream(&create, "c").await.unwrap();
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))])
            .unwrap()
            .with_settings(settings)
            .unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let sink = move |run_id, resolution| tx.send((run_id, resolution)).unwrap();
        let manager = StreamManager::new(runtimes, Handle::current(), sink);
        (store, manager, rx)
    }

    fn no_metrics(_: &str) -> MetricsContext {
        MetricsContext::no_op()
    }

    fn read(call_id: u64, wait: Duration, check: bool) -> Call {
        Call {
            call_id,
            seq: 1,
            store: "mem".to_string(),
            op: Op::Read(ReadCall {
                stream: StreamRef {
                    id: "s".to_string(),
                    store: "mem".to_string(),
                },
                request: ReadRecordsRequest {
                    stream_id: "s".to_string(),
                    max_records: 1,
                    max_bytes: 1000,
                    ..Default::default()
                },
                wait,
                check,
                stop_after: Duration::MAX,
                stop: None,
            }),
        }
    }

    // The read time of the Workflow Task ends the call of a read. A read in an outage returns the
    // outage, and a read that is waiting for a Record returns a cut page. A read with no wait asks
    // the Store once more, because Core can't say that the Stream has no Record.
    #[rstest::rstest]
    #[case::waiting_on_a_silent_store(Duration::from_secs(30), false, None, 2)]
    #[case::waiting_out_an_outage(Duration::from_secs(30), true, Some("Down"), 2)]
    #[case::no_wait_on_a_silent_store(
        Duration::ZERO,
        false,
        Some("The Store gave no answer in 1s"),
        3
    )]
    #[case::no_wait_in_an_outage(Duration::ZERO, true, Some("Down"), 2)]
    #[tokio::test(start_paused = true)]
    async fn the_read_time_ends_the_call_of_a_read(
        #[case] wait: Duration,
        #[case] down: bool,
        #[case] outage: Option<&str>,
        #[case] seconds: u64,
    ) {
        let (store, manager, mut results) = manager_with(StreamSettings::default()).await;
        if down {
            let error = StreamError::store_unavailable("Down");
            store.fail(StoreOp::Read, error, usize::MAX);
        } else {
            store.hold(StoreOp::Read);
        }
        let mut call = read(1, wait, false);
        if let Op::Read(read) = &mut call.op {
            read.stop_after = Duration::from_secs(2);
        }
        let (buffer, metrics) = metric_buffer();
        let of_store = |store: &str| metrics.with_new_attrs([stream_store(store.to_string())]);
        let mut run = RunCalls::default();
        let started = Instant::now();
        run.dispatch(&manager, "r", vec![call], of_store);
        let (_, resolution) = results.recv().await.unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(seconds));
        // Every read that reached the Store counts, also the one at the end of the read time.
        let sent = totals(&buffer).remove(&("stream_read_total".to_string(), String::new()));
        assert_eq!(sent, Some(store.reads().len() as u64));
        let Outcome::Read(done) = resolution.outcome else {
            panic!("A read gives the result of a read");
        };
        match (outage, &done.entry.result) {
            (Some(message), Some(stream_read_result::Result::Failure(failure))) => {
                let unavailable = StreamErrorReason::StoreUnavailable.as_str_name();
                assert_eq!(
                    (failure.reason.as_str(), failure.message.as_str()),
                    (unavailable, message)
                );
            }
            (None, Some(stream_read_result::Result::Page(page))) => {
                assert!(page.record_count == 0 && page.wait_cut, "{page:?}");
            }
            (_, other) => panic!("{other:?}"),
        }
        if !down {
            assert_eq!(store.reads().len(), if wait.is_zero() { 2 } else { 1 });
        }
    }

    // A read call whose Store task died counts as an outage at the heartbeat, but not once its
    // read stopped it. The read replaces such a call with a check, and a later Workflow Task must
    // not fail for it.
    #[tokio::test]
    async fn a_dead_read_call_is_no_outage_once_its_read_stopped_it() {
        let (store, manager, _results) = manager_with(StreamSettings::default()).await;
        store.panic_once(StoreOp::Read);
        let (stop, registration) = futures_util::future::AbortHandle::new_pair();
        let mut call = read(1, Duration::from_secs(30), false);
        if let Op::Read(read) = &mut call.op {
            read.stop = Some(registration);
        }
        let mut run = RunCalls::default();
        run.dispatch(&manager, "r", vec![call], no_metrics);
        // The Store wakes the test in the poll in which the call's task dies.
        store.wait_until(|store| !store.reads().is_empty()).await;
        assert_eq!(run.outage().as_deref(), Some(TASK_ENDED));
        stop.abort();
        assert_eq!(run.outage(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_stops_the_calls_of_a_run_and_their_outage() {
        let store = Arc::new(MemoryStore::default());
        let create = CreateStreamRequest {
            stream_id: "s".to_string(),
            ..Default::default()
        };
        store.create_stream(&create, "c").await.unwrap();
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))]).unwrap();
        let (tx, mut results) = mpsc::unbounded_channel();
        let sink = move |run_id, resolution| tx.send((run_id, resolution)).unwrap();
        let manager = StreamManager::new(runtimes, Handle::current(), sink);
        let mut run_a = RunCalls::default();
        let mut run_b = RunCalls::default();
        let down = || AnyError::store_unavailable("The Store is down");
        store.fail(StoreOp::Append, down(), usize::MAX);
        run_a.dispatch(
            &manager,
            "a",
            vec![append(1), append(2), append(3)],
            no_metrics,
        );
        run_b.dispatch(&manager, "b", vec![append(4)], no_metrics);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(run_a.outage().is_some());
        run_a.cancel();
        let tries_of_a = || {
            let requests = store.requests().into_iter();
            requests
                .filter(|request| matches!(request, StoreRequest::Append(_, id) if id != "r4"))
                .count()
        };
        let tries = tries_of_a();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(tries_of_a(), tries);
        assert_eq!(run_a.outage(), None);
        assert!(run_b.outage().is_some());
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
        attributes
            .get()
            .clone()
            .as_any()
            .downcast::<Labels>()
            .unwrap()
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
                    set.extend(
                        attributes
                            .into_iter()
                            .map(|kv| (kv.key, kv.value.to_string())),
                    );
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

    /// A read of Stream `stream_id` with `seq` equal to `call_id` and no wait.
    fn read_of(call_id: u64, stream_id: &str, check: bool) -> Call {
        let request = ReadRecordsRequest {
            stream_id: stream_id.to_string(),
            max_records: 10,
            max_bytes: 1000,
            ..Default::default()
        };
        Call {
            call_id,
            seq: call_id as u32,
            store: "mem".to_string(),
            op: Op::Read(ReadCall {
                stream: StreamRef {
                    id: stream_id.to_string(),
                    store: "mem".to_string(),
                },
                request,
                wait: Duration::ZERO,
                check,
                stop_after: Duration::MAX,
                stop: None,
            }),
        }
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
        let (store, manager, mut results) = manager_with(StreamSettings::default()).await;
        let (buffer, metrics) = metric_buffer();
        let mut invalid = append(1);
        let Op::Append(request, _) = &mut invalid.op else {
            unreachable!();
        };
        request.records.clear();
        let mut run = RunCalls::default();
        run.dispatch(&manager, "r", vec![invalid], |store| {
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

    // A call that waits for a slot hasn't reached the Store, so it doesn't count yet.
    #[tokio::test(start_paused = true)]
    async fn a_call_that_waits_for_a_slot_counts_no_try() {
        let one_slot = StreamSettings {
            max_concurrent_requests: 1,
            ..Default::default()
        };
        let (store, manager, mut results) = manager_with(one_slot).await;
        let (buffer, metrics) = metric_buffer();
        let of_store = |store: &str| metrics.with_new_attrs([stream_store(store.to_string())]);
        store.hold(StoreOp::Append);
        let mut run = RunCalls::default();
        run.dispatch(&manager, "r", vec![append(1), append(2)], of_store);
        store.wait_until(|store| store.requests().len() == 1).await;
        let sent = (("stream_append_total".to_string(), String::new()), 1);
        assert_eq!(totals(&buffer), HashMap::from([sent]));
        store.release();
        for _ in 0..2 {
            results.recv().await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_metrics_count_each_try_of_a_call() {
        let (store, manager, mut results) = manager_with(StreamSettings::default()).await;
        let (buffer, metrics) = metric_buffer();
        let of_store = |store: &str| metrics.with_new_attrs([stream_store(store.to_string())]);
        let down = || AnyError::store_unavailable("The Store is down");
        let mut batch = append(1);
        let Op::Append(append, _) = &mut batch.op else {
            unreachable!();
        };
        append.records.push(append.records[0].clone());
        let mut first = read_of(2, "s", false);
        let Op::Read(read_call) = &mut first.op else {
            unreachable!();
        };
        read_call.request.max_records = 1;
        let calls = [
            (Some(StoreOp::Append), batch),
            (Some(StoreOp::Read), first),
            (Some(StoreOp::Read), read_of(3, "s", true)),
            (None, read_of(4, "missing", true)),
        ];
        let mut run = RunCalls::default();
        for (outage, call) in calls {
            if let Some(op) = outage {
                store.fail(op, down(), 1);
            }
            run.dispatch(&manager, "r", vec![call], of_store);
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
            ("stream_read_records", "", 1),
        ];
        let expected = expected
            .into_iter()
            .map(|(name, reason, value)| ((name.to_string(), reason.to_string()), value))
            .collect();
        assert_eq!(totals(&buffer), expected);
    }

    /// A failure message of at least `bytes` bytes, mixing 1- to 4-byte characters so a cut can
    /// fall inside one.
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

    // The failure is built only from what a marker records, so replay gives the same failure as
    // the original run. Long messages are cut on a character boundary so they stay valid UTF-8.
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
            // The type is the reason's token, the details hold the reason, and only an outage
            // leaves `non_retryable` unset.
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
        /// The tries of the read that hit an outage.
        outages: usize,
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
        let (mut ends, mut outages, mut early, mut loops, mut again) = ([0; 2], 0, 0, 0, 0);
        for seed in 0..100 {
            let mut rng = StdRng::seed_from_u64(seed);
            let entries = entries(&mut rng);
            let after_offset = match rng.random_range(0..=entries.len()) {
                0 => vec![],
                at => entries[at - 1].record.offset.clone(),
            };
            let wait = match rng.random_range(0..4) {
                0 => Duration::ZERO,
                // Longer than the time in which all Records arrive.
                1 => Duration::from_secs(2),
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
            let fault = move |rng: &mut StdRng, request: &ReadRecordsRequest| {
                let mut reading = checked.lock();
                // The Store waits at most the time that the read has left.
                let left = reading.wait_until.map_or(Duration::MAX, |until| {
                    until.saturating_duration_since(Instant::now())
                });
                let wait = request
                    .wait
                    .map_or(Duration::ZERO, |wait| wait.try_into().unwrap());
                // An empty answer leaves the lower bound unchanged for every retry.
                let rules = [
                    request.max_records == reading.max_records,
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
                reading.outages += usize::from(match &fault {
                    Some(Fault::Fails(error)) => is_outage(error),
                    Some(Fault::Silent) => true,
                    None => false,
                });
                fault
            };
            let ignores_wait = rng.random_bool(0.3);
            let store = Arc::new(ModelStore::new(Model {
                ignores_wait,
                ..Model::new(seed, entries, fault)
            }));
            let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
            let runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))])
                .unwrap()
                .with_settings(settings)
                .unwrap();
            let (tx, mut results) = mpsc::unbounded_channel();
            let sink = move |_, resolution: StreamResolution| tx.send(resolution).unwrap();
            let manager = StreamManager::new(runtimes, Handle::current(), sink);
            let mut run = RunCalls::default();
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
                    stream_id: "s".to_string(),
                    after_offset: cursor.clone(),
                    max_records,
                    max_bytes,
                    wait: None,
                };
                let read = ReadCall {
                    stream: StreamRef {
                        id: "s".to_string(),
                        store: "mem".to_string(),
                    },
                    request,
                    wait,
                    check: false,
                    stop_after: Duration::MAX,
                    stop: None,
                };
                let call = Call {
                    call_id,
                    seq: call_id as u32,
                    store: "mem".to_string(),
                    op: Op::Read(read),
                };
                run.dispatch(&manager, "r", vec![call], no_metrics);
                let resolution = loop {
                    let look = Duration::from_millis(rng.random_range(1..40));
                    tokio::select! {
                        resolution = results.recv() => break resolution.unwrap(),
                        () = tokio::time::sleep(look) => {
                            // A read that waits for its next try reports no outage through its
                            // run's calls, which is how an append fails its Workflow Task at the
                            // heartbeat.
                            assert_eq!(run.outage(), None, "seed {seed}");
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
                let bytes: usize = records
                    .iter()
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
            outages += reading.lock().outages;
        }
        // The scripts cover each way that a read ends. They also cover an outage, a Store that
        // answers before the wait is over, a Stream that needs several reads, and a read that
        // polls the Store again.
        let reached = [outages, early, loops, again];
        assert!(
            ends.iter().chain(&reached).all(|count| *count > 0),
            "{ends:?} {reached:?}"
        );
    }
}
