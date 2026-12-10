//! Runs a Worker's Store calls, each in its own tokio task.
//!
//! # Outages
//!
//! A try hits an outage when the Store returns `StoreUnavailable` or doesn't answer within
//! `try_deadline`. The call then backs off and resends the same request, so the Store can tell a
//! resend from a new write. A call has no time limit of its own, because the Workflow Task bounds
//! it. If a call is still in an outage at the Workflow Task heartbeat, the run fails the task with
//! `StreamStoreUnavailable` instead of completing it. [`StreamSettings`] says why. The server then
//! retries the task, and the new attempt resends the append. A call whose tokio task ends without
//! an answer, as after a panic, also counts as an outage at the heartbeat.
//!
//! Any other answer is final. It's delivered to Workflow code and recorded in a marker.
//!
//! # Concurrency
//!
//! The Worker has at most `max_concurrent_requests` requests in flight to each Store, across all
//! its runs. Each Store has its own limit, so a slow Store can't take the slots of another one. A
//! call over the limit waits for a free slot, and a call that waits to retry gives its slot back.
//! The wait for a slot isn't an outage. A call that waits for a slot fails its Workflow Task at
//! the heartbeat only if an earlier try hit an outage.

use super::{StreamRuntimes, StreamSettings};
use backon::{BackoffBuilder, ExponentialBuilder};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    fmt,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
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
    AnyReason, StreamError, StreamRuntime,
    proto::{AppendRecordsRequest, StreamErrorReason},
};
use tokio::{runtime::Handle, sync::Semaphore, task::AbortHandle};

/// Maximum failure message length in bytes, as delivered to Workflow code and recorded in a
/// marker. A Store can return error text of any size, and History keeps the message in the marker.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Maximum jitter of a retry wait, as a fraction of the wait. Client call retries use the same
/// value.
const RETRY_RANDOMIZATION: f64 = 0.2;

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
}

type Sink = Arc<dyn Fn(String, StreamResolution) + Send + Sync>;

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

    fn spawn(&self, run_id: &str, call: Call) -> Running {
        let Call {
            call_id,
            seq,
            store,
            op,
        } = call;
        let Op::Append(request, _) = &op;
        let stream_id = &request.stream_id;
        let runtime = self
            .runtimes
            .get(&store)
            .cloned()
            .expect("The run starts no call on a Store with no runtime");
        let settings = self.runtimes.settings(&store);
        let slots = self.slots[&store].clone();
        let state = Arc::new(Mutex::new(CallState::default()));
        let note = Note {
            state: state.clone(),
            what: format!("append of Stream \"{stream_id}\" on Store \"{store}\""),
        };
        let sink = self.sink.clone();
        let run_id = run_id.to_string();
        let task = self.handle.spawn(async move {
            let outcome = run(&runtime, op, settings, &slots, &note).await;
            if note.end() {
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
        }
    }
}

impl RunCalls {
    /// Starts calls of the run `run_id`.
    pub(crate) fn dispatch(&mut self, manager: &StreamManager, run_id: &str, calls: Vec<Call>) {
        self.calls.retain(|_, call| !call.state.lock().ended);
        for call in calls {
            let call_id = call.call_id;
            self.calls.insert(call_id, manager.spawn(run_id, call));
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
                (!state.ended && failed).then(|| (*call_id, state.outage.clone()))
            })
            .min_by_key(|(call_id, _)| *call_id)
            .map(|(_, outage)| {
                outage.unwrap_or_else(|| {
                    "StreamStoreUnavailable: A Stream Store task ended without a result".to_string()
                })
            })
    }
}

impl Drop for RunCalls {
    fn drop(&mut self) {
        self.cancel();
    }
}

async fn run(
    runtime: &StreamRuntime,
    op: Op,
    settings: StreamSettings,
    slots: &Semaphore,
    note: &Note,
) -> Outcome {
    match op {
        Op::Append(request, request_id) => {
            let send = || runtime.append_records(&request, &request_id);
            let answer = tries(settings, slots, note, send).await;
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

/// Sends the request, resending while the Store reports an outage or doesn't answer. There's no
/// time limit, because the run fails its Workflow Task at the heartbeat instead. The request id
/// lets the Store recognize a resend.
async fn tries<T, R, F>(
    settings: StreamSettings,
    slots: &Semaphore,
    note: &Note,
    mut send: impl FnMut() -> F,
) -> Result<T, StreamError<R>>
where
    R: Copy + From<AnyReason> + Into<StreamErrorReason>,
    F: Future<Output = Result<T, StreamError<R>>>,
{
    let mut waits = ExponentialBuilder::new()
        .with_min_delay(settings.retry_initial_interval)
        .with_factor(2.0)
        .with_max_delay(settings.retry_max_interval)
        .without_max_times()
        .build();
    loop {
        // The wait for a slot doesn't count against `try_deadline`.
        let slot = slots
            .acquire()
            .await
            .expect("The manager never closes its slots");
        let answer = tokio::time::timeout(settings.try_deadline, send()).await;
        drop(slot);
        let error = match answer {
            Ok(Err(error)) if is_outage(&error) => error,
            Ok(answer) => return answer,
            Err(_) => StreamError::store_unavailable(format!(
                "The Store gave no answer in {:?}",
                settings.try_deadline
            )),
        };
        note.set(&error);
        // Jitter keeps many runs from retrying in lockstep.
        let wait = jittered(waits.next().unwrap_or_default(), RETRY_RANDOMIZATION);
        tokio::time::sleep(wait).await;
    }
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
    use prost::Message;
    use prost_types::Timestamp;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::time::Duration;
    use temporalio_streams::{
        AnyError, StreamStore,
        proto::{
            AppendRecord, CreateStreamRequest, Producer, StreamErrorDetails, WorkflowProducer,
            WorkflowTaskAttempt, producer::Kind,
        },
        record::StoreLimits,
    };
    use tokio::sync::mpsc;

    type Results = mpsc::UnboundedReceiver<(String, StreamResolution)>;

    /// Creates a manager backed by a [`MemoryStore`] that has the Stream `s`.
    async fn manager() -> (Arc<MemoryStore>, StreamManager, Results) {
        manager_with(StreamSettings::default()).await
    }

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

    #[tokio::test(start_paused = true)]
    async fn a_try_with_no_answer_is_an_outage() {
        let (store, manager, mut results) = manager().await;
        let mut run_r = RunCalls::default();
        store.hold(StoreOp::Append);
        run_r.dispatch(&manager, "r", vec![append(1)]);
        tokio::time::sleep(Duration::from_millis(5010)).await;
        let outage = "StreamStoreUnavailable: append of Stream \"s\" on Store \"mem\": \
                      stream_store_unavailable: The Store gave no answer in 5s";
        assert_eq!(run_r.outage().as_deref(), Some(outage));
        store.release();
        let (run_id, resolution) = results.recv().await.unwrap();
        assert_eq!(run_id, "r");
        assert!(matches!(
            resolution.outcome,
            Outcome::Append(stream_append_result::Result::Appended(_))
        ));
        assert_eq!(run_r.outage(), None);
        let tries = store.requests();
        assert!(tries.len() >= 2, "{tries:?}");
        assert!(tries.windows(2).all(|pair| pair[0] == pair[1]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_over_the_limit_waits_for_a_free_slot() {
        let settings = StreamSettings {
            max_concurrent_requests: 1,
            ..Default::default()
        };
        let (store, manager, mut results) = manager_with(settings).await;
        let mut run_r = RunCalls::default();
        store.hold(StoreOp::Append);
        run_r.dispatch(&manager, "r", vec![append(1), append(2)]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(store.requests().len(), 1);
        assert_eq!(run_r.outage(), None);
        store.release();
        let mut ended = vec![];
        for _ in 0..2 {
            let (_, resolution) = results.recv().await.unwrap();
            assert!(matches!(
                resolution.outcome,
                Outcome::Append(stream_append_result::Result::Appended(_))
            ));
            ended.push(resolution.call_id);
        }
        ended.sort();
        assert_eq!(ended, [1, 2]);
        assert_eq!(store.requests().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_store_takes_no_slot_of_another_store() {
        let mut stores = vec![];
        let mut runtimes = vec![];
        for name in ["slow", "fast"] {
            let store = Arc::new(MemoryStore::default());
            let create = CreateStreamRequest {
                stream_id: "s".to_string(),
                ..Default::default()
            };
            store.create_stream(&create, "c").await.unwrap();
            let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
            runtimes.push((name.to_string(), Arc::new(runtime)));
            stores.push(store);
        }
        let worker = StreamSettings {
            max_concurrent_requests: 2,
            ..Default::default()
        };
        let slow = StreamSettings {
            max_concurrent_requests: 1,
            ..Default::default()
        };
        let runtimes = StreamRuntimes::new(runtimes)
            .unwrap()
            .with_settings(worker)
            .unwrap()
            .with_store_settings("slow", slow)
            .unwrap();
        let (tx, mut results) = mpsc::unbounded_channel();
        let sink = move |run_id, resolution| tx.send((run_id, resolution)).unwrap();
        let manager = StreamManager::new(runtimes, Handle::current(), sink);
        let mut run_r = RunCalls::default();
        stores[0].hold(StoreOp::Append);
        let on = |call_id, store: &str| {
            let mut call = append(call_id);
            call.store = store.to_string();
            call
        };
        run_r.dispatch(
            &manager,
            "r",
            vec![on(1, "slow"), on(2, "slow"), on(3, "fast")],
        );
        let (_, resolution) = results.recv().await.unwrap();
        assert_eq!(resolution.call_id, 3);
        assert_eq!(stores[0].requests().len(), 1);
        stores[0].release();
        let mut ended = vec![];
        for _ in 0..2 {
            ended.push(results.recv().await.unwrap().1.call_id);
        }
        ended.sort();
        assert_eq!(ended, [1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_gives_its_slot_back_while_it_waits_to_retry() {
        let settings = StreamSettings {
            max_concurrent_requests: 1,
            ..Default::default()
        };
        let (store, manager, mut results) = manager_with(settings).await;
        let mut run_r = RunCalls::default();
        let down = AnyError::store_unavailable("The Store is down");
        store.fail(StoreOp::Append, down, 1);
        let dispatched = tokio::time::Instant::now();
        run_r.dispatch(&manager, "r", vec![append(1), append(2)]);
        let (_, first) = results.recv().await.unwrap();
        assert_eq!(first.call_id, 2);
        // Call 2 doesn't wait for the retry wait of call 1, so no paused time has passed.
        assert_eq!(dispatched.elapsed(), Duration::ZERO);
        let (_, second) = results.recv().await.unwrap();
        assert_eq!(second.call_id, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_call_gives_its_slot_back() {
        let settings = StreamSettings {
            max_concurrent_requests: 1,
            ..Default::default()
        };
        let (store, manager, mut results) = manager_with(settings).await;
        let mut run_a = RunCalls::default();
        let mut run_b = RunCalls::default();
        store.hold(StoreOp::Append);
        run_a.dispatch(&manager, "a", vec![append(1)]);
        run_b.dispatch(&manager, "b", vec![append(2)]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(store.requests().len(), 1);
        run_a.cancel();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(store.requests().len(), 2);
        store.release();
        let (run_id, resolution) = results.recv().await.unwrap();
        assert_eq!((run_id.as_str(), resolution.call_id), ("b", 2));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(results.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_stops_the_calls_of_a_run_and_their_outage() {
        let (store, manager, mut results) = manager().await;
        let mut run_a = RunCalls::default();
        let mut run_b = RunCalls::default();
        let down = || AnyError::store_unavailable("The Store is down");
        store.fail(StoreOp::Append, down(), usize::MAX);
        run_a.dispatch(&manager, "a", vec![append(1), append(2), append(3)]);
        run_b.dispatch(&manager, "b", vec![append(4)]);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(run_a.outage().is_some());
        run_a.cancel();
        let tries_of_a = || {
            let requests = store.requests().into_iter();
            requests
                .filter(|StoreRequest::Append(_, id)| id != "r4")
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
}
