//! Opens the append queues of a Worker's runs, and runs the consumer of each queue in its own
//! tokio task. A Store that gives the queue back gets Core's consumer, [`consume_appends`].
//!
//! # Outages
//!
//! Core's consumer writes one append at a time. A try hits an outage when the Store returns
//! `StoreUnavailable` or doesn't answer within `try_deadline`. The consumer then backs off and
//! resends the same request, so the Store can tell a resend from a new write. It never gives up,
//! because the Workflow Task heartbeat bounds it. While a try waits to retry, the queue shows the
//! outage, and a run with a queue that shows one at the heartbeat fails the task with
//! `StreamStoreUnavailable` instead of completing it. [`StreamSettings`] says why. The server then
//! retries the task, and the new attempt pushes the appends again.
//!
//! Any other answer is final, and the answer of the next flush reports a refusal.
//!
//! # Concurrency
//!
//! The Worker has at most `max_concurrent_requests` requests in flight to each Store, across all
//! its runs. Each Store has its own limit, so a slow Store can't take the slots of another one. A
//! try over the limit waits for a free slot, and a try that waits to retry gives its slot back.
//!
//! # Order of answers
//!
//! The answers of one queue reach the run in queue order, from one task that waits for them one
//! by one. The result of a `FlushStream` comes from the answers before it, so an answer that
//! overtook an earlier one could put a refusal in the wrong result.

use super::{StreamRuntimes, StreamSettings};
use backon::{BackoffBuilder, ExponentialBuilder};
use futures_util::{StreamExt, future};
use std::{collections::HashMap, future::Future, sync::Arc};
use temporalio_client::jittered;
use temporalio_common::protos::{
    coresdk::external_data::StreamFailure,
    temporal::api::{
        common::v1::{Payload, Payloads},
        failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    },
};
use temporalio_streams::{
    AnyReason, AppendConsumer, AppendItem, AppendQueue, Flushed, PendingFlush, StreamAppender,
    StreamError, StreamRuntime,
    proto::{AppendRecordsRequest, StreamErrorReason, sdk::StreamRef},
};
use tokio::{
    runtime::Handle,
    sync::{Semaphore, mpsc},
    task::AbortHandle,
};

/// Maximum failure message length in bytes, as delivered to Workflow code and recorded in a
/// marker. A Store can return error text of any size, and History keeps the message in the marker.
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;

/// Maximum jitter of a retry wait, as a fraction of the wait. Client call retries use the same
/// value.
const RETRY_RANDOMIZATION: f64 = 0.2;

/// The answer to a flush that a run pushed.
#[derive(Debug)]
pub(crate) struct StreamResolution {
    pub(crate) flush_id: u64,
    pub(crate) flushed: Flushed,
}

type Sink = Arc<dyn Fn(String, StreamResolution) + Send + Sync>;

/// Opens the append queues of a Worker's runs, and runs their consumers on the Worker's tokio
/// runtime, so a slow Store never blocks the thread that drives the runs.
pub(crate) struct StreamManager {
    runtimes: StreamRuntimes,
    handle: Handle,
    sink: Sink,
    /// The free request slots of each Store, keyed by Store name.
    slots: HashMap<String, Arc<Semaphore>>,
}

impl StreamManager {
    /// Creates a manager that runs consumers on `handle` and passes each flush answer, with its
    /// run id, to `sink`.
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

    /// Opens the queue of the run `run_id` for `stream`, and starts the task that consumes it and
    /// forwards its answers.
    pub(super) fn open(&self, run_id: &str, stream: &StreamRef) -> RunAppender {
        let store = &stream.store;
        let runtime = self
            .runtimes
            .get(store)
            .cloned()
            .expect("The run pushes nothing to a Store with no runtime");
        let settings = self.runtimes.settings(store);
        let slots = self.slots[store].clone();
        let (appender, queue) = runtime.open_appender();
        let (pending, mut flushes) = mpsc::unbounded_channel::<(u64, PendingFlush)>();
        let sink = self.sink.clone();
        let run_id = run_id.to_string();
        let task = self.handle.spawn(async move {
            let consume = consume_appends(queue, &runtime, settings, &slots);
            let forward = async {
                while let Some((flush_id, pending)) = flushes.recv().await {
                    // A flush with no answer means that the consumer ended, so no later flush of
                    // the queue gets an answer either. The run fails the task at its heartbeat.
                    let Ok(flushed) = pending.await else {
                        break;
                    };
                    sink(run_id.clone(), StreamResolution { flush_id, flushed });
                }
            };
            future::join(consume, forward).await;
        });
        RunAppender {
            appender,
            pending,
            task: task.abort_handle(),
        }
    }
}

/// The caller's end of one append queue of a run, and the task that consumes the queue and
/// forwards its answers. Dropping it ends the queue and stops the task.
pub(super) struct RunAppender {
    appender: StreamAppender,
    pending: mpsc::UnboundedSender<(u64, PendingFlush)>,
    task: AbortHandle,
}

impl RunAppender {
    pub(super) fn append(&self, request: AppendRecordsRequest, request_id: String) {
        self.appender.append(request, request_id);
    }

    pub(super) fn flush(&self, flush_id: u64) {
        let pending = self.appender.flush();
        // The receiver lives as long as the task. Once the task has ended, the flush has no
        // answer, which is what the run sees at the heartbeat.
        let _ = self.pending.send((flush_id, pending));
    }

    /// The failure of the consumer's last try while it waits to retry, if it shows one.
    pub(super) fn outage(&self) -> Option<String> {
        self.appender.outage()
    }

    /// Whether the task ended, as after a panic of the Store, so no flush gets an answer.
    pub(super) fn ended(&self) -> bool {
        self.task.is_finished()
    }
}

impl Drop for RunAppender {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Consumes an append queue as Core does for a run. The Store takes the queue under the rules of
/// [`StreamStore::consume_appends`](temporalio_streams::StreamStore::consume_appends), or gives it
/// back to Core's consumer. That consumer writes one append at a time with
/// [`StreamRuntime::append_records`], and resends an append while the Store is in an outage, under
/// `settings`. `slots` limits the requests in flight to the Store, and the consumer ends once they
/// are closed. Each answer carries the first refusal and the last offset since the previous one.
pub async fn consume_appends(
    queue: AppendQueue,
    runtime: &StreamRuntime,
    settings: StreamSettings,
    slots: &Semaphore,
) {
    match runtime.consume_appends(queue) {
        AppendConsumer::Taken(consumer) => consumer.await,
        AppendConsumer::Declined(queue) => write_appends(queue, runtime, settings, slots).await,
    }
}

async fn write_appends(
    mut queue: AppendQueue,
    runtime: &StreamRuntime,
    settings: StreamSettings,
    slots: &Semaphore,
) {
    let (mut last_offset, mut refusal) = (None, None);
    while let Some(item) = queue.next().await {
        match item {
            AppendItem::Append {
                request,
                request_id,
            } => {
                let send = || runtime.append_records(&request, &request_id);
                let Some(answer) = tries(settings, slots, &queue, send).await else {
                    return;
                };
                match answer {
                    Ok(appended) => last_offset = Some(appended.last_offset),
                    Err(refused) => _ = refusal.get_or_insert(refused),
                }
            }
            AppendItem::Flush(answer) => {
                answer.answer(Flushed::new(last_offset.take(), refusal.take()));
            }
        }
    }
}

/// Sends the request, resending while the Store reports an outage or doesn't answer. There's no
/// time limit, because the run fails its Workflow Task at the heartbeat instead. The request id
/// lets the Store recognize a resend. Returns none once `slots` are closed.
async fn tries<T, R, F>(
    settings: StreamSettings,
    slots: &Semaphore,
    queue: &AppendQueue,
    mut send: impl FnMut() -> F,
) -> Option<Result<T, StreamError<R>>>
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
        let Ok(slot) = slots.acquire().await else {
            return None;
        };
        let answer = tokio::time::timeout(settings.try_deadline, send()).await;
        drop(slot);
        let error = match answer {
            Ok(Err(error)) if is_outage(&error) => error,
            Ok(answer) => {
                queue.clear_outage();
                return Some(answer);
            }
            Err(_) => StreamError::store_unavailable(format!(
                "The Store gave no answer in {:?}",
                settings.try_deadline
            )),
        };
        queue.set_outage(cut(error.to_string()));
        // Jitter keeps many runs from retrying in lockstep.
        let wait = jittered(waits.next().unwrap_or_default(), RETRY_RANDOMIZATION);
        tokio::time::sleep(wait).await;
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

    fn append(id: &str) -> AppendRecordsRequest {
        AppendRecordsRequest {
            stream_id: id.to_string(),
            producer: Some(Producer {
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
            }),
            records: vec![AppendRecord {
                body: Some(Payload::default()),
            }],
        }
    }

    // A bridge can close its request slots at shutdown. Core's consumer then ends, and its flushes
    // have no answer, as when the Store's task ends.
    #[tokio::test]
    async fn closed_slots_end_the_consumer() {
        let store = Arc::new(MemoryStore::default());
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let (appender, queue) = runtime.open_appender();
        appender.append(append("a"), "a1".to_string());
        let flushed = appender.flush();
        let slots = Semaphore::new(1);
        slots.close();
        consume_appends(queue, &runtime, StreamSettings::default(), &slots).await;
        assert!(flushed.await.is_err());
        assert_eq!(store.requests(), []);
    }

    // A run that gives up on its Stream work drops its queues. Its consumers must stop, also while
    // they wait to retry, or they would write the appends that the retry of the task writes again.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_queue_stops_its_consumer_and_its_outage() {
        let store = Arc::new(MemoryStore::default());
        for id in ["a", "b"] {
            let create = CreateStreamRequest {
                stream_id: id.to_string(),
                ..Default::default()
            };
            store.create_stream(&create, id).await.unwrap();
        }
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))]).unwrap();
        let (tx, mut answers) = tokio::sync::mpsc::unbounded_channel();
        let sink = move |run_id, resolution| tx.send((run_id, resolution)).unwrap();
        let manager = StreamManager::new(runtimes, Handle::current(), sink);
        let stream = |id: &str| StreamRef {
            id: id.to_string(),
            store: "mem".to_string(),
        };
        let down = || AnyError::store_unavailable("The Store is down");
        store.fail(StoreOp::Append, down(), usize::MAX);
        let run_a = manager.open("a", &stream("a"));
        let run_b = manager.open("b", &stream("b"));
        run_a.append(append("a"), "a1".to_string());
        run_a.flush(1);
        run_b.append(append("b"), "b1".to_string());
        run_b.flush(2);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let outage = run_a.outage();
        let reason = "stream_store_unavailable: The Store is down";
        assert_eq!(outage.as_deref(), Some(reason));
        drop(run_a);
        let tries_of_a = || {
            let requests = store.requests().into_iter();
            requests
                .filter(|StoreRequest::Append(_, id)| id == "a1")
                .count()
        };
        let tries = tries_of_a();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(tries_of_a(), tries);
        store.fail(StoreOp::Append, AnyError::store_unavailable(""), 0);
        let (run_id, resolution) = answers.recv().await.unwrap();
        assert_eq!((run_id.as_str(), resolution.flush_id), ("b", 2));
        assert_eq!(resolution.flushed.refusal, None);
        assert_eq!(store.records("a"), []);
        assert_eq!(store.records("b").len(), 1);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(answers.try_recv().is_err());
        assert_eq!(run_b.outage(), None);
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
    fn a_failure_reads_back_as_the_failure_of_its_append() {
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
