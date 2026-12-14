//! Opens the append queues of a Worker's runs, and runs the consumer of each queue in its own
//! tokio task. A Store that gives the queue back has Core's consumer write it.
//!
//! Core's consumer writes one append at a time, and resends an append through a Store outage up to
//! a deadline. Then it refuses that append and every later one of the queue. [`StreamSettings`]
//! has the retry and outage rules, and the limit of requests in flight to each Store.
//!
//! # Order of answers
//!
//! The answers of one queue reach the run in queue order, from one tokio task that waits for them
//! one by one. The result of a `FlushStream` comes from the answers before it, so an answer that
//! overtook an earlier one could put a refusal in the wrong result.

use super::{StreamRuntimes, StreamSettings, is_outage};
use crate::worker::workflow::{
    LocalResolution, LocalResolutionMsg,
    workflow_stream::{LocalInput, LocalInputs},
};
use backon::{BackoffBuilder, ExponentialBuilder};
use futures_util::StreamExt;
use std::{collections::HashMap, sync::Arc};
use temporalio_client::jittered;
use temporalio_streams::{
    AppendConsumer, AppendError, AppendItem, AppendQueue, Flushed, PendingFlush, StreamAppender,
    StreamError, StreamRuntime,
    proto::{AppendRecordsRequest, AppendRecordsResponse, sdk::StreamRef},
};
use tokio::{
    runtime::Handle,
    sync::{Semaphore, mpsc, mpsc::UnboundedSender},
    task::AbortHandle,
    time::Instant,
};
use tracing::Span;

/// Maximum jitter of a retry wait, as a fraction of the wait. Client call retries use the same
/// value.
const RETRY_RANDOMIZATION: f64 = 0.2;

/// The answer to a flush that a run pushed.
#[derive(Debug)]
pub(crate) struct StreamResolution {
    pub(crate) flush_id: u64,
    pub(crate) flushed: Flushed,
}

/// Opens the append queues of a Worker's runs, and runs their consumers on the Worker's tokio
/// runtime, so a slow Store never blocks the thread that drives the runs.
pub(crate) struct StreamManager {
    runtimes: StreamRuntimes,
    handle: Handle,
    /// The local inputs of the runs, which receive the flush answers and the heartbeat timeouts.
    pub(super) local_tx: UnboundedSender<LocalInput>,
    /// The free request slots of each Store, keyed by Store name.
    slots: HashMap<String, Arc<Semaphore>>,
}

impl StreamManager {
    /// Creates a manager that runs consumers on the current tokio runtime, which must be the
    /// Worker's, and sends each flush answer to its run through `local_tx`.
    pub(in crate::worker::workflow) fn new(
        runtimes: StreamRuntimes,
        local_tx: UnboundedSender<LocalInput>,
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
            handle: Handle::current(),
            local_tx,
            slots,
        }
    }

    /// Opens the queue of the run `run_id` for `stream`, and starts the tokio task that consumes it
    /// and forwards its answers.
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
        let (pending, mut flushes) = mpsc::unbounded_channel::<Pending>();
        let local_tx = self.local_tx.clone();
        let run_id = run_id.to_string();
        let task = self.handle.spawn(async move {
            let consume = async {
                match runtime.consume_appends(queue) {
                    AppendConsumer::Taken(consumer) => consumer.await,
                    AppendConsumer::Declined(queue) => {
                        write_appends(queue, &runtime, settings, &slots).await
                    }
                }
            };
            let forward = async {
                while let Some((flush_id, pending, refused)) = flushes.recv().await {
                    // A dropped flush leaves its appends unknown, so no later answer is forwarded.
                    // Ending the tokio task makes the run fail the Workflow Task at its heartbeat.
                    let Ok(flushed) = pending.await else {
                        break;
                    };
                    let flushed = Flushed::new(flushed.last_offset, flushed.refusal.or(refused));
                    let input = LocalInputs::LocalResolution(LocalResolutionMsg {
                        run_id: run_id.clone(),
                        res: LocalResolution::Stream(StreamResolution { flush_id, flushed }),
                    });
                    let span = Span::current();
                    let _ = local_tx.send(LocalInput { input, span });
                }
            };
            // The forwarder goes first, so an answer is on its way to the run before the consumer
            // reads on. A consumer can answer its last flush and end in one poll.
            tokio::pin!(forward);
            tokio::select! {
                biased;
                () = &mut forward => {}
                () = consume => forward.await,
            }
        });
        RunAppender {
            appender,
            pending,
            task: task.abort_handle(),
        }
    }
}

/// A pushed flush with its id, and the refusal of the check of the append before it, if any.
type Pending = (u64, PendingFlush, Option<AppendError>);

/// The caller's end of one append queue of a run, and the tokio task that consumes the queue and
/// forwards its answers. Dropping it ends the queue and stops the tokio task.
pub(super) struct RunAppender {
    appender: StreamAppender,
    pending: mpsc::UnboundedSender<Pending>,
    task: AbortHandle,
}

impl RunAppender {
    pub(super) fn append(
        &self,
        request: AppendRecordsRequest,
        request_id: String,
    ) -> Result<(), AppendError> {
        self.appender.append(request, request_id)
    }

    /// Pushes flush `flush_id`. Its answer reports `refused` unless the Store refused an append
    /// first.
    pub(super) fn flush(&self, flush_id: u64, refused: Option<AppendError>) {
        let pending = self.appender.flush();
        // A send fails only once the tokio task has ended. The run then fails the Workflow Task
        // at its heartbeat.
        let _ = self.pending.send((flush_id, pending, refused));
    }

    /// Whether the tokio task has ended, as after a dropped flush. Its flushes then never receive
    /// an answer.
    pub(super) fn ended(&self) -> bool {
        self.task.is_finished()
    }
}

impl Drop for RunAppender {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Core's consumer of an append queue, for a Store that declines the queue. It writes one append
/// at a time with [`StreamRuntime::append_records`], and resends an append through an outage,
/// under `settings`. After it refuses an append for an outage, it refuses the rest of the queue
/// with no request. `slots` limits the requests in flight to the Store.
async fn write_appends(
    mut queue: AppendQueue,
    runtime: &StreamRuntime,
    settings: StreamSettings,
    slots: &Semaphore,
) {
    let (mut last_offset, mut refusal) = (None, None);
    let mut stopped: Option<AppendError> = None;
    while let Some(item) = queue.next().await {
        match item {
            AppendItem::Append {
                request,
                request_id,
            } => {
                let answer = match &stopped {
                    Some(refused) => Err(refused.clone()),
                    None => tries(settings, slots, runtime, &request, &request_id).await,
                };
                match answer {
                    // An empty offset keeps the last one, so a flush returns the offset the Store
                    // set, not the empty answer of a later append.
                    Ok(appended) if !appended.last_offset.is_empty() => {
                        last_offset = Some(appended.last_offset)
                    }
                    Ok(_) => {}
                    Err(refused) => {
                        // A later Worker sends a refused append again, so a later append written
                        // now would come before it in the Stream.
                        if is_outage(&refused) {
                            stopped = Some(refused.clone());
                        }
                        _ = refusal.get_or_insert(refused);
                    }
                }
            }
            AppendItem::Flush(answer) => {
                answer.answer(Flushed::new(last_offset.take(), refusal.take()));
            }
        }
    }
}

/// Sends the request, and resends it while the Store reports an outage or doesn't answer. The
/// outage starts when the first try fails, and the first failed try after `outage_deadline`
/// returns its failure as the refusal. The request id lets the Store recognize a resend.
async fn tries(
    settings: StreamSettings,
    slots: &Semaphore,
    runtime: &StreamRuntime,
    request: &AppendRecordsRequest,
    request_id: &str,
) -> Result<AppendRecordsResponse, AppendError> {
    let mut waits = ExponentialBuilder::new()
        .with_min_delay(settings.retry_initial_interval)
        .with_factor(2.0)
        .with_max_delay(settings.retry_max_interval)
        .without_max_times()
        .build();
    let mut outage = None;
    loop {
        // The wait for a slot doesn't count against `try_deadline`.
        let slot = slots.acquire().await;
        let slot = slot.expect("Nothing closes the request slots of a Store");
        let send = runtime.append_records(request, request_id);
        let answer = tokio::time::timeout(settings.try_deadline, send).await;
        drop(slot);
        let error = match answer {
            Ok(Err(error)) if is_outage(&error) => error,
            Ok(answer) => return answer,
            Err(_) => StreamError::store_unavailable(format!(
                "The Store gave no answer in {:?}",
                settings.try_deadline
            )),
        };
        if outage.get_or_insert_with(Instant::now).elapsed() >= settings.outage_deadline {
            return Err(error);
        }
        // Jitter keeps many runs from retrying in lockstep.
        let wait = jittered(waits.next().unwrap_or_default(), RETRY_RANDOMIZATION);
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::stream_store::MemoryStore;
    use std::time::Duration;
    use temporalio_common::protos::temporal::api::common::v1::Payload;
    use temporalio_streams::{
        AnyError, StreamStore,
        proto::{
            AppendRecord, CreateStreamRequest, Producer, WorkflowProducer, WorkflowTaskAttempt,
            producer::Kind,
        },
        record::StoreLimits,
    };

    async fn store(ids: &[&str]) -> Arc<MemoryStore> {
        let store = Arc::new(MemoryStore::default());
        for id in ids {
            let create = CreateStreamRequest {
                stream_id: id.to_string(),
                ..Default::default()
            };
            store.create_stream(&create, id).await.unwrap();
        }
        store
    }

    /// An append of one empty Record to Stream `id`, from a Workflow Producer.
    fn request(id: &str) -> AppendRecordsRequest {
        let producer = WorkflowProducer {
            namespace: "n".to_string(),
            workflow_id: id.to_string(),
            run_id: id.to_string(),
            workflow_task_id: 0,
            attempt: Some(WorkflowTaskAttempt {
                started_event_id: 3,
                attempt: 1,
                started_time: Some(Default::default()),
            }),
        };
        AppendRecordsRequest {
            stream_id: id.to_string(),
            producer: Some(Producer {
                kind: Some(Kind::Workflow(producer)),
            }),
            records: vec![AppendRecord {
                body: Some(Payload::default()),
            }],
        }
    }

    // A try that waits to retry gives its request slot back, so another queue of the same Store
    // goes on. The paused clock moves only when every task is idle, so that answer comes at 0 s.
    #[tokio::test(start_paused = true)]
    async fn a_try_that_waits_to_retry_gives_its_slot_back() {
        let store = store(&["a", "b"]).await;
        store.fail(AnyError::store_unavailable("down"), 1);
        let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
        let settings = StreamSettings::builder()
            .retry_initial_interval(Duration::from_secs(60))
            .retry_max_interval(Duration::from_secs(60))
            .max_concurrent_requests(1)
            .build();
        let runtimes = StreamRuntimes::new([(String::new(), runtime)])
            .unwrap()
            .with_settings(settings)
            .unwrap();
        let (local_tx, mut local_rx) = mpsc::unbounded_channel();
        let manager = StreamManager::new(runtimes, local_tx);
        let open = |id: &str, flush_id| {
            let stream = StreamRef {
                id: id.to_string(),
                store: String::new(),
            };
            let appender = manager.open(id, &stream);
            appender.append(request(id), id.to_string()).unwrap();
            appender.flush(flush_id, None);
            appender
        };
        let start = Instant::now();
        let (_a, _b) = (open("a", 1), open("b", 2));
        let mut answered = vec![];
        for _ in 0..2 {
            let LocalInputs::LocalResolution(LocalResolutionMsg {
                res: LocalResolution::Stream(resolution),
                ..
            }) = local_rx.recv().await.unwrap().input
            else {
                panic!("The manager sends only flush answers");
            };
            answered.push((resolution.flush_id, start.elapsed()));
        }
        assert_eq!(answered[0].1, Duration::ZERO, "{answered:?}");
    }

    // The first failed try after `outage_deadline` refuses its append, and every later append of
    // the queue receives the same refusal with no request. A new queue of the Stream writes again.
    #[tokio::test(start_paused = true)]
    async fn an_outage_refusal_refuses_the_rest_of_its_queue() {
        let store = store(&["s"]).await;
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        // Each wait takes 8 to 12 s, so the tries of the first append come at 0 s, 8 to 12 s and
        // 16 to 24 s, and only the third is past the deadline.
        let deadline = Duration::from_secs(14);
        let settings = StreamSettings::builder()
            .retry_initial_interval(Duration::from_secs(10))
            .retry_max_interval(Duration::from_secs(10))
            .outage_deadline(deadline)
            .build();
        let slots = Semaphore::new(1);
        let down = || AnyError::store_unavailable("down");
        let refused = || Some(down().into());
        // Returns the refusal in the answer of the flush after append `seq`, how long the answer
        // took, and the number of requests that the Store has received.
        let appended = async |appender: &StreamAppender, seq: u32| {
            let start = Instant::now();
            appender.append(request("s"), seq.to_string()).unwrap();
            let flushed = appender.flush().await.unwrap();
            (flushed.refusal, start.elapsed(), store.requests().len())
        };
        let (appender, queue) = runtime.open_appender();
        let first_queue = async {
            store.fail(down(), 3);
            let (refusal, after, tries) = appended(&appender, 1).await;
            assert!(after >= deadline, "{after:?}");
            assert_eq!((refusal, tries), (refused(), 3));
            // The Store is up again.
            assert_eq!(appended(&appender, 2).await, (refused(), Duration::ZERO, 3));
        };
        tokio::select! {
            () = write_appends(queue, &runtime, settings, &slots) => unreachable!(),
            () = first_queue => {}
        }
        let (appender, queue) = runtime.open_appender();
        let zero = StreamSettings {
            outage_deadline: Duration::ZERO,
            ..settings
        };
        let second_queue = async {
            assert_eq!(appended(&appender, 3).await, (None, Duration::ZERO, 4));
            store.fail(down(), 1);
            assert_eq!(appended(&appender, 4).await, (refused(), Duration::ZERO, 5));
        };
        tokio::select! {
            () = write_appends(queue, &runtime, zero, &slots) => unreachable!(),
            () = second_queue => {}
        }
    }
}
