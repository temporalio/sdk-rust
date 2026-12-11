//! Opens the append queues of a Worker's runs, and runs the consumer of each queue in its own
//! tokio task. A Store that gives the queue back has Core's consumer write it.
//!
//! Core's consumer writes one append at a time, and resends an append while the Store is in an
//! outage. [`StreamSettings`] has the retry and outage rules, and the limit of requests in flight
//! to each Store.
//!
//! # Order of answers
//!
//! The answers of one queue reach the run in queue order, from one tokio task that waits for them
//! one by one. The result of a `FlushStream` comes from the answers before it, so an answer that
//! overtook an earlier one could put a refusal in the wrong result.

use super::{StreamRuntimes, StreamSettings, cut, is_outage};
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
            let consume = consume_appends(queue, &runtime, settings, &slots);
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

    /// The failure of the consumer's last try while it waits to retry, if it shows one.
    pub(super) fn outage(&self) -> Option<String> {
        self.appender.outage()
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

/// Consumes an append queue. The Store takes the queue under the rules of
/// [`StreamStore::consume_appends`](temporalio_streams::StreamStore::consume_appends), or gives it
/// back to Core's consumer. That consumer writes one append at a time with
/// [`StreamRuntime::append_records`], and resends an append while the Store is in an outage, under
/// `settings`. `slots` limits the requests in flight to the Store, and the consumer ends once they
/// are closed.
async fn consume_appends(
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
                let tried = tries(settings, slots, &queue, runtime, &request, &request_id);
                let Some(answer) = tried.await else {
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
async fn tries(
    settings: StreamSettings,
    slots: &Semaphore,
    queue: &AppendQueue,
    runtime: &StreamRuntime,
    request: &AppendRecordsRequest,
    request_id: &str,
) -> Option<Result<AppendRecordsResponse, AppendError>> {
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
        let send = runtime.append_records(request, request_id);
        let answer = tokio::time::timeout(settings.try_deadline, send).await;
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

    // A try that waits to retry gives its request slot back, so the appends of another queue of
    // the same Store go on. On a paused clock the time moves only once every tokio task is idle, so
    // the answer for Stream "b" arrives at once, while Stream "a" waits to retry.
    #[tokio::test(start_paused = true)]
    async fn a_try_that_waits_to_retry_gives_its_slot_back() {
        let store = Arc::new(MemoryStore::default());
        for id in ["a", "b"] {
            let create = CreateStreamRequest {
                stream_id: id.to_string(),
                ..Default::default()
            };
            store.create_stream(&create, id).await.unwrap();
        }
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
            let request = AppendRecordsRequest {
                stream_id: id.to_string(),
                producer: Some(Producer {
                    kind: Some(Kind::Workflow(producer)),
                }),
                records: vec![AppendRecord {
                    body: Some(Payload::default()),
                }],
            };
            appender.append(request, id.to_string()).unwrap();
            appender.flush(flush_id, None);
            appender
        };
        let start = tokio::time::Instant::now();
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
        assert_eq!(answered[0], (2, Duration::ZERO), "{answered:?}");
        assert_eq!(answered[1].0, 1, "{answered:?}");
        let requests = store.requests().into_iter();
        let streams: Vec<String> = requests.map(|(request, _)| request.stream_id).collect();
        assert_eq!(streams, ["a", "b", "a"]);
    }
}
