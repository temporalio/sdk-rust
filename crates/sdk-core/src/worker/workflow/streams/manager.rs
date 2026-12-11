//! Opens the append queues of a Worker's runs, and runs the consumer of each queue in its own
//! tokio task. A Store that gives the queue back has Core's consumer write it.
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

use super::{StreamRuntimes, StreamSettings, cut, is_outage};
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
    sync::{Semaphore, mpsc},
    task::AbortHandle,
};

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
        let (pending, mut flushes) = mpsc::unbounded_channel::<Pending>();
        let sink = self.sink.clone();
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
                    sink(run_id.clone(), StreamResolution { flush_id, flushed });
                }
            };
            tokio::select! {
                () = consume => {}
                () = forward => {}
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

/// The caller's end of one append queue of a run, and the task that consumes the queue and
/// forwards its answers. Dropping it ends the queue and stops the task.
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
        // The receiver lives as long as the task. Once the task has ended, the flush has no
        // answer, which is what the run sees at the heartbeat.
        let _ = self.pending.send((flush_id, pending, refused));
    }

    /// The failure of the consumer's last try while it waits to retry, if it shows one.
    pub(super) fn outage(&self) -> Option<String> {
        self.appender.outage()
    }

    /// Whether the tokio task has ended, as after a panic of the Store or a dropped flush. Its
    /// flushes then never receive an answer.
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
