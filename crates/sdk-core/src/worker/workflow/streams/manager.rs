//! Opens the append queues of a Worker's runs, and runs the consumer of each queue in its own
//! tokio task. A Store that gives the queue back has Core's consumer write it.
//!
//! Core's consumer writes one append at a time, and resends an append through a Store outage until
//! the Store answers. It refuses the append only when a `FlushStream` waits behind it, since only
//! that flush reports the refusal to Workflow code. [`StreamSettings`] has the retry and outage
//! rules, and the limit of requests in flight to each Store.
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
    sync::{Semaphore, mpsc, mpsc::UnboundedSender, watch},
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
        let (positions, run) = watch::channel(FlushPositions::default());
        let local_tx = self.local_tx.clone();
        let run_id = run_id.to_string();
        let task = self.handle.spawn(async move {
            let consume = async {
                match runtime.consume_appends(queue) {
                    AppendConsumer::Taken(consumer) => consumer.await,
                    AppendConsumer::Declined(queue) => {
                        write_appends(queue, &runtime, settings, &slots, run).await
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
            positions,
            pushed: 0,
            committed: 0,
            task: task.abort_handle(),
        }
    }
}

/// A pushed flush with its id, and the refusal of the check of the append before it, if any.
type Pending = (u64, PendingFlush, Option<AppendError>);

/// Positions among the flushes of one queue, counted from 1, that the run shares with Core's
/// consumer of the queue.
#[derive(Clone, Copy, Debug, Default)]
struct FlushPositions {
    /// The last flush of a `FlushStream`. The run publishes it before it pushes the appends before
    /// that flush, so it may be past the pushed flushes for a moment.
    last_flush_stream: u64,
    /// The last flush whose answer History has. The run took that answer before a completion, and
    /// a Workflow Task started after that completion.
    recorded: u64,
}

/// The caller's end of one append queue of a run, and the tokio task that consumes the queue and
/// forwards its answers. Dropping it ends the queue and stops the tokio task.
pub(super) struct RunAppender {
    appender: StreamAppender,
    pending: mpsc::UnboundedSender<Pending>,
    positions: watch::Sender<FlushPositions>,
    /// The number of flushes pushed.
    pushed: u64,
    /// The number of flushes whose answer the run took before the last committed completion.
    committed: u64,
    task: AbortHandle,
}

impl RunAppender {
    /// Pushes an append and the flush that Core pushes after it. That flush's answer reports the
    /// refusal of the check before the push, if the append fails it.
    pub(super) fn append(
        &mut self,
        request: AppendRecordsRequest,
        request_id: String,
        flush_id: u64,
    ) {
        let refused = self.appender.append(request, request_id).err();
        self.push_flush(flush_id, refused);
    }

    /// Pushes the flush of a `FlushStream`, whose position [`Self::flush_stream_ahead`] published.
    pub(super) fn flush(&mut self, flush_id: u64) {
        self.push_flush(flush_id, None);
    }

    /// Publishes the position of a `FlushStream` that comes `ahead` flushes after the pushed ones,
    /// before the appends before it are pushed. From then on Core's consumer may refuse any of
    /// those appends for an outage. It reads the queue in order, so it reaches no item past that
    /// position before the `FlushStream`.
    pub(super) fn flush_stream_ahead(&self, ahead: u64) {
        let position = self.pushed + ahead;
        self.positions
            .send_modify(|positions| positions.last_flush_stream = position);
    }

    /// Notes, at the commit of a completion, how many flushes have an answer that the run took.
    /// `unanswered` is the number of the others.
    pub(super) fn committed(&mut self, unanswered: usize) {
        self.committed = self.pushed.saturating_sub(unanswered as u64);
    }

    /// Tells Core's consumer that History has the answers that the last committed completion took.
    pub(super) fn recorded(&self) {
        let committed = self.committed;
        self.positions
            .send_modify(|positions| positions.recorded = committed);
    }

    fn push_flush(&mut self, flush_id: u64, refused: Option<AppendError>) {
        let pending = self.appender.flush();
        self.pushed += 1;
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
/// under `settings`. `slots` limits the requests in flight to the Store.
///
/// After it refuses an append for an outage, it refuses each later append up to the last
/// `FlushStream` that waited then, with no request. It writes the appends after that `FlushStream`
/// only once `run` says that History has the refusals.
async fn write_appends(
    mut queue: AppendQueue,
    runtime: &StreamRuntime,
    settings: StreamSettings,
    slots: &Semaphore,
    mut run: watch::Receiver<FlushPositions>,
) {
    let (mut last_offset, mut refusal) = (None, None);
    let mut answered = 0;
    // The outage refusal, and the position of the last `FlushStream` that waited when it came.
    let mut gave_up: Option<(AppendError, u64)> = None;
    while let Some(item) = queue.next().await {
        match item {
            AppendItem::Append {
                request,
                request_id,
            } => {
                let answer = match &gave_up {
                    Some((refused, through)) if answered < *through => Err(refused.clone()),
                    _ => {
                        if let Some((_, through)) = gave_up.take() {
                            // Until History has the refusal, a later Worker sends the refused
                            // append again, so an append written now would come before it in the
                            // Stream.
                            let recorded = run.wait_for(|run| run.recorded >= through).await;
                            // Only the run's end drops the sender, and it stops this consumer.
                            if recorded.is_err() {
                                return;
                            }
                        }
                        let flush_waits = || run.borrow().last_flush_stream > answered;
                        tries(settings, slots, runtime, &request, &request_id, flush_waits).await
                    }
                };
                match answer {
                    // An empty offset keeps the last one, so a flush returns the offset the Store
                    // set, not the empty answer of a later append.
                    Ok(appended) if !appended.last_offset.is_empty() => {
                        last_offset = Some(appended.last_offset)
                    }
                    Ok(_) => {}
                    Err(refused) => {
                        if is_outage(&refused) && gave_up.is_none() {
                            let through = run.borrow().last_flush_stream;
                            gave_up = Some((refused.clone(), through));
                        }
                        _ = refusal.get_or_insert(refused);
                    }
                }
            }
            AppendItem::Flush(answer) => {
                answer.answer(Flushed::new(last_offset.take(), refusal.take()));
                answered += 1;
            }
        }
    }
}

/// Sends the request, and resends it while the Store reports an outage or doesn't answer. The
/// outage starts when the first try fails. A failed try returns its failure as the refusal once
/// the outage has lasted `outage_deadline` and `flush_waits` holds, so an append that no
/// `FlushStream` waits for is resent until the Store answers. The request id lets the Store
/// recognize a resend.
async fn tries(
    settings: StreamSettings,
    slots: &Semaphore,
    runtime: &StreamRuntime,
    request: &AppendRecordsRequest,
    request_id: &str,
    flush_waits: impl Fn() -> bool,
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
        let lasted = outage.get_or_insert_with(Instant::now).elapsed();
        if lasted >= settings.outage_deadline && flush_waits() {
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
            let mut appender = manager.open(id, &stream);
            appender.append(request(id), id.to_string(), flush_id);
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

    // Core's consumer resends an append through an outage until the Store answers, and refuses it
    // only once the outage has lasted `outage_deadline` and a `FlushStream` waits behind it. Each
    // append between the refused one and that `FlushStream` receives the same refusal with no
    // request.
    #[tokio::test(start_paused = true)]
    async fn an_outage_refuses_an_append_only_while_a_flush_stream_waits_behind_it() {
        let store = store(&["s", "t", "u"]).await;
        let down = || AnyError::store_unavailable("down");
        store.fail(down(), usize::MAX);
        let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
        // Each wait between tries takes 8 to 12 s.
        let (longest_wait, deadline) = (Duration::from_secs(12), Duration::from_secs(30));
        let settings = StreamSettings::builder()
            .retry_initial_interval(Duration::from_secs(10))
            .retry_max_interval(Duration::from_secs(10))
            .outage_deadline(deadline)
            .build();
        let runtimes = StreamRuntimes::new([(String::new(), runtime)])
            .unwrap()
            .with_settings(settings)
            .unwrap();
        let (local_tx, mut local_rx) = mpsc::unbounded_channel();
        let manager = StreamManager::new(runtimes, local_tx);
        let open = |id: &str| {
            let stream = StreamRef {
                id: id.to_string(),
                store: String::new(),
            };
            manager.open(id, &stream)
        };
        let (mut s, mut t, mut u) = (open("s"), open("t"), open("u"));
        let start = Instant::now();
        // Returns the flush id and the refusal of the next answer, and when it came.
        let mut answer = async || {
            let LocalInputs::LocalResolution(LocalResolutionMsg {
                res: LocalResolution::Stream(resolution),
                ..
            }) = local_rx.recv().await.unwrap().input
            else {
                panic!("The manager sends only flush answers");
            };
            let StreamResolution { flush_id, flushed } = resolution;
            (flush_id, flushed.refusal, start.elapsed())
        };
        s.flush_stream_ahead(3);
        s.append(request("s"), "1".to_string(), 1);
        s.append(request("s"), "2".to_string(), 2);
        s.flush(3);
        t.append(request("t"), "4".to_string(), 4);
        u.append(request("u"), "5".to_string(), 5);
        let refused: Option<AppendError> = Some(down().into());
        let (first, second, flushed) = (answer().await, answer().await, answer().await);
        assert!(
            deadline <= first.2 && first.2 <= deadline + longest_wait,
            "{first:?}"
        );
        assert_eq!(
            [first.0, second.0, flushed.0],
            [1, 2, 3],
            "Only the append that a `FlushStream` waits for is refused"
        );
        assert_eq!(
            [first.1, second.1, flushed.1],
            [refused.clone(), refused.clone(), None]
        );
        assert!(store.requests().iter().all(|(_, id)| id != "2"));
        // Append 5 is past the deadline too, so its next failed try refuses it once a
        // `FlushStream` waits.
        let pushed = start.elapsed();
        u.flush_stream_ahead(1);
        u.flush(6);
        let (fifth, flushed) = (answer().await, answer().await);
        assert!(fifth.2 <= pushed + longest_wait, "{fifth:?}");
        assert_eq!(
            [(fifth.0, fifth.1), (flushed.0, flushed.1)],
            [(5, refused), (6, None)]
        );
        store.fail(down(), 0);
        let fourth = answer().await;
        assert_eq!((fourth.0, fourth.1), (4, None));
        assert_eq!(store.records("t").len(), 1);
    }
}
