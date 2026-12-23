//! Calls the Store for the Stream appends of a Worker's runs.
//!
//! Each run that appends has a tokio task, so a slow Store doesn't block the thread that drives
//! the runs. The task has a queue for each Stream, with each append that the Store hasn't written
//! yet. The first append in a queue is its head. The task does two things:
//!
//! - It calls [`StreamRuntime::append_records`] for the appends in the queue, and polls the
//!   returned futures.
//! - It tells the run which appends the Store wrote, in append order.
//!
//! The Store writes the calls for one Stream in call order. It also batches them, and retries them
//! through an outage.
//!
//! # Which calls the task makes
//!
//! The task calls the Store for an append in two cases:
//!
//! - The append is the head. The Store wrote each append before it.
//! - The last response for the Stream was a success, for an append of the same Workflow Task
//!   attempt.
//!
//! So the first append of an attempt goes alone, and the rest of the attempt follows without
//! waiting. The Store accepts any `sequence` as the first one of an attempt. If the task sent two
//! appends of a new attempt together, the Store could refuse the first and write the second. After
//! one write, the Store refuses each append that isn't the next one of its attempt.
//!
//! # Refused appends
//!
//! An append that the Store refuses stays in the queue. The task sends it again with the same
//! request id:
//!
//! - If the call was stale, the task tells the run nothing. It sends the append again when the
//!   append is the head, or when the second case above allows it.
//! - Otherwise the call was for the head, and the task fails each `FlushStream` that waits for the
//!   append. It sends the append again after a backoff, which starts at 1 second and doubles up to
//!   1 minute. A new `FlushStream` that waits for the append ends the backoff.
//!
//! A call is stale in two cases:
//!
//! - The task made it behind another call. The refusal can come from the refusal of that call.
//! - A new `FlushStream` started to wait for the append during the call. The refusal can be from
//!   before that `FlushStream`, which then gets a new call.
//!
//! # Outages
//!
//! The task keeps each call until the Store responds. It reports an outage of a Stream when both
//! of these are true:
//!
//! - A `FlushStream` waits for the head of the queue.
//! - The call for the head has had no response for `outage_deadline`.
//!
//! The run then fails each `FlushStream` that waits. An outage drops no call.
//!
//! The deadline restarts when the Store writes the head, so a slow Store that makes progress isn't
//! in an outage.

use super::{StreamKey, StreamRuntimes, recorded};
use crate::worker::workflow::{
    LocalResolution, LocalResolutionMsg,
    workflow_stream::{LocalInput, LocalInputs},
};
use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, VecDeque},
    future::{pending, poll_fn},
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::Poll,
    time::Duration,
};
use temporalio_streams::{
    AppendError, StreamError, StreamRuntime,
    proto::{AppendRecordsRequest, AppendRecordsResponse, Producer},
};
use tokio::{
    runtime::Handle,
    sync::mpsc::{self, UnboundedReceiver, UnboundedSender},
    task::AbortHandle,
    time::Instant,
};
use tracing::{Span, warn};

/// The id of the next task. Ids are unique within the process, so a run can ignore a late result
/// of a task that it stopped.
static TASK_IDS: AtomicU64 = AtomicU64::new(0);

/// A report from the task of a run about the appends to one Stream.
#[derive(Debug)]
pub(crate) struct StreamResolution {
    /// The id of the task that sent it.
    pub(super) task: u64,
    pub(super) stream: StreamKey,
    pub(in crate::worker::workflow) outcome: Outcome,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    /// The Store wrote append `seq`, which was the oldest pending one. `last_offset` is empty if
    /// the Store returned none.
    Written { seq: u32, last_offset: Vec<u8> },
    /// The Store refused the oldest pending append of the Stream, or the Stream has an outage. The
    /// append stays pending, and each `FlushStream` up to `flush` that waits for it fails. A
    /// `FlushStream` with a higher `seq` started to wait after the failure, and it receives a
    /// separate result.
    Failed { flush: u32, error: AppendError },
}

/// A call that the run sends to its task, in command order.
#[derive(Debug)]
// A call is sent once, so its size costs one copy.
#[allow(clippy::large_enum_variant)]
pub(crate) enum StreamCall {
    /// Queues an append for its call to the Store.
    Append {
        stream: StreamKey,
        seq: u32,
        request: AppendRecordsRequest,
        request_id: String,
    },
    /// The `FlushStream` with the `seq` in `flush` waits for the appends to `stream` up to
    /// `through`.
    FlushWaits {
        stream: StreamKey,
        flush: u32,
        through: u32,
    },
}

/// Starts the tasks of a Worker's runs on the Worker's tokio runtime.
pub(crate) struct StreamManager {
    runtimes: StreamRuntimes,
    handle: Handle,
    /// The local inputs of the runs, which receive the results and the heartbeat timeouts.
    pub(super) local_tx: UnboundedSender<LocalInput>,
}

impl StreamManager {
    /// Must be called on the Worker's tokio runtime, which runs the tasks.
    pub(in crate::worker::workflow) fn new(
        runtimes: StreamRuntimes,
        local_tx: UnboundedSender<LocalInput>,
    ) -> Self {
        Self {
            runtimes,
            handle: Handle::current(),
            local_tx,
        }
    }

    pub(super) fn start(&self, run_id: &str) -> RunCalls {
        let id = TASK_IDS.fetch_add(1, Ordering::Relaxed);
        let (calls, received) = mpsc::unbounded_channel();
        let task = Task {
            id,
            run_id: run_id.to_string(),
            runtimes: self.runtimes.clone(),
            local_tx: self.local_tx.clone(),
            received,
            lines: HashMap::new(),
            polled: FuturesUnordered::new(),
        };
        let task = self.handle.spawn(task.run());
        RunCalls {
            id,
            calls,
            task: task.abort_handle(),
        }
    }
}

/// The run's handle to its task. Dropping it stops the task, which drops the pending calls.
pub(super) struct RunCalls {
    id: u64,
    calls: UnboundedSender<StreamCall>,
    pub(super) task: AbortHandle,
}

impl RunCalls {
    pub(super) fn id(&self) -> u64 {
        self.id
    }

    pub(super) fn send(&self, call: StreamCall) {
        // A send fails only after the task ended, and then the run fails the Workflow Task at its
        // heartbeat.
        let _ = self.calls.send(call);
    }
}

impl Drop for RunCalls {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type Response = Result<AppendRecordsResponse, AppendError>;

/// The future of one call. The [`Line`] of the call shares it with the task, so that a dropped
/// `Line` can drop its calls newest first.
type Slot = Arc<Mutex<Option<BoxFuture<'static, Response>>>>;

/// Polls the future of a [`Slot`], and returns the Store's response with the Stream and `seq` of
/// its append.
type Driver = BoxFuture<'static, (StreamKey, u32, Response)>;

/// The backoff before the task sends a refused append again for the first time.
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// A call that waits for its response.
struct Call {
    slot: Slot,
    /// The task keeps an error of this call from the run. See "Refused appends" in the module
    /// docs.
    stale: bool,
}

/// An append in the queue of its Stream.
struct Entry {
    seq: u32,
    request: Arc<AppendRecordsRequest>,
    request_id: Arc<str>,
    call: Option<Call>,
    /// The offset that the Store returned when it wrote the append.
    written: Option<Vec<u8>>,
}

/// The run's appends to one Stream.
struct Line {
    runtime: Arc<StreamRuntime>,
    outage_deadline: Duration,
    /// The appends that the task hasn't reported as written, in append order.
    queue: VecDeque<Entry>,
    /// The index in `queue` of the first append that has no call and that the Store hasn't
    /// written, or the length of `queue` if there is none. The task keeps it so that a call
    /// doesn't scan a long queue.
    uncalled: usize,
    /// The Producer of the append in the last response, which has the Workflow Task attempt.
    /// `None` if the response was an error, or if the task has none yet.
    wrote: Option<Producer>,
    /// When the task sends the refused head again.
    retry_at: Option<Instant>,
    /// The wait after the next refusal of the head.
    backoff: Duration,
    /// The task logged a refusal of the head.
    warned: bool,
    /// A `FlushStream` waits for the appends up to this `seq`. The task sets it to 0 when it
    /// reports a refusal or an outage, so the next report needs a new `FlushStream`.
    flush_waits: u32,
    /// The `seq` of the last `FlushStream` that started to wait.
    last_flush: u32,
    /// The start of the outage deadline: when the current head became the head, or when the task
    /// last sent it as the head.
    since: Instant,
}

impl Drop for Line {
    fn drop(&mut self) {
        // Drop the newest call first, so the Store doesn't write an append without the earlier
        // ones.
        while let Some(entry) = self.queue.pop_back() {
            if let Some(call) = entry.call {
                drop(call.slot.lock().take());
            }
        }
    }
}

impl Line {
    /// Returns when the task reports an outage, if a `FlushStream` waits for the head and the call
    /// for the head has no response.
    fn outage_at(&self) -> Option<Instant> {
        let head = self.queue.front().filter(|head| head.call.is_some())?;
        if head.seq > self.flush_waits {
            return None;
        }
        // A deadline that `Instant` can't represent means no outage.
        self.since.checked_add(self.outage_deadline)
    }

    /// Returns the index of the next append that the task can call the Store for. See "Which calls
    /// the task makes" in the module docs.
    fn next_call(&self) -> Option<usize> {
        let next = self.queue.get(self.uncalled)?;
        let can_call = if self.uncalled == 0 {
            self.retry_at.is_none()
        } else {
            self.wrote.is_some() && self.wrote == next.request.producer
        };
        can_call.then_some(self.uncalled)
    }
}

struct Task {
    id: u64,
    run_id: String,
    runtimes: StreamRuntimes,
    local_tx: UnboundedSender<LocalInput>,
    /// The calls from the run. The channel is closed once the run stopped its Stream work.
    received: UnboundedReceiver<StreamCall>,
    /// The Streams that the run appended to. A line stays until the task ends, because the next
    /// append needs to know which attempt wrote last.
    lines: HashMap<StreamKey, Line>,
    polled: FuturesUnordered<Driver>,
}

impl Task {
    async fn run(mut self) {
        loop {
            let retry = due(self.first(|line| line.retry_at));
            let outage = due(self.first(Line::outage_at));
            tokio::select! {
                // Take calls first, so the Store receives each call before the task polls the
                // pending ones again.
                biased;
                call = self.received.recv() => {
                    // The run stopped its Stream work. `recv` still returns the calls that wait in
                    // the closed channel, and the task makes none of them.
                    let Some(call) = call.filter(|_| !self.received.is_closed()) else { return };
                    self.take(call).await;
                }
                Some((stream, seq, response)) = self.polled.next(), if !self.polled.is_empty() => {
                    self.responded(&stream, seq, response);
                    self.make_calls(&stream).await;
                }
                stream = retry => self.retry(&stream).await,
                stream = outage => self.outage(&stream),
            }
        }
    }

    /// Returns the earliest time that `at` returns for a line, and the Stream of that line.
    fn first(&self, at: impl Fn(&Line) -> Option<Instant>) -> Option<(Instant, StreamKey)> {
        let lines = self.lines.iter();
        let times = lines.filter_map(|(stream, line)| Some((at(line)?, stream.clone())));
        times.min()
    }

    async fn take(&mut self, call: StreamCall) {
        let stream = match call {
            StreamCall::Append {
                stream,
                seq,
                request,
                request_id,
            } => {
                self.line(&stream).queue.push_back(Entry {
                    seq,
                    request: Arc::new(request),
                    request_id: request_id.into(),
                    call: None,
                    written: None,
                });
                stream
            }
            StreamCall::FlushWaits {
                stream,
                flush,
                through,
            } => {
                let line = self.line(&stream);
                line.last_flush = flush;
                // The run sends the `FlushWaits` of a Stream in command order, so `through`
                // doesn't go down.
                line.flush_waits = through;
                if let Some(head) = line.queue.front_mut().filter(|head| head.seq <= through) {
                    match &mut head.call {
                        Some(call) => call.stale = true,
                        None => line.retry_at = None,
                    }
                }
                stream
            }
        };
        self.make_calls(&stream).await;
    }

    /// Sends the refused head of `stream` again.
    async fn retry(&mut self, stream: &StreamKey) {
        self.line(stream).retry_at = None;
        self.make_calls(stream).await;
    }

    /// Makes every call for `stream` that [`Line::next_call`] allows. Makes none for a stopped run,
    /// whose appends the next run can send at the same time.
    async fn make_calls(&mut self, stream: &StreamKey) {
        while !self.received.is_closed()
            && let Some(line) = self.lines.get_mut(stream)
            && let Some(next) = line.next_call()
        {
            if next == 0 {
                line.since = Instant::now();
            }
            let runtime = line.runtime.clone();
            let entry = &mut line.queue[next];
            let seq = entry.seq;
            let (request, request_id) = (entry.request.clone(), entry.request_id.clone());
            let (run_id, (store, stream_id)) = (self.run_id.clone(), stream.clone());
            let append = async move { runtime.append_records(&request, &request_id).await };
            let future: BoxFuture<'static, Response> = Box::pin(async move {
                let Ok(response) = AssertUnwindSafe(append).catch_unwind().await else {
                    // The Store may have written the Records before it panicked.
                    warn!(
                        run_id = %run_id,
                        store = %store,
                        stream_id = %stream_id,
                        seq,
                        "The Store panicked in a Stream append"
                    );
                    return Err(StreamError::store_corrupt(
                        "The Store panicked in this append",
                    ));
                };
                response
            });
            let slot: Slot = Arc::new(Mutex::new(Some(future)));
            entry.call = Some(Call {
                slot: slot.clone(),
                stale: next > 0,
            });
            // A call that the Store refused leaves the calls for the appends after it in flight,
            // so the next uncalled append comes after those.
            let called = line.queue.range(next..);
            let called = called.take_while(|entry| entry.call.is_some() || entry.written.is_some());
            line.uncalled = next + called.count();
            let key = stream.clone();
            let mut driver: Driver = Box::pin(poll_fn(move |cx| {
                let mut slot = slot.lock();
                // A dropped line took the future, and the task doesn't poll this driver again.
                let Some(future) = slot.as_mut() else {
                    return Poll::Pending;
                };
                let Poll::Ready(response) = future.as_mut().poll(cx) else {
                    return Poll::Pending;
                };
                *slot = None;
                Poll::Ready((key.clone(), seq, response))
            }));
            // The first poll calls the Store, so the Store receives the calls in append order.
            match poll_fn(|cx| Poll::Ready(driver.as_mut().poll(cx))).await {
                Poll::Ready((_, _, response)) => self.responded(stream, seq, response),
                Poll::Pending => self.polled.push(driver),
            }
        }
    }

    fn line(&mut self, stream: &StreamKey) -> &mut Line {
        let runtimes = &self.runtimes;
        self.lines.entry(stream.clone()).or_insert_with(|| {
            let (store, _) = stream;
            Line {
                runtime: runtimes
                    .get(store)
                    .cloned()
                    .expect("The run hands over no append to a Store with no runtime"),
                outage_deadline: runtimes.settings(store).outage_deadline,
                queue: VecDeque::new(),
                uncalled: 0,
                wrote: None,
                retry_at: None,
                backoff: FIRST_BACKOFF,
                warned: false,
                flush_waits: 0,
                last_flush: 0,
                since: Instant::now(),
            }
        })
    }

    /// Handles the Store's response to the call for append `seq`.
    fn responded(&mut self, stream: &StreamKey, seq: u32, response: Response) {
        let Some(line) = self.lines.get_mut(stream) else {
            return;
        };
        // The queue is in append order, so its `seq` values increase.
        let Ok(at) = line.queue.binary_search_by_key(&seq, |entry| entry.seq) else {
            return;
        };
        let entry = &mut line.queue[at];
        let stale = entry.call.take().is_some_and(|call| call.stale);
        let error = match response {
            Ok(appended) => {
                entry.written = Some(appended.last_offset);
                line.wrote.clone_from(&entry.request.producer);
                // The run takes the results in append order, so a written append waits here for
                // the appends before it.
                while let Some(head) = line.queue.front_mut()
                    && let Some(last_offset) = head.written.take()
                {
                    let written = head.seq;
                    line.queue.pop_front();
                    line.uncalled -= 1;
                    line.backoff = FIRST_BACKOFF;
                    line.warned = false;
                    line.since = Instant::now();
                    let outcome = Outcome::Written {
                        seq: written,
                        last_offset,
                    };
                    send(&self.local_tx, &self.run_id, self.id, stream, outcome);
                }
                return;
            }
            Err(error) => error,
        };
        line.wrote = None;
        line.uncalled = line.uncalled.min(at);
        if stale {
            return;
        }
        // Only a call for the head isn't stale.
        if !line.warned {
            line.warned = true;
            let ((store, id), failure) = (stream, recorded(&error));
            warn!(
                run_id = %self.run_id,
                store = %store,
                stream_id = %id,
                seq,
                reason = %failure.reason,
                failure = %failure.message,
                "The Store refused a Stream append. Core keeps the append and sends it again, and \
                 the later appends of the run to the Stream wait for it. A FlushStream of the \
                 Stream fails with the refusal."
            );
        }
        line.retry_at = Some(Instant::now() + line.backoff);
        line.backoff = MAX_BACKOFF.min(line.backoff * 2);
        if seq <= line.flush_waits {
            line.flush_waits = 0;
            let flush = line.last_flush;
            let outcome = Outcome::Failed { flush, error };
            send(&self.local_tx, &self.run_id, self.id, stream, outcome);
        }
    }

    /// Reports an outage of `stream` to the run, which fails the `FlushStream` commands that wait.
    fn outage(&mut self, stream: &StreamKey) {
        let Some(line) = self.lines.get_mut(stream) else {
            return;
        };
        line.flush_waits = 0;
        let error = StreamError::store_unavailable(format!(
            "The oldest pending append to this Stream has been the oldest for {:?} with no result",
            line.outage_deadline
        ));
        let flush = line.last_flush;
        let outcome = Outcome::Failed { flush, error };
        send(&self.local_tx, &self.run_id, self.id, stream, outcome);
    }
}

/// Waits until the time in `first`, and returns its Stream. Doesn't return for `None`.
async fn due(first: Option<(Instant, StreamKey)>) -> StreamKey {
    let Some((at, stream)) = first else {
        return pending().await;
    };
    tokio::time::sleep_until(at).await;
    stream
}

fn send(
    local_tx: &UnboundedSender<LocalInput>,
    run_id: &str,
    task: u64,
    stream: &StreamKey,
    outcome: Outcome,
) {
    let resolution = StreamResolution {
        task,
        stream: stream.clone(),
        outcome,
    };
    let input = LocalInputs::LocalResolution(LocalResolutionMsg {
        run_id: run_id.to_string(),
        res: LocalResolution::Stream(resolution),
    });
    let span = Span::current();
    let _ = local_tx.send(LocalInput { input, span });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::workflow::streams::WorkflowTask;
    use futures_util::FutureExt;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::{
        collections::{BTreeMap, HashSet},
        time::SystemTime,
    };
    use temporalio_common::protos::temporal::api::common::v1::Payload;
    use temporalio_streams::{
        AnyReason, AppendReason, CreateError, DescribeError, ReadError, StreamStore,
        proto::{
            AppendRecord, CreateStreamRequest, CreateStreamResponse, DescribeStreamRequest,
            DescribeStreamResponse, Producer, ReadRecordsRequest, ReadRecordsResponse,
            WorkflowProducer, producer::Kind,
        },
        record::StoreLimits,
    };
    use tokio::sync::oneshot;

    /// A Store whose calls wait until the test sends their response. `None` makes the call panic.
    #[derive(Default)]
    struct ManualStore {
        /// The sender of each call that the test hasn't seen yet, with the `seq` of its append.
        calls: Mutex<Vec<(u32, oneshot::Sender<Option<Response>>)>>,
        /// The `seq` of each call whose future ended or was dropped, in that order.
        ended: Mutex<Vec<u32>>,
    }

    /// Adds its `seq` to [`ManualStore::ended`] when the future of its call ends or is dropped.
    struct Ended<'a>(u32, &'a Mutex<Vec<u32>>);

    impl Drop for Ended<'_> {
        fn drop(&mut self) {
            self.1.lock().push(self.0);
        }
    }

    impl StreamStore for ManualStore {
        fn create_stream<'a>(
            &'a self,
            _: &'a CreateStreamRequest,
            _: &'a str,
        ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>> {
            unimplemented!("No test creates a Stream of this Store")
        }

        fn append_records<'a>(
            &'a self,
            _: &'a AppendRecordsRequest,
            request_id: &'a str,
        ) -> BoxFuture<'a, Response> {
            let (sender, response) = oneshot::channel();
            let seq = request_id.parse().expect("The request id is the seq");
            self.calls.lock().push((seq, sender));
            Box::pin(async move {
                let _ended = Ended(seq, &self.ended);
                let response = response.await.expect("The test responds to each call");
                response.expect("The Store broke")
            })
        }

        fn read_records<'a>(
            &'a self,
            _: &'a ReadRecordsRequest,
        ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
            unimplemented!("No test reads this Store")
        }

        fn describe_stream<'a>(
            &'a self,
            _: &'a DescribeStreamRequest,
        ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>> {
            unimplemented!("No test describes a Stream of this Store")
        }
    }

    /// The call for append `seq` to Stream `id` of the Store with the empty name, from Workflow
    /// Task attempt `attempt`.
    fn append(id: &str, seq: u32, attempt: i32) -> StreamCall {
        let task = WorkflowTask::from_history(0, 3, attempt, SystemTime::UNIX_EPOCH);
        let producer = WorkflowProducer {
            namespace: "n".to_string(),
            workflow_id: "w".to_string(),
            run_id: "r".to_string(),
            workflow_task_id: task.workflow_task_id,
            attempt: Some(task.attempt),
        };
        StreamCall::Append {
            stream: (String::new(), id.to_string()),
            seq,
            request: AppendRecordsRequest {
                stream_id: id.to_string(),
                producer: Some(Producer {
                    kind: Some(Kind::Workflow(producer)),
                }),
                records: vec![AppendRecord {
                    body: Some(Payload::default()),
                }],
                sequence: i64::from(seq),
            },
            request_id: seq.to_string(),
        }
    }

    /// Runs a step of the task, which doesn't wait for the Store.
    fn immediately(step: impl Future<Output = ()>) {
        step.now_or_never().expect("A step doesn't wait");
    }

    /// What the test knows about the appends to one Stream.
    #[derive(Default)]
    struct Seen {
        /// The `seq` and the attempt of each append that the run doesn't know as written, in order.
        queue: VecDeque<(u32, i32)>,
        /// The pending calls by `seq`, each with whether the task keeps its error from the run.
        calls: BTreeMap<u32, (oneshot::Sender<Option<Response>>, bool)>,
        /// The appends in `queue` that the Store wrote.
        written: HashSet<u32>,
        /// The attempt of the append in the last response. `None` if the response was an error.
        wrote: Option<i32>,
        /// The `through` of the last `FlushWaits`, or 0 after a failure.
        waits: u32,
        /// The `flush` of the last `FlushWaits`.
        flush: u32,
        /// How often in a row the Store refused the head.
        refusals: u32,
        /// The head waits for `Task::retry` or a `FlushWaits`.
        backs_off: bool,
    }

    // Runs generated steps on Streams "s" and "t" of one Store. A step is an append, a
    // `FlushStream` that waits, the end of a backoff, an outage, or a Store response. A response is
    // a success, a refusal or a panic. The test checks these rules after each step:
    //
    // - The task calls the Store for the head, or for an append of the attempt that the last
    //   response wrote. Each append before it is written or has a call. The task makes each such
    //   call immediately.
    // - The head has a call, unless the Store refused it and nothing ended the backoff. A call that
    //   comes again has the same request id. The backoff doubles from 1 second up to 1 minute.
    // - The run receives one `Written` for each append, in the append order of the Stream.
    // - The run receives an error only from a call that the task made for the head, after the last
    //   `FlushWaits` that waits for the head. An outage drops no call.
    // - The outage deadline restarts when the head changes and when the task calls the Store for
    //   the head, and at no other time.
    // - If the run stops, the task drops the pending calls of each Stream newest first. A Store
    //   then doesn't write an append without the earlier ones.
    //
    // The test runs outside tokio because it doesn't yield, and tokio's task budget would then
    // delay the Store responses.
    #[test]
    fn the_store_gets_each_append_after_the_earlier_ones() {
        for seed in 0..500 {
            let mut rng = StdRng::seed_from_u64(seed);
            let store = Arc::new(ManualStore::default());
            let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
            let runtimes = StreamRuntimes::new([(String::new(), Arc::new(runtime))]).unwrap();
            let (local_tx, mut local_rx) = mpsc::unbounded_channel();
            let (_calls, received) = mpsc::unbounded_channel();
            let mut task = Task {
                id: 0,
                run_id: "r".to_string(),
                runtimes,
                local_tx,
                received,
                lines: HashMap::new(),
                polled: FuturesUnordered::new(),
            };
            let mut streams = HashMap::from(["s", "t"].map(|id| (id, Seen::default())));
            let (mut seq, mut attempt, steps) = (0, 1, rng.random_range(1..80));
            for step in 0.. {
                let draining = step >= steps;
                if draining && streams.values().all(|seen| seen.queue.is_empty()) {
                    break;
                }
                assert!(
                    step < steps + 10_000,
                    "seed {seed}: an append isn't written"
                );
                let id = ["s", "t"][rng.random_range(0..2)];
                let stream = (String::new(), id.to_string());
                let seen = streams.get_mut(id).unwrap();
                let head = seen.queue.front().map(|(seq, _)| *seq);
                // Move the start of the deadline back, so a restart changes it even if no time
                // passed.
                if let Some(line) = task.lines.get_mut(&stream) {
                    line.since -= Duration::from_millis(1);
                }
                let since = task.lines.get(&stream).map(|line| line.since);
                let before = Instant::now();
                let mut outcomes = vec![];
                match rng.random_range(0..10) {
                    0..=3 if !draining => {
                        seq += 1;
                        attempt += i32::from(rng.random_bool(0.2));
                        seen.queue.push_back((seq, attempt));
                        immediately(task.take(append(id, seq, attempt)));
                    }
                    4 if !draining => {
                        // Like the run, the test doesn't lower `through`.
                        seen.waits = rng.random_range(seen.waits..=seq);
                        if let Some(head) = head.filter(|head| *head <= seen.waits) {
                            seen.backs_off = false;
                            if let Some((_, stale)) = seen.calls.get_mut(&head) {
                                *stale = true;
                            }
                        }
                        seen.flush += 1;
                        let (flush, through) = (seen.flush, seen.waits);
                        immediately(task.take(StreamCall::FlushWaits {
                            stream: stream.clone(),
                            flush,
                            through,
                        }));
                    }
                    5 if seen.backs_off => {
                        seen.backs_off = false;
                        immediately(task.retry(&stream));
                    }
                    6 if task.lines.get(&stream).and_then(Line::outage_at).is_some() => {
                        seen.waits = 0;
                        outcomes.push(Err((seen.flush, AnyReason::StoreUnavailable.into())));
                        task.outage(&stream);
                    }
                    7.. if !seen.calls.is_empty() => {
                        let at = rng.random_range(0..seen.calls.len());
                        let called = *seen.calls.keys().nth(at).unwrap();
                        let (call, stale) = seen.calls.remove(&called).unwrap();
                        let (response, error) = match rng.random_range(0..10) {
                            0 => (None, Some(AnyReason::StoreCorrupt.into())),
                            1..=3 => {
                                let refused = AppendReason::NotFound;
                                let error = AppendError::operation(refused, "Gone");
                                (Some(Err(error)), Some(refused))
                            }
                            _ => (Some(Ok(AppendRecordsResponse::default())), None),
                        };
                        let _ = call.send(response);
                        let next = task.polled.next().now_or_never();
                        let (stream, responded, response) = next.flatten().unwrap();
                        assert_eq!(responded, called);
                        task.responded(&stream, called, response);
                        immediately(task.make_calls(&stream));
                        let mut queue = seen.queue.iter();
                        let of_call = queue.find(|(seq, _)| *seq == called).unwrap().1;
                        seen.wrote = error.is_none().then_some(of_call);
                        match error {
                            None => {
                                seen.written.insert(called);
                                while let Some((head, _)) = seen.queue.front().copied()
                                    && seen.written.contains(&head)
                                {
                                    seen.queue.pop_front();
                                    seen.refusals = 0;
                                    outcomes.push(Ok(head));
                                }
                            }
                            Some(reason) if !stale => {
                                seen.backs_off = true;
                                let backoff = Duration::from_secs(60.min(1 << seen.refusals));
                                seen.refusals = 6.min(seen.refusals + 1);
                                let at = task.lines[&stream].retry_at.unwrap();
                                let ends = before + backoff..=Instant::now() + backoff;
                                assert!(ends.contains(&at), "seed {seed}: {backoff:?}");
                                if seen.waits >= called {
                                    seen.waits = 0;
                                    outcomes.push(Err((seen.flush, reason)));
                                }
                            }
                            Some(_) => {}
                        }
                    }
                    _ => continue,
                }
                let reported: Vec<_> = std::iter::from_fn(|| local_rx.try_recv().ok())
                    .map(|input| {
                        let LocalInputs::LocalResolution(LocalResolutionMsg {
                            res: LocalResolution::Stream(resolution),
                            ..
                        }) = input.input
                        else {
                            panic!("seed {seed}: the task sends only Stream results");
                        };
                        assert_eq!(resolution.stream, stream);
                        match resolution.outcome {
                            Outcome::Written { seq, .. } => Ok(seq),
                            Outcome::Failed { flush, error } => Err((flush, error.reason)),
                        }
                    })
                    .collect();
                assert_eq!(reported, outcomes, "seed {seed}: {id}");

                // The head changed, or the task calls the Store for it.
                let mut restarts = outcomes.iter().any(Result::is_ok);
                for (called, sender) in store.calls.lock().drain(..) {
                    let at = seen
                        .queue
                        .iter()
                        .position(|(seq, _)| *seq == called)
                        .unwrap();
                    let mut before = seen.queue.range(..at).map(|(seq, _)| seq);
                    assert!(
                        before
                            .all(|seq| seen.written.contains(seq) || seen.calls.contains_key(seq)),
                        "seed {seed}: the Store got append {called} before an earlier one"
                    );
                    let same_attempt = seen.wrote == Some(seen.queue[at].1);
                    assert!(at == 0 || same_attempt, "seed {seed}: append {called}");
                    restarts |= at == 0;
                    let earlier = seen.calls.insert(called, (sender, at > 0));
                    assert!(
                        earlier.is_none(),
                        "seed {seed}: two calls of append {called}"
                    );
                }
                if let Some((head, _)) = seen.queue.front() {
                    let has_call = seen.calls.contains_key(head);
                    assert_eq!(has_call, !seen.backs_off, "seed {seed}: append {head}");
                    let line = &task.lines[&stream];
                    let mut idle = seen.queue.iter().filter(|(seq, _)| {
                        !seen.written.contains(seq) && !seen.calls.contains_key(seq)
                    });
                    let next = idle.next().map(|(_, attempt)| *attempt);
                    let held = !has_call || next.is_none() || next != seen.wrote;
                    assert!(held, "seed {seed}: {id} waits with no reason");
                    let waits = has_call && *head <= seen.waits;
                    assert_eq!(line.outage_at().is_some(), waits, "seed {seed}: {id}");
                    let restarted = since.is_none_or(|since| line.since > since);
                    assert_eq!(restarted, restarts, "seed {seed}: {id}");
                }
                if step + 1 == steps && rng.random_bool(0.5) {
                    let before = store.ended.lock().len();
                    drop(task);
                    let dropped = store.ended.lock()[before..].to_vec();
                    for seen in streams.values() {
                        let of_stream = dropped.iter().filter(|seq| seen.calls.contains_key(seq));
                        assert!(
                            of_stream.eq(seen.calls.keys().rev()),
                            "seed {seed}: {dropped:?}"
                        );
                    }
                    let calls: usize = streams.values().map(|seen| seen.calls.len()).sum();
                    assert_eq!(dropped.len(), calls, "seed {seed}");
                    break;
                }
            }
        }
    }
}
