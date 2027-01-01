//! Calls the Store for the Stream appends and reads of a Worker's runs.
//!
//! Each run that appends or reads has a tokio task, so a slow Store doesn't block the thread that
//! drives the runs. The task queues the pending appends of each Stream and calls
//! [`StreamRuntime::append_records`] for the front of each queue. It tells the run which appends
//! the Store wrote.
//!
//! # Reads
//!
//! The run decides when to read. The task calls the Store and sends the response to the run. A
//! subscription has at most one read call at a time. If the run stops the call or starts another
//! one, the task drops the future of the call.
//!
//! Before the first live read from a Store, the task starts the notifier of the Store. The notifier
//! wakes a run that waits for Records without a Workflow Task. All runs of the Worker share it.
//!
//! During a replay, the task reads the Records of each read marker again. It keeps the last page of
//! each Stream until the replay ends, because a page often has the Records of several markers. If
//! the replay reads many Streams, it asks for smaller pages (see `MAX_REPLAY_BYTES`).
//!
//! Each Store has a few replay permits, which limit how many runs replay from it at the same time
//! (see `MAX_REPLAYS`). The task waits for a permit of the first Store that the replay reads from,
//! and keeps it until the replay ends. It reads from other Stores without their permits.
//!
//! # Appends
//!
//! For each Stream, the task sends one batch at a time. It starts with the oldest pending append
//! and includes consecutive appends while all of these conditions hold:
//!
//! - The appends belong to the same Workflow Task attempt.
//! - The batch fits within the runtime's [`StoreLimits`](temporalio_streams::record::StoreLimits).
//! - No `FlushStream` needs the preceding append's offset as its result.
//!
//! The run submits commands from one completion or one `Worker::submit_stream_commands` call in a
//! single message to allow batching.
//!
//! # Refused calls
//!
//! A refused append stays at the front of its queue, and the appends after it wait. What the task
//! does next depends on the call:
//!
//! - If the call had one append, the task fails the waiting flushes. It retries the append after a
//!   backoff, which starts at 1 second and doubles up to 1 minute. A new flush that waits for the
//!   append ends the backoff.
//! - The exception is a flush that started to wait during the call. The refusal can be older than
//!   the flush, and its cause can be gone, so the task retries immediately and doesn't report the
//!   refusal to the run.
//! - If the call had several appends, the task doesn't know which one the Store refused. It
//!   immediately retries the oldest one alone and doesn't report the refusal. Once the Store writes
//!   that append, a call can have several appends again.
//!
//! # Outages
//!
//! If a call remains unanswered for `outage_deadline` and a flush waits on its appends, the task
//! reports an outage for that Stream. The run fails the waiting flushes. The task keeps the call
//! until the Store responds.

use super::{
    StreamKey, StreamRuntimes,
    notifier::{ActivityNotifier, Notifier, Notifiers, watch_id},
    recorded,
    replay::{MAX_REPLAY_BYTES, MAX_REPLAY_PAGE_BYTES, ReplayPage},
    store_response,
};
use crate::worker::{
    WorkerConfig,
    client::WorkerClient,
    workflow::{
        LocalResolution, LocalResolutionMsg,
        workflow_stream::{LocalInput, LocalInputs},
    },
};
use futures_util::{
    FutureExt, StreamExt,
    future::{self, Abortable, BoxFuture},
    stream::FuturesUnordered,
};
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    future::pending,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use temporalio_common::protos::coresdk::external_data::StreamReadEntry;
use temporalio_streams::{
    AppendError, ReadError, StreamError, StreamRuntime,
    attempt::attempt_key,
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, ReadRecordsRequest, ReadRecordsResponse,
        StreamRecord, StreamWatch,
    },
};
use tokio::{
    runtime::Handle,
    sync::{
        Mutex, OnceCell, OwnedSemaphorePermit, Semaphore,
        mpsc::{self, UnboundedReceiver, UnboundedSender},
    },
    task::AbortHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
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
    /// The Store wrote the pending appends up to `seq`. `last_offset` is the offset of the last
    /// Record of append `seq`, or empty if the Store returned none.
    Written { seq: u32, last_offset: Vec<u8> },
    /// The Store refused the oldest pending append of the Stream, or the Stream has an outage. The
    /// append stays pending, and each `FlushStream` up to `flush` that waits for it fails. A
    /// `FlushStream` with a higher `seq` started to wait after the failure, and it receives a
    /// separate result.
    Failed { flush: u32, error: AppendError },
    /// The Records of a read marker for subscription `seq`, which the task read from the Store
    /// again for a replay. The error says why the task couldn't read them.
    ReadAgain {
        seq: u32,
        records: Result<Vec<StreamRecord>, String>,
    },
    /// The Store responded to read call `call` of subscription `seq`.
    Read {
        seq: u32,
        call: u32,
        response: Result<ReadRecordsResponse, ReadError>,
    },
}

/// A read call of a subscription.
#[derive(Debug)]
pub(in crate::worker::workflow) struct ReadCall {
    pub(in crate::worker::workflow) seq: u32,
    /// The number of the call. The run ignores the response to an older call.
    pub(in crate::worker::workflow) call: u32,
    pub(in crate::worker::workflow) store: String,
    pub(in crate::worker::workflow) request: ReadRecordsRequest,
    /// When the task makes the call. With `None`, it makes the call immediately.
    pub(in crate::worker::workflow) not_before: Option<std::time::Instant>,
    /// Until when the Store waits for a Record. `None` is for the last read of the Workflow Task,
    /// which leaves a watch and doesn't wait.
    pub(in crate::worker::workflow) until: Option<std::time::Instant>,
}

/// A call that the run sends to its task, in command order.
#[derive(Debug)]
// A call is sent once, so its size costs one copy.
#[allow(clippy::large_enum_variant)]
pub(crate) enum StreamCall {
    /// Queues an append for a call to the Store.
    Append {
        stream: StreamKey,
        seq: u32,
        request: AppendRecordsRequest,
    },
    /// The `FlushStream` with the `seq` in `flush` waits for the appends to `stream` up to
    /// `through`.
    FlushWaits {
        stream: StreamKey,
        flush: u32,
        through: u32,
    },
    /// Makes a read call. It replaces the last call of the subscription.
    Read(ReadCall),
    /// Drops the read call of subscription `seq`.
    StopRead { seq: u32 },
    /// Reads the Records of this read marker entry again for a replay. The read fails if the run is
    /// still waiting for a replay permit at `turn_by`.
    ReadAgain {
        entry: StreamReadEntry,
        turn_by: Option<std::time::Instant>,
    },
    /// Drops cached replay pages and releases the replay permit.
    EndReplay,
}

/// Starts the tasks of a Worker's runs on the Worker's tokio runtime.
pub(crate) struct StreamManager {
    notifiers: Arc<Notifiers>,
    pub(super) shutdown: CancellationToken,
    runtimes: StreamRuntimes,
    handle: Handle,
    /// The local inputs of the runs, which receive the results and the heartbeat timeouts.
    pub(super) local_tx: UnboundedSender<LocalInput>,
}

impl StreamManager {
    /// Must be called on the Worker's tokio runtime, which runs the tasks.
    pub(in crate::worker::workflow) fn new(
        config: &WorkerConfig,
        client: &Arc<dyn WorkerClient>,
        local_tx: UnboundedSender<LocalInput>,
        shutdown: CancellationToken,
    ) -> Self {
        let runtimes = config.stream_runtimes.clone();
        // A replay Worker has a mock client. It reads no Stream outside History, so it needs no
        // notifier.
        let notifiers = runtimes.stores().filter_map(|(store, runtime)| {
            let notifier = ActivityNotifier::new(
                client.internal_client()?,
                config.namespace.clone(),
                config.task_queue.clone(),
                (store.clone(), runtime.clone()),
                shutdown.clone(),
            );
            Some((store.clone(), Arc::new(notifier) as Arc<dyn Notifier>))
        });
        Self {
            notifiers: Arc::new(Notifiers::serve(notifiers)),
            shutdown: shutdown.clone(),
            runtimes: runtimes.clone(),
            handle: Handle::current(),
            local_tx,
        }
    }

    /// Waits until the notifiers have stopped, after the Worker started its shutdown.
    pub(in crate::worker::workflow) async fn shutdown(&self) {
        self.notifiers.join().await;
    }

    pub(super) fn start(&self, run_id: &str, workflow_id: &str) -> RunCalls {
        let id = TASK_IDS.fetch_add(1, Ordering::Relaxed);
        let (calls, received) = mpsc::unbounded_channel();
        let task = Task {
            id,
            run_id: run_id.to_string(),
            workflow_id: workflow_id.to_string(),
            notifiers: self.notifiers.clone(),
            runtimes: self.runtimes.clone(),
            local_tx: self.local_tx.clone(),
            received,
            lines: HashMap::new(),
            calls: FuturesUnordered::new(),
            reads: HashMap::new(),
            read_calls: FuturesUnordered::new(),
            replay_pages: HashMap::new(),
            replay_turn: Default::default(),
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
    calls: UnboundedSender<Vec<StreamCall>>,
    pub(super) task: AbortHandle,
}

impl RunCalls {
    pub(super) fn id(&self) -> u64 {
        self.id
    }

    pub(super) fn send(&self, calls: Vec<StreamCall>) {
        // A send fails only after the task ended. The run checks for that at a Workflow Task
        // heartbeat. A run with no heartbeat doesn't notice, and it loses its pending appends.
        let _ = self.calls.send(calls);
    }
}

impl Drop for RunCalls {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// How long the task waits for the response to the last read of a Workflow Task. A command of the
/// run waits for it too.
const LAST_READ_TIMEOUT: Duration = Duration::from_secs(1);

/// How long the task waits for the response to any other read, after the time that the Store waits
/// for a Record.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

type Response = Result<AppendRecordsResponse, AppendError>;

/// The backoff before the task makes a refused call again for the first time.
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// The run's appends to one Stream.
struct Line {
    runtime: Arc<StreamRuntime>,
    outage_deadline: Duration,
    /// The `seq` and the request of each append that the Store hasn't written, in order. The first
    /// one is the head.
    queue: VecDeque<(u32, Arc<AppendRecordsRequest>)>,
    /// The Store refused the last call, so each call has only the head until the Store writes it.
    head_alone: bool,
    /// The number of appends in the last call, from the head.
    called: usize,
    /// When the task made the call that waits for a response.
    called_at: Option<Instant>,
    /// A `FlushStream` started to wait for the head during its call.
    flush_during_call: bool,
    /// When the task makes the refused call again.
    retry_at: Option<Instant>,
    /// The wait after the next refusal of the head.
    backoff: Duration,
    /// The task logged a refusal of the head.
    warned: bool,
    /// The `seq` of the last append before each waiting flush. The task clears them when it reports
    /// a refusal or an outage, so it only reports again for a new flush.
    flush_points: BTreeSet<u32>,
    /// The `seq` of the last `FlushStream` that started to wait.
    last_flush: u32,
}

impl Line {
    /// Returns true if a `FlushStream` waits for the head.
    fn flush_waits(&self) -> bool {
        let head = self.queue.front();
        head.is_some_and(|(head, _)| self.flush_points.last() >= Some(head))
    }

    /// Returns the time at which the task reports an outage. Returns `None` unless a `FlushStream`
    /// waits for the head and its call has no response.
    fn outage_at(&self) -> Option<Instant> {
        let called_at = self.called_at.filter(|_| self.flush_waits())?;
        // A deadline that `Instant` can't represent means no outage.
        called_at.checked_add(self.outage_deadline)
    }

    /// Returns the number of appends in the next call. See "Calls" and "Refused calls" in the
    /// module docs.
    fn count_for_call(&self) -> usize {
        let Some((first, head)) = self.queue.front() else {
            return 0;
        };
        if self.head_alone {
            return 1;
        }
        let mut last = first;
        let mergeable = self.queue.iter().take_while(|(seq, next)| {
            let joins = seq == first
                || (next.producer == head.producer && !self.flush_points.contains(last));
            last = seq;
            joins
        });
        let requests = mergeable.map(|(_, request)| &**request);
        // The run checked that the head alone is within the limits.
        self.runtime.limits().count_that_fit(requests)
    }
}

struct Task {
    id: u64,
    run_id: String,
    workflow_id: String,
    notifiers: Arc<Notifiers>,
    runtimes: StreamRuntimes,
    local_tx: UnboundedSender<LocalInput>,
    /// The calls that the run sends. The run closes the channel when it stops its Stream work.
    received: UnboundedReceiver<Vec<StreamCall>>,
    /// The Streams that the run appended to.
    lines: HashMap<StreamKey, Line>,
    /// The calls that wait for a response, at most one for each Stream.
    calls: FuturesUnordered<BoxFuture<'static, (StreamKey, Response)>>,
    /// Maps the `seq` of each subscription with an open read call to the handle that stops it.
    reads: HashMap<u32, future::AbortHandle>,
    /// The read calls that wait for a response.
    read_calls: FuturesUnordered<BoxFuture<'static, Option<(StreamKey, Outcome)>>>,
    /// The last page of each Stream that a replay read.
    replay_pages: HashMap<StreamKey, Arc<Mutex<ReplayPage>>>,
    /// The replay permit for the first Store that the run reads from in a replay.
    ///
    /// A run that replays from several Stores acquires only this permit. Otherwise two runs that
    /// read from the same Stores in opposite order could each wait for the permit of the other one.
    replay_turn: Arc<OnceCell<OwnedSemaphorePermit>>,
}

impl Task {
    async fn run(mut self) {
        // The task of a stopped run makes no call, because Core can load the run again, and the new
        // task can send the same appends at the same time.
        while !self.received.is_closed() {
            self.make_calls();
            let retry = due(self.first(|line| line.retry_at));
            let outage = due(self.first(Line::outage_at));
            tokio::select! {
                // Take the messages of the run first, so the task knows each `FlushStream` that
                // waits when it handles a response.
                biased;
                calls = self.received.recv() => self.take(calls.unwrap_or_default()),
                Some((stream, response)) = self.calls.next() => self.responded(&stream, response),
                Some(read) = self.read_calls.next() => {
                    // A read that the run stopped has no result.
                    if let Some((stream, outcome)) = read {
                        if let Outcome::Read { seq, .. } = &outcome {
                            self.reads.remove(seq);
                        }
                        send(&self.local_tx, &self.run_id, self.id, &stream, outcome);
                    }
                }
                stream = retry => self.line(&stream).retry_at = None,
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

    fn take(&mut self, calls: Vec<StreamCall>) {
        for call in calls {
            match call {
                StreamCall::Append {
                    stream,
                    seq,
                    request,
                } => self.line(&stream).queue.push_back((seq, Arc::new(request))),
                StreamCall::FlushWaits {
                    stream,
                    flush,
                    through,
                } => {
                    let line = self.line(&stream);
                    line.last_flush = flush;
                    line.flush_points.insert(through);
                    if line.queue.front().is_some_and(|(head, _)| *head <= through) {
                        line.flush_during_call = true;
                        line.retry_at = None;
                    }
                }
                StreamCall::Read(read) => {
                    let (abort, registration) = future::AbortHandle::new_pair();
                    if let Some(replaced) = self.reads.insert(read.seq, abort) {
                        replaced.abort();
                    }
                    let read = Abortable::new(self.read(read), registration);
                    self.read_calls.push(read.map(Result::ok).boxed());
                }
                StreamCall::StopRead { seq } => {
                    if let Some(stopped) = self.reads.remove(&seq) {
                        stopped.abort();
                    }
                }
                StreamCall::ReadAgain { entry, turn_by } => {
                    let read = self.read_again(entry, turn_by);
                    self.read_calls.push(read.map(Some).boxed());
                }
                StreamCall::EndReplay => {
                    self.replay_pages.clear();
                    self.replay_turn = Default::default();
                }
            }
        }
    }

    /// Reads the Records of `entry` again for a replay. The task handles the entries of a Stream
    /// one at a time, so one page can have the Records of several entries.
    fn read_again(
        &mut self,
        entry: StreamReadEntry,
        turn_by: Option<std::time::Instant>,
    ) -> impl Future<Output = (StreamKey, Outcome)> + use<> {
        let runtime = self.runtimes.get(&entry.store).cloned();
        let runtime = runtime.expect("The run hands over no read from a Store with no runtime");
        let turns = self.runtimes.replay_turns(&entry.store).cloned();
        let turns = turns.expect("Each Store with a runtime has turns");
        let turn = self.replay_turn.clone();
        let stream = (entry.store.clone(), entry.stream_id.clone());
        let page = self.replay_pages.entry(stream.clone()).or_default().clone();
        let max_bytes = MAX_REPLAY_BYTES / self.replay_pages.len() as i64;
        let max_bytes = max_bytes.min(MAX_REPLAY_PAGE_BYTES);
        async move {
            let took_turn = turn.get_or_try_init(|| replay_turn(turns, &entry.store, turn_by));
            let records = match took_turn.await {
                Ok(_) => {
                    let mut page = page.lock().await;
                    page.read_again(&runtime, &entry, max_bytes).await
                }
                Err(error) => Err(error),
            };
            let outcome = Outcome::ReadAgain {
                seq: entry.seq,
                records,
            };
            (stream, outcome)
        }
    }

    /// Makes a read call, and returns its result with the Stream.
    fn read(&self, read: ReadCall) -> impl Future<Output = (StreamKey, Outcome)> + use<> {
        let ReadCall {
            seq,
            call,
            store,
            mut request,
            not_before,
            until,
        } = read;
        let runtime = self.runtimes.get(&store).cloned();
        let runtime = runtime.expect("The run hands over no read from a Store with no runtime");
        let watch_id = watch_id(&self.run_id, &self.workflow_id);
        let notifiers = self.notifiers.clone();
        async move {
            if let Some(at) = not_before {
                tokio::time::sleep_until(at.into()).await;
            }
            let wait =
                || until.map(|until| until.saturating_duration_since(std::time::Instant::now()));
            let timeout = wait().map_or(LAST_READ_TIMEOUT, |wait| wait + READ_TIMEOUT);
            let read = async {
                let notifier = notifiers.started(&store).await?;
                // The start of the notifier can take a part of the wait.
                match wait() {
                    Some(wait) => request.wait = wait.try_into().ok(),
                    None => {
                        request.watch = Some(StreamWatch {
                            id: watch_id,
                            notifier,
                        });
                    }
                }
                runtime.read_records(&request).await
            };
            // The timeout includes the start of the notifier. No response counts as an outage.
            let response = store_response("a read", Some(timeout), read).await;
            let outcome = Outcome::Read {
                seq,
                call,
                response,
            };
            ((store, request.stream_id), outcome)
        }
    }

    /// Makes the next call for each Stream that has an append, no call and no backoff.
    fn make_calls(&mut self) {
        for (stream, line) in &mut self.lines {
            if line.called_at.is_some() || line.retry_at.is_some() {
                continue;
            }
            line.called = line.count_for_call();
            let mut appends = line.queue.range(..line.called);
            let Some((first, request)) = appends.next() else {
                continue;
            };
            // A call with one append shares its request with the queue. Only a call with several
            // appends copies their Records.
            let (mut last, mut request) = (first, request.clone());
            for (seq, next) in appends {
                last = seq;
                Arc::make_mut(&mut request)
                    .records
                    .extend_from_slice(&next.records);
            }
            line.called_at = Some(Instant::now());
            line.flush_during_call = false;
            let runtime = line.runtime.clone();
            let producer = request.producer.as_ref();
            let attempt = attempt_key(producer.and_then(|producer| producer.kind.as_ref()));
            let attempt: String = attempt.iter().map(|byte| format!("{byte:02x}")).collect();
            // A Store repeats its first response for a request id that it remembers, so a call with
            // more Records needs another id.
            let mut request_id = format!("{}/{attempt}/{first}", self.run_id);
            if last != first {
                request_id += &format!("-{last}");
            }
            let (run_id, stream) = (self.run_id.clone(), stream.clone());
            self.calls.push(Box::pin(async move {
                let append = async { runtime.append_records(&request, &request_id).await };
                let Ok(response) = AssertUnwindSafe(append).catch_unwind().await else {
                    // The Store may have written the Records before it panicked.
                    warn!(
                        run_id = %run_id,
                        store = %stream.0,
                        stream_id = %stream.1,
                        request_id = %request_id,
                        "The Store panicked in a Stream append"
                    );
                    let message = "The Store panicked in this append";
                    return (stream, Err(StreamError::store_corrupt(message)));
                };
                (stream, response)
            }));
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
                head_alone: false,
                called: 0,
                called_at: None,
                flush_during_call: false,
                retry_at: None,
                backoff: FIRST_BACKOFF,
                warned: false,
                flush_points: BTreeSet::new(),
                last_flush: 0,
            }
        })
    }

    /// Handles the Store's response to the call for the head of `stream`.
    fn responded(&mut self, stream: &StreamKey, response: Response) {
        let Some(line) = self.lines.get_mut(stream) else {
            return;
        };
        line.called_at = None;
        let error = match response {
            Ok(AppendRecordsResponse { last_offset }) => {
                let Some((seq, _)) = line.queue.drain(..line.called).next_back() else {
                    return;
                };
                line.flush_points.retain(|through| *through > seq);
                line.backoff = FIRST_BACKOFF;
                line.warned = false;
                line.head_alone = false;
                let outcome = Outcome::Written { seq, last_offset };
                send(&self.local_tx, &self.run_id, self.id, stream, outcome);
                return;
            }
            Err(error) => error,
        };
        line.head_alone = true;
        // The task reports neither of these refusals, and immediately makes a call again. See
        // "Refused calls" in the module docs.
        if line.called > 1 || line.flush_during_call {
            return;
        }
        if !line.warned {
            line.warned = true;
            let ((store, id), failure) = (stream, recorded(&error));
            warn!(
                run_id = %self.run_id,
                store = %store,
                stream_id = %id,
                seq = line.queue.front().map(|(head, _)| *head),
                reason = %failure.reason,
                failure = %failure.message,
                "The Store refused a Stream append. Core keeps the append and sends it again, and \
                 the later appends of the run to the Stream wait for it. A FlushStream of the \
                 Stream fails with the refusal."
            );
        }
        line.retry_at = Some(Instant::now() + line.backoff);
        line.backoff = MAX_BACKOFF.min(line.backoff * 2);
        if line.flush_waits() {
            self.fail_flushes(stream, error);
        }
    }

    /// Reports an outage of `stream` to the run, which fails the `FlushStream` commands that wait.
    fn outage(&mut self, stream: &StreamKey) {
        let deadline = self.line(stream).outage_deadline;
        let error = StreamError::store_unavailable(format!(
            "The Store hasn't responded for {deadline:?} to the call for the oldest pending append \
             to this Stream"
        ));
        self.fail_flushes(stream, error);
    }

    /// Reports `error` to each `FlushStream` of `stream` that waits.
    fn fail_flushes(&mut self, stream: &StreamKey, error: AppendError) {
        let line = self.line(stream);
        line.flush_points.clear();
        let flush = line.last_flush;
        let outcome = Outcome::Failed { flush, error };
        send(&self.local_tx, &self.run_id, self.id, stream, outcome);
    }
}

/// Waits until `turn_by` for a replay permit from `turns` for `store`.
async fn replay_turn(
    turns: Arc<Semaphore>,
    store: &str,
    turn_by: Option<std::time::Instant>,
) -> Result<OwnedSemaphorePermit, String> {
    let turn = turns.acquire_owned();
    let turn = match turn_by {
        Some(at) => tokio::time::timeout_at(at.into(), turn).await,
        None => Ok(turn.await),
    };
    let turn = turn.map_err(|_| {
        format!(
            "The replay waited for its turn to read from Store `{store}` until its Workflow Task \
             timed out"
        )
    })?;
    Ok(turn.expect("Core never closes the semaphore"))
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
    use crate::{test_help::stream_store::MemoryStore, worker::workflow::streams::WorkflowTask};
    use prost::Message;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::time::SystemTime;
    use temporalio_common::protos::temporal::api::common::v1::Payload;
    use temporalio_streams::{
        AnyReason,
        proto::{AppendRecord, Producer, StreamRecord, WorkflowProducer, producer::Kind},
        record::StoreLimits,
    };

    /// What the test knows about the appends to one Stream.
    #[derive(Default)]
    struct Seen {
        /// The `seq` and the request of each append that the run doesn't know as written, in order.
        queue: VecDeque<(u32, AppendRecordsRequest)>,
        /// The body of each Record that the run appended.
        bodies: Vec<u32>,
        /// The last attempt that appended, with its number of Records.
        records: (i32, i64),
        /// The call that waits for a response.
        call: Option<SeenCall>,
        /// The `through` of each `FlushWaits` since the last failure.
        waits: BTreeSet<u32>,
        /// The `flush` of the last `FlushWaits`.
        flush: u32,
        /// How often in a row the Store refused the head.
        refusals: u32,
        /// The head waits for the end of its backoff or a `FlushWaits`.
        backs_off: bool,
        /// The Store refused the last call, so the next call has only the head.
        alone: bool,
    }

    struct SeenCall {
        /// The `seq` of the last append in the call.
        last: u32,
        called_at: Option<Instant>,
        /// A `FlushWaits` for the head came after the call.
        stale: bool,
    }

    impl Seen {
        fn flush_waits(&self) -> bool {
            let head = self.queue.front();
            head.is_some_and(|(head, _)| self.waits.iter().any(|through| through >= head))
        }
    }

    // Checks the order, the batches and the retries of the Store calls. Each seed runs generated
    // steps on Streams `s` and `t` of one Store. A step hands over appends and `FlushWaits`, ends a
    // backoff, reports an outage, or returns a Store response. A response is a success, a refusal,
    // or an error after the Store wrote the Records. The test checks these rules after each step:
    //
    // - The task makes one call at a time for each Stream, as soon as the Stream has a pending
    //   append. If the Store refuses a call with one append, the task waits until the backoff ends
    //   or a `FlushWaits` for that append comes. If such a `FlushWaits` came during the call, the
    //   task retries immediately. The backoff doubles from 1 second up to 1 minute.
    // - A call has the oldest pending append and each append after it that fits. A request id
    //   identifies one request.
    // - If the Store refuses a call with several appends, the task reports nothing and immediately
    //   makes a call with the oldest one alone. After the Store wrote that append, a call can have
    //   several appends again.
    // - The Records arrive in order, and the Stream has all of them at the end.
    // - The task reports a refusal only for a call with one append that it made after the last
    //   `FlushWaits`. It can report an outage for a call of any size, and it keeps that call. The
    //   outage deadline starts at the call.
    //
    // The test polls without yielding. Running it under Tokio would exhaust the task budget and
    // delay Store responses.
    #[test]
    fn the_store_gets_one_call_at_a_time_with_the_records_in_order() {
        let mut partial_writes = 0;
        for seed in 0..500 {
            let mut rng = StdRng::seed_from_u64(seed);
            let ids = ["s", "t"];
            let store = MemoryStore::with_streams(&ids).now_or_never().unwrap();
            ids.iter().for_each(|id| store.hold_stream(id));
            let producer = |attempt| {
                let task = WorkflowTask::from_history(0, 3, attempt, SystemTime::UNIX_EPOCH);
                Some(Producer {
                    kind: Some(Kind::Workflow(WorkflowProducer {
                        namespace: "n".to_string(),
                        workflow_id: "w".to_string(),
                        run_id: "r".to_string(),
                        workflow_task_id: task.workflow_task_id,
                        attempt: Some(task.attempt),
                    })),
                })
            };
            let body = |body: u32| Some(Payload::from(body.to_be_bytes().to_vec()));
            let stored = StreamRecord {
                producer: producer(1),
                body: body(1),
                offset: vec![],
            };
            let limits = StoreLimits::default()
                .with_max_batch_records(rng.random_range(2..=6))
                .and_then(|limits| {
                    limits.with_max_batch_bytes(rng.random_range(2..=6) * stored.encoded_len())
                })
                .unwrap();
            let runtime = StreamRuntime::new(store.clone(), limits);
            let runtimes = StreamRuntimes::new([(String::new(), Arc::new(runtime))]).unwrap();
            let (local_tx, mut local_rx) = mpsc::unbounded_channel();
            let (_calls, received) = mpsc::unbounded_channel();
            let mut task = Task {
                id: 0,
                run_id: "r".to_string(),
                workflow_id: "w".to_string(),
                notifiers: Default::default(),
                runtimes,
                local_tx,
                received,
                lines: HashMap::new(),
                calls: FuturesUnordered::new(),
                reads: HashMap::new(),
                read_calls: FuturesUnordered::new(),
                replay_pages: HashMap::new(),
                replay_turn: Default::default(),
            };
            let mut streams = HashMap::from(ids.map(|id| (id, Seen::default())));
            let mut requests = HashMap::new();
            let (mut seq, mut attempt, mut bodies, mut calls) = (0, 1, 0, 0);
            let steps = rng.random_range(1..60);
            for step in 0.. {
                let draining = step >= steps;
                if draining && streams.values().all(|seen| seen.queue.is_empty()) {
                    break;
                }
                assert!(
                    step < steps + 10_000,
                    "seed {seed}: an append isn't written"
                );
                let id = ids[rng.random_range(0..2)];
                let key = |id: &str| (String::new(), id.to_string());
                let stream = key(id);
                let seen = streams.get_mut(id).unwrap();
                let before = Instant::now();
                let mut outcomes = vec![];
                match rng.random_range(0..10) {
                    0..=3 if !draining => {
                        attempt += i32::from(rng.random_bool(0.3));
                        let mut hand_over = vec![];
                        for _ in 0..rng.random_range(1..=5) {
                            let id = ids[rng.random_range(0..2)];
                            let seen = streams.get_mut(id).unwrap();
                            if rng.random_bool(0.3) {
                                seen.flush += 1;
                                // The Store may have written the append by the time that the task
                                // gets the `FlushWaits`.
                                let through = seen.queue.back().map_or(seq, |(last, _)| *last);
                                seen.waits.insert(through);
                                if seen.queue.front().is_some_and(|(head, _)| *head <= through) {
                                    seen.backs_off = false;
                                    if let Some(call) = &mut seen.call {
                                        call.stale = true;
                                    }
                                }
                                hand_over.push(StreamCall::FlushWaits {
                                    stream: key(id),
                                    flush: seen.flush,
                                    through,
                                });
                                continue;
                            }
                            seq += 1;
                            let count = rng.random_range(1..=2);
                            let added = bodies + 1..=bodies + count;
                            bodies += count;
                            seen.bodies.extend(added.clone());
                            if seen.records.0 != attempt {
                                seen.records = (attempt, 0);
                            }
                            let request = AppendRecordsRequest {
                                stream_id: id.to_string(),
                                producer: producer(attempt),
                                records: added.map(|n| AppendRecord { body: body(n) }).collect(),
                                sequence: seen.records.1 + 1,
                            };
                            seen.records.1 += i64::from(count);
                            seen.queue.push_back((seq, request.clone()));
                            hand_over.push(StreamCall::Append {
                                stream: key(id),
                                seq,
                                request,
                            });
                        }
                        task.take(hand_over);
                    }
                    4 if seen.backs_off => {
                        seen.backs_off = false;
                        task.line(&stream).retry_at = None;
                    }
                    5 if seen.call.is_some() && seen.flush_waits() => {
                        seen.waits.clear();
                        outcomes.push(Err((seen.flush, AnyReason::StoreUnavailable.into())));
                        task.outage(&stream);
                    }
                    6.. if seen.call.is_some() => {
                        let SeenCall { last, stale, .. } = seen.call.take().unwrap();
                        match rng.random_range(0..10) {
                            0..=2 => {
                                let refused = AnyReason::Unsupported;
                                store.refuse_next(StreamError::new(refused, "refused"));
                            }
                            3..=4 => store.lose_next_response(),
                            _ => {}
                        }
                        store.release_one(id);
                        let next = task.calls.next().now_or_never();
                        let (responded, response) = next.flatten().unwrap();
                        assert_eq!(responded, stream);
                        let refusal = response.as_ref().err().map(|error| error.reason);
                        task.responded(&stream, response);
                        seen.alone = refusal.is_some();
                        match refusal {
                            None => {
                                seen.queue.retain(|(seq, _)| *seq > last);
                                seen.waits.retain(|through| *through > last);
                                seen.refusals = 0;
                                outcomes.push(Ok(last));
                            }
                            Some(reason) if last == seen.queue[0].0 && !stale => {
                                seen.backs_off = true;
                                let backoff = Duration::from_secs(60.min(1 << seen.refusals));
                                seen.refusals = 6.min(seen.refusals + 1);
                                let at = task.lines[&stream].retry_at.unwrap();
                                let ends = before + backoff..=Instant::now() + backoff;
                                assert!(ends.contains(&at), "seed {seed}: {backoff:?}");
                                if seen.flush_waits() {
                                    seen.waits.clear();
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
                            _ => panic!("seed {seed}: the run reads nothing"),
                        }
                    })
                    .collect();
                assert_eq!(reported, outcomes, "seed {seed}: {id}");

                task.make_calls();
                // The first poll of a call reaches the Store, which holds it.
                assert!(task.calls.next().now_or_never().flatten().is_none());
                for (request, request_id) in store.requests().split_off(calls) {
                    calls += 1;
                    let id = &request.stream_id[..];
                    let seen = streams.get_mut(id).unwrap();
                    assert!(seen.call.is_none(), "seed {seed}: two calls for {id}");
                    let (mut last, mut expected) = seen.queue[0].clone();
                    for (seq, next) in seen.queue.iter().skip(1) {
                        let mut longer = expected.clone();
                        longer.records.extend(next.records.clone());
                        if seen.alone
                            || next.producer != expected.producer
                            || seen.waits.contains(&last)
                            || limits.validate_append(&longer).is_err()
                        {
                            break;
                        }
                        (last, expected) = (*seq, longer);
                    }
                    assert_eq!(request, expected, "seed {seed}: {id}");
                    let pending = seen.queue.iter().map(|(_, append)| append.records.len());
                    let known = seen.bodies.len() - pending.sum::<usize>();
                    let repeated = store.bodies(id).len() - known;
                    partial_writes += i32::from((1..request.records.len()).contains(&repeated));
                    let first = requests.entry(request_id).or_insert(request.clone());
                    assert_eq!(*first, request, "seed {seed}: two requests with one id");
                    let called_at = task.lines[&key(id)].called_at;
                    assert!(called_at >= Some(before), "seed {seed}: {id}");
                    seen.call = Some(SeenCall {
                        last,
                        called_at,
                        stale: false,
                    });
                }
                for (id, seen) in &streams {
                    let written = store.bodies(id);
                    assert!(seen.bodies.starts_with(&written), "seed {seed}: {id}");
                    let Some(line) = task.lines.get(&key(id)) else {
                        continue;
                    };
                    let called_at = seen.call.as_ref().and_then(|call| call.called_at);
                    assert_eq!(line.called_at, called_at, "seed {seed}: {id}");
                    let idle = seen.queue.is_empty() || seen.backs_off;
                    assert_eq!(seen.call.is_none(), idle, "seed {seed}: {id}");
                    let waits = seen.call.is_some() && seen.flush_waits();
                    assert_eq!(line.outage_at().is_some(), waits, "seed {seed}: {id}");
                }
            }
            for (id, seen) in &streams {
                assert_eq!(store.bodies(id), seen.bodies, "seed {seed}: {id}");
            }
        }
        assert!(partial_writes > 0);
    }
}
