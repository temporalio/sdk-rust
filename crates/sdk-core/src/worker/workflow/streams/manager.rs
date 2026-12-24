//! Calls the Store for the Stream appends of a Worker's runs.
//!
//! Each run that appends has a tokio task, so a slow Store doesn't block the thread that drives
//! the runs. The task has a queue for each Stream, with the appends that the Store hasn't written
//! yet. It calls [`StreamRuntime::append_records`] for the front of each queue, and tells the run
//! which appends the Store wrote.
//!
//! # Calls
//!
//! The task makes one call at a time for each Stream. A call has the Records of the oldest append
//! in the queue, and of each append after it up to the first one that doesn't fit. An append fits
//! if all of these are true:
//!
//! - It comes from the same Workflow Task attempt as the oldest one.
//! - The call stays within the [`StoreLimits`](temporalio_streams::record::StoreLimits) of the
//!   runtime.
//! - No `FlushStream` waits for the append before it. A `FlushStream` then gets the offset of its
//!   last append.
//! - The Store hasn't refused the oldest append, or a call with several appends (see "Refused
//!   calls" below).
//!
//! The run sends the commands of one hand-over in one message, so its appends can go in one call.
//!
//! # Refused calls
//!
//! If the Store refuses a call with the Records of one append, that append and the later ones stay
//! in the queue. The task makes the call again after a backoff, which starts at 1 second and
//! doubles up to 1 minute. Until the Store writes the refused append, each call has that append
//! alone.
//!
//! The task fails each `FlushStream` that waits for the refused append. A new `FlushStream` that
//! waits for it ends the backoff.
//!
//! A `FlushStream` can also start to wait during the call. The Store may have refused the call
//! before that, so the task keeps this refusal from the run and makes the call again immediately.
//!
//! If the Store refuses a call with several appends, the task doesn't know which one is the cause.
//! It reports nothing, and immediately makes a call with the oldest append alone. If the Store
//! writes that append, the size of the call was the likely cause. For example, the Store has lower
//! limits than its `StoreLimits`. The task then makes one call for each append to the Stream, for
//! as long as it runs.
//!
//! # Outages
//!
//! The task keeps each call until the Store responds. It reports an outage of a Stream when both
//! of these are true:
//!
//! - A `FlushStream` waits for an append of the call.
//! - The call has had no response for `outage_deadline`.
//!
//! The run then fails each `FlushStream` that waits. An outage drops no call.

use super::{StreamKey, StreamRuntimes, recorded};
use crate::worker::workflow::{
    LocalResolution, LocalResolutionMsg,
    workflow_stream::{LocalInput, LocalInputs},
};
use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    future::pending,
    mem,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use temporalio_streams::{
    AppendError, StreamError, StreamRuntime,
    attempt::attempt_key,
    proto::{AppendRecordsRequest, AppendRecordsResponse},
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
    /// The Store wrote the pending appends up to `seq`. `last_offset` is the offset of the last
    /// Record of append `seq`, or empty if the Store returned none.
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
            calls: FuturesUnordered::new(),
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
        // A send fails only after the task ended, and then the run fails the Workflow Task at its
        // heartbeat.
        let _ = self.calls.send(calls);
    }
}

impl Drop for RunCalls {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type Response = Result<AppendRecordsResponse, AppendError>;

/// The backoff before the task makes a refused call again for the first time.
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// Whether a call can have several appends.
enum Merging {
    On,
    /// Each call has one append, until the Store writes the oldest one that it refused. `refusal`
    /// is the error of a call with several appends, if the Store hasn't refused the oldest append
    /// alone since then.
    Paused {
        refusal: Option<AppendError>,
    },
    /// Each call has one append. The Store refused a call with several appends, and then wrote the
    /// first one alone.
    Off,
}

/// The run's appends to one Stream.
struct Line {
    runtime: Arc<StreamRuntime>,
    outage_deadline: Duration,
    /// The `seq` and the request of each append that the Store hasn't written, in order. The first
    /// one is the head.
    queue: VecDeque<(u32, AppendRecordsRequest)>,
    merging: Merging,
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
    /// The `seq` of the last append that each waiting `FlushStream` waits for. Empty after the task
    /// reports a refusal or an outage, so the next report needs a new `FlushStream`.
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

    /// Returns when the task reports an outage, if a `FlushStream` waits for the head and its call
    /// has no response.
    fn outage_at(&self) -> Option<Instant> {
        let called_at = self.called_at.filter(|_| self.flush_waits())?;
        // A deadline that `Instant` can't represent means no outage.
        called_at.checked_add(self.outage_deadline)
    }

    /// Returns the number of appends in the next call. See "Calls" in the module docs.
    fn count_for_call(&self) -> usize {
        let Some((first, head)) = self.queue.front() else {
            return 0;
        };
        if !matches!(self.merging, Merging::On) {
            return 1;
        }
        let mut last = first;
        let mergeable = self.queue.iter().take_while(|(seq, next)| {
            let joins = seq == first
                || (next.producer == head.producer && !self.flush_points.contains(last));
            last = seq;
            joins
        });
        let requests = mergeable.map(|(_, request)| request);
        // The run checked that the head alone is within the limits.
        self.runtime.limits().count_that_fit(requests)
    }
}

struct Task {
    id: u64,
    run_id: String,
    runtimes: StreamRuntimes,
    local_tx: UnboundedSender<LocalInput>,
    /// The calls of each hand-over from the run. The channel is closed once the run stopped its
    /// Stream work.
    received: UnboundedReceiver<Vec<StreamCall>>,
    /// The Streams that the run appended to.
    lines: HashMap<StreamKey, Line>,
    /// The calls that wait for a response, at most one for each Stream.
    calls: FuturesUnordered<BoxFuture<'static, (StreamKey, Response)>>,
}

impl Task {
    async fn run(mut self) {
        // The task of a stopped run makes no call, because the next run can send the same appends
        // at the same time.
        while !self.received.is_closed() {
            self.make_calls();
            let retry = due(self.first(|line| line.retry_at));
            let outage = due(self.first(Line::outage_at));
            tokio::select! {
                // Take the hand-overs first, so the task knows each `FlushStream` that waits when
                // it handles a response.
                biased;
                calls = self.received.recv() => self.take(calls.unwrap_or_default()),
                Some((stream, response)) = self.calls.next() => self.responded(&stream, response),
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
                } => self.line(&stream).queue.push_back((seq, request)),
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
            }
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
            let (mut last, mut request) = (first, request.clone());
            for (seq, next) in appends {
                last = seq;
                request.records.extend_from_slice(&next.records);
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
                merging: Merging::On,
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
                line.merging = match mem::replace(&mut line.merging, Merging::Off) {
                    Merging::Paused {
                        refusal: Some(error),
                    } => {
                        let ((store, id), failure) = (stream, recorded(&error));
                        warn!(
                            run_id = %self.run_id,
                            store = %store,
                            stream_id = %id,
                            reason = %failure.reason,
                            failure = %failure.message,
                            "The Store refused a call with several Stream appends, and then wrote \
                             the first append alone. Core now makes one call for each append of \
                             the run to the Stream."
                        );
                        Merging::Off
                    }
                    Merging::Off => Merging::Off,
                    _ => Merging::On,
                };
                let outcome = Outcome::Written { seq, last_offset };
                send(&self.local_tx, &self.run_id, self.id, stream, outcome);
                return;
            }
            Err(error) => error,
        };
        if line.called > 1 {
            line.merging = Merging::Paused {
                refusal: Some(error),
            };
            return;
        }
        if !matches!(line.merging, Merging::Off) {
            line.merging = Merging::Paused { refusal: None };
        }
        if line.flush_during_call {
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
        /// The Store refused the head, so its next call has no other append.
        alone: bool,
        /// The Store refused a call with several appends, and then didn't refuse the head alone.
        refused_merged: bool,
        /// The Store wrote the head alone after it refused a call with several appends.
        merges_nothing: bool,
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

    // Runs generated steps on Streams "s" and "t" of one Store. A step is a hand-over of appends
    // and `FlushWaits`, the end of a backoff, an outage, or a Store response. A response is a
    // success, a refusal, or an error after the Store wrote the Records. The test checks these
    // rules after each step:
    //
    // - The Store gets one call at a time for each Stream, and gets it immediately. If the Store
    //   refused the last one, nothing calls it until the backoff ends or a `FlushWaits` comes. The
    //   backoff doubles from 1 second up to 1 minute.
    // - A call has the oldest pending append and each append after it that fits. A request id
    //   identifies one request.
    // - If the Store refuses a call with several appends, the task reports nothing and immediately
    //   makes a call with the first one alone. If the Store writes it, each later call to the
    //   Stream has one append.
    // - The Records arrive in order, and the Stream has all of them at the end.
    // - The run receives an error only from a call with one append that the task made after the
    //   last `FlushWaits`. An outage drops no call. The outage deadline starts at the call.
    //
    // The test runs outside tokio because it doesn't yield, and tokio's task budget would then
    // delay the Store responses.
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
                runtimes,
                local_tx,
                received,
                lines: HashMap::new(),
                calls: FuturesUnordered::new(),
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
                        let error = match rng.random_range(0..10) {
                            0..=2 => {
                                let refused = AnyReason::Unsupported;
                                store.refuse_next(StreamError::new(refused, "refused"));
                                Some(refused)
                            }
                            3..=4 => {
                                store.lose_next_response();
                                Some(AnyReason::StoreCorrupt)
                            }
                            _ => None,
                        };
                        store.release_one(id);
                        let next = task.calls.next().now_or_never();
                        let (responded, response) = next.flatten().unwrap();
                        assert_eq!(responded, stream);
                        task.responded(&stream, response);
                        match error {
                            None => {
                                seen.queue.retain(|(seq, _)| *seq > last);
                                seen.waits.retain(|through| *through > last);
                                seen.refusals = 0;
                                seen.merges_nothing |= seen.refused_merged;
                                (seen.alone, seen.refused_merged) = (false, false);
                                outcomes.push(Ok(last));
                            }
                            Some(_) if last != seen.queue[0].0 => {
                                (seen.alone, seen.refused_merged) = (true, true);
                            }
                            Some(reason) if !stale => {
                                (seen.alone, seen.refused_merged) = (true, false);
                                seen.backs_off = true;
                                let backoff = Duration::from_secs(60.min(1 << seen.refusals));
                                seen.refusals = 6.min(seen.refusals + 1);
                                let at = task.lines[&stream].retry_at.unwrap();
                                let ends = before + backoff..=Instant::now() + backoff;
                                assert!(ends.contains(&at), "seed {seed}: {backoff:?}");
                                if seen.flush_waits() {
                                    seen.waits.clear();
                                    outcomes.push(Err((seen.flush, reason.into())));
                                }
                            }
                            Some(_) => (seen.alone, seen.refused_merged) = (true, false),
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
                            || seen.merges_nothing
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
