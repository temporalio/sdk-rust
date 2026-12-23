//! Calls the Store for the Stream appends of a Worker's runs.
//!
//! Each run that appends has a tokio task, so a slow Store doesn't block the thread that drives
//! the runs. The task does two things:
//!
//! - It calls [`StreamRuntime::append_records`] for each append when the run sends it, and polls
//!   the returned futures.
//! - It reports the results of a Stream to the run in append order.
//!
//! The Store writes the calls for one Stream in call order. It also batches and retries them.
//!
//! # Outages
//!
//! The task keeps each call until the Store responds. It reports an outage of a Stream when both
//! of these are true:
//!
//! - A `FlushStream` waits for the oldest pending call of the Stream.
//! - That call has been the oldest pending call for `outage_deadline`.
//!
//! The run then fails each `FlushStream` that waits. An outage drops no call.
//!
//! The deadline restarts when the oldest pending call receives its result, so a slow Store that
//! makes progress isn't in an outage.

use super::{StreamKey, StreamRuntimes};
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
    /// The result of append `seq`, which is the last offset that the Store returned or the refusal.
    /// The offset is empty if the Store returned none.
    Resolved {
        seq: u32,
        result: Result<Vec<u8>, AppendError>,
    },
    /// The Stream has an outage. Its oldest pending append has been the oldest for
    /// `outage_deadline` while a `FlushStream` waits for it. The append stays pending.
    Outage(AppendError),
}

/// A call that the run sends to its task, in command order.
#[derive(Debug)]
// A call is sent once, so its size costs one copy.
#[allow(clippy::large_enum_variant)]
pub(crate) enum StreamCall {
    /// Calls the Store for an append.
    Append {
        stream: StreamKey,
        seq: u32,
        request: AppendRecordsRequest,
        request_id: String,
    },
    /// A `FlushStream` waits for the appends to `stream` up to `through`.
    FlushWaits { stream: StreamKey, through: u32 },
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
            lines: HashMap::new(),
            polled: FuturesUnordered::new(),
        };
        let task = self.handle.spawn(task.run(received));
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

struct Call {
    seq: u32,
    slot: Slot,
    result: Option<Result<Vec<u8>, AppendError>>,
}

/// The appends to one Stream that the task hasn't reported to the run.
struct Line {
    runtime: Arc<StreamRuntime>,
    outage_deadline: Duration,
    /// The calls, in append order.
    calls: VecDeque<Call>,
    /// A `FlushStream` waits for the appends up to this `seq`. An outage sets it to 0, so the next
    /// outage needs a new `FlushStream`.
    flush_waits: u32,
    /// When the oldest pending call became the oldest:
    ///
    /// - If no earlier call was pending, the time of the call.
    /// - Otherwise, the time when the oldest pending call before it received its result.
    since: Instant,
}

impl Drop for Line {
    fn drop(&mut self) {
        // Drop the newest call first, so the Store doesn't write an append without the earlier
        // ones.
        while let Some(call) = self.calls.pop_back() {
            drop(call.slot.lock().take());
        }
    }
}

impl Line {
    /// Returns when the task reports an outage, if a `FlushStream` waits for the oldest pending
    /// call.
    fn outage_at(&self) -> Option<Instant> {
        let first = self.pending().next()?;
        if first.seq > self.flush_waits {
            return None;
        }
        // A deadline that `Instant` can't represent means no outage.
        self.since.checked_add(self.outage_deadline)
    }

    fn pending(&self) -> impl Iterator<Item = &Call> {
        self.calls.iter().filter(|call| call.result.is_none())
    }

    fn resolve(&mut self, seq: u32, result: Result<Vec<u8>, AppendError>) {
        let call = self.calls.iter_mut().find(|call| call.seq == seq);
        if let Some(call) = call.filter(|call| call.result.is_none()) {
            call.result = Some(result);
        }
    }
}

struct Task {
    id: u64,
    run_id: String,
    runtimes: StreamRuntimes,
    local_tx: UnboundedSender<LocalInput>,
    lines: HashMap<StreamKey, Line>,
    polled: FuturesUnordered<Driver>,
}

impl Task {
    async fn run(mut self, mut received: UnboundedReceiver<StreamCall>) {
        loop {
            let outage = self
                .lines
                .iter()
                .filter_map(|(stream, line)| Some((line.outage_at()?, stream.clone())))
                .min();
            let (outage_at, outage_stream) = outage.unzip();
            let outage = async move {
                match outage_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => pending().await,
                }
            };
            tokio::select! {
                // Take calls first, so the Store receives each call before the task polls the
                // pending ones again.
                biased;
                call = received.recv() => {
                    // The run stopped its Stream work. `recv` still returns the calls that wait in
                    // the closed channel, and the task makes none of them.
                    let Some(call) = call.filter(|_| !received.is_closed()) else { return };
                    self.take(call).await;
                }
                Some((stream, seq, response)) = self.polled.next(), if !self.polled.is_empty() => {
                    self.responded(&stream, seq, response);
                }
                () = outage => {
                    let stream = outage_stream.expect("The wait ends only with an outage");
                    self.outage(&stream);
                }
            }
            self.report();
        }
    }

    fn responded(&mut self, stream: &StreamKey, seq: u32, response: Response) {
        if let Some(line) = self.lines.get_mut(stream) {
            // Only a result of the oldest pending call restarts the outage deadline.
            if line.pending().next().map(|oldest| oldest.seq) == Some(seq) {
                line.since = Instant::now();
            }
            line.resolve(seq, response.map(|appended| appended.last_offset));
        }
    }

    async fn take(&mut self, call: StreamCall) {
        match call {
            StreamCall::Append {
                stream,
                seq,
                request,
                request_id,
            } => {
                let runtime = self.line(&stream).runtime.clone();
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
                let (key, polled) = (stream.clone(), slot.clone());
                let mut driver: Driver = Box::pin(poll_fn(move |cx| {
                    let mut slot = polled.lock();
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
                let first = poll_fn(|cx| Poll::Ready(driver.as_mut().poll(cx))).await;
                let result = match first {
                    Poll::Ready((_, _, response)) => {
                        Some(response.map(|appended| appended.last_offset))
                    }
                    Poll::Pending => {
                        self.polled.push(driver);
                        None
                    }
                };
                let call = Call { seq, slot, result };
                self.line(&stream).calls.push_back(call);
            }
            StreamCall::FlushWaits { stream, through } => {
                // The run sends the `FlushWaits` of a Stream in command order, so `through`
                // doesn't go down.
                self.line(&stream).flush_waits = through;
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
                calls: VecDeque::new(),
                flush_waits: 0,
                // `report` drops a line once none of its calls is pending, so the call that
                // creates a line starts its deadline.
                since: Instant::now(),
            }
        })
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
        let outcome = Outcome::Outage(error);
        send(&self.local_tx, &self.run_id, self.id, stream, outcome);
    }

    /// Sends the run the results at the front of each line, in append order.
    fn report(&mut self) {
        for (stream, line) in &mut self.lines {
            while line.calls.front().is_some_and(|call| call.result.is_some()) {
                let call = line.calls.pop_front().expect("The line has a front call");
                let result = call.result.expect("The front call has a result");
                let outcome = Outcome::Resolved {
                    seq: call.seq,
                    result,
                };
                send(&self.local_tx, &self.run_id, self.id, stream, outcome);
            }
        }
        // The next append to a Stream creates its line again.
        self.lines.retain(|_, line| !line.calls.is_empty());
    }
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
    use std::{collections::HashSet, time::SystemTime};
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
        /// The sender of each call that has no response yet, with the `seq` of its append.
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

    /// The call for append `seq` to Stream `id` of the Store with the empty name, with `records`
    /// Records.
    fn append(id: &str, seq: u32, records: usize) -> StreamCall {
        let task = WorkflowTask::from_history(0, 3, 1, SystemTime::UNIX_EPOCH);
        let producer = WorkflowProducer {
            namespace: "n".to_string(),
            workflow_id: "w".to_string(),
            run_id: "r".to_string(),
            workflow_task_id: task.workflow_task_id,
            attempt: Some(task.attempt),
        };
        let records = (0..records).map(|_| AppendRecord {
            body: Some(Payload::default()),
        });
        StreamCall::Append {
            stream: (String::new(), id.to_string()),
            seq,
            request: AppendRecordsRequest {
                stream_id: id.to_string(),
                producer: Some(Producer {
                    kind: Some(Kind::Workflow(producer)),
                }),
                records: records.collect(),
                sequence: i64::from(seq),
            },
            request_id: seq.to_string(),
        }
    }

    /// Gives `call` to the task, as the loop of the task does. Taking a call doesn't wait for the
    /// Store.
    fn take(task: &mut Task, call: StreamCall) {
        task.take(call)
            .now_or_never()
            .expect("Taking a call doesn't wait");
    }

    /// Returns the `seq` of each pending call of the task.
    fn kept(task: &Task) -> Vec<u32> {
        let mut kept: Vec<_> = task.lines.values().flat_map(Line::pending).collect();
        kept.sort_by_key(|call| call.seq);
        kept.into_iter().map(|call| call.seq).collect()
    }

    // Runs generated steps on Streams "s" and "t" of one Store. A step is an append, a
    // `FlushStream` that waits, an outage, a Store response or a Store panic. The test checks these
    // rules:
    //
    // - Each append receives one result, in the append order of its Stream.
    // - An append whose call panicked receives `StoreCorrupt`.
    // - An outage keeps every call, and the next outage needs a new `FlushStream`.
    // - Only a result of the oldest pending append of a Stream restarts its outage deadline.
    // - If the run stops, the task drops the pending calls of each Stream newest first. A Store
    //   then doesn't write an append without the earlier ones.
    //
    // The test runs outside tokio because it doesn't yield, and tokio's task budget would then
    // delay the Store responses.
    #[test]
    fn each_append_receives_one_result_in_order() {
        for seed in 0..500 {
            let mut rng = StdRng::seed_from_u64(seed);
            let store = Arc::new(ManualStore::default());
            let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
            let runtimes = StreamRuntimes::new([(String::new(), Arc::new(runtime))]).unwrap();
            let (local_tx, mut local_rx) = mpsc::unbounded_channel();
            let mut task = Task {
                id: 0,
                run_id: "r".to_string(),
                runtimes,
                local_tx,
                lines: HashMap::new(),
                polled: FuturesUnordered::new(),
            };
            // The `seq` of each append to each Stream, in order.
            let mut appended: HashMap<String, Vec<u32>> = HashMap::new();
            // The appends whose Store call panicked.
            let mut panicked = HashSet::new();
            // The number of results of each Stream.
            let mut reported: HashMap<String, usize> = HashMap::new();
            // The outages that the task reported and that the run hasn't received yet.
            let mut outages = 0;
            // The `through` of the last `FlushWaits` of each Stream.
            let mut waited: HashMap<String, u32> = HashMap::new();
            let (mut seq, steps) = (0, rng.random_range(1..80));
            for step in 0.. {
                let draining = step >= steps;
                assert!(
                    step < steps + 10_000,
                    "seed {seed}: an append has no result"
                );
                let id = ["s", "t"][rng.random_range(0..2)];
                let stream = (String::new(), id.to_string());
                match rng.random_range(0..10) {
                    0..=4 if !draining => {
                        seq += 1;
                        // The runtime refuses an append with no Record at the call.
                        let call = append(id, seq, rng.random_range(0..3));
                        appended.entry(id.to_string()).or_default().push(seq);
                        let line = task.lines.get(&stream);
                        let waiting = line.is_some_and(|line| line.pending().next().is_some());
                        let outage = line.and_then(Line::outage_at);
                        take(&mut task, call);
                        if waiting {
                            let after = task.lines.get(&stream).and_then(Line::outage_at);
                            assert_eq!(after, outage, "seed {seed}: append {seq}");
                        }
                    }
                    8 if !draining => {
                        // A `FlushStream` waits for some of the appends so far, and
                        // `outage_deadline` may pass. Like the run, the test doesn't lower
                        // `through`.
                        let waited = waited.entry(id.to_string()).or_default();
                        *waited = rng.random_range(*waited..=seq);
                        let waits = StreamCall::FlushWaits {
                            stream: stream.clone(),
                            through: *waited,
                        };
                        take(&mut task, waits);
                        let outage = task.lines.get(&stream).and_then(Line::outage_at);
                        if outage.is_some() && rng.random_bool(0.5) {
                            let (before, since) = (kept(&task), task.lines[&stream].since);
                            task.outage(&stream);
                            outages += 1;
                            assert_eq!(
                                kept(&task),
                                before,
                                "seed {seed}: the outage dropped calls"
                            );
                            let after = task.lines.get(&stream).and_then(Line::outage_at);
                            assert_eq!(after, None, "seed {seed}: a second outage is due");
                            let after = task.lines[&stream].since;
                            assert_eq!(after, since, "seed {seed}: the deadline restarted");
                        }
                    }
                    _ => {
                        let mut calls = store.calls.lock();
                        // The task dropped the calls whose channel is closed.
                        calls.retain(|(_, call)| !call.is_closed());
                        if !calls.is_empty() {
                            let at = rng.random_range(0..calls.len());
                            let (seq, call) = calls.swap_remove(at);
                            let response = match rng.random_range(0..10) {
                                0 => {
                                    panicked.insert(seq);
                                    None
                                }
                                1 => Some(Err(AppendError::operation(
                                    AppendReason::NotFound,
                                    "Gone",
                                ))),
                                _ => Some(Ok(AppendRecordsResponse::default())),
                            };
                            let _ = call.send(response);
                        }
                    }
                }
                // Take the responses that arrived and report, like the loop of the task.
                while let Some(Some((stream, seq, response))) = task.polled.next().now_or_never() {
                    let line = task.lines.get_mut(&stream).unwrap();
                    // Move the start of the deadline back, so a restart changes it even if no
                    // time passed.
                    line.since -= Duration::from_millis(1);
                    let since = line.since;
                    let oldest = line.pending().next().map(|call| call.seq);
                    task.responded(&stream, seq, response);
                    let restarted = task.lines[&stream].since > since;
                    assert_eq!(
                        restarted,
                        oldest == Some(seq),
                        "seed {seed}: the result of append {seq}"
                    );
                }
                task.report();
                while let Ok(input) = local_rx.try_recv() {
                    let LocalInputs::LocalResolution(LocalResolutionMsg {
                        res: LocalResolution::Stream(resolution),
                        ..
                    }) = input.input
                    else {
                        panic!("seed {seed}: the task sends only Stream results");
                    };
                    let (_, id) = &resolution.stream;
                    match resolution.outcome {
                        Outcome::Resolved { seq, result } => {
                            let corrupt = result.as_ref().is_err_and(|error| {
                                error.reason == AppendReason::from(AnyReason::StoreCorrupt)
                            });
                            assert_eq!(corrupt, panicked.contains(&seq), "seed {seed}: {seq}");
                            let count = reported.entry(id.clone()).or_default();
                            assert_eq!(appended[id].get(*count), Some(&seq), "seed {seed}: {id}");
                            *count += 1;
                        }
                        Outcome::Outage(error) => {
                            assert_eq!(error.reason, AnyReason::StoreUnavailable.into());
                            outages -= 1;
                        }
                    }
                }
                if step + 1 == steps && rng.random_bool(0.5) {
                    let pending: Vec<(String, Vec<u32>)> = task
                        .lines
                        .iter()
                        .map(|((_, id), line)| {
                            (id.clone(), line.pending().map(|c| c.seq).collect())
                        })
                        .collect();
                    let kept = kept(&task);
                    let before = store.ended.lock().len();
                    drop(task);
                    let dropped = store.ended.lock()[before..].to_vec();
                    let mut all = dropped.clone();
                    all.sort_unstable();
                    assert_eq!(all, kept, "seed {seed}: the stopped task kept calls");
                    for (id, mut seqs) in pending {
                        seqs.reverse();
                        let of_stream: Vec<_> = dropped
                            .iter()
                            .copied()
                            .filter(|seq| seqs.contains(seq))
                            .collect();
                        assert_eq!(of_stream, seqs, "seed {seed}: {id}");
                    }
                    break;
                }
                if draining && reported.values().sum::<usize>() == seq as usize {
                    assert_eq!(
                        outages, 0,
                        "seed {seed}: the run didn't receive each outage"
                    );
                    break;
                }
            }
        }
    }
}
