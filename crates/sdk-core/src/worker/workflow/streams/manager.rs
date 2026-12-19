//! Calls the Store for the Stream appends of a Worker's runs. Each run that appends has a tokio
//! task, so a slow Store doesn't block the thread that drives the runs.
//!
//! The task of a run calls [`StreamRuntime::append_records`] for each append as soon as the run
//! hands it over, in the order of the appends, and it polls the returned futures. The Store
//! writes the calls for one Stream in the order of the calls, and it batches and retries them. The
//! task sends the result of each append to the run in the order of the appends to its Stream, so
//! the run sees a refusal before the result of any later append to that Stream.
//!
//! # Outages
//!
//! The task gives up on a Stream only when a `FlushStream` waits for one of its pending appends,
//! and the Store hasn't responded on that Stream for `outage_deadline`. The clock starts at the
//! oldest pending call, and it restarts each time the oldest pending call gets a result, so a
//! slow Store that makes progress isn't an outage.
//!
//! When the task gives up, it drops every pending call of the Stream, the newest first, so the
//! Store doesn't write a later append without the earlier ones. The appends up to that
//! `FlushStream` fail with `StoreUnavailable`. The task holds the later appends, with the results
//! that some of them already have, and the ones that arrive after them, until the run releases
//! them. The run does that once History has the result
//! of that `FlushStream`. Otherwise a Worker that takes over the run would send the failed appends
//! again, after the later ones.

use super::{StreamKey, StreamRuntimes};
use crate::worker::workflow::{
    LocalResolution, LocalResolutionMsg,
    workflow_stream::{LocalInput, LocalInputs},
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, VecDeque},
    future::{pending, poll_fn},
    mem,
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
use tracing::Span;

/// The id of the next task. A task id is unique within the process, so the run ignores a late
/// result of a task that it stopped, as for a run that was evicted and replaced.
static TASK_IDS: AtomicU64 = AtomicU64::new(0);

/// What the task of a run tells the run about the appends to one Stream.
#[derive(Debug)]
pub(crate) struct StreamResolution {
    /// The task that sent it.
    pub(super) task: u64,
    pub(super) stream: StreamKey,
    pub(super) outcome: Outcome,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    /// The result of append `seq`: the last offset that the Store returned, empty if it returned
    /// none, or the refusal.
    Resolved {
        seq: u32,
        result: Result<Vec<u8>, AppendError>,
    },
    /// The task gave up on the Stream for an outage. It holds the appends after `after` until
    /// the run releases them.
    Held { after: u32 },
}

/// What the run hands to its task, in command order.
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
    /// History has the result of the `FlushStream` that the task gave up for, so the task calls
    /// the Store for the appends that it holds for `stream`.
    Release { stream: StreamKey },
}

/// Starts the tasks of a Worker's runs on the Worker's tokio runtime.
pub(crate) struct StreamManager {
    runtimes: StreamRuntimes,
    handle: Handle,
    /// The local inputs of the runs, which receive the results and the heartbeat timeouts.
    pub(super) local_tx: UnboundedSender<LocalInput>,
}

impl StreamManager {
    /// Creates a manager that runs the tasks on the current tokio runtime, which must be the
    /// Worker's, and sends each result to its run through `local_tx`.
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

    /// Starts the task that calls the Store for the appends of the run `run_id`.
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

/// The run's end of its task. Dropping it stops the task, which drops the pending calls.
pub(super) struct RunCalls {
    id: u64,
    calls: UnboundedSender<StreamCall>,
    task: AbortHandle,
}

impl RunCalls {
    pub(super) fn id(&self) -> u64 {
        self.id
    }

    pub(super) fn send(&self, call: StreamCall) {
        // A send fails only once the task has ended. The run then fails the Workflow Task at its
        // heartbeat.
        let _ = self.calls.send(call);
    }

    /// Whether the task has ended, as after a panic in a Store. Its pending appends then never
    /// receive a result.
    pub(super) fn ended(&self) -> bool {
        self.task.is_finished()
    }
}

impl Drop for RunCalls {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type Answer = Result<AppendRecordsResponse, AppendError>;

/// The future of one call, which the task can drop before it resolves.
type Slot = Arc<Mutex<Option<BoxFuture<'static, Answer>>>>;

/// Polls the future in `slot` and returns the answer of append `seq` to `stream`. Returns no
/// answer if the task dropped the future.
type Driver = BoxFuture<'static, (StreamKey, u32, Option<Answer>)>;

struct Append {
    request: AppendRecordsRequest,
    request_id: String,
}

struct Call {
    seq: u32,
    append: Arc<Append>,
    slot: Slot,
    result: Option<Result<Vec<u8>, AppendError>>,
}

/// The appends to one Stream that the task hasn't reported to the run.
struct Line {
    runtime: Arc<StreamRuntime>,
    outage_deadline: Duration,
    /// The calls in the order of the appends.
    calls: VecDeque<Call>,
    /// After an outage, the appends that wait for a release, in order. A held call keeps the
    /// result that it had when the task gave up, as a refusal of the runtime at the call.
    held: Option<Vec<Call>>,
    /// The `after` of a [`Outcome::Held`] to send once the calls before it are reported.
    held_notice: Option<u32>,
    /// A `FlushStream` waits for the appends up to this `seq`.
    flush_waits: u32,
    /// When the Store last responded on this Stream, or when the oldest pending call was made
    /// after that.
    since: Instant,
}

impl Drop for Line {
    fn drop(&mut self) {
        // The newest first, so the Store doesn't write a later append without the earlier ones.
        while let Some(call) = self.calls.pop_back() {
            drop(call.slot.lock().take());
        }
    }
}

impl Line {
    /// When the task gives up on the Stream, if a `FlushStream` waits for a pending call.
    fn outage_at(&self) -> Option<Instant> {
        let first = self.pending().next()?;
        if first.seq > self.flush_waits {
            return None;
        }
        // A deadline past the end of the clock never comes.
        self.since.checked_add(self.outage_deadline)
    }

    fn pending(&self) -> impl Iterator<Item = &Call> {
        self.calls.iter().filter(|call| call.result.is_none())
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
                // Calls come first, so the Store receives each one before the task polls on.
                biased;
                call = received.recv() => {
                    // The run stopped its Stream work.
                    let Some(call) = call else { return };
                    self.take(call).await;
                }
                Some((stream, seq, answer)) = self.polled.next(), if !self.polled.is_empty() => {
                    if let (Some(answer), Some(line)) = (answer, self.lines.get_mut(&stream)) {
                        // Only a result of the oldest pending call is progress of the Store on
                        // the Stream.
                        if line.pending().next().is_some_and(|oldest| oldest.seq == seq) {
                            line.since = Instant::now();
                        }
                        if let Some(call) = line.calls.iter_mut().find(|call| call.seq == seq) {
                            call.result = Some(answer.map(|appended| appended.last_offset));
                        }
                    }
                }
                () = outage => {
                    let stream = outage_stream.expect("The wait ends only with an outage");
                    self.give_up(&stream);
                }
            }
            self.report();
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
                let append = Arc::new(Append {
                    request,
                    request_id,
                });
                let line = self.line(&stream);
                match &mut line.held {
                    Some(held) => held.push(Call {
                        seq,
                        append,
                        slot: Slot::default(),
                        result: None,
                    }),
                    None => self.call(&stream, seq, append).await,
                }
            }
            StreamCall::FlushWaits { stream, through } => {
                let line = self.line(&stream);
                line.flush_waits = line.flush_waits.max(through);
            }
            StreamCall::Release { stream } => {
                let held = self.line(&stream).held.take();
                for call in held.into_iter().flatten() {
                    match call.result {
                        Some(_) => self.line(&stream).calls.push_back(call),
                        None => self.call(&stream, call.seq, call.append).await,
                    }
                }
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
                held: None,
                held_notice: None,
                flush_waits: 0,
                since: Instant::now(),
            }
        })
    }

    /// Calls the Store for append `seq` now, and polls the call with the others.
    async fn call(&mut self, stream: &StreamKey, seq: u32, append: Arc<Append>) {
        let line = self.line(stream);
        if line.pending().next().is_none() {
            line.since = Instant::now();
        }
        let runtime = line.runtime.clone();
        let owned = append.clone();
        let future: BoxFuture<'static, Answer> = Box::pin(async move {
            runtime
                .append_records(&owned.request, &owned.request_id)
                .await
        });
        let slot: Slot = Arc::new(Mutex::new(Some(future)));
        let mut driver = drive(stream.clone(), seq, slot.clone());
        // The first poll calls the Store, so the Store receives the calls in the order of the
        // appends.
        let first = poll_fn(|cx| Poll::Ready(driver.as_mut().poll(cx))).await;
        let result = match first {
            Poll::Ready((_, _, answer)) => answer.map(|answer| answer.map(|a| a.last_offset)),
            Poll::Pending => {
                self.polled.push(driver);
                None
            }
        };
        self.line(stream).calls.push_back(Call {
            seq,
            append,
            slot,
            result,
        });
    }

    /// Drops the pending calls of `stream`. The appends up to the `FlushStream` that waits fail
    /// with `StoreUnavailable`, and the later ones wait for a release, also those with a result,
    /// so the run receives the results in the order of the appends.
    fn give_up(&mut self, stream: &StreamKey) {
        let Some(line) = self.lines.get_mut(stream) else {
            return;
        };
        let through = line.flush_waits;
        for call in line.calls.iter().rev() {
            if call.result.is_none() {
                drop(call.slot.lock().take());
            }
        }
        let error = StreamError::store_unavailable(format!(
            "The Store hasn't responded on this Stream for {:?}",
            line.outage_deadline
        ));
        let mut held = vec![];
        for mut call in mem::take(&mut line.calls) {
            if call.seq > through {
                held.push(call);
                continue;
            }
            if call.result.is_none() {
                call.result = Some(Err(error.clone()));
            }
            line.calls.push_back(call);
        }
        line.held = Some(held);
        line.held_notice = Some(through);
        // The drivers of the dropped calls are never woken, so they would stay in `polled` until
        // the run ends. Polling the remaining calls again replaces them.
        self.polled = FuturesUnordered::new();
        for (stream, line) in &self.lines {
            for call in line.pending() {
                self.polled
                    .push(drive(stream.clone(), call.seq, call.slot.clone()));
            }
        }
    }

    /// Sends the results at the front of each line, in the order of the appends.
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
            if line.calls.is_empty()
                && let Some(after) = line.held_notice.take()
            {
                send(
                    &self.local_tx,
                    &self.run_id,
                    self.id,
                    stream,
                    Outcome::Held { after },
                );
            }
        }
        // A line with nothing to report or hold is made again by the next append to its Stream.
        self.lines
            .retain(|_, line| !line.calls.is_empty() || line.held.is_some());
    }
}

fn drive(stream: StreamKey, seq: u32, slot: Slot) -> Driver {
    Box::pin(poll_fn(move |cx| {
        let mut slot = slot.lock();
        let Some(future) = slot.as_mut() else {
            return Poll::Ready((stream.clone(), seq, None));
        };
        let Poll::Ready(answer) = future.as_mut().poll(cx) else {
            return Poll::Pending;
        };
        *slot = None;
        Poll::Ready((stream.clone(), seq, Some(answer)))
    }))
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
