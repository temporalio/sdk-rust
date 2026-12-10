//! An in-memory Stream Store for Core tests. Tests can make calls hang, fail, panic or lose their
//! responses to exercise Core against a slow or broken Store.

use futures_util::future::BoxFuture;
use parking_lot::{Condvar, Mutex};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::Duration,
};
use temporalio_streams::{
    AnyError, AnyReason, AppendError, AppendReason, CreateError, DescribeError, ReadError,
    ReadReason, StreamError, StreamStore,
    attempt::{ATTEMPT_KEY_LEN, attempt_key, producer_key},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, ReadRecordsRequest, ReadRecordsResponse,
        StreamRecord,
    },
};
use tokio::sync::watch;

/// A Store operation, used to pick which calls `hold`, `fail`, `panic_once` and `lose_answers`
/// affect.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Op {
    Append,
    Read,
}

/// A call received by the Store, so tests can check what Core sent.
#[derive(Clone, Debug, PartialEq)]
pub enum Request {
    /// An append and its request id.
    Append(AppendRecordsRequest, String),
    Read(ReadRecordsRequest),
}

/// A written batch. A resend with the same attempt key and request id gets these offsets back
/// instead of writing the batch again.
struct Written {
    key: [u8; ATTEMPT_KEY_LEN],
    request_id: String,
    offsets: (Vec<u8>, Vec<u8>),
}

struct Stream {
    /// The Record at index `i` gets offset `base + 16 * (i + 1)`. Each Stream has its own base, so
    /// an offset from the wrong Stream gets caught.
    base: u64,
    records: Vec<StreamRecord>,
    /// The last `WINDOW` batches of each Producer, keyed by Producer key, oldest first.
    producers: HashMap<Vec<u8>, VecDeque<Written>>,
}

impl Stream {
    fn offset(&self, index: usize) -> Vec<u8> {
        (self.base + (index as u64 + 1) * 16).to_be_bytes().to_vec()
    }
}

#[derive(Default)]
struct State {
    streams: HashMap<String, Stream>,
    requests: Vec<Request>,
    held: HashSet<Op>,
    /// How many more held calls of each kind may proceed.
    passes: HashMap<Op, usize>,
    panic_once: HashSet<Op>,
    held_streams: HashSet<String>,
    failures: HashMap<Op, (AnyError, usize)>,
    lost_answers: HashMap<Op, usize>,
    /// Whether arriving reads wait at the gate.
    gating: bool,
    /// The reads waiting at the gate, by their index in `requests`.
    gated: HashSet<usize>,
    /// How many reads have passed the gate.
    let_go: usize,
    /// Whether reads block their thread until [`MemoryStore::unblock`].
    blocking: bool,
    /// The most calls that were in the Store at once.
    most_pending: usize,
    /// How many reads block their thread now.
    blocked: usize,
}

/// How many recent batches per Producer and Stream are kept for resend detection. A resend of an
/// older batch is written again.
const WINDOW: usize = 4;

/// In-memory Store that detects resends and fences. On each Stream, a resend of one of a
/// Producer's last `WINDOW` batches gets that batch's offsets back, even from an earlier attempt.
/// Any other write from an earlier attempt, after a later attempt has written, is FENCED.
/// A read with no Record to return waits up to its `wait` for one.
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<State>,
    released: watch::Sender<u64>,
    /// Bumped on every request and write, and when a call leaves its holds, so
    /// [`Self::wait_until`] knows when to recheck.
    changes: watch::Sender<u64>,
    unblocked: Condvar,
}

impl MemoryStore {
    /// Blocks calls of `op` until [`Self::release`].
    pub fn hold(&self, op: Op) {
        self.state.lock().held.insert(op);
    }

    /// Lets `count` held calls of `op` proceed while the hold lasts. A call dropped while waiting
    /// doesn't use one up.
    pub fn pass(&self, op: Op, count: usize) {
        *self.state.lock().passes.entry(op).or_default() += count;
        self.released.send_modify(|count| *count += 1);
    }

    /// Releases all held calls and stops holding new ones.
    pub fn release(&self) {
        let mut state = self.state.lock();
        state.held.clear();
        state.passes.clear();
        drop(state);
        self.released.send_modify(|count| *count += 1);
    }

    /// Blocks calls on Stream `id` until [`Self::release_stream`].
    pub fn hold_stream(&self, id: &str) {
        self.state.lock().held_streams.insert(id.to_string());
    }

    /// Releases held calls on Stream `id`.
    pub fn release_stream(&self, id: &str) {
        self.state.lock().held_streams.remove(id);
        self.released.send_modify(|count| *count += 1);
    }

    /// Panics on the next call of `op`.
    pub fn panic_once(&self, op: Op) {
        self.state.lock().panic_once.insert(op);
    }

    /// Fails the next `times` calls of `op` with `error`, without performing them.
    pub fn fail(&self, op: Op, error: AnyError, times: usize) {
        self.state.lock().failures.insert(op, (error, times));
    }

    /// Failures of `op` still left from [`Self::fail`].
    pub fn failures_left(&self, op: Op) -> usize {
        self.state
            .lock()
            .failures
            .get(&op)
            .map_or(0, |(_, times)| *times)
    }

    /// Performs the next `times` calls of `op` but returns `StoreUnavailable`, as if the response
    /// were lost. Core then resends, so tests can check that the resend gets the original offsets.
    pub fn lose_answers(&self, op: Op, times: usize) {
        self.state.lock().lost_answers.insert(op, times);
    }

    /// While `on`, makes each arriving read wait for [`Self::let_go`], so a test can decide the
    /// order in which reads of one Stream finish.
    pub fn gate_reads(&self, on: bool) {
        self.state.lock().gating = on;
    }

    /// Lets the reads at indexes `reads` of [`Self::requests`] pass the gate.
    pub fn let_go(&self, reads: std::ops::Range<usize>) {
        self.state.lock().gated.retain(|at| !reads.contains(at));
        self.released.send_modify(|count| *count += 1);
    }

    /// Makes each read block its thread until [`Self::unblock`], as a Store with a blocking client
    /// does.
    pub fn block_reads(&self) {
        self.state.lock().blocking = true;
    }

    pub fn unblock(&self) {
        self.state.lock().blocking = false;
        self.unblocked.notify_all();
    }

    /// The number of reads that block their thread now, after [`Self::block_reads`].
    pub fn blocked_reads(&self) -> usize {
        self.state.lock().blocked
    }

    /// Returns the number of reads that have passed the gate.
    pub fn reads_let_go(&self) -> usize {
        self.state.lock().let_go
    }

    /// All calls received, oldest first.
    pub fn requests(&self) -> Vec<Request> {
        self.state.lock().requests.clone()
    }

    /// Waits until `done` holds for the Store, rechecking after every request and write, and after
    /// a call leaves the holds, also when Core drops it there. A call that Core drops later, as in
    /// a read's wait for a Record, sends no change. Panics after 30 seconds so a stuck test fails
    /// instead of hanging.
    pub async fn wait_until(&self, mut done: impl FnMut(&Self) -> bool) {
        let mut changes = self.changes.subscribe();
        let wait = async {
            while !done(self) {
                // The sender lives as long as the Store, so this can't fail.
                let _ = changes.changed().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .expect("The wait timed out");
    }

    /// The number of calls that arrived and haven't passed the holds. A call that Core cancelled
    /// doesn't count.
    pub fn pending_calls(&self) -> usize {
        self.released.receiver_count()
    }

    /// Records of Stream `id`, in order.
    pub fn records(&self, id: &str) -> Vec<StreamRecord> {
        let state = self.state.lock();
        state
            .streams
            .get(id)
            .map(|s| s.records.clone())
            .unwrap_or_default()
    }

    /// Removes the Stream `id`, as Retention would, so a replay finds its Records gone.
    pub fn forget(&self, id: &str) {
        self.state.lock().streams.remove(id);
    }

    /// The most calls that were in the Store at once, as [`Self::pending_calls`] counts them.
    pub fn most_pending_calls(&self) -> usize {
        self.state.lock().most_pending
    }

    /// Returns the appends the Store has received, each with its request id.
    pub fn appends(&self) -> Vec<(AppendRecordsRequest, String)> {
        self.requests()
            .into_iter()
            .filter_map(|request| match request {
                Request::Append(append, request_id) => Some((append, request_id)),
                Request::Read(_) => None,
            })
            .collect()
    }

    /// Returns the reads the Store has received.
    pub fn reads(&self) -> Vec<ReadRecordsRequest> {
        self.requests()
            .into_iter()
            .filter_map(|request| match request {
                Request::Read(read) => Some(read),
                Request::Append(..) => None,
            })
            .collect()
    }

    /// Records the call, then applies any fault set by `panic_once`, `hold`, `hold_stream` or
    /// `fail`.
    async fn arrive(&self, op: Op, request: Request) -> Result<(), AnyError> {
        let id = match &request {
            Request::Append(append, _) => append.stream_id.clone(),
            Request::Read(read) => read.stream_id.clone(),
        };
        // Declared before `released`, so it signals once the call no longer counts as pending.
        let _leaving = Leaving(&self.changes);
        let mut released = self.released.subscribe();
        let (held, gated) = {
            let mut state = self.state.lock();
            state.most_pending = state.most_pending.max(self.released.receiver_count());
            state.requests.push(request);
            self.changes.send_modify(|count| *count += 1);
            assert!(!state.panic_once.remove(&op), "test Store panic");
            let at = state.requests.len() - 1;
            let gated = (state.gating && op == Op::Read).then_some(at);
            state.gated.extend(gated);
            (state.held.contains(&op), gated)
        };
        if held {
            loop {
                {
                    let mut state = self.state.lock();
                    if !state.held.contains(&op) {
                        break;
                    }
                    let passes = state.passes.entry(op).or_default();
                    if *passes > 0 {
                        *passes -= 1;
                        break;
                    }
                }
                let _ = released.changed().await;
            }
        }
        if let Some(at) = gated {
            while self.state.lock().gated.contains(&at) {
                let _ = released.changed().await;
            }
            self.state.lock().let_go += 1;
            self.changes.send_modify(|count| *count += 1);
        }
        while self.state.lock().held_streams.contains(&id) {
            let _ = released.changed().await;
        }
        let mut state = self.state.lock();
        match state.failures.get_mut(&op) {
            Some((error, times)) if *times > 0 => {
                *times -= 1;
                Err(error.clone())
            }
            _ => Ok(()),
        }
    }

    fn answer<T, R>(&self, op: Op, answer: Result<T, StreamError<R>>) -> Result<T, StreamError<R>>
    where
        R: From<AnyReason>,
    {
        let mut state = self.state.lock();
        let lost = state.lost_answers.entry(op).or_default();
        if answer.is_ok() && *lost > 0 {
            *lost -= 1;
            return Err(StreamError::store_unavailable("The test lost the answer"));
        }
        answer
    }
}

/// Bumps the change count when a call leaves the holds, also when Core drops the call there.
struct Leaving<'a>(&'a watch::Sender<u64>);

impl Drop for Leaving<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count += 1);
    }
}

const NOT_CREATED: &str = "Nobody created the Stream";
const FENCED: &str = "A later attempt of the Producer wrote";

impl State {
    fn append(
        &mut self,
        request: &AppendRecordsRequest,
        request_id: &str,
    ) -> Result<AppendRecordsResponse, AppendError> {
        let stream = self.streams.get_mut(&request.stream_id);
        let stream =
            stream.ok_or_else(|| AppendError::operation(AppendReason::NotFound, NOT_CREATED))?;
        let producer = request
            .producer
            .as_ref()
            .expect("The runtime checks the Producer");
        let id = producer_key(producer).expect("The runtime checks the kind");
        let key = attempt_key(producer.kind.as_ref());
        if let Some(batches) = stream.producers.get(&id) {
            let resent = batches.iter().find(|batch| {
                key == batch.key && !request_id.is_empty() && request_id == batch.request_id
            });
            if let Some(batch) = resent {
                let (first_offset, last_offset) = batch.offsets.clone();
                return Ok(AppendRecordsResponse {
                    first_offset,
                    last_offset,
                });
            }
            if batches.back().is_some_and(|last| key < last.key) {
                return Err(AppendError::operation(AppendReason::Fenced, FENCED));
            }
        }
        let first = stream.records.len();
        for record in &request.records {
            let offset = stream.offset(stream.records.len());
            stream.records.push(StreamRecord {
                producer: Some(producer.clone()),
                body: record.body.clone(),
                offset,
            });
        }
        let offsets = (
            stream.offset(first),
            stream.offset(stream.records.len() - 1),
        );
        let written = Written {
            key,
            request_id: request_id.to_string(),
            offsets: offsets.clone(),
        };
        let batches = stream.producers.entry(id).or_default();
        batches.push_back(written);
        if batches.len() > WINDOW {
            batches.pop_front();
        }
        Ok(AppendRecordsResponse {
            first_offset: offsets.0,
            last_offset: offsets.1,
        })
    }
}

impl StreamStore for MemoryStore {
    fn create_stream<'a>(
        &'a self,
        request: &'a CreateStreamRequest,
        _: &'a str,
    ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>> {
        Box::pin(async move {
            let mut state = self.state.lock();
            let base = (state.streams.len() as u64 + 1) << 20;
            let created = !state.streams.contains_key(&request.stream_id);
            state
                .streams
                .entry(request.stream_id.clone())
                .or_insert_with(|| Stream {
                    base,
                    records: vec![],
                    producers: HashMap::new(),
                });
            Ok(CreateStreamResponse { created })
        })
    }

    fn append_records<'a>(
        &'a self,
        request: &'a AppendRecordsRequest,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>> {
        Box::pin(async move {
            let arrived = Request::Append(request.clone(), request_id.to_string());
            self.arrive(Op::Append, arrived).await?;
            let appended = self.state.lock().append(request, request_id);
            self.changes.send_modify(|count| *count += 1);
            self.answer(Op::Append, appended)
        })
    }

    fn read_records<'a>(
        &'a self,
        request: &'a ReadRecordsRequest,
    ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
        Box::pin(async move {
            self.arrive(Op::Read, Request::Read(request.clone()))
                .await?;
            {
                let mut state = self.state.lock();
                if state.blocking {
                    // The wait releases the lock, so `blocked_reads` sees the count only once this
                    // read waits.
                    state.blocked += 1;
                    self.changes.send_modify(|count| *count += 1);
                    while state.blocking {
                        self.unblocked.wait(&mut state);
                    }
                    state.blocked -= 1;
                }
            }
            let wait = request
                .wait
                .map_or(Duration::ZERO, |wait| wait.try_into().unwrap());
            let until = tokio::time::Instant::now() + wait;
            let mut changes = self.changes.subscribe();
            loop {
                let page = {
                    let state = self.state.lock();
                    let stream = state.streams.get(&request.stream_id);
                    let reason = ReadReason::NotFound;
                    let stream = stream.ok_or_else(|| ReadError::operation(reason, NOT_CREATED))?;
                    let records: Vec<StreamRecord> = stream
                        .records
                        .iter()
                        .filter(|record| record.offset > request.after_offset)
                        .take(request.max_records.max(1) as usize)
                        .cloned()
                        .collect();
                    ReadRecordsResponse { records }
                };
                if !page.records.is_empty() {
                    return Ok(page);
                }
                let changed = tokio::time::timeout_at(until, changes.changed()).await;
                if changed.is_err() {
                    return Ok(page);
                }
            }
        })
    }

    fn describe_stream<'a>(
        &'a self,
        _: &'a DescribeStreamRequest,
    ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>> {
        unimplemented!("No test describes a Stream of this Store")
    }
}
