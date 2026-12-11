//! An in-memory Stream Store for Core tests. Tests can make calls hang, fail, panic or lose their
//! responses to exercise Core against a slow or broken Store.

use futures_util::{StreamExt, future::BoxFuture};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::Duration,
};
use temporalio_streams::{
    AnyError, AnyReason, AppendConsumer, AppendError, AppendItem, AppendQueue, AppendReason,
    CreateError, DescribeError, Flushed, ReadError, StreamError, StreamStore,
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
}

/// A call received by the Store, so tests can check what Core sent.
#[derive(Clone, Debug, PartialEq)]
pub enum Request {
    /// An append and its request id.
    Append(AppendRecordsRequest, String),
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
    panic_once: HashSet<Op>,
    held_streams: HashSet<String>,
    failures: HashMap<Op, (AnyError, usize)>,
    lost_answers: HashMap<Op, usize>,
}

/// How many recent batches per Producer and Stream are kept for resend detection. A resend of an
/// older batch is written again.
const WINDOW: usize = 4;

/// In-memory Store that detects resends and fences. On each Stream, a resend of one of a
/// Producer's last `WINDOW` batches gets that batch's offsets back, even from an earlier attempt.
/// Any other write from an earlier attempt, after a later attempt has written, is FENCED.
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<State>,
    released: watch::Sender<u64>,
    /// Bumped on every request and write, so [`Self::wait_until`] knows when to recheck.
    changes: watch::Sender<u64>,
}

impl MemoryStore {
    /// Blocks calls of `op` until [`Self::release`].
    pub fn hold(&self, op: Op) {
        self.state.lock().held.insert(op);
    }

    /// Releases all held calls and stops holding new ones.
    pub fn release(&self) {
        self.state.lock().held.clear();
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

    /// All calls received, oldest first.
    pub fn requests(&self) -> Vec<Request> {
        self.state.lock().requests.clone()
    }

    /// Waits until `done` holds for the Store, rechecking after every request, write and end of a
    /// call. Panics after 30 seconds so a stuck test fails instead of hanging.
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

    /// Records the call, then applies any fault set by `panic_once`, `hold`, `hold_stream` or
    /// `fail`.
    async fn arrive(&self, op: Op, request: Request) -> Result<(), AnyError> {
        let Request::Append(append, _) = &request;
        let id = append.stream_id.clone();
        // Declared before the receiver, so it drops after it, and the recheck no longer counts
        // this call.
        let _leave = Leave(&self.changes);
        let mut released = self.released.subscribe();
        let held = {
            let mut state = self.state.lock();
            state.requests.push(request);
            self.changes.send_modify(|count| *count += 1);
            assert!(!state.panic_once.remove(&op), "test Store panic");
            state.held.contains(&op)
        };
        if held {
            let _ = released.changed().await;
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

/// Bumps the change count when a call leaves [`MemoryStore::arrive`], also when Core cancels it, so
/// a wait on [`MemoryStore::pending_calls`] rechecks.
struct Leave<'a>(&'a watch::Sender<u64>);

impl Drop for Leave<'_> {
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

/// A Store that takes its append queues, for tests of a Store that consumes its own queues. It
/// writes the appends that are ready together in one request to a [`MemoryStore`], which keeps
/// the Records and can hold or fail the requests. It doesn't retry an outage.
pub struct BatchingStore {
    pub inner: Arc<MemoryStore>,
}

impl BatchingStore {
    async fn consume(&self, queue: AppendQueue) {
        let (mut last_offset, mut refusal) = (None, None);
        let mut batches = queue.ready_chunks(64);
        while let Some(items) = batches.next().await {
            let mut batch: Option<(AppendRecordsRequest, Vec<String>)> = None;
            for item in items {
                match item {
                    AppendItem::Append {
                        request,
                        request_id,
                    } => match &mut batch {
                        Some((written, ids)) if written.producer == request.producer => {
                            written.records.extend(request.records);
                            ids.push(request_id);
                        }
                        _ => {
                            self.write(batch.take(), &mut last_offset, &mut refusal)
                                .await;
                            batch = Some((request, vec![request_id]));
                        }
                    },
                    AppendItem::Flush(answer) => {
                        self.write(batch.take(), &mut last_offset, &mut refusal)
                            .await;
                        answer.answer(Flushed::new(last_offset.take(), refusal.take()));
                    }
                }
            }
            self.write(batch.take(), &mut last_offset, &mut refusal)
                .await;
        }
    }

    async fn write(
        &self,
        batch: Option<(AppendRecordsRequest, Vec<String>)>,
        last_offset: &mut Option<Vec<u8>>,
        refusal: &mut Option<AppendError>,
    ) {
        let Some((request, ids)) = batch else {
            return;
        };
        match self.inner.append_records(&request, &ids.join(",")).await {
            Ok(appended) => *last_offset = Some(appended.last_offset),
            Err(refused) => _ = refusal.get_or_insert(refused),
        }
    }
}

impl StreamStore for BatchingStore {
    fn create_stream<'a>(
        &'a self,
        request: &'a CreateStreamRequest,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>> {
        self.inner.create_stream(request, request_id)
    }

    fn append_records<'a>(
        &'a self,
        request: &'a AppendRecordsRequest,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>> {
        self.inner.append_records(request, request_id)
    }

    fn consume_appends<'a>(&'a self, queue: AppendQueue) -> AppendConsumer<'a> {
        AppendConsumer::Taken(Box::pin(self.consume(queue)))
    }

    fn read_records<'a>(
        &'a self,
        request: &'a ReadRecordsRequest,
    ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
        self.inner.read_records(request)
    }

    fn describe_stream<'a>(
        &'a self,
        request: &'a DescribeStreamRequest,
    ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>> {
        self.inner.describe_stream(request)
    }
}
