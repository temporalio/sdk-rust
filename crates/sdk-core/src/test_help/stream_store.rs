//! An in-memory Stream Store for Core tests. Tests can make calls hang, fail or lose their
//! responses to exercise Core against a slow or broken Store.

use futures_util::{StreamExt, future::BoxFuture};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet},
    mem,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use temporalio_streams::{
    AnyError, AnyReason, AppendConsumer, AppendError, AppendItem, AppendQueue, AppendReason,
    CreateError, DescribeError, FlushAnswer, Flushed, ReadError, StreamError, StreamStore,
    attempt::{ATTEMPT_KEY_LEN, attempt_key, producer_key},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, ReadRecordsRequest, ReadRecordsResponse,
        StreamRecord,
    },
};
use tokio::sync::watch;

/// The batches that the latest attempt of a Producer wrote to a Stream. A resend with the same
/// attempt key and request id receives the response of its batch instead of writing it again.
struct Latest {
    key: [u8; ATTEMPT_KEY_LEN],
    /// Maps each request id to the last offset of its batch, empty when the Store omitted it.
    batches: HashMap<String, Vec<u8>>,
}

struct Stream {
    /// The Record at index `i` has offset `base + 16 * (i + 1)`. Each Stream has its own base, so
    /// a test catches an offset from the wrong Stream.
    base: u64,
    records: Vec<StreamRecord>,
    /// The latest attempt of each Producer, keyed by Producer key.
    producers: HashMap<Vec<u8>, Latest>,
}

impl Stream {
    fn offset(&self, index: usize) -> Vec<u8> {
        (self.base + (index as u64 + 1) * 16).to_be_bytes().to_vec()
    }
}

#[derive(Default)]
struct State {
    streams: HashMap<String, Stream>,
    /// Each append received, with its request id.
    requests: Vec<(AppendRecordsRequest, String)>,
    /// The number of the first append call that waits for a release, counting from 1.
    held_from: Option<usize>,
    held_streams: HashSet<String>,
    failures: Option<(AnyError, usize)>,
    lost_answers: usize,
    /// The first write whose response omits the offset, counting from 1.
    omit_offset_from: Option<usize>,
    /// Writes performed, to drive `omit_offset_from`.
    writes: usize,
}

/// In-memory Store that detects resends and fences. On each Stream, it remembers every batch of the
/// latest attempt of each Producer, so a resend of one receives the response of that batch, until a
/// later attempt of the Producer writes. Any write from an earlier attempt after that is FENCED.
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<State>,
    released: watch::Sender<u64>,
    /// Bumped on every request and write, so [`Self::wait_until`] knows when to recheck.
    changes: watch::Sender<u64>,
}

impl MemoryStore {
    /// Blocks append calls until [`Self::release`].
    pub fn hold(&self) {
        self.hold_from(1);
    }

    /// Blocks append calls from the `call`-th one on, counting from 1, until [`Self::release`].
    pub fn hold_from(&self, call: usize) {
        self.state.lock().held_from = Some(call);
    }

    /// Releases all held calls and stops holding new ones.
    pub fn release(&self) {
        self.state.lock().held_from = None;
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

    /// Fails the next `times` append calls with `error`, without performing them.
    pub fn fail(&self, error: AnyError, times: usize) {
        self.state.lock().failures = Some((error, times));
    }

    /// Performs the next `times` append calls but returns `StoreUnavailable`, as if the response
    /// were lost. Core then resends, so tests can check that the resend receives the original
    /// offsets.
    pub fn lose_answers(&self, times: usize) {
        self.state.lock().lost_answers = times;
    }

    /// Answers the `call`-th write and later with no offset, counting writes from 1. The Store
    /// contract allows an append response with no offset.
    pub fn omit_offset_from(&self, call: usize) {
        self.state.lock().omit_offset_from = Some(call);
    }

    /// Each append received with its request id, oldest first.
    pub fn requests(&self) -> Vec<(AppendRecordsRequest, String)> {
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

    /// Writes `appends` in one call. Each append keeps its own request id and has its own result.
    /// [`Self::requests`] shows the call as one request with every Record and the joined ids.
    async fn append_batch(
        &self,
        appends: &[(AppendRecordsRequest, String)],
    ) -> Vec<Result<AppendRecordsResponse, AppendError>> {
        let Some(((first, _), rest)) = appends.split_first() else {
            return vec![];
        };
        let mut call = first.clone();
        let records = rest.iter().flat_map(|(request, _)| request.records.clone());
        call.records.extend(records);
        let ids: Vec<&str> = appends.iter().map(|(_, id)| id.as_str()).collect();
        if let Err(error) = self.arrive(&call, &ids.join(",")).await {
            return appends.iter().map(|_| Err(error.clone().into())).collect();
        }
        let mut state = self.state.lock();
        let results = appends
            .iter()
            .map(|(request, id)| state.append(request, id));
        let results = results.collect();
        self.changes.send_modify(|count| *count += 1);
        results
    }

    /// Records the append, then applies any fault set by `hold`, `hold_from`, `hold_stream` or
    /// `fail`.
    async fn arrive(
        &self,
        request: &AppendRecordsRequest,
        request_id: &str,
    ) -> Result<(), AnyError> {
        // Declared before the receiver, so it drops after it, and the recheck no longer counts
        // this call.
        let _leave = Leave(&self.changes);
        let mut released = self.released.subscribe();
        let held = {
            let mut state = self.state.lock();
            state
                .requests
                .push((request.clone(), request_id.to_string()));
            self.changes.send_modify(|count| *count += 1);
            let call = state.requests.len();
            state.held_from.is_some_and(|first| call >= first)
        };
        if held {
            let _ = released.changed().await;
        }
        while self.state.lock().held_streams.contains(&request.stream_id) {
            let _ = released.changed().await;
        }
        let mut state = self.state.lock();
        match &mut state.failures {
            Some((error, times)) if *times > 0 => {
                *times -= 1;
                Err(error.clone())
            }
            _ => Ok(()),
        }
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
        if let Some(latest) = stream.producers.get(&id) {
            let resent = latest.batches.get(request_id);
            if let Some(last_offset) = resent.filter(|_| key == latest.key) {
                return Ok(AppendRecordsResponse {
                    last_offset: last_offset.clone(),
                });
            }
            if key < latest.key {
                return Err(AppendError::operation(AppendReason::Fenced, FENCED));
            }
        }
        for record in &request.records {
            let offset = stream.offset(stream.records.len());
            stream.records.push(StreamRecord {
                producer: Some(producer.clone()),
                body: record.body.clone(),
                offset,
            });
        }
        let mut last_offset = stream.offset(stream.records.len() - 1);
        self.writes += 1;
        if self
            .omit_offset_from
            .is_some_and(|first| self.writes >= first)
        {
            last_offset = Vec::new();
        }
        let latest = stream.producers.entry(id).or_insert_with(|| Latest {
            key,
            batches: HashMap::new(),
        });
        if latest.key < key {
            *latest = Latest {
                key,
                batches: HashMap::new(),
            };
        }
        if !request_id.is_empty() {
            latest
                .batches
                .insert(request_id.to_string(), last_offset.clone());
        }
        Ok(AppendRecordsResponse { last_offset })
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
            self.arrive(request, request_id).await?;
            let mut state = self.state.lock();
            let appended = state.append(request, request_id);
            self.changes.send_modify(|count| *count += 1);
            if appended.is_ok() && state.lost_answers > 0 {
                state.lost_answers -= 1;
                return Err(StreamError::store_unavailable("The test lost the answer"));
            }
            appended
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
/// writes the appends of one Producer that are ready together in one request to a [`MemoryStore`],
/// which keeps the Records and can hold or fail the requests. It doesn't retry an outage, and
/// refuses the rest of the queue after one, as the consumer contract allows.
pub struct BatchingStore {
    pub inner: Arc<MemoryStore>,
    /// The most items that the Store reads from a queue at once.
    chunk: usize,
    answered: AtomicUsize,
    /// Whether the Store waits before it reads its queues.
    reads_held: watch::Sender<bool>,
    /// Whether the Store drops the next flush with no answer and reads on, which breaks the
    /// contract of a consumer.
    drops_a_flush: AtomicBool,
}

impl BatchingStore {
    pub fn new(inner: Arc<MemoryStore>) -> Self {
        Self::reading(inner, 64)
    }

    /// A Store that reads at most `chunk` items of a queue at once. With 1, it writes each append
    /// in a call of its own and answers each flush on its own.
    pub fn reading(inner: Arc<MemoryStore>, chunk: usize) -> Self {
        Self {
            inner,
            chunk,
            answered: AtomicUsize::new(0),
            reads_held: watch::Sender::new(false),
            drops_a_flush: AtomicBool::new(false),
        }
    }

    /// Makes the Store drop the next flush with no answer.
    pub fn drop_a_flush(&self) {
        self.drops_a_flush.store(true, Ordering::Release);
    }

    /// Makes the Store wait before it reads its queues, until [`Self::release_reads`].
    pub fn hold_reads(&self) {
        self.reads_held.send_replace(true);
    }

    pub fn release_reads(&self) {
        self.reads_held.send_replace(false);
    }

    /// Waits until the Store has answered `count` flushes.
    pub async fn wait_for_answers(&self, count: usize) {
        let answered = |_: &MemoryStore| self.answered.load(Ordering::Acquire) >= count;
        self.inner.wait_until(answered).await;
    }

    async fn consume(&self, queue: AppendQueue) {
        // The offset and the refusal of the appends since the last answer, and the outage refusal
        // that ends the writes of the queue.
        let (mut last_offset, mut refusal, mut outage) = (None, None, None);
        let mut chunks = queue.ready_chunks(self.chunk);
        let mut reads_held = self.reads_held.subscribe();
        loop {
            // The Store owns the sender, so the wait can't fail.
            let _ = reads_held.wait_for(|held| !held).await;
            let Some(items) = chunks.next().await else {
                break;
            };
            let mut batch: Vec<(AppendRecordsRequest, String)> = vec![];
            // Each flush of the chunk, with the number of appends of `batch` before it.
            let mut flushes: Vec<(usize, FlushAnswer)> = vec![];
            for item in items {
                match item {
                    AppendItem::Append {
                        request,
                        request_id,
                    } => {
                        let first = batch.first();
                        if first.is_some_and(|(first, _)| first.producer != request.producer) {
                            let (batch, flushes) = (mem::take(&mut batch), mem::take(&mut flushes));
                            self.write(batch, flushes, &mut last_offset, &mut refusal, &mut outage)
                                .await;
                        }
                        batch.push((request, request_id));
                    }
                    AppendItem::Flush(answer) => flushes.push((batch.len(), answer)),
                }
            }
            self.write(batch, flushes, &mut last_offset, &mut refusal, &mut outage)
                .await;
        }
    }

    /// Writes `batch` in one call, then answers `flushes` in order. Each answer has the last
    /// offset and the first refusal of the appends between its flush and the previous one.
    async fn write(
        &self,
        batch: Vec<(AppendRecordsRequest, String)>,
        flushes: Vec<(usize, FlushAnswer)>,
        last_offset: &mut Option<Vec<u8>>,
        refusal: &mut Option<AppendError>,
        outage: &mut Option<AppendError>,
    ) {
        let results = match outage {
            Some(refused) => batch.iter().map(|_| Err(refused.clone())).collect(),
            None => self.inner.append_batch(&batch).await,
        };
        let unavailable = AppendReason::Other(AnyReason::StoreUnavailable);
        let mut failures = results.iter().filter_map(|result| result.as_ref().err());
        if let Some(refused) = failures.find(|refused| refused.reason == unavailable) {
            *outage = Some(refused.clone());
        }
        let mut results = results.into_iter();
        let note = |result, last_offset: &mut Option<Vec<u8>>, refusal: &mut Option<_>| match result
        {
            Ok(AppendRecordsResponse {
                last_offset: at, ..
            }) => *last_offset = Some(at),
            Err(refused) => _ = refusal.get_or_insert(refused),
        };
        let (mut answered, mut noted) = (0, 0);
        for (appends_before, answer) in flushes {
            for result in results.by_ref().take(appends_before - noted) {
                note(result, last_offset, refusal);
            }
            noted = appends_before;
            if self.drops_a_flush.swap(false, Ordering::AcqRel) {
                continue;
            }
            answer.answer(Flushed::new(last_offset.take(), refusal.take()));
            answered += 1;
        }
        // A chunk can end between an append and its flush, which then reports it.
        for result in results {
            note(result, last_offset, refusal);
        }
        if answered == 0 {
            return;
        }
        // Core polls the forwarder of the answers before this consumer, in one tokio task. So
        // after the yield the answers are on their way to the run before a test sees the count.
        tokio::task::yield_now().await;
        self.answered.fetch_add(answered, Ordering::Release);
        self.inner.changes.send_modify(|changes| *changes += 1);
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
