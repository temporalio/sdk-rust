//! An in-memory Stream Store for Core tests. Tests can make calls hang, fail or panic to exercise
//! Core against a slow or broken Store.

use futures_util::future::{BoxFuture, poll_fn};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    mem,
    panic::Location,
    sync::{Arc, mpsc},
    task::Poll,
    time::Duration,
};
use temporalio_common::protos::{
    coresdk::workflow_commands::{AppendToStream, FlushStream, workflow_command::Variant},
    temporal::api::common::v1::Payload,
};
use temporalio_streams::{
    AnyError, AppendError, AppendReason, CreateError, DescribeError, ReadError, StreamError,
    StreamStore,
    attempt::{ATTEMPT_KEY_LEN, attempt_key, producer_key},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, ReadRecordsRequest, ReadRecordsResponse,
        StreamRecord, sdk::StreamRef,
    },
};
use tokio::sync::{oneshot, watch};

fn stream_ref(store: &str, id: &str) -> Option<StreamRef> {
    Some(StreamRef {
        id: id.to_string(),
        store: store.to_string(),
    })
}

/// Returns the command for append `seq` to Stream `id` in Store `store`, with a single Record whose
/// body is the seq. [`MemoryStore::bodies`] reads it back.
pub fn append_cmd(store: &str, seq: u32, id: &str) -> Variant {
    AppendToStream {
        seq,
        stream: stream_ref(store, id),
        bodies: vec![Payload::from(seq.to_be_bytes().to_vec())],
    }
    .into()
}

/// Returns the seq in the body of a Record of [`append_cmd`].
fn seq_of(body: &Option<Payload>) -> u32 {
    let body = body.clone().expect("The Record has a body");
    u32::from_be_bytes(body.data.try_into().unwrap())
}

/// Returns the command for flush `seq` of Stream `id` in Store `store`.
pub fn flush_cmd(store: &str, seq: u32, id: &str) -> Variant {
    FlushStream {
        seq,
        stream: stream_ref(store, id),
    }
    .into()
}

/// The positions of the Records that the latest attempt of a Producer wrote to a Stream. See the
/// `sequence` rule of [`StreamStore::append_records`].
struct Latest {
    key: [u8; ATTEMPT_KEY_LEN],
    /// The first and the last position that the attempt wrote. A Producer that isn't a Workflow has
    /// no positions, and the Store doesn't read these fields for it.
    first: i64,
    last: i64,
    /// The offset of the Record at the last position, empty when the Store omitted it.
    last_offset: Vec<u8>,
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
    /// The ticket of each call that hasn't returned, by Stream, in the order of the calls.
    lines: HashMap<String, VecDeque<u64>>,
    next_ticket: u64,
    /// The request of each call with its request id, in the order of the calls.
    requests: Vec<(AppendRecordsRequest, String)>,
    held_streams: HashSet<String>,
    /// The tickets of the held calls that can still return.
    released: HashSet<u64>,
    /// Refuses the next call.
    refusal: Option<AnyError>,
    /// Refuses each call on a Stream.
    refused_streams: HashMap<String, AnyError>,
    /// The most Records that the Store takes in one call.
    max_records: Option<usize>,
    /// Whether the next call that the Store doesn't refuse loses its response.
    loses_response: bool,
    /// The first write whose response omits the offset, counting from 1.
    omit_offset_from: Option<usize>,
    /// The number of calls that wrote a Record, for `omit_offset_from`.
    writes: usize,
    /// Calls that returned.
    answered: usize,
    /// Calls that Core dropped before they returned.
    dropped: usize,
    /// Whether the next call panics.
    panics: bool,
    /// Whether the next call panics with [`PanicsOnDrop`].
    panics_past_the_call: bool,
    /// The channels of [`MemoryStore::block_next`].
    blocks: Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>,
}

/// In-memory Store that recognizes repeated Records and fences older attempts.
///
/// - On each Stream, it keeps the first and the last position that the latest attempt of each
///   Producer wrote. It writes only the Records of a call after the last position, and it refuses a
///   call that is out of sequence. It never sends a request again itself, so it remembers no
///   request id. It also remembers nothing about a refused call.
/// - Once a later attempt of the Producer writes, the Store refuses any write from an earlier
///   attempt as `FENCED`.
/// - It performs the calls of each Stream one at a time, in the order of the calls.
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<State>,
    /// Bumped on every call, release and return, so a waiting call and [`Self::wait_until`] know
    /// when to recheck.
    changes: watch::Sender<u64>,
}

impl MemoryStore {
    /// Returns a Store that holds the empty Streams `ids`.
    pub async fn with_streams(ids: &[&str]) -> Arc<Self> {
        let store = Arc::new(Self::default());
        for id in ids {
            store.create(id).await;
        }
        store
    }

    /// Creates the empty Stream `id`.
    pub async fn create(&self, id: &str) {
        let create = CreateStreamRequest {
            stream_id: id.to_string(),
            ..Default::default()
        };
        self.create_stream(&create, id).await.unwrap();
    }

    /// Blocks calls on Stream `id` until [`Self::release_stream`].
    pub fn hold_stream(&self, id: &str) {
        self.state.lock().held_streams.insert(id.to_string());
    }

    /// Releases held calls on Stream `id`.
    pub fn release_stream(&self, id: &str) {
        self.state.lock().held_streams.remove(id);
        self.changed();
    }

    /// Lets the oldest held call on Stream `id` return, and holds the others.
    pub fn release_one(&self, id: &str) {
        let mut state = self.state.lock();
        let oldest = *state.lines[id].front().expect("The Store holds a call");
        state.released.insert(oldest);
        drop(state);
        self.changed();
    }

    /// Refuses the next call that the Store performs, with `error`.
    pub fn refuse_next(&self, error: AnyError) {
        self.state.lock().refusal = Some(error);
    }

    /// Refuses each call on Stream `id` with `error`, until [`Self::accept_stream`].
    pub fn refuse_stream(&self, id: &str, error: AnyError) {
        let mut state = self.state.lock();
        state.refused_streams.insert(id.to_string(), error);
    }

    /// Ends [`Self::refuse_stream`] for Stream `id`.
    pub fn accept_stream(&self, id: &str) {
        self.state.lock().refused_streams.remove(id);
    }

    /// Refuses each call with more than `count` Records as `TOO_LARGE`.
    pub fn refuse_over(&self, count: usize) {
        self.state.lock().max_records = Some(count);
    }

    /// Performs the next call that it doesn't refuse, and then fails it with `StoreUnavailable`, as
    /// if the response was lost.
    pub fn lose_next_response(&self) {
        self.state.lock().loses_response = true;
    }

    /// Omits the offset from the response of write number `call` and of each write after it. The
    /// first write is number 1. The Store contract allows a response with no offset.
    pub fn omit_offset_from(&self, call: usize) {
        self.state.lock().omit_offset_from = Some(call);
    }

    /// Makes the next call panic, as a broken Store would.
    pub fn panic_once(&self) {
        self.state.lock().panics = true;
    }

    /// Makes the next call panic with a payload that panics again when Core drops it. The second
    /// panic is outside the Store call, so it ends the run's tokio task like a bug in Core would.
    pub fn panic_past_the_call(&self) {
        self.state.lock().panics_past_the_call = true;
    }

    /// Makes the next call block the thread that polls it, so Core can't drop the call.
    ///
    /// Returns a receiver that tells when Core made the call, and a sender that makes the call
    /// append and return. The other methods of the Store don't count this call.
    pub fn block_next(&self) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (entered, in_store) = oneshot::channel();
        let (unblock, unblocked) = mpsc::channel();
        self.state.lock().blocks = Some((entered, unblocked));
        (in_store, unblock)
    }

    /// Returns the request and the request id of each call, oldest first. It includes the calls
    /// that still wait.
    pub fn requests(&self) -> Vec<(AppendRecordsRequest, String)> {
        self.state.lock().requests.clone()
    }

    /// Returns the `seq` in the body of each Record of each call on Stream `id`, in the order of
    /// the calls. See [`append_cmd`].
    pub fn called(&self, id: &str) -> Vec<Vec<u32>> {
        let requests = self.requests().into_iter();
        let on_stream = requests.filter(|(request, _)| request.stream_id == id);
        on_stream
            .map(|(request, _)| {
                let records = request.records.iter();
                records.map(|record| seq_of(&record.body)).collect()
            })
            .collect()
    }

    /// Waits until `done` holds for the Store, rechecking after every call, release and return.
    /// Panics with the line of the caller after 30 seconds, so a stuck test fails instead of
    /// hanging.
    #[track_caller]
    pub fn wait_until(&self, mut done: impl FnMut(&Self) -> bool) -> impl Future<Output = ()> {
        let caller = Location::caller();
        let mut changes = self.changes.subscribe();
        async move {
            let wait = async {
                while !done(self) {
                    // The sender lives as long as the Store, so this can't fail.
                    let _ = changes.changed().await;
                }
            };
            let Ok(()) = tokio::time::timeout(Duration::from_secs(30), wait).await else {
                panic!("The wait at {caller} timed out");
            };
        }
    }

    /// Waits until `count` calls have returned. Core takes each result in the same tokio task as
    /// the call, so on a test's single-threaded runtime the results are on their way to the run
    /// when this returns.
    #[track_caller]
    pub fn wait_for_answers(&self, count: usize) -> impl Future<Output = ()> {
        self.wait_until(move |store| store.state.lock().answered >= count)
    }

    /// The number of calls that haven't returned. A call that Core dropped doesn't count.
    pub fn pending_calls(&self) -> usize {
        self.state.lock().lines.values().map(VecDeque::len).sum()
    }

    /// The number of calls that Core dropped before they returned.
    pub fn dropped_calls(&self) -> usize {
        self.state.lock().dropped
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

    /// Returns the `seq` in the body of each Record of Stream `id`. See [`append_cmd`].
    pub fn bodies(&self, id: &str) -> Vec<u32> {
        let records = self.records(id);
        records.iter().map(|record| seq_of(&record.body)).collect()
    }

    /// Returns the offset of the Record at `index` in Stream `id`.
    pub fn offset(&self, id: &str, index: usize) -> Vec<u8> {
        self.records(id)[index].offset.clone()
    }

    fn changed(&self) {
        self.changes.send_modify(|count| *count += 1);
    }
}

/// A panic payload that panics again when it's dropped.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        panic!("The payload of the Store's panic broke");
    }
}

/// Takes a call out of the line of its Stream when the caller drops it.
struct Leave<'a> {
    store: &'a MemoryStore,
    stream_id: String,
    ticket: u64,
}

impl Drop for Leave<'_> {
    fn drop(&mut self) {
        let mut state = self.store.state.lock();
        if let Some(line) = state.lines.get_mut(&self.stream_id) {
            let calls = line.len();
            line.retain(|ticket| *ticket != self.ticket);
            state.dropped += calls - line.len();
        }
        drop(state);
        self.store.changed();
    }
}

const NOT_CREATED: &str = "Nobody created the Stream";
const FENCED: &str = "A later attempt of the Producer wrote";
const TOO_LARGE: &str = "The append has too many Records";
const OUT_OF_SEQUENCE: &str = "The append leaves a gap or starts too early";

impl State {
    fn append(
        &mut self,
        request: &AppendRecordsRequest,
    ) -> Result<AppendRecordsResponse, AppendError> {
        if self
            .max_records
            .is_some_and(|max| request.records.len() > max)
        {
            return Err(AppendError::operation(AppendReason::TooLarge, TOO_LARGE));
        }
        let stream = self.streams.get_mut(&request.stream_id);
        let stream =
            stream.ok_or_else(|| AppendError::operation(AppendReason::NotFound, NOT_CREATED))?;
        let producer = request
            .producer
            .as_ref()
            .expect("The runtime checks the Producer");
        let id = producer_key(producer).expect("The runtime checks the kind");
        let key = attempt_key(producer.kind.as_ref());
        let sequence = request.sequence;
        let end = sequence + request.records.len() as i64 - 1;
        let mut first = sequence;
        let mut repeated = 0;
        if let Some(latest) = stream.producers.get(&id) {
            if key < latest.key {
                return Err(AppendError::operation(AppendReason::Fenced, FENCED));
            }
            if sequence != 0 && key == latest.key {
                first = latest.first;
                if sequence < first || sequence > latest.last + 1 {
                    let refused = AppendReason::OutOfSequence;
                    return Err(AppendError::operation(refused, OUT_OF_SEQUENCE));
                }
                if end <= latest.last {
                    let mut last_offset = vec![];
                    if end == latest.last {
                        last_offset = latest.last_offset.clone();
                    }
                    return Ok(AppendRecordsResponse { last_offset });
                }
                repeated = (latest.last + 1 - sequence) as usize;
            }
        }
        for record in &request.records[repeated..] {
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
        let latest = Latest {
            key,
            first,
            last: end,
            last_offset: last_offset.clone(),
        };
        stream.producers.insert(id, latest);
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
        // Queue the call now, so the Store writes the calls of a Stream in the order of the calls.
        let ticket = {
            let mut state = self.state.lock();
            assert!(!mem::take(&mut state.panics), "The Store broke");
            if mem::take(&mut state.panics_past_the_call) {
                std::panic::panic_any(PanicsOnDrop);
            }
            if let Some((entered, unblocked)) = state.blocks.take() {
                let _ = entered.send(());
                return Box::pin(poll_fn(move |_| {
                    // The other tasks of this thread move to another one. If the task of the gRPC
                    // connection stayed here, it couldn't run, and the test would hang.
                    tokio::task::block_in_place(|| unblocked.recv())
                        .expect("The test unblocks the call");
                    Poll::Ready(self.state.lock().append(request))
                }));
            }
            state
                .requests
                .push((request.clone(), request_id.to_string()));
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            let line = state.lines.entry(request.stream_id.clone()).or_default();
            line.push_back(ticket);
            ticket
        };
        self.changed();
        let leave = Leave {
            store: self,
            stream_id: request.stream_id.clone(),
            ticket,
        };
        Box::pin(async move {
            let _leave = leave;
            let mut changes = self.changes.subscribe();
            loop {
                {
                    let mut state = self.state.lock();
                    let id = &request.stream_id;
                    let next = state.lines[id].front() == Some(&ticket);
                    if next && (!state.held_streams.contains(id) || state.released.remove(&ticket))
                    {
                        state.answered += 1;
                        // The call returned, so `Leave` doesn't count it as dropped.
                        state.lines.get_mut(id).unwrap().pop_front();
                        let refusal = state.refusal.take();
                        let refusal = refusal.or_else(|| state.refused_streams.get(id).cloned());
                        if let Some(error) = refusal {
                            return Err(error.into());
                        }
                        let response = state.append(request);
                        if response.is_ok() && mem::take(&mut state.loses_response) {
                            return Err(StreamError::store_unavailable("The response was lost"));
                        }
                        return response;
                    }
                }
                // The sender lives as long as the Store, so this can't fail.
                let _ = changes.changed().await;
            }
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
