//! An in-memory Stream Store for Core tests. Tests can make calls hang, fail or panic to exercise
//! Core against a slow or broken Store.

use futures_util::{
    future::{BoxFuture, poll_fn, ready},
    stream::{self, BoxStream},
};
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
    AnyError, AnyReason, AppendError, AppendReason, CreateError, DescribeError, ReadError,
    ReadReason, StreamError, StreamStore, WatchError,
    attempt::{ATTEMPT_KEY_LEN, attempt_key, producer_key},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, ClientProducer, CreateStreamRequest,
        CreateStreamResponse, DescribeStreamRequest, DescribeStreamResponse, DueWatch,
        DueWatchesRequest, Producer, ReadRecordsRequest, ReadRecordsResponse, RemoveWatchesRequest,
        RemoveWatchesResponse, StreamRecord, producer::Kind, sdk::StreamRef,
    },
};
use tokio::{
    sync::{oneshot, watch},
    time::Instant,
};

fn stream_ref(store: &str, id: &str) -> Option<StreamRef> {
    Some(StreamRef {
        id: id.to_string(),
        store: store.to_string(),
    })
}

/// Returns the command for append `seq` to Stream `id` in Store `store`. Its single Record stores
/// `seq` in the body for [`MemoryStore::bodies`] to read.
pub fn append_cmd(store: &str, seq: u32, id: &str) -> Variant {
    AppendToStream {
        seq,
        stream: stream_ref(store, id),
        bodies: vec![Payload::from(seq.to_be_bytes().to_vec())],
    }
    .into()
}

/// Returns the number in the body of a Record of [`append_cmd`] or
/// [`MemoryStore::append_from_client`].
pub fn seq_of(body: &Option<Payload>) -> u32 {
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

    /// Returns the Records after `offset`.
    fn after(&self, offset: &[u8]) -> &[StreamRecord] {
        let first = self
            .records
            .partition_point(|record| record.offset.as_slice() <= offset);
        &self.records[first..]
    }
}

/// A watch that a read left. See [`StreamStore::due_watches`].
struct Watch {
    notifier: String,
    watch: DueWatch,
    /// When the Store last sent the watch.
    sent_at: Option<Instant>,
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
    /// Refuses the next append.
    refusal: Option<AnyError>,
    /// Refuses each append to a Stream.
    refused_streams: HashMap<String, AnyError>,
    /// Whether the next append loses its response.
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
    /// The channels of [`MemoryStore::block_next`].
    blocks: Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>,
    /// The request of each read, in the order of the calls.
    reads: Vec<ReadRecordsRequest>,
    /// The number of reads that haven't returned and that Core didn't drop.
    waiting_reads: usize,
    watches: Vec<Watch>,
    /// Each watch that the Store sent, with the notifier that received it, in order.
    sent: Vec<(String, DueWatch)>,
    /// The notifier of each `due_watches` call, in the order of the calls.
    due_calls: Vec<String>,
    /// The number of open streams of due watches.
    open_streams: usize,
    /// The number of disconnects. Each disconnect fails all open streams of due watches.
    connection: u64,
    /// Maps a Stream to the error of each read from it.
    read_errors: HashMap<String, ReadError>,
    /// The Streams whose reads get no response.
    held_reads: HashSet<String>,
    /// The Streams whose reads with a watch get no response.
    held_last_reads: HashSet<String>,
    /// Whether a read returns immediately if there's no Record, even with a wait.
    ignores_waits: bool,
    /// Whether the Store refuses `due_watches` and `remove_watches` as unsupported.
    has_no_watches: bool,
    /// Whether the Store sends no due watch.
    holds_watches: bool,
    /// Whether each `remove_watches` gets no response.
    holds_removals: bool,
    /// Whether the next `due_watches` call panics.
    due_watches_panics: bool,
    /// Whether the next `remove_watches` call with a watch panics.
    remove_watches_panics: bool,
}

/// In-memory Store that recognizes repeated Records and fences older attempts.
///
/// - For each Stream and Producer, it tracks the first and the last position that the latest
///   attempt wrote. It only writes Records after the last position, and it refuses a call that
///   leaves a gap or starts before the first position.
/// - It doesn't retry a request itself, so it ignores the request id. A refused call changes no
///   position.
/// - After a newer attempt of the Producer writes, it refuses writes from older attempts with
///   `FENCED`.
/// - It processes the calls of each Stream one at a time, in call order.
/// - It compares the offset of each watch with its Stream after each change, while a stream of due
///   watches is open.
#[derive(Default)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
    /// Bumped on every call, release and return, so a waiting call and [`Self::wait_until`] know
    /// when to recheck.
    changes: Arc<watch::Sender<u64>>,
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

    /// Refuses the next append that the Store performs, with `error`.
    pub fn refuse_next(&self, error: AnyError) {
        self.state.lock().refusal = Some(error);
    }

    /// Refuses each append to Stream `id` with `error`, until [`Self::accept_stream`].
    pub fn refuse_stream(&self, id: &str, error: AnyError) {
        let mut state = self.state.lock();
        state.refused_streams.insert(id.to_string(), error);
    }

    /// Ends [`Self::refuse_stream`] for Stream `id`.
    pub fn accept_stream(&self, id: &str) {
        self.state.lock().refused_streams.remove(id);
    }

    /// Writes the next append that the Store performs, and then fails its call with
    /// `StoreUnavailable`, as if the response was lost.
    pub fn lose_next_response(&self) {
        self.state.lock().loses_response = true;
    }

    /// Omits the offset from the response of write number `call` and of each write after it. The
    /// first write is number 1. The Store contract allows an append response with no offset.
    pub fn omit_offset_from(&self, call: usize) {
        self.state.lock().omit_offset_from = Some(call);
    }

    /// Makes the next call panic, as a broken Store would.
    pub fn panic_once(&self) {
        self.state.lock().panics = true;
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

    /// Counts outstanding calls, excluding calls dropped by Core.
    pub fn pending_calls(&self) -> usize {
        self.state.lock().lines.values().map(VecDeque::len).sum()
    }

    /// Counts calls that Core dropped before they returned.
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

    /// Appends one Record from a client to Stream `id` for each of `numbers`. The body of a Record
    /// is its number, as in [`append_cmd`].
    pub fn append_from_client(&self, id: &str, numbers: impl IntoIterator<Item = u32>) {
        let bodies = numbers.into_iter().map(|number| number.to_be_bytes());
        self.append_bodies(id, bodies.map(|body| Payload::from(body.to_vec())));
    }

    /// Appends one Record from a client to Stream `id` for each of `bodies`.
    pub fn append_bodies(&self, id: &str, bodies: impl IntoIterator<Item = Payload>) {
        let producer = Producer {
            kind: Some(Kind::Client(ClientProducer {
                namespace: "n".to_string(),
                id: "client".to_string(),
            })),
        };
        let mut state = self.state.lock();
        let stream = state.streams.get_mut(id).expect("The Stream exists");
        for body in bodies {
            let offset = stream.offset(stream.records.len());
            stream.records.push(StreamRecord {
                producer: Some(producer.clone()),
                body: Some(body),
                offset,
            });
        }
        drop(state);
        self.changed();
    }

    /// Changes the Records of Stream `id`, which a real Store doesn't do. A replay has to detect a
    /// missing Record and a changed offset or body.
    pub fn tamper(&self, id: &str, change: impl FnOnce(&mut Vec<StreamRecord>)) {
        let mut state = self.state.lock();
        change(&mut state.streams.get_mut(id).unwrap().records);
    }

    /// Fails each read of Stream `id` with `error`, until [`Self::accept_reads`].
    pub fn fail_reads(&self, id: &str, error: ReadError) {
        self.state.lock().read_errors.insert(id.to_string(), error);
        self.changed();
    }

    /// Ends [`Self::fail_reads`], [`Self::hold_reads`] and [`Self::hold_last_reads`] for Stream
    /// `id`.
    pub fn accept_reads(&self, id: &str) {
        let mut state = self.state.lock();
        state.read_errors.remove(id);
        state.held_reads.remove(id);
        state.held_last_reads.remove(id);
        drop(state);
        self.changed();
    }

    /// Gives no response to the reads of Stream `id`, until [`Self::accept_reads`].
    pub fn hold_reads(&self, id: &str) {
        self.state.lock().held_reads.insert(id.to_string());
    }

    /// Gives no response to a read of Stream `id` that has a watch, until [`Self::accept_reads`].
    pub fn hold_last_reads(&self, id: &str) {
        self.state.lock().held_last_reads.insert(id.to_string());
    }

    /// Makes each read return immediately, as a Store that can't wait for a Record would.
    pub fn ignore_waits(&self) {
        self.state.lock().ignores_waits = true;
    }

    /// Makes the Store refuse `due_watches` and `remove_watches`, as a Store without them does.
    pub fn have_no_watches(&self) {
        self.state.lock().has_no_watches = true;
    }

    /// Gives no response to `remove_watches`, until [`Self::release_removals`].
    pub fn hold_removals(&self) {
        self.state.lock().holds_removals = true;
    }

    /// Ends [`Self::hold_removals`].
    pub fn release_removals(&self) {
        self.state.lock().holds_removals = false;
        self.changed();
    }

    /// Makes the next `due_watches` call panic, as a broken Store would.
    pub fn panic_in_due_watches(&self) {
        self.state.lock().due_watches_panics = true;
    }

    /// Makes the next `remove_watches` call that has a watch panic, as a broken Store would.
    pub fn panic_in_remove_watches(&self) {
        self.state.lock().remove_watches_panics = true;
    }

    /// Fails each open stream of due watches, as a Store that lost its connection does.
    pub fn disconnect(&self) {
        self.state.lock().connection += 1;
        self.changed();
    }

    /// Makes the Store send no due watch. A test can then start the next Workflow Task of a
    /// parked run itself.
    pub fn hold_watches(&self) {
        self.state.lock().holds_watches = true;
    }

    /// Returns the request of each read, oldest first. It includes the reads that still wait.
    pub fn reads(&self) -> Vec<ReadRecordsRequest> {
        self.state.lock().reads.clone()
    }

    /// Counts outstanding reads, excluding calls that Core dropped.
    pub fn waiting_reads(&self) -> usize {
        self.state.lock().waiting_reads
    }

    /// Returns the notifier of each `due_watches` call, oldest first.
    pub fn due_calls(&self) -> Vec<String> {
        self.state.lock().due_calls.clone()
    }

    /// Counts open `due_watches` streams.
    pub fn open_streams(&self) -> usize {
        self.state.lock().open_streams
    }

    /// Returns watch deliveries and their notifiers, oldest first, including redeliveries.
    pub fn sent_watches(&self) -> Vec<(String, DueWatch)> {
        self.state.lock().sent.clone()
    }

    /// Returns each watch that the Store has, also if it's not due.
    pub fn watches(&self) -> Vec<DueWatch> {
        let state = self.state.lock();
        let watches = state.watches.iter();
        watches.map(|watch| watch.watch.clone()).collect()
    }

    fn changed(&self) {
        self.changes.send_modify(|count| *count += 1);
    }
}

/// Removes the call from its Stream's queue when the caller drops it.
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

/// Counts a read as waiting until it returns or the caller drops it.
struct WaitingRead<'a>(&'a MemoryStore);

impl Drop for WaitingRead<'_> {
    fn drop(&mut self) {
        self.0.state.lock().waiting_reads -= 1;
        self.0.changed();
    }
}

/// A stream of due watches that Core hasn't dropped.
struct OpenStream {
    request: DueWatchesRequest,
    connection: u64,
    state: Arc<Mutex<State>>,
    changes: Arc<watch::Sender<u64>>,
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        self.state.lock().open_streams -= 1;
        self.changes.send_modify(|count| *count += 1);
    }
}

fn no_watches() -> WatchError {
    StreamError::new(AnyReason::Unsupported, "The Store has no watches")
}

/// Returns when a call that waits up to `wait` ends.
fn ends_at(wait: Option<prost_types::Duration>) -> Instant {
    let wait = wait.unwrap_or_default().try_into();
    Instant::now() + wait.expect("The runtime checks the wait")
}

const NOT_CREATED: &str = "Nobody created the Stream";
const FENCED: &str = "A later attempt of the Producer wrote";
const OUT_OF_SEQUENCE: &str = "The append leaves a gap or starts too early";

impl State {
    fn append(
        &mut self,
        request: &AppendRecordsRequest,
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

    /// Reads one page, or keeps the watch of `request`. Returns `None` if the read has to wait.
    fn read(
        &mut self,
        request: &ReadRecordsRequest,
        ends: bool,
    ) -> Result<Option<ReadRecordsResponse>, ReadError> {
        let id = &request.stream_id;
        let is_last = request.watch.is_some();
        if self.held_reads.contains(id) || (is_last && self.held_last_reads.contains(id)) {
            return Ok(None);
        }
        if let Some(error) = self.read_errors.get(id) {
            return Err(error.clone());
        }
        let stream = self.streams.get(id);
        let stream =
            stream.ok_or_else(|| ReadError::operation(ReadReason::NotFound, NOT_CREATED))?;
        let end = stream.records.last().map_or(&[][..], |last| &last.offset);
        if request.after_offset.as_slice() > end {
            let message = "The offset is after the last Record";
            return Err(ReadError::operation(ReadReason::OffsetTooHigh, message));
        }
        let mut page = ReadRecordsResponse::default();
        let max = match request.max_records {
            0 => usize::MAX,
            max => max as usize,
        };
        let records = stream.after(&request.after_offset);
        // The runtime trims the page to `max_bytes`.
        page.records = records[..records.len().min(max)].to_vec();
        if !page.records.is_empty() {
            return Ok(Some(page));
        }
        let Some(watch) = &request.watch else {
            return Ok(ends.then_some(page));
        };
        let due = DueWatch {
            id: watch.id.clone(),
            stream_id: id.clone(),
            after_offset: request.after_offset.clone(),
        };
        let mut watches = self.watches.iter();
        if !watches.any(|kept| kept.watch == due && kept.notifier == watch.notifier) {
            self.watches.push(Watch {
                notifier: watch.notifier.clone(),
                watch: due,
                sent_at: None,
            });
        }
        page.watched = true;
        Ok(Some(page))
    }

    /// Returns the next watch that the Store can send for `request`. If there is none, the error is
    /// the earliest time when the Store can send a watch again, if any.
    ///
    /// This Store doesn't take turns between the Streams, because Core doesn't rely on that.
    fn next_due(&mut self, request: &DueWatchesRequest) -> Result<DueWatch, Option<Instant>> {
        if self.holds_watches {
            return Err(None);
        }
        let redeliver_after = request.redeliver_after.map(TryInto::try_into);
        let redeliver_after = redeliver_after.unwrap_or(Ok(Duration::from_secs(10)));
        let redeliver_after = redeliver_after.expect("The runtime checks the time");
        let now = Instant::now();
        let mut again: Option<Instant> = None;
        for kept in &mut self.watches {
            let DueWatch {
                stream_id,
                after_offset,
                ..
            } = &kept.watch;
            let is_due = kept.notifier == request.notifier
                && !self.streams[stream_id].after(after_offset).is_empty();
            if !is_due {
                continue;
            }
            match kept.sent_at.map(|at| at + redeliver_after) {
                Some(at) if at > now => again = Some(again.map_or(at, |again| again.min(at))),
                _ => {
                    kept.sent_at = Some(now);
                    self.sent.push((kept.notifier.clone(), kept.watch.clone()));
                    return Ok(kept.watch.clone());
                }
            }
        }
        Err(again)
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
        // Queue the call before returning its future to preserve invocation order.
        let ticket = {
            let mut state = self.state.lock();
            assert!(!mem::take(&mut state.panics), "The Store broke");
            if let Some((entered, unblocked)) = state.blocks.take() {
                let _ = entered.send(());
                return Box::pin(poll_fn(move |_| {
                    // `block_in_place` lets another thread run the other tasks of this one. Without
                    // it, the task of the gRPC connection couldn't run, and the test would hang.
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
        request: &'a ReadRecordsRequest,
    ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
        Box::pin(async move {
            let mut changes = self.changes.subscribe();
            {
                let mut state = self.state.lock();
                state.reads.push(request.clone());
                state.waiting_reads += 1;
            }
            let _waiting = WaitingRead(self);
            self.changed();
            let ends_at = ends_at(request.wait);
            loop {
                let ends = self.state.lock().ignores_waits || Instant::now() >= ends_at;
                if let Some(page) = self.state.lock().read(request, ends)? {
                    return Ok(page);
                }
                if ends {
                    // The Store holds the read, so it gets no response at all.
                    let _ = changes.changed().await;
                } else {
                    let _ = tokio::time::timeout_at(ends_at, changes.changed()).await;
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

    fn due_watches(
        &self,
        request: &DueWatchesRequest,
    ) -> BoxStream<'static, Result<DueWatch, WatchError>> {
        let mut state = self.state.lock();
        state.due_calls.push(request.notifier.clone());
        assert!(!mem::take(&mut state.due_watches_panics), "The Store broke");
        if state.has_no_watches {
            return Box::pin(stream::once(ready(Err(no_watches()))));
        }
        state.open_streams += 1;
        let open = OpenStream {
            request: request.clone(),
            connection: state.connection,
            state: self.state.clone(),
            changes: self.changes.clone(),
        };
        drop(state);
        self.changed();
        let open = Some((open, self.changes.subscribe()));
        Box::pin(stream::unfold(open, async |open| {
            let (open, mut changes) = open?;
            loop {
                let next = {
                    let mut state = open.state.lock();
                    if state.connection != open.connection {
                        let lost = StreamError::store_unavailable("The connection is gone");
                        return Some((Err(lost), None));
                    }
                    state.next_due(&open.request)
                };
                match next {
                    Ok(watch) => {
                        open.changes.send_modify(|count| *count += 1);
                        return Some((Ok(watch), Some((open, changes))));
                    }
                    Err(Some(again)) => {
                        let _ = tokio::time::timeout_at(again, changes.changed()).await;
                    }
                    // `open` has a sender of the channel, so this can't fail.
                    Err(None) => drop(changes.changed().await),
                }
            }
        }))
    }

    fn remove_watches<'a>(
        &'a self,
        request: &'a RemoveWatchesRequest,
    ) -> BoxFuture<'a, Result<RemoveWatchesResponse, WatchError>> {
        Box::pin(async move {
            let mut changes = self.changes.subscribe();
            while self.state.lock().holds_removals {
                let _ = changes.changed().await;
            }
            {
                let mut state = self.state.lock();
                if state.has_no_watches {
                    return Err(no_watches());
                }
                if !request.watches.is_empty() {
                    assert!(
                        !mem::take(&mut state.remove_watches_panics),
                        "The Store broke"
                    );
                }
                state.watches.retain(|kept| {
                    kept.notifier != request.notifier || !request.watches.contains(&kept.watch)
                });
            }
            self.changed();
            Ok(RemoveWatchesResponse {})
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{FutureExt, StreamExt};
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use temporalio_streams::{StreamRuntime, proto::StreamWatch, record::StoreLimits};

    const REDELIVER_AFTER: Duration = Duration::from_secs(10);

    /// A run that reads one Stream and leaves a watch when it finds no Record.
    struct Reader {
        stream: &'static str,
        cursor: Vec<u8>,
        /// The body of each Record that the run read.
        bodies: Vec<u32>,
        /// The run left a watch and stopped reading.
        parked: bool,
    }

    type DueStream = BoxStream<'static, Result<DueWatch, WatchError>>;

    /// The streams of one notifier, and the runs that it wakes.
    struct Notifier {
        store: Arc<MemoryStore>,
        runtime: StreamRuntime,
        /// Each open stream, with the watches that it sent and that nobody handled yet.
        open: Vec<(DueStream, Vec<DueWatch>)>,
        /// When a stream last sent each watch.
        sent_at: HashMap<(String, Vec<u8>), Instant>,
        /// The number of watches that the Store sent again.
        repeats: usize,
    }

    impl Notifier {
        fn open(&mut self) {
            let request = DueWatchesRequest {
                notifier: "n".to_string(),
                redeliver_after: Some(REDELIVER_AFTER.try_into().unwrap()),
            };
            let stream = self.runtime.due_watches(&request);
            self.open.push((stream, vec![]));
        }

        /// Takes the next watch of the stream at `index`, if the Store sends one now.
        fn receive(&mut self, index: usize) -> bool {
            let (stream, received) = &mut self.open[index];
            let Some(watch) = stream.next().now_or_never() else {
                return false;
            };
            let watch = watch.unwrap().unwrap();
            let last = self.store.records(&watch.stream_id).pop();
            let last = last.expect("Only a Stream with a Record has a due watch");
            assert!(last.offset > watch.after_offset, "{watch:?}");
            let key = (watch.id.clone(), watch.after_offset.clone());
            if let Some(at) = self.sent_at.insert(key, Instant::now()) {
                assert!(at.elapsed() >= REDELIVER_AFTER, "{watch:?}");
                self.repeats += 1;
            }
            received.push(watch);
            true
        }

        /// Wakes the runs of the watches that the stream at `index` sent, and removes them.
        async fn handle(&mut self, index: usize, readers: &mut [Reader]) {
            let watches = mem::take(&mut self.open[index].1);
            for watch in &watches {
                readers[watch.id.parse::<usize>().unwrap()].parked = false;
            }
            let request = RemoveWatchesRequest {
                notifier: "n".to_string(),
                watches,
            };
            self.runtime.remove_watches(&request).await.unwrap();
        }
    }

    // A run that parks with a watch gets each Record of its Stream, and the Store sends no watch
    // twice within `redeliver_after`. That holds for any order of these steps:
    //
    // - A client appends a Record.
    // - A run reads after its cursor. If there is no Record, the read leaves a watch and the run
    //   parks.
    // - A Worker opens a stream of due watches. Another Worker can still have one.
    // - A stream sends a watch.
    // - A Worker wakes the runs of the watches that it received, and removes the watches.
    // - A Worker crashes. Its stream ends, and it forgets the watches that it received.
    //
    // Core and the notifier rely on these rules, and their tests use this Store. A dev server test
    // is too slow for this many orders.
    #[tokio::test(start_paused = true)]
    async fn a_run_that_parks_with_a_watch_misses_no_record() {
        let ids = ["s", "t"];
        let (mut repeats, mut crashes) = (0, 0);
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let store = MemoryStore::with_streams(&ids).await;
            let mut notifier = Notifier {
                store: store.clone(),
                runtime: StreamRuntime::new(store.clone(), StoreLimits::default()),
                open: vec![],
                sent_at: HashMap::new(),
                repeats: 0,
            };
            let reader = |stream| Reader {
                stream,
                cursor: vec![],
                bodies: vec![],
                parked: false,
            };
            let mut readers = [reader("s"), reader("s"), reader("t")];
            let steps = rng.random_range(10..80);
            // The last steps handle every watch, and no Worker crashes any more.
            for step in 0..steps + 10 {
                let ends = step >= steps;
                if !ends && rng.random_bool(0.3) {
                    store.append_from_client(ids[rng.random_range(0..2)], [step]);
                }
                for (index, reader) in readers.iter_mut().enumerate() {
                    while !reader.parked && (ends || rng.random_bool(0.6)) {
                        let read = ReadRecordsRequest {
                            stream_id: reader.stream.to_string(),
                            after_offset: reader.cursor.clone(),
                            max_records: rng.random_range(0..3),
                            watch: Some(StreamWatch {
                                id: index.to_string(),
                                notifier: "n".to_string(),
                            }),
                            ..Default::default()
                        };
                        let page = notifier.runtime.read_records(&read).await.unwrap();
                        let bodies = page.records.iter().map(|record| seq_of(&record.body));
                        reader.bodies.extend(bodies);
                        match page.records.last() {
                            Some(last) => reader.cursor = last.offset.clone(),
                            None => reader.parked = true,
                        }
                    }
                }
                if notifier.open.is_empty() || (notifier.open.len() < 2 && rng.random_bool(0.2)) {
                    notifier.open();
                }
                let index = rng.random_range(0..notifier.open.len());
                if ends {
                    tokio::time::advance(REDELIVER_AFTER).await;
                    while notifier.receive(index) {}
                    notifier.handle(index, &mut readers).await;
                    continue;
                }
                tokio::time::advance(Duration::from_secs(rng.random_range(0..6))).await;
                if rng.random_bool(0.6) {
                    notifier.receive(index);
                }
                if rng.random_bool(0.3) {
                    notifier.handle(index, &mut readers).await;
                } else if rng.random_bool(0.2) {
                    let (_, lost) = notifier.open.remove(index);
                    crashes += usize::from(!lost.is_empty());
                }
            }
            for reader in &readers {
                assert_eq!(reader.bodies, store.bodies(reader.stream), "seed {seed}");
                assert!(reader.parked, "seed {seed}");
            }
            // Each parked run has one watch, for its next Record.
            assert_eq!(store.watches().len(), readers.len(), "seed {seed}");
            repeats += notifier.repeats;
        }
        assert!(repeats > 0 && crashes > 0);
    }
}
