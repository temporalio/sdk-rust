//! An in-memory Stream Store for Core tests. Tests can make calls hang, fail or lose their
//! responses to exercise Core against a slow or broken Store.

use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    mem,
    time::Duration,
};
use temporalio_streams::{
    AnyError, AnyReason, AppendError, AppendReason, CreateError, DescribeError, ReadError,
    StreamStore,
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

type Answer = Result<AppendRecordsResponse, AppendError>;

/// How long the Store waits before it sends a request again.
pub const RETRY_DELAY: Duration = Duration::from_millis(10);

/// One call to `append_records`, in the line of its Stream.
struct Entry {
    ticket: u64,
    request: AppendRecordsRequest,
    request_id: String,
    /// The ticket of the call that sends this one in its request, if any.
    taken_by: Option<u64>,
    answer: Option<Answer>,
}

#[derive(Default)]
struct State {
    streams: HashMap<String, Stream>,
    /// The calls of each Stream that haven't returned, in the order of the calls.
    lines: HashMap<String, VecDeque<Entry>>,
    next_ticket: u64,
    /// The request of each call, in the order of the calls, also of the calls that wait in line.
    calls: Vec<AppendRecordsRequest>,
    /// Each request sent, with its request id. A request with several appends has every Record
    /// and the joined ids.
    requests: Vec<(AppendRecordsRequest, String)>,
    /// Whether each new request waits for a release.
    held: bool,
    held_streams: HashSet<String>,
    failures: Option<(AnyError, usize)>,
    lost_answers: usize,
    /// The first write whose response omits the offset, counting from 1.
    omit_offset_from: Option<usize>,
    /// Writes performed, to drive `omit_offset_from`.
    writes: usize,
    /// Calls that returned.
    answered: usize,
    /// Whether the next call panics.
    panics: bool,
    /// Whether the next call panics with [`PanicsOnDrop`].
    panics_past_the_call: bool,
}

/// In-memory Store that detects resends and fences. On each Stream, it remembers every batch of the
/// latest attempt of each Producer, so a resend of one receives the response of that batch, until a
/// later attempt of the Producer writes. Any write from an earlier attempt after that is FENCED.
///
/// It keeps the calls of each Stream in line, in the order of the calls, and sends the call at the
/// front of the line. A request that fails with `StoreUnavailable`, or whose response is lost, is
/// sent again after [`RETRY_DELAY`] until the Store responds. A batching Store sends the waiting
/// calls of one Producer together in one request.
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<State>,
    batching: bool,
    released: watch::Sender<u64>,
    /// Bumped on every call, request, write and return, so a waiting call and
    /// [`Self::wait_until`] know when to recheck.
    changes: watch::Sender<u64>,
}

impl MemoryStore {
    /// A Store that sends the waiting calls of one Producer on a Stream together in one request.
    pub fn batching() -> Self {
        Self {
            batching: true,
            ..Default::default()
        }
    }

    /// Blocks requests until [`Self::release`].
    pub fn hold(&self) {
        self.state.lock().held = true;
    }

    /// Releases all held requests and stops holding new ones.
    pub fn release(&self) {
        self.state.lock().held = false;
        self.released.send_modify(|count| *count += 1);
    }

    /// Blocks requests on Stream `id` until [`Self::release_stream`].
    pub fn hold_stream(&self, id: &str) {
        self.state.lock().held_streams.insert(id.to_string());
    }

    /// Releases held requests on Stream `id`.
    pub fn release_stream(&self, id: &str) {
        self.state.lock().held_streams.remove(id);
        self.released.send_modify(|count| *count += 1);
    }

    /// Fails the next `times` requests with `error`, without performing them. The Store sends a
    /// request again after `StoreUnavailable`, and it returns any other error as the refusal of
    /// the calls in the request.
    pub fn fail(&self, error: AnyError, times: usize) {
        self.state.lock().failures = Some((error, times));
    }

    /// Performs the next `times` requests but loses their responses, so the Store sends them
    /// again. Tests check that the resend receives the original offsets.
    pub fn lose_answers(&self, times: usize) {
        self.state.lock().lost_answers = times;
    }

    /// Returns no offset for the `call`-th write and later, counting writes from 1. The Store
    /// contract allows an append response with no offset.
    pub fn omit_offset_from(&self, call: usize) {
        self.state.lock().omit_offset_from = Some(call);
    }

    /// Makes the next call panic, as a broken Store would.
    pub fn panic_once(&self) {
        self.state.lock().panics = true;
    }

    /// Makes the next call panic with a payload that panics again when Core drops it. The second
    /// panic is outside the Store call, so it ends Core's task like a bug in Core would.
    pub fn panic_past_the_call(&self) {
        self.state.lock().panics_past_the_call = true;
    }

    /// Each request sent with its request id, oldest first.
    pub fn requests(&self) -> Vec<(AppendRecordsRequest, String)> {
        self.state.lock().requests.clone()
    }

    /// The request of each call, oldest first, also of the calls that wait in line.
    pub fn calls(&self) -> Vec<AppendRecordsRequest> {
        self.state.lock().calls.clone()
    }

    /// Waits until `done` holds for the Store, rechecking after every call, request, write and
    /// return. Panics after 30 seconds so a stuck test fails instead of hanging.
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

    /// Waits until `count` calls have returned. Core takes each result in the same tokio task as
    /// the call, so on a test's single-threaded runtime the results are on their way to the run
    /// when this returns.
    pub async fn wait_for_answers(&self, count: usize) {
        self.wait_until(|store| store.state.lock().answered >= count)
            .await;
    }

    /// The number of calls that haven't returned. A call that Core dropped doesn't count.
    pub fn pending_calls(&self) -> usize {
        self.state.lock().lines.values().map(VecDeque::len).sum()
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

    fn changed(&self) {
        self.changes.send_modify(|count| *count += 1);
    }

    /// Waits until the call with `ticket` has a response, or is at the front of its line. The front
    /// call sends itself, and the waiting calls of the same Producer if the Store batches.
    async fn answer(&self, stream_id: &str, ticket: u64) -> Answer {
        let mut changes = self.changes.subscribe();
        // Each call waits one turn before it sends, so the calls that Core makes in one turn of its
        // task join one request.
        if self.batching {
            tokio::task::yield_now().await;
        }
        loop {
            let batch = {
                let mut state = self.state.lock();
                let line = state.lines.get_mut(stream_id).expect("A call is in line");
                let position = line.iter().position(|entry| entry.ticket == ticket);
                let position = position.expect("A call stays in line until it returns");
                if let Some(answer) = line[position].answer.take() {
                    state.answered += 1;
                    return answer;
                }
                if position == 0 && line[0].taken_by.is_none() {
                    let producer = line[0].request.producer.clone();
                    let batch: Vec<_> = line
                        .iter_mut()
                        .take_while(|entry| {
                            entry.answer.is_none() && entry.request.producer == producer
                        })
                        .take(if self.batching { usize::MAX } else { 1 })
                        .map(|entry| {
                            entry.taken_by = Some(ticket);
                            (
                                entry.request.clone(),
                                entry.request_id.clone(),
                                entry.ticket,
                            )
                        })
                        .collect();
                    Some(batch)
                } else {
                    None
                }
            };
            if let Some(batch) = batch {
                let answers = self.send(&batch).await;
                let mut state = self.state.lock();
                let line = state.lines.get_mut(stream_id).expect("A call is in line");
                for ((_, _, taken), answer) in batch.iter().zip(answers) {
                    if let Some(entry) = line.iter_mut().find(|entry| entry.ticket == *taken) {
                        entry.answer = Some(answer);
                        entry.taken_by = None;
                    }
                }
                drop(state);
                self.changed();
                continue;
            }
            // The sender lives as long as the Store, so this can't fail.
            let _ = changes.changed().await;
        }
    }

    /// Sends `batch` in one request until the Store responds, and returns the response to each
    /// call.
    async fn send(&self, batch: &[(AppendRecordsRequest, String, u64)]) -> Vec<Answer> {
        let (first, _, _) = &batch[0];
        let mut request = first.clone();
        let records = batch[1..]
            .iter()
            .flat_map(|(request, _, _)| request.records.clone());
        request.records.extend(records);
        let ids: Vec<&str> = batch.iter().map(|(_, id, _)| id.as_str()).collect();
        let ids = ids.join(",");
        loop {
            match self.arrive(&request, &ids).await {
                Err(error) if error.reason == AnyReason::StoreUnavailable => {
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
                Err(error) => return batch.iter().map(|_| Err(error.clone().into())).collect(),
                Ok(()) => {}
            }
            let (answers, lost) = {
                let mut state = self.state.lock();
                let answers: Vec<_> = batch
                    .iter()
                    .map(|(request, id, _)| state.append(request, id))
                    .collect();
                let lost = state.lost_answers > 0;
                state.lost_answers = state.lost_answers.saturating_sub(1);
                (answers, lost)
            };
            self.changed();
            if !lost {
                return answers;
            }
            tokio::time::sleep(RETRY_DELAY).await;
        }
    }

    /// Records the request, then applies any fault set by `hold`, `hold_stream` or `fail`.
    async fn arrive(
        &self,
        request: &AppendRecordsRequest,
        request_id: &str,
    ) -> Result<(), AnyError> {
        let mut released = self.released.subscribe();
        let held = {
            let mut state = self.state.lock();
            state
                .requests
                .push((request.clone(), request_id.to_string()));
            state.held
        };
        self.changed();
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

/// A panic payload that panics again when it's dropped.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        panic!("The payload of the Store's panic broke");
    }
}

/// Takes a call out of the line of its Stream when it returns or when the caller drops it. If
/// another call took the dropped call into its request, that request still writes its Records, as
/// a Store writes a request that it already sent.
struct Leave<'a> {
    store: &'a MemoryStore,
    stream_id: String,
    ticket: u64,
}

impl Drop for Leave<'_> {
    fn drop(&mut self) {
        let mut state = self.store.state.lock();
        if let Some(line) = state.lines.get_mut(&self.stream_id) {
            // If the dropped call sent the request for other calls, put them back in the line, so
            // the next front call sends them again.
            for entry in line.iter_mut() {
                if entry.taken_by == Some(self.ticket) && entry.ticket != self.ticket {
                    entry.taken_by = None;
                }
            }
            line.retain(|entry| entry.ticket != self.ticket);
        }
        drop(state);
        self.store.changed();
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
        // Queue the call now, so the Store writes the calls of a Stream in the order of the calls.
        let ticket = {
            let mut state = self.state.lock();
            assert!(!mem::take(&mut state.panics), "The Store broke");
            if mem::take(&mut state.panics_past_the_call) {
                std::panic::panic_any(PanicsOnDrop);
            }
            state.calls.push(request.clone());
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            let line = state.lines.entry(request.stream_id.clone()).or_default();
            line.push_back(Entry {
                ticket,
                request: request.clone(),
                request_id: request_id.to_string(),
                taken_by: None,
                answer: None,
            });
            ticket
        };
        self.changed();
        let leave = Leave {
            store: self,
            stream_id: request.stream_id.clone(),
            ticket,
        };
        Box::pin(async move {
            let answer = self.answer(&request.stream_id, ticket).await;
            drop(leave);
            answer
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
