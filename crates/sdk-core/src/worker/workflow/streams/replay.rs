//! Reads the Records a replay delivers to Workflow code.
//!
//! A read marker holds no Records, because a page can be far larger than a History event may be.
//! For each page it holds the offset the page starts after, the Record count and a digest (see
//! `digest`). Replay must deliver the same Records as the original run, or Workflow code could take
//! a different branch, so it reads them from the Store again and checks the digest before the
//! machines deliver the page. Records that changed or are gone fail with a `StreamReplayError`, so
//! the Store must keep the Records for as long as the Workflow can replay.
//!
//! # Parts
//!
//! A History can have more Records than fit in memory, so replay reads them a part at a time, and
//! reads the next part only once Workflow code has received the one before it. A part is the next
//! read markers whose recorded bytes fit in one Workflow Task's Record budget, and at least one
//! marker. For example, with a 16 MiB budget and markers that recorded 10, 4 and 8 MiB, the first
//! part takes the first two markers and the next part the third. The machines can peek the next
//! Workflow Task's markers before Workflow code has received the part before them, so a replay
//! holds the Records of at most two parts.

use super::{
    StreamRuntimes,
    digest::{digest, is_known_format},
    manager::{cut, failed, is_outage, next_wait, retry_waits},
    marker::{is_read_marker, peeked_read_marker},
};
use crate::{
    telemetry::metrics::{MetricsContext, stream_store},
    worker::{
        WorkerConfig,
        workflow::{
            NextPageReq, PermittedWFT, UnstoredWftFailInfo, WftFailureKind,
            history_update::{HistoryPaginator, HistoryUpdate},
            wft_extraction::{FetchedPage, HistfetchRC, WFTExtractorOutput},
        },
    },
};
use futures_util::{
    StreamExt,
    future::{self, Either},
    stream,
};
use prost::Message;
use std::{
    collections::{HashMap, VecDeque},
    pin::pin,
    sync::Arc,
    time::Duration,
};
use temporalio_common::protos::{
    coresdk::external_data::{StreamReadPage, StreamReadResult, stream_read_result},
    temporal::api::history::v1::HistoryEvent,
};
use temporalio_streams::{
    AnyReason, ReadError, ReadReason, StreamError,
    proto::{ReadRecordsRequest, StreamRecord, sdk::StreamRef},
    record::field_len,
};
use tokio::{sync::watch, time::Instant};
use tracing::debug;

/// Why a replay can't deliver the Records of a read entry.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ReplayError {
    /// The Store has fewer or other Records after the entry's offset than the original run
    /// received.
    Gone(String),
    /// The Store didn't answer, or this Worker can't read from it, so another attempt may still
    /// read the Records.
    Unavailable(String),
    /// This Worker has no Stream runtime for the entry's Store.
    NoRuntime(String),
}

/// The Records replay read for each read entry of one marker, by entry index. `None` for an entry
/// that needs no Records, such as a failure.
pub(crate) type MarkerReads = Vec<Option<Result<Vec<StreamRecord>, ReplayError>>>;

/// The Records replay read for the read markers of a History.
#[derive(Debug, Default)]
pub(crate) struct ReplayReads {
    /// Maps a marker's event id to the Records read for its entries.
    pub(crate) reads: HashMap<i64, MarkerReads>,
    /// The event id of the first read marker whose Records haven't been read yet.
    pub(crate) unread: Option<i64>,
}

impl ReplayReads {
    /// Whether `update` has a read marker with no Records yet, which replay must read before the
    /// machines apply the events.
    pub(crate) fn needed_by(update: &HistoryUpdate) -> bool {
        update.stream_reads.is_none() && update.get_events().iter().any(is_read_marker)
    }

    pub(crate) fn take_from(update: &mut HistoryUpdate, event_id: i64) -> MarkerReads {
        update
            .stream_reads
            .as_mut()
            .map_or_else(Vec::new, |reads| reads.take(event_id))
    }

    pub(crate) fn add_to(self, update: &mut HistoryUpdate) {
        if let Some(reads) = &mut update.stream_reads {
            reads.extend(self);
        }
    }

    pub(crate) fn take(&mut self, event_id: i64) -> MarkerReads {
        self.reads.remove(&event_id).unwrap_or_default()
    }

    pub(crate) fn unread(&self) -> Option<i64> {
        self.unread
    }

    pub(crate) fn extend(&mut self, part: ReplayReads) {
        self.reads.extend(part.reads);
        self.unread = part.unread;
    }
}

/// A read of the Records a replay needs for its History's markers. The Worker's task slots bound
/// these reads, since each is for a task holding a slot.
#[derive(Debug)]
pub(in crate::worker::workflow) enum StreamRecordsReq {
    /// The first part, for a run new to the cache, before it replays.
    NewRun(Box<PermittedWFT>, Arc<HistfetchRC>),
    /// The next part, for a completion waiting for it.
    NextPart(Box<NextPageReq>, Arc<HistfetchRC>),
    /// The first part of a new History page, for a completion waiting for it.
    HistoryPage(Box<NextPageReq>, HistoryUpdate, Arc<HistfetchRC>),
}

impl StreamRecordsReq {
    pub(in crate::worker::workflow) fn failure_context(
        &self,
    ) -> (String, Option<UnstoredWftFailInfo>, Arc<HistfetchRC>) {
        match self {
            Self::NewRun(pwft, rc) => {
                let work = &pwft.work;
                let info = UnstoredWftFailInfo {
                    task_token: work.task_token.clone(),
                    workflow_id: work.execution.workflow_id.clone(),
                    attempt: work.attempt,
                    workflow_type: work.workflow_type.clone(),
                    kind: WftFailureKind::for_history_fetch(work.legacy_query.is_some()),
                };
                (work.execution.run_id.clone(), Some(info), rc.clone())
            }
            Self::NextPart(req, rc) | Self::HistoryPage(req, _, rc) => {
                (req.paginator.run_id.clone(), None, rc.clone())
            }
        }
    }

    pub(in crate::worker::workflow) async fn read(self) -> WFTExtractorOutput {
        let (req, update, rc) = match self {
            Self::NewRun(mut pwft, rc) => {
                let PermittedWFT {
                    work, paginator, ..
                } = pwft.as_mut();
                ReplayReader::read_first_part(paginator, &mut work.update).await;
                return WFTExtractorOutput::FetchResult(*pwft, rc);
            }
            Self::NextPart(mut req, rc) => {
                let reads = ReplayReader::read_next_part(&mut req.paginator).await;
                (req, FetchedPage::StreamRecords(reads), rc)
            }
            Self::HistoryPage(mut req, mut update, rc) => {
                ReplayReader::read_first_part(&mut req.paginator, &mut update).await;
                (req, FetchedPage::History(update), rc)
            }
        };
        WFTExtractorOutput::NextPage {
            paginator: req.paginator,
            update,
            span: req.span,
            rc,
        }
    }
}

pub(crate) fn needs_records(entry: &StreamReadResult) -> bool {
    unread_page(entry).is_some()
}

fn unread_page(entry: &StreamReadResult) -> Option<&StreamReadPage> {
    match &entry.result {
        Some(stream_read_result::Result::Page(page)) if page.record_count > 0 => Some(page),
        _ => None,
    }
}

/// A read marker whose Records haven't been read yet.
#[derive(Debug)]
struct UnreadMarker {
    event_id: i64,
    /// The number of read entries in the marker.
    len: usize,
    /// The read entries that need Records from the Store.
    entries: Vec<UnreadEntry>,
}

impl UnreadMarker {
    /// The Record bytes the entries recorded. History sets them, so they can be any size.
    fn recorded_bytes(&self) -> usize {
        let bytes = self
            .entries
            .iter()
            .fold(0, |sum: u64, entry| sum.saturating_add(entry.record_bytes));
        usize::try_from(bytes).unwrap_or(usize::MAX)
    }
}

/// What replay needs from a read entry to read its Records again.
#[derive(Debug)]
struct UnreadEntry {
    /// The entry's index among its marker's read entries.
    index: usize,
    stream: StreamRef,
    after_offset: Vec<u8>,
    count: u64,
    digest: Vec<u8>,
    record_bytes: u64,
}

/// Reads the Records of one run's read markers for its replay, a part at a time.
#[derive(derive_more::Debug)]
pub(crate) struct ReplayReader {
    runtimes: StreamRuntimes,
    unread: VecDeque<UnreadMarker>,
    #[debug(skip)]
    metrics: MetricsContext,
    #[debug(skip)]
    store_metrics: HashMap<String, MetricsContext>,
}

impl ReplayReader {
    pub(crate) fn new(runtimes: StreamRuntimes, metrics: MetricsContext) -> Self {
        Self {
            runtimes,
            unread: VecDeque::new(),
            metrics,
            store_metrics: HashMap::new(),
        }
    }

    pub(crate) fn queue<'a>(&mut self, events: impl Iterator<Item = &'a HistoryEvent>) -> u64 {
        let mut recorded = 0_u64;
        for event in events {
            let Some(Ok(data)) = peeked_read_marker(event) else {
                continue;
            };
            let unread = |(index, entry): (usize, &StreamReadResult)| {
                let page = unread_page(entry)?;
                Some(UnreadEntry {
                    index,
                    stream: StreamRef {
                        id: entry.stream_id.clone(),
                        store: entry.store.clone(),
                    },
                    after_offset: entry.after_offset.clone(),
                    count: u64::from(page.record_count),
                    digest: page.digest.clone(),
                    record_bytes: page.record_bytes,
                })
            };
            let reads = &data.reads;
            let entries: Vec<UnreadEntry> = reads.iter().enumerate().filter_map(unread).collect();
            recorded = entries
                .iter()
                .fold(recorded, |sum, e| sum.saturating_add(e.record_bytes));
            if !entries.is_empty() {
                self.unread.push_back(UnreadMarker {
                    event_id: event.event_id,
                    len: reads.len(),
                    entries,
                });
            }
        }
        recorded
    }

    pub(crate) fn has_unread(&self) -> bool {
        !self.unread.is_empty()
    }

    /// Reads the Records of the next part (see the module docs).
    pub(crate) async fn read_next(&mut self) -> ReplayReads {
        let max_bytes = self.runtimes.read_bounds.max_task_record_bytes;
        let mut reads = ReplayReads::default();
        // Markers are taken by their recorded bytes before any Store call, so the entries of every
        // marker taken can be read concurrently.
        let (mut entries, mut taken_bytes) = (vec![], 0_usize);
        while let Some(marker) = self.unread.pop_front() {
            let marker_bytes = marker.recorded_bytes();
            if !reads.reads.is_empty() && taken_bytes.saturating_add(marker_bytes) > max_bytes {
                self.unread.push_front(marker);
                break;
            }
            taken_bytes = taken_bytes.saturating_add(marker_bytes);
            reads.reads.insert(marker.event_id, vec![None; marker.len]);
            entries.extend(
                marker
                    .entries
                    .into_iter()
                    .map(|entry| (marker.event_id, entry)),
            );
        }
        reads.unread = self.unread.front().map(|marker| marker.event_id);
        // Each Store has its own deadline, so one Store's outage doesn't end reads of another.
        let deadlines: HashMap<String, Deadline> = entries
            .iter()
            .map(|(_, entry)| (entry.stream.store.clone(), Deadline::default()))
            .collect();
        // History can name any Store. Only a Store of this Worker gets metrics, so a History can't
        // add a label value for each name in it.
        for store in deadlines.keys() {
            if self.runtimes.get(store).is_some() {
                let new = || self.metrics.with_new_attrs([stream_store(store.clone())]);
                self.store_metrics.entry(store.clone()).or_insert_with(new);
            }
        }
        let (reader, deadlines) = (&*self, &deadlines);
        let mut read = stream::iter(entries)
            .map(|(event_id, entry)| async move {
                let deadline = &deadlines[&entry.stream.store];
                (
                    event_id,
                    entry.index,
                    reader.read_entry(&entry, deadline).await,
                )
            })
            .buffer_unordered(self.runtimes.read_bounds.replay_concurrency);
        while let Some((event_id, index, result)) = read.next().await {
            let marker = reads
                .reads
                .get_mut(&event_id)
                .expect("Each entry has its marker");
            marker[index] = Some(result);
        }
        reads
    }

    pub(crate) fn add_to(
        paginator: &mut HistoryPaginator,
        config: &WorkerConfig,
        metrics: &MetricsContext,
    ) {
        paginator
            .stream_reader
            .get_or_insert_with(|| Self::new(config.stream_runtimes.clone(), metrics.clone()));
    }

    async fn read_first_part(paginator: &mut HistoryPaginator, update: &mut HistoryUpdate) {
        if let Some(reader) = &mut paginator.stream_reader {
            let recorded = reader.queue(update.get_events().iter());
            if recorded > 0 {
                debug!(
                    run_id = %paginator.run_id,
                    recorded_bytes = recorded,
                    "The replay reads the Records of the read markers of its History again"
                );
            }
            update.stream_reads = Some(reader.read_next().await);
        }
    }

    async fn read_next_part(paginator: &mut HistoryPaginator) -> ReplayReads {
        let reader = paginator.stream_reader.as_mut();
        let reader = reader.expect("A paginator with unread Stream Records has their reader");
        reader.read_next().await
    }

    pub(crate) fn has_unread_in(paginator: &HistoryPaginator) -> bool {
        paginator
            .stream_reader
            .as_ref()
            .is_some_and(ReplayReader::has_unread)
    }

    /// Drops the reader of `paginator` and the Records of `update`. A cached run needs neither,
    /// since it already delivered every Record of its markers.
    pub(crate) fn forget(paginator: &mut HistoryPaginator, update: &mut HistoryUpdate) {
        paginator.stream_reader = None;
        update.stream_reads = None;
    }

    async fn read_entry(
        &self,
        entry: &UnreadEntry,
        deadline: &Deadline,
    ) -> Result<Vec<StreamRecord>, ReplayError> {
        let (stream, count) = (&entry.stream, entry.count);
        let range = || {
            format!(
                "the {count} Records of Stream `{}` in Store `{}` after {}",
                stream.id,
                stream.store,
                offset_text(&entry.after_offset)
            )
        };
        let Some(runtime) = self.runtimes.get(&stream.store) else {
            return Err(ReplayError::NoRuntime(cut(format!(
                "This Worker has no Stream runtime for the Store `{}`, so it can't read {}",
                stream.store,
                range()
            ))));
        };
        let gone = |why: String| {
            ReplayError::Gone(cut(format!("The Store doesn't have {}: {why}", range())))
        };
        if !is_known_format(&entry.digest) {
            return Err(ReplayError::Unavailable(cut(format!(
                "This Worker doesn't know the digest format for {}",
                range()
            ))));
        }
        let metrics = &self.store_metrics[&stream.store];
        let settings = self.runtimes.settings(&stream.store);
        let bound = self.runtimes.read_bounds.replay_retry_bound;
        let recorded = usize::try_from(entry.record_bytes).unwrap_or(usize::MAX);
        let mut records: Vec<StreamRecord> = vec![];
        let mut bytes = 0_usize;
        let mut request = ReadRecordsRequest {
            stream_id: stream.id.clone(),
            after_offset: entry.after_offset.clone(),
            ..Default::default()
        };
        let mut waits = retry_waits(&settings);
        while (records.len() as u64) < count {
            let left = count - records.len() as u64;
            request.max_records = i32::try_from(left).unwrap_or(i32::MAX);
            // Past the recorded bytes the hint is 0, which means no cap, so a replay whose Records
            // grew reads the rest in pages of the Store's size.
            request.max_bytes = i64::try_from(recorded.saturating_sub(bytes)).unwrap_or(i64::MAX);
            let mut started = None;
            let answer = {
                let read = runtime.read_records_observed(
                    &request,
                    false,
                    || {
                        started = Some(Instant::now());
                        metrics.stream_replay_read_executed();
                    },
                    |count| metrics.stream_replay_read_records(count as u64),
                );
                let read = tokio::time::timeout(settings.try_deadline, read);
                // `select` polls the deadline first, so once the replay has given up on the Store
                // no try starts or counts, and a try in flight stops.
                match future::select(pin!(deadline.passed()), pin!(read)).await {
                    Either::Left((first_error, _)) => Err(first_error),
                    Either::Right((answer, _)) => Ok(answer),
                }
            };
            let answer = match answer {
                Err(first_error) => {
                    if let Some(started) = started {
                        let error = ReadError::store_unavailable(&first_error);
                        failed(metrics, &error).stream_replay_read_execution_failed();
                        metrics.stream_replay_read_exec_latency(started.elapsed());
                    }
                    return Err(ReplayError::Unavailable(cut(format!(
                        "The Store is unavailable, so the replay can't read {} within {bound:?} \
                         of its first failed try: {first_error}",
                        range()
                    ))));
                }
                Ok(answer) => answer,
            };
            let answer = answer.unwrap_or_else(|_| {
                Err(StreamError::store_unavailable(format!(
                    "The Store gave no answer in {:?}",
                    settings.try_deadline
                )))
            });
            if let Some(started) = started {
                metrics.stream_replay_read_exec_latency(started.elapsed());
                if let Err(error) = &answer {
                    failed(metrics, error).stream_replay_read_execution_failed();
                }
            }
            let error = match answer {
                Ok(page) => {
                    let page = page.response;
                    waits = retry_waits(&settings);
                    let Some(last) = page.records.last() else {
                        return Err(gone(format!("it has only {} of them", records.len())));
                    };
                    let page_bytes = page
                        .records
                        .iter()
                        .map(|record| field_len(record.encoded_len()));
                    bytes = bytes.saturating_add(page_bytes.sum::<usize>());
                    if bytes > super::MAX_TASK_RECORD_BYTES {
                        return Err(gone(
                            "its Records exceed the Workflow read byte limit".to_string(),
                        ));
                    }
                    request.after_offset.clone_from(&last.offset);
                    records.extend(page.records);
                    continue;
                }
                // These say what this Worker can't do, not what the Store lost, so another Worker
                // may still read the Records.
                Err(error)
                    if matches!(
                        error.reason,
                        ReadReason::Other(
                            AnyReason::FormatTooNew
                                | AnyReason::InvalidArgument
                                | AnyReason::Unsupported
                        )
                    ) =>
                {
                    return Err(ReplayError::Unavailable(cut(format!(
                        "This Worker can't read {}: {error}",
                        range()
                    ))));
                }
                Err(error) if !is_outage(&error) => {
                    return Err(gone(error.to_string()));
                }
                Err(error) => error.to_string(),
            };
            let left = deadline.start(bound, error);
            let wait = next_wait(&mut waits);
            tokio::time::sleep(wait.min(left)).await;
        }
        if digest(&records) != entry.digest {
            return Err(gone("it has other Records".to_string()));
        }
        Ok(records)
    }
}

/// The deadline of a replay's tries on one Store: the time of the first failed try, the bound
/// after it, and that try's error. A bound past the end of the clock never passes.
#[derive(Default)]
struct Deadline(watch::Sender<Option<(Instant, Duration, String)>>);

impl Deadline {
    /// Starts the deadline `bound` from now, unless a try failed before, and returns the time left.
    fn start(&self, bound: Duration, error: String) -> Duration {
        self.0.send_if_modified(|start| {
            let unset = start.is_none();
            start.get_or_insert_with(|| (Instant::now(), bound, error));
            unset
        });
        let start = self.0.borrow();
        let (from, bound, _) = start.as_ref().expect("The deadline is set");
        bound.saturating_sub(from.elapsed())
    }

    /// The error of the first failed try, once the deadline passes.
    async fn passed(&self) -> String {
        let mut deadline = self.0.subscribe();
        let start = deadline
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|start| start.clone());
        let (from, bound, error) = start.expect("The deadline holds its sender");
        // A zero sleep waits for the next timer tick, so a deadline that has passed must return
        // immediately, or a try that fails immediately would win every time.
        let left = bound.saturating_sub(from.elapsed());
        if !left.is_zero() {
            tokio::time::sleep(left).await;
        }
        error
    }
}

pub(crate) fn offset_text(offset: &[u8]) -> String {
    if offset.is_empty() {
        return "the start".to_string();
    }
    let hex: String = offset.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("offset {hex}")
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            ReadBounds, StreamSettings, marker_details,
            test_store::{Entry, Fault, Model, ModelStore, client},
        },
        *,
    };
    use parking_lot::Mutex;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::sync::{Arc, atomic::Ordering};
    use temporalio_common::protos::{
        constants::STREAM_READ_MARKER_NAME,
        coresdk::external_data::StreamReadMarkerData,
        temporal::api::{
            common::v1::Payload,
            history::v1::{MarkerRecordedEventAttributes, history_event},
        },
    };
    use temporalio_streams::{
        ReadError, ReadReason, StreamError, StreamRuntime, record::StoreLimits,
    };

    /// How the Store of a replay differs from the Store of the first run.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Store {
        Same,
        /// The Stream lost its last entries.
        Fewer,
        /// A Record has another body of the same size.
        Other,
        /// Each Record has a larger body.
        Larger,
        /// The Stream is gone.
        Gone,
        /// Reads fail with `StoreUnavailable`, or get no answer, at random.
        Outage,
        /// The Store refuses reads for what this Worker can't do, such as a newer format or a call
        /// that the Store doesn't support.
        Refuses,
        /// The Worker has no runtime for the Store.
        NoRuntime,
    }

    fn marker_event(event_id: i64, data: &StreamReadMarkerData) -> HistoryEvent {
        let marker = MarkerRecordedEventAttributes {
            marker_name: STREAM_READ_MARKER_NAME.to_string(),
            details: marker_details(data),
            ..Default::default()
        };
        HistoryEvent {
            event_id,
            attributes: Some(history_event::Attributes::MarkerRecordedEventAttributes(
                marker,
            )),
            ..Default::default()
        }
    }

    fn with_stream(mut entry: StreamReadResult, stream: &StreamRef) -> StreamReadResult {
        entry.stream_id.clone_from(&stream.id);
        entry.store.clone_from(&stream.store);
        entry
    }

    fn record(offset: &[u8], data: u8, size: usize) -> StreamRecord {
        StreamRecord {
            offset: offset.to_vec(),
            body: Some(Payload {
                data: vec![data; size],
                ..Default::default()
            }),
            producer: Some(client()),
        }
    }

    /// Returns the entry of a read that gave the page `given` after `after_offset`. It has the
    /// digest of the Records.
    fn page_entry(seq: u32, after_offset: &[u8], given: &[StreamRecord]) -> StreamReadResult {
        let mut page = StreamReadPage {
            record_count: given.len() as u32,
            ..Default::default()
        };
        if !given.is_empty() {
            page.digest = super::super::digest::digest(given);
            let size = |record: &StreamRecord| field_len(record.encoded_len());
            page.record_bytes = given.iter().map(size).sum::<usize>() as u64;
        }
        StreamReadResult {
            seq,
            after_offset: after_offset.to_vec(),
            result: Some(stream_read_result::Result::Page(page)),
            ..Default::default()
        }
    }

    fn page(entry: &StreamReadResult) -> &StreamReadPage {
        match &entry.result {
            Some(stream_read_result::Result::Page(page)) => page,
            other => panic!("{other:?}"),
        }
    }

    /// Returns a text of `bytes - 3` to `bytes` bytes. Its characters have one to four bytes.
    fn text(rng: &mut StdRng, bytes: usize) -> String {
        let mut text = String::new();
        loop {
            let char = ['x', 'é', '€', '𝄞'][rng.random_range(0..4)];
            if text.len() + char.len_utf8() > bytes {
                return text;
            }
            text.push(char);
        }
    }

    fn name(rng: &mut StdRng, short: &str) -> String {
        if rng.random_bool(0.8) {
            return short.to_string();
        }
        let bytes = rng.random_range(4000..=4096);
        text(rng, bytes)
    }

    /// Checks that `message` fits the bound of a failure message, and returns true if `cut`
    /// shortened it.
    fn fits(message: &str, seed: u64) -> bool {
        assert!(
            message.len() <= 4096,
            "seed {seed}: {} bytes",
            message.len()
        );
        message.ends_with("...")
    }

    /// The start time of each try of a Store. A try that got `StoreUnavailable` or no answer also
    /// has the time of that failure.
    type Tries = Arc<Mutex<Vec<(Instant, Option<Instant>)>>>;

    /// A Store of a replay, with the Stream that the first run read from it.
    struct Replayed {
        kind: Store,
        stream: StreamRef,
        /// The Records that the first run read.
        records: Vec<StreamRecord>,
        model: Arc<ModelStore>,
        tries: Tries,
    }

    /// Makes a Stream, and the Store `store_name` of a random kind that has it now.
    fn replayed(
        rng: &mut StdRng,
        seed: u64,
        store_name: &str,
        settings: StreamSettings,
    ) -> Replayed {
        let kind = [
            Store::Same,
            Store::Fewer,
            Store::Other,
            Store::Larger,
            Store::Gone,
            Store::Outage,
            Store::Refuses,
            Store::NoRuntime,
        ][rng.random_range(0..8)];
        // A long Stream gives entries with more Records than one read can ask for.
        let len = if rng.random_bool(0.05) {
            rng.random_range(1000..1500u16)
        } else {
            rng.random_range(1..60u16)
        };
        let mut entries: Vec<Entry> = (0..len)
            .map(|index| {
                let offset = (index * 2 + 1).to_be_bytes().to_vec();
                let size = match rng.random_bool(0.9) {
                    true => rng.random_range(0..100),
                    false => rng.random_range(100..4000),
                };
                let record = record(&offset, 0, size);
                let at = Duration::ZERO;
                Entry { at, record }
            })
            .collect();
        let records = entries.iter().map(|e| e.record.clone()).collect();
        let stream = StreamRef {
            id: name(rng, "s"),
            store: name(rng, store_name),
        };
        let refusal = [
            AnyReason::FormatTooNew,
            AnyReason::InvalidArgument,
            AnyReason::Unsupported,
        ][rng.random_range(0..3)];
        let bytes = rng.random_range(0..6000);
        let message = text(rng, bytes);
        match kind {
            Store::Fewer => entries.truncate(rng.random_range(0..entries.len())),
            Store::Other => {
                let at = rng.random_range(0..entries.len());
                entries[at].record.body.as_mut().unwrap().data.fill(1);
            }
            Store::Larger => {
                let more = rng.random_range(1..2000);
                for entry in &mut entries {
                    entry
                        .record
                        .body
                        .as_mut()
                        .unwrap()
                        .data
                        .extend(vec![0; more]);
                }
            }
            _ => {}
        }
        let tries = Tries::default();
        let kept = tries.clone();
        let fault = move |rng: &mut StdRng, _: &ReadRecordsRequest| {
            let now = Instant::now();
            let fails = |error| Some(Fault::Fails(error));
            let (fault, failed) = match kind {
                Store::Gone => {
                    let gone = ReadError::operation(ReadReason::NotFound, &message);
                    (fails(gone), None)
                }
                Store::Outage if rng.random_bool(0.3) => {
                    (fails(StreamError::store_unavailable(&message)), Some(now))
                }
                Store::Outage if rng.random_bool(0.2) => {
                    (Some(Fault::Silent), Some(now + settings.try_deadline))
                }
                Store::Refuses => (fails(StreamError::new(refusal, &message)), None),
                _ => (None, None),
            };
            kept.lock().push((now, failed));
            fault
        };
        let model = Model::new(seed, entries, fault);
        Replayed {
            kind,
            stream,
            records,
            model: Arc::new(ModelStore::new(model)),
            tries,
        }
    }

    // The Records of an entry are unknown only if the Store gives no answer, if this Worker
    // can't read the Store, or if it has no runtime for it. If the Store has fewer Records, or
    // other Records, the Records are gone. The result of an entry depends only on its own Store.
    #[tokio::test(start_paused = true)]
    async fn a_replay_read_gives_the_records_or_its_cause() {
        let (mut together, mut stopped, mut cut_off, mut timed_out) = (0, 0, 0, 0);
        let (mut markers_together, mut many_together, mut beside_an_outage) = (0, 0, 0);
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let settings = StreamSettings {
                retry_initial_interval: Duration::from_millis(rng.random_range(1..20)),
                retry_max_interval: Duration::from_millis(rng.random_range(20..50)),
                try_deadline: Duration::from_millis(rng.random_range(1..50)),
                ..Default::default()
            };
            let mut bounds = ReadBounds {
                replay_retry_bound: Duration::from_millis(rng.random_range(0..100)),
                replay_concurrency: rng.random_range(1..=4),
                ..Default::default()
            };
            let stores = ["mem", "disk"].map(|name| replayed(&mut rng, seed, name, settings));
            // The markers of the first run, each with read entries over the two Streams. An entry
            // of few Records lets a part take several markers. Events 1 to 4 start the Workflow
            // and complete its first task.
            let (mut events, mut datas) = (vec![], vec![]);
            let mut expected = vec![];
            let markers = rng.random_range(1..=4);
            let ids = 5..5 + markers;
            let mut seq = 0;
            for event_id in ids.clone() {
                let mut marker = StreamReadMarkerData::default();
                for index in 0..rng.random_range(1..=4) {
                    seq += 1;
                    let of = rng.random_range(0..2);
                    let records = &stores[of].records;
                    let from = rng.random_range(0..=records.len());
                    let count = match rng.random_bool(0.5) {
                        true => rng.random_range(0..=(records.len() - from).min(3)),
                        false => rng.random_range(0..=records.len() - from),
                    };
                    let after_offset = match from {
                        0 => vec![],
                        at => records[at - 1].offset.clone(),
                    };
                    let given = records[from..from + count].to_vec();
                    let entry = page_entry(seq, &after_offset, &given);
                    marker.reads.push(with_stream(entry, &stores[of].stream));
                    let read = (count > 0).then_some(given);
                    expected.push((event_id, index, of, after_offset, read));
                }
                events.push(marker_event(event_id, &marker));
                datas.push(marker);
            }
            let served = stores
                .iter()
                .filter(|store| store.kind != Store::NoRuntime)
                .map(|store| {
                    let runtime = StreamRuntime::new(store.model.clone(), StoreLimits::default());
                    (store.stream.store.clone(), Arc::new(runtime))
                });
            let mut runtimes = StreamRuntimes::new(served)
                .unwrap()
                .with_settings(settings)
                .unwrap();
            // The markers with an entry that needs Records, each with its recorded bytes.
            let needing: Vec<(i64, usize)> = ids
                .clone()
                .zip(&datas)
                .filter(|(_, data)| data.reads.iter().any(needs_records))
                .map(|(event_id, data)| {
                    let bytes = data.reads.iter().map(|read| page(read).record_bytes);
                    (event_id, bytes.sum::<u64>() as usize)
                })
                .collect();
            let recorded: usize = needing.iter().map(|(_, bytes)| bytes).sum();
            bounds.max_task_record_bytes = rng.random_range(1..=2 * recorded + 1);
            let max_bytes = bounds.max_task_record_bytes;
            runtimes.read_bounds = bounds;
            let mut reader = ReplayReader::new(runtimes, MetricsContext::no_op());
            reader.queue(events.iter());
            // The reader gives each marker in one part, in the order of History.
            let mut results = HashMap::<i64, MarkerReads>::new();
            let mut next = 0;
            while reader.has_unread() {
                let seen = stores.each_ref().map(|store| store.tries.lock().len());
                let mut part = reader.read_next().await;
                // On each Store, the deadline ends a running try, and no try starts after it.
                let end = Instant::now();
                let bound = bounds.replay_retry_bound;
                let mut deadlines = vec![];
                for (store, seen) in stores.iter().zip(seen) {
                    let tries = store.tries.lock()[seen..].to_vec();
                    let Some(first) = tries.iter().filter_map(|(_, failed)| *failed).min() else {
                        continue;
                    };
                    let deadline = first + bound;
                    let early =
                        |at: &Instant| *at < deadline || (bound.is_zero() && *at == deadline);
                    assert!(tries.iter().all(|(at, _)| early(at)), "seed {seed}");
                    deadlines.push(deadline);
                }
                if let Some(last) = deadlines.iter().max() {
                    assert!(end <= *last, "seed {seed}: {:?} late", end - *last);
                }
                // A part takes at least one marker. With more than one, its markers fit the bound
                // together, and the next marker would not fit.
                let taken: Vec<&(i64, usize)> = needing[next..]
                    .iter()
                    .take_while(|(event_id, _)| {
                        let marker = part.take(*event_id);
                        let read = !marker.is_empty();
                        results.insert(*event_id, marker);
                        read
                    })
                    .collect();
                let taken_bytes: usize = taken.iter().map(|(_, bytes)| bytes).sum();
                assert!(!taken.is_empty(), "seed {seed}");
                assert!(taken.len() == 1 || taken_bytes <= max_bytes, "seed {seed}");
                next += taken.len();
                let unread = needing.get(next);
                assert_eq!(
                    part.unread(),
                    unread.map(|(event_id, _)| *event_id),
                    "seed {seed}"
                );
                let passes = |(_, bytes): &(i64, usize)| taken_bytes + bytes > max_bytes;
                assert!(unread.is_none_or(passes), "seed {seed}");
                for event_id in ids.clone() {
                    assert!(part.take(event_id).is_empty(), "seed {seed}: {event_id}");
                }
                stopped += usize::from(unread.is_some());
                markers_together += usize::from(taken.len() > 1);
                // Markers of more than 10 small Records each fit the bound together.
                let many = |(event_id, _): &&(i64, usize)| {
                    let entries = datas[(*event_id - ids.start) as usize].reads.iter();
                    entries.map(|entry| page(entry).record_count).sum::<u32>() > 10
                };
                many_together += usize::from(taken.len() > 1 && taken.iter().all(many));
            }
            assert_eq!(next, needing.len(), "seed {seed}");
            for store in &stores {
                let read: Vec<&StreamReadPage> = datas
                    .iter()
                    .flat_map(|data| &data.reads)
                    .filter(|entry| {
                        entry.stream_id == store.stream.id && entry.store == store.stream.store
                    })
                    .filter_map(unread_page)
                    .collect();
                let largest = store
                    .model
                    .records_after(&[])
                    .iter()
                    .map(|record| field_len(record.encoded_len()))
                    .max()
                    .unwrap_or(0);
                // A try gets at most the Records that its entry still needs, plus the one more
                // Record that the runtime asks for.
                let answered = store.model.answered.load(Ordering::Relaxed);
                let most = read.iter().map(|page| page.record_count).max().unwrap_or(0) as usize;
                let tries = store.tries.lock().len();
                let bound = tries * (most + 1) * largest;
                assert!(answered <= bound, "seed {seed}: {answered} of {bound}");
                let (_, peak) = store.model.model.lock().reading;
                assert!(peak <= bounds.replay_concurrency, "seed {seed}: {peak}");
                together += usize::from(peak > 1);
            }
            for (event_id, index, of, after_offset, given) in expected {
                let store = &stores[of];
                let kind = store.kind;
                let result = results
                    .get_mut(&event_id)
                    .and_then(|marker| marker.get_mut(index))
                    .and_then(Option::take);
                // The Records that the Store of the replay has where the entry read.
                let unchanged = given.as_ref().is_some_and(|given| {
                    let now = store.model.records_after(&after_offset);
                    now.len() >= given.len() && now[..given.len()] == given[..]
                }) && kind != Store::Gone;
                match (given, result) {
                    // An entry with no Records reads no Store.
                    (None, None) => {}
                    (Some(given), Some(Ok(records))) => {
                        assert!(
                            unchanged && kind != Store::NoRuntime,
                            "seed {seed}: {kind:?}"
                        );
                        assert_eq!(records, given, "seed {seed}");
                        let other = stores[1 - of].kind;
                        beside_an_outage += usize::from(other == Store::Outage);
                    }
                    (Some(_), Some(Err(ReplayError::Gone(message)))) => {
                        assert!(!unchanged, "seed {seed}: {kind:?}");
                        cut_off += usize::from(fits(&message, seed));
                    }
                    (Some(_), Some(Err(ReplayError::Unavailable(message)))) => {
                        let unknown = matches!(kind, Store::Outage | Store::Refuses);
                        assert!(unknown, "seed {seed}: {kind:?}");
                        cut_off += usize::from(fits(&message, seed));
                        timed_out += usize::from(kind == Store::Outage);
                    }
                    (Some(_), Some(Err(ReplayError::NoRuntime(message)))) => {
                        assert_eq!(kind, Store::NoRuntime, "seed {seed}");
                        cut_off += usize::from(fits(&message, seed));
                    }
                    other => panic!("seed {seed}: {kind:?}: {other:?}"),
                }
            }
        }
        let reached = [
            together,
            stopped,
            cut_off,
            timed_out,
            markers_together,
            many_together,
            beside_an_outage,
        ];
        assert!(reached.iter().all(|count| *count > 0), "{reached:?}");
    }

    async fn replay_record(
        given: &StreamRecord,
        settings: StreamSettings,
        bounds: ReadBounds,
        limits: StoreLimits,
        metrics: MetricsContext,
        edit: impl FnOnce(&mut StreamReadPage),
        fault: impl FnMut(&mut StdRng, &ReadRecordsRequest) -> Option<Fault> + Send + 'static,
    ) -> MarkerReads {
        let stream = StreamRef {
            id: "s".to_string(),
            store: "mem".to_string(),
        };
        let mut entry = page_entry(1, &[], std::slice::from_ref(given));
        if let Some(stream_read_result::Result::Page(page)) = &mut entry.result {
            edit(page);
        }
        let data = StreamReadMarkerData {
            reads: vec![with_stream(entry, &stream)],
        };
        // Events 1 to 4 start the Workflow and complete its first task.
        let event = marker_event(5, &data);
        let entry = Entry {
            at: Duration::ZERO,
            record: given.clone(),
        };
        let model = ModelStore::new(Model::new(0, vec![entry], fault));
        let runtime = StreamRuntime::new(Arc::new(model), limits);
        let mut runtimes = StreamRuntimes::new([(stream.store, Arc::new(runtime))])
            .unwrap()
            .with_settings(settings)
            .unwrap();
        runtimes.read_bounds = bounds;
        let mut reader = ReplayReader::new(runtimes, metrics);
        reader.queue([event].iter());
        reader.read_next().await.take(5)
    }

    // A newer Core may write a digest in a format that this Worker doesn't know. That leaves the
    // entry unknown, since a newer Worker may read it.
    #[tokio::test]
    async fn a_digest_in_an_unknown_format_leaves_its_entry_unknown() {
        let given = record(&[1], 0, 10);
        let (settings, limits) = (StreamSettings::default(), StoreLimits::default());
        let newer = |page: &mut StreamReadPage| page.digest[0] = 2;
        let results = replay_record(
            &given,
            settings,
            ReadBounds::default(),
            limits,
            MetricsContext::no_op(),
            newer,
            |_, _| None,
        )
        .await;
        let [Some(Err(ReplayError::Unavailable(message)))] = results.as_slice() else {
            panic!("{results:?}");
        };
        assert!(message.contains("digest format"), "{message}");
    }

    #[rstest::rstest]
    #[case::retry_succeeds(Duration::from_secs(2), false, 2)]
    #[case::deadline_during_try(Duration::from_secs(2), true, 2)]
    #[case::deadline_before_retry(Duration::ZERO, true, 1)]
    #[tokio::test(start_paused = true)]
    async fn replay_store_io_has_its_own_counters(
        #[case] retry_bound: Duration,
        #[case] retry_hangs: bool,
        #[case] tries: u64,
    ) {
        let (buffer, metrics) = super::super::manager::tests::metric_buffer();
        let given = record(&[1], 0, 10);
        let mut first = true;
        let started = Instant::now();
        let result = replay_record(
            &given,
            StreamSettings {
                try_deadline: Duration::from_secs(10),
                retry_initial_interval: Duration::from_millis(50),
                ..Default::default()
            },
            ReadBounds {
                replay_retry_bound: retry_bound,
                ..Default::default()
            },
            StoreLimits::default(),
            metrics,
            |_| {},
            move |_, _| {
                if std::mem::take(&mut first) {
                    Some(Fault::Fails(StreamError::store_unavailable("down")))
                } else {
                    retry_hangs.then_some(Fault::Silent)
                }
            },
        )
        .await;
        if retry_hangs {
            let elapsed = started.elapsed();
            assert!(elapsed >= retry_bound && elapsed < retry_bound + Duration::from_millis(50));
            assert!(matches!(
                result.as_slice(),
                [Some(Err(ReplayError::Unavailable(_)))]
            ));
        } else {
            assert_eq!(result, vec![Some(Ok(vec![given]))]);
        }
        let expected = [
            ("stream_replay_read_total", "", tries),
            (
                "stream_replay_read_execution_failed",
                "stream_store_unavailable",
                if retry_hangs { tries } else { 1 },
            ),
            ("stream_replay_read_execution_latency", "", tries),
        ]
        .into_iter()
        .chain((!retry_hangs).then_some(("stream_replay_read_records", "", 1)))
        .map(|(name, reason, value)| ((name.to_string(), reason.to_string()), value))
        .collect();
        assert_eq!(super::super::manager::tests::totals(&buffer), expected);
    }

    // A Record over the Record size of the runtime leaves its entry unknown, since a runtime with
    // a larger Record size may read it.
    #[tokio::test]
    async fn a_record_over_the_record_size_of_the_runtime_leaves_its_entry_unknown() {
        let given = record(&[1], 0, 2 << 20);
        let (settings, limits) = (StreamSettings::default(), StoreLimits::default());
        let results = replay_record(
            &given,
            settings,
            ReadBounds::default(),
            limits,
            MetricsContext::no_op(),
            |_| {},
            |_, _| None,
        )
        .await;
        let [Some(Err(ReplayError::Unavailable(message)))] = results.as_slice() else {
            panic!("{results:?}");
        };
        assert!(message.contains("this runtime takes at most"), "{message}");
    }

    // A Stream that someone made again can have larger Records at the offsets of the first run. A
    // replay reads no more than a task can give Workflow code, so Records over that limit are gone.
    #[tokio::test]
    async fn records_that_grew_past_the_byte_limit_of_a_task_are_gone() {
        let first = page(&page_entry(1, &[], &[record(&[1], 0, 10)])).clone();
        let grown = record(&[1], 0, super::super::MAX_TASK_RECORD_BYTES + 1);
        let (settings, limits) = (StreamSettings::default(), StoreLimits::UNBOUNDED);
        let recorded = |entry: &mut StreamReadPage| *entry = first;
        let results = replay_record(
            &grown,
            settings,
            ReadBounds::default(),
            limits,
            MetricsContext::no_op(),
            recorded,
            |_, _| None,
        )
        .await;
        let [Some(Err(ReplayError::Gone(message)))] = results.as_slice() else {
            panic!("{results:?}");
        };
        let limit = "exceed the Workflow read byte limit";
        assert!(message.contains(limit), "{message}");
    }

    // A replay with no bound in time on its tries, or on the wait between them, tries again after
    // an outage.
    #[tokio::test(start_paused = true)]
    async fn a_replay_with_no_bound_in_time_tries_again() {
        let settings = StreamSettings {
            retry_initial_interval: Duration::MAX,
            retry_max_interval: Duration::MAX,
            ..Default::default()
        };
        let bounds = ReadBounds {
            replay_retry_bound: Duration::MAX,
            ..Default::default()
        };
        let mut failed = false;
        let fault = move |_: &mut StdRng, _: &ReadRecordsRequest| {
            let down = StreamError::store_unavailable("Down");
            (!std::mem::replace(&mut failed, true)).then_some(Fault::Fails(down))
        };
        let given = record(&[1], 0, 10);
        let (limits, metrics) = (StoreLimits::default(), MetricsContext::no_op());
        let result = replay_record(&given, settings, bounds, limits, metrics, |_| {}, fault).await;
        assert_eq!(result, vec![Some(Ok(vec![given]))]);
    }
}
