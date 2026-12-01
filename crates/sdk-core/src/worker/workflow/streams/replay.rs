//! Reads the Records of History's read entries again for a replay. The entry of a read has only a
//! count and a digest, so the replay reads that many Records after the entry's offset and checks
//! them against the digest.

use super::{
    StreamRuntimes,
    digest::DigestFormat,
    manager::{cut, is_outage, next_wait, retry_waits},
    marker::{is_read_marker, peeked_read_marker},
};
use crate::worker::{
    WorkerConfig,
    workflow::{
        NextPageReq, PermittedWFT, UnstoredWftFailInfo, WftFailureKind,
        history_update::{HistoryPaginator, HistoryUpdate},
        wft_extraction::{HistfetchRC, WFTExtractorOutput},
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
    AnyReason, ReadReason,
    proto::{
        StreamRecord,
        sdk::{ReadRecordsRequest, StreamRef},
    },
    record::field_len,
};
use tokio::{sync::watch, time::Instant};
use tracing::debug;

/// Why a replay can't give Workflow code the Records of a read entry.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ReplayError {
    /// The Store has fewer Records after the entry's offset than the first run got, or other ones.
    Gone(String),
    /// The Store gave no answer, or this Worker can't read from it, so another attempt may still
    /// read the Records.
    Unavailable(String),
    /// This Worker has no Stream runtime for the Store of the entry, so it can't replay History.
    NoRuntime(String),
}

/// The Records that a replay read for the read entries of one marker, by the index of each entry.
/// An entry with no Records has no result.
pub(crate) type MarkerReads = Vec<Option<Result<Vec<StreamRecord>, ReplayError>>>;

/// The Records that a replay read for the markers of a History, by the event id of each marker.
#[derive(Debug, Default)]
pub(crate) struct ReplayReads {
    pub(crate) reads: HashMap<i64, MarkerReads>,
}

impl ReplayReads {
    // A replay must load marker Records before the machines can apply their History page.
    pub(crate) fn needed_by(update: &HistoryUpdate) -> bool {
        update.stream_reads.is_none() && update.get_events().iter().any(is_read_marker)
    }

    pub(crate) fn take_from(update: &mut HistoryUpdate, event_id: i64) -> MarkerReads {
        (update.stream_reads.as_mut()).map_or_else(Vec::new, |reads| reads.take(event_id))
    }

    pub(crate) fn take(&mut self, event_id: i64) -> MarkerReads {
        self.reads.remove(&event_id).unwrap_or_default()
    }
}

/// A read of the Records that a replay needs for the markers of its History. The task
/// slots of the Worker bound these reads, since each one is for a task that holds a slot.
#[derive(Debug)]
pub(in crate::worker::workflow) enum StreamRecordsReq {
    /// The first part, for the task of a run new to the cache, before the run replays.
    NewRun(Box<PermittedWFT>, Arc<HistfetchRC>),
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
            Self::HistoryPage(req, _, rc) => (req.paginator.run_id.clone(), None, rc.clone()),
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
            Self::HistoryPage(mut req, mut update, rc) => {
                ReplayReader::read_first_part(&mut req.paginator, &mut update).await;
                (req, update, rc)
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

/// A marker of History whose Records a replay hasn't read yet.
#[derive(Debug)]
struct UnreadMarker {
    event_id: i64,
    /// The number of read entries of the marker.
    len: usize,
    /// The read entries that need Records from the Store.
    entries: Vec<UnreadEntry>,
}

/// What a replay needs of a read entry to read its Records again.
#[derive(Debug)]
struct UnreadEntry {
    /// The index of the entry among the read entries of its marker.
    index: usize,
    stream: StreamRef,
    after_offset: Vec<u8>,
    count: u64,
    digest: Vec<u8>,
    record_bytes: u64,
}

/// A reader of the Records of read entries, for the replay of one run. It keeps the markers of
/// History that it hasn't read yet, and reads them a part at a time.
#[derive(Debug)]
pub(crate) struct ReplayReader {
    runtimes: StreamRuntimes,
    unread: VecDeque<UnreadMarker>,
}

impl ReplayReader {
    pub(crate) fn new(runtimes: StreamRuntimes) -> Self {
        let unread = VecDeque::new();
        Self { runtimes, unread }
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
            let entries: Vec<UnreadEntry> = (reads.iter().enumerate()).filter_map(unread).collect();
            recorded = (entries.iter()).fold(recorded, |sum, e| sum.saturating_add(e.record_bytes));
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

    pub(crate) async fn read_next(&mut self) -> ReplayReads {
        let mut reads = ReplayReads::default();
        let mut entries = vec![];
        while let Some(marker) = self.unread.pop_front() {
            (reads.reads).insert(marker.event_id, vec![None; marker.len]);
            entries.extend((marker.entries.into_iter()).map(|entry| (marker.event_id, entry)));
        }
        // Each Store has its own deadline, so the outage of one Store ends no read of another.
        let deadlines: HashMap<String, Deadline> = (entries.iter())
            .map(|(_, entry)| (entry.stream.store.clone(), Deadline::default()))
            .collect();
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
            .buffer_unordered(self.runtimes.settings.replay_concurrency());
        while let Some((event_id, index, result)) = read.next().await {
            let marker = (reads.reads.get_mut(&event_id)).expect("Each entry has its marker");
            marker[index] = Some(result);
        }
        reads
    }

    pub(crate) fn add_to(paginator: &mut HistoryPaginator, config: &WorkerConfig) {
        paginator
            .stream_reader
            .get_or_insert_with(|| Self::new(config.stream_runtimes.clone()));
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

    /// Drops the reader of `paginator` and the Records of `update`. A cached run needs neither,
    /// since it gave Workflow code each Record of its markers.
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
        let format = DigestFormat::from_marker(&entry.digest).ok_or_else(|| {
            ReplayError::Unavailable(cut(format!(
                "This Worker doesn't know the digest format for {}",
                range()
            )))
        })?;
        let settings = self.runtimes.settings;
        let recorded = usize::try_from(entry.record_bytes).unwrap_or(usize::MAX);
        let mut records: Vec<StreamRecord> = vec![];
        let mut bytes = 0_usize;
        let mut cursor = entry.after_offset.clone();
        let mut waits = retry_waits(&settings);
        while (records.len() as u64) < count {
            let left = count - records.len() as u64;
            let request = ReadRecordsRequest {
                r#ref: Some(stream.clone()),
                after_offset: cursor.clone(),
                max_records: i32::try_from(left).unwrap_or(i32::MAX),
                // Past the recorded bytes the hint is 0, which asks for no cap, so a replay whose
                // Records grew reads the rest in pages of the Store's size.
                max_bytes: i64::try_from(recorded.saturating_sub(bytes)).unwrap_or(i64::MAX),
                ..Default::default()
            };
            let read = runtime.read_records(request);
            let read = tokio::time::timeout(settings.try_deadline, read);
            // Once the deadline passed, no try starts, and one in flight stops.
            let answer = match future::select(pin!(deadline.passed()), pin!(read)).await {
                Either::Left((first_error, _)) => {
                    let bound = settings.replay_retry_bound();
                    return Err(ReplayError::Unavailable(cut(format!(
                        "The Store is unavailable, so the replay can't read {} within {bound:?} \
                         of its first failed try: {first_error}",
                        range()
                    ))));
                }
                Either::Right((answer, _)) => answer,
            };
            let error = match answer {
                Ok(Ok(page)) => {
                    waits = retry_waits(&settings);
                    let Some(last) = page.records.last() else {
                        return Err(gone(format!("it has only {} of them", records.len())));
                    };
                    let page_bytes = page
                        .records
                        .iter()
                        .map(|record| field_len(record.encoded_len()));
                    bytes = bytes.saturating_add(page_bytes.sum::<usize>());
                    // Old Workers could deliver one oversized Record. Its original marker is
                    // the only reason to allow more than the Workflow budget on replay.
                    let limit = match format {
                        DigestFormat::Legacy => recorded.max(super::MAX_TASK_RECORD_BYTES),
                        DigestFormat::V1 => super::MAX_TASK_RECORD_BYTES,
                    };
                    if bytes > limit {
                        return Err(gone(
                            "its Records exceed the Workflow read byte limit".to_string(),
                        ));
                    }
                    cursor.clone_from(&last.offset);
                    records.extend(page.records);
                    continue;
                }
                // These say what this Worker can't do, not what the Store lost, so another Worker
                // may still read the Records.
                Ok(Err(error))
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
                Ok(Err(error)) if !is_outage(&error) => {
                    return Err(gone(error.to_string()));
                }
                Ok(Err(error)) => error.to_string(),
                Err(_) => format!("The Store gave no answer in {:?}", settings.try_deadline),
            };
            let left = deadline.start(settings.replay_retry_bound(), error);
            let wait = next_wait(&mut waits);
            tokio::time::sleep(wait.min(left)).await;
        }
        if format.hash(&records) != entry.digest {
            return Err(gone("it has other Records".to_string()));
        }
        Ok(records)
    }
}

/// The deadline of a replay's tries on one Store, as the time of the first try that failed, the
/// bound after it, and the error of that try. A bound past the end of the clock never passes.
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

    /// Returns the error of the first failed try once the deadline passed.
    async fn passed(&self) -> String {
        let mut deadline = self.0.subscribe();
        let start = (deadline.wait_for(Option::is_some).await)
            .ok()
            .and_then(|start| start.clone());
        let (from, bound, error) = start.expect("The deadline holds its sender");
        // A sleep of zero waits for the next tick of the timer, so a deadline that passed must
        // return immediately, or a try that fails immediately would win each time.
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
            StreamSettings, marker_details,
            test_store::{Entry, Fault, Model, ModelStore, client},
        },
        *,
    };
    use rand::rngs::StdRng;
    use std::sync::Arc;
    use temporalio_common::protos::{
        constants::STREAM_READ_MARKER_NAME,
        coresdk::external_data::StreamReadMarkerData,
        temporal::api::{
            common::v1::Payload,
            history::v1::{MarkerRecordedEventAttributes, history_event},
        },
    };
    use temporalio_streams::{
        StreamError, StreamRuntime, proto::ReadRecordsRequest as StoreRead, record::StoreLimits,
    };

    fn marker_event(event_id: i64, data: &StreamReadMarkerData) -> HistoryEvent {
        let marker = MarkerRecordedEventAttributes {
            marker_name: STREAM_READ_MARKER_NAME.to_string(),
            details: marker_details(data).unwrap(),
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

    /// Replays a marker with one read entry, of one Record with `size` bytes of data that the
    /// entry recorded `less` bytes short of, from a Store whose reads get `fault`. Returns the
    /// Record and the entry's result.
    async fn replay_one_record(
        less: u64,
        size: usize,
        settings: StreamSettings,
        fault: impl FnMut(&mut StdRng, &StoreRead) -> Option<Fault> + Send + 'static,
    ) -> (StreamRecord, MarkerReads) {
        let given = record(&[1], 0, size);
        let result = replay_record(
            &given,
            settings,
            StoreLimits::default(),
            |page| {
                page.record_bytes -= less;
            },
            fault,
        )
        .await;
        (given, result)
    }

    async fn replay_record(
        given: &StreamRecord,
        settings: StreamSettings,
        limits: StoreLimits,
        edit: impl FnOnce(&mut StreamReadPage),
        fault: impl FnMut(&mut StdRng, &StoreRead) -> Option<Fault> + Send + 'static,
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
        let event = marker_event(1, &data);
        let entry = Entry {
            at: Duration::ZERO,
            record: given.clone(),
        };
        let model = ModelStore::new(Model::new(0, vec![entry], fault));
        let runtime = StreamRuntime::new(Arc::new(model), limits);
        let mut runtimes = StreamRuntimes::new([(stream.store, Arc::new(runtime))]);
        runtimes.settings = settings;
        let mut reader = ReplayReader::new(runtimes);
        reader.queue([event].iter());
        reader.read_next().await.take(1)
    }

    #[tokio::test]
    async fn an_oversized_legacy_record_replays_and_unknown_formats_fail_the_task() {
        let given = record(&[1], 0, super::super::MAX_TASK_RECORD_BYTES + 1);
        for format in [Some(DigestFormat::Legacy), Some(DigestFormat::V1), None] {
            let results = replay_record(
                &given,
                StreamSettings::default(),
                StoreLimits::UNBOUNDED,
                |page| match format {
                    Some(f) => page.digest = f.hash(std::slice::from_ref(&given)),
                    None => page.digest[0] = 2,
                },
                |_, _| None,
            )
            .await;
            match (format, results.as_slice()) {
                (Some(DigestFormat::Legacy), [Some(Ok(records))]) => {
                    assert_eq!(records, std::slice::from_ref(&given))
                }
                (Some(DigestFormat::V1), [Some(Err(ReplayError::Gone(_)))]) => {}
                (None, [Some(Err(ReplayError::Unavailable(message)))]) => {
                    assert!(message.contains("digest format"))
                }
                _ => panic!("unexpected replay result"),
            }
        }
    }

    // A Record over the Record size of the runtime leaves its entry unknown, since a runtime with
    // a larger Record size may read it.
    #[tokio::test]
    async fn only_the_count_and_the_digest_of_an_entry_tell_that_its_records_are_gone() {
        for size in [10, 2 << 20] {
            let settings = StreamSettings::default();
            let (given, result) = replay_one_record(1, size, settings, |_, _| None).await;
            match (size > 10, result.as_slice()) {
                (false, [Some(Ok(records))]) => assert_eq!(records, &[given]),
                (true, [Some(Err(ReplayError::Unavailable(_)))]) => {}
                (_, other) => panic!("{size}: {other:?}"),
            }
        }
    }

    // A replay with no bound in time on its tries, or on the wait between them, tries again after
    // an outage.
    #[tokio::test(start_paused = true)]
    async fn a_replay_with_no_bound_in_time_tries_again() {
        let settings = StreamSettings {
            retry_initial_interval: Duration::MAX,
            retry_max_interval: Duration::MAX,
            replay_retry_bound: Duration::MAX,
            ..Default::default()
        };
        let mut failed = false;
        let fault = move |_: &mut StdRng, _: &StoreRead| {
            let down = StreamError::store_unavailable("Down");
            (!std::mem::replace(&mut failed, true)).then_some(Fault::Fails(down))
        };
        let (given, result) = replay_one_record(0, 10, settings, fault).await;
        assert_eq!(result, vec![Some(Ok(vec![given]))]);
    }

    #[rstest::rstest]
    #[case::task_id(true)]
    #[case::started_time(false)]
    #[tokio::test]
    async fn replay_rejects_changed_workflow_producer(#[case] change_id: bool) {
        let mut original = record(&[1], 0, 10);
        original.producer = Some(temporalio_streams::proto::Producer {
            kind: Some(temporalio_streams::proto::producer::Kind::Workflow(
                temporalio_streams::proto::WorkflowProducer {
                    namespace: "n".to_string(),
                    workflow_id: "w".to_string(),
                    run_id: "r".to_string(),
                    workflow_task_id: 0,
                    attempt: Some(temporalio_streams::proto::WorkflowTaskAttempt {
                        started_event_id: 3,
                        attempt: 1,
                        started_time: None,
                    }),
                },
            )),
        });
        let mut changed = original.clone();
        if let Some(temporalio_streams::proto::producer::Kind::Workflow(workflow)) =
            changed.producer.as_mut().unwrap().kind.as_mut()
        {
            if change_id {
                workflow.workflow_task_id = 1;
            } else {
                workflow.attempt.as_mut().unwrap().started_time =
                    Some(prost_types::Timestamp::default());
            }
        }
        assert_ne!(original, changed);
        for record in [&original, &changed] {
            let request = temporalio_streams::proto::AppendRecordsRequest {
                stream_id: "s".to_string(),
                producer: record.producer.clone(),
                records: vec![temporalio_streams::proto::AppendRecord {
                    body: record.body.clone(),
                }],
            };
            StoreLimits::default().validate_append(&request).unwrap();
        }
        let stream = StreamRef {
            id: "s".to_string(),
            store: "mem".to_string(),
        };
        let entry = page_entry(1, &[], &[original]);
        let data = StreamReadMarkerData {
            reads: vec![with_stream(entry, &stream)],
        };
        let event = marker_event(1, &data);
        let entry = Entry {
            at: Duration::ZERO,
            record: changed,
        };
        let model = ModelStore::new(Model::new(0, vec![entry], |_, _| None));
        let runtime = StreamRuntime::new(Arc::new(model), StoreLimits::default());
        let runtimes = StreamRuntimes::new([(stream.store, Arc::new(runtime))]);
        let mut reader = ReplayReader::new(runtimes);
        reader.queue([event].iter());
        let result = reader.read_next().await.take(1);
        assert!(
            matches!(result.as_slice(), [Some(Err(ReplayError::Gone(_)))]),
            "Replay accepted a changed Producer: {result:?}"
        );
    }
}
