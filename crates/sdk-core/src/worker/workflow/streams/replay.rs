//! Reads the Records of a read marker again, for a replay.
//!
//! History doesn't contain any Record data, so a replay needs the Store. If a read fails, Core
//! fails the Workflow Task, and the server retries it. Workflow code doesn't receive the error,
//! because it didn't receive one in the first run.

use super::{RecordHash, store_response};
use std::time::Duration;
use temporalio_common::protos::coresdk::external_data::{StreamReadEntry, stream_read_delivery};
use temporalio_streams::{
    AnyReason, ReadError, ReadReason, StreamRuntime,
    proto::{ReadRecordsRequest, StreamRecord},
};
use tokio::time::Instant;

/// How long a replay retries a call during an outage of the storage service. Each successful call
/// starts this time again.
///
/// The Workflow Task timeout doesn't end the calls. The server gives a Workflow Task that failed
/// several times more time than this timeout, and a replay with many pages needs it.
const MAX_OUTAGE: Duration = Duration::from_secs(8);
/// The pause before the first retry of a call. It doubles with each retry, up to the maximum.
const FIRST_RETRY_PAUSE: Duration = Duration::from_millis(100);
const MAX_RETRY_PAUSE: Duration = Duration::from_secs(1);
/// Maximum number of Records that a replay asks for in one call. It's more than in a live read,
/// because one page can have the Records of many deliveries.
const MAX_REPLAY_PAGE_RECORDS: i32 = 1000;
/// Maximum size of the Records that a replay asks for in one call. It asks for less if it reads
/// more than 16 Streams (see [`MAX_REPLAY_BYTES`]).
pub(super) const MAX_REPLAY_PAGE_BYTES: i64 = 4 * 1024 * 1024;
/// A replay asks for a page of at most this size divided by the number of Streams that it has read
/// so far, because Core keeps a page of each Stream until the replay ends.
///
/// The pages that Core already has keep their size. So the pages of a replay with hundreds of
/// Streams can have a few times this size together.
pub(super) const MAX_REPLAY_BYTES: i64 = 64 * 1024 * 1024;
/// The number of replay permits of a Store, for all Workers that share a `StreamRuntimes`. It
/// limits how many runs replay from the Store at the same time. After a deploy, every run replays.
/// Without a limit, each replay could be so slow that its Workflow Task times out.
///
/// A run takes a permit only from the first Store that it reads from in the replay. So a Store can
/// also receive reads from runs that hold a permit of another Store.
pub(super) const MAX_REPLAYS: usize = 4;

/// The last page of a Stream that the replay of a run read.
#[derive(Default)]
pub(super) struct ReplayPage {
    /// The offset of the Record before the page.
    after_offset: Vec<u8>,
    records: Vec<StreamRecord>,
}

impl ReplayPage {
    /// Returns the Records of all deliveries in `entry`, and asks for at most `max_bytes` in each
    /// call. Fails if the Stream doesn't have the Records of the first run any more.
    pub(super) async fn read_again(
        &mut self,
        runtime: &StreamRuntime,
        entry: &StreamReadEntry,
        max_bytes: i64,
    ) -> Result<Vec<StreamRecord>, String> {
        let deliveries = entry.deliveries.iter();
        let count = deliveries.map(|delivery| match delivery.result {
            Some(stream_read_delivery::Result::Records(count)) => count as usize,
            _ => 0,
        });
        let count: usize = count.sum();
        let mut records: Vec<StreamRecord> = vec![];
        let mut hash = RecordHash::default();
        while records.len() < count {
            let cursor = records
                .last()
                .map_or(&entry.after_offset, |last| &last.offset);
            let next = self.after(cursor);
            if next.is_empty() {
                let page = read_page(runtime, &entry.stream_id, cursor, max_bytes).await;
                let page = page.map_err(|error| {
                    format!(
                        "The replay can't read Stream `{}` again: {error}",
                        entry.stream_id
                    )
                })?;
                if page.is_empty() {
                    return Err(format!(
                        "History says that Stream subscription {} received {count} Records in this \
                         Workflow Task, and Stream `{}` has only {} of them",
                        entry.seq,
                        entry.stream_id,
                        records.len()
                    ));
                }
                *self = Self {
                    after_offset: cursor.clone(),
                    records: page,
                };
                continue;
            }
            let next = &next[..next.len().min(count - records.len())];
            next.iter().for_each(|record| hash.add(record));
            records.extend_from_slice(next);
        }
        if hash.finish() != entry.hash {
            return Err(format!(
                "Stream `{}` returned other Records than Stream subscription {} received in the \
                 first run",
                entry.stream_id, entry.seq
            ));
        }
        Ok(records)
    }

    /// Returns the Records of the page after `offset`, or none if the page doesn't have them.
    fn after(&self, offset: &[u8]) -> &[StreamRecord] {
        if self.after_offset == offset {
            return &self.records;
        }
        let found = self
            .records
            .iter()
            .position(|record| record.offset == offset);
        found.map_or(&[], |index| &self.records[index + 1..])
    }
}

async fn read_page(
    runtime: &StreamRuntime,
    stream_id: &str,
    after_offset: &[u8],
    max_bytes: i64,
) -> Result<Vec<StreamRecord>, ReadError> {
    let request = ReadRecordsRequest {
        stream_id: stream_id.to_string(),
        after_offset: after_offset.to_vec(),
        max_records: MAX_REPLAY_PAGE_RECORDS,
        max_bytes,
        ..Default::default()
    };
    let deadline = Instant::now() + MAX_OUTAGE;
    let mut pause = FIRST_RETRY_PAUSE;
    loop {
        let timeout = deadline.saturating_duration_since(Instant::now());
        let read = runtime.read_records(&request);
        let error = match store_response("a read", Some(timeout), read).await {
            Ok(page) => return Ok(page.records),
            Err(error) => error,
        };
        let retries = error.reason == ReadReason::Other(AnyReason::StoreUnavailable);
        if !retries || Instant::now() + pause >= deadline {
            return Err(error);
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(MAX_RETRY_PAUSE);
    }
}
