//! The result of a live read, and the job that delivers a read result to Workflow code.

use super::{digest::digest, manager::failure_of};
use prost::Message;
use temporalio_common::protos::coresdk::{
    external_data::{StreamFailure, StreamReadPage, StreamReadResult, stream_read_result},
    workflow_activation::{ResolveStreamRead, StreamPage, resolve_stream_read},
};
use temporalio_streams::{
    proto::{StreamRecord, sdk::StreamRef},
    record::field_len,
};

/// The result of a live read, until an activation delivers it.
#[derive(Debug)]
pub(crate) struct ReadDone {
    /// The marker entry, whose activation index and position are set on delivery.
    pub(crate) entry: StreamReadResult,
    pub(crate) records: Vec<StreamRecord>,
    /// The size of `records`, counted as for a read's `max_bytes`.
    pub(crate) bytes: usize,
    /// The size of `entry` in a marker's JSON, with room for its activation index and position.
    pub(crate) marker_bytes: usize,
}

impl ReadDone {
    pub(crate) fn new(
        stream: &StreamRef,
        seq: u32,
        after_offset: Vec<u8>,
        answer: Result<Vec<StreamRecord>, StreamFailure>,
    ) -> Self {
        let (result, records) = match answer {
            Ok(records) => {
                let mut page = StreamReadPage {
                    // The runtime trims a page to the read's `max_records`, which is an `i32`.
                    record_count: records.len() as u32,
                    ..Default::default()
                };
                if !records.is_empty() {
                    page.digest = digest(&records);
                    page.record_bytes = record_bytes(&records) as u64;
                }
                (stream_read_result::Result::Page(page), records)
            }
            Err(failure) => (stream_read_result::Result::Failure(failure), vec![]),
        };
        let entry = StreamReadResult {
            seq,
            stream_id: stream.id.clone(),
            store: stream.store.clone(),
            activation_index: 0,
            after_offset,
            activation_sub_index: 0,
            result: Some(result),
        };
        // An index and a position take at most 20 and 10 digits.
        let marker_bytes = serde_json::to_vec(&entry).map_or(0, |json| json.len()) + 30;
        Self {
            entry,
            bytes: record_bytes(&records),
            marker_bytes,
            records,
        }
    }

    /// The empty page of a read whose wait the read time cut. It keeps the read's `after_offset`,
    /// so the next read skips no Record.
    pub(crate) fn cut(stream: &StreamRef, seq: u32, after_offset: Vec<u8>) -> Self {
        let mut done = Self::new(stream, seq, after_offset, Ok(vec![]));
        done.set_wait_cut();
        done
    }

    pub(crate) fn set_wait_cut(&mut self) {
        if let Some(stream_read_result::Result::Page(page)) = &mut self.entry.result {
            page.wait_cut = true;
        }
    }

    pub(crate) fn is_empty_page(&self) -> bool {
        matches!(&self.entry.result,
            Some(stream_read_result::Result::Page(page)) if page.record_count == 0)
    }

    pub(crate) fn failure(&self) -> Option<&StreamFailure> {
        match &self.entry.result {
            Some(stream_read_result::Result::Failure(failure)) => Some(failure),
            _ => None,
        }
    }
}

/// The size of `records` as a Store counts it for a page's `max_bytes`, including each Record's
/// framing bytes.
pub(crate) fn record_bytes(records: &[StreamRecord]) -> usize {
    records
        .iter()
        .map(|record| field_len(record.encoded_len()))
        .sum()
}

/// Builds the job that delivers `entry` to Workflow code, with `records` as its page. Live runs and
/// replays both build it from the marker entry, so Workflow code receives the same job either way.
pub(crate) fn read_job(entry: &StreamReadResult, records: Vec<StreamRecord>) -> ResolveStreamRead {
    let status = entry.result.as_ref().map(|result| match result {
        stream_read_result::Result::Page(page) => resolve_stream_read::Status::Page(StreamPage {
            records,
            wait_cut: page.wait_cut,
        }),
        stream_read_result::Result::Failure(failure) => {
            resolve_stream_read::Status::Failed(failure_of(failure))
        }
    });
    ResolveStreamRead {
        seq: entry.seq,
        status,
    }
}
