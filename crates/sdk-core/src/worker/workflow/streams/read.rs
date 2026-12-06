//! The result of a live read, and the job that gives a read result to Workflow code.

use super::{digest::digest, manager::failure_of};
use prost::Message;
use temporalio_common::protos::coresdk::{
    external_data::{StreamFailure, StreamReadPage, StreamReadResult, stream_read_result},
    workflow_activation::{ResolveStreamRead, StreamPage, resolve_stream_read},
};
use temporalio_streams::{
    ReadPage,
    proto::{StreamRecord, sdk::StreamRef},
    record::field_len,
};

/// What Core knows about the Stream after the last Record of a page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum After {
    /// The Store has more Records after the page.
    More,
    /// The Store answered, and Core doesn't know if more Records follow.
    Unknown,
    /// Core made the page itself when the read time was over, so it learned nothing new.
    AsBefore,
}

/// The result of a live read, until an activation gives it to Workflow code.
#[derive(Debug)]
pub(crate) struct ReadDone {
    /// The marker entry, with an activation index of 0 until an activation takes it.
    pub(crate) entry: StreamReadResult,
    pub(crate) records: Vec<StreamRecord>,
    /// The size of `records`, as the page of a read measures it.
    pub(crate) bytes: usize,
    pub(crate) after: After,
}

impl ReadDone {
    pub(crate) fn new(
        stream: &StreamRef,
        seq: u32,
        after_offset: Vec<u8>,
        answer: Result<ReadPage, StreamFailure>,
    ) -> Self {
        match answer {
            Ok(ReadPage { response, more }) => {
                let after = if more { After::More } else { After::Unknown };
                Self::page(stream, seq, after_offset, response.records, after)
            }
            Err(failure) => {
                let result = stream_read_result::Result::Failure(failure);
                Self::of(stream, seq, after_offset, result, vec![], After::Unknown)
            }
        }
    }

    /// Returns the page with no Record of a read whose wait the read time ended. It keeps the
    /// `after_offset` of the read, so the next read skips no Record.
    pub(crate) fn cut(stream: &StreamRef, seq: u32, after_offset: Vec<u8>) -> Self {
        let mut done = Self::page(stream, seq, after_offset, vec![], After::AsBefore);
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

    fn page(
        stream: &StreamRef,
        seq: u32,
        after_offset: Vec<u8>,
        records: Vec<StreamRecord>,
        after: After,
    ) -> Self {
        let mut page = StreamReadPage {
            // The runtime trims a page to the `max_records` of its read, which is an `i32`.
            record_count: records.len() as u32,
            ..Default::default()
        };
        if !records.is_empty() {
            page.digest = digest(&records);
            page.record_bytes = record_bytes(&records) as u64;
        }
        let result = stream_read_result::Result::Page(page);
        Self::of(stream, seq, after_offset, result, records, after)
    }

    fn of(
        stream: &StreamRef,
        seq: u32,
        after_offset: Vec<u8>,
        result: stream_read_result::Result,
        records: Vec<StreamRecord>,
        after: After,
    ) -> Self {
        let entry = StreamReadResult {
            seq,
            stream_id: stream.id.clone(),
            store: stream.store.clone(),
            activation_index: 0,
            after_offset,
            before_local_activity: None,
            result: Some(result),
        };
        Self {
            entry,
            bytes: record_bytes(&records),
            records,
            after,
        }
    }
}

/// Returns the size of `records` as a Store counts it for the `max_bytes` of a page. That count
/// has the framing bytes of each Record.
pub(crate) fn record_bytes(records: &[StreamRecord]) -> usize {
    (records.iter())
        .map(|record| field_len(record.encoded_len()))
        .sum()
}

/// Returns the job that gives Workflow code the result in `entry`, with `records` as its page. A
/// live run and a replay both build the job from the marker entry, so Workflow code gets the same
/// job in both.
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
