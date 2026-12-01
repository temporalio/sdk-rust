use super::manager::failure_of;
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

#[derive(Debug)]
pub(crate) struct ReadDone {
    /// The marker entry, with an activation index of 0 until an activation takes it.
    pub(crate) entry: StreamReadResult,
    pub(crate) records: Vec<StreamRecord>,
}

impl ReadDone {
    pub(crate) fn new(
        stream: &StreamRef,
        seq: u32,
        after_offset: Vec<u8>,
        answer: Result<ReadPage, StreamFailure>,
    ) -> Self {
        match answer {
            Ok(ReadPage { response, .. }) => {
                Self::page(stream, seq, after_offset, response.records)
            }
            Err(failure) => {
                let result = stream_read_result::Result::Failure(failure);
                Self::of(stream, seq, after_offset, result, vec![])
            }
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
    ) -> Self {
        let mut page = StreamReadPage {
            // The runtime cuts a page to the `max_records` of its read, which is an `i32`.
            record_count: records.len() as u32,
            ..Default::default()
        };
        if !records.is_empty() {
            page.record_bytes = record_bytes(&records) as u64;
        }
        let result = stream_read_result::Result::Page(page);
        Self::of(stream, seq, after_offset, result, records)
    }

    fn of(
        stream: &StreamRef,
        seq: u32,
        after_offset: Vec<u8>,
        result: stream_read_result::Result,
        records: Vec<StreamRecord>,
    ) -> Self {
        let entry = StreamReadResult {
            seq,
            stream_id: stream.id.clone(),
            store: stream.store.clone(),
            activation_index: 0,
            after_offset,
            result: Some(result),
        };
        Self { entry, records }
    }
}

// Include each field's framing bytes to match the Store page budget.
pub(crate) fn record_bytes(records: &[StreamRecord]) -> usize {
    (records.iter())
        .map(|record| field_len(record.encoded_len()))
        .sum()
}

// Live execution and replay must give Workflow code the same result fields.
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
