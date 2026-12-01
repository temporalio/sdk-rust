use temporalio_common::protos::coresdk::external_data::{
    StreamReadPage, StreamReadResult, stream_read_result,
};
use temporalio_streams::proto::StreamRecord;

/// Why a replay can't give Workflow code the Records of a read entry.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ReplayError {
    /// The Store gave no answer, or this Worker can't read from it, so another attempt may still
    /// read the Records.
    Unavailable(String),
}

/// The Records that a replay read for the read entries of one marker, by the index of each entry.
/// An entry with no Records has no result.
pub(crate) type MarkerReads = Vec<Option<Result<Vec<StreamRecord>, ReplayError>>>;

pub(crate) fn needs_records(entry: &StreamReadResult) -> bool {
    unread_page(entry).is_some()
}

fn unread_page(entry: &StreamReadResult) -> Option<&StreamReadPage> {
    match &entry.result {
        Some(stream_read_result::Result::Page(page)) if page.record_count > 0 => Some(page),
        _ => None,
    }
}

pub(crate) fn offset_text(offset: &[u8]) -> String {
    if offset.is_empty() {
        return "the start".to_string();
    }
    let hex: String = offset.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("offset {hex}")
}
