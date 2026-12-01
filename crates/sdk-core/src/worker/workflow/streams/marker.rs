//! The `core_stream_append` marker of an activation, which records the results of appends that
//! Workflow code got in that activation.

use super::manager::failure_of;
use crate::worker::workflow::WFMachinesError;
use serde::Serialize;
use std::collections::HashMap;
use temporalio_common::protos::{
    constants::STREAM_APPEND_MARKER_NAME,
    coresdk::{
        AsJsonPayloadExt,
        external_data::{StreamAppendMarkerData, StreamAppendResult, stream_append_result},
        workflow_activation::{ResolveStreamAppend, StreamAppended, resolve_stream_append},
    },
    temporal::api::{
        common::v1::{Payload, Payloads},
        history::v1::{HistoryEvent, MarkerRecordedEventAttributes, history_event},
    },
};

/// The maximum size of the data of one marker, half the limit of the server for one event. A
/// marker holds each result of its activation, so many results with long Store messages can pass
/// it.
const MAX_MARKER_DATA_BYTES: usize = 1024 * 1024;

/// The key of the marker's details that holds its data. It can't change, because History keeps
/// the markers that earlier releases wrote.
const MARKER_DATA_KEY: &str = "data";

pub(crate) fn append_job(entry: &StreamAppendResult) -> ResolveStreamAppend {
    let status = entry.result.as_ref().map(|result| match result {
        stream_append_result::Result::Appended(offsets) => {
            resolve_stream_append::Status::Appended(StreamAppended {
                first_offset: offsets.first_offset.clone(),
                last_offset: offsets.last_offset.clone(),
            })
        }
        stream_append_result::Result::Failure(failure) => {
            resolve_stream_append::Status::Failed(failure_of(failure))
        }
    });
    ResolveStreamAppend {
        seq: entry.seq,
        status,
    }
}

/// Returns `value` as the JSON payload of a marker. The data of a marker has no map, so its JSON
/// can always be written.
fn json(value: &impl Serialize) -> Payload {
    (value.as_json_payload()).expect("The data of a Stream marker has a JSON form")
}

/// Returns the details of the marker command that records `data`. Data over
/// [`MAX_MARKER_DATA_BYTES`] fails the Workflow Task, because the server would refuse its event.
pub(crate) fn marker_details(
    data: &StreamAppendMarkerData,
) -> Result<HashMap<String, Payloads>, WFMachinesError> {
    let payload = json(data);
    let size = payload.data.len();
    if size > MAX_MARKER_DATA_BYTES {
        return Err(WFMachinesError::Stream(format!(
            "StreamMarkerTooLarge: The data of a Stream marker has {size} bytes, more than \
             {MAX_MARKER_DATA_BYTES}"
        )));
    }
    Ok(HashMap::from([(
        MARKER_DATA_KEY.to_string(),
        payload.into(),
    )]))
}

pub(crate) fn is_stream_marker(event: &HistoryEvent) -> bool {
    marker_of(event).is_some()
}

fn marker_of(event: &HistoryEvent) -> Option<&MarkerRecordedEventAttributes> {
    match event.attributes.as_ref()? {
        history_event::Attributes::MarkerRecordedEventAttributes(marker)
            if marker.marker_name == STREAM_APPEND_MARKER_NAME =>
        {
            Some(marker)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporalio_common::protos::coresdk::external_data::StreamFailure;

    // The server refuses an event over 2 MB, so the data of a marker can have at most 1 MiB.
    #[test]
    fn a_marker_with_more_than_1_mib_of_data_fails_its_task() {
        let marker = |message: usize| StreamAppendMarkerData {
            appends: vec![StreamAppendResult {
                seq: 1,
                stream_id: "s".to_string(),
                store: "redis".to_string(),
                activation_index: 0,
                result: Some(stream_append_result::Result::Failure(StreamFailure {
                    reason: "STREAM_ERROR_REASON_INVALID_ARGUMENT".to_string(),
                    message: "x".repeat(message),
                })),
            }],
        };
        let rest = json(&marker(0)).data.len();
        let full = marker(1024 * 1024 - rest);
        assert_eq!(json(&full).data.len(), 1024 * 1024);
        assert!(marker_details(&full).is_ok());
        let over = marker(1024 * 1024 - rest + 1);
        let error = "StreamMarkerTooLarge: The data of a Stream marker has 1048577 bytes, more \
                     than 1048576";
        assert_eq!(
            marker_details(&over),
            Err(WFMachinesError::Stream(error.to_string()))
        );
    }
}
