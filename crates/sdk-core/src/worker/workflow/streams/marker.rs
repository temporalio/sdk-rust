//! The Stream markers. A `core_stream_flush` marker records the result of one `FlushStream`, and
//! a `core_stream_append` marker records how far the appends to each Stream are settled when a
//! Workflow Task completes. A marker lives as long as the run's History, so later Core versions
//! must still decode the JSON this one writes.

use super::manager::failure_of;
use crate::worker::workflow::WFMachinesError;
use serde::{Serialize, de::DeserializeOwned};
use std::collections::HashMap;
use temporalio_common::protos::{
    constants::{STREAM_APPEND_MARKER_NAME, STREAM_FLUSH_MARKER_NAME},
    coresdk::{
        AsJsonPayloadExt, FromJsonPayloadExt,
        external_data::{StreamAppendMarkerData, StreamFlushMarkerData, stream_flush_marker_data},
        workflow_activation::{ResolveStreamFlush, StreamFlushed, resolve_stream_flush},
    },
    temporal::api::{
        common::v1::Payloads,
        history::v1::{HistoryEvent, MarkerRecordedEventAttributes, history_event},
    },
};
use temporalio_streams::proto::StreamErrorReason;

/// Must not change, because History holds markers written by earlier releases.
const MARKER_DATA_KEY: &str = "data";

/// Stream marker data, decoded from a marker event or built for a marker command.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum PeekedMarker {
    Flush(StreamFlushMarkerData),
    Append(StreamAppendMarkerData),
}

impl PeekedMarker {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            PeekedMarker::Flush(_) => STREAM_FLUSH_MARKER_NAME,
            PeekedMarker::Append(_) => STREAM_APPEND_MARKER_NAME,
        }
    }

    pub(crate) fn details(&self) -> HashMap<String, Payloads> {
        match self {
            PeekedMarker::Flush(data) => marker_details(data),
            PeekedMarker::Append(data) => marker_details(data),
        }
    }
}

/// Builds the job that delivers the flush result of `data` to Workflow code. Live runs and replays
/// both build it from the marker data, so Workflow code receives the same job either way.
pub(crate) fn flush_job(data: &StreamFlushMarkerData) -> ResolveStreamFlush {
    let status = data.result.as_ref().map(|result| match result {
        stream_flush_marker_data::Result::Flushed(flushed) => {
            resolve_stream_flush::Status::Flushed(StreamFlushed {
                last_offset: flushed.last_offset.clone(),
            })
        }
        stream_flush_marker_data::Result::Failure(failure) => {
            resolve_stream_flush::Status::Failed(failure_of(failure))
        }
    });
    ResolveStreamFlush {
        seq: data.seq,
        status,
    }
}

pub(crate) fn marker_details(data: &impl Serialize) -> HashMap<String, Payloads> {
    // Marker data contains no maps, so serializing can't fail.
    let data = data
        .as_json_payload()
        .expect("The data of a Stream marker has a JSON form");
    HashMap::from([(MARKER_DATA_KEY.to_string(), data.into())])
}

pub(crate) fn is_stream_marker(event: &HistoryEvent) -> bool {
    marker_of(event).is_some()
}

/// Decodes a Stream marker event. Returns `None` for any other event, and an error if the marker
/// doesn't decode or holds a result this Worker can't deliver.
pub(crate) fn peeked_marker(event: &HistoryEvent) -> Option<Result<PeekedMarker, WFMachinesError>> {
    let marker = marker_of(event)?;
    Some(if marker.marker_name == STREAM_FLUSH_MARKER_NAME {
        decode_flush(marker).map(PeekedMarker::Flush)
    } else {
        data(marker).map(PeekedMarker::Append)
    })
}

fn marker_of(event: &HistoryEvent) -> Option<&MarkerRecordedEventAttributes> {
    match event.attributes.as_ref()? {
        history_event::Attributes::MarkerRecordedEventAttributes(marker)
            if [STREAM_FLUSH_MARKER_NAME, STREAM_APPEND_MARKER_NAME]
                .contains(&marker.marker_name.as_str()) =>
        {
            Some(marker)
        }
        _ => None,
    }
}

fn bad(why: String) -> WFMachinesError {
    WFMachinesError::Fatal(format!("The Stream marker {why}"))
}

fn data<T: DeserializeOwned>(marker: &MarkerRecordedEventAttributes) -> Result<T, WFMachinesError> {
    let payload = marker
        .details
        .get(MARKER_DATA_KEY)
        .and_then(|payloads| payloads.payloads.first())
        .ok_or_else(|| bad("has no data".to_string()))?;
    T::from_json_payload(payload).map_err(|error| bad(format!("doesn't decode: {error}")))
}

fn decode_flush(
    marker: &MarkerRecordedEventAttributes,
) -> Result<StreamFlushMarkerData, WFMachinesError> {
    let data: StreamFlushMarkerData = data(marker)?;
    match &data.result {
        None => Err(bad(format!("has no result of flush {}", data.seq))),
        // A failure is built from its reason, and a later Core version may record a reason this
        // one doesn't know.
        Some(stream_flush_marker_data::Result::Failure(failure))
            if StreamErrorReason::from_str_name(&failure.reason).is_none() =>
        {
            Err(bad(format!(
                "has a failure with the reason `{}`, which this Worker doesn't know",
                failure.reason
            )))
        }
        Some(_) => Ok(data),
    }
}

#[cfg(test)]
mod tests {
    use super::{super::manager::recorded, *};
    use serde_json::{Value, json};
    use temporalio_common::protos::coresdk::external_data::{
        StreamAppendProgress, StreamFlushOffset,
    };
    use temporalio_streams::{AppendError, AppendReason};

    fn event(name: &str, details: HashMap<String, Payloads>) -> HistoryEvent {
        HistoryEvent {
            attributes: Some(history_event::Attributes::MarkerRecordedEventAttributes(
                MarkerRecordedEventAttributes {
                    marker_name: name.to_string(),
                    details,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    /// The JSON of the one detail of `marker`, which must be under the `data` key.
    fn json_of(marker: &PeekedMarker) -> String {
        let details = marker.details();
        let keys: Vec<&str> = details.keys().map(String::as_str).collect();
        assert_eq!(keys, ["data"]);
        let [data] = &details["data"].payloads[..] else {
            panic!("The data is one payload");
        };
        let encoding = HashMap::from([("encoding".to_string(), b"json/plain".to_vec())]);
        assert_eq!(data.metadata, encoding);
        let decoded = peeked_marker(&event(marker.name(), details.clone()));
        assert_eq!(decoded.unwrap().unwrap(), *marker);
        String::from_utf8(data.data.clone()).unwrap()
    }

    // History holds markers from earlier releases, so the JSON and its detail key must never
    // change.
    #[test]
    fn the_details_of_a_known_marker_never_change() {
        let flushed = stream_flush_marker_data::Result::Flushed(StreamFlushOffset {
            last_offset: 43u64.to_be_bytes().to_vec(),
        });
        let fenced = AppendError::operation(AppendReason::Fenced, "A later attempt wrote");
        let failed = stream_flush_marker_data::Result::Failure(recorded(&fenced));
        let flush = |seq, stream_id: &str, result| StreamFlushMarkerData {
            seq,
            stream_id: stream_id.to_string(),
            store: "redis".to_string(),
            activation_index: 1,
            activation_sub_index: 2,
            result: Some(result),
            appended_through: 7,
        };
        let cases = [
            (
                PeekedMarker::Flush(flush(3, "orders", flushed)),
                concat!(
                    r#"{"seq":3,"stream_id":"orders","store":"redis","activation_index":1,"#,
                    r#""activation_sub_index":2,"appended_through":7,"result":{"flushed":{"#,
                    r#""last_offset":"AAAAAAAAACs="}}}"#,
                ),
            ),
            (
                PeekedMarker::Flush(flush(4, "audit", failed)),
                concat!(
                    r#"{"seq":4,"stream_id":"audit","store":"redis","activation_index":1,"#,
                    r#""activation_sub_index":2,"appended_through":7,"result":{"failure":{"#,
                    r#""reason":"STREAM_ERROR_REASON_FENCED","message":"A later attempt wrote"}}}"#,
                ),
            ),
            (
                PeekedMarker::Append(StreamAppendMarkerData {
                    streams: vec![StreamAppendProgress {
                        stream_id: "orders".to_string(),
                        store: "redis".to_string(),
                        appended_through: 7,
                        last_offset: 43u64.to_be_bytes().to_vec(),
                    }],
                }),
                concat!(
                    r#"{"streams":[{"stream_id":"orders","store":"redis","appended_through":7,"#,
                    r#""last_offset":"AAAAAAAAACs="}]}"#,
                ),
            ),
        ];
        for (marker, json) in cases {
            assert_eq!(json_of(&marker), json);
        }
    }

    // A later Core version may record a result this one can't deliver. That must fail the
    // Workflow Task rather than panic the Worker or count as nondeterminism.
    #[test]
    fn a_marker_that_this_core_cannot_deliver_fails_the_task() {
        let fatal = |result: Value| {
            let data = json!({
                "seq": 99, "stream_id": "s", "store": "mem", "activation_index": 0,
                "activation_sub_index": 0, "result": result, "appended_through": 0,
            });
            let details = marker_details(&data);
            match peeked_marker(&event(STREAM_FLUSH_MARKER_NAME, details)) {
                Some(Err(WFMachinesError::Fatal(message))) => message,
                other => panic!("expected a fatal marker error, got {other:?}"),
            }
        };
        assert!(fatal(json!({"later": {}})).starts_with("The Stream marker doesn't decode:"));
        assert_eq!(
            fatal(Value::Null),
            "The Stream marker has no result of flush 99"
        );
        assert_eq!(
            fatal(json!({"failure": {"reason": "FUTURE", "message": "unknown"}})),
            "The Stream marker has a failure with the reason `FUTURE`, which this Worker \
             doesn't know"
        );
    }
}
