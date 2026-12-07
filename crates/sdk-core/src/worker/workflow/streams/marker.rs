//! The `core_stream_append` marker, which records the append results one activation delivers to
//! Workflow code. A marker lives as long as the run's History, so later Core versions must still
//! decode the JSON this one writes.

use super::manager::failure_of;
use crate::worker::workflow::WFMachinesError;
use serde::{Serialize, de::DeserializeOwned};
use std::collections::HashMap;
use temporalio_common::protos::{
    constants::STREAM_APPEND_MARKER_NAME,
    coresdk::{
        AsJsonPayloadExt, FromJsonPayloadExt,
        external_data::{
            StreamAppendMarkerData, StreamAppendResult, StreamFailure, stream_append_result,
        },
        workflow_activation::{ResolveStreamAppend, StreamAppended, resolve_stream_append},
    },
    temporal::api::{
        common::v1::{Payload, Payloads},
        history::v1::{HistoryEvent, MarkerRecordedEventAttributes, history_event},
    },
};
use temporalio_streams::proto::StreamErrorReason;

/// Must not change, because History holds markers written by earlier releases.
const MARKER_DATA_KEY: &str = "data";

/// Stream marker data, decoded from a marker event or built for a marker command.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum PeekedMarker {
    Append(StreamAppendMarkerData),
}

/// Builds the job that delivers `entry` to Workflow code. Live runs and replays both build it from
/// the marker entry, so Workflow code receives the same job either way.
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

/// Marker data contains no maps, so serializing can't fail.
fn json(value: &impl Serialize) -> Payload {
    value
        .as_json_payload()
        .expect("The data of a Stream marker has a JSON form")
}

pub(crate) fn marker_details(data: &impl Serialize) -> HashMap<String, Payloads> {
    HashMap::from([(MARKER_DATA_KEY.to_string(), json(data).into())])
}

pub(crate) fn is_stream_marker(event: &HistoryEvent) -> bool {
    marker_of(event).is_some()
}

/// Decodes a `core_stream_append` marker event. Returns `None` for any other event, and an error
/// if the marker doesn't decode or holds a result this Worker can't deliver.
pub(crate) fn peeked_marker(event: &HistoryEvent) -> Option<Result<PeekedMarker, WFMachinesError>> {
    marker_of(event).map(|marker| decode_append(marker).map(PeekedMarker::Append))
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

/// The parts of a marker entry that [`check`] validates.
struct Entry<'a> {
    kind: &'static str,
    seq: u32,
    has_result: bool,
    failure: Option<&'a StreamFailure>,
}

fn decode_append(
    marker: &MarkerRecordedEventAttributes,
) -> Result<StreamAppendMarkerData, WFMachinesError> {
    let data: StreamAppendMarkerData = data(marker)?;
    check(data.appends.iter().map(|append| Entry {
        kind: "append",
        seq: append.seq,
        has_result: append.result.is_some(),
        failure: match &append.result {
            Some(stream_append_result::Result::Failure(failure)) => Some(failure),
            _ => None,
        },
    }))?;
    Ok(data)
}

fn check<'a>(entries: impl Iterator<Item = Entry<'a>> + Clone) -> Result<(), WFMachinesError> {
    if let Some(entry) = entries.clone().find(|entry| !entry.has_result) {
        return Err(bad(format!(
            "has no result of {} {}",
            entry.kind, entry.seq
        )));
    }
    // A call's failure is built from its reason, and a later Core version may record a reason
    // this one doesn't know.
    let mut failures = entries.filter_map(|entry| entry.failure);
    if let Some(failure) =
        failures.find(|failure| StreamErrorReason::from_str_name(&failure.reason).is_none())
    {
        return Err(bad(format!(
            "has a failure with the reason `{}`, which this Worker doesn't know",
            failure.reason
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{super::manager::recorded, *};
    use prost_types::Timestamp;
    use serde_json::{Value, json};
    use temporalio_common::protos::coresdk::external_data::{
        StreamAppendOffsets, StreamAppendOrigin,
    };
    use temporalio_streams::{AppendError, AppendReason};

    fn event(details: HashMap<String, Payloads>) -> HistoryEvent {
        HistoryEvent {
            attributes: Some(history_event::Attributes::MarkerRecordedEventAttributes(
                MarkerRecordedEventAttributes {
                    marker_name: STREAM_APPEND_MARKER_NAME.to_string(),
                    details,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    // History holds markers from earlier releases, so the JSON and its detail key must never
    // change.
    #[test]
    fn the_details_of_a_known_marker_never_change() {
        let offset = |at: u64| at.to_be_bytes().to_vec();
        let appended = stream_append_result::Result::Appended(StreamAppendOffsets {
            first_offset: offset(42),
            last_offset: offset(43),
        });
        let fenced = AppendError::operation(AppendReason::Fenced, "A later attempt wrote");
        let failed = stream_append_result::Result::Failure(recorded(&fenced));
        let entry = |seq, stream_id: &str, result| StreamAppendResult {
            seq,
            stream_id: stream_id.to_string(),
            store: "redis".to_string(),
            activation_index: 1,
            activation_sub_index: 0,
            result: Some(result),
        };
        let origin = StreamAppendOrigin {
            workflow_task_id: 3,
            started_event_id: 9,
            attempt: 2,
            started_time: Some(Timestamp {
                seconds: 1,
                nanos: 500,
            }),
        };
        let mut first = entry(3, "orders", appended);
        first.activation_sub_index = 2;
        let marker = StreamAppendMarkerData {
            pending_origin: Some(origin),
            appends: vec![first, entry(4, "audit", failed)],
        };

        let details = marker_details(&marker);
        let keys: Vec<&str> = details.keys().map(String::as_str).collect();
        assert_eq!(keys, ["data"]);
        let encoding = |name: &str| HashMap::from([("encoding".to_string(), name.into())]);
        let [data] = &details["data"].payloads[..] else {
            panic!("The data is one payload");
        };
        assert_eq!(data.metadata, encoding("json/plain"));
        let json = [
            r#"{"appends":[{"seq":3,"stream_id":"orders","store":"redis","activation_index":1,"#,
            r#""activation_sub_index":2,"#,
            r#""result":{"appended":{"first_offset":"AAAAAAAAACo=","#,
            r#""last_offset":"AAAAAAAAACs="}}},"#,
            r#"{"seq":4,"stream_id":"audit","store":"redis","activation_index":1,"#,
            r#""activation_sub_index":0,"#,
            r#""result":{"failure":{"reason":"STREAM_ERROR_REASON_FENCED","#,
            r#""message":"A later attempt wrote"}}}],"#,
            r#""pending_origin":{"workflow_task_id":3,"started_event_id":9,"attempt":2,"#,
            r#""started_time":{"seconds":1,"nanos":500}}}"#,
        ];
        assert_eq!(std::str::from_utf8(&data.data).unwrap(), json.concat());
        let decoded = peeked_marker(&event(details)).unwrap().unwrap();
        assert_eq!(decoded, PeekedMarker::Append(marker));
    }

    // A later Core version may record a result this one can't deliver. That must fail the
    // Workflow Task rather than panic the Worker or count as nondeterminism.
    #[test]
    fn a_marker_that_this_core_cannot_deliver_fails_the_task() {
        let fatal = |result: Value| {
            let entry = json!({
                "seq": 99, "stream_id": "s", "store": "mem", "activation_index": 0,
                "activation_sub_index": 0, "result": result,
            });
            let data = json(&json!({"appends": [entry]}));
            let details = HashMap::from([("data".to_string(), data.into())]);
            match peeked_marker(&event(details)) {
                Some(Err(WFMachinesError::Fatal(message))) => message,
                other => panic!("expected a fatal marker error, got {other:?}"),
            }
        };
        assert!(fatal(json!({"later": {}})).starts_with("The Stream marker doesn't decode:"));
        assert_eq!(
            fatal(Value::Null),
            "The Stream marker has no result of append 99"
        );
        assert_eq!(
            fatal(json!({"failure": {"reason": "FUTURE", "message": "unknown"}})),
            "The Stream marker has a failure with the reason `FUTURE`, which this Worker \
             doesn't know"
        );
    }
}
