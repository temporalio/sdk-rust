//! Encodes and decodes `core_stream_flush` markers. A marker records the result of one
//! `FlushStream`, or, with `seq` 0, the watermark of one Stream at a Workflow Task completion.
//! History keeps each marker, so later Core versions must still decode the JSON that this version
//! writes.
//!
//! A marker needs `seq`, `stream_id`, `store`, `activation_index`, `activation_sub_index`, `result`
//! and `appended_through`. `refusals`, `count`, `seq_hash` and any field added later are optional.
//! Replay checks an optional field only in a marker that has it.

use super::failure_of;
use crate::worker::workflow::WFMachinesError;
use std::collections::HashMap;
use temporalio_common::protos::{
    constants::STREAM_FLUSH_MARKER_NAME,
    coresdk::{
        AsJsonPayloadExt, FromJsonPayloadExt,
        external_data::{StreamFlushMarkerData, stream_flush_marker_data},
        workflow_activation::{ResolveStreamFlush, StreamFlushed, resolve_stream_flush},
    },
    temporal::api::{
        command::v1::RecordMarkerCommandAttributes,
        common::v1::Payloads,
        history::v1::{HistoryEvent, MarkerRecordedEventAttributes, history_event},
    },
};
use temporalio_streams::proto::StreamErrorReason;

/// Must not change, because History holds markers written by earlier releases.
const MARKER_DATA_KEY: &str = "data";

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

/// Builds the marker command that records `data`.
pub(crate) fn record_marker(data: &StreamFlushMarkerData) -> RecordMarkerCommandAttributes {
    RecordMarkerCommandAttributes {
        marker_name: STREAM_FLUSH_MARKER_NAME.to_owned(),
        details: marker_details(data),
        ..Default::default()
    }
}

pub(crate) fn marker_details(data: &StreamFlushMarkerData) -> HashMap<String, Payloads> {
    // Marker data contains no maps, so serializing can't fail.
    let data = data
        .as_json_payload()
        .expect("The data of a Stream marker has a JSON form");
    HashMap::from([(MARKER_DATA_KEY.to_string(), data.into())])
}

/// Decodes a Stream marker event. Returns `None` for any other event, and an error if the marker
/// doesn't decode or holds a result this Worker can't deliver.
pub(crate) fn peeked_marker(
    event: &HistoryEvent,
) -> Option<Result<StreamFlushMarkerData, WFMachinesError>> {
    match event.attributes.as_ref()? {
        history_event::Attributes::MarkerRecordedEventAttributes(marker)
            if marker.marker_name == STREAM_FLUSH_MARKER_NAME =>
        {
            Some(decode(marker))
        }
        _ => None,
    }
}

/// Hashes the `seq` of each append that a marker counts, in issue order. It uses 64-bit FNV-1a over
/// the little-endian bytes of each `seq`, and returns the hash with the most significant byte
/// first. History keeps the hash, so the algorithm can't change.
pub(crate) fn seq_hash(seqs: impl IntoIterator<Item = u32>) -> [u8; 8] {
    let bytes = seqs.into_iter().flat_map(u32::to_le_bytes);
    let hash = bytes.fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    hash.to_be_bytes()
}

fn bad(why: String) -> WFMachinesError {
    WFMachinesError::Fatal(format!("The Stream marker {why}"))
}

fn decode(
    marker: &MarkerRecordedEventAttributes,
) -> Result<StreamFlushMarkerData, WFMachinesError> {
    let payload = marker
        .details
        .get(MARKER_DATA_KEY)
        .and_then(|payloads| payloads.payloads.first())
        .ok_or_else(|| bad("has no data".to_string()))?;
    let data = StreamFlushMarkerData::from_json_payload(payload)
        .map_err(|error| bad(format!("doesn't decode: {error}")))?;
    let failed = match &data.result {
        None => return Err(bad(format!("has no result of flush {}", data.seq))),
        Some(stream_flush_marker_data::Result::Failure(failure)) => Some(failure),
        Some(stream_flush_marker_data::Result::Flushed(_)) => None,
    };
    let hash_size = data.seq_hash.len();
    if hash_size != 0 && hash_size != 8 {
        return Err(bad(format!("has a `seq_hash` of {hash_size} bytes")));
    }
    let refused = data
        .refusals
        .iter()
        .filter_map(|refusal| refusal.failure.as_ref());
    // A failure is built from its reason, and a later Core version may record a reason this one
    // doesn't know.
    let unknown = failed
        .into_iter()
        .chain(refused)
        .find(|failure| StreamErrorReason::from_str_name(&failure.reason).is_none());
    if let Some(failure) = unknown {
        return Err(bad(format!(
            "has a failure with the reason `{}`, which this Worker doesn't know",
            failure.reason
        )));
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::{super::recorded, *};
    use serde_json::{Value, json};
    use temporalio_common::protos::coresdk::external_data::{StreamFlushOffset, StreamRefusal};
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

    fn decoded(data: Value) -> Result<StreamFlushMarkerData, WFMachinesError> {
        let payload = data.as_json_payload().unwrap();
        let details = HashMap::from([(MARKER_DATA_KEY.to_string(), payload.into())]);
        peeked_marker(&event(STREAM_FLUSH_MARKER_NAME, details)).unwrap()
    }

    /// The JSON of the one detail of `marker`, which must be under the `data` key.
    fn json_of(marker: &StreamFlushMarkerData) -> String {
        let details = marker_details(marker);
        let keys: Vec<&str> = details.keys().map(String::as_str).collect();
        assert_eq!(keys, ["data"]);
        let [data] = &details["data"].payloads[..] else {
            panic!("The data is one payload");
        };
        let encoding = HashMap::from([("encoding".to_string(), b"json/plain".to_vec())]);
        assert_eq!(data.metadata, encoding);
        let decoded = peeked_marker(&event(STREAM_FLUSH_MARKER_NAME, details.clone()));
        assert_eq!(decoded.unwrap().unwrap(), *marker);
        String::from_utf8(data.data.clone()).unwrap()
    }

    // History holds markers from earlier releases, so the JSON, its detail key and the `seq` hash
    // must not change.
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
            refusals: vec![],
            count: Some(2),
            seq_hash: seq_hash([5, 7]).to_vec(),
        };
        let made_by_core = StreamFlushMarkerData {
            activation_index: 0,
            activation_sub_index: 0,
            count: Some(1),
            seq_hash: seq_hash([7]).to_vec(),
            refusals: vec![StreamRefusal {
                seq: 5,
                failure: Some(recorded(&fenced)),
            }],
            ..flush(0, "orders", flushed.clone())
        };
        let cases = [
            (
                flush(3, "orders", flushed),
                concat!(
                    r#"{"seq":3,"stream_id":"orders","store":"redis","activation_index":1,"#,
                    r#""activation_sub_index":2,"appended_through":7,"count":2,"#,
                    r#""seq_hash":"bbzJP0zl7xc=","result":{"#,
                    r#""flushed":{"last_offset":"AAAAAAAAACs="}}}"#,
                ),
            ),
            (
                flush(4, "audit", failed),
                concat!(
                    r#"{"seq":4,"stream_id":"audit","store":"redis","activation_index":1,"#,
                    r#""activation_sub_index":2,"appended_through":7,"count":2,"#,
                    r#""seq_hash":"bbzJP0zl7xc=","result":{"#,
                    r#""failure":{"reason":"STREAM_ERROR_REASON_FENCED","#,
                    r#""message":"A later attempt wrote"}}}"#,
                ),
            ),
            (
                made_by_core,
                concat!(
                    r#"{"seq":0,"stream_id":"orders","store":"redis","activation_index":0,"#,
                    r#""activation_sub_index":0,"appended_through":7,"refusals":[{"seq":5,"#,
                    r#""failure":{"reason":"STREAM_ERROR_REASON_FENCED","#,
                    r#""message":"A later attempt wrote"}}],"count":1,"#,
                    r#""seq_hash":"bTVyZpss3kI=","result":{"flushed":{"#,
                    r#""last_offset":"AAAAAAAAACs="}}}"#,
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
        let fatal_with = |seq: u32, result: Value, refusals: Value| {
            let data = json!({
                "seq": seq, "stream_id": "s", "store": "mem", "activation_index": 0,
                "activation_sub_index": 0, "result": result, "appended_through": 0,
                "refusals": refusals,
            });
            match decoded(data) {
                Err(WFMachinesError::Fatal(message)) => message,
                other => panic!("expected a fatal marker error, received {other:?}"),
            }
        };
        let fatal = |seq, result| fatal_with(seq, result, json!([]));
        assert!(fatal(99, json!({"later": {}})).starts_with("The Stream marker doesn't decode:"));
        assert_eq!(
            fatal(99, Value::Null),
            "The Stream marker has no result of flush 99"
        );
        assert_eq!(
            fatal(
                99,
                json!({"failure": {"reason": "FUTURE", "message": "unknown"}})
            ),
            "The Stream marker has a failure with the reason `FUTURE`, which this Worker \
             doesn't know"
        );
        let flushed = json!({"flushed": {"last_offset": ""}});
        let refused = json!([{"seq": 1, "failure": {"reason": "FUTURE", "message": "x"}}]);
        assert_eq!(
            fatal_with(0, flushed.clone(), refused),
            "The Stream marker has a failure with the reason `FUTURE`, which this Worker \
             doesn't know"
        );
        let short_hash = json!({
            "seq": 0, "stream_id": "s", "store": "mem", "activation_index": 0,
            "activation_sub_index": 0, "result": flushed, "appended_through": 0,
            "seq_hash": "AAEC",
        });
        let Err(WFMachinesError::Fatal(message)) = decoded(short_hash) else {
            panic!("A `seq_hash` of 3 bytes decoded");
        };
        assert_eq!(message, "The Stream marker has a `seq_hash` of 3 bytes");
    }

    #[test]
    fn a_marker_decodes_without_the_fields_that_replay_can_do_without() {
        let data = json!({
            "seq": 1, "stream_id": "s", "store": "mem", "activation_index": 0,
            "activation_sub_index": 0, "result": {"flushed": {"last_offset": ""}},
            "appended_through": 1,
        });
        let flushed = stream_flush_marker_data::Result::Flushed(StreamFlushOffset::default());
        let expected = StreamFlushMarkerData {
            seq: 1,
            stream_id: "s".to_string(),
            store: "mem".to_string(),
            result: Some(flushed),
            appended_through: 1,
            ..Default::default()
        };
        assert_eq!(decoded(data).unwrap(), expected);
    }
}
