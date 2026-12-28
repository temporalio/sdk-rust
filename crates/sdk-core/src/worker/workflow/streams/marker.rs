//! Encodes and decodes the Stream markers, which are `core_stream_flush` and `core_stream_read`.
//!
//! A `core_stream_flush` marker records one of two things:
//!
//! - The result of one `FlushStream`.
//! - With `seq` 0, the watermark of one Stream at a Workflow Task completion.
//!
//! A `core_stream_read` marker records what a Workflow Task delivered to the subscriptions of the
//! run.
//!
//! History keeps each marker, so later Core versions must still decode the JSON that this version
//! writes.
//!
//! A `core_stream_flush` marker needs all the fields of this version. A field that a later version
//! adds must be optional, because the markers of this version don't have it.

use crate::worker::workflow::WFMachinesError;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use temporalio_common::protos::{
    constants::{STREAM_FLUSH_MARKER_NAME, STREAM_READ_MARKER_NAME},
    coresdk::{
        AsJsonPayloadExt, FromJsonPayloadExt,
        external_data::{
            StreamFailure, StreamFlushMarkerData, StreamReadMarkerData, stream_flush_marker_data,
            stream_read_delivery,
        },
        workflow_activation::{
            ResolveStreamFlush, StreamFlushFailure, StreamFlushed, StreamReadFailure,
            resolve_stream_flush,
        },
    },
    temporal::api::{
        command::v1::RecordMarkerCommandAttributes,
        common::v1::{Payload, Payloads},
        history::v1::{HistoryEvent, MarkerRecordedEventAttributes, history_event},
    },
};
use temporalio_streams::proto::{StreamErrorReason, StreamRecord};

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
            resolve_stream_flush::Status::Failed(StreamFlushFailure {
                reason: reason_of(failure).into(),
                message: failure.message.clone(),
            })
        }
    });
    ResolveStreamFlush {
        seq: data.seq,
        status,
    }
}

/// Builds the failure of a read that Workflow code receives.
pub(crate) fn read_failure(failure: &StreamFailure) -> StreamReadFailure {
    StreamReadFailure {
        reason: reason_of(failure).into(),
        message: failure.message.clone(),
    }
}

fn reason_of(failure: &StreamFailure) -> StreamErrorReason {
    StreamErrorReason::from_str_name(&failure.reason)
        .expect("The decode of a marker checks the reason of each failure")
}

/// Builds the marker command that records `data`.
pub(crate) fn record_marker(data: &StreamFlushMarkerData) -> RecordMarkerCommandAttributes {
    RecordMarkerCommandAttributes {
        marker_name: STREAM_FLUSH_MARKER_NAME.to_owned(),
        details: marker_details(data),
        ..Default::default()
    }
}

/// Builds the marker command that records what a Workflow Task delivered.
pub(crate) fn record_read_marker(data: &StreamReadMarkerData) -> RecordMarkerCommandAttributes {
    RecordMarkerCommandAttributes {
        marker_name: STREAM_READ_MARKER_NAME.to_owned(),
        details: marker_details(data),
        ..Default::default()
    }
}

fn marker_details(data: &impl Serialize) -> HashMap<String, Payloads> {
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

/// Decodes a `core_stream_read` marker event. Returns `None` for any other event, and an error if
/// the marker doesn't decode or has a result that this Worker can't deliver.
pub(crate) fn peeked_read_marker(
    event: &HistoryEvent,
) -> Option<Result<StreamReadMarkerData, WFMachinesError>> {
    match event.attributes.as_ref()? {
        history_event::Attributes::MarkerRecordedEventAttributes(marker)
            if marker.marker_name == STREAM_READ_MARKER_NAME =>
        {
            Some(decode_reads(marker))
        }
        _ => None,
    }
}

/// The hash of the Records that one Workflow Task delivered to a subscription.
///
/// The proto doc of `StreamReadEntry.hash` has the layout. History keeps the hash, so a change of
/// the layout needs a new version.
#[derive(Clone, Default)]
pub(crate) struct RecordHash(Option<Sha256>);

impl RecordHash {
    const VERSION: u8 = 1;
    /// The size of the hash without its version.
    const BYTES: usize = 16;

    pub(crate) fn add(&mut self, record: &StreamRecord) {
        // The Producer stays out of the hash. The proto doc of `StreamReadEntry.hash` says why.
        let empty = Payload::default();
        let body = record.body.as_ref().unwrap_or(&empty);
        // The metadata has no fixed order, so sort it by key. A `str` sorts by its UTF-8 bytes.
        let metadata = body.metadata.iter();
        let metadata: BTreeMap<_, _> = metadata.map(|(key, value)| (&key[..], value)).collect();
        self.add_bytes(&record.offset);
        self.add_number(metadata.len());
        for (key, value) in metadata {
            self.add_bytes(key.as_bytes());
            self.add_bytes(value);
        }
        self.add_bytes(&body.data);
        self.add_number(body.external_payloads.len());
        for payload in &body.external_payloads {
            let size = payload.size_bytes.to_be_bytes();
            self.0.get_or_insert_default().update(size);
        }
    }

    fn add_bytes(&mut self, bytes: &[u8]) {
        self.add_number(bytes.len());
        self.0.get_or_insert_default().update(bytes);
    }

    fn add_number(&mut self, number: usize) {
        // Truncating a size over 4 GiB is safe, because the hash still has all of the bytes.
        let number = (number as u32).to_be_bytes();
        self.0.get_or_insert_default().update(number);
    }

    /// Returns the hash with its version, or nothing if there was no Record.
    pub(crate) fn finish(self) -> Vec<u8> {
        let Some(hash) = self.0 else {
            return vec![];
        };
        let hash = hash.finalize();
        [&[Self::VERSION], &hash[..Self::BYTES]].concat()
    }
}

/// Hashes the `seq` and the number of Records of each append that a marker counts, in issue order.
///
/// It uses 64-bit FNV-1a over the little-endian bytes of both numbers, and returns the hash with
/// the most significant byte first. History keeps the hash, so the algorithm can't change.
pub(crate) fn append_hash(appends: impl IntoIterator<Item = (u32, u32)>) -> [u8; 8] {
    let numbers = appends
        .into_iter()
        .flat_map(|(seq, records)| [seq, records]);
    let bytes = numbers.flat_map(u32::to_le_bytes);
    let hash = bytes.fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    hash.to_be_bytes()
}

fn bad(why: String) -> WFMachinesError {
    WFMachinesError::Fatal(format!("The Stream marker {why}"))
}

fn data_of<T: FromJsonPayloadExt>(
    marker: &MarkerRecordedEventAttributes,
) -> Result<T, WFMachinesError> {
    let payload = marker
        .details
        .get(MARKER_DATA_KEY)
        .and_then(|payloads| payloads.payloads.first())
        .ok_or_else(|| bad("has no data".to_string()))?;
    T::from_json_payload(payload).map_err(|error| bad(format!("doesn't decode: {error}")))
}

/// Fails if this Worker doesn't know the reason of `failure`.
///
/// Core builds a failure from its reason, and a later Core version may record a reason that this
/// one doesn't know.
fn check_reason(failure: &StreamFailure) -> Result<(), WFMachinesError> {
    if StreamErrorReason::from_str_name(&failure.reason).is_none() {
        return Err(bad(format!(
            "has a failure with the reason `{}`, which this Worker doesn't know",
            failure.reason
        )));
    }
    Ok(())
}

fn decode_reads(
    marker: &MarkerRecordedEventAttributes,
) -> Result<StreamReadMarkerData, WFMachinesError> {
    let data: StreamReadMarkerData = data_of(marker)?;
    for entry in &data.subscriptions {
        let version = entry.hash.first();
        if let Some(version) = version.filter(|version| **version != RecordHash::VERSION) {
            return Err(bad(format!(
                "has a hash of version {version}, which this Worker doesn't know"
            )));
        }
        for delivery in &entry.deliveries {
            match &delivery.result {
                Some(stream_read_delivery::Result::Failure(failure)) => check_reason(failure)?,
                // The replay reads no Records for an entry with no hash, so it would panic when it
                // takes them.
                Some(stream_read_delivery::Result::Records(_)) if version.is_none() => {
                    return Err(bad("has Records with no hash".to_string()));
                }
                _ => {}
            }
        }
    }
    Ok(data)
}

fn decode(
    marker: &MarkerRecordedEventAttributes,
) -> Result<StreamFlushMarkerData, WFMachinesError> {
    let data: StreamFlushMarkerData = data_of(marker)?;
    let failed = match &data.result {
        None => return Err(bad(format!("has no result of flush {}", data.seq))),
        Some(stream_flush_marker_data::Result::Failure(failure)) => Some(failure),
        Some(stream_flush_marker_data::Result::Flushed(_)) => None,
    };
    let hash_size = data.append_hash.len();
    if hash_size != 8 {
        return Err(bad(format!("has an `append_hash` of {hash_size} bytes")));
    }
    if let Some(failure) = failed {
        check_reason(failure)?;
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::{super::recorded, *};
    use serde_json::json;
    use temporalio_common::protos::{
        coresdk::external_data::{
            StreamFlushOffset, StreamReadBackoffData, StreamReadDelivery, StreamReadEntry,
        },
        temporal::api::common::v1::payload::ExternalPayloadDetails,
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

    // Checks the exact JSON of a marker, its detail key and the append hash. History holds markers
    // from earlier releases, so none of the three can change.
    //
    // An integration test can't catch such a change. It encodes and decodes a marker with the same
    // type, so it still passes after a change of that type.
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
            result: Some(result),
            appended_through: 7,
            count: 2,
            append_hash: append_hash([(5, 1), (7, 2)]).to_vec(),
        };
        let made_by_core = StreamFlushMarkerData {
            activation_index: 0,
            count: 1,
            append_hash: append_hash([(7, 2)]).to_vec(),
            ..flush(0, "orders", flushed.clone())
        };
        let cases = [
            (
                flush(3, "orders", flushed),
                concat!(
                    r#"{"seq":3,"stream_id":"orders","store":"redis","activation_index":1,"#,
                    r#""appended_through":7,"count":2,"#,
                    r#""append_hash":"TV3BjealHVQ=","result":{"#,
                    r#""flushed":{"last_offset":"AAAAAAAAACs="}}}"#,
                ),
            ),
            (
                flush(4, "audit", failed),
                concat!(
                    r#"{"seq":4,"stream_id":"audit","store":"redis","activation_index":1,"#,
                    r#""appended_through":7,"count":2,"#,
                    r#""append_hash":"TV3BjealHVQ=","result":{"#,
                    r#""failure":{"reason":"STREAM_ERROR_REASON_FENCED","#,
                    r#""message":"A later attempt wrote"}}}"#,
                ),
            ),
            (
                made_by_core,
                concat!(
                    r#"{"seq":0,"stream_id":"orders","store":"redis","activation_index":0,"#,
                    r#""appended_through":7,"count":1,"#,
                    r#""append_hash":"C+JLBlrg4kA=","result":{"flushed":{"#,
                    r#""last_offset":"AAAAAAAAACs="}}}"#,
                ),
            ),
        ];
        for (marker, json) in cases {
            assert_eq!(json_of(&marker), json);
        }
    }

    // Checks the exact JSON of a read marker and the hash of its Records. History keeps both, so
    // they can't change. The hash comes from a separate program that follows the doc of
    // `StreamReadEntry.hash`.
    #[test]
    fn the_details_of_a_known_read_marker_never_change() {
        let record = |offset: &[u8], metadata: &[(&str, &[u8])], data: &[u8], external: &[_]| {
            let metadata = metadata.iter();
            let body = Payload {
                metadata: metadata
                    .map(|(key, value)| (key.to_string(), value.to_vec()))
                    .collect(),
                data: data.to_vec(),
                external_payloads: external.to_vec(),
            };
            StreamRecord {
                offset: offset.to_vec(),
                body: Some(body),
                ..Default::default()
            }
        };
        let metadata: [(&str, &[u8]); 2] = [("messageType", b"T"), ("encoding", b"json/plain")];
        let mut hash = RecordHash::default();
        hash.add(&record(&[0, 1], &metadata, b"1", &[]));
        let external = ExternalPayloadDetails {
            size_bytes: 5_000_000_000,
        };
        hash.add(&record(&[255], &[], b"", &[external]));
        let time = prost_types::Timestamp {
            seconds: 1_700_000_000,
            nanos: 500_000_000,
        };
        let delivery = |activation_index, result| StreamReadDelivery {
            activation_index,
            time: Some(time),
            result: Some(result),
        };
        let down = StreamFailure {
            reason: "STREAM_ERROR_REASON_STORE_UNAVAILABLE".to_string(),
            message: "down".to_string(),
        };
        let expired = StreamFailure {
            reason: "STREAM_ERROR_REASON_EXPIRED".to_string(),
            message: "gone".to_string(),
        };
        let backoff = StreamReadBackoffData {
            duration: Some(prost_types::Duration {
                seconds: 10,
                nanos: 0,
            }),
            cause: Some(down),
        };
        let marker = StreamReadMarkerData {
            subscriptions: vec![StreamReadEntry {
                seq: 1,
                stream_id: "orders".to_string(),
                store: "redis".to_string(),
                after_offset: vec![0, 0],
                deliveries: vec![
                    delivery(1, stream_read_delivery::Result::Records(2)),
                    delivery(2, stream_read_delivery::Result::Backoff(backoff)),
                    delivery(4, stream_read_delivery::Result::Failure(expired)),
                ],
                hash: hash.finish(),
            }],
            suggest_continue_as_new: true,
        };

        let details = record_read_marker(&marker).details;
        let decoded = peeked_read_marker(&event(STREAM_READ_MARKER_NAME, details.clone()));
        assert_eq!(decoded.unwrap().unwrap(), marker);
        assert_eq!(
            str::from_utf8(&details["data"].payloads[0].data).unwrap(),
            concat!(
                r#"{"subscriptions":[{"seq":1,"stream_id":"orders","store":"redis","#,
                r#""after_offset":"AAA=","deliveries":["#,
                r#"{"activation_index":1,"time":{"seconds":1700000000,"nanos":500000000},"#,
                r#""result":{"records":2}},"#,
                r#"{"activation_index":2,"time":{"seconds":1700000000,"nanos":500000000},"#,
                r#""result":{"backoff":{"duration":{"seconds":10,"nanos":0},"cause":{"#,
                r#""reason":"STREAM_ERROR_REASON_STORE_UNAVAILABLE","message":"down"}}}},"#,
                r#"{"activation_index":4,"time":{"seconds":1700000000,"nanos":500000000},"#,
                r#""result":{"failure":{"reason":"STREAM_ERROR_REASON_EXPIRED","#,
                r#""message":"gone"}}}],"hash":"Accdn8jb3DlehMdumpdvO9s="}],"#,
                r#""suggest_continue_as_new":true}"#,
            )
        );
    }

    // Checks that a marker with a failure reason this Core doesn't know fails the Workflow Task. A
    // later Core version may record such a marker. It must not panic the Worker, and it isn't
    // nondeterminism.
    //
    // No Core records such a marker yet, so an integration test can't have one in its History.
    #[test]
    fn a_marker_that_this_core_cannot_deliver_fails_the_task() {
        let data = json!({
            "seq": 99, "stream_id": "s", "store": "mem", "activation_index": 0,
            "result": {"failure": {"reason": "FUTURE", "message": "unknown"}},
            "appended_through": 0, "count": 0, "append_hash": "AAAAAAAAAAA=",
        });
        let payload = data.as_json_payload().unwrap();
        let details = HashMap::from([(MARKER_DATA_KEY.to_string(), payload.into())]);
        let decoded = peeked_marker(&event(STREAM_FLUSH_MARKER_NAME, details)).unwrap();
        let Err(WFMachinesError::Fatal(message)) = decoded else {
            panic!("expected a fatal marker error, received {decoded:?}");
        };
        assert_eq!(
            message,
            "The Stream marker has a failure with the reason `FUTURE`, which this Worker doesn't \
             know"
        );
    }
}
