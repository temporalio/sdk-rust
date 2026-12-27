use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, Kind, MessageDescriptor};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, error::Error, sync::LazyLock};
use temporalio_protos::temporal::api::history::v1::History;

const PAYLOAD: &str = "temporal.api.common.v1.Payload";
const MARKER: &str = "temporal.api.history.v1.MarkerRecordedEventAttributes";
const SDK_METADATA: &str = "temporal.api.sdk.v1.WorkflowTaskCompletedMetadata";
const WORKER_VERSION_STAMP: &str = "temporal.api.common.v1.WorkerVersionStamp";
const APPLICATION_DATA: &str = "<application-payload>";
const POLICY_VERSION: u32 = 1;

static HISTORY: LazyLock<MessageDescriptor> = LazyLock::new(|| {
    DescriptorPool::decode(
        include_bytes!(concat!(env!("OUT_DIR"), "/history-descriptors.bin")).as_slice(),
    )
    .expect("valid Temporal descriptors")
    .get_message_by_name("temporal.api.history.v1.History")
    .expect("Temporal History descriptor")
});

fn identifier(field: &str, parent: &str) -> Option<&'static str> {
    match field {
        "workflowId" => Some("workflow"),
        key if key == "runId" || key.ends_with("RunId") => Some("run"),
        "name" | "normalName" if parent == "taskQueue" => Some("queue"),
        key if key == "namespaceId" || key.ends_with("NamespaceId") => Some("namespace"),
        "requestId" => Some("request"),
        _ => None,
    }
}

#[derive(Clone, Copy, Default)]
struct Position<'a> {
    field: &'a str,
    parent: &'a str,
    depth: usize,
}

impl Position<'_> {
    fn child<'a>(&'a self, field: &'a str) -> Position<'a> {
        Position {
            field,
            parent: self.field,
            depth: self.depth + 1,
        }
    }

    fn incidental(self, key: &str) -> bool {
        match key {
            "identity" => true,
            "eventTime" | "taskId" => self.depth == 1 && self.field == "events",
            "firstWorkflowTaskBackoff" => self.field == "workflowExecutionStartedEventAttributes",
            // This ID addresses the parent's history, not an event the child replays.
            "parentInitiatedEventId" => self.field == "workflowExecutionStartedEventAttributes",
            "createTime" | "expireTime" => {
                self.field == "points" && self.parent == "prevAutoResetPoints"
            }
            "historySizeBytes" => self.field == "workflowTaskStartedEventAttributes",
            _ => false,
        }
    }
}

#[derive(Default)]
struct Comparison {
    identifiers: HashMap<&'static str, HashMap<String, usize>>,
}

impl Comparison {
    fn normalize(
        &mut self,
        value: &mut Value,
        message: &MessageDescriptor,
        position: Position<'_>,
        operational: bool,
        control: bool,
    ) {
        match value {
            Value::Array(items) => {
                for item in items {
                    self.normalize(item, message, position, operational, control);
                }
            }
            Value::Object(fields) if message.full_name() == PAYLOAD => {
                normalize_payload(fields, control)
            }
            Value::Object(fields) if !message.full_name().starts_with("google.protobuf.") => {
                self.normalize_message(fields, message, position, operational, control);
            }
            _ => {}
        }
    }

    fn normalize_message(
        &mut self,
        fields: &mut Map<String, Value>,
        message: &MessageDescriptor,
        position: Position<'_>,
        operational: bool,
        control: bool,
    ) {
        let marker = message.full_name() == MARKER;
        let local_activity = marker
            && fields.get("markerName").and_then(Value::as_str) == Some("core_local_activity");
        fields.retain(|key, child| {
            let Some(field) = message.get_field_by_json_name(key) else {
                return true;
            };
            if operational && !field.is_map() && position.incidental(key) {
                return false;
            }
            match field.kind() {
                Kind::Message(entry) if field.is_map() => {
                    if let Kind::Message(value) = entry.map_entry_value_field().kind()
                        && let Some(entries) = child.as_object_mut()
                    {
                        for (name, entry) in entries {
                            let control = control
                                || (marker
                                    && key == "details"
                                    && !(local_activity && name == "result"));
                            // Map keys are application keys, not schema fields.
                            self.normalize(entry, &value, Position::default(), false, control);
                        }
                    }
                }
                Kind::Message(nested) => {
                    self.normalize(child, &nested, position.child(key), operational, control)
                }
                _ if operational => {
                    if let Some(kind) = identifier(key, position.field)
                        && let Some(text) = child.as_str().filter(|s| !s.is_empty())
                    {
                        let symbols = self.identifiers.entry(kind).or_default();
                        let next = symbols.len();
                        let symbol = symbols.entry(text.to_owned()).or_insert(next);
                        *child = Value::from(format!("<{kind}-{symbol}>"));
                    }
                    if message.full_name() == SDK_METADATA
                        && matches!(key.as_str(), "coreUsedFlags" | "langUsedFlags")
                        && let Some(flags) = child.as_array_mut()
                        && flags.iter().all(|flag| flag.as_u64().is_some())
                    {
                        flags.sort_by_key(Value::as_u64);
                    }
                }
                _ => {}
            }
            true
        });

        if message.full_name() == SDK_METADATA {
            fields.remove("sdkVersion");
        }
        if operational && message.full_name() == WORKER_VERSION_STAMP {
            fields.remove("buildId");
        }
    }
}

fn normalize_payload(fields: &mut Map<String, Value>, control: bool) {
    match fields.get_mut("externalPayloads") {
        Some(Value::Array(claims)) if control || !claims.is_empty() => {
            for claim in claims {
                if let Some(claim) = claim.as_object_mut() {
                    claim.remove("sizeBytes");
                }
            }
        }
        Some(Value::Array(_)) | None if !control => {
            fields.remove("externalPayloads");
            fields
                .entry("metadata")
                .or_insert_with(|| Value::Object(Map::new()));
            fields.insert("data".into(), Value::from(APPLICATION_DATA));
        }
        _ => {}
    }
}

fn history_events(history: &Value) -> Result<&[Value], &'static str> {
    let events = history
        .get("events")
        .and_then(Value::as_array)
        .ok_or("expected a History object with an events array")?;
    if !events.iter().all(Value::is_object) {
        return Err("expected every history event to be an object");
    }
    Ok(events)
}

fn changed_recorded_field(recorded: &Value, round_trip: &Value) -> Option<String> {
    match (recorded, round_trip) {
        (Value::Object(recorded), Value::Object(round_trip)) => {
            recorded.iter().find_map(|(key, value)| {
                round_trip
                    .get(key)
                    .map_or_else(
                        || Some(String::new()),
                        |other| changed_recorded_field(value, other),
                    )
                    .map(|path| format!("/{}{path}", key.replace('~', "~0").replace('/', "~1")))
            })
        }
        (Value::Array(recorded), Value::Array(round_trip))
            if recorded.len() == round_trip.len() =>
        {
            recorded
                .iter()
                .zip(round_trip)
                .enumerate()
                .find_map(|(i, (value, other))| {
                    changed_recorded_field(value, other).map(|path| format!("/{i}{path}"))
                })
        }
        _ => (recorded != round_trip).then(String::new),
    }
}

fn normalize_history(mut history: Value) -> Result<Value, Box<dyn Error>> {
    if history_events(&history)?
        .iter()
        .any(|event| event.get("event_id").is_some() || event.get("attributes").is_some())
    {
        let native: History = serde_json::from_value(history.clone())?;
        // New default fields are fine; losing or changing recorded fields is not.
        if let Some(path) = changed_recorded_field(&history, &serde_json::to_value(&native)?) {
            return Err(format!(
                "converting native Rust history would lose or change a recorded field at {path}"
            )
            .into());
        }
        let protobuf = DynamicMessage::decode(HISTORY.clone(), native.encode_to_vec().as_slice())?;
        history = serde_json::to_value(protobuf)?;
    }
    // Symbol assignment must not depend on the input's object key order,
    // even if another workspace crate enables serde_json's preserve_order.
    history.sort_all_objects();
    let mut comparison = Comparison::default();
    comparison.normalize(&mut history, &HISTORY, Position::default(), true, false);
    // Object ordering is incidental, including inside opaque application maps.
    history.sort_all_objects();
    Ok(history)
}

pub(super) fn fingerprint(history: Value) -> Result<String, Box<dyn Error>> {
    let canonical = serde_json::to_vec(&normalize_history(history)?)?;
    Ok(format!(
        "core-v{POLICY_VERSION}:{:x}",
        Sha256::digest(canonical)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn key(history: &Value) -> String {
        fingerprint(history.clone()).unwrap()
    }

    #[test]
    fn operational_fields_do_not_hide_event_order_or_id_relationships() {
        let history = json!({"events": [
            {"eventId":"1","eventTime":"2024-01-01T00:00:00Z","taskId":"100",
             "workflowExecutionStartedEventAttributes":{
                 "firstExecutionRunId":"run-a","originalExecutionRunId":"run-a",
                 "taskQueue":{"name":"queue-a","normalName":"queue-a"},
                 "firstWorkflowTaskBackoff":"3s"}},
            {"eventId":"2","timerStartedEventAttributes":{"startToFireTimeout":"10s"}}
        ]});
        let mut changed = history.clone();
        changed["events"][0]["eventTime"] = json!("2025-01-01T00:00:00Z");
        changed["events"][0]["taskId"] = json!("999");
        let attrs = &mut changed["events"][0]["workflowExecutionStartedEventAttributes"];
        attrs["firstExecutionRunId"] = json!("run-b");
        attrs["originalExecutionRunId"] = json!("run-b");
        attrs["firstWorkflowTaskBackoff"] = json!("5s");
        attrs["taskQueue"] = json!({"name":"queue-b","normalName":"queue-b"});
        assert_eq!(key(&history), key(&changed));
        let mut broken_relationship = changed.clone();
        broken_relationship["events"][0]["workflowExecutionStartedEventAttributes"]["originalExecutionRunId"] =
            json!("run-c");
        assert_ne!(key(&history), key(&broken_relationship));
        let mut changed_duration = changed.clone();
        changed_duration["events"][1]["timerStartedEventAttributes"]["startToFireTimeout"] =
            json!("20s");
        assert_ne!(key(&history), key(&changed_duration));
        changed["events"].as_array_mut().unwrap().swap(0, 1);
        assert_ne!(key(&history), key(&changed));
    }

    #[test]
    fn ignores_the_foreign_parent_event_id_but_not_child_event_references() {
        let history = |parent_event, started_event| {
            json!({"events":[
                {"workflowExecutionStartedEventAttributes":{
                    "parentWorkflowExecution":{"workflowId":"parent","runId":"parent-run"},
                    "parentInitiatedEventId":parent_event
                }},
                {"timerFiredEventAttributes":{"startedEventId":started_event}}
            ]})
        };
        assert_eq!(key(&history("20", "4")), key(&history("30", "4")));
        assert_ne!(key(&history("20", "4")), key(&history("20", "5")));
    }

    #[test]
    fn ignores_legacy_build_ids_without_masking_flags_or_deployment_versions() {
        let task = |build: &str| {
            json!({"workflowTaskCompletedEventAttributes": {
                "workerVersion":{"buildId":build, "useVersioning":true},
                "deploymentVersion":{"deploymentName":"test", "buildId":"v1"},
                "sdkMetadata":{"sdkVersion":"1", "coreUsedFlags":[1, 10], "langUsedFlags":[4]}
            }})
        };
        let original = json!({"events":[task("blue"), task("blue")]});
        let mut changed = json!({"events":[task("v1"), task("v2")]});
        let metadata =
            &mut changed["events"][0]["workflowTaskCompletedEventAttributes"]["sdkMetadata"];
        metadata["sdkVersion"] = json!("2");
        metadata["coreUsedFlags"] = json!([10, 1]);
        assert_eq!(key(&original), key(&changed));
        for (field, value) in [
            ("/sdkMetadata/langUsedFlags", json!([5])),
            ("/workerVersion/useVersioning", json!(false)),
            ("/deploymentVersion/buildId", json!("v2")),
        ] {
            let mut changed = changed.clone();
            let event = &mut changed["events"][0]["workflowTaskCompletedEventAttributes"];
            *event.pointer_mut(field).unwrap() = value;
            assert_ne!(key(&original), key(&changed), "{field}");
        }
    }

    #[test]
    fn only_the_known_core_marker_result_is_application_data() {
        let history = |name, data, result| {
            json!({"events":[{
                "markerRecordedEventAttributes":{"markerName":name,"details":{
                    "data":{"payloads":[{"data":data}]},
                    "result":{"payloads":[{"data":result,"metadata":{"encoding":"anNvbi9wbGFpbg=="}}]}
                }}
            }]})
        };
        assert_eq!(
            key(&history("core_local_activity", "MQ==", "Mg==")),
            key(&history("core_local_activity", "MQ==", "Mw=="))
        );
        assert_ne!(
            key(&history("core_local_activity", "MQ==", "Mg==")),
            key(&history("core_local_activity", "Mw==", "Mg=="))
        );
        for name in ["core_patch", "LocalActivity", "new_marker"] {
            assert_ne!(
                key(&history(name, "MQ==", "Mg==")),
                key(&history(name, "MQ==", "Mw=="))
            );
        }
    }

    #[test]
    fn keeps_payload_encoding_claims_and_unknown_fields() {
        let history = json!({"events":[{"workflowExecutionStartedEventAttributes":{
            "memo":{"fields":{"runId":{"data":"MQ==","metadata":{"encoding":"anNvbi9wbGFpbg=="}}}},
            "input":{"payloads":[{"externalPayloads":[{"sizeBytes":"1"}],"data":"cmVm"}]},
            "unknown":{"identity":"untouched"}
        }}]});
        let mut changed = history.clone();
        let payload = "/events/0/workflowExecutionStartedEventAttributes/memo/fields/runId";
        changed.pointer_mut(payload).unwrap()["data"] = json!("Mg==");
        changed["events"][0]["workflowExecutionStartedEventAttributes"]["input"]["payloads"][0]["externalPayloads"]
            [0]["sizeBytes"] = json!("2");
        assert_eq!(key(&history), key(&changed));
        for (path, value) in [
            (
                "/events/0/workflowExecutionStartedEventAttributes/input/payloads/0/data",
                json!("b3RoZXI="),
            ),
            (
                "/events/0/workflowExecutionStartedEventAttributes/unknown/identity",
                json!("changed"),
            ),
            (
                "/events/0/workflowExecutionStartedEventAttributes/memo/fields/runId/metadata/encoding",
                json!("YmluYXJ5L3BsYWlu"),
            ),
        ] {
            let mut changed = changed.clone();
            *changed.pointer_mut(path).unwrap() = value;
            assert_ne!(key(&history), key(&changed));
        }
    }

    #[test]
    fn native_rust_history_uses_the_same_comparator_without_discarding_unknown_fields() {
        let original = json!({"events":[{
            "eventId":"1",
            "eventType":"EVENT_TYPE_WORKFLOW_EXECUTION_STARTED",
            "workflowExecutionStartedEventAttributes":{"workflowId":"test"}
        }]});
        let dynamic: DynamicMessage =
            DynamicMessage::deserialize(HISTORY.clone(), &original).unwrap();
        let native = History::decode(dynamic.encode_to_vec().as_slice()).unwrap();
        let native = serde_json::to_value(native).unwrap();
        assert_eq!(key(&native), key(&original));
        let mut future = native;
        future["events"][0]["unknown_future_field"] = json!("must not discard");
        assert!(fingerprint(future).is_err());
    }

    #[test]
    fn rejects_legacy_core_serde_if_recorded_fields_would_not_survive() {
        let raw = include_str!("../../sdk-core/tests/histories/opentelemetry_replay_history.json");
        let history = serde_json::from_str(raw).unwrap();
        let error = fingerprint(history).unwrap_err().to_string();
        assert!(error.contains("/sdk_metadata/core_used_flags"), "{error}");
    }
}
