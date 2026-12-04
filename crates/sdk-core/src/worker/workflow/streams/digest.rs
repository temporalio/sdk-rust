//! The digest of the Records of a read page.
//!
//! A `core_stream_read` marker doesn't hold the Records that Workflow code got. It holds a digest
//! of them. A replay reads the Records from the Store again and compares their digest with the
//! recorded one, so it finds Records that changed or are gone.
//!
//! The digest covers each part of a Record that Workflow code gets, which is its offset, its
//! Producer and its body. History keeps the digests, so the encoding of a version never changes.

use sha2::{Digest as _, Sha256};
use temporalio_common::protos::temporal::api::common::v1::Payload;
use temporalio_streams::proto::{StreamRecord, WorkflowTaskAttempt, producer::Kind};

/// The number of hash bytes in a digest, after its version byte.
const DIGEST_LEN: usize = 16;

/// The first byte of the hashed data. It keeps the digest of Records different from another hash
/// of the same bytes.
const RECORDS_TAG: u8 = b'R';

/// The first byte of a digest. A change to the encoding needs a new version, so that a replay can
/// still check the digests that History has.
const VERSION: u8 = 1;

/// Returns true if `digest` has the format that this Core writes.
pub(super) fn is_known_format(digest: &[u8]) -> bool {
    digest.len() == DIGEST_LEN + 1 && digest[0] == VERSION
}

/// Returns the digest of `records`. It hashes the exact value of each Producer field, because
/// Workflow code gets the exact values. The attempt key that a Store compares can be the same for
/// two different values.
pub(crate) fn digest(records: &[StreamRecord]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update([RECORDS_TAG]);
    for record in records {
        part(&mut hasher, &record.offset);
        match &record.producer {
            Some(producer) => {
                hasher.update([1]);
                producer_fields(&mut hasher, producer.kind.as_ref());
            }
            None => hasher.update([0]),
        }
        body(&mut hasher, record.body.as_ref());
    }
    let mut digest = vec![VERSION];
    digest.extend_from_slice(&hasher.finalize()[..DIGEST_LEN]);
    digest
}

fn optional<T>(hasher: &mut Sha256, value: Option<T>, write: impl FnOnce(&mut Sha256, T)) {
    hasher.update([u8::from(value.is_some())]);
    if let Some(value) = value {
        write(hasher, value);
    }
}

fn timestamp(hasher: &mut Sha256, value: prost_types::Timestamp) {
    hasher.update(value.seconds.to_be_bytes());
    hasher.update(value.nanos.to_be_bytes());
}

fn task(hasher: &mut Sha256, task: WorkflowTaskAttempt) {
    hasher.update(task.started_event_id.to_be_bytes());
    hasher.update(task.attempt.to_be_bytes());
    optional(hasher, task.started_time, timestamp);
}

// The digest has only the fields that this function lists. A field that a later version adds to
// a Producer must not change a version 1 digest.
fn producer_fields(h: &mut Sha256, kind: Option<&Kind>) {
    let Some(kind) = kind else {
        h.update([0]);
        return;
    };
    let activity = match kind {
        Kind::Workflow(w) => {
            h.update([1]);
            for id in [&w.namespace, &w.workflow_id, &w.run_id] {
                part(h, id.as_bytes());
            }
            h.update(w.workflow_task_id.to_be_bytes());
            return optional(h, w.attempt, task);
        }
        Kind::LocalActivity(a) => {
            h.update([2]);
            for id in [&a.namespace, &a.workflow_id, &a.run_id] {
                part(h, id.as_bytes());
            }
            h.update(i64::from(a.seq).to_be_bytes());
            part(h, a.activity_id.as_bytes());
            return optional(h, a.attempt, |h, a| {
                optional(h, a.task, task);
                h.update(a.attempt.to_be_bytes());
            });
        }
        Kind::WorkflowActivity(a) => {
            h.update([3]);
            for id in [&a.namespace, &a.workflow_id, &a.run_id, &a.activity_id] {
                part(h, id.as_bytes());
            }
            h.update(a.scheduled_event_id.to_be_bytes());
            a.attempt
        }
        Kind::StandaloneActivity(a) => {
            h.update([4]);
            for id in [&a.namespace, &a.activity_id, &a.run_id] {
                part(h, id.as_bytes());
            }
            a.attempt
        }
        Kind::Client(c) => {
            h.update([5]);
            part(h, c.namespace.as_bytes());
            part(h, c.id.as_bytes());
            return;
        }
    };
    optional(h, activity, |h, a| {
        optional(h, a.attempt_scheduled_time, timestamp);
        h.update(a.attempt.to_be_bytes());
    });
}

fn body(hasher: &mut Sha256, body: Option<&Payload>) {
    // A Record with no body and one with an empty body are two different stored Records.
    let Some(body) = body else {
        hasher.update([0]);
        return;
    };
    hasher.update([1]);
    let mut metadata: Vec<_> = body.metadata.iter().collect();
    metadata.sort();
    hasher.update((metadata.len() as u64).to_be_bytes());
    for (key, value) in metadata {
        part(hasher, key.as_bytes());
        part(hasher, value);
    }
    part(hasher, &body.data);
    hasher.update((body.external_payloads.len() as u64).to_be_bytes());
    for external in &body.external_payloads {
        hasher.update(external.size_bytes.to_be_bytes());
    }
}

fn part(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporalio_common::protos::temporal::api::{
        common::v1::payload::ExternalPayloadDetails,
        stream::v1::{Producer, WorkflowProducer, WorkflowTaskAttempt, producer::Kind},
    };

    use temporalio_streams::proto::{
        ActivityAttempt, LocalActivityAttempt, LocalActivityProducer, StandaloneActivityProducer,
        WorkflowActivityProducer,
    };

    fn record(offset: u8, started_event_id: Option<i64>, body: Option<Payload>) -> StreamRecord {
        let workflow = |started_event_id| Producer {
            kind: Some(Kind::Workflow(WorkflowProducer {
                namespace: "n".to_string(),
                workflow_id: "w".to_string(),
                run_id: "r".to_string(),
                workflow_task_id: 0,
                attempt: Some(WorkflowTaskAttempt {
                    started_event_id,
                    attempt: 1,
                    started_time: None,
                }),
            })),
        };
        StreamRecord {
            offset: vec![offset],
            producer: started_event_id.map(workflow),
            body,
        }
    }

    #[test]
    fn attempts_preserve_signed_values_and_presence_for_each_kind() {
        let time = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let mut hashes = std::collections::HashSet::new();
        for stamp in [None, time(0), time(-1), time(-2)] {
            let task = WorkflowTaskAttempt {
                started_event_id: -3,
                attempt: -1,
                started_time: stamp,
            };
            let activity = Some(ActivityAttempt {
                attempt: -1,
                attempt_scheduled_time: stamp,
            });
            for kind in [
                Kind::Workflow(WorkflowProducer {
                    attempt: Some(task),
                    ..Default::default()
                }),
                // The same attempt of another Workflow Task.
                Kind::Workflow(WorkflowProducer {
                    workflow_task_id: 1,
                    attempt: Some(task),
                    ..Default::default()
                }),
                Kind::LocalActivity(LocalActivityProducer {
                    attempt: Some(LocalActivityAttempt {
                        task: Some(task),
                        attempt: -2,
                    }),
                    ..Default::default()
                }),
                Kind::WorkflowActivity(WorkflowActivityProducer {
                    attempt: activity,
                    ..Default::default()
                }),
                Kind::StandaloneActivity(StandaloneActivityProducer {
                    attempt: activity,
                    ..Default::default()
                }),
            ] {
                let record = StreamRecord {
                    producer: Some(Producer { kind: Some(kind) }),
                    ..Default::default()
                };
                assert!(hashes.insert(digest(&[record])));
            }
        }
        for seq in [0, 1] {
            let kind = Kind::LocalActivity(LocalActivityProducer {
                activity_id: "scheduled".into(),
                seq,
                ..Default::default()
            });
            let record = StreamRecord {
                producer: Some(Producer { kind: Some(kind) }),
                ..Default::default()
            };
            assert!(hashes.insert(digest(&[record])));
        }
        for attempt in [
            None,
            Some(LocalActivityAttempt::default()),
            Some(LocalActivityAttempt {
                task: Some(WorkflowTaskAttempt::default()),
                attempt: 0,
            }),
        ] {
            let kind = Kind::LocalActivity(LocalActivityProducer {
                attempt,
                ..Default::default()
            });
            let record = StreamRecord {
                producer: Some(Producer { kind: Some(kind) }),
                ..Default::default()
            };
            assert!(hashes.insert(digest(&[record])));
        }
    }

    // History keeps these digests, so a change to them breaks the replay of existing Workflows.
    #[test]
    fn the_digest_of_known_records_never_changes() {
        let hello = Some(Payload {
            data: b"hello".to_vec(),
            ..Default::default()
        });
        // Prost keeps metadata in a `HashMap`, which is unlikely to give six keys in key order.
        let six_keys = Some(Payload {
            metadata: [
                ("type", "Greeting"),
                ("encoding", "json/plain"),
                ("zone", "eu"),
                ("app", "shop"),
                ("lang", "en"),
                ("id", "42"),
            ]
            .map(|(key, value)| (key.to_string(), value.as_bytes().to_vec()))
            .into(),
            data: b"hi".to_vec(),
            external_payloads: vec![ExternalPayloadDetails { size_bytes: 1024 }],
        });
        // A Producer of a kind that this build doesn't know.
        let no_kind = StreamRecord {
            producer: Some(Default::default()),
            ..record(2, None, None)
        };
        let cases = [
            (vec![], "018c2574892063f995fdf756bce07f46c1"),
            (
                vec![record(1, Some(3), hello.clone())],
                "01e21cf00897d90d2475d9576c483dcce8",
            ),
            (
                vec![record(2, Some(3), hello.clone())],
                "0169c49e567e54505e0a92b0b10b5f25d4",
            ),
            (
                vec![record(1, Some(9), hello.clone())],
                "018a8957bd62086c9bbe7fca924b11b005",
            ),
            (
                vec![record(2, None, None)],
                "01fdc49188bf705cbb99846b2b09d1d243",
            ),
            (vec![no_kind], "014ef72764e488ceabfa3a4b0c2ac26ec8"),
            (
                vec![record(1, Some(3), six_keys.clone())],
                "015bb417bdf0ecea93395aaf0df1a2b122",
            ),
            (
                vec![record(1, Some(3), hello), record(9, Some(3), six_keys)],
                "01c6efe025c2ca71fbabd194e0cc9af745",
            ),
        ];
        for (records, expected) in cases {
            let hex: String = (digest(&records).iter())
                .map(|byte| format!("{byte:02x}"))
                .collect();
            assert_eq!(hex, expected, "{records:?}");
        }
    }
}
