# Core history fingerprints

The `core-history` tool computes structural fingerprints for recorded histories
from Core-backed SDKs (Python, TypeScript, .NET, Ruby, and Rust). It reads
protobuf-JSON `History` files, and also accepts the Rust SDK's native serde
history format when it can convert it without losing fields. It uses the
Temporal protobuf descriptors from this checkout.

```sh
cargo run --locked -p core-history -- fingerprint path/to/first/history.json path/to/second/history.json
```

Each input yields one JSON line with `path` and either `fingerprint` or `error`.
The command exits nonzero if any input fails. It never writes to a history.
If parsing would change a numeric literal, the tool reports an error rather
than risking a match between distinct recorded values.
Fingerprint keys are namespaced by policy version (for example, `core-v1:…`);
regenerate all keys with the same tool revision when comparing a corpus.

## Fingerprint normalization

The `core-v1` policy strips these fields from the fingerprint input (field
names use protobuf-JSON spelling):

- `identity` on operational messages, not inside application maps.
- `events[].eventTime` and `events[].taskId`.
- `firstWorkflowTaskBackoff` and `parentInitiatedEventId` on
  `workflowExecutionStartedEventAttributes`. The latter points into the
  parent's history; references to events within the same history are preserved.
- `createTime` and `expireTime` on `prevAutoResetPoints.points[]`.
- `historySizeBytes` on `workflowTaskStartedEventAttributes`.
- `sdkVersion` on workflow-task-completed SDK metadata.
- `buildId` on operational `WorkerVersionStamp` messages. Versioning flags and
  deployment versions are preserved.
- `sizeBytes` on payloads' `externalPayloads[]` references. The references
  themselves remain significant.

Other normalizations:

- Nonempty `workflowId`, `runId` and fields ending in `RunId`, `namespaceId`
  and fields ending in `NamespaceId`, `requestId`, and `taskQueue.name` and
  `taskQueue.normalName` are replaced with stable symbols for their respective
  identifier kinds. Equal IDs of the same kind still compare equal.
- For ordinary inline payloads, `data` is replaced with a placeholder, an
  empty `externalPayloads` list is dropped, and absent `metadata` is treated as
  empty. Existing metadata, including encoding, stays significant. Marker
  detail payload data is preserved except for the `result` detail of Core's
  `core_local_activity` marker, which follows the ordinary payload rules.
- Numeric `coreUsedFlags` and `langUsedFlags` lists on workflow-task-completed
  SDK metadata are sorted without changing their values. JSON object keys are
  sorted; event order is preserved.

Timer durations and unknown protobuf-JSON fields remain significant.

Use this only after replay validation, inside one SDK's corpus. A matching key
is not sufficient to prune a case: the caller must also establish equivalent
workflow source, replay configuration, and any sidecar data needed by replay.
If any of these checks are unresolved, retain the case. This tool neither runs
replay nor chooses which case to publish. Go and Java can use their own
comparison policies.
