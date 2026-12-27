# Core history fingerprints

The `core-history` tool computes structural fingerprints for recorded histories
from Core-backed SDKs (Python, TypeScript, .NET, Ruby, and Rust). It reads
protobuf-JSON `History` files, and also accepts the Rust SDK's native serde
history format when it can convert it without losing fields. It uses the
Temporal protobuf descriptors from this checkout.

```sh
cargo build --locked -p core-history
target/debug/core-history fingerprint path/to/first/history.json path/to/second/history.json
```

Each input yields one JSON line with `path` and either `fingerprint` or `error`.
The command exits nonzero if any input fails. It never writes to a history.
If parsing would change a numeric literal, the tool reports an error rather
than risking a match between distinct recorded values.
Fingerprint keys are namespaced by policy version (for example, `core-v1:…`);
regenerate all keys with the same tool revision when comparing a corpus.

The policy strips known incidental fields and replaces run, workflow, queue,
namespace, and request IDs with stable symbols that preserve relationships. It
preserves event order, timer durations, SDK flag values, and application payload
encoding. Ordinary payload data does not affect the key, but marker payloads
do, except for the `result` field of Core's `core_local_activity` marker.
External payload references remain significant. Unknown protobuf-JSON fields are
kept, not silently dropped. Legacy worker-stamp build IDs and changes between
them do not affect the key. Versioning flags and deployment versions still do.
In a child history, the event ID pointing into its parent's history is ignored;
references to events within the child history are preserved.

Use this only after replay validation, inside one SDK's corpus. A matching key
is not sufficient to prune a case: the caller must also establish equivalent
workflow source, replay configuration, and any sidecar data needed by replay.
If any of these checks are unresolved, retain the case. This tool neither runs
replay nor chooses which case to publish. Go and Java can use their own
comparison policies.
