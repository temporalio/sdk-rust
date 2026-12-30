# Rust SDK test history corpus

This opt-in tooling exports workflow histories from the committed Rust SDK
integration tests against a real local Temporal CLI server. It can also replay
published histories with their original workflow implementations against a
selected Rust SDK/Core runtime. Normal `cargo integ-test` runs do not export
histories.

## Replay a reviewed published corpus

The following commands check out the latest merged corpus and replay that
snapshot locally. The fresh-history CI job does not read the published corpus.

```sh
SDK_REVISION=$(git rev-parse HEAD)
git clone --branch main https://github.com/temporalio/sdk-history-corpus.git history-corpus
git -C history-corpus log -1 --format='Corpus revision: %H'
cargo history-corpus fetch-sources history-corpus/rust
cargo history-corpus replay history-corpus/rust --runtime "$SDK_REVISION" \
  --report build/history-corpus/ci-replay.json
```

To reproduce a run, check out the recorded corpus commit before replaying.
Recorded workflow and factory commits must be reachable from durable SDK refs;
do not substitute working-tree sources when a recorded commit is unavailable.

## Requirements and scope

Use Git, `protoc`, and rustup with each source revision's pinned toolchain on a
POSIX host. Use nightly for formatting (`cargo +nightly fmt`). Coordinate native
compilation when sharing a build machine. Builds use two jobs. No heavy tests
are run. The Cargo-native launcher has a 180-second process-group watchdog:
it terminates timed-out Cargo processes and their descendants, including the
local server. No external timeout program is required.
Source archives share the workspace's ignored `target` directory to reuse
dependency builds; capture and replay source artifacts remain under
`build/history-corpus`.

For isolated native validation, pass `--native-build-dir PATH` to `fresh` or
replay. The directory owns both `isolated-target` and `isolated-build`, disables
compiler wrappers/caches, and records its exact runtime Git revision. Reuse it
only for that revision; use a different directory for the current runtime.
Both archive configuration and child Cargo environments select those directories,
including parameter listing and nested canonical runner builds. No existing
shared target is cleaned or changed.

## Fresh export/replay PR gate

The canonical current-checkout export entrypoint is:

```sh
cargo history-corpus --native-build-dir "$PWD/build/history-corpus/fresh-native" \
  fresh --output build/history-corpus/fresh-check
```

Commit the checkout first and choose a new output directory. This runs every
enrolled integration test, including every declared parameter instance and
root, against a real local CLI server using the checkout's committed lockfile.
It then strictly replays **every exported case** against a build of that same
checkout, before any comparison or deduplication. Development exports remain
identified as development exports, not as histories from a published release.

`exports/` retains original history/manifest bytes and the capture receipt;
`replay.json` records native replay outcomes; `fresh.json` is the gate result.
The gate requires nonempty exports, exact capture/instance/root accounting and
exactly one strict, checksum-matching replay pass per export. Histories with no
completed workflow task are explicit non-producer records, not silent skips.
Missing, duplicate, skipped, failed or stale outcomes fail the command.

PR validation and release preparation invoke this same entrypoint from their
committed checkouts. It always exercises the complete enrolled selection: there
is no PR-only selection, replay-only shortcut or publication mode.

The existing PR aggregate requires the fresh job's result to be `success`;
failure, cancellation and a skipped fresh job cannot satisfy that requirement.
The job runs for fork PRs with read-only permissions, no secrets or persisted Git
credentials, and no raw-history artifact upload. It fetches no corpus, uses no
production pin or comparator, and performs no publication. Hosted CI and local
runs use this same Cargo entrypoint.

## Enroll a test once, capture explicitly

The test-local `HistoryCase::new` literal is the only enrollment source. The
launcher discovers it from Rust syntax. There is no editable
selection registry or separate recipe-ID-to-factory map.

```rust
#[tokio::test]
async fn original_test() {
    let history_case = crate::common::HistoryCase::new(r#"{
        "id": "example.workflow",
        "factory": "factory_example",
        "workflows": ["OriginalWorkflow"],
        "capture": {"kind": "handle", "handle": "handle"},
        "instances": 1,
        "initial_roots": 1
    }"#);
    // Keep the original fixture and workflow-driving code.
    // Once the original concrete start handle is available:
    history_case.export(&starter, Some(handle.info())).await.unwrap();
}
```

Define the named factory implementation in `etc/history-corpus/replay.rs`,
returning `WorkflowReplayerOptions`. Its binding is declared only in the test.
The launcher generates dispatch from the pinned, checksummed declaration; do not
add a manual dispatch arm. Use `workflow_sources` only when a workflow is defined
in a different test source file.

Use `source_dependencies` for original supporting structs/enums, constants,
statics and their impl blocks, such as a typed workflow input or an activity
definition. Each entry
names the item; `path` defaults to the declaring test's source file, and `scope`
selects a unique containing fixture function when needed. The launcher copies
the exact pinned source bytes, not replacement implementations, into the checked
replay bundle. Dependencies and their provenance remain in the test-local
declaration and manifest; there is no separate editable dependency registry.
An explicitly declared supporting item can use `"if_present": true` when it was
introduced after older supported source revisions. Only absence of that named
declaration is allowed: missing files, malformed source, orphan implementations
and ambiguous definitions still fail. Existing workflow implementations are
never substituted, and compilation remains mandatory.

`capture` describes how the test identifies its roots. Fresh capture runs the
committed export calls as written; it does not generate or backport them.
Keep those calls where the original handles or run IDs are available, before
consuming identities or shutting down a test-owned server. For an open or
failed-task snapshot, export before terminating the execution.
Tests that own a local client without `CoreWfStarter` can call
`history_case.export_client(&client, handle.info())`. This requires the original
concrete run ID and uses the same local-server guard, child/successor traversal,
eligibility checks and passing-test publication as starter-based capture.
Use `history_case.export_for_id(&starter, workflow_id, run_id)` for concrete raw
start responses. Do not repeat IDs, factory names or test names in capture calls.

`instances` must agree with the original parameter attributes and compiled
harness. `initial_roots` counts independent starts, not children or successors:
those are followed from original history links. Export every started root even
when a visibility query returns a smaller limited result set. The launcher checks
concrete per-instance identities and root-count parity. Missing, duplicate,
unknown or ambiguous declarations, sources or factory bindings fail closed.

Normal tests construct a borrowed literal and never capture unless explicitly
enabled by the launcher. New manifests pin the declaration's Git source and hash.
Schema-1 cases continue loading their original committed factory templates and
workflow dependencies; no legacy enrollment list is maintained.

Inspect the discovered selection and counts instead of maintaining a second
table:

```sh
cargo history-corpus enrollments --output build/history-corpus/enrollments.json
```

Core-only activation/command drivers, synthetic histories, mocks, heavy tests,
time-skipping, cloud targets, and external storage are outside this capture
scope. Deliberate workflow-version mismatches or mutable fixture state require
specific phase-aware factories; record unresolved cases as blocked rather than
excluding them by test name or whitelisting replay failures.
The selected recipes use fixed, non-secret test payloads.
No time-skipping or in-memory server is substituted. Broader workflow coverage
requires explicit committed recipes, dependencies, and compatible factories.

## Format and provenance

Each immutable case lives at:

```text
<output>/<producing-rust-sdk-version>/<case-sha256>/
  manifest.json
  history.json
```

The manifest records distinct Rust SDK and Core versions, the release tag and
exact original test/workflow revision, test and parameter identity, factory identifier
and committed factory-source revision, workflow/factory/capture-plumbing hashes,
namespace, workflow type, workflow ID, concrete run ID, closed status, and the
history checksum. Source paths resolve from the SDK repository root.

`history.json` is serialized directly from the fetched API history, without
normalization, payload decoding, event rewriting, or flag/marker filtering.
Capture reports separately list definitions, parameter instances, histories,
and exclusions. Logs, source archives, and intermediate files remain under
`build/history-corpus` for inspection. These are local artifacts, not Git bundles.

## Replay

To replay a published release with its producing runtime, use the release and
source revisions recorded in that corpus (see its README). For example, after
`fetch-sources`, replay the published Rust 1.4.0 cases against their producer:

```sh
cargo history-corpus replay history-corpus/rust/1.4.0 \
  --runtime 7b3b3f47bfa49240a5bb07ed328ab277860ad3f6 \
  --report build/history-corpus/replay-1.4.0.json
```

Replay loads original workflow items and their factory template from the
manifest's Git revisions and checks their hashes. Bounded syntax/item extraction
and explicit source boundaries identify supported items; an unknown or ambiguous
layout fails closed. This is not a Rust semantic interpreter or general
dependency resolver.
The supported items depend on the recorded SDK API imports, standard library
types, and the complete original `common/activity_functions.rs` module.
The patch workflow also retains the original `MY_PATCH_ID` constant.
That activity module is compiled unchanged as a dependency of the typed workflow
definitions; activities are not executed during replay. Factories register the
corresponding original workflows and applicable converter/interceptor
configuration; configuration changes require a new factory.

The replay execution adapter binds the namespace from the captured manifest and
the task queue from the original workflow-start event. Workflow code can use
these values to derive command identities, so generic replay defaults are not
equivalent. Missing namespace/start/task-queue data or an unknown frozen-template
binding boundary fails closed. Factory/source hashes are checked before adapting
the execution plumbing, and `replay_environment_policy` records this policy in
the receipt. The adapter does not edit the workflow implementations, histories,
payloads, flags or markers.

A source archive of the runtime under test compiles those original items in a
dedicated integration target. Only the generated test target and local build
configuration are added. Replay runs through `cargo integ-test -s external`;
it does not connect to or start a server. Historical harness APIs are not
compiled into the replay target.

`--dependency-lockfile` supplies the retained runtime snapshot when that runtime
did not commit a lockfile. Producing replay checks it against the captured
checksum. It cannot replace a different committed runtime lockfile. Current
replay uses the current runtime's own committed lock rather than the producer's
dependency graph.

Each source/factory revision group is compiled separately. Replay attempts every
case within a successfully compiled group and continues to other groups after
compilation or replay failure. Reports distinguish compilation failures from
replay failures. All failures return nonzero; there are no automatic exceptions.
If old source cannot compile without workflow behavior changes, stop and obtain
advice rather than porting the workflow.

Only replay trusted corpora. Compiling and executing recorded sources runs code.
The local SDK repository must already contain the recorded commits; the launcher
does not fetch or modify other SDKs or a shared corpus repository.

## Publication planning

Keep all fresh cases through producing/current replay. After successful replay,
write a non-destructive plan:

```sh
cargo history-corpus dedup build/history-corpus/fresh-check/exports \
  --validation build/history-corpus/fresh-check/replay.json \
  --core-history /path/to/prebuilt/core-history \
  --output build/history-corpus/publication-plan.json
# Optionally add --against /path/to/approved/rust for a read-only baseline.
```

`--core-history` names an explicit prebuilt shared Core comparator. The launcher
calls `core-history fingerprint HISTORY.json ...` and reads JSONL
`path`/`fingerprint`/`error` records. It does not build that binary, interpret
history structure locally, or call the comparator during capture or replay.
The plan records the binary checksum and rejects its results if the binary
changes during planning. Omitting the option restricts comparison to exact
original history bytes.

Both modes require provably identical workflow/configuration source, resolved
from immutable Git objects and checked against recorded hashes. Missing sources,
different source/configuration hashes, comparator errors, malformed or missing
results, and uncertain comparisons retain cases with a reason. SDK version
labels alone do not establish equivalence. The shared comparator owns structural
normalization, including replay flags, marker control data, and payload
representation; the SDK does not implement a parallel semantic comparator.

The report includes before/after grouping counts. Representatives may come from
the read-only baseline or earlier validated fresh cases. All fresh case files
remain untouched. The plan requires checksums matching replay-validated fresh
cases and never removes or rewrites histories. A publisher must recheck both
fresh and representative bytes before applying a plan. Importing/publishing to
a shared corpus is a separate operation.

## Tooling tests

```sh
cargo test -p history-corpus
# Also check historical replay sources when the release tags are available:
cargo test -p history-corpus -- --include-ignored
cargo history-corpus --help
cargo +nightly fmt
cargo lint
```
