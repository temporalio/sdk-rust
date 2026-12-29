# Rust SDK test history corpus

This opt-in tooling captures original workflow histories from released Rust SDK
tests against a real local Temporal CLI server, then compiles the original
workflow implementations against a selected Rust SDK/Core runtime for replay.
Normal `cargo integ-test` runs do not export histories.

## Replay a reviewed published corpus

The reviewed corpus snapshot is pinned in `.github/history-corpus-revision`.
The following commands replay it locally; the fresh-history CI job does not
read this pin.

```sh
SDK_REVISION=$(git rev-parse HEAD)
CORPUS_REVISION=$(cargo history-corpus approved-ref --trusted-revision "$SDK_REVISION")
git clone https://github.com/temporalio/sdk-history-corpus.git history-corpus
git -C history-corpus checkout --detach "$CORPUS_REVISION"
cargo history-corpus fetch-sources history-corpus/rust
cargo history-corpus replay history-corpus/rust --runtime "$SDK_REVISION" \
  --report build/history-corpus/ci-replay.json
```

Only select an approved corpus commit after it is available from that repository.
Recorded workflow and factory commits must first be reachable from durable SDK
refs. Integrate any CI corpus pin separately from collection; do not substitute
working-tree sources when a recorded source commit is unavailable. A local
stand-in is not a published corpus and must not be used by remote CI.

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

For isolated native validation, pass `--native-build-dir PATH` to capture or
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

Commit the checkout first and choose a new output directory. This runs the same
test-local selection as release capture, including every declared parameter
instance and root, against the committed checkout's real local CLI server.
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

## Release accounting

Generate a release ledger to account for every definition in a pinned release
inventory. Inventory classifications are audit priorities, not exclusions.
Rows remain `unreviewed` until a source-anchored review records `no-producer`,
`scope-excluded` or a specific `blocked` disposition, or every compiled
applicable instance has exact producing/current replay receipts.

```sh
cargo history-corpus release-ledger \
  --inventory build/history-corpus/breadth/inventory-v1.4.0-source.json \
  --harness-list build/history-corpus/checks/ledger-v1.4.0-harness-list.log \
  --validation-sets build/history-corpus/release-ledger/validation-sets.json \
  --output build/history-corpus/release-ledger/v1.4.0.json
```

Validation sets are an array of objects with `corpus`, `producing` and `current`
paths. They identify immutable cases and replay receipts, not test enrollment.
Reconciliation checks history and combined manifest/history hashes, the producing
release revision, original test identity and concrete parameter-instance names.
Source ranges and hashes anchor each row and preserve previous reviews.
Do not use a listing from another target, revision or feature configuration.
Keep supplemental prebuilt-binary listings distinguished from fresh builds.

Record a reviewed disposition using exact ledger keys and original source ranges:

```sh
cargo history-corpus review-release --ledger build/history-corpus/release-ledger/v1.4.0.json \
  --test 'SOURCE_PATH:ORIGINAL_TEST_ID' --status blocked \
  --reason 'Specific unresolved fixture or replay requirement' \
  --evidence 'SOURCE_PATH:START_LINE:END_LINE'
```

Review applies to the source-defined variants covered by its evidence; absence
of a listed instance or a bounded root-call heuristic is not proof of
nonproduction. Keep unresolved cases visible and continue independent batches.

## Enroll a test once, capture explicitly

The test-local `HistoryCase::new` literal is the only enrollment source. The
launcher and inventory discover it from Rust syntax. There is no editable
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

`capture` describes plumbing backported onto the unchanged release test: named
handles, a submitted handle, explicit execution IDs, or a root loop with precise
binding edits. Keep capture calls at the point where original handles/run IDs
are available, before consuming identities or shutting down a test-owned server.
Use the `inline` capture kind with exact plumbing edits when an original fixture
takes an open or failed-task snapshot before terminating the execution. Its
explicit capture call stays at that point; the launcher must not append a second
post-termination capture.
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

Use repeated `--recipe` options to run bounded batches without limiting the
overall corpus:

```sh
CARGO_BUILD_JOBS=2 cargo history-corpus capture --release v1.4.0 \
  --recipe activities.async_completion \
  --recipe continue_as_new.chain \
  --output build/history-corpus/batches/async-and-continuation
```

Each selected definition runs all parameter instances discovered from that
release's compiled harness. Unknown recipe IDs fail before capture. Reports
separate selected workflow definitions from concrete test instances; source
bundles can contain additional factory dependencies without claiming those were
executed by a batch.

The suggested historical matrix is Rust SDK `1.0.0` / Core `0.9.0`, Rust SDK
`1.2.0` / Core `0.11.0`, and Rust SDK `1.3.0` / Core `0.12.0`. Names beginning
with `core-v` are not Rust language SDK release identities.

The `1.0.0` tag currently has a dependency-resolution blocker: its pinned
Rust 1.94 compiler cannot build `parking_lot` 0.13 / `lock_api` 0.5 selected
through newer compatible-range dependencies. Cargo's MSRV fallback may still
select this graph. Keep the failed snapshot and report the version as excluded
unless an approved, compatible snapshot is available; do not silently upgrade
the compiler or add dependency pins.

Core-only activation/command drivers, synthetic histories, mocks, heavy tests,
time-skipping, cloud targets, and external storage are outside this capture
scope. Deliberate workflow-version mismatches or mutable fixture state require
specific phase-aware factories; record unresolved cases as blocked rather than
excluding them by test name or whitelisting replay failures.
The selected recipes use fixed, non-secret test payloads.
No time-skipping or in-memory server is substituted. Broader workflow coverage
requires explicit committed recipes, dependencies, and compatible factories.

## Capture

Commit the capture and replay tooling before capture; factories must be
resolvable from immutable Git objects. All commands run from the repository root:

```sh
cargo history-corpus capture \
  --release v1.0.0 --resolve-dependencies --msrv-fallback \
  --output build/history-corpus/fresh

# The environment variable is an alternative to --output:
TEMPORAL_TEST_HISTORY_DIR="$PWD/build/history-corpus/fresh" \
  cargo history-corpus capture --release v1.2.0 --resolve-dependencies
cargo history-corpus capture \
  --release v1.3.0 --output build/history-corpus/fresh
```

To capture the committed SDK under development, use
`cargo history-corpus capture --revision HEAD --output build/history-corpus/current`.
These cases explicitly record `producing_release: false`, the actual package
versions, and the immutable source revision; they are not historical release
cases. Keep their destination separate from release captures.

The launcher extracts the exact release's sources into an ignored directory
under `build/history-corpus`. It backports only the capture helper, its module
declaration, calls at the ends of the selected original tests, and retention of
original start handles. Workflow
source blocks are checked byte-for-byte before and after adding plumbing.
Original workflows and SDK implementation code are never replaced with current
implementations.

Historical Cargo alias arrays are converted to equivalent argument strings so
Cargo can merge the archive's configuration with its enclosing workspace.
Original argument tokens and feature flags are preserved; aliases requiring
nontrivial quoting fail for review rather than being guessed.

Each selected test runs through `cargo integ-test`, which starts and shuts down
its local CLI server. The launcher uses `rustup run <pinned-toolchain> cargo`
so its own compiler cannot override the release's toolchain. A separate
`--just-build` step precedes watchdog-bounded execution. Connection, cloud,
telemetry, and capture environment overrides are removed from subprocesses.
When the source revision commits a dependency lockfile, that exact file is used.
Rust SDK `1.0.0` and `1.2.0` did not commit one: `--resolve-dependencies`
explicitly allows the pinned compiler's Cargo to generate a snapshot from the
unchanged original manifests. No dependency declarations are changed and no
current-runtime lockfile is substituted. These cases and reports are labeled
`dependency_policy: resolved-from-original-manifests`; the generated snapshot is
not represented as an original release lock.

Both policies retain `Cargo-<release>.lock` beside the capture report and record
its checksum in new manifests. All subsequent test builds use
`-c=--locked -c=--jobs=2`; lockfile changes are rejected. A resolution/build
failure requiring different dependency declarations or a different toolchain
must be reviewed rather than repaired by silently changing release code.
If the source constraints admit newer packages requiring a newer compiler,
`--msrv-fallback` explicitly enables Cargo's
`resolver.incompatible-rust-versions="fallback"` during snapshot generation.
The resolver policy and actual pinned compiler version are recorded. This does
not change manifest constraints, add precise pins, or upgrade the compiler.
Retain failed and successful snapshot files separately when comparing policies.

Test hooks stage complete paginated histories. The launcher publishes staged
cases only if all selected test harness invocations succeed. Failed builds,
failed tests, missing captures, and export errors fail the command. They do not
produce an apparently successful empty corpus.

Capture uses the original start handle's concrete run ID where available,
including the first run of the continuation chain. The two timer recipes use
their unique workflow IDs for root discovery and then fetch by concrete run ID.
The helper follows recorded child starts and successor run IDs recursively.
Histories without a completed workflow task are reported as exclusions.
Open prefixes are not forced to close.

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

Replay each version's cases with its producing runtime, then the whole corpus
with the current committed runtime:

```sh
cargo history-corpus replay build/history-corpus/fresh/1.0.0 \
  --runtime v1.0.0 --dependency-lockfile build/history-corpus/fresh/Cargo-v1.0.0.lock \
  --report build/history-corpus/replay-1.0.0.json
cargo history-corpus replay build/history-corpus/fresh/1.2.0 \
  --runtime v1.2.0 --dependency-lockfile build/history-corpus/fresh/Cargo-v1.2.0.lock \
  --report build/history-corpus/replay-1.2.0.json
cargo history-corpus replay build/history-corpus/fresh/1.3.0 \
  --runtime v1.3.0 --report build/history-corpus/replay-1.3.0.json
cargo history-corpus replay build/history-corpus/fresh \
  --runtime HEAD --report build/history-corpus/replay-current.json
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
cargo history-corpus dedup build/history-corpus/fresh \
  --validation build/history-corpus/replay-current.json \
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
# Also validate backports when the three historical release tags are available:
cargo test -p history-corpus -- --include-ignored
cargo history-corpus --help
cargo +nightly fmt
cargo lint
```

## Inventory and capture gaps

Inventory source definitions independently of the opt-in registry. Enumerate the
main harness without starting a server or running workflows:

```sh
cargo integ-test --just-build -c=--jobs=2
cargo integ-test -s external -c=--jobs=2 -- --list > build/history-corpus/harness-list.log
cargo history-corpus inventory \
  --harness-list build/history-corpus/harness-list.log \
  --receipts build/history-corpus/current \
  --output build/history-corpus/inventory.json
```

The native inventory scans Rust ASTs under `crates` and `contrib`, including
alternate harnesses and unit modules. Rows identify source lines, declared
parameter cases, compiled instance IDs where listed, root-producing APIs,
bounded named-helper evidence, registered workflows and fields, configuration
sites, export factories, and concrete captured executions. Core-only/manual
command drivers, synthetic histories, cloud/time-skipping, heavy/load, and
unmapped items remain separately visible. Do not execute `heavy_tests` to
generate this inventory.

Source candidates are not execution proof. Dynamic dispatch, macros and
conditional helper paths can require review; absence of a discovered root does
not prove a test cannot produce history. Missing factories and state/configuration
requirements are reported as capture gaps, never counted as replay coverage.
Re-run the inventory with the final receipts after adding opt-ins.
