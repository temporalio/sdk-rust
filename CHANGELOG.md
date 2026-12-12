<!--
High-level release notes.
Loosely based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

This file serves users of the Rust SDK. crates/sdk-core/CHANGELOG.md serves users of
the other Temporal SDKs, whose workers and clients run on Core.

Log a change here only if a Rust SDK user can observe it: different behavior, an option
they can set, a new log or metric, a different interaction with the server. The question
is what the user sees, not which crate or which files your PR touched.

The Rust SDK runs on Core, so a user-observable change in Core behavior normally belongs
here as well as in the sdk-core changelog, worded for each audience. An internal Rust API
change that no SDK user can observe belongs in neither. The same applies to the crates
Core shares: temporalio-client, temporalio-common, temporalio-common-wasm,
temporalio-macros, and temporalio-protos.

Pending Rust SDK changes belong in changelog/; see changelog/README.md.
This file contains completed Rust SDK releases only.
-->

# Changelog

## [1.4.0] - 2026-12-07

### Added

- Experimental external storage (requires the `experimental` feature) can now read references that were encoded with the configured payload codec and marked with `__temporal_external_storage_reference` metadata.

- Added a Hello Nexus example that calls synchronous and workflow-backed Nexus operations across namespaces.

- Experimental AWS Lambda support is available through `temporalio-aws-lambda-worker`, with per-invocation Workers, pinned deployment versioning by default, deadline-aware shutdown, and optional OpenTelemetry metrics and tracing.
- OpenTelemetry metric exporters support an explicit request timeout and flushing buffered metrics without shutting down the provider.

- Nexus operation handlers and interceptors can read the serving worker's namespace and task queue from `NexusInfo`.

- Workers can serve typed Nexus service operations with experimental `temporal_nexus_service_handler` handlers, including synchronous results and workflow-backed asynchronous operations with cancellation. Nested failure causes honor the configured payload converter, and Nexus handling preserves application/RPC retry policies and safely reports converter, codec, and storage failures.

- Nexus handlers can use `TemporalNexusClient::workflow_start_options` to build workflow start options that default to the task queue of the worker serving the request.

- Clients can start typed Nexus operations outside workflows with the experimental `nexus_client` API, then wait for results, describe, cancel, or terminate them. The main client can reconnect to existing operations and list or count operations by visibility query. Workflow-backed operations link to the workflow they start, and the workflow links back to the operation.

### Changed

- The error logged when worker shutdown times out waiting for slots to be released now names the task queue and how many workflow, activity, and local activity slots were still held.

- TLS now uses AWS-LC and prefers hybrid post-quantum key exchange (`X25519MLKEM768`), retaining classical fallback for compatibility. Building from source requires a native C/C++ toolchain; see the AWS-LC build prerequisites for your target.

### :boom: Breaking Changes

- Configuration loading errors now require thread-safe source errors (`Send + Sync`), allowing `ConfigError` to cross async task and Lambda runtime boundaries.

- Removed the `tls-ring` Cargo feature; AWS-LC is now always enabled for TLS, including builds with default features disabled. The `tls-aws-lc` feature remains accepted as a compatibility no-op.
- Removed `temporalio_common::telemetry::ensure_default_crypto_provider`; SDK TLS clients now select AWS-LC without process-wide initialization.

- Breaking change to experimental WASM workflows: upgraded the workflow runtime from Wasmtime 48 to 50.0.2, which requires Rust 1.97 or newer when enabling `wasm-workflows`.

### Fixed

- Cancelling a child workflow after it has continued-as-new now cancels the child's current run instead of silently doing nothing.

- Workflows configured to fail on nondeterminism now report the failure without waiting for the remaining history pages.

- Workers stop sending invalid Workflow Task failures when a legacy query cannot fetch its History.

- Workflow and schedule listings now continue through empty pages when the server indicates that more results are available.

- With `WorkflowErrorType::Nondeterminism` in `workflow_failure_errors`, a nondeterminism error during replay now fails the workflow once, with that error. Before, the workflow could fail with another error, or stay open after the server refused the completion.

- A non-retryable error that ends a long task poll no longer stops the Worker at once. The 60-second grace for such errors now starts at the first one, not when the poll started.

- Workflow cancellation can proceed normally when an outstanding Signal to another Workflow has already failed to reach its target.

- Replaying a Workflow now preserves the timeout cause of a failed Local Activity.

- `WorkflowReplayer` now accepts WebAssembly workflow components without requiring a native workflow registration.

- Workers skip queued task polls that have not started when shutdown is initiated.

- Canceling an already terminated Child Workflow now leaves the parent Workflow running normally.

- Fixed building `temporalio-sdk` from crates.io with the `wasm-workflows` feature, which failed because the published package did not include the WIT files.

## [1.3.0] - 2026-11-23

### Added

- New workflows can record a replay mode that preserves every successful workflow task boundary, so activations retain their original timestamps and job grouping. Existing workflows keep legacy chunking; tasks without activation jobs are handled internally without polling workflow routines.

- Cloud API bindings now include v0.27.0, with opt-in user group memberships, project management, project-scoped custom roles, and caller rate limits.

- Workflows can call typed Nexus service operations with `nexus_client`, `execute`, and `start` when the `experimental` feature is enabled, using service definitions from the [`nexus-rpc`](https://crates.io/crates/nexus-rpc) crate. Calls support typed results, operation handles, and cancellation; `NexusOperationError::Failed` retains a `NexusOperationFailureError` with Nexus metadata and a normalized reason, while `Serialization` distinguishes payload conversion errors.

- Experimental `StorageDriverStoreContext::namespace` and `StorageDriverSelectContext::namespace` (requires the `experimental` feature) hold the namespace of the client or worker performing the store.

- Low-level API bindings now include namespace soft-delete and restore RPCs and task queue concurrency-limit configuration.

### Changed

- The experimental S3 storage driver (`temporalio-aws-s3driver`) now writes payloads stored without a workflow or activity target under `v0/ns/{namespace}/d/sha256/{hash}`, using the namespace of the storing client or worker (`null` when it is unknown), instead of `v0/d/sha256/{hash}`. Existing objects remain retrievable.

- Workflow task completions and failures, activity task completions, failures, cancellations, and heartbeats, and async activity completions, failures, cancellations, and heartbeats sent by ID identify their workflow in `resource_id` as `workflow:<workflow_id>` (or `activity:<activity_id>` for a standalone activity), and worker heartbeats identify their worker as `worker:<worker_grouping_key>`, so proxies in front of Temporal can tell which workflow, activity, or worker a request is for.

### :boom: Breaking Changes

- Removed `runtime::WorkerConfig::ignore_evicts_on_shutdown` from the experimental raw-worker API. Raw workers must complete pending eviction activations before shutdown can finish.

### Fixed

- Worker slot metrics track active tasks correctly when pollers reserve or return capacity at the same time.

- A local activity finishing while the SDK answers a query attached to the current workflow task can no longer fail workflow tasks with a `[TMPRL1100]` nondeterminism error when any events, such as a signal, arrived before the forced next task, leaving the workflow stuck. The failure came on the next full replay (with the workflow cache disabled, the task after the forced one; otherwise after an eviction or restart). Queried tasks after one that recorded no commands remain subject to [#1737](https://github.com/temporalio/sdk-rust/issues/1737).

- Workflows that call `patched` no longer fail replay with a nondeterminism error when an earlier workflow task completion was discarded by the server, such as an update rejected on the first task of a workflow started with a start delay.

- A workflow whose first workflow task only rejected updates, such as during a start delay, is now evicted from the cache afterward, so it replays the history the server recorded instead of failing with a nondeterminism error.

- Workflows no longer get stuck failing workflow tasks when an activity cancelled with `ActivityCancellationType::Abandon` later fails or times out.

- Workflows no longer fail workflow tasks when a Nexus operation cancelled with `NexusOperationCancellationType::Abandon` later completes, fails, or times out.

- Cancelling a Nexus operation with `Abandon` or `TryCancel` before it starts now resolves its start future with a cancellation failure right away, and the operation's later start or outcome no longer resolves it again.

- A Nexus operation using `WaitCancellationRequested` whose cancel request fails is no longer resolved a second time when it later finishes.

- Downloading an ephemeral dev or test server binary retries a transfer that breaks while the archive streams in, such as a reset connection, instead of failing the server start.

- Fix a workflow task panic when workflow cancellation and a timer firing arrive in the same activation.

## [1.2.0] - 2026-11-09

### Added

- `OtelCollectorOptions::histogram_aggregation` selects how the OTLP exporter aggregates histograms. `HistogramAggregation::Base2Exponential` exports every histogram, including custom ones, as an OpenTelemetry exponential histogram, which Prometheus-compatible backends store as a native histogram. Each series carries `Base2ExponentialHistogramOptions::name_suffix` (`_native` by default) so it never shares a name with the fixed-bucket series it replaces, and `histogram_bucket_overrides` is rejected in this mode. Explicit buckets remain the default.

- Experimental envconfig extensions (requires the `experimental` feature). `ClientOptions::load_from_config_with_extensions` calls each `ClientConfigExtension` in order with the loaded profile and environment, and registers any client plugin it returns. Extension config lives in `[profile.<name>.ext.<extension>]` TOML tables, exposed raw as `ClientConfigProfile::ext` and never rejected by strict mode.

- Experimental external storage (requires the `experimental` feature). `DataConverter::with_external_storage` offloads payloads at or above a size threshold to a user-supplied `StorageDriver`, replacing them in history with small references that workers and clients resolve transparently. Drivers are told the workflow or standalone activity each payload is stored for, and may receive concurrent requests. Tasks that fail on a storage error report the `EXTERNAL_STORAGE_FAILURE` cause and `failure_reason="ExternalStorageError"`. This API may change without notice. The new `temporalio-aws-s3driver` crate provides an S3 `StorageDriver`, and its default `aws-sdk` feature adds a client backed by `aws-sdk-s3`.

- Experimental Event Groups support (requires the `experimental` feature). Event Groups are workflow-level metadata that group related history events for UI and observability. `EventGroup::new` takes a required ID (used verbatim; do not put secrets in it); `EventGroup::with_label` sets an optional label that is stored as a codec-encoded payload. Attach groups with `with_event_group` / `with_event_groups` or the `event_groups` field on command options. Signal and update handlers receive implicit inbound groups. This API may change without notice.

- `Worker::run_until` consumes a worker and runs it until a supplied future completes, then shuts it down and releases its worker registration before returning, including when running fails.

- Local workflow environments and ephemeral server configurations support a `startup_timeout` setting, defaulting to five seconds and excluding executable downloads.

- `original_execution_run_id()` on workflow context, the run ID recorded on the `WorkflowExecutionStarted` event. Unlike `run_id()`, this value is preserved across workflow resets.

- OpenTelemetry client tracing can opt into encoding its own headers with the configured client codec using `OpenTelemetryPlugin::builder().encode_client_headers(true)`. User-provided client headers are unchanged.

### Changed

- Poller pools now report their poller target to the server on each poll and in the worker heartbeat: the current target for autoscaling pools, the configured maximum for fixed-size pools. (We'll use this count on the server side for now for load balancing pollers between workers, and for creating a per-worker poller count metric.)

- Updated workflow and activity macros to syn 3 for improved Rust syntax compatibility.

### :boom: Breaking Changes

- Workflow replay now reports nondeterminism when a scheduled Nexus operation's service or operation differs from the command that produced it.

### Fixed

- `temporal.api.sdk.v1` messages are capable of serialization to proto JSON, so their JSON field names are camel case rather than snake case and the binary encoding is unchanged. They previously could not be deserialized from the camel case that other Temporal SDKs and protobuf tools emit, and both spellings are now accepted.

- Local activities still running when their workflow is evicted or the worker shuts down now always receive a cancellation. Local activities no longer retry ordinary failures or start-to-close timeouts after cancellation has been requested, matching non-local activities. Workflow code no longer observes a spurious local activity cancellation when its run is evicted or completes while the local activity is backing off between retries.

- Resource-based worker tuning now reads CPU usage and quotas from standard cgroup v1 mounts, preventing host CPU measurements from understating container load when cgroup v2 files are unavailable.

- Execute Update calls, including `Client::execute_update_with_start_workflow`, now request completion in the initial RPC to avoid an unnecessary round trip to retrieve the result.

- Workflow tasks containing only rejected updates no longer start pending local activities while reconstructing workflow state.

- Workflow code, including pending `wait_condition` futures, is no longer polled in a workflow task that only delivers updates and rejects all of them.

- Evicting a workflow while some local activities are still running now preserves results already delivered to workflow code, rather than panicking or losing those results.

- Workers using a custom metrics backend now report task-slot and poller counts correctly in worker heartbeats, rather than reporting zero when the backend does not expose its labels.

- Avoid scanning the workflow cache when no workflow tasks are waiting for a cache slot, reducing workflow processing CPU overhead with large caches.

- `Worker::run()` now waits for spawned activity tasks to finish before returning, including when running fails.

- Fixed queries timing out when several requests are queued while a workflow is being evicted from the worker cache.

- Legacy queries no longer execute local activities while reconstructing workflow state, avoiding duplicate activity executions and stalled workflows.

- Ephemeral dev and test servers now complete the automatic port reservation handshake on Linux and macOS before starting, avoiding intermittent address-in-use failures.

- Downloading an ephemeral dev or test server binary now retries transient HTTP failures, such as a `503` returned while a release is rolling out, with backoff instead of failing on the first attempt.

- Schedule updates preserve codec-encoded arguments, headers, and memo in retained workflow actions instead of resending decoded payloads. The schedule's response memo remains decoded.

- Ephemeral server startup now enforces its elapsed-time deadline even when a connection stalls, and startup timeout messages include the last connection error when available.

- Workflows paused before a scheduled workflow task starts now resume after unpause instead of failing during history replay.

- A query or other workflow task that arrives while a workflow waits on a local activity no longer causes the current workflow task to be lost and time out, which could leave the workflow stuck on a nondeterminism error.

- Prevent Nexus worker shutdown from hanging if a task completion future is dropped or its response is rejected as malformed. Dropping an in-flight completion logs an error and panics when debug assertions are enabled; callers must still await completion to preserve RPC delivery.

- Workflows now run static summaries and details through a client's data converter and payload codec. Before they used a default PayloadConverter so describe() failed on summaries that a codec encoded (when using cross SDK workflows).

### Security

- Update Wasmtime to 48.0.7 to fix a potential sandbox escape on aarch64 when running Wasm workflows (GHSA-mghf-wjfp-p5xm). Only the experimental `wasm-workflows` feature now requires Rust 1.95 or later; the SDK's MSRV remains Rust 1.92.

## [1.1.0] - 2026-10-06

### Added
- `WorkflowStartOptions::versioning_override` and
  `WorkflowUpdateWithStartOptions::versioning_override` support pinned, auto-upgrade, and
  one-time deployment routing for client-started workflows, including signal-with-start and
  update-with-start. Pinned and auto-upgrade overrides require Temporal Server 1.28.0 or later;
  one-time routing requires Temporal Server 1.32.0 or later.
- Experimental `ChildWorkflowOptions::versioning_override` can pin, auto-upgrade, or one-time
  route a child workflow independently of its parent, using `VersioningOverride`. Requires
  Temporal Server 1.32.0 or later. Rejected overrides are reported as
  `StartChildWorkflowExecutionFailedCause::InvalidVersioningOverride`; missing child namespaces
  are now distinguished by `StartChildWorkflowExecutionFailedCause::NamespaceNotFound`.

### Fixed
- `temporalio-common`'s build script now generates its payload-visitor implementations in a
  stable order. The generated code was emitted in `HashSet`/`HashMap` iteration order, so its
  content changed on every build and a compilation cache such as sccache missed
  `temporalio-common` and every crate downstream of it on every build.
- Autoscaled task pollers now preserve polling concurrency after transient cancellations and
  timeouts while still applying retry backoff.
- Workflow `start_update` now waits for acceptance before returning a handle, retrying successful
  responses below Accepted with the same encoded request and update ID.
- Newly recorded local activity results preserve their activation grouping during replay, preventing
  workflows that wait for the first completion from receiving a result on the wrong activity handle.
  Histories recorded without grouping information retain the previous replay behavior.
- Sticky workflow backlog no longer prevents normal pollers from using capacity after sticky
  pollers reach their polling limit.
- Workflow task failures are now reported to the server only on a task's first attempt, no
  matter why the task failed. Previously a completion rejected for exceeding the worker's payload
  size error limit, or a failure to fetch workflow history, was re-reported on every retry.
- The `temporal_workflow_task_execution_failed` metric now counts every failed workflow task
  attempt, including ones whose failure was not sent to the server, and tags size-related failures
  with their specific `failure_reason` (`GrpcMessageTooLarge`, `PayloadsTooLarge`,
  `RequestTooLarge`) on every path.
- Adds experimental OpenTelemetry integration tracing client, Workflow, and Activity operations
  and propagating trace context across Temporal invocations. Use `OpenTelemetryPlugin::builder()`
  with the `experimental` and `opentelemetry` features to configure a `SimplePlugin`.

## [1.0.0] - 2026-09-04

### Changed
- Published Rust SDK crates now declare their minimum supported Rust version: Rust 1.92 for
  `temporalio-sdk`, and Rust 1.88 for the other crates.

### Added
- `temporalio-client` now provides a `vendored-protox` feature for compiling protobuf definitions
  with `protox`, allowing client and Rust SDK builds without an installed `protoc`.
- `CancelExternalWorkflowError` and `workflow_interceptors::CancelExternalWorkflowResult`
  for use in interceptors.
- `WorkflowContextKey` and context-value scopes provide replay-safe, workflow-run-owned context
  storage for application code and workflow interceptors. Values survive async suspension while
  remaining isolated between concurrent branches and signal/update handlers. Read-only workflow
  views can observe values established by synchronous inbound interceptors, and outbound
  interceptors can use values to propagate metadata to activities, child workflows, signals,
  Nexus operations, and continue-as-new runs.

### Breaking Changes
- `ActivityEnvironmentBuilder` no longer accepts a `tokio_util::sync::CancellationToken`.
  Use `ActivityEnvironment::cancel` to cancel activities running in the test environment.
- `ChildWorkflowStartError::StartFailed` now reports an SDK-owned, non-exhaustive
  `StartChildWorkflowExecutionFailedCause` instead of a generated protobuf enum. Add a wildcard
  branch when matching the cause.
- Client options now use client-owned, non-exhaustive `WorkflowIdReusePolicy`,
  `WorkflowIdConflictPolicy`, `QueryRejectCondition`, `ArchivalState`, and
  `HistoryEventFilterType` enums instead of generated protobuf enums. Add wildcard branches when
  matching these types.
- `ActivityError`, `PayloadConversionError`, `ActivityExecutionError`,
  `ChildWorkflowStartError`, `ChildWorkflowExecutionError`, and `WorkflowSignalError` are now
  non-exhaustive. Add wildcard branches when matching these enums.
  for use in interceptors, with `WorkflowCancelFailureError` exposing the decoded cancellation
  failure.
- `WorkflowSignalError::NotFound` and `CancelExternalWorkflowError::NotFound` let workflows
  distinguish a missing signal or cancellation target from other delivery failures.

### Breaking Changes
- `temporalio-sdk` now exposes SDK-owned worker tuner and slot supplier types instead of
  re-exporting the corresponding `temporalio-sdk-core` traits.
- `temporalio-sdk` now owns its runtime, polling, workflow-error, worker-validation, and local test
  server configuration types instead of re-exporting their `temporalio-sdk-core` equivalents.
  `TokioRuntimeBuilder` is non-exhaustive and provides a builder for construction. Unrelated Core
  worker configuration and replay helpers are no longer re-exported by the SDK.
  `PollerBehavior::Autoscaling` now holds builder-created `AutoscalingOptions`.
- `Runtime::from_current_tokio` replaces `Runtime::new_assume_tokio` as the preferred constructor.
  The old name remains as a deprecated alias, but now returns `RuntimeError` instead of
  `anyhow::Error`.

### Fixed
- `Runtime::from_current_tokio` now returns `RuntimeError::NoCurrentTokioRuntime` when called
  without an active Tokio runtime instead of panicking.
- `Memo::keys` and `SearchAttributes::keys` now iterate in lexicographic order so workflow
  decisions based on collection traversal remain deterministic during replay.

## [0.8.0] - 2026-09-02

### Breaking Changes
- `SdkWakeGuard` is no longer `Send` or `Sync`, preventing the thread-local guard from being moved
  to or referenced from another thread.
- `WorkflowContextView` and the containing `PatchActivationInput` are no longer `Send` or `Sync`
  because workflow context views now share single-threaded workflow randomness with replay-sensitive
  SDK integrations.

### Added
- `DefaultFailureConverter::new(true)` moves failure messages and stack traces into encoded
  attributes so payload codecs can encrypt them.
- `LocalActivityOptions::include_arguments_in_marker` allows Rust workflows to opt in to
  recording local activity arguments in Workflow history.
- `WorkflowContext::random_stream`, `SyncWorkflowContext::random_stream`, and
  `WorkflowInterceptorContext::random_stream` provide deterministic, workflow-run-scoped
  pseudo-random streams isolated by a stable caller-supplied name. Repeated lookup continues a
  named stream without consuming the workflow's default randomness or any other named stream.
- `WorkflowHandle::get_update_handle` creates a typed handle for an existing Workflow Update from
  its update ID, allowing callers to wait for the result independently of the original handle.
- `WorkflowContext::all_handlers_finished` and `SyncWorkflowContext::all_handlers_finished` let
  Rust workflows wait for active signal and update handler chains before completing or continuing
  as new.
- `WorkflowStartOptions::memo` attaches a non-indexed memo when starting a workflow, using the
  same `MemoValues` type already used by continue-as-new and `WorkflowContext::upsert_memo`.
  Values are serialized with the client's payload converter and codec, matching how `describe`
  and `list` read them back.
- `MemoValue` and `MemoValues` are now exported from `temporalio_common` as well as
  `temporalio_workflow`, so the same types can be used from clients and workflows.
- The `temporal_activity_execution_failed` and `temporal_local_activity_execution_failed` worker
  metrics now carry a `failure_reason` attribute. Each is now split into one time series per
  reason, which may affect existing dashboards.
- Workflow task completions larger than the gRPC request size limit are now paginated automatically when the namespace supports it. Paginated workflow task completions require Temporal Server 1.32.0 or later.
- Update-with-Start support: `Client::start_update_with_start_workflow` and
  `Client::execute_update_with_start_workflow` start a workflow and send it an update in one atomic
  operation. `WorkflowUpdateWithStartOptions` requires an ID conflict policy (use `UseExisting` to
  attach an update to an already-running workflow), provides distinct start and update headers,
  and controls the atomic RPC. The operation can be intercepted via
  `ClientInterceptor::update_with_start_workflow`.

### Breaking Changes :boom:
- `DefaultFailureConverter` is no longer a unit struct. Use `DefaultFailureConverter::default()` instead.
- `WorkflowHandle::fetch_history` now returns a lazy `WorkflowHistory` stream instead
  of eagerly fetching every history page. Use `WorkflowHistory::into_events` if eager fetching
  is desired.
- `WorkflowHistory::to_json` is now async, `WorkflowHistoryError` reports fetch and JSON conversion failures; and the eager `events`,
  `Clone`, and `From<WorkflowHistory> for History` APIs have been removed. Replay results expose
  their eagerly fetched events through `ReplayHistory`.
- Rust SDK APIs previously marked experimental now require the `experimental` Cargo feature. This
  includes:
  - Nexus operation caller and workflow interceptor APIs, including `NexusOperationOptions`,
    `NexusOperationCancellationType`, `StartedNexusOperation`, the workflow-context start methods,
    and the `WorkflowInterceptor::start_nexus_operation` hook and input/result types.
  - Worker deployment versioning APIs: `ContinueAsNewVersioningBehavior`,
    `ContinueAsNewOptions::initial_versioning_behavior`,
    `WorkflowContext::target_worker_deployment_version_changed`, and
    `SyncWorkflowContext::target_worker_deployment_version_changed`.
  - Client, worker, and workflow replayer plugin APIs.
  - Client payload warning thresholds (`PayloadLimitsOptions` and
    `ConnectionOptions::payload_limits`) and `WorkerOptions::disable_payload_error_limit`.
  - Patch activation callback types and the corresponding worker option.
  - Worker lifecycle interception APIs (`WorkerInterceptor`, its input types and registration
    methods, and `ReturnWorkflowExitValueInterceptor`).
  - Event Group marker fields on activity, local activity, child workflow, timer, and external
    signal options.
- The following types are now non-exhaustive: `Priority`, `WorkerDeploymentVersion`,
  `WorkerCallbacks`, `WorkflowExecutionInfo`, `ActivityCloseTimeouts`,
  `ActivityExecutionDecodeHint`, child-workflow and signal decode hints,
  `SerializationContext`, `SerializationContextData`, `PayloadConverter`, `IncomingError`,
  `ScheduleSpec`, and `ScheduleOverlapPolicy`. Construct structs using their respective builders
  or constructors (`WorkerCallbacks::new`, `ActivityExecutionDecodeHint::new`, or
  `SerializationContext::new`); use `Default` for `PayloadConverter`; and add wildcard branches
  when matching enums.
- `SerializationContextData::{Workflow, Activity, Nexus}` now contain corresponding context
  structs. `SerializationContextData` is no longer `Copy`.
- Renamed `ActivityCloseTimeouts::Both` to `ActivityCloseTimeouts::ScheduleAndStartToClose`.
- Removed the unused `ActExitValue` type. Use `ActivityError::WillCompleteAsync` to mark an
  activity for asynchronous completion.
- Removed the test-only `FailOnNondeterminismInterceptor` from the public Rust SDK API.
- Environment configuration values (`DataSource`, `ClientConfig`, and related profile, TLS, and
  codec types) are now non-exhaustive. Use their `bon` builders to construct configuration structs,
  and add a wildcard branch when matching `DataSource`.
- Values stored in a `MemoValue` must now be `Send + Sync`. It previously held its value in an
  `Rc` and now uses an `Arc`, so that memos can be built outside a workflow and handed to the
  client. Only affects memo values that are themselves non-`Send`/non-`Sync`, such as those
  holding an `Rc` or `RefCell`.

- `Client::signal_with_start_workflow` starts a workflow and sends a typed signal atomically.

### Breaking Changes :boom:

- Signal-with-start is now invoked with `Client::signal_with_start_workflow`; remove uses of
  `WorkflowStartOptions::start_signal` and `WorkflowStartSignal`.

### Fixed
- `Worker` shutdown no longer loses an activity result it was still reporting to the server. If
  shutdown raced such a completion — most likely while the activity's final heartbeat RPC was
  still in flight — the worker could strand the completion forever: debug builds panicked with
  `Waiting for all slot permits to release took too long!`, and release builds logged that error
  and dropped the result, leaving the server to time the activity out before retrying it.
  Shutdown now drains in-flight completions first.
- Standalone activity result and describe APIs now apply the configured payload codec when
  decoding failures, so encoded failure attributes and details are restored correctly.
- The default payload converter now serializes Serde `null` values such as `Option::None` as
  `binary/null` and accepts both `binary/null` and legacy `json/plain` null payloads.
- The Prometheus exporter now respects `PrometheusExporterOptions::counters_total_suffix`,
  appending `_total` to counter metric names when enabled.
- Workflow start requests now include the client's identity.
- An activity failure caused by oversized final heartbeat details is now counted in the
  `temporal_activity_execution_failed` metric as `failure_reason="PayloadsTooLarge"`. Previously it
  was counted under the reason for the failure the activity itself reported, and was not counted at
  all when that failure was benign, even though the worker reported a payload-limit failure to the
  server.
- Workers configured with a small `max_cached_workflows` no longer briefly stop accepting new
  workflows. Sticky workflow-task pollers could consume every workflow-cache permit and starve the
  non-sticky poller, so the worker would stop picking up new workflows until a poll timed out (up to
  ~60s). The poll balancer now reserves a non-sticky slot against the cache size rather than the
  slot-supplier size.
- The default payload converter now encodes `Vec<u8>` and `Option<Vec<u8>>` as `binary/plain` when
  present.

## [0.7.0] - 2026-08-17

### Added
- Support for running Standalone Activities in Rust SDK Worker.
- Client methods for starting and managing execution of Standalone Activities.
- `WorkflowTermination::cancelled_with_details` for recording structured details when a Workflow
  Execution completes as cancelled.
- `LoggerFormat` for selecting compact, pretty, or JSON Core console log output. Configured log
  filters continue to apply to JSON output.
- The Rust SDK now has an optional `testing` feature with a typed activity test environment and
  local or external workflow test environments. Local workflow environments manage a Temporal CLI
  dev server and expose shutdown through their local-server type state.
- Worker heartbeats now report the SDK runtime, hosting environments, operating system, and
  architecture once per worker, retrying until the first successful delivery. Runtime options can
  disable this reporting, and language SDK bridges can supply their own runtime details. The Rust
  SDK exposes separate runtime options that omit bridge-only runtime overrides.
- `RpcOptions::builder()` for constructing per-call RPC options.
- `DnsLoadBalancingOptions::builder()` for configuring DNS re-resolution intervals.
- Experimental plugin APIs for packaging reusable client and worker configuration, including data
  converters, interceptors, activities, workflows, and automatic propagation from clients to
  workers.
- `WorkflowCancellationToken` for deterministic cancellation of workflow operations.
- `WorkflowContext::wait_condition_with_options` and `WaitConditionOptions` for waiting with a
  custom cancellation token.
- Support for dynamic client certificate resolution via `TlsOptions::client_cert_resolver`, which
  accepts an `Arc<dyn ResolvesClientCert>` for per-handshake mTLS certificate selection. This enables
  transparent certificate rotation without process restarts — useful for short-lived certificates
  managed by Vault, cert-manager, or HSM-backed signers. `ResolvesClientCert`, `CertifiedKey`, and
  `SignatureScheme` are re-exported from the crate root for convenience.
- Worker heartbeats now report the SDK runtime, hosting environments, operating system, and
  architecture once per worker, retrying until the first successful delivery. Set
  `RuntimeOptions::disable_environment_info` to turn the reporting off.
- Workers now log a `[TMPRL1104]` warning when a workflow task takes longer than 5 seconds. Set
  `TEMPORAL_WORKFLOW_TASK_DURATION_WARN_SECONDS` to change the threshold.
- `SignalWorkflowOptions::summary` attaches a single-line summary to a signal sent to another
  workflow, which the UI and CLI display alongside the resulting history event.

### Changed
- Cancellation errors propagated after workflow cancellation now complete the workflow as cancelled
  instead of failed.
- `WorkflowReplayer` for workflow history replay, including JSON history helpers
  and worker-plugin configuration.
- Experimental worker lifecycle interception through `WorkerInterceptor::run_worker` and
  `WorkerInterceptor::with_workflow_replay_worker`.

### Breaking Changes :boom:
- `WorkflowTermination::Cancelled` now has an optional `details` field. Use
  `WorkflowTermination::cancelled()` to construct a cancellation without details.
- Changes to `ActivityInfo`: instead of `workflow_namespace`, `workflow_execution` and `run_id`,
  there is now `namespace`, `workflow_id`, `workflow_run_id` and `activity_run_id`.
  Also, `workflow_type` is now `Option<String>`.
- `ActivityIdentifier::ById` was split into 2 variants, `ByIdWorkflow` and `ByIdStandalone`.
  `ActivityIdentifier::by_id` method was renamed to `by_id_workflow`, and `by_id_standalone`
  was added.
- `anyhow::Error` no longer converts directly into `WorkflowTermination`. Wrap an error in
  `ApplicationFailure` to explicitly fail the Workflow Execution.
- `OutgoingWorkflowError` now has a dedicated `PayloadConversion` variant. Converting activity,
  child-workflow, and signal errors lifts their payload-conversion variants into it.
  `OutgoingError`, `OutgoingActivityError`, and `OutgoingWorkflowError` are now non-exhaustive;
  downstream matches must include a wildcard arm.
- Removed `InterceptorWithNext`. Register worker interceptors as an ordered vector instead.
- Ephemeral server APIs now return `EphemeralServerError` instead of `anyhow::Error`, and dev-server
  log format and level use the non-exhaustive `DevServerLogFormat` and `DevServerLogLevel` enums.
- Ephemeral server APIs now return the operation-oriented `EphemeralServerError` instead of
  `anyhow::Error`.
- Activity macro support now exposes instance requirements through `ExecutableActivity`; the
  redundant `HasOnlyStaticMethods` marker trait has been removed.
- `Worker::run` now returns `WorkerRunError` instead of `anyhow::Error`.
  Non-validation failures are reported as `WorkerRunError::Fatal` with a message and source.
- `Logger::Console` now requires a `format: Option<LoggerFormat>` field. Use `None` to preserve the
  previous behavior, including support for `TEMPORAL_CORE_PRETTY_LOGS`.
- `CancellableFuture` and `CancellableFutureWithReason` now use the inherited `Future::Output`
  associated type instead of a generic output parameter.
- `TimerOptions` is now tagged with `#[non_exhaustive]`. Use
  `TimerOptions::builder(duration)` to construct timer options. Passing a `Duration` directly to
  `WorkflowContext::timer` remains supported.
- `RetryOptions` is now tagged with `#[non_exhaustive]`. Use `RetryOptions::builder()` to
  construct retry options.
- `HttpConnectProxyOptions` is now tagged with `#[non_exhaustive]`. Use
  `HttpConnectProxyOptions::new(target_addr)` to construct proxy options.
- `TlsOptions` is now tagged with `#[non_exhaustive]`. Use `TlsOptions::builder()` to construct
  TLS options.
- `ClientTlsOptions` is now tagged with `#[non_exhaustive]`. Use `ClientTlsOptions::builder()` to
  construct client TLS options.
- `ClientKeepAliveOptions` is now tagged with `#[non_exhaustive]`. Use
  `ClientKeepAliveOptions::builder()` to construct keep-alive options.
- `PayloadLimitsOptions` is now tagged with `#[non_exhaustive]`. Use
  `PayloadLimitsOptions::builder()` to construct payload limit options.
- `RegisterNamespaceOptions` is now tagged with `#[non_exhaustive]`. Continue using
  `RegisterNamespaceOptions::builder()` to construct namespace registration options.
- `LoadClientConfigOptions` is now tagged with `#[non_exhaustive]`. Use
  `LoadClientConfigOptions::builder()` to construct client configuration loading options.
- `LoadClientConfigProfileOptions` is now tagged with `#[non_exhaustive]`. Use
  `LoadClientConfigProfileOptions::builder()` to construct profile loading options.
- `ClientConfigFromTOMLOptions` is now tagged with `#[non_exhaustive]`. Use
  `ClientConfigFromTOMLOptions::builder()` to construct TOML parsing options.
- `OtelCollectorOptions` is now tagged with `#[non_exhaustive]`. Use
  `OtelCollectorOptions::builder()` to construct OpenTelemetry collector options.
- `PrometheusExporterOptions` is now tagged with `#[non_exhaustive]`. Use
  `PrometheusExporterOptions::builder()` to construct Prometheus exporter options.
- `WorkerDeploymentOptions` is now tagged with `#[non_exhaustive]`. Use
  `WorkerDeploymentOptions::new(version)` to construct worker deployment options.
- `LocalActivityOptions` is now tagged with `#[non_exhaustive]`. Use
  `LocalActivityOptions::builder()` to construct local activity options.
- `NexusOperationOptions` is now tagged with `#[non_exhaustive]`. Use
  `NexusOperationOptions::builder()` to construct Nexus operation options.
- `WorkflowContext::wait_condition` now returns `Result<(), WorkflowCancellationError>` instead of
  `()` so that workflow cancellation can be propagated to the caller.
- `WorkflowUpdateWaitStage` and `WorkflowStartUpdateOptions::wait_for_stage` have been removed.
  `start_update` now always waits for the update to be accepted; use `execute_update` to wait for
  completion.
- Workflow and activity implementations must now be registered through `WorkerOptions` before
  constructing a `Worker`; the corresponding registration methods on `Worker` have been removed.
- `Worker::run` now returns `WorkerRunError` instead of `anyhow::Error`.
  Non-validation failures are reported as `WorkerRunError::Fatal` with a message and source.

### Fixed
- Rust SDK workers now warn when autoscaling task polling encounters errors continuously for one
  minute. Repeated warnings use exponential backoff up to 15-minute intervals and stop after
  polling recovers.
- Unhandled workflow payload conversion errors now fail the Workflow Task so it can retry instead
  of failing the Workflow Execution. Workflows may still explicitly handle these errors.
- Workers no longer send worker heartbeats or appear in centralized heartbeat reports before
  `Worker::run` begins.
- Local activity resolutions are now delivered to workflows as each activity completes instead of
  waiting for every local activity in the workflow task. This allows sequences of short local
  activities to make progress while a long-running local activity executes in parallel, while
  preserving the resolution ordering recorded in existing histories during replay.
- Try-cancel child workflows no longer cause nondeterminism when they complete or fail after their
  cancellation was requested.
- Panics from update validators now reject the update instead of repeatedly failing workflow
  tasks.
- Workers with `max_cached_workflows` set to 0 no longer stall when a local activity resolves while
  the resolution for an earlier one is still being delivered.
- Rust SDK workers now derive enabled task types from registered workflows and activities. The
  task types can no longer be configured separately, preventing mismatched poll loops from hanging
  worker shutdown.

## [0.6.0] - 2026-08-04

### Added
- `UntypedActivity` for invoking activities by a runtime activity type name with raw input and
  output payloads.
- Typed search attributes through `SearchAttributeKey`, `SearchAttributeUpdate`,
  `SearchAttributes`, and `Timestamp`. Workflow starts, child workflows, continue-as-new,
  workflow reads, and upserts now share this type-safe API.
- `ClientInterceptor` for observing, transforming, or short-circuiting high-level workflow,
  schedule, and async-activity client operations. Per-call `RpcOptions` can set gRPC metadata,
  timeouts, and retry behavior.
- `CoreRuntime` is now re-exported from `temporalio_sdk` as `Runtime`, with the remaining Core
  runtime and worker configuration types under `temporalio_sdk::runtime`, so workers no
  longer need a direct `temporalio-sdk-core` dependency. `Url` is also re-exported from
  `temporalio_client`.
- Workers can configure the maximum number of activity slots reserved for eager execution per
  workflow task with `WorkerOptions::max_eager_activity_reservations_per_workflow_task`.
- `WorkflowInterceptor` for observing, transforming, or short-circuiting inbound workflow calls
  and outbound operations.
- Schedule descriptions now expose their configured action via `ScheduleDescription::action()`,
  including start-workflow accessors for workflow type, task queue, workflow ID, raw argument
  payloads, and typed argument decoding through the client's data converter.
- Added the experimental `WorkerOptions::patch_activation_callback` option for controlling whether
  newly introduced patches activate during rolling deployments.
- `WorkflowContext::random` and `WorkflowContext::uuid4` for deterministic randomness in workflow.
- `ChildWorkflowOptions::builder` and `ChildWorkflowOptions::workflow_id` for constructing
  child workflow options.
- Added `connect_timeout: Option<Duration>` to `ConnectionOptions`.
- `ResourceController` and `ResourceBasedTunerConfig` allow resource controllers to be shared
  across multiple resource-based tuners.
- Workers are now automatically enrolled into poller autoscaling when the namespace advertises the
  `poller_autoscaling_auto_enroll` capability. This only applies to poller types left at their
  default (the worker set neither a fixed poller count nor a poller behavior); explicitly
  configured pollers are left unchanged.
- Updated the bundled Temporal API definitions through API 1.63.4

### Changed
- Renamed `start_activity` and `start_local_activity` to `execute_activity` and
  `execute_local_activity` to better explain semantics. Original methods remain as deprecated
  aliases for the new execute variants.
- `#[workflow(name = ...)]` is now rejected at compile time because it did not override the
  workflow type name. Use `#[run(name = ...)]` instead.

### Breaking Changes :boom:
- `ActivityDefinition::name` is now an instance method returning `&str` instead of an associated
  function returning `&'static str`. Manual implementations must update their method signature.
- `WorkflowStartOptions::search_attributes`, `ChildWorkflowOptions::search_attributes`, and
  `ContinueAsNewOptions::search_attributes` now use typed `SearchAttributes` instead of raw maps or
  protobuf values. `WorkflowContext::upsert_search_attributes` now accepts
  `SearchAttributeUpdate` values.
- `WorkflowExecution::search_attributes`, `WorkflowExecutionDescription::search_attributes`,
  `ScheduleDescription::search_attributes`, and `ScheduleSummary::search_attributes` now return
  typed `SearchAttributes` instead of raw proto search attributes. Missing search attributes are
  returned as an empty collection instead of `None`.
- Activity and child-workflow failure metadata now exposes activity and workflow type names as
  strings, and workflow executions as the Rust-native `WorkflowExecution` type. `ActivityInfo`
  uses the same Rust-native workflow execution type.
- Workflow status accessors and query rejection errors now use the Rust-native
  `WorkflowExecutionStatus` enum instead of generated protobuf types.
- Activity, child-workflow, and timeout errors now expose Rust-native `RetryState` and
  `TimeoutType` enums instead of generated protobuf enums.
- Workflow and worker options now use Rust-native cancellation, parent-close, workflow-ID reuse,
  versioning, and Nexus cancellation policy enums instead of generated protobuf enums.
- Child workflow cancellation now defaults to `WaitCancellationCompleted` instead of `Abandon`,
  aligning Rust with the Core-based SDKs and Java. Set `ChildWorkflowCancellationType::Abandon`
  explicitly to retain the previous behavior.
- Workflow and activity retry configuration and runtime information now use the Rust-native
  `RetryPolicy` type instead of the generated protobuf message.
- Workflow result failures now expose decoded `IncomingError` values, and cancellation and
  termination details use typed `WorkflowResultDetails` instead of raw payloads.
- Async activity completion, failure, cancellation, and heartbeat methods now convert typed Rust
  values with the client's data converter. Activity heartbeat details are exposed through the
  typed `ActivityHeartbeatDetails` wrapper.
- Workflow and schedule list/description memo accessors now return the typed `Memo` wrapper
  instead of raw protobuf memos.
- Workflow memo reads use the typed `Memo` collection. Upserts accept maps of optional
  `MemoValue`s, where `None` removes a key, and continue-as-new memo replacements use
  `MemoValues`.
- `ContinueAsNewOptions::headers` has been removed. Workflow interceptors can inspect or modify
  continue-as-new headers through `ContinueAsNewInput`.
- Removed the raw-protobuf `Namespace::into_describe_namespace_request` and
  `WorkerTaskTypes::to_task_queue_types` helpers. These conversions are now internal plumbing.
- `ActivityContext::new` and the raw-protobuf `WorkflowExecution::new` constructor are no longer public.
- `WorkflowContext::workflow_initial_info` and its synchronous counterpart are replaced by
  `info()`, which returns the Rust-native `WorkflowContextView` and includes typed workflow
  priority. The internal `BaseWorkflowContext::new` raw-protobuf boundary is now explicitly named
  `from_raw`.
- `WorkflowContextView` fields are now private and exposed through accessors. Parent workflow
  information now uses `NamespacedWorkflowInfo`, and root workflow information uses
  `WorkflowExecution`.
- Workflow count aggregation groups now provide positional typed `get` and `try_get` accessors
  for search attribute group values over raw payload access.
- Payload/memo size-limit enforcement (experimental), on by default. Workers now proactively
  validate outbound payload/memo sizes against namespace limits before sending to the server.
  If payload/memo-bearing fields exceed the warn threshold, the worker logs a warning; if over the
  error limit, the task completion is failed retryably instead of sent to the server. Both cases log
  `[TMPRL1103]` (at `WARN` and `ERROR` respectively).
  Previously these were sent and the server terminated the workflow / failed the activity
  non-retryably; failing retryably instead lets a corrected workflow or activity be redeployed and
  recover. A deterministically-oversized completion now retries per its retry policy rather than
  failing fast. Tune warn thresholds via `PayloadLimitsOptions`. Opt out of worker error enforcement
  with `WorkerOptions::disable_payload_error_limit`.
- Most of the low-level `temporalio_common::payload_limits` validation API is now internal,
  including the sink/validation traits, `CollectingSink`, and sizing helpers. `PayloadLimits` error
  thresholds are now byte counts where zero disables enforcement, rather than `Option<usize>`, and
  its default now disables all thresholds.
- `WorkflowContext::random_seed()` and `SyncWorkflowContext::random_seed()` have been removed.
  Use `random::<T>()` or `uuid4()` for deterministic workflow randomness instead.
- `ChildWorkflowOptions::workflow_id` is now `Option<String>`. Wrap explicit IDs in `Some(...)`;
  when omitted, the parent workflow generates a UUID child workflow ID.
- `ChildWorkflowOptions` is now tagged with `#[non_exhaustive]` so additional fields will not be breaking
  changes. Users should switch to `ChildWorkflowOptions::builder()` for constructing these options.
- `PayloadCodec::{encode, decode}` now return `Result<_, PayloadConversionError>`, allowing codecs to fail.
- `TunerHolderOptions::resource_based_options` has been replaced by
  `resource_based_config: Option<ResourceBasedTunerConfig>`.
- `WorkerConfig::{workflow,activity,nexus}_task_poller_behavior` and the corresponding Rust SDK
  `WorkerOptions` fields are now `Option<PollerBehavior>`. `None` means the poller was not explicitly
  configured and is eligible for automatic enrollment into poller autoscaling.
- High-level client methods that previously had no per-call controls now require `RpcOptions` or a
  new options type. This includes schedule handle operations, async-activity completion, failure,
  cancellation, and heartbeat, and `WorkflowUpdateHandle::get_result`.

### Fixed
- `RuntimeOptions::default()` now uses the same 60-second worker heartbeat interval as the
  builder default.
- Workflow tasks no longer livelock when a burst of ready async operations exhausts Tokio's
  cooperative scheduling budget.
- OTLP metric export failures are now logged through Core telemetry when OpenTelemetry's periodic
  metric reader reports an export error.
- Worker heartbeat now samples host CPU/memory at the heartbeat interval (only when enabled) rather
  than every 100ms.
- `WorkflowContext::force_task_fail` calls will be respected over a completion if both happen in the same poll
- Workers no longer advertise a worker control task queue unless the namespace supports worker
  heartbeats and commands and the built-in Nexus command worker is running.
- `GetSystemInfo` connection initialization now only falls back to empty server capabilities when
  `UNIMPLEMENTED` indicates the RPC method is missing, including the message format produced by
  Node gRPC servers. Other `UNIMPLEMENTED` responses are reported as connection errors.
- Connection initialization now retries once with gRPC compression disabled if the eager
  `GetSystemInfo` call fails because the server cannot decompress gzip.
- SDK flags already recorded in workflow history are honored even when current server capabilities
  do not advertise SDK metadata support.
- C-bridge worker shutdown no longer intermittently fails finalization because an asynchronous
  poll, completion, or validation callback still holds a worker reference.
- The `task_slots_used` metric no longer reports a stale, off-by-one value when a task slot is
  released.
- The internal Nexus worker-command poller no longer sends unsupported worker-versioning metadata.
- Resource-based tuners running in cgroups now gate slot admission on anonymous memory instead of
  total current memory, so reclaimable page cache does not permanently starve slot admission.
- Worker shutdown waits for local activities already queued for dispatch instead of dropping them.
- Failed workflow-history fetches that finish after zero-cache eviction now fail the workflow task
  with its preserved task token instead of dropping the token and blocking subsequent polls.

### Security
- Replaced the unmaintained `backoff` dependency with `backon` for exponential retry and poll
  backoff, clearing [RUSTSEC-2025-0012](https://rustsec.org/advisories/RUSTSEC-2025-0012) from
  downstream security audits. Retry timing is preserved: exponential growth,
  `randomization_factor` jitter, and the total retry-time budget behave as before.

## [0.5.0]

### Added
- `client()` and `workflow_handle()` helpers to `ActivityContext` for easily obtaining a Temporal client
- Exposed `backoff_start_interval` when continuing as new, which will delay the first task of the
  continued workflow by the configured interval.
- The `tls-ring` / `tls-aws-lc` features now also select the TLS crypto backend for the OTLP metric
  exporter (in addition to the gRPC service client). Previously the OTLP exporter hardcoded the `ring`
  backend regardless of the selected feature, which prevented producing a `ring`-free, `aws-lc-rs`-only
  (FIPS-capable) build. Building with `--no-default-features --features tls-aws-lc,otel` now yields a
  dependency tree free of `ring`.

### Fixed
- Awaiting a Nexus operation's result (`StartedNexusOperation::result()`) no longer trips
  nondeterminism detection ("a waker was invoked by a non-SDK source", TMPRL1100) on replay. The
  result future is a `Shared`, whose internal waker machinery must be polled inside an `SdkWakeGuard`
  (as `join_all` already is); it now is. Previously, a workflow that awaited a Nexus operation result
  and then kept running (e.g. parked on a `wait_condition`) would fail its workflow task whenever it
  was replayed — breaking queries and durable recovery for that execution.

### Breaking Changes
- The `ActivityContext` constructor now requires `ClientOptions`.
- Rust SDK `ApplicationFailure` and `WorkflowError` APIs now use boxed `std::error::Error` values instead of
  `anyhow::Error`.
