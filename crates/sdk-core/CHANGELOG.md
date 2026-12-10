<!--
High-level release notes.
Loosely based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

This file serves users of the other Temporal SDKs, whose workers and clients run on
Core. The repository-root CHANGELOG.md serves users of the Rust SDK.

Log a change here only if a user of one of those SDKs can observe it: different behavior,
an option surfaced to them, a new log or metric, a different interaction with the server.
The question is what the user sees, not which crate or which files your PR touched.

The Rust SDK runs on Core too, so a user-observable change in Core behavior normally
belongs in the root changelog as well, worded for each audience. What belongs only here is
what only the other SDKs' users can see — a Core capability the Rust SDK does not surface,
or a C-bridge change. A Rust-level API change that a language SDK absorbs inside its own
bridge, without its users noticing, belongs in neither file as a user-facing entry. If
language SDK maintainers still need to know about it (for example, a breaking change to a
Rust API their bridge calls), start the entry with `[lang-internal]`. Language SDKs do not
import those entries into their changelogs or release notes.

When your PR includes a user-facing change, add an entry below under the
appropriate heading (create the heading if it does not yet exist) in the
Unreleased section — never under a released version. Within each heading content
can be free-form. Feel free to include examples, links to docs, or any other
relevant information.

### Added            — new features
### Changed          — changes in existing functionality
### Deprecated       — soon-to-be-removed features
### Breaking Changes — removed or backwards-incompatible features
### Fixed            — notable bug fixes
### Security         — notable security fixes
-->

# Changelog

## Unreleased

### Added
* Workers that enable `speculative_workflow_task_on_activity_completion` can resume cached workflow code after a successful activity result without a new server Workflow Task. Eligible opted-in activities and timers can execute speculatively during the progress commit or during a leased server Workflow Task. Unversioned workers can use a compatible task queue, and versioned workers need a pinned deployment.
* Fixed Workflow Task failures with Activity-driven progress when a Task records an Activity and a Timer before its completion event.
* Opted-in ordinary activities can run before Workflow Task completion with ordered command and event reporting. Core retries within the Workflow Task budget and hands unfinished attempts to the server.
* Workers can opt into Workflow Task leases. Core uses a lease only when the Server grants it on the current task; otherwise normal Workflow Task deadlines and heartbeating apply. Core commits speculative work when a configured limit or external input requires it, and discards it when the Server invalidates the attempt.
* Cancellation of a speculative Activity can be recorded in the same Workflow Task as the result that triggered it.
* Core preserves the last heartbeat time and details when handing off a running speculative Activity, then uses the normal Activity heartbeat path with the adopted task token.
* Core routes push cancellation to a running Activity after handoff, even if the Activity does not heartbeat again.
* Pending speculative Timers hand off to the server when a Workflow Task checkpoints.
* Core serializes speculative results with workflow activations and freezes Activity ownership before sending a Workflow Task checkpoint.
* Patch markers and Memo or Search Attribute upserts no longer force a Workflow Task checkpoint during speculative execution.
* Core preserves Local Activity markers in order with speculative results so serial execution can continue in the same Workflow Task.
* Core retains runs with uncommitted speculative work even when the worker is configured with a zero-sized workflow cache.
* Core discards unfinished speculative Activities when their Workflow closes instead of handing them off.
* Core stops speculative Activity retries past Schedule-to-Close and records why retries stopped, using the Server's case-sensitive failure classification.
* Workers can opt in to omitting inputs from checkpoints for speculative Activities whose terminal result commits in the same Workflow Task as their schedule.
* On compatible Servers, one worker option enables deferral of recorded Timer and Activity cancellations and Update acceptance and completion. The Update checkpoint budget defaults to five seconds from Workflow Task receipt.
* Eligible speculative Activities and Timers can start together in a single Workflow activation.

### Changed
* The Core runtime defaults to sending worker heartbeats every 10 seconds instead of every minute. Language SDKs that supply their own runtime settings can override this interval.

### Fixed
* Canceling a speculative Activity in retry backoff no longer causes the Server to reject the Workflow Task checkpoint.
* Core checkpoints before the Server's Workflow Task lease deadline and falls back to Server Timers that cannot fit.
* Speculative activity progress now eagerly starts eligible follow-up activities returned by the server, avoiding a separate activity dispatch and persistence update per transition.
* Replayed Local Activity timeouts now report an Activity failure with the timeout as its cause,
  matching live execution.
* A cancellation request for an already terminated Child Workflow no longer fails the parent Workflow Task.
* Canceling an external Workflow Signal whose delivery has already failed no longer fails the
  sending Workflow Task.
* A Child Workflow with `WAIT_CANCELLATION_REQUESTED` now resolves as canceled when the server
  acknowledges the cancellation request. Existing histories retain their recorded replay behavior.

* With `WorkflowErrorType::Nondeterminism` in `workflow_failure_errors`, a workflow that lang fails
  for nondeterminism during replay now fails once, with lang's failure, and the completion has only
  that `FailWorkflowExecution` command. Previously, the next event in history could replace that
  failure with a nondeterminism error from Core, or add a second terminal command after it, which
  the server refused, so the workflow task timed out and later attempts failed it without failing
  the workflow. A nondeterminism error that Core finds during replay no longer sends lang's
  commands of the replayed task, such as its `CompleteWorkflowExecution`, next to Core's fail
  command.

## [0.12.0] - 2026-11-23

### Added
* Low-level Operator Service calls support namespace soft deletion, restoration, and restore
  progress queries.
* Cloud API bindings support v0.27.0, including user group memberships, projects,
  project-scoped custom roles, and caller rate limit operations.
* SDK bridges can opt in at build time to preserving workflow task boundaries during replay,
  for new workflows only. The mode is recorded on the first successful task completion and defaults to off.
  Core handles tasks with no activation jobs internally, without polling workflow routines; see
  [Disabling chunking](../../arch_docs/workflow_task_chunking.md#disabling-chunking).

### Fixed
* Nexus operations cancelled or timed out before starting retain their cancellation or timeout
  failure type even when the corresponding history event omits its failure.
* A Nexus operation cancelled with the `ABANDON` cancellation type that later completes, fails, or
  times out no longer fails workflow tasks with a nondeterminism error.
* Cancelling a Nexus operation with `ABANDON` or `TRY_CANCEL` before it starts now resolves it with
  a failed `ResolveNexusOperationStart` carrying a cancelled failure, instead of a
  `ResolveNexusOperation`. Core no longer sends a second resolution when the server later records
  the operation's start or outcome, which lang SDKs rejected as an unknown sequence number.
* With `WAIT_CANCELLATION_REQUESTED`, an operation whose cancel request fails is no longer resolved
  a second time when it later finishes.
* Workflows no longer get stuck failing workflow tasks when an activity cancelled with the
  `ABANDON` cancellation type later fails or times out. Those late outcomes are now ignored, as
  late completions of abandoned activities already were.
* Core and lang SDK flags sent with a workflow task completion that the server discards, such as
  an update rejected on the first task of a workflow started with a start delay, are no longer
  treated as recorded. Core keeps sending them with later completions until history records them.
  On a cached run, live and query activations still list lang flags that lang already reported in
  `available_internal_flags`, even before history records them, while activations that replay
  history list only the lang flags history has recorded, as a fresh replay would. Previously, a
  later `patched` call could fail replay with a nondeterminism error, and lang flags used afterward
  could be missing from history so that replay selected different flag-dependent behavior.
* Draining a metrics buffer after it has overflowed no longer panics with "You must initialize the reference before using it" (Python: `MetricBuffer.retrieve_updates`). Core already drops an instrument or attribute set when the buffer cannot accept its creation, and now also drops later recordings that depend on that dropped creation, so the next drain keeps working.
* Downloading an ephemeral dev or test server binary retries a transfer that breaks while the
  archive streams in, such as a reset connection, instead of failing the server start.
* A workflow whose first workflow task completion only rejects updates, such as an update rejected
  during a start delay, is now evicted from the cache afterward (reason `UNSPECIFIED`), because the
  server may discard that completion without recording it. Previously the cached workflow kept state
  from initialization that history never recorded, so it could fail a later task with a
  nondeterminism error when another worker had handled the first recorded task.
* A local activity that finishes while the SDK answers a query attached to a workflow task now
  records its result on the task that delivers it. This prevents replay nondeterminism when a
  signal or other event arrives before that task. Command-free task coalescing remains subject
  to [#1737](https://github.com/temporalio/sdk-rust/issues/1737).

### Changed
* [lang-internal] A successful activation completion for attached queries must include a query
  response. Core fails the workflow task if the SDK sends a success without one.
* [lang-internal] Updated the vendored API to `dc25bae`, including System Nexus WIT definitions
  compatible with current nexgen default expressions and workflow-target generation.
* Workflow task completions and failures set `resource_id` to `workflow:<workflow_id>`, on every
  page of a paginated completion. Activity task completions, failures, cancellations, and
  heartbeats set it to `workflow:<workflow_id>`, or `activity:<activity_id>` for a standalone
  activity. Worker heartbeats set it to `worker:<worker_grouping_key>`, the grouping key each
  heartbeat already reports in its host info. Proxies can identify the workflow, activity, or
  worker without decoding task tokens or heartbeat contents.

## [0.11.0] - 2026-11-09

### Added
* A local activity's `ActivityTask.Start` has `workflow_task` (field 21), with the started event
  id, attempt and start time of the workflow task in which Core dispatched it. `workflow_task`
  also has `previous_started_event_id`, `previous_attempt` and `previous_started_time`, which
  name the run's last completed workflow task, and `failed_tasks`, the started event ids of the
  run's last 100 failed or timed out workflow tasks. Retries that Core runs locally keep the
  value. Core leaves it unset for other activities.

### Fixed
* Cancelling a child workflow after it has continued-as-new now requests cancellation of the child's
  latest run rather than the original run, so the cancellation takes effect.

### Security
* Ephemeral server downloads now use `zip` 9.0 for ZIP extraction, replacing the 8.x dependency
  [yanked upstream for security issues](https://github.com/zip-rs/zip2/issues/1075#issuecomment-6209381974).

### Breaking Changes
* Core now rejects activation responses with a nondeterminism error if the activation contained
  only updates and the response rejects every update but also includes another workflow command.
  SDKs must return only update rejections when all validators reject an update-only activation.
* Replay detects changes to the service or operation of scheduled Nexus operations, reporting
  nondeterminism while retaining compatibility with histories recorded before these checks.

### Fixed
* Slot gauges now reflect the current number of used and available slots after concurrent worker updates.
* A workflow task failure reported with the cause `WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE`
  is now counted on `workflow_task_execution_failed` with `failure_reason="ExternalStorageError"`,
  matching activity failures with the storage cause. It was previously counted as `WorkflowError`.
* Ephemeral dev and test servers now complete the automatic port reservation handshake on Linux
  and macOS before starting, preventing intermittent address-in-use errors during TCP teardown.
* Downloading an ephemeral dev or test server binary now retries transient HTTP failures, such as a
  `503` returned while a release is rolling out, with backoff instead of failing on the first attempt.
* Resource-based worker tuners now read CPU usage and quotas from standard cgroup v1 mounts. Workers
  on cgroup v1 systems no longer fall back to host CPU usage and admit work based on understated
  container load.
* Preserve queued queries across workflow eviction so requests for the same run are answered instead of silently dropped.
* Dev and test server startup now stops waiting at the configured deadline even if a readiness
  request stalls. Timeout messages include the last connection failure when available.
* Workers with large workflow caches avoid unnecessary CPU usage when no workflow tasks are waiting
  for a cache slot.
* Rejection-only update tasks no longer dispatch local activities resumed from replay before
  validation, allowing those tasks to remain unrecorded in workflow history.
* Preparing a legacy query now remains in replay mode, preventing unrecorded local activity
  attempts that could execute twice or leave the workflow stuck.
* Worker heartbeats now report correct task-slot and poller counts when using buffered or custom
  metrics backends, including the Python SDK's `MetricBuffer`. Previously these counts could
  remain `0` because heartbeat accounting depended on reading labels from backend-owned attributes.
* Local activities still running when their workflow is evicted or the worker shuts down now
  always receive a cancellation. Local activities no longer retry ordinary failures or
  start-to-close timeouts after cancellation has been requested, matching non-local activities.
  Workflow code no longer observes a spurious local activity cancellation when its run is evicted
  or completes while the local activity is backing off between retries.
* Workers no longer panic when evicting a workflow with buffered local activity results. Completed
  activations' output is recorded before eviction, without recording eviction-induced cancellations.
* A workflow task that arrives while a workflow waits on a local activity, such as a legacy query,
  now waits until the current workflow task is reported. Previously it replaced that workflow task
  ("Trying to send a new WFT for a run which already has one!"), which then timed out on the server
  and could leave the workflow stuck on a nondeterminism error.
* Workers now replay workflows paused before a scheduled task starts, allowing those workflows to
  make progress after unpause.

### Added
* Client environment config profiles include the raw TOML tables under `profile.<name>.ext`,
  keyed by extension name, for SDK envconfig extensions. Strict mode accepts any content under
  `ext`. The C bridge's profile JSON includes them as an `ext` object, with TOML datetimes as
  strings.
* The C bridge's shared dev and test server options accept a startup timeout in milliseconds,
  with zero selecting the five-second default.
* The OTLP metrics exporter can export histograms as OpenTelemetry exponential histograms, which
  Prometheus-compatible backends store as native histograms, when an SDK enables the option,
  including through the C bridge. It applies to every histogram, including custom ones, and names
  each series with a suffix, `_native` by default, so it never shares a name with the fixed-bucket
  series it replaces. It cannot be combined with histogram bucket overrides. Explicit buckets
  remain the default.

### Changed
* Poller pools now report their poller target to the server on each poll and in the worker
  heartbeat: the current target for autoscaling pools, the configured maximum for fixed-size
  pools. (We'll use this count on the server side for now for load balancing pollers between
  workers, and for creating a per-worker poller count metric.)

## [0.10.0] - 2026-10-06

### Added
* Child workflow commands, including those submitted through the C bridge, support pinned,
  auto-upgrade, and one-time worker deployment versioning overrides on Temporal Server 1.32.0
  or later. Child-start resolutions distinguish invalid versioning overrides and missing
  namespaces from other start failures.

### Fixed
* Task-poll targets no longer decrease after cancelled or timed-out polls. Affected pollers still
  retain their slot during backoff, while resource-exhaustion errors still reduce the target.
* Replay now preserves which local activity results were delivered together for newly recorded
  histories. This prevents local activity scheduling which was conditional on local activity
  resolution order from assigning recorded results to different handles. Older markers keep their
  existing behavior.
* Workflow poll balancing now lets non-sticky pollers use capacity after sticky pollers reach their
  configured or autoscaled polling limit.
* Every path that fails a workflow task now only reports the failure to server
  on the task's first attempt, and later attempts are left to time out. Previously `PayloadsTooLarge`
  failures and history fetch failures were re-reported on every attempt.
* The `workflow_task_execution_failed` metric is now recorded for every failed workflow task
  attempt, including attempts whose failure was not sent to the server, and its `failure_reason`
  tag distinguishes `GrpcMessageTooLarge`, `PayloadsTooLarge`, and `RequestTooLarge` on every path.

## [0.9.0] - 2026-09-04

## [0.8.0] - 2026-09-02

### Added
* External workflow signal and cancellation resolution activations now include the typed server
  failure cause alongside the existing failure.
* Language SDKs can opt in to recording local activity arguments in the local activity marker's
  `input` detail.
* Core console logs can now be emitted as newline-delimited JSON when an SDK selects the JSON log
  format. Configured log filters continue to apply to JSON output.
* Workflow completion-as-cancelled commands can now carry details for recording on the terminal
  history event.
* Worker heartbeats now report the SDK runtime, hosting environments, operating system, and
  architecture once per worker, retrying until the first successful delivery. Runtime options can
  disable the reporting.
* Workers now log a `[TMPRL1104]` warning when a workflow task takes longer than 5 seconds. Set
  `TEMPORAL_WORKFLOW_TASK_DURATION_WARN_SECONDS` to change the threshold.
* Core now supports attaching `EventGroupMarker`s to most workflow commands.
* The `temporal_activity_execution_failed` and `temporal_local_activity_execution_failed` worker
  metrics now carry a `failure_reason` attribute. Each is now split into one time series per
  reason, which may affect existing dashboards.
* Workflow task completions larger than the gRPC request size limit are now paginated automatically when the namespace supports it. Paginated workflow task completions require Temporal Server 1.32.0 or later.

### Breaking Changes :boom:
* The following types are now non-exhaustive: `Priority`, `WorkerDeploymentVersion`,
  `WorkerCallbacks`, `WorkflowExecutionInfo`, `ActivityCloseTimeouts`,
  `ActivityExecutionDecodeHint`, child-workflow and signal decode hints,
  `SerializationContext`, `SerializationContextData`, `PayloadConverter`, `IncomingError`,
  `ScheduleSpec`, and `ScheduleOverlapPolicy`. Construct structs using their respective builders
  or constructors (`WorkerCallbacks::new`, `ActivityExecutionDecodeHint::new`, or
  `SerializationContext::new`); use `Default` for `PayloadConverter`; and add wildcard branches
  when matching enums.
* Renamed `ActivityCloseTimeouts::Both` to `ActivityCloseTimeouts::ScheduleAndStartToClose`.
* Removed the unused `ActExitValue` type. Use `ActivityError::WillCompleteAsync` to mark an
  activity for asynchronous completion.
* Removed the test-only `FailOnNondeterminismInterceptor` from the public API.
* `TaskToken` no longer exposes its underlying bytes directly. Use `TaskToken::into_inner()` to
  consume a token into its bytes.
* Activity failures now include the latest heartbeat details atomically instead of force-flushing a
  throttled heartbeat first. Temporal Server 1.16.0 or newer is required to guarantee those details
  are preserved on failure; workers warn when the server does not advertise support.

### Fixed
* Worker shutdown now drains activity completions that are still flushing their result to the
  server before finishing. Previously such a completion — typically one whose final heartbeat RPC
  was still in flight — could be permanently stranded by shutdown: the activity's result was
  never reported (the server had to time the attempt out before retrying it), and workers missed
  shutdown's slot-permit release deadline, panicking in debug builds.
* The Prometheus exporter now appends `_total` to counter metric names when an SDK enables the
  counter suffix option.
* Update-with-start `ExecuteMultiOperation` calls now use Core's long-poll timeout instead of the
  normal RPC timeout, avoiding premature failures while waiting for an update to reach its
  requested stage.
* An activity failure caused by oversized final heartbeat details is now counted in the
  `temporal_activity_execution_failed` metric as `failure_reason="PayloadsTooLarge"`. Previously it
  was counted under the reason for the failure the activity itself reported, and was not counted at
  all when that failure was benign, even though a payload-limit failure was reported instead.
* Workers now warn when autoscaling task polling encounters errors continuously for one minute.
  Repeated warnings use exponential backoff up to 15-minute intervals and stop after polling
  recovers.
* Workers no longer send worker heartbeats or appear in centralized heartbeat reports before they
  begin polling.
* Ephemeral server processes no longer leak on failed start.
* Local activity resolutions are now delivered to workflows as each activity completes instead of
  waiting for every local activity in the workflow task. This allows sequences of short local
  activities to make progress while a long-running local activity executes in parallel, while
  preserving the resolution ordering recorded in existing histories during replay.
* Try-cancel child workflows no longer cause nondeterminism when they complete or fail after their
  cancellation was requested.
* Nexus tasks are now timed out locally even when the server sends a `request-timeout` header that
  falls outside the Nexus duration grammar, such as a negative value for a task whose deadline has
  already elapsed, a sub-millisecond unit, or a multi-unit value like `1m30s`. Previously such a
  header was ignored entirely, so the handler was never told the task had timed out, and a task
  left unanswered could block worker shutdown indefinitely.
* Workers with a small workflow cache no longer briefly stop accepting new workflows. Sticky
  workflow-task pollers could consume every workflow-cache permit and starve the non-sticky poller,
  so the worker would stop picking up new workflows until a poll timed out (up to ~60s). The poll
  balancer now reserves a non-sticky slot against the workflow cache size rather than the slot
  supplier size.
