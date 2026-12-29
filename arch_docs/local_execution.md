# Local Execution: Rust SDK API design

**Status:** Draft for discussion. The Rust APIs shown here do not exist yet.

Local Execution lets a worker run short, opted-in timers and regular Activities during an open
Workflow Task. The worker reports the outcomes in `RespondWorkflowTaskCompleted`. Completed work
appears as ordinary history events without a Workflow Task between each step. Unfinished work can
be handed off: a pending timer keeps its deadline, and a running Activity keeps its attempt,
timeouts, and heartbeat progress. This is distinct from the existing `execute_local_activity` API.

The server advertises `local_workflow_execution` on each Workflow Task. The SDK must check each
task independently and use ordinary execution when the flag is absent or false. An Activity that
runs before the server records it may run again if the worker dies or the completion is rejected.

**Initial release requirement:** Support timers and Activities together. An eligible
Activity → timer → Activity sequence that fits the budget should run without an intermediate
Workflow Task completion. If the budget runs out, the same checkpoint hands off whichever
operation is still pending. A timer-only release would not cover this use case.

## API options

The examples use [`patched()`](../crates/workflow/src/workflow_context.rs) to add a short
timer before checking inventory. The patch can choose the branch immediately. If it emits a marker,
the SDK buffers that marker while the timer and Activity can run locally. The marker does not
force a checkpoint by itself.

A *checkpoint* is a `RespondWorkflowTaskCompleted` request, not a partial save. It submits pending
commands and outcomes for the whole task, including buffered patch markers, and hands off
unfinished local work. Until the completion commits, a marker emitted by `patched()` is not durable.

### Option A: Buffer by default and opt in at workflow registration

Passing `local_execution` at [worker registration](../crates/sdk/src/lib.rs) enables it for that
workflow type. The registration sets the time and command budgets for each Workflow Task. All
eligible Activity and timer calls in that workflow can run locally without changing their call
sites. Commands that cannot execute locally buffer by default.

```rust
worker.register_workflow_with_options::<InventoryWorkflow>(
    WorkflowRegistrationOptions::builder()
        .local_execution(
            LocalExecutionBudget::builder()
                .max_duration(Duration::from_millis(500))
                .max_commands(12)
                .build(),
        )
        .build(),
)?;
```

In `InventoryWorkflow`, ordinary workflow calls are enough:

```rust
if ctx.patched("inventory-settle-delay") { // Any new marker buffers.
    ctx.timer(Duration::from_millis(200)).await; // May run locally.
}
let available = ctx.execute_activity(InventoryActivities::is_available, sku, activity_opts).await?;
```

This requires no edits to the workflow body, but the opt-in covers newly added eligible calls too.
The workflow author must be comfortable with any eligible Activity in this type running before
the server records it.

### Option B: Set the budget at registration and opt in at each Activity or timer

Registration sets the budget but does not opt any operation in. Each Activity invocation and timer
uses a flag on its existing options. Unmarked Activities and timers use the ordinary server path.
Their commands can buffer, just like the patch marker, while local work can make progress.

```rust
worker.register_workflow_with_options::<InventoryWorkflow>(
    WorkflowRegistrationOptions::builder()
        .local_execution(
            LocalExecutionOptions::builder()
                .max_local_execution_time(Duration::from_millis(500))
                .max_buffered_events(12)
                .build(),
        )
        .build(),
)?;
```

```rust
if ctx.patched("inventory-settle-delay") { // Any new marker buffers.
    ctx.timer(
        TimerOptions::builder(Duration::from_millis(200))
            .allow_local_execution(true)
            .build(),
    ).await;
}

let available = ctx
    .execute_activity(
        InventoryActivities::is_available,
        sku,
        ActivityOptions::with_start_to_close_timeout(Duration::from_secs(5))
            .allow_local_execution(true)
            .build(),
    )
    .await?;
```

The opt-in is visible at the call site. The same Activity type can run locally for one invocation
and use the server path for another. The tradeoff is changing every call that should opt in.

The Rust registration policy can disable command buffering, cap the estimated number of new
history events, shorten the Local Execution window, or omit inputs from Activities that are both
scheduled and completed locally. None of these options opts in an operation. With buffering
disabled, a server command requests a checkpoint **after the current activation settles**: all
runnable workflow coroutines can yield or complete, but the SDK does not wait for blocked
coroutines to receive new results. Budget expiry (by default 80% of Workflow Task timeout) uses
the same boundary.

Core starts an opted-in Activity only when it can reserve a regular Activity slot through the
eager-dispatch slot supplier. Explicit priority, fairness, version routing, or a different Activity
Task Queue conflicts with Local Execution and fails the Workflow Task. Activities using abandon
cancellation fall back to ordinary dispatch. Core retries an Activity using the Workflow's retry
policy while the task can still hold local work. At checkpoint, Core reports terminal outcomes, hands off
running attempts, and gives the server the last failure for any retry that has not started.
`ActivityInfo.retry_policy` for a locally started attempt reflects the Workflow's requested
policy, not namespace configuration.

An oversized result or heartbeat detected by the SDK goes through ordinary Activity failure
handling after handoff. If the server rejects an oversized result after workflow code has
observed it, only the Workflow Task fails: committing the other commands with a substituted
Activity failure would make replay diverge.

### Option C: Opt in and set a budget with a scope

The workflow opts in by entering a local execution scope. The scope sets the time and command
budgets. Eligible calls made through the scoped context can run locally, and **commands that
cannot execute locally buffer by virtue of being in the scope**. Patch markers need no
additional delivery option.

```rust
let available = ctx
    .local_execution_scope(
        LocalExecutionBudget::builder()
            .max_duration(Duration::from_millis(500))
            .max_commands(12)
            .build(),
        async |local| {
            if local.patched("inventory-settle-delay") { // Any new marker buffers.
                local.timer(Duration::from_millis(200)).await;
            }
            let available = local
                .execute_activity(InventoryActivities::is_available, sku, activity_opts)
                .await?;
            Ok::<_, WorkflowTermination>(available)
        },
    )
    .await?;
```

The patch marker buffers while the timer and Activity run locally. Calls through the outer
context are not opted in by the scope. This makes the regions that opt in visible without a flag
on every call. Parallel scopes still share one Workflow Task: if one reaches its budget and
checkpoints, it flushes all pending commands, not just its own.

### Option D: Buffer by default and checkpoint explicitly in workflow code

Use Option A's registration to enable local execution and set the 500 ms / 12-command budget per
Workflow Task. Commands still buffer by default. The workflow calls `ctx.checkpoint().await?` when
it needs the current commands to be durable before continuing.

```rust
if ctx.patched("inventory-settle-delay") {
    ctx.checkpoint().await?; // Commit the patch marker before starting the timer.
    ctx.timer(Duration::from_millis(200)).await;
}
let available = ctx.execute_activity(InventoryActivities::is_available, sku, activity_opts).await?;
```

The checkpoint submits the whole task, including other buffered commands, and hands off any
unfinished local work. The calling branch resumes on a new Workflow Task after the commit. The
timer can run locally if that task advertises support and has budget left. The checkpoint is not
patch-specific: it ends the task when called even if `patched()` did not emit a new marker.

The same checkpoint API could be paired with Option B's per-call opt-ins or used inside Option C's
scope. It does not change which operations are eligible for local execution.

## Budgets and replay

- Parallel branches share the Workflow Task's time and event budgets. The event budget is a
  checkpoint threshold on estimated new history events, including ordinary buffered commands.
  It isn't a hard cap: one activation can exceed it before yielding. Normal request size limits
  still apply.
- Replay must use recorded local execution outcomes and activation boundaries, not re-evaluate
  wall-clock budgets or assume the current worker has the same live policy. An awaited checkpoint
  must replay its suspension without issuing an RPC. How to identify an explicit checkpoint on
  replay remains open.
- The server copies `activation_index` from each Activity resolution or timer firing command to
  its outcome event. Replay groups those events in history order and looks up each batch's workflow
  time by zero-based index in the Workflow Task's SDK metadata. An outcome without an index was
  not delivered inside that task, even if the server recorded it as part of the checkpoint.

## Open questions

- Beyond the awaited checkpoint in Option D, do users need to request an early checkpoint without
  waiting for the commit?

Defer failure-triggered checkpoint policies. When we add them, distinguish an attempt failure
that may retry from a terminal Activity failure the workflow is about to observe.
