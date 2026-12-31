# Local Execution in the Rust SDK

Local Execution lets a worker run opted-in timers and regular Activities before the current
Workflow Task commits. An eligible Activity → timer → Activity chain can finish in one Workflow
Task instead of waiting for a server round trip between each step. The server still records
ordinary timer and Activity history events when it accepts the Workflow Task completion.

This is distinct from `execute_local_activity`, which runs a Local Activity. It is also
distinct from [Activity CompletionWithStart](activity_completion_with_start.md), which starts
from the result of an Activity the server has already scheduled.

## Opt in at each call

Set `.allow_local_execution(true)` on `TimerOptions` or `ActivityOptions`. The flag is permission
to run locally, not a guarantee. Calls that do not set it use ordinary server execution.

For example, a workflow can opt in a timer and an inventory check independently:

```rust
use std::time::Duration;
use temporalio_sdk::{ActivityOptions, TimerOptions};

ctx.timer(
    TimerOptions::builder(Duration::from_millis(200))
        .allow_local_execution(true)
        .build(),
)
.await;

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

Normal workflow registration is enough to use the default policy. To override it for a
workflow type, use `register_workflow_with_options` on `WorkerOptions`:

```rust
use std::time::Duration;
use temporalio_sdk::{LocalExecutionOptions, WorkflowRegistrationOptions};

worker_options.register_workflow_with_options::<InventoryWorkflow>(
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

Registration does not opt any operation in. There is no workflow-wide opt-in, scoped
Local Execution API, or explicit checkpoint call.

## When work runs locally

The server must offer `local_workflow_execution` on the individual Workflow Task. Core starts
local work only on the first attempt of a live, offered task with usable timing information and
no pending query. A missing offer or exhausted budget leaves otherwise valid commands on their
ordinary path.

An Activity also needs an available regular Activity slot through the eager-dispatch path.
It falls back to server scheduling if it cannot reserve a slot, eager execution is disabled
for the call, the worker has a Task Queue Activity rate limit configured, or the Activity uses
abandon cancellation. Priority and fairness inherited from the Workflow do not prevent local
execution. They apply only when the server dispatches the Activity, not when the worker runs it
locally.

Explicit Activity priority or fairness, or an Activity Task Queue different from the Workflow
Task Queue, is invalid **with the opt-in set**. Core also rejects an explicit Activity versioning
intent when supplied by a language SDK. Core checks the activation before starting new local work
and fails the Workflow Task with `BAD_LOCAL_EXECUTION_ATTRIBUTES`; these combinations are not
fallbacks. Activities that complete asynchronously must not opt in: an attempt started locally
cannot report `WillCompleteAsync`.

## Checkpoints and budgets

A *checkpoint* is the completion of the entire Workflow Task through `RespondWorkflowTaskCompleted`,
not a partial save. It submits commands and outcomes together and hands off unfinished work. While
Core is waiting for local results, ordinary commands such as patch markers can buffer too. A
buffered marker is not durable until the completion commits.

All parallel workflow branches share the same task budget:

| Option | Behavior |
| --- | --- |
| `max_local_execution_time` | Sets a shorter time limit. The built-in window is at most 80% of the Workflow Task timeout, accounting for elapsed time. It is not an Activity timeout. |
| `max_buffered_events` | Requests a checkpoint when the estimated count of new history events reaches the threshold, including ordinary buffered commands. The estimate is not a hard cap: one activation can emit more commands before yielding. |
| `disable_command_buffering` | An ordinary command that needs the server requests a checkpoint instead of waiting for more local results. Buffering is enabled by default. |
| `omit_completed_activity_inputs` | Omits the input from history for Activities that succeed locally in the same Workflow Task. The Activity still receives its input; failed Activities, handoffs, and ordinary schedules retain it. |

When the task stops waiting, Core lets the current workflow activation yield or complete before
checkpointing. It does not wait for blocked branches to receive new results. Local Activities
and Local Execution can run concurrently on the same Workflow Task and share its wait deadline.

## Activity retries and handoff

Core can retry an Activity locally while the task has time and a slot is available. A locally
started attempt's `ActivityInfo.retry_policy` reflects the policy requested by the Workflow, not
the server's namespace defaults. After handoff, the server applies the Activity's retry policy
with its namespace defaults.

At checkpoint:

- A pending timer keeps its original deadline; the server does not restart its countdown.
- A running Activity can be adopted without being dispatched again. The handoff includes its
  attempt number, start time, and latest heartbeat progress. The worker uses the returned server
  task token for further heartbeats and completion. If more heartbeats arrive between the handoff
  snapshot and adoption, the worker keeps the latest and queues it once it has the token.
- If an Activity has failed and the next retry has not started, Core reports the last failure and
  heartbeat details so the server can decide whether and when to retry. If the initial attempt
  never started, the server receives an ordinary Activity schedule.

Use idempotent Activities. Local Execution can perform side effects before the server records
anything, so work can run again if the worker dies or the checkpoint is rejected. If Core detects
an oversized result or heartbeat while the attempt is still local, it treats it as an Activity
failure and applies the retry policy. If a payload is rejected at checkpoint after workflow code
has already observed the result, Core fails the Workflow Task rather than committing commands
produced from a result the server did not record.

## History and replay

Core can deliver local outcomes to workflow code in several activations within a single Workflow
Task. Each reported outcome that workflow code saw carries an `activation_index`, and the server
copies it to the corresponding history event. The index is zero-based and points into
`WorkflowTaskCompletedMetadata.local_execution_activations`, which records the workflow time for
each batch. An outcome recorded at checkpoint without an index was not delivered inside that task.

Replay uses those recorded batches and timestamps. It does not run the Activity again, wait on a
wall-clock timer, or recalculate which outcomes would fit the current worker's live budget. The
[integration tests](../crates/sdk-core/tests/integ_tests/workflow_tests/local_execution.rs)
include a chain that uses both timers and Activities, then replays from the recorded history.
