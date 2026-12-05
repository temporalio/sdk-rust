# Speculative Activities and Timers

**Status:** Experimental, implemented on the matching SDK and Server handoff branches.

## Why run work speculatively?

Core can run eligible ordinary Activities and Timers before completing the current Workflow
Task. A result can resume workflow code in another activation of the same task. This avoids a
Workflow Task and persistence round trip for each step in a burst of short operations. This is
not the separate, marker-based Local Activity API, and it does not make Activity side effects
transactional.

Workflow code opts in per Activity or Timer with `try_execute_locally`. This is a hint, not a
guarantee. Core checks the history format, the remaining speculative execution budget, and whether it
can run the work. For example, an Activity on another task queue or one that disallows eager
execution is sent to the Server. A
[Workflow Task lease](https://github.com/temporalio/temporal/blob/klassenq/speculative-execution/docs/architecture/workflow-task-lease-renewal.md)
can extend the time available for speculative execution. The worker requests leases with
`use_workflow_task_lease`, but only uses a lease when the Server grants it on the current task.
Without a lease, Core keeps the ordinary Workflow Task budget and heartbeating. The lease and
the history format are separate choices.

The Server can disable new lease grants and speculative execution independently per namespace.
If the Server marks a Workflow Task as speculation-disabled, Core sends opted-in commands to the
Server instead of starting them locally. The execution's history format and replay are unchanged.

## Checkpoints and replay

A checkpoint is a normal `RespondWorkflowTaskCompleted` call. Core sends the ordered journal
in `commands_and_events`, not the legacy `commands` field. Worker-produced events refer to
earlier items by their one-based positions in the request. History validates the stream, assigns
canonical history IDs, and derives event timestamps from the Workflow Task start and the reported
elapsed offsets. Speculative results are not durable until this commit.

Patch/version markers and Memo or Search Attribute upserts can be journaled without forcing
completion. They keep their position relative to speculative results. A command that requires
Server execution, such as starting a Child Workflow, completes the current Workflow Task normally:
Core submits the speculative work and the child start in the same request. Workflow close
commands also run after the task completion boundary.

For example, the parent history can look like this:

```text
WorkflowTaskStarted
ActivityTaskScheduled
ActivityTaskStarted
ActivityTaskCompleted
WorkflowTaskCompleted
StartChildWorkflowExecutionInitiated
```

History writes one `WorkflowTaskCompleted` event for the task. It preserves the placement of the
speculative prefix and sets the prefix command events' references to that completion.

`defer_server_commands_during_speculation` lets workers include `CancelTimer` and
`RequestCancelActivityTask` for previously recorded work, and Update acceptance and completion,
in that prefix. It is off by default. Each command needs support advertised on the Workflow
Task, and the namespace's speculative execution setting must allow it. The Server applies
the cancellation at commit
using its normal cancellation rules, including when the Timer or Activity finished while the
Workflow Task was open. The worker can proceed with eligible speculative commands without
waiting for a Server round trip, but an Activity cancellation acknowledgment is still delivered
from History.

Update responses remain protocol commands; the Server writes the events and resolves the
caller only after the transaction commits. `speculative_update_checkpoint_timeout` overrides
the default five-second budget for deferred Updates. It is measured from Workflow Task receipt,
not reset by each response. When the budget expires,
the worker checkpoints and hands off pending work. The task's existing time and event limits
and requests to checkpoint can still cut the wait short. Rejection is not deferred. Other
Server-only commands still force a checkpoint.

The first recorded Workflow Task completion selects the execution's history format. Later
tasks keep that format, even when they have no speculative work. Legacy executions do not
switch formats on an SDK upgrade. For a new execution, Core selects the ordered format only
when the Server advertises support. Replay uses the recorded format and yields control to
workflow code at the recorded speculative results rather than executing Activities or waiting
on Timers again.

## Mixing in marker-based Local Activities

`execute_local_activity` still runs through the Local Activity manager and records a result
marker, not the scheduled, started, and terminal events of an ordinary Activity. A short Local
Activity awaited serially can share a Workflow Task with speculative Activities and Timers;
its marker does not by itself force a checkpoint. Replay consumes the marker at its position
in the ordered history and returns the recorded result without running the Local Activity again.

Core does not start new speculative Activities or Timers while a marker-based Local Activity is
outstanding. This is not a guarantee of parallel speculation across the two execution models.
Without a lease, a long-running Local Activity can still trigger its existing Workflow Task
heartbeat completion and continue on a successor task. A Local Activity is not adopted as an
ordinary Activity.

## Timers

One activation can start both speculative Activities and speculative Timers, for example
to race an Activity against a Timer. Core preserves command order and starts the batch locally
only if all starts are eligible and all required Activity slots are available. An ineligible
start, including a Timer outside the local time budget, still forces a checkpoint.

| Timer path | At runtime and in history |
| --- | --- |
| Fires speculatively | Core resolves the Timer locally and resumes workflow code in the same Workflow Task. `TimerStarted` and `TimerFired` are recorded before `WorkflowTaskCompleted`. |
| Still pending at checkpoint | History keeps the original `TimerStarted` and schedules the Server Timer. Core discards the worker's wake-up; if the Timer later fires, only the Server records `TimerFired`. Normal cancellation works after handoff, including on another worker. |
| Runs on the Server from the start | Core checkpoints instead of waiting locally. The Server records the start as part of that completion and fires the Timer afterward. This is the normal path if the Timer does not opt in or its delay exceeds the remaining local budget. |

Replay observes the recorded fire or cancellation; it does not wait out the Timer again. If the
workflow closes or the attempt is invalidated before a speculative Timer's result is committed, the
worker's wake-up is discarded. Cancelling a Timer that has already started speculatively uses a
normal Server cancellation command at checkpoint, rather than writing a speculative
`TimerCanceled` event.

## Activity handoff

Handoff transfers responsibility for unfinished work to the Server, not necessarily execution to
another worker. Core freezes the pending Activity snapshot as part of the checkpoint:

| Activity state at checkpoint | What happens |
| --- | --- |
| Result already applied to workflow code | The journal contains the start and terminal result. History records them; there is no handoff. |
| Attempt still running | History adopts the **same attempt** on the same worker and returns its Server-issued token in `activity_tasks`. Core binds that token to the running attempt instead of dispatching it a second time. |
| Between attempts | History takes over retry scheduling with the attempt number, last failure, and retry timing. There is no running attempt to adopt. |
| Workflow is closing | History records the speculative work in the journal but does not adopt unfinished Activities. After an acknowledged close, Core discards the pending work. |

After adoption, the Server owns timeouts and retries. A running attempt keeps its attempt number,
start time, and latest heartbeat details. Core uses the Server-issued token for subsequent results
and heartbeats. If a speculative result races the checkpoint, it is either included in the journal or
reported to the Server after token binding, not both.

When push cancellation is enabled and the worker advertises a control queue, History can send the
adopted token on that queue. Core routes the cancel to the same local attempt, including when the
command arrives before the handoff response. Activity heartbeats still report cancellation if push
is unavailable. See the
[Server development guide](https://github.com/temporalio/temporal/blob/klassenq/speculative-execution/docs/development/speculative-activities-and-timers.md)
for setup and the test that verifies cancellation without Activity heartbeats.

### Retries before handoff

Core matches non-retryable error types exactly, as History does. If the next retry would be
scheduled after the Activity's Schedule-to-Close deadline, Core records the last failure with
retry state `Timeout` instead of scheduling the retry. This is a check on the next retry's
scheduled time, not a guarantee that a running speculative attempt is interrupted at the deadline.

Before checkpoint, omitted retry policy fields use Core's built-in defaults: a 1-second initial
interval, a backoff coefficient of 2, a maximum interval of 100 times the initial interval, and
no attempt limit. Namespace-configured Server defaults aren't available to Core before handoff.
Set the retry policy explicitly if the speculative phase needs different defaults. After handoff,
the Server applies its normal retry policy to subsequent failures.

### Omitting input for terminal speculative Activities

The experimental worker option `omit_completed_speculative_activity_inputs` is off by default.
When enabled, Core sends no input payload for a speculative Activity whose terminal event
(completion, failure, timeout, or cancellation) is in the same checkpoint as its schedule.
The Activity receives its original input when it runs. Core still sends inputs for ordinary
dispatch and for unfinished speculative Activities, including retries handed off to the Server.

This reduces completion request and history size. It does not remove the result or failure
needed for replay. There is no protocol marker in this prototype: history readers see an absent
input, just as they would for an Activity scheduled without arguments. The Server cannot
validate input bytes it does not receive. Use the option only in controlled experiments where
inputs are not needed for history inspection or audit. Reset and recovery compatibility has
not been verified.

## Failure and compatibility limits

- Speculation is an optimization, not a promise. Core may fall back to Server execution because
  of the remaining budget, available Activity slots, task queue, or the other commands in the
  activation. A command mix that needs Server execution can checkpoint even if some operations
  in that mix opted into speculative execution.
- Waiting on a speculative Timer keeps the Workflow Task slot occupied. With a lease, waiting can
  outlast the original task timeout, but still competes for worker slots. Use Server Timers for
  waits that should release the slot or already be durable while waiting.
- If an attempt is invalidated before checkpoint, uncommitted results do not become history.
  An Activity may run again when the Workflow Task is retried. Its external side effects are not
  rolled back; Activities still need to be safe to retry.
- If History commits adoption but Core never receives the response, Core may never learn the
  Server-issued token. The Server can still see a running attempt until Activity timeout.
  The local token given to Activity code is also not usable for external asynchronous completion.
- Use matching SDK and Server branch builds. Older handoff Servers do not accept Local Activity
  markers or metadata commands before the ordered completion boundary, and replay workers must
  understand the ordered format.

## Verification

- [`serial_local_and_speculative_work`](../crates/sdk-core/tests/integ_tests/workflow_tests/activities.rs)
  checks persisted history and replay with Local Activities before and after a speculative Activity.
  A speculative Timer keeps the sequence in one Workflow Task; a Server Timer requires two.
- The [Timer integration tests](../crates/sdk-core/tests/integ_tests/workflow_tests/timers.rs)
  also cover a pending Timer that fires after handoff, cancellation after handoff, cancellation
  with a replacement worker, and workflow close with a speculative Timer still pending.
