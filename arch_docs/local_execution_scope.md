# Local execution scope

This document describes the SDK half of `RespondWorkflowTaskCompletedRequest.commands_and_events`.
The request protocol and server application path are implemented separately. The Rust worker
currently transports the field; it does not yet run this scope.

## Proposed workflow API

```rust
ctx.local_scope(async {
    let result = ctx.execute_activity(MyActivity, input, options).await?;
    let _ = ctx.timer(delay).await;
    Ok(result)
}).await
```

The async block defines where local execution is preferred. It begins when the future is first
polled and ends when it resolves or is cancelled. The worker may send its buffered request while
the block is still suspended on an activity. Nesting reuses the outer scope. The scope is a local
execution preference, not a new history event or a different kind of activity: replay sees
ordinary `ActivityTaskScheduled/Started/Completed`, `TimerStarted/Fired`,
and Workflow Task lifecycle events.

## Worker behavior

1. Keep the polled Workflow Task token while collecting local work. Record each normal workflow
   command in an ordered request buffer. Leave the legacy `commands` field empty on this path.
2. For a locally executable activity, run it on an activity worker. Once it finishes, append its
   final `ActivityTaskStarted` and terminal event to the buffer. Intermediate retry attempts stay
   in the pending activity snapshot. For a timer, wait locally and append `TimerFired`. References
   use one-based positions in the buffer.
3. After each local result, append Workflow Task scheduled, started, and completed events around
   the next command block, and feed an activation to workflow code. This may repeat while the
   scope remains open.
4. When all local operations finish, send the buffer through the existing Workflow Task
   completion RPC. The server assigns canonical event IDs and timestamps before applying
   independently buffered events.
5. If a retry decision, timeout budget, or unavailable local executor calls for server execution,
   send the buffered prefix immediately, even though the async block is still waiting on the
   activity. Include every unfinished local activity in `pending_local_activities`. The server
   dispatches an idle attempt; an already running local attempt remains transient until it
   completes or times out. The activity future stays pending.
6. A later Workflow Task contains the server-recorded activity result. Replay reaches the same
   `execute_activity(...).await`, resolves it from history, and continues the lexical block.
   The handed-off prefix is never sent again. Commands after handoff use the ordinary Workflow
   Task completion path until a new local scope begins.

The first implementation should leave the local path when workflow protocol messages or
unsupported commands are needed, because `commands_and_events` currently excludes protocol
messages and accepts a limited set of worker-produced event types.

The worker must cap elapsed time and request size because the original Workflow Task token stays
open while it accumulates local work. After handoff that token is retired, although the lexical
scope remains open. A budget limit triggers the handoff in step 5. For an
attempt that remains running locally after handoff, later by-ID activity calls include the
`local_request_id` reported in the pending snapshot; the server fences late calls after a retry
or timeout. If the scope aborts before sending a completion, the worker discards its buffer and
replay starts from the last committed history.

The local scope cannot be implemented as a wrapper that awaits its inner future and then sends
the request. Core must own the buffer and drive local activities independently of that future.
The fallback decision interrupts local driving at an await point, sends the request, and leaves
the activity future unresolved until server history supplies its result.
The decision to hand off must come from the activity retry policy, a worker callback, or a scope
budget while the future is pending. Workflow code after `execute_activity(...).await` cannot make
that decision because it runs only after the activity has completed. If workflow code itself
observes each failed attempt to choose a handoff point, those observations must be recorded for
deterministic replay; this first slice keeps retry attempts out of history.

## Implementation boundary

The workflow crate needs a scoped marker around the future. Core needs to retain that marker
across activations, route supported activity and timer commands to local executors, and collect
normal commands plus result and Workflow Task events in one ordered buffer. This is distinct from
the existing marker-based local activity state machine; an ordinary activity executed in this
scope must keep ordinary activity history and can fall back to server execution.
