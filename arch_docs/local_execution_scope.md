# In-worker local execution

**Status:** Proposed behavior. This replaces the earlier lexical local-scope sketch in this file.
The current [design](../../sdk-validator/docs/local-execution-design.md),
[SDK compatibility approach](../../sdk-validator/docs/sdk-in-worker-activity-compatibility.md),
and [implementation map](../../sdk-validator/docs/local-execution-implementation-map.md)
are the working references. The Rust worker currently transports `commands_and_events` but does
not yet run the new local execution loop.

## Workflow behavior

Local execution is an activity or timer execution option, subject to worker capability and a
bounded local window. Workflow code awaits an ordinary activity or timer result; it does not
select individual activity retries or use a lexical scope to force every operation to run locally.
The history format is chosen at workflow start. A workflow started in the legacy format continues
using legacy completion for ordinary activities after an SDK upgrade; existing marker-based local
activities retain their earlier behavior. A workflow started in the new
format keeps the new completion order across later tasks, even when a particular task has no
local results. Continue-as-New must carry that choice into the next run.
Core may process several command, local result, and activation cycles during one polled Workflow
Task. An explicit flush uses the existing Workflow Task completion/heartbeat path for now.

Core submits the ordered local journal in `RespondWorkflowTaskCompletedRequest.commands_and_events`
and leaves the legacy `commands` field empty. Request-local positions identify earlier items;
the server assigns canonical history IDs. Any unfinished locally started activity is included in
the pending activity snapshot for server takeover.

The proposed history order places the polled task's `WorkflowTaskCompleted` event after the last
worker-produced local event and before the trailing commands handed to the server:

```text
WorkflowTaskStarted
ActivityTaskScheduled A
ActivityTaskStarted A
ActivityTaskCompleted A
WorkflowTaskCompleted
ActivityTaskScheduled B
```

The completion is recorded once for the polled task, not once per local result. If the request
has no local events, the existing completion-before-commands order applies. If it has no trailing
commands, completion follows the final local event. A terminal command remains after completion.
Legacy histories keep their current ordering.

## Implementation boundary

The server prototype still writes the polled completion before the entire ordered stream. The
SDK replay path still assumes command events follow completion. The new format must support
pre-completion command matching and resolve the completion reference carried by command events
in the local prefix. A durable workflow-start format indicator must be available to replay before
it interprets that prefix, including across history pages. The handwritten Lean model covers
both workflow-pinned formats and the new ordering; the linked documents track the remaining
production changes.
