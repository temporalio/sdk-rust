# Activity CompletionWithStart

Enable `.activity_completion_with_start(true)` on Rust `WorkerOptions` and
`history.enableActivityCompletionWithStart` for the server namespace. The worker
must have a Workflow cache. No Workflow code changes or new history format are
needed.

The Activity is scheduled and started by the Service before execution. A worker
can receive a continuation offer with an eager Activity or when it polls for an
Activity belonging to its sticky Workflow queue. Normal polling still goes
through Matching, so task queue rate limits, Priority, and Fairness work as usual.
The eager path uses the existing eager-execution rules and slot reservations.

On success, Core can apply the result to the idle cached Workflow and send its
commands through `RespondActivityTaskCompletedWithStart`. History checks the
Activity token and history position, and rejects the continuation if a Workflow
Task or an Update is pending. It commits the Activity result and ordinary
Workflow history events atomically, then returns any eager successor already
started by that commit.

On a cache miss, an unsupported command, or commit rejection, the worker
reports the Activity normally. If Workflow code already ran using the uncommitted Activity result,
the worker evicts that state and uses durable history on the next task. If
the commit response was lost, reporting the same Activity token normally will
not apply its result a second time.

The fast path currently handles unversioned Workflows issuing Activity
schedules, Timer starts, or successful Workflow completion. Local Execution can
precede it in the same Workflow, but CompletionWithStart itself does
not start Activities through Local Execution or start Local Activities.
