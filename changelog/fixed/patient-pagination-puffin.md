Preserve buffered history and patch markers during paginated replay when a cache-miss reload advances beyond a stale workflow task.
Continue paginated replay through workflow tasks with no work for workflow code instead of failing the task.
Deliver activity cancellation activations before advancing paginated replay, preventing false nondeterminism in cancellation handlers.
Report configured workflow failures on nondeterminism without waiting for additional history pages.
Reject history updates that would discard unread events, preserving the buffered history for workflow task failure handling.
