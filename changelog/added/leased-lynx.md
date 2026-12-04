Workers can opt into Workflow Task leases for speculative execution and checkpoint on an elapsed-time or event-count limit. Workflow Tasks without a lease use normal timeouts and heartbeating.
When a regular Activity finishes speculatively, the workflow can cancel another speculative Activity before committing the same Workflow Task.
A speculative Activity that continues after handoff can receive push cancellation through worker commands, with Activity heartbeats also reporting cancellation.
A speculative Timer that has not fired when its Workflow Task checkpoints continues as a server Timer.
Speculative Activity results that race a checkpoint are reported once, and workflow commands retain their order relative to those results during replay.
Calling `patched()` or upserting Memo or Search Attributes no longer ends a Workflow Task that can otherwise continue speculatively.
Short Local Activities can run serially with speculative Activities and Timers in one Workflow Task.
Workers with workflow caching disabled can finish speculative Activities before releasing the active Workflow Task.
Workflows can close while a speculative Activity is still running.
Speculative Activity retries respect Schedule-to-Close and match the Server's case-sensitive non-retryable error types.
Workers can opt in to omitting inputs from history for speculative Activities that finish in the same Workflow Task.
