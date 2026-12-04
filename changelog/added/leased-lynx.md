Workflows can opt into worker-heartbeat leases for speculative execution, and workers can finish a leased Workflow Task on an elapsed-time or event-count limit.
When a regular Activity finishes speculatively, the workflow can cancel another speculative Activity before committing the same Workflow Task.
A speculative Activity that continues after handoff can still receive cancellation through its normal Activity heartbeats.
A speculative Timer that has not fired when its Workflow Task checkpoints continues as a server Timer.
Speculative Activity results that race a checkpoint are reported once, and workflow commands retain their order relative to those results during replay.
Workers with workflow caching disabled can finish speculative Activities before releasing the active Workflow Task.
