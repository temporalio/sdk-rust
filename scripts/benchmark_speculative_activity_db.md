# Hundred activity persistence benchmark

This benchmark runs many workflows, each with one hundred sequential ordinary activities. Activities start through the server in both modes; the workflow does not set `try_execute_locally`. With speculative execution enabled, Core processes each server-known activity completion in the cached workflow and commits its result with the next command. With it disabled, each result causes another server Workflow Task. Each activity has a 30-second start-to-close timeout. The worker uses its own unversioned task queue; no worker deployment is needed.

Run the modified Temporal server with Prometheus metrics at `127.0.0.1:8000` and enable the namespace dynamic config setting:

```yaml
history.enableWorkflowProgressCommit:
  - value: true
```

For the local SQLite server, start `./temporal-server --config-file config/development-sqlite.yaml --allow-no-auth start` from the server checkout. The Python runner creates the `default` namespace if necessary and requires the Temporal CLI on `PATH`.

```bash
python3 scripts/benchmark_speculative_activity_db.py --workflows 100
```

The runner executes the same workload with `speculative_workflow_task_on_activity_completion` off and on. It starts eight workflows at a time by default; `--concurrency` changes that limit. It samples the server's `persistence_requests` and `visibility_persistence_requests` counters before and after each run, then reports total calls, calls per workflow, and the largest operation-level differences. These counters count persistence API calls across server services; they are a database-load proxy, not a count of SQL statements or bytes written. Background server work is included in each sample. The test checks that a sample workflow uses 101 Workflow Tasks with the option off and one with it on, so an unenabled speculative path cannot silently produce a comparison.

## Hundred-activity result (December 7, 2026)

Modified Temporal server with eager progress dispatch, in-memory SQLite, 100 workflows per mode, 100 activities per workflow, eight concurrent workflows. This run used a pinned worker deployment. Both history assertions passed.

| Server persistence metric | Option off | Option on | Change |
| --- | ---: | ---: | ---: |
| `UpdateWorkflowExecution` | 30,246 | 10,247 | −66.1% |
| `UpdateWorkflowExecution` per workflow | 302.46 | 102.47 | −66.1% |
| `ReadHistoryBranch` | 10,222 | 222 | −97.8% |
| `CreateTasks` | 2,551 | 68 | −97.3% |
| `persistence_requests` | 46,089 | 11,356 | −75.4% |
| `visibility_persistence_requests` | 319 | 323 | +1.3% |

The speculative path used about 200 fewer execution updates per workflow. The off run took 66.04 seconds; the on run took 7.73 seconds. The previous progress path forced ordinary dispatch for each follow-up activity and measured 201.48 updates per workflow and 78.84 seconds in the speculative mode. This single local run includes background server work; the counters count persistence API calls, not SQL statements or bytes written.

## Prior ten-activity result (December 7, 2026)

Modified Temporal server with in-memory SQLite; 100 workflows per mode, ten activities per workflow, eight concurrent workflows. Both history assertions passed.

| Server persistence metric | Option off | Option on | Change |
| --- | ---: | ---: | ---: |
| `UpdateWorkflowExecution` | 3,245 | 2,146 | −33.9% |
| `UpdateWorkflowExecution` per workflow | 32.45 | 21.46 | −33.9% |
| `ReadHistoryBranch` | 1,218 | 219 | −82.0% |
| `persistence_requests` | 5,640 | 3,687 | −34.6% |
| `visibility_persistence_requests` | 322 | 320 | −0.6% |

The aggregate `UpdateWorkflowExecution` counter includes activity-start writes common to both modes. The difference is about eleven updates per workflow, consistent with a single progress commit replacing the ordinary activity-result and Workflow Task completion path at each result. This is an aggregate server metric rather than an exact trace of individual transitions. Elapsed workload time was 8.37 seconds off and 9.06 seconds on; this run measures DB calls, not latency improvement.
