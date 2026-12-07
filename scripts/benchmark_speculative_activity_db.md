# Ten activity persistence benchmark

This benchmark runs many workflows, each with ten sequential ordinary activities. The first activity takes 900 ms, longer than the worker's 800 ms local flush budget for its one-second Workflow Task timeout. This forces activity handoff. The other nine activities finish immediately and execute within the next local processing window. Each activity has a 30-second start-to-close timeout, leaving more than Core's default five-second flush margin plus five-second local progress window. The benchmark uses a pinned worker deployment because the event-driven history format requires one.

Run the modified Temporal server with Prometheus metrics at `127.0.0.1:8000` and enable the namespace dynamic config setting:

```yaml
history.enableWorkflowProgressCommit:
  - value: true
```

For the local SQLite server, start `./temporal-server --config-file config/development-sqlite.yaml --allow-no-auth start` from the server checkout. The Python runner creates the `default` namespace if necessary and requires the Temporal CLI on `PATH`.

```bash
python3 scripts/benchmark_speculative_activity_db.py --workflows 100
```

The runner executes the same workload with `speculative_workflow_task_on_activity_completion` off and on. It starts eight workflows at a time by default; `--concurrency` changes that limit. It samples the server's `persistence_requests` and `visibility_persistence_requests` counters before and after each run, then reports total calls, calls per workflow, and the largest operation-level differences. These counters count persistence API calls across server services; they are a database-load proxy, not a count of SQL statements or bytes written. Background server work is included in each sample. The test checks that a sample workflow uses two Workflow Tasks with the option off and one with it on, so an unenabled speculative path cannot silently produce a comparison.

A chain of ten slow activities that each cross the flush window currently fails in the SDK's event-driven Workflow Task boundary confirmation after the first handoff. This benchmark measures one speculative handoff followed by nine local activities; it does not measure ten separate progress commits per workflow.

## Local result (December 7, 2026)

Modified Temporal server with in-memory SQLite; 100 workflows per mode, ten activities per workflow, eight concurrent workflows. The benchmark's history assertion passed in both modes.

| Server persistence metric | Option off | Option on | Change |
| --- | ---: | ---: | ---: |
| `persistence_requests` | 2,099 | 1,772 | −15.6% |
| `visibility_persistence_requests` | 321 | 317 | −1.2% |
| Combined calls per workflow | 24.20 | 20.89 | −13.7% |
| `UpdateWorkflowExecution` | 545 | 341 | −37.4% |
| `ReadHistoryBranch` | 318 | 218 | −31.4% |

Elapsed workload time was 14.10 seconds with the option off and 12.85 seconds with it on. This is one local run, with background persistence calls included; repeat the benchmark for a performance claim beyond this environment.
