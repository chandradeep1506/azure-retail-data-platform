# Databricks Monitoring and Recovery Runbook

This runbook describes the reference workflow's operational controls. Configure workspace-specific alert destinations, permissions, log delivery and SLOs before using it outside a development environment.

## Workflow orchestration

The Databricks Asset Bundle defines one job with three dependent tasks:

`bronze_ingestion -> silver_validation -> gold_aggregation`

- Maximum concurrent runs: 1, to avoid overlapping full Gold refreshes.
- Task retries: 2 retries with a 60-second minimum interval.
- Task timeout: 60 minutes; job timeout: 120 minutes.
- A failed upstream task blocks downstream tasks.
- Job run ID and environment are passed to notebooks as parameters.
- Runtime, worker node type, catalog and landing path are configurable bundle variables.

Retries are safe only to the extent documented in each stage. Bronze uses a source-file and payload hash merge; Silver merges valid orders by `order_id`; rejected rows in Quarantine are append-only and may be duplicated when a failed task is retried. Gold uses a full refresh, so concurrent runs are deliberately limited to one.

## Deployment

Install the Databricks CLI compatible with Asset Bundles, authenticate using a workspace service principal or approved workload identity, then run:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run retail_orders_pipeline -t dev
```

For production, configure the target workspace and override the catalog, source path, runtime and node type. Use a deployment identity for bundle deployment and a separate least-privilege job identity for data access. Do not commit profiles, tokens or secrets.

## Operational telemetry

Each notebook emits JSON-formatted events to the Databricks driver log, including:
- `bronze_started` / `bronze_completed` and input row count.
- `silver_started`, source/valid/rejected row counts, reject ratio and configured threshold.
- `silver_quality_threshold_exceeded` when the configured reject ratio is breached.
- `gold_started` / `gold_completed` and output row count.

Use the Databricks Jobs run page for task status, retries, duration, parameters, driver logs and Spark UI. Configure job notifications for task failure and duration warnings in the workspace UI; route alerts to the team's monitored email or incident channel. The repository deliberately does not contain a made-up notification address.

Where Lakeflow system tables are enabled and accessible, a starting point for job-run monitoring is:

```sql
SELECT workspace_id, job_id, result_state, COUNT(*) AS run_count,
       AVG(run_duration_seconds) AS avg_duration_seconds
FROM system.lakeflow.job_run_timeline
WHERE period_start_time >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY workspace_id, job_id, result_state
ORDER BY run_count DESC;
```

System table availability, retention, columns and permissions vary by workspace. Validate the query against the system table schema available in the target account. For detailed Spark stage and executor diagnostics, use the Spark UI and configured cluster log delivery rather than relying only on notebook print output.

## Failure response

| Symptom | First checks | Recovery |
|---|---|---|
| Bronze read failure | Volume path, file arrival, schema/header, job identity grants | Correct source path/permissions; rerun after validating input |
| Bronze MERGE schema error | Existing Bronze table schema and `_record_hash` column | Migrate or recreate the development table to the current contract; do not blindly drop production data |
| Silver reject threshold exceeded | Reject ratio, quarantine reasons, upstream source contract | Correct upstream data or approve a documented threshold change; rerun after remediation |
| Silver MERGE conflict | Duplicate business keys, source ordering, concurrent writers | Keep one writer per target; inspect source versions and rerun after resolving conflicts |
| Gold failure | Silver availability, table permissions, cluster capacity | Inspect driver/Spark logs; rerun Gold after confirming Silver is complete |
| Repeated task retries | Root exception, permissions, transient service errors, timeout | Stop repeated retries for deterministic errors; fix root cause and rerun |

## Recovery principles

1. Identify the failed task and preserve its run ID and driver logs.
2. Determine whether the failure is deterministic (schema, code, permissions, quality) or transient (capacity, temporary service/network issue).
3. Do not manually delete Delta data as a first response.
4. Re-run only after confirming stage idempotency and the expected input snapshot.
5. Reconcile Bronze, Silver, Quarantine and Gold counts for the affected batch.
6. Record the incident, root cause, data impact and corrective action.

## Production gaps to close

- Add replay-safe quarantine MERGE using a stable source event/record ID.
- Replace sample timestamp tie-breaking with a source-provided monotonic version.
- Add source batch manifests and a durable pipeline audit table with stage status.
- Define freshness, completeness, quality and duration SLOs with alert thresholds.
- Configure cluster log delivery, retention, notification destinations and on-call ownership.
- Test recovery from interrupted Bronze, Silver and Gold tasks in a non-production workspace.
- Benchmark full Gold refresh; design incremental correction-aware aggregation if needed.