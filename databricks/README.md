# Databricks workflow

The notebooks are orchestrated by a Databricks Asset Bundle job:

`bronze_ingestion -> silver_validation -> gold_aggregation`

Run the notebooks in this order when executing manually:
1. `01_bronze_ingestion.py`
2. `02_silver_validation.py`
3. `03_gold_sales_aggregation.py`

The shared modules `retail_transformations.py` and `pipeline_support.py` contain
reusable transformation and operational logging helpers. Keep them alongside the
notebooks in the deployed workspace folder.

## Workspace setup
- Create a Unity Catalog catalog and schemas: `retail_dev.bronze`, `retail_dev.silver`, `retail_dev.gold`.
- Upload synthetic CSV files to the configured governed landing Volume.
- Grant the job identity only the required USE CATALOG, USE SCHEMA, READ VOLUME and table permissions.
- Confirm the configured Databricks Runtime and worker node type are available in the target region.
- Validate the bundle against the target workspace before deployment.

## Deploy the workflow

Install and authenticate the Databricks CLI using an approved deployment identity:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run retail_orders_pipeline -t dev
```

The `dev` target is the default. The `prod` target uses a separate catalog and landing
path; confirm that these resources exist and override runtime/compute variables as needed.
Use a separate least-privilege job identity for runtime data access. Configure failure
notifications and duration warnings in the Databricks job settings for your environment.

## Job behavior
- Tasks execute sequentially; downstream tasks run only after upstream success.
- Each task has up to two retries, a 60-minute timeout and a 60-second retry interval.
- The job allows one concurrent run to prevent overlapping full Gold refreshes.
- Job run ID and environment are passed to notebooks as parameters.
- Silver fails when the rejected-row ratio exceeds `max_reject_ratio` (default 10%).
- JSON operational events are written to driver logs; see
  [Monitoring and Recovery Runbook](../docs/monitoring-and-recovery.md).

## Local transformation tests
These tests execute the same PySpark transformation functions used by the notebooks.
They require Java and a compatible local Spark environment:

```bash
python -m pip install -r requirements-databricks-tests.txt
python -m pytest -q tests/test_databricks_transformations.py
```

The standard repository CI intentionally remains lightweight and skips these
Spark-specific tests when PySpark is not installed.

## Idempotency and operational boundaries
- Bronze merges using source file path plus payload hash. This supports replay of unchanged
  files; if a file is replaced in place, old rows remain in Bronze and Silver chooses the
  latest order timestamp within the current full-table view.
- The bundle enables Delta schema auto-merge for the job cluster. Treat schema changes as
  reviewed contract changes; do not enable uncontrolled schema evolution in a governed
  production platform.
- Silver valid records are MERGEd by `order_id`; a source-provided monotonic version should
  replace the sample timestamp tie-breaker for production.
- Quarantine is append-only and can duplicate rejected records on retry. Add a stable source
  event ID and MERGE for replay-safe quarantine.
- Gold is fully refreshed from Silver. This avoids stale aggregate groups after corrections
  or deletions, but may be expensive at scale.
- Count actions are included for portfolio telemetry; replace repeated full scans with
  efficient metrics for large workloads.
- Local Spark tests do not validate workspace permissions, orchestration, cloud connectivity,
  job identity, Delta concurrency or production performance.
