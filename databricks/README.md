# Databricks workflow

Run the source notebooks in this order:
1. `01_bronze_ingestion.py`
2. `02_silver_validation.py`
3. `03_gold_sales_aggregation.py`

The shared transformation module `retail_transformations.py` contains the Silver
validation/deduplication and Gold aggregation logic. Keep it in the same Databricks
workspace folder as the notebooks so the notebooks can import it.

## Workspace setup
- Create a Unity Catalog catalog and schemas: `retail_dev.bronze`, `retail_dev.silver`, `retail_dev.gold`.
- Upload the synthetic CSV to a governed landing Volume or change `SOURCE_PATH`.
- Grant the job identity only the required USE CATALOG, USE SCHEMA, READ VOLUME and table permissions.
- Run on a supported Databricks Runtime with Delta Lake.
- Ensure the workspace supports importing the adjacent Python source module.

## Local transformation tests
These tests execute the same PySpark transformation functions used by the notebooks.
They require Java and a compatible local Spark environment:

```bash
python -m pip install -r requirements-databricks-tests.txt
python -m pytest -q tests/test_databricks_transformations.py
```

The standard repository CI intentionally remains lightweight and skips these
Spark-specific tests when PySpark is not installed. The existing CI still compiles
Python, runs the data-contract tests and validates JSON templates.

## Idempotency and operational behavior
- Silver valid records are MERGEd by `order_id`; replaying the same valid order batch updates
  the target rather than appending another valid row.
- The sample uses `order_ts` and `_ingested_at_utc` to choose the latest record within the
  batch. A production source should provide a monotonic source version/sequence.
- Quarantine is append-only in this sample and can duplicate rejected records on replay.
  Add a stable rejection/event key and MERGE if replay-safe quarantine is required.
- Gold is fully refreshed from Silver. This avoids stale aggregate groups after corrections
  or deletions, but may be expensive at scale. Use a scoped incremental MERGE only after
  defining correction, deletion and late-arriving-data semantics.
- Avoid repeated full-table count actions in large workloads; emit metrics from the write
  and quality process.
- Add schema evolution policy, expectations, workflow-level retries and alerting.
- Use separate deployment and runtime identities. Do not store credentials in notebooks.

## Important limitation
Local Spark tests validate transformation behavior only. They do not validate a Databricks
workspace, Unity Catalog grants, cloud storage access, Delta table permissions, job orchestration
or production performance.
