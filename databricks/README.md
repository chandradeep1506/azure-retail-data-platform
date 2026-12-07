# Databricks workflow

Run the source notebooks in this order:
1. `01_bronze_ingestion.py`
2. `02_silver_validation.py`
3. `03_gold_sales_aggregation.py`

## Workspace setup
- Create a Unity Catalog catalog and schemas: `retail_dev.bronze`, `retail_dev.silver`, `retail_dev.gold`.
- Upload the synthetic CSV to a governed landing Volume or change `SOURCE_PATH`.
- Grant the job identity only the required USE CATALOG, USE SCHEMA, READ VOLUME and table permissions.
- Run on a supported Databricks Runtime with Delta Lake.

## Production hardening before deployment
- Parameterise catalog, schema, paths and run IDs with job parameters.
- Use Auto Loader or a controlled incremental file discovery strategy for high-volume landing.
- Replace append-only Silver writes with idempotent Delta MERGE keyed by a stable business key and source version.
- Define late-arriving update and delete semantics.
- Avoid repeated full-table count actions in large workloads; emit metrics from the write/quality process.
- Add schema evolution policy, expectations, unit tests and workflow-level retries.
- Use separate deployment and runtime identities. Do not store credentials in notebooks.
