# Azure Data Factory templates

The JSON files are ARM-style ADF resource definitions intended as starting points:
- `pipelines/pl_retail_batch_ingestion.json`
- `datasets/ds_retail_source_csv.json`
- `datasets/ds_adls_bronze_csv.json`

## Required setup
1. Create linked services named `ls_retail_source_storage` and `ls_adls_gen2`.
2. Configure managed identity or approved credential references; never put secrets in JSON.
3. Create/validate the datasets and pipeline in an ADF development factory.
4. Set source/target containers, folders, file names and run date through pipeline parameters.
5. Add triggers, monitoring, alerting and environment-specific deployment configuration.

## Important
These templates are illustrative and must be validated in the target ADF instance. Linked services are intentionally not included because endpoint names, authentication and network topology are environment-specific. Review the generated ADF JSON after import and test with a small synthetic file before scheduling production runs.
