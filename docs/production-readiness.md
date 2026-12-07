# Production Readiness and Known Limitations

This repository is a reference implementation, not a turnkey production deployment.

## Current implementation boundaries
- Databricks scripts demonstrate the Medallion stages but require workspace-specific catalog, schema, storage and job configuration.
- ADF pipeline and dataset JSON reference linked services that must be created in the target factory. Validate the generated resource JSON in ADF before release.
- The Event Hubs example uses the Kafka-compatible endpoint. Authentication support and configuration must be verified for the selected namespace and runtime.
- The Function sample uses managed identity and assumes a Cosmos DB container partition key of `/storeId`.
- The Azure DevOps pipeline performs CI validation only; it intentionally does not deploy Azure resources.

## Before production
1. Establish data contracts, ownership, classification and retention.
2. Define idempotency, event ordering, late-arrival and replay semantics.
3. Replace sample append/overwrite behaviour with incremental Delta MERGE and tested recovery.
4. Add automated tests for transformation edge cases and integration boundaries.
5. Validate private networking, DNS, identity and service permissions end to end.
6. Define SLOs, alert thresholds, dashboards and on-call ownership.
7. Benchmark realistic volumes and tune partitioning, concurrency and service throughput.
8. Define cost budgets, lifecycle policies and disaster recovery exercises.
9. Perform security, privacy and architecture reviews.
