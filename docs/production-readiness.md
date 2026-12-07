# Production Readiness and Known Limitations

This repository is a reference implementation, not a turnkey production deployment.

## Current implementation boundaries
- Databricks includes an Asset Bundle job definition for sequential Bronze, Silver and Gold tasks, with parameters, task retries, timeouts and a single-concurrent-run limit. It has not yet been validated or deployed in a real workspace.
- Databricks notebooks emit structured JSON driver-log events and Silver enforces a configurable rejected-row threshold. Job notification destinations and workspace monitoring must be configured by the deployer.
- Bronze replay protection uses source file path plus payload hash. Replacing a file in place does not remove older Bronze rows; production ingestion should use immutable source batch IDs or a durable file manifest.
- Silver valid records MERGE by order ID. The sample timestamp tie-breaker is not a substitute for a source-provided monotonic version.
- Quarantine remains append-only and can duplicate rejected records on retries.
- Gold performs a full refresh. This is easier to reason about for corrections/deletions but may be expensive at scale.
- ADF pipeline and dataset JSON reference linked services that must be created in the target factory. Validate the generated resource JSON in ADF before release.
- The Event Hubs example uses the Kafka-compatible endpoint. Authentication support and configuration must be verified for the selected namespace and runtime.
- The Function sample uses managed identity and assumes a Cosmos DB container partition key of `/storeId`.
- The Azure DevOps pipeline performs CI validation only; it intentionally does not deploy Azure resources or the Databricks bundle.

## Before production
1. Establish data contracts, ownership, classification and retention.
2. Define immutable source batch IDs, event ordering, late-arrival and replay semantics.
3. Make quarantine replay-safe with a stable source event ID and Delta MERGE.
4. Replace sample timestamp tie-breaking with a source-provided monotonic version.
5. Design incremental, correction-aware Gold processing after validating scale and deletion semantics.
6. Configure bundle deployment identity and separate least-privilege job runtime identity.
7. Configure job notifications, driver/cluster log delivery, retention, SLOs and on-call ownership.
8. Validate private networking, DNS, identity and service permissions end to end.
9. Test task retries and recovery after interruption at each Medallion stage.
10. Benchmark realistic volumes and tune partitioning, concurrency and service throughput.
11. Define cost budgets, lifecycle policies and disaster recovery exercises.
12. Perform security, privacy and architecture reviews.
