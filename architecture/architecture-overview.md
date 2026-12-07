# Architecture Overview

## 1. Scope and quality attributes

The reference platform addresses four workload classes:
- Scheduled ingestion of POS, ERP, inventory and product extracts.
- Event ingestion for order, payment-status and inventory-change events.
- Analytical transformations and governed data products.
- Low-latency operational lookup through a serving store.

Primary quality attributes are reliability, recoverability, security, data correctness, maintainability and cost transparency. Latency and throughput targets are workload-specific and are deliberately not fabricated here.

## 2. Logical layers

| Layer | Azure services / pattern | Responsibility |
|---|---|---|
| Source | POS, ERP, e-commerce, supplier APIs | Produce business data |
| Batch ingestion | Azure Data Factory | Schedule, orchestrate, extract and land |
| Event ingestion | Event Hubs; Kafka-compatible clients | Buffer and distribute events |
| Storage | ADLS Gen2 | Durable lake storage |
| Processing | Azure Databricks / PySpark | Validate, transform and aggregate |
| Governance | Unity Catalog | Catalog, permissions and lineage |
| Serving | Azure Functions and Cosmos DB | Controlled operational APIs and lookups |
| Consumption | Microsoft Fabric / Power BI | Analytics and reporting |
| Delivery | Azure DevOps / Git | CI/CD and change management |

## 3. Medallion data contracts

### Bronze
- Preserve source payloads with minimal transformation.
- Add `ingestion_timestamp`, `source_system`, `batch_id` and source file/event metadata.
- Keep replay and audit requirements in mind.
- Restrict access to raw and potentially sensitive data.

### Silver
- Enforce schema and data types.
- Standardise business keys and timestamps.
- Deduplicate using a documented business key and event ordering rule.
- Separate invalid records into quarantine with reason codes.
- Apply approved masking or tokenisation rules where required.

### Gold
- Publish stable business entities and aggregates.
- Define grain, ownership, refresh expectations and metric semantics.
- Optimise for consumption patterns rather than mirroring source layouts.

## 4. Batch path

1. ADF executes parameterised extraction and landing pipelines.
2. Data is written to ADLS Gen2 Bronze using date/source partition conventions selected from observed query and file patterns.
3. Databricks jobs process incremental data and write Delta tables.
4. Quality gates determine whether Silver/Gold publication can proceed.
5. Pipeline metadata and quality outcomes are made observable.

A retry must not create duplicate business facts. Use deterministic batch identifiers, idempotent writes and controlled merge semantics.

## 5. Streaming path

1. Producers publish versioned event envelopes to Event Hubs (or a Kafka-compatible endpoint).
2. Consumers validate the envelope and persist durable raw events.
3. Structured Streaming or a downstream processing job handles event-time semantics, late arrivals and checkpointing.
4. Selected event types may be routed to an operational integration service.
5. Dead-letter/quarantine handling captures malformed or unprocessable events.

Do not assume exactly-once delivery across every external boundary. Design for at-least-once delivery and make consumers idempotent.

## 6. Operational serving

Cosmos DB is treated as an operational read/write store, not a replacement for the analytical lakehouse. Azure Functions can expose controlled APIs or process integration messages. Define partition keys from access patterns and validate RU/s, payload size, consistency and retention requirements before production use.

## 7. Resilience and regional design

A multi-region design may use Traffic Manager or another approved global routing mechanism, regional Application Gateways and regional API Management instances. Event Hubs, storage, Databricks and Cosmos DB each have their own replication and failover characteristics; these must be designed and tested independently.

A disaster recovery runbook should state:
- Recovery time objective (RTO) and recovery point objective (RPO).
- Which region is active and how failover is initiated.
- Data replication and checkpoint recovery procedures.
- DNS/routing, API and identity dependencies.
- Validation steps and failback criteria.

## 8. Observability

Capture correlation IDs, pipeline/run IDs, source, event time, processing time, row counts, rejected counts, freshness and duration. Alert on business-impacting symptoms (stale data, failed quality gate, growing lag), not only infrastructure errors.

## 9. Key trade-offs

See [Architecture Decision Records](architecture-decisions.md) for rationale and alternatives.