# Architecture Decision Records

These are illustrative decisions for the reference design. Real deployments should validate them with workload measurements and organisational standards.

## ADR-001: Use a Medallion lakehouse

**Status:** Accepted for reference design

**Decision:** Separate raw, validated and curated datasets into Bronze, Silver and Gold.

**Why:** Clearer data quality boundaries, replay capability, lineage and consumer contracts.

**Alternatives:** Source-specific staging only; dimensional warehouse-only design.

**Consequences:** Additional storage and lifecycle management are required. Layer transitions need explicit quality gates and ownership.

## ADR-002: Separate batch orchestration from event ingestion

**Status:** Accepted

**Decision:** Use ADF for scheduled/batch orchestration and Event Hubs for event ingestion.

**Why:** These workloads have different delivery, replay, latency and operational characteristics.

**Consequences:** Shared metadata, monitoring and governance conventions are needed to provide a coherent platform experience.

## ADR-003: Treat Cosmos DB as an operational serving store

**Status:** Accepted

**Decision:** Use Cosmos DB for low-latency operational access patterns; retain ADLS/Delta as the analytical foundation.

**Why:** Operational lookup and analytical exploration have different query and cost profiles.

**Consequences:** Serving projections require ownership, idempotent updates, partition-key design and reconciliation.

## ADR-004: Design consumers for at-least-once delivery

**Status:** Accepted

**Decision:** Assume duplicate delivery can occur at system boundaries and make processing idempotent.

**Why:** Retries, replays and network failures are normal distributed-system behaviours.

**Consequences:** Define event IDs, deduplication windows, merge keys and retention policies.

## ADR-005: Centralise governance and identity controls

**Status:** Accepted

**Decision:** Use Unity Catalog for lakehouse governance and managed identities / Key Vault references for Azure service access.

**Why:** Reduce embedded secrets and establish consistent access control, auditing and lineage.

**Consequences:** Identity, network and permission setup must be included in environment deployment and testing.

## ADR-006: Make regional DR an explicit operational capability

**Status:** Proposed

**Decision:** Document regional dependencies, RTO/RPO, failover and failback rather than assuming that deploying resources in two regions automatically provides resilience.

**Why:** Components have different replication and failover models.

**Consequences:** Requires runbooks, recovery exercises and measured service-level objectives.