# Operational Serving Contract: Cosmos DB

## Purpose
Cosmos DB is an operational projection for low-latency access patterns. The lakehouse remains the analytical system of record for historical and exploratory workloads.

## Example document
```json
{
  "id": "STORE-01_SKU-100",
  "storeId": "STORE-01",
  "sku": "SKU-100",
  "availableQuantity": 42,
  "sourceVersion": "inventory-event-000184",
  "updatedAtUtc": "2026-11-01T10:12:45Z"
}
```

## Design considerations
- Select the partition key from dominant read/write access patterns and expected cardinality.
- Use deterministic IDs to make upserts idempotent.
- Define conflict resolution and source ordering explicitly.
- Set TTL only where business retention requirements permit it.
- Size throughput using representative load tests; monitor RU consumption, throttling, latency and hot partitions.
- Avoid treating the operational container as a substitute for governed historical storage.

## Function/API boundary
An Azure Function or API layer should:
- Validate request shape and caller identity.
- Enforce authorisation at the appropriate resource/entity scope.
- Apply input size and rate limits.
- Use managed identity where supported.
- Return stable error contracts and correlation IDs.
- Avoid logging tokens, secrets or unnecessary personal data.

## Reconciliation
Run periodic comparisons between the authoritative curated inventory view and the operational projection. Record drift, repair safely, and make repair operations idempotent.