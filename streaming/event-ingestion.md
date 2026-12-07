# Event Ingestion Design

## Example event envelope

```json
{
  "event_id": "evt-7a2d8f",
  "event_type": "InventoryAdjusted",
  "event_version": "1.0",
  "event_time": "2026-11-01T10:12:45Z",
  "producer": "store-inventory",
  "correlation_id": "corr-10021",
  "payload": {
    "store_id": "STORE-01",
    "sku": "SKU-100",
    "delta_quantity": -2
  }
}
```

All values are synthetic examples.

## Processing stages
1. Producer authenticates using an approved identity mechanism and publishes to a governed Event Hubs namespace/topic.
2. Consumer validates required envelope fields and supported event version.
3. Persist raw event and ingestion metadata before applying business transformations.
4. Apply event-time handling, deduplication and ordering rules.
5. Route invalid payloads to a quarantine/dead-letter path with diagnostic metadata.
6. Publish curated events or operational projections only after validation.

## Reliability checklist
- Use stable `event_id` values and idempotent downstream writes.
- Define partition key based on ordering and scaling requirements (for example, store or aggregate key).
- Configure consumer checkpoints and retention to support replay.
- Monitor incoming/outgoing throughput, throttling, consumer lag, processing failures and checkpoint health.
- Define poison-message handling and a controlled replay process.
- Plan schema compatibility (backward/forward compatibility) and event version deprecation.
- Protect payloads in transit and at rest; avoid sensitive data in event headers and logs.

## Event Hubs and Kafka
Choose the protocol and client library based on platform constraints, authentication support, operational standards and required features. Kafka compatibility does not make Event Hubs and a self-managed Kafka cluster operationally identical.

## Delivery semantics
Assume at-least-once delivery across boundaries. Exactly-once outcomes require coordinated transactional semantics and are not guaranteed simply by enabling checkpointing. Make side effects idempotent and reconcile operational projections against authoritative curated data.