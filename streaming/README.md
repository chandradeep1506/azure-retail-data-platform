# Event Hubs streaming example

`event_hubs_to_delta.py` demonstrates a Kafka-compatible Structured Streaming consumer that lands raw event envelopes and broker metadata into a Delta Bronze path.

## Configuration
Set these values using a secure job configuration mechanism:
- `EVENT_HUBS_BOOTSTRAP`: namespace Kafka endpoint, including port.
- `EVENT_HUB_NAME`: Event Hubs entity name.
- `KAFKA_SASL_JAAS_CONFIG`: authentication configuration retrieved securely at runtime.
- `CHECKPOINT_PATH`: durable, unique checkpoint path for this query.
- `BRONZE_PATH`: governed Delta output path.

## Production considerations
- Validate the exact Event Hubs Kafka endpoint, supported SASL mechanism and authentication method for your namespace/runtime.
- Use a dedicated checkpoint path per query and environment.
- Implement schema version compatibility, malformed-event quarantine and replay procedures.
- Define retention and consumer lag alert thresholds.
- Review partition count and key strategy against ordering and throughput requirements.
- Configure a controlled starting-offset policy; `latest` is appropriate only when skipping historical events is intended.
- Do not share checkpoint directories between independent streaming queries.
