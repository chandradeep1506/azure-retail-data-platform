# Data Quality Rules

## Order entity

| Rule ID | Check | Severity | Expected handling |
|---|---|---|---|
| ORD-001 | `order_id` is present and non-empty | Critical | Quarantine |
| ORD-002 | `order_timestamp` parses and is within accepted range | Critical | Quarantine |
| ORD-003 | `quantity > 0` | Critical | Quarantine |
| ORD-004 | `unit_price >= 0` | Critical | Quarantine |
| ORD-005 | `sku` is present | High | Quarantine |
| ORD-006 | `currency` belongs to supported ISO currency set | High | Quarantine or mapping workflow |
| ORD-007 | `order_id` is unique within the defined source/business scope | High | Deduplicate or quarantine conflict |
| ORD-008 | Store and product references resolve to known master data | High | Hold for reference-data remediation |

## Quarantine record contract

Every rejected record should retain:
- Original source payload or a secure reference to it.
- `source_system`, `ingestion_timestamp`, `batch_id` / event ID.
- `rule_id` and human-readable `rejection_reason`.
- Processing version and pipeline run identifier.

Restrict access to quarantine data because it may contain sensitive source fields.

## Quality gate

A publication gate can evaluate:
- Critical-rule failures (must be zero unless an approved exception exists).
- Rejected-record ratio against a source-specific threshold.
- Schema drift and unexpected null-rate changes.
- Freshness and completeness for the expected delivery window.

Thresholds must be agreed with data owners and based on actual business tolerances; do not copy arbitrary percentages into production.