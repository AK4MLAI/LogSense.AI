# Identified Event Contract: Identity 1.0

## Input

Accept one valid UTF-8 JSON object per Kafka message, based on the [Epic 1 Log Event 1.0 envelope](../../001-agent-log-ingestion/contracts/event-envelope.md). Require the Epic 1 event ID, schema version `1.0`, collection and ingestion timestamps, source metadata, raw content, and attributes as defined there. Check optional source positions for nonnegative, nonempty ranges. Reject duplicate JSON members, non-finite numbers, invalid UTF-8 or Unicode scalar values, unsupported versions, Kafka tombstones, and inputs that already contain a top-level `identity`.

The only envelope compatibility relaxation is within `parsed`: accept it absent, `null`, or an object whose fields can be missing, null, or unusable as identity evidence. Reject other types for the whole section. Neither its status nor a particular parsed field is a prerequisite for resolving usable evidence. Preserve tolerated content as supplied and do not synthesize a `parsed` section. This is consumer tolerance, not a change to the Epic 1 producer contract.

## Normal output

Publish one UTF-8 JSON object with every original member and value unchanged and add only `identity`, conforming to [Identity 1.0 JSON Schema](./identity.v1.schema.json). `schema_version` still describes the input envelope. `identity.identity_version` independently describes the enrichment. No guarantee is made about JSON whitespace, member order, or escape spelling; equality compares decoded values without losing numeric precision. Retain the input Kafka key exactly when non-null, including empty bytes, or use the event ID encoded in UTF-8. Do not copy Kafka headers or timestamps.

`identity_status` is `conflict` when any dimension conflicts; otherwise it is `resolved` when all six resolve, `partial` when one or more but not all resolve, or `unknown` when none resolves. Dimension evidence is ordered and includes its source field or profile, the rule ID, original and normalized candidates, applied transformations, and disposition. It does not duplicate raw log contents. For unchanged input, configuration, and resolver version, only `resolved_at` may differ on replay.

An example identity object with logger evidence is:

```json
{
  "identity_version": "1.0",
  "resolver_version": "0.2.0",
  "resolved_at": "2026-11-30T14:35:12Z",
  "identity_status": "partial",
  "dimensions": {
    "application": {"status": "unknown", "value": null, "evidence": []},
    "service": {"status": "unknown", "value": null, "evidence": []},
    "component": {
      "status": "resolved",
      "value": "pilot.billing.Handler",
      "rule_id": "default:logger",
      "evidence": [{
        "kind": "configured_extraction",
        "field_path": "parsed.logger",
        "rule_id": "default:logger",
        "original_value": " pilot.billing.Handler ",
        "normalized_value": "pilot.billing.Handler",
        "normalization": ["trim"],
        "disposition": "supporting"
      }]
    },
    "host": {"status": "unknown", "value": null, "evidence": []},
    "instance": {"status": "unknown", "value": null, "evidence": []},
    "environment": {"status": "unknown", "value": null, "evidence": []}
  }
}
```

## Quarantine output

Only when the operator selects `quarantine`, publish one UTF-8 JSON error record with `error_version: "1.0"`, `reason`, `input_topic`, `partition`, `offset`, and `value_base64` (standard Base64 of the original bytes, or `null` for a tombstone). The reason is a fixed category: `missing_value`, `invalid_encoding`, `invalid_json`, `invalid_envelope`, `unsupported_schema`, or `identity_collision`. Retain the incoming Kafka key (including null) on the quarantine record. The original bytes and key may be sensitive; provision a restricted destination with limits sufficient for Base64 expansion. The producer's request limit is 4 MiB, and broker and topic limits may be lower. If the record cannot be delivered, do not advance progress or downgrade to `skip`. See the [delivery contract](./delivery.md).
