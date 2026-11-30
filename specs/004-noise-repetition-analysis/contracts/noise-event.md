# Noise-Analyzed Event Contract: Noise Analysis 1.0

## Input and output

Consume one UTF-8 JSON object using the existing [Log Event 1.0](../../001-agent-log-ingestion/contracts/event-envelope.md) envelope validation and the permitted optional fields in the [data model](../data-model.md). `semantic` is permitted as an optional object or null. Preserve unknown versions and incomplete contents; reject other types for the whole optional enrichment section, malformed payloads, unsupported envelope versions, and a preexisting `noise_analysis` member.

Publish exactly the original event plus `noise_analysis`, which conforms to the [Noise Analysis 1.0 schema](./noise-analysis.v1.schema.json). Preserve precise decoded values and raw text; whitespace, member order, and escape representation may differ. Do not copy Kafka headers or timestamps. Preserve any non-null key bytes including an empty key; if absent, use the original event ID in UTF-8. Never suppress a valid event based on this result.

## Added block

- `noise_analysis_version` independently versions the added result. `analyzer_version` identifies the software and `analyzed_at` is the UTC completion time; only the completion time can differ across otherwise identical evaluations with the same version, configuration, observation times, and starting state.
- `repetition` always includes `status`, `group_key_version`, `window_seconds`, `threshold`, `grouping_dimensions`, and `normalization_rule_ids`. Include `group_id` whenever the key can be computed, even if metrics are unavailable. Include `window_start`, `window_end` (exclusive), `first_seen`, `last_seen`, `time_source`, `count`, `rate_per_second`, and `threshold_met` together for `new_group` or `matched`. For `unknown` and `not_evaluated`, omit those metrics and provide a fixed `reason` describing the omission. `not_evaluated` has no group ID or used dimensions or rules.
- `noise` always includes `status`, `classification`, `reason`, and `evidence`. A matched rule or exclusion is `classified` and carries `policy_id` and `policy_version`. A confirmed no-match is `not_classified` / `not_noise` with `no_policy_match`. Missing decision evidence or a recoverable evaluation failure uses `unknown` / `unknown`. A disabled evaluation uses `not_evaluated` / `unknown` with `disabled`.
- `evidence.matched_fields` and `evidence.missing_fields` list distinct field names in lexical order for the selected or indeterminate candidate, including `count` for the implicit repetition gate where applicable. Include `evidence.metrics` only for evaluated numeric fields that matched. Do not copy original text, normalized text, identity values, or raw match operands into this block. Include the authored policy reason only for a matched rule. For no-match and disabled outcomes the evidence lists are empty.
- Overall status is `not_evaluated` when disabled; otherwise `analyzed` when repetition metrics and a noise decision are both available; otherwise `partial` when either a group ID or a noise decision is available; otherwise `unknown`. A confirmed no-match counts as a noise decision. If normalization fails but grouping and policy do not need the message, their independent decisions remain valid; an evaluated rule or omitted metric reports any resulting unavailability.

For example, the 100th successful health check in a 60-second window, with missing service and component, semantic type `health.check.completed`, outcome `success`, and exact message `Health check passed`, adds:

```json
{
  "noise_analysis_version": "1.0",
  "analyzer_version": "0.1.0",
  "analyzed_at": "2026-11-30T10:00:46Z",
  "status": "analyzed",
  "repetition": {
    "status": "matched",
    "group_id": "rep-01b8314b2059c870070e5088a1a6c954c3935deccbb21af53ad25010f6884c6c",
    "group_key_version": "1.0",
    "window_seconds": 60,
    "threshold": 2,
    "window_start": "2026-11-30T10:00:00Z",
    "window_end": "2026-11-30T10:01:00Z",
    "first_seen": "2026-11-30T10:00:00Z",
    "last_seen": "2026-11-30T10:00:45Z",
    "time_source": "event",
    "count": 100,
    "rate_per_second": 1.666666666667,
    "threshold_met": true,
    "grouping_dimensions": [
      {"name": "service", "status": "missing_marker"},
      {"name": "component", "status": "missing_marker"},
      {"name": "semantic.event_type", "status": "value"},
      {"name": "semantic.outcome", "status": "value"},
      {"name": "message", "status": "value"}
    ],
    "normalization_rule_ids": []
  },
  "noise": {
    "status": "classified",
    "classification": "noise",
    "policy_id": "health-checks",
    "policy_version": "1.0",
    "reason": "Expected successful health checks crossed the configured threshold.",
    "evidence": {
      "matched_fields": ["count", "semantic.event_type", "semantic.outcome", "window_seconds"],
      "missing_fields": [],
      "metrics": {"count": 100, "window_seconds": 60}
    }
  }
}
```

## Quarantine

If configured, use the existing [quarantine record](../../002-identity-sensing/contracts/identified-event.md#quarantine-output), replacing `identity_collision` with `noise_analysis_collision` for this stage. Retain the original bytes and nullable key. `unknown`, `partial`, and `not_evaluated` are valid analysis outcomes, not quarantine reasons.
