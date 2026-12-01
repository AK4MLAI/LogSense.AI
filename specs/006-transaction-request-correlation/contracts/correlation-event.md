# Correlated Event Contract: Correlation 1.0

## Input and output

Accept one valid [Log Event 1.0](../../001-agent-log-ingestion/contracts/event-envelope.md) object from the [pattern-analyzed stream](../../005-pattern-anomaly-novelty/contracts/pattern-event.md). Allow `parsed`, `identity`, `semantic`, `noise_analysis`, and `pattern_analysis` to be absent, null, or incomplete objects; preserve unknown enrichment versions and ignore them for evidence. Reject a non-object, non-null value for an entire optional section, invalid encoding or structural input, unsupported base envelope versions, and a preexisting `correlation` member.

Publish exactly the original event plus `correlation` conforming to the [Correlation 1.0 schema](./correlation.v1.schema.json). Preserve precise decoded values and raw text; whitespace, member order, and escape representation may differ. Copy an input key when non-null, including empty bytes, or use the original event ID in UTF-8. Do not copy Kafka headers or timestamps. All supported inputs remain eligible for normal publication.

## Result

`correlation_version` versions the addition; `status` and `reason` describe this observation independently of upstream severity. Always include `evidence`, `conflict`, `history_truncated`, `omitted_evidence`, `expired_groups`, and `evicted_groups`. Lifecycle counts are changes due to this observation, not totals; `history_truncated` applies to the event's scope.

| Status | Primary reason | Group relation |
|---|---|---|
| `confirmed` | `confirmed_match` | `member` of an existing group |
| `probable` | `qualified_match` | `probable_reference` only |
| `ambiguous` | `competing_candidates`, `identifier_conflict`, or `trace_conflict` | None; candidates can appear as evidence |
| `incomplete` | `awaiting_peer` | `opening_member` of a newly opened group |
| `incomplete` | `missing_scope`, `missing_time`, `late`, `unresolved_parent`, `missing_rule_evidence`, `scope_limit`, or `identifier_limit` | None |
| `uncorrelated` | `no_usable_identifier` or `no_matching_rule` | None |
| `not_analyzed` | `disabled`, `rule_failure`, or `state_failure` | None |

`group.ref` is an opaque run-local group reference. For a `member` or `opening_member`, include `first_observed_at`, `last_observed_at`, `retention_seconds` (expiry relative to last observed time on the same scope's progress), `member_count`, and `detail_limited`. A probable reference has only `ref` and its `relation`; it is not included in the member count. A later input may carry a now-confirmed group without any correction to earlier output. When a conflict is resolved by explicit policy, set `conflict: true` and give the policy and rejected evidence even when status is not `ambiguous`.

Include `time_basis` (`event` or `ingestion`) when observation time affects a decision. A timed evidence record includes both time bases, `observed_at` and `candidate_last_observed_at`, and the exclusive difference bound in seconds. Use canonical UTC timestamps with `Z`; retain available precision to microseconds (the shared parser's precision).

## Evidence

Each evidence item identifies a kind and, when a rule was applied, its stable configured ID and rule contract version (`1.0`). Include the mapped identifier types, source paths and applied operations for the input and retained witness as applicable. Include the relevant group reference and witness event ID for a match to a retained key. A parent-child record names the matched parent event; report that relationship when it supports the selected group even if an exact trace match ranks first. A time-qualified record gives the time condition. Identifier extraction conflicts without a rule instead include the competing mapped sources. When an applicable rule lacks required identifier evidence, use optional `evidence_issues` to identify the relevant mapping and fixed failure reason, at most one issue per configured mapping in configuration order. Do not report mappings excluded by source selector. Do not include normalized identifier values, scope values, raw messages, literal wrappers or pattern values in added metadata. Preserve those values only where already present in the input.

Keep the deciding rule evidence first and reserve space for a same-group parent link and an example of rejected evidence when applicable. For unresolved conflicts, retain both sides of the disagreement: competing groups, competing mappings, or the input and witness provenance for an incompatible trace. `trace_witness_event_id` and `trace_witness_identifiers` identify the event that established the conflicting trace; it may differ from the first witness for the matched key. Sort remaining evidence by rule priority, candidate group reference, and source path. Count omitted evidence records separately; truncating output evidence must not truncate candidate evaluation. `history_truncated` qualifies uniqueness as relative to active groups only. Correlation is not a causal or root-cause claim.

Example addition for a second event with a matching configured request:

```json
{
  "correlation_version": "1.0",
  "status": "confirmed",
  "reason": "confirmed_match",
  "time_basis": "event",
  "group": {
    "ref": "cg-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    "relation": "member",
    "first_observed_at": "2026-11-30T16:00:00Z",
    "last_observed_at": "2026-11-30T16:00:01Z",
    "retention_seconds": 900,
    "member_count": 2,
    "detail_limited": false
  },
  "conflict": false,
  "history_truncated": false,
  "evidence": [{
    "kind": "exact",
    "rule_id": "request",
    "rule_version": "1.0",
    "group_ref": "cg-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    "witness_event_id": "bead254a-e84c-4c0f-a0cc-c5fb9870a956",
    "identifiers": [{"type": "request_id", "field": ["attributes", "request_id"], "operations": ["trim"]}],
    "witness_identifiers": [{"type": "request_id", "field": ["attributes", "request_id"], "operations": ["trim"]}]
  }],
  "omitted_evidence": 0,
  "expired_groups": 0,
  "evicted_groups": 0
}
```

## Invalid input

Use the existing [quarantine record](../../002-identity-sensing/contracts/identified-event.md#quarantine-output) when enabled, with `correlation_collision` for a preexisting addition. Preserve the original value bytes and nullable key. Missing or conflicting identifiers, late observations, and recoverable capacity or evaluation limits do not enter quarantine.
