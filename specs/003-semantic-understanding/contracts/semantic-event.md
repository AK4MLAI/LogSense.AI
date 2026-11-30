# Semantic Event Contract: Semantic 1.0

## Input and compatibility

Accept one UTF-8 JSON object with the required [Log Event 1.0](../../001-agent-log-ingestion/contracts/event-envelope.md) fields. Follow the [Identity stage's input validation](../../002-identity-sensing/contracts/identified-event.md#input) for the base envelope, except that `identity` is now permitted and `semantic` is reserved. The optional `parsed` and `identity` values may be absent, null, or incomplete objects; no missing data is synthesized. When using identity for context, only an [Identity 1.0](../../002-identity-sensing/contracts/identity.v1.schema.json) dimension with `status: resolved` and a nonblank string value can be used. Unrecognized or missing identity versions are preserved but not interpreted. Reject other types for the whole optional sections, unsupported base envelope versions, duplicate members, invalid encoding or non-finite numbers, and any preexisting `semantic` member.

## Normal output

Publish exactly the original event plus `semantic`, which conforms to the [Semantic 1.0 schema](./semantic.v1.schema.json). Preserve precise decoded values and raw text; JSON whitespace, member order, and escape representation may differ. The upstream `schema_version` and `identity_version` remain unchanged. Preserve the incoming message key bytes, including an empty key; if absent use the original event ID encoded in UTF-8. Do not copy Kafka headers or timestamps.

Always include the semantic version, resolver version, UTC completion time, status, category/action/outcome, attribute map, rule identifiers, evidence, conflicts, and extraction issues. Use `unknown` for unsupported or disputed category/action/outcome, and omit unavailable or disputed event type and attributes. An `unknown` result carries `reason`: `no_match`, `insufficient_evidence`, or `classification_limit`. A classification limit carries no asserted claims or partial evidence. An `ambiguous` result lists conflicting semantic claims and candidate rule IDs and does not run optional extraction. The output preserves undisputed semantic claims in that case.

The following illustrates the added block for the timeout example in the [rule contract](./rules.md):

```json
{
  "semantic_version": "1.0",
  "resolver_version": "0.1.0",
  "resolved_at": "2026-11-30T15:00:00Z",
  "status": "classified",
  "category": "dependency",
  "action": "timed_out",
  "outcome": "failure",
  "event_type": "dependency.call.timed_out",
  "attributes": {"duration_ms": 2500},
  "rule_ids": ["payment-timeout"],
  "evidence": [
    {"kind": "condition", "rule_id": "payment-timeout", "condition_id": "billing-context", "path": "identity.dimensions.service.value"},
    {"kind": "condition", "rule_id": "payment-timeout", "condition_id": "timeout-message", "path": "parsed.message"},
    {"kind": "extraction", "rule_id": "payment-timeout", "attribute": "duration_ms", "path": "parsed.message"}
  ],
  "conflicts": [],
  "extraction_issues": []
}
```

In this example, the observed message is `Payment service call timed out after 2500 ms`, and resolved service identity `billing` is a qualifying context, not the cause or outcome. Evidence identifies paths and rule predicates rather than copying matching text. A configured attribute value appears only in the semantic output and is never echoed in diagnostics.

## Quarantine output

Under the opt-in `quarantine` input policy, use the [Epic 2 quarantine record](../../002-identity-sensing/contracts/identified-event.md#quarantine-output) with its original nullable bytes in Base64, unchanged nullable key, and sanitized input location. Reuse its generic reason codes, replacing `identity_collision` with `semantic_collision` for this stage. Quarantine never receives valid events solely because they are unknown, ambiguous, or partially extracted.
