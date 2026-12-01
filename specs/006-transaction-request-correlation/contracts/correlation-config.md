# Correlation Configuration 1.0

Use the existing safe YAML configuration loader and [live settings](./cli-delivery.md). The optional top-level `correlation` section defaults to disabled when absent. Supply `enabled` when the section is present. Disabled mode has no rules or state requirements, but settings supplied in that mode still validate. Enabled mode requires the following sections; there are no default rules, precedence, scopes, or state limits.

| Field | Contract |
|---|---|
| `scope.fields` | Ordered nonempty list of 1-8 distinct field paths. All must resolve to nonempty strings. Use a shared dimension, such as a deployment domain, for cross-service correlation. Include a service dimension for isolation. |
| `identifiers` | Ordered list of 1-64 distinct mappings. Each requires `type`, `field` and `normalization`, and optionally `source_id` for exact restriction to a source. |
| `rules` | 1-64 rules with distinct safe `id` labels and distinct positive `priority` integers. Lower numbers rank first. Every type a rule uses requires a mapping. At least one exact or composite rule must allow opening. |
| `conflict_policy` | `ambiguous` (default) or `prefer_precedence`, defined below. |
| `time` | Required `allowed_lateness_seconds` and `max_future_skew_seconds` (nonnegative integers), and `ingestion_fallback` (boolean). |
| `state` | Required positive integers `retention_seconds`, `max_scopes`, `max_active_groups`, `max_member_refs_per_group`, `max_identifiers_per_group`, and `max_evidence_per_event`. Evidence limit is at least three. |

Use signed 32-bit upper bounds for integer settings, and reject boolean values where integers are required. Compute time differences without adding settings to timestamps that might overflow. Unknown keys, unsupported mechanism or rule combinations, duplicate rules or priorities, invalid formats, and overlapping delivery destinations fail before processing. Report safe setting paths and fixed reasons, not configured identifier or credential values. Apply changes only on restart.

## Fields and normalization

- Field paths are sequences of 2-8 named object members, such as `[attributes, request_id]`. Use explicit paths under `attributes`, `parsed`, `source`, or supported `identity` and `semantic` objects. For `identity` and `semantic`, accept only their supported enrichment versions and observed field values; do not treat a fallback, unknown marker, or prior pattern/noise finding as correlation evidence. No array indexing, wildcard search, recursive lookup, raw-message extraction, or bare `id` inference. Allow ordinary field names up to 128 characters. Rule IDs use 1-64 ASCII letters, digits, underscores, or hyphens; keep operator-defined labels nonsensitive.
- Identifier types: `request_id`, `correlation_id`, `transaction_id`, `trace_id`, `span_id`, `parent_span_id`, `workflow_id`. Scope values and identifiers are strings of at most 256 Unicode characters before and after normalization, with no control characters. Empty or whitespace-only results are unusable. Scope values match exactly without implicit normalization.
- `normalization` is a mapping with optional `trim` (boolean, default `false`), `case` (`preserve`, `lower`, `upper`; default `preserve`), `prefix` and `suffix` (exact nonempty strings, at most 256 characters), and `format` (optional RE2 full-match pattern of at most 256 characters). Apply trim, remove configured prefix/suffix if both required literals match at the corresponding edges, apply the configured case policy, then validate. An empty normalization mapping preserves the value. Only use case conversion or literal removal when the identifier format defines that equivalence. Retain the successful mapping's source path and operations. Treat multiple mappings of the same type with differing usable normalized values as a conflict, not a first-match extraction.
- Match failures for missing fields, wrong types, unusable values, or unsupported upstream versions are evidence limitations, not invalid events. Operational logs never include field values. The output uses references and provenance, not normalized identifier or scope values.

## Rule shapes

All rules specify `id`, `priority` and `kind`. The remaining allowed keys depend on `kind`.

| `kind` | Required or optional fields | Behavior |
|---|---|---|
| `exact` | `identifier`; optional `opens_group` (default `false`) | Same type and normalized value in the same scope. `span_id` and `parent_span_id` cannot be used here. |
| `composite` | `identifiers` (at least two distinct types); optional `opens_group` (default `false`) | Every component must occur together on a retained member, in the same scope. Do not construct tuples by joining components learned from different events. Span types belong only to `parent_child`. |
| `parent_child` | No extra fields; requires configured `trace_id`, `span_id`, and `parent_span_id` mappings | A child names a span already observed in a member of the same trace and scope. No standalone group opening or reverse inferred parent link. |
| `time_bounded` | `identifiers` (nonempty list of distinct non-span types), `max_difference_seconds` (positive integer) | All non-time components must occur together on a retained member and point to a unique eligible group within the exclusive time bound. No opening, confirmed membership, or retention refresh. Not evaluated in lieu of an unresolved conflict from strong rules. |

An exact, composite, or parent-child rule can supply confirmed evidence. Preserve conflicts regardless of rule priority. `prefer_precedence` selects only the unique eligible group supported by the highest-ranked matching rule of the applicable strength; ties remain ambiguous. Do not apply it to incompatible traces, scopes, or conflicting values for one identifier type on the input. If it resolves a conflict, record the rejected group or groups and their rule evidence; do not copy competing identifiers into the selected group. See the [decision flow](../data-model.md#decision-flow).

## Example

```yaml
correlation:
  enabled: true
  scope:
    fields: [[attributes, deployment]]
  identifiers:
    - type: request_id
      field: [attributes, request_id]
      normalization: {trim: true}
    - type: transaction_id
      field: [attributes, transaction_id]
      normalization: {trim: true}
    - type: workflow_id
      field: [attributes, workflow_id]
      normalization: {trim: true}
  rules:
    - {id: transaction, priority: 10, kind: exact, identifier: transaction_id, opens_group: true}
    - {id: request, priority: 20, kind: exact, identifier: request_id, opens_group: true}
    - {id: workflow-context, priority: 30, kind: time_bounded, identifiers: [workflow_id], max_difference_seconds: 300}
  conflict_policy: ambiguous
  time: {allowed_lateness_seconds: 30, max_future_skew_seconds: 30, ingestion_fallback: true}
  state:
    retention_seconds: 900
    max_scopes: 64
    max_active_groups: 1024
    max_member_refs_per_group: 32
    max_identifiers_per_group: 128
    max_evidence_per_event: 16
```

In this example, a workflow identifier alone never opens or confirms a transaction group. The values are pilot examples, not implicit defaults.
