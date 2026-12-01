# Root-Cause Analysis Configuration 1.0

Use the shared strict YAML loader and [live delivery settings](./cli-delivery.md). Top-level keys: `kafka` (optional in preview), `log_level` (existing levels, default `INFO`), and required `root_cause_analysis`. Reject duplicate or unknown keys and invalid types. Validate supplied configuration before opening an input, even if a named pack or assessment is disabled. Settings changes require restart.

## Settings and limits

| Key under `root_cause_analysis` | Contract |
|---|---|
| `enabled` | Boolean, default `true`. If false, supported inputs receive `not_analyzed/disabled`, with no state changes. |
| `limits` | Required when enabled; no inferred defaults. Define each limit from the table below. |
| `operation` | Required when enabled. `{mode: group}` uses the assigned group as a single operation. `{mode: field, field: <alias>}` uses exact equality of a configured text field within the group. Missing values never match. |
| `facts` | Mapping of safe aliases to typed sources. Required when enabled. |
| `packs` | Ordered list of inline rule packs, each with a unique `id`, optional `enabled` (default `true`), and `rules` containing finding rules and/or recovery indicators. At least one finding rule or recovery indicator must be enabled when the stage is enabled. |
| `recovery` | Mapping with optional `enabled` (default `true`) and optional `applicable_when` containing carrier predicates. Only a definite false selector makes it inapplicable; missing needed facts make it unknown. If recovery is enabled along with the stage, at least one enabled indicator is required. |

| Limit key | Allowed integer range |
|---|---:|
| `max_active_scopes` | 1-1,000 |
| `max_events_per_scope` | 1-5,000 |
| `scope_lifetime_seconds` | 1-86,400 |
| `allowed_lateness_seconds` | 0-86,400 |
| `max_retained_facts_per_scope` | 1-20,000 |
| `max_evidence_per_result` | 2-64 across findings and recovery combined |
| `max_comparisons_per_event` | 1-100,000 ordered predicate, witness and indicator checks across the evaluation |

`max_active_scopes * max_events_per_scope` cannot exceed 100,000 observation slots and `max_active_scopes * max_retained_facts_per_scope` cannot exceed 250,000 fact slots. Validate integer bounds without coercing booleans. A work limit stops incomplete searches; retain only fully resolved decisions, report `work_limit`, and do not use partial search results to assert uniqueness, absence, no match, or recovery. History admission and output evidence limits are distinct; see the [state model](../data-model.md).

## Fact catalog

Each alias defines `source` and `type` (`text`, `number`, or `boolean`). Use a maximum of 64 aliases. IDs, aliases, and revisions are nonempty (up to 64 ASCII characters) and contain only letters, digits, dot, underscore or hyphen, starting with a letter or digit. Validate source families, path depth and permitted types before startup. Do not copy matched values to the result or logs.

| Source | Availability |
|---|---|
| `identity.<dimension>` | Resolved Identity 1.0 application, service, component, host, instance, or environment, as text. |
| `semantic.category`, `.action`, `.outcome`, `.event_type` | Undisputed, non-unknown Semantic 1.0 fields, as text. |
| `semantic.attributes.<name>` | Explicitly mapped, undisputed Semantic 1.0 attribute of the configured scalar type, without an invalid/conflicting extraction issue. Allows application error code, dependency, operation, resource, and duration mappings. |
| `attributes.<name>` | Explicitly mapped scalar from the base envelope's extension map; do not infer missing values or recursively search objects. |
| `pattern.novelty` | Boolean `true` only for a valid supported immediate novelty finding whose documented first event is the observation itself. Cite its finding ID. An absent, wider-scope, or untraceable finding is not negative evidence; never assume a window's carrier was a member of its evidence. |
| `parsed.message` | Requires a documented `extract` mapping with a RE2 `pattern` and a single named `group`; result is bounded text. Reject unknown or invalid captures. Do not read raw content, fall back to another source, or scan a parsed message over 4,096 UTF-8 bytes. |

Scalar text is nonblank and at most 256 UTF-8 bytes. Numeric comparisons use finite decimal values without coercion: a value must fit in at most 32 decimal digits in fixed-point notation, counting both sides of the decimal point. Write configuration literals as integers or quoted decimals without exponent syntax. A value of the wrong type or beyond the supported bound is missing evidence. Strict application order reads valid `parsed.event_timestamp` independently of mapped facts; there is no ingestion fallback. Supported upstream correlation relationship evidence is exposed by the dedicated relationship below rather than by arbitrary path lookup. Other upstream enrichments, including repetition aggregates, are forwarded even when not usable as scoped evidence.

## Finding rules

Each rule has `id`, `version`, `type` (`candidate_cause`, `contributing_condition`, or `symptom`), `scope` (`group` or `operation`), `subject` (text alias from the anchor), and `support`. Optionally set `enabled`, `moderate_when`, `strong_when` (hypotheses only), and `contradicts` (list of named clauses). Each clause has an `id` and `anchor`, a nonempty list of predicates. It can add `related`, another nonempty predicate list on a **different source event**, and `relations` between both observations. Aggregate by exact subject value; extra strength and contradiction clauses must match the same subject and applicable scope as support. Neither a different operation nor a second copy of an event can corroborate an operation rule.

- Predicates are `{field, op, value}` with `eq`/`ne` on a same-type value, or `lt`/`le`/`gt`/`ge` on a number. Predicate IDs in evidence derive from the stable clause ID plus role and one-based position (for example `timeout.anchor.1`). Every applicable anchor, related selector and relationship is a conjunction. Missing operands are undetermined unless another predicate has already made the conjunction false. A witness search with readable evidence but no candidate is no match; a relevant unknown, gap or work limit is not proof of no match.
- Relation forms: `{kind: same_value, anchor_field, related_field}`, `{kind: correlation_parent}` (related event ID is the upstream linked parent of the anchor in the same group), `{kind: declared_dependency, anchor_field, related_field, pairs}` (bounded explicit list of `{anchor, related}` text pairs), and `{kind: application_before}` (the related observation strictly preceded the anchor in application time). Require at least one non-time relationship for a multi-observation clause. A symptom requires a related witness. An operator-declared dependency is configuration, not an observed attribute.
- `support` is the minimum proof. Hypotheses start at `limited`; matched `moderate_when`/`strong_when` can raise them, with `strong` ranked above `moderate`. Contradiction matches are shown and lower strong to moderate or moderate to limited; a limited hypothesis is explicitly qualified, not raised or treated as fact. A known relevant gap qualifies surviving support and prevents a `strong` claim; if needed support cannot be established, omit the finding. Symptoms have no strength score, and can be qualified by opposing evidence.
- Rule IDs are globally unique across all findings and indicators. Cap configuration at 64 rules total, six optional contradiction clauses per rule, eight predicates per witness, four relations per clause and 64 dependency pairs per relation. Reject duplicate clause IDs within a rule, missing aliases, invalid operator/type combinations, incompatible relation fields, and unusable rule shapes. Never execute expressions, user code, or templates.

## Recovery indicators

An indicator is a rule with `id`, `version`, `type` (`recovery_success`, `terminal_failure`, or `active`), optional `enabled`, and `when` (a nonempty single-observation predicate list). Indicators always use the selected operation. A success indicator may specify `supersedes`, a list of terminal failure indicator IDs. The targets must exist even for disabled packs and must be enabled for an enabled success indicator. No other rule may specify `supersedes`; reject invalid targets and duplicate entries. No priority order hides terminal disagreement.

For each retained qualifying success/failure pair, supersede the failure only when both belong to the same operation, the failure indicator is named by the success, and the success's application timestamp is strictly later. Cite both observations. Absence of success does not prove terminal failure; a failure indicator must match. A known decision-relevant gap cannot be resolved by silence. See the [event contract](./root-cause-event.md) for output decisions.

## Example pack

The fixture uses application-specific names for illustration, not defaults. It recognizes dependency timeouts, correlated repeated retries, a linked operation failure, successful completion, a later superseding retry, and positive active and terminal indicators.

```yaml
root_cause_analysis:
  limits:
    max_active_scopes: 20
    max_events_per_scope: 50
    scope_lifetime_seconds: 300
    allowed_lateness_seconds: 60
    max_retained_facts_per_scope: 250
    max_evidence_per_result: 32
    max_comparisons_per_event: 5000
  operation: {mode: field, field: operation_id}
  facts:
    event_type: {source: semantic.event_type, type: text}
    operation_id: {source: attributes.operation_id, type: text}
    dependency: {source: semantic.attributes.dependency, type: text}
  packs:
    - id: example-operations
      rules:
        - id: dependency-timeout
          version: "1.0"
          type: candidate_cause
          scope: operation
          subject: dependency
          support:
            id: timeout
            anchor: [{field: event_type, op: eq, value: dependency.call.timed_out}]
        - id: repeated-retry
          version: "1.0"
          type: contributing_condition
          scope: operation
          subject: dependency
          support:
            id: retry-pair
            anchor: [{field: event_type, op: eq, value: operation.retry.started}]
            related: [{field: event_type, op: eq, value: operation.retry.started}]
            relations: [{kind: same_value, anchor_field: dependency, related_field: dependency}]
        - id: linked-operation-failure
          version: "1.0"
          type: symptom
          scope: operation
          subject: dependency
          support:
            id: linked-failure
            anchor: [{field: event_type, op: eq, value: operation.failed}]
            related: [{field: event_type, op: eq, value: dependency.call.timed_out}]
            relations:
              - {kind: same_value, anchor_field: dependency, related_field: dependency}
              - {kind: application_before}
        - id: terminal-operation-failure
          version: "1.0"
          type: terminal_failure
          when: [{field: event_type, op: eq, value: operation.failed}]
        - id: explicit-completion
          version: "1.0"
          type: recovery_success
          when: [{field: event_type, op: eq, value: operation.completed}]
        - id: retry-success
          version: "1.0"
          type: recovery_success
          when: [{field: event_type, op: eq, value: operation.retry.completed}]
          supersedes: [terminal-operation-failure]
        - id: retry-in-progress
          version: "1.0"
          type: active
          when: [{field: event_type, op: eq, value: operation.retry.started}]
```
