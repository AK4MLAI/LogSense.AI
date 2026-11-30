# Data Model: Semantic and Event Understanding

## Input and output

- **Input Event**: Log Event 1.0 fields and values, including optional parsed and Epic 2 identity objects. Required envelope data is checked independently of whether semantic evidence exists. No input fields are changed or synthesized. Optional identity context is read only from resolved Identity 1.0 dimensions.
- **Message Reference**: Input topic, partition, offset, assignment generation, nullable key bytes, and nullable payload bytes. The message reference, not the event ID, identifies a processing attempt. Two separate inputs may carry the same event ID.
- **Semantic Event**: Every original input field plus one `semantic` result. An existing `semantic` field is an invalid input collision. Retain the incoming key as bytes if present or use the original event ID otherwise.

## Rules, evidence, and extraction

| Entity | Fields and validation |
|---|---|
| Rule vocabulary | Versioned built-in category/action tokens with explicitly declared extensions; fixed outcomes; canonical event-type names. `unknown` is the absence of a known assertion. |
| Rule pack | Named, versioned data-only rule collection. Bundled `generic-common` is enabled by default; optional declared packs have the same limits and validation as local rules. Pack order is not precedence. |
| Rule | Globally unique ID, signed priority, one `all` or `any` group, independent category/action/outcome/event-type claims, and optional attribute extraction. A rule is eligible only if its group succeeds and at least one meaning-bearing condition is satisfied. |
| Condition | Rule-unique condition ID, literal object-member path, exact typed equality or literal substring, and optional case folding for text. Direct semantic paths provide meaning; severity, provenance, and identity are context only. |
| Evidence | Rule and optional pack IDs, field path, and either a matched condition ID or the name of an extracted attribute. References identify the configured predicate or extractor without copying raw fragments into the semantic result. |
| Extraction | Named attribute, source path, direct-field or literal-delimiter selection, target type, and explicit unit for duration. Validation problems produce an issue rather than a guessed value. |
| Semantic result | Version, UTC completion time, resolver version, status, category/action/outcome, optional canonical event type, attribute map, contributing rule IDs, evidence, conflicts, and extraction issues. |

See the exact [rule syntax and bounds](./contracts/rules.md) and [semantic result schema](./contracts/semantic.v1.schema.json).

## Resolver decisions

1. Evaluate priority groups from highest to lowest. Evaluate all rules and all conditions in the first group with matches. If any inspected group cannot be fully evaluated within the classification budget, emit `unknown` with reason `classification_limit` and no asserted meaning. Unvisited lower groups do not count toward the budget.
2. Resolve category, action, outcome, and event type independently from winning matches. No known candidate yields `unknown` (omit unavailable event type); one distinct known value resolves; two or more distinct known values make that claim conflicting. Retain undisputed claims. For each conflict, list each candidate value and the rule IDs that asserted it.
3. If any semantic claim conflicts, mark the result `ambiguous` and do not run the optional extractors. Otherwise run extraction from winning rules only. Agreeing values coalesce with their evidence; distinct attribute names can coexist. For different values of the same attribute, omit the attribute and report a `conflict` extraction issue for each implicated rule/path. For a failed individual extraction, report `missing`, `invalid`, or `limit`; a different successful extraction may still supply the attribute.
4. With no claim conflict, assign `classified` when category, action, and outcome are known (`not_applicable` is a known outcome); `partial` when any claim or attribute is known but the three required dimensions are not all known; `unknown` otherwise. A no-match result has reason `no_match`; matches producing no supported result have reason `insufficient_evidence`. Optional extraction failure alone never reduces a `classified` status.
5. Emit sorted `rule_ids`; evidence ordered by rule ID, kind, condition ID or attribute, then path; conflicts ordered by field and candidate value; and extraction issues ordered by attribute, rule ID, path, then reason. Within a priority group evaluate rules by ID, conditions by ID, and extractors by attribute and rule ID. This order, not declaration order, governs budget use. Only `resolved_at` changes when the same input is reprocessed under identical rules and resolver version.

## Delivery state

`received` -> `decoded` -> `resolved` -> `delivery_pending` -> `delivery_confirmed` -> `checkpoint_pending` -> `checkpoint_confirmed`. Invalid input uses the `skip_reported` or `quarantine_confirmed` branch. Only these terminal dispositions or confirmed normal delivery permit next-offset submission. Failed confirmation or changed ownership leaves the input eligible for replay under the [delivery contract](./contracts/cli-delivery.md#delivery-and-checkpoints). An `unknown` or `ambiguous` semantic outcome is a valid result, never a disposition failure.
