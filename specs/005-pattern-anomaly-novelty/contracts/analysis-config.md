# Pattern Analysis Configuration 1.0

Top-level sections are `agent`, `kafka`, and `pattern`. Use the shared [live settings](./cli-delivery.md). Reject unknown or duplicate keys, wrong types, out-of-range values, non-finite numerics, unsupported versions, or invalid rules before any input is opened. Booleans are not integers. Decimal settings are unquoted decimal numbers with at most six fractional places and must be loaded without binary floating-point conversion. Report a setting path and safe reason, not the rejected value. Validate supplied disabled settings too. Changes apply only on restart.

## Core limits

| Key under `pattern` | Default | Accepted values |
|---|---|---|
| `config_version`, `enabled` | `"1.0"`, `true` | Exact version string and Boolean |
| `time.window_seconds` | `300` | Integer 1 to 86,400 |
| `time.allowed_lateness_seconds` | `30` | Integer 0 to `min(3600, 15 * window_seconds)`; if omitted with a short custom window use `min(30, 15 * window_seconds)` |
| `time.future_skew_seconds`, `time.fallback_to_ingested_at` | `30`, `true` | Integer 0 to 3,600 and Boolean |
| `state.retention_seconds` | `max(3600, window_seconds + allowed_lateness_seconds)` | Integer from `window_seconds + allowed_lateness_seconds` through 604,800 |
| `state.max_scopes_per_detector`, `state.max_frequency_groups` | `128`, `1024` | Integers 1 to 512 and 1 to 4,096, respectively |
| `state.max_frequency_groups_per_scope` | `min(128, max_frequency_groups)` | Integer 1 to `min(256, max_frequency_groups)` |
| `state.max_novelty_signatures` | `4096` | Integer 1 to 16,384 across scopes |
| `state.max_empty_windows_per_scope_step` | `4` | Integer 0 to 16 |
| `max_findings_per_event` | `32` | Integer 1 to 64 |

The window–lateness constraint bounds the maximum of `ceil(lateness / width) + 1` concurrently open windows to 16 per detector scope. State limits do not allow an active scope or group to be silently evicted. See the [data model](../data-model.md) for incomplete coverage, expiry, and catch-up behavior.

## Shared detector settings

`detectors` is a mapping with optional `frequency`, `novelty`, `distribution`, and `co_occurrence` sections. `novelty` is on by default, `frequency` is on by default only when rules are supplied, and the other two require explicit `enabled: true`. An enabled detector with a rules list must declare at least one rule. If the stage or all detectors are off, publish a disabled result without touching detector state.

- `scope` is an ordered list of 1 to 8 distinct supported fields; default `[{field: service, missing: skip}]`. `grouping`, where used, is the same shape. An entry has `field`, `missing` (`skip` by default, `unknown`, or `fallback`), and `fallback` only for `missing: fallback`. A fallback must be a nonblank string of at most 256 UTF-8 bytes. Field allowlists and source version rules are in the [data model](../data-model.md). Explicitly replacing the default scope or default missing policy can combine observations the default would keep separate.
- Rule IDs and co-occurrence member IDs match `[a-z][a-z0-9._-]{0,63}`. Rule IDs are unique within each detector. A rule revision is a string `major.minor` (one to four digits per part); increment it when the rule's grouping, thresholds, or interpretation changes. Each rules list has at most 16 entries.
- An optional `scope_match` maps selected scope fields to exact, usable strings (no matching against inferred or fallback values). Omitting it allows any valid scope. Selector field names must be supported. Selector values and grouping evidence use exact case, with no globbing, coercion or normalization.
- `severity` is an optional list of at most 64 `{detector, rule_id, level}` assignments. Each targets a unique declared detector/rule pair and sets `info`, `low`, `medium`, `high`, or `critical`. Omitted assignment means no severity. It never affects eligibility, thresholds, state, or finding identity.

## Frequency

`grouping` defaults to `[{field: semantic.event_type, missing: skip}]`. Every rule requires `id`, `version`, `direction` (`increase` or `decrease`), `measure` (`count` or `rate_per_second`), and `threshold`. Optional `group_match` is an exact map covering all selected grouping fields; it establishes an expected group in each applicable scope. Without it, rules use observed groups. Preserve separate aggregates and baselines per group; applying the same configured reference to several groups does not merge them.

| Format | Meaning |
|---|---|
| `threshold: {kind: fixed, value: N}` | Inclusive upper or lower bound in the rule's measured unit; a count bound must be an integer |
| `threshold: {kind: percent, value: P, min_absolute: D}` | Inclusive directional percent change; `P > 0`, `D > 0` in the measured unit; decrease percent is at most 100 |
| `threshold: {kind: ratio, value: R, min_absolute: D}` | Factor `R > 1` and positive absolute difference `D` |
| `baseline: {kind: configured, value: N}` | Nonnegative configured expected count or rate in the rule's measured unit |
| `baseline: {kind: rolling}` | Use this group's eligible completed-window history; requires `rolling_baseline` below |

Numeric values other than the stated constraints are bounded by 1,000,000,000. `baseline` is required for relative rules and forbidden for fixed rules. Optional integer `min_observed_count` (default 0, same upper bound) is allowed only for increases. Zero baselines do not produce relative decisions.

`rolling_baseline` is absent by default. When any rule uses it, require `history_windows` (integer 1 to 64) and `min_windows` (integer 1 through `history_windows`); `max_age_seconds` defaults to `state.retention_seconds` and must be from `window_seconds` to 604,800. `include_anomalous` defaults to `false`. All rules compare a completed window before any shared group history is updated.

## Novelty

`grouping` defaults to `[{field: semantic.event_type, missing: skip}]`. Optional `scope_match` limits the novelty rule. The single rule has `id` and `version` defaulting to `first-seen` and `"1.0"`. `retention_seconds` defaults to 86,400 (valid 1 to 604,800). `redetect_after_expiry` defaults to `true`. If disabled and history has been lost, a missing signature is not proof of novelty. Apply the retention and late-input rules in the [data model](../data-model.md).

## Distribution and co-occurrence

- Distribution rules require `id`, `version`, `field` (`semantic.category`, `semantic.outcome`, or `semantic.event_type`), `value` (exact supported string), `baseline_share` (decimal 0 through 1), `min_sample_count` (integer 1 to 1,000,000,000), and `min_change_points` (decimal greater than 0 through 100). A rule can restrict `scope_match`. Reject invalid references and do not infer missing shares from other configured values.
- Co-occurrence rules require `id`, `version`, and `members`, with optional `scope_match`. Each rule has 2 to 4 distinct `{id, match, min_count}` members. `match` is a nonempty exact field/value mapping of up to 8 supported fields, and `min_count` is an integer 1 to 1,000,000,000. Each pair of selectors must have a common field with different required values so a single observation cannot satisfy both. No sequence or request conditions are supported.

```yaml
pattern:
  detectors:
    frequency:
      rules:
        - id: request-burst
          version: "1.0"
          direction: increase
          measure: count
          group_match: {semantic.event_type: request.failed}
          threshold: {kind: fixed, value: 20}
    novelty:
      enabled: false
    distribution:
      enabled: true
      rules:
        - id: failure-share
          version: "1.0"
          field: semantic.outcome
          value: failure
          baseline_share: 0.1
          min_sample_count: 100
          min_change_points: 20
    co_occurrence:
      enabled: true
      rules:
        - id: paired-dependencies
          version: "1.0"
          members:
            - {id: timeouts, match: {semantic.event_type: dependency.timed_out}, min_count: 5}
            - {id: connection-failures, match: {semantic.event_type: dependency.connection_failed}, min_count: 5}
  severity:
    - {detector: frequency, rule_id: request-burst, level: high}
```
