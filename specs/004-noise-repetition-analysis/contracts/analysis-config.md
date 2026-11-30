# Analysis Configuration 1.0

The top-level sections are `agent`, `kafka`, and `noise`. Omit `noise` for defaults. Reject unknown or duplicate keys, invalid types, non-finite numerics, and malformed values before opening input. Booleans do not count as integers. Reuse the repository's YAML loader and shared live settings. Report the setting path and a fixed reason, not the rejected text or value.

## Analysis settings

| Key under `noise` | Default | Accepted values |
|---|---|---|
| `config_version` | `"1.0"` | Exact string `"1.0"` |
| `enabled` | `true` | Boolean; `false` publishes a disabled result and never touches repetition state |
| `window_seconds` | `60` | Integer 1 through 86,400 |
| `repetition_threshold` | `2` | Integer 2 through 1,000,000 |
| `future_skew_seconds` | `30` | Integer 0 through 3,600 |
| `fallback_to_ingested_at` | `true` | Boolean |
| `state.max_groups` | `10000` | Integer 1 through 100,000 |
| `state.expiry_seconds` | `max(300, window_seconds)` | Integer from `window_seconds` through 604,800 |
| `grouping.dimensions` | See below | Ordered nonempty list of distinct `{name, missing}` entries |
| `normalization` | `[]` | Ordered list of at most 16 `{id, pattern, replacement}` entries |
| `policies` | `[]` | List of at most 64 rules defined below |

Dimension names are `application`, `service`, `component`, `host`, `instance`, `environment`, `semantic.category`, `semantic.action`, `semantic.outcome`, `semantic.event_type`, `semantic.error_code`, `parsed.level`, and `message`. The default list in order is service, component, semantic event type, semantic outcome, and message. The default entries use `marker`, except message uses `require`. For explicitly configured entries, `missing` defaults to `marker`; `omit` removes the missing dimension from the key and `require` prevents grouping. At least one included value must be present. See the [data model](../data-model.md) for field mapping and key encoding.

## Normalization

Start with nonblank `parsed.message`, otherwise nonblank `raw.content`; never trim or rewrite the event's source values. With no matches, use the exact message. Apply each configured rule once in list order, replacing non-overlapping matches left to right with literal text, including an empty replacement. No capture substitution, implicit masking, case folding, or Unicode normalization. See [RE2 syntax](https://github.com/google/re2/wiki/Syntax); look-around and pattern backreferences are not supported. Validate rules even when analysis is disabled.

- Rule IDs must match `[a-z][a-z0-9._-]{0,63}` and be unique. Patterns are nonempty and at most 256 UTF-8 bytes; replacements are at most 256 UTF-8 bytes. Compile at configuration load with a 1 MiB RE2 memory budget per pattern and native diagnostics disabled. Reject invalid patterns and patterns matching the empty input.
- Message representation is limited to 16,384 UTF-8 bytes before matching and at every intermediate step, even with no rules. Bound total replacements across rules to 256 per event. Build output incrementally and check limits before growing it. Stop if a rule matches a zero-width span on a nonempty message or an intermediate result exceeds limits. Do not retry with the exact message or use partial replacements.
- If all rules complete but the resulting message is blank, the message dimension is missing. On a safety limit, report `normalization_limit`; affected predicates have missing evidence, and grouping is unavailable if `message` was selected, regardless of its missing-value rule. An identity-only group can still be counted if a message-dependent policy cannot be evaluated. Only report applied rules from a completed normalization.
- A byte-oriented pattern must not split a UTF-8 character. If it does, treat the representation as unavailable and report `analysis_failed` instead of assembling a partial replacement.

## Policies

Each entry requires `id`, `version`, `priority`, `action`, `reason`, and `match`. IDs follow the rule ID grammar and are unique within policies. `version` is a string `major.minor` (each part one to four digits); increase it when a policy changes. `priority` is an integer from -10,000 through 10,000 and must be unique within its tier. `reason` is nonblank operator text of at most 256 UTF-8 bytes; it is published as written, never interpolated with input or copied to operational diagnostics.

`action` is `exclude`, `noise`, or `potential_noise`. `match` is a nonempty map of supported fields to single-operator maps:

| Policy input | Operator and value |
|---|---|
| Any dimension, whether or not included in the group key | `eq` with a nonblank exact string, at most 1,024 UTF-8 bytes (16,384 for `message`) |
| `count` | `gte` with a positive integer no greater than 1,000,000 |
| `rate_per_second` | `gte` with a positive finite decimal up to 1,000,000, at most six fractional places |
| `window_seconds` | `eq` with an integer from 1 through 86,400; the configured duration is available even without metrics |

Predicates are ANDed. Check every predicate; a definite false disqualifies the rule regardless of missing inputs. Otherwise missing inputs leave it indeterminate. Evaluate exclusions first, then other actions, in descending priority per tier. A definite match wins, an indeterminate candidate returns `unknown` before considering lower candidates, and a confirmed no-match across all rules returns `not_noise`. Exclusions return `not_noise` when matched and do not require repetition metrics. The `noise` and `potential_noise` actions additionally require `count >= repetition_threshold`; missing count makes that gate indeterminate. A `noise` rule must also declare at least one `count` or `rate_per_second` predicate and an equality test on `semantic.event_type`, `semantic.error_code`, or `message`. For an event with a known failure outcome, a `noise` rule that does not explicitly require `semantic.outcome: {eq: failure}` is ineligible. A rule for an expected failure must identify the specific expected pattern in its declared predicates and explain it in `reason`. Semantic sentinels such as `unknown` are not usable equality evidence.

```yaml
noise:
  normalization:
    - id: request-id
      pattern: 'Request [0-9]+'
      replacement: 'Request <ID>'
    - id: request-duration
      pattern: '[0-9]+ ms'
      replacement: '<DURATION> ms'
  policies:
    - id: health-checks
      version: "1.0"
      priority: 100
      action: noise
      reason: "Expected successful health checks crossed the configured threshold."
      match:
        semantic.event_type: {eq: health.check.completed}
        semantic.outcome: {eq: success}
        count: {gte: 100}
        window_seconds: {eq: 60}
```
