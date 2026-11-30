# Semantic Rule Configuration 1.0

## Rule sets and packs

The optional `semantic` section in the stage YAML accepts `rules_version` (default `"1.0"`), `vocabulary`, `rules`, and `rule_packs`. With no section, only the bundled `generic-common` pack is enabled. Its guarded, language-agnostic rules recognize standard semantic tokens or specific literal messages for startup, request, dependency, validation, operation, and exception cases. It does not derive outcomes from log level, logger, or identity.

`rule_packs.enabled` replaces the default enabled list; an empty list disables all packs. `rule_packs.files` maps pack IDs to UTF-8 YAML paths relative to the stage configuration file. A file contains `pack_id`, `rules_version`, and `rules`; the declared ID must match the configured ID. Do not load scripts, code, nested pack references, or remote packs. The bundle ID cannot be redefined. All declared packs are validated at startup, even if disabled; rules from disabled packs never match. Rule IDs are unique across local rules and all declared packs, including the bundle. Rule, pack, and condition IDs are at most 64 ASCII characters from letters, digits, dot, underscore, and hyphen.

Built-in categories: `lifecycle`, `request`, `dependency`, `operation`, `validation`, `exception`, `security`, `audit`. Built-in actions: `started`, `received`, `called`, `completed`, `failed`, `retried`, `timed_out`, `rejected`, `created`, `updated`, `deleted`. `vocabulary.categories` and `vocabulary.actions` add distinct lowercase snake-case tokens, up to 64 characters. They cannot redefine a built-in value or `unknown`. Outcomes are `success`, `failure`, `unknown`, and `not_applicable`; not-applicable is an explicit known outcome. `event_type` is an optional lowercase dot-separated name, with snake-case segments, up to 128 characters.

```yaml
semantic:
  rules_version: "1.0"
  vocabulary:
    actions: [cancelled]
  rule_packs:
    enabled: [generic-common]
  rules:
    - id: payment-timeout
      priority: 200
      match:
        all:
          - id: timeout-message
            path: parsed.message
            operator: contains
            value: "Payment service call timed out"
          - id: billing-context
            path: identity.dimensions.service.value
            operator: equals
            value: "billing"
      claims:
        category: dependency
        action: timed_out
        outcome: failure
        event_type: dependency.call.timed_out
      extract:
        duration_ms:
          path: parsed.message
          between: {prefix: "after ", suffix: " ms"}
          type: duration
          unit: ms
```

## Matching and evidence

- `priority` is an integer from `-10000` to `10000`; higher wins. A rule supplies at least one known claim or one extractor. A match contains exactly one nonempty `all` or `any` list. A condition requires `id`, `path`, `operator`, and `value`; `case_sensitive` defaults to true and applies only to strings. `equals` compares like types only (text, integer, or Boolean; a Boolean is not an integer). `contains` searches for a nonblank literal string. Case-insensitive operations Unicode-case-fold both strings; there is no implicit trimming or Unicode normalization. Missing, null, blank, and incompatible values are non-matches.
- Paths are dot-separated literal object member names made from letters, digits, underscores, and hyphens, with two to eight segments and at most 128 characters. No arrays, globs, or expressions. Allow paths under `parsed`, `source`, `attributes`, exactly `raw.content`, and `identity.dimensions.<dimension>.value` for a known, resolved Identity 1.0 dimension. No other identity paths or text fragments of identity evidence are read.
- All `source` and `identity` paths are context-only. A parsed path is context-only if its first member under `parsed`, interpreted case-insensitively with hyphens equivalent to underscores, is `level`, `severity`, `logger`, `host`, `hostname`, `application`, `app`, `service`, `component`, `environment`, `env`, `instance`, `process`, `thread`, `pod`, `container`, or `namespace`, optionally suffixed with `_name`, `_id`, `_text`, or `_number`. On other allowed paths, evidence counts toward a rule only if it actually matches. Reject meaning-bearing string criteria whose entire trimmed literal is `TRACE`, `DEBUG`, `INFO`, `WARN`, `WARNING`, `ERROR`, `FATAL`, or `CRITICAL` (case-insensitive). A rule with only context conditions is invalid; an `any` group cannot pass solely because a context condition matched. Operators remain responsible for choosing patterns that represent the event type rather than incidental words.
- Regular expressions and arbitrary evaluator code are not supported. See the [data model](../data-model.md) for status, tie, and deterministic evidence ordering rules.

## Extracting attributes

Each named extractor supplies `path`, `type`, and an optional `between` map with nonempty, distinct literal `prefix` and `suffix`. With no `between`, use the whole field value. With delimiters, require a unique prefix and take the nonempty content up to the first following suffix. Missing delimiters are `missing`; repeated prefixes, empty captures, unsupported values, or ambiguous captures are `invalid`. Delimiters compare literally and case-sensitively; nesting or escaping delimiters is not supported.

- `operation`, `dependency`, `resource_type`, and `error_code` are nonblank `text`, trimmed for output, with at most 256 characters. Extension attribute names are lowercase snake case, up to 64 characters; they accept `text`, `integer` (signed 64-bit), or `boolean`. Integer direct fields must be integer values (not booleans); delimited integers use plain ASCII decimal digits with optional leading minus. Boolean direct fields must be native booleans; delimited booleans use `true` or `false`.
- `duration_ms` requires `type: duration` and an explicit `unit` of `ms` or `s`. For a direct numeric field, the configured unit declares the upstream field's unit. For a delimiter capture, the suffix begins, after optional spaces, with that unit as a literal token; reject a match when the token is followed in the original text by a letter, digit, or underscore. Accept nonnegative base-10 values with at most 12 integer digits and 6 fractional digits, as direct numeric values or captured plain ASCII decimal text (no exponent in text). Convert to milliseconds exactly without rounding; the output may be fractional. Omitting a unit, an incompatible configuration, or an unsupported type is a configuration error; individual record values outside the declared type or range are extraction issues.

## Validation and work limits

- Read at most 256 KiB for each config or pack document and one YAML document per file. Use safe loading, reject aliases and anchors, duplicate mapping keys, unsupported tags, unknown settings, invalid types, and explicit nulls. Quote values meant to be text. Reject unknown versions, rule packs, duplicate IDs, invalid tokens, unsupported operators, and invalid paths or extractor definitions before consumption.
- Admit at most 16 declared external packs and 256 total rules, including local rules and bundled/declared packs; at most 16 conditions and 16 extractors per rule. String literals and delimiters have a 256-code-point limit. Use a maximum of 65,536 code points per examined field and a budget of 1,048,576 inspected code points per event **for each** of classification and extraction. Charge the examined text once per operation, using the larger of original and case-folded lengths where applicable. Do not truncate before matching; an over-budget classification returns `unknown` with `classification_limit`. Over-budget extraction omits the affected value and records `limit`, keeping classification. These limits do not truncate the preserved raw event.
