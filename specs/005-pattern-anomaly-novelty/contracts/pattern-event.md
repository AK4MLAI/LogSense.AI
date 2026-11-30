# Pattern-Analyzed Event Contract: Pattern Analysis 1.0

## Input and output

Accept one valid [Log Event 1.0](../../001-agent-log-ingestion/contracts/event-envelope.md) object. Permit `parsed`, `identity`, `semantic` and `noise_analysis` to be absent, null, or incomplete objects; preserve unknown enrichment versions without interpreting them. Reject other types for an entire optional section, invalid encoding or structural input, unsupported base versions, and a preexisting `pattern_analysis` member.

Publish exactly the original event plus `pattern_analysis`, validated by the [Pattern Analysis 1.0 schema](./pattern-analysis.v1.schema.json). Preserve precise decoded values and raw text; whitespace, member order and escape representation may differ. Copy an input key when non-null, including empty bytes, or use the event ID in UTF-8. Do not copy Kafka headers or timestamps. All supported inputs remain eligible for normal publication, including noise-labeled, late, disabled, incomplete and no-finding events.

## Analysis and decision statuses

`pattern_analysis_version` independently versions the added block. `analyzer_version` identifies the software and `analyzed_at` is the UTC completion timestamp. Only completion time may change across evaluations with otherwise identical settings, order, version and initial state.

Always include the four entries in `detectors`. Per detector, provide `decision_count` (substantive rule decisions, matched or not), `evaluated_windows` (distinct windows with at least one such decision; zero for immediate novelty), and sorted distinct `reasons`. Include the carrier's `scope_id` and `group_id` when available. Put skipped empty-window count in `empty_windows_skipped` when `coverage_gap` is present.

| Status | Detector | Overall |
|---|---|---|
| `analyzed` | At least one decision and no incomplete condition on this input | All enabled detectors are `analyzed` |
| `partial` | A decision plus an incomplete condition on this input | At least one enabled detector reached a decision, but not all completed |
| `unknown` | No decision, with explicit reason | At least one detector enabled, but none reached a decision |
| `not_evaluated` | Disabled, no state changes | Stage or all detectors disabled |

Use the schema's fixed reasons. An observation accepted into an open window without a completed comparison gets `awaiting_window`. If one or more eligible windows close on the same input, do not add `awaiting_window` just because the carrier also opens its own window. Distinguish lack of coverage, late arrival, threshold not met (completed, no finding), baseline warm-up, zero denominator, and insufficient samples. Omitted findings do not erase the decisions that produced them; report the count separately as `omitted_findings`.

## Findings

Each finding has `finding_id`, `detector`, `finding_type`, `key_version`, `scope_id`, `scope` resolved entries, `group_id`, `rule_id`, `rule_version`, `window`, and detector-specific `detail`. A `group` of resolved entries is included for frequency, novelty and distribution; co-occurrence lists members in its detail instead. Omit `severity` when no assignment matches. A `fallback` entry states which replacement was configured, not an observed upstream identity.

Encode finding identity as compact UTF-8 JSON with literal Unicode. Hash `["1.0",detector,rule_id,rule_version,scope_id,group_id,window_start,window_end]` for completed-window findings, appending the episode's original `first_event_id` for novelty, and prefix the lowercase SHA-256 digest with `pf-`. Window boundaries use whole-second UTC text with a `Z` suffix. The carrier is not part of completed-window finding identity. A restart can lead to reissued findings; downstream consumers can reconcile duplicate IDs but no persistence guarantee is implied.

`window` gives inclusive start, exclusive end, and `basis` (`event`, `ingestion`, or `mixed` for contributing observations). For an empty window use the carrier time source and set `provenance: "carrier"`; otherwise use `provenance: "observations"`. An immediate novelty finding also gives `first_seen` and `first_event_id`. Close and emit only once per completed scope/window/rule/group unless state is lost as documented. A finding's scope and window describe the observations, not the carrier's event type, time, or role in the pattern.

Sort findings by novelty first, then window end, detector (`frequency`, `novelty`, `distribution`, `co_occurrence`), rule ID, scope ID, group ID, and finding ID. Keep the first `max_findings_per_event` and report how many were omitted, without backfilling another carrier. Use bounded top-N retention while still counting decisions and omitted findings. Scope values and measures are event data for authorized consumers; never copy raw logs into finding details or logs.

Example: a carrier for the invoice service closes a window containing only 20 matching observations for the [configured request rule](./analysis-config.md). The same window yields insufficient samples for distribution and no matching combination for co-occurrence. No details from the carrier are used as evidence for the frequency finding.

```json
{
  "pattern_analysis_version": "1.0",
  "analyzer_version": "0.1.0",
  "analyzed_at": "2026-11-30T16:05:31Z",
  "status": "partial",
  "detectors": {
    "frequency": {"status": "analyzed", "decision_count": 1, "evaluated_windows": 1, "reasons": [], "scope_id": "ps-466c424fc18832dbe98e27d9ca103c17f8123b592757ab395fe76cafc628f09e"},
    "novelty": {"status": "not_evaluated", "decision_count": 0, "evaluated_windows": 0, "reasons": ["disabled"]},
    "distribution": {"status": "unknown", "decision_count": 0, "evaluated_windows": 0, "reasons": ["insufficient_samples"], "scope_id": "ps-466c424fc18832dbe98e27d9ca103c17f8123b592757ab395fe76cafc628f09e"},
    "co_occurrence": {"status": "analyzed", "decision_count": 1, "evaluated_windows": 1, "reasons": [], "scope_id": "ps-466c424fc18832dbe98e27d9ca103c17f8123b592757ab395fe76cafc628f09e"}
  },
  "omitted_findings": 0,
  "findings": [
    {
      "finding_id": "pf-7c3c135ff3ed091ab2e73cdecb4b44877de1d2412539b430952ab4751f21ccff",
      "detector": "frequency",
      "finding_type": "frequency_increase",
      "key_version": "1.0",
      "scope_id": "ps-466c424fc18832dbe98e27d9ca103c17f8123b592757ab395fe76cafc628f09e",
      "scope": [["service", "value", "invoice"]],
      "group_id": "pg-a1c95e2c2d304529229d2d10db4c3e2b8614bfe178076c541f4092796edd9c7f",
      "group": [["semantic.event_type", "value", "request.failed"]],
      "rule_id": "request-burst",
      "rule_version": "1.0",
      "severity": "high",
      "window": {"start": "2026-11-30T16:00:00Z", "end": "2026-11-30T16:05:00Z", "basis": "event", "provenance": "observations"},
      "detail": {
        "measure": "count",
        "count": 20,
        "rate_per_second": 0.066666666667,
        "threshold": {"kind": "fixed", "value": 20, "min_observed_count": 0}
      }
    }
  ]
}
```

Frequency relative detail also includes `baseline: {status: available, kind, value}` with `samples` for a rolling baseline, `absolute_delta` (nonnegative), and `percent_change` (signed) or `ratio` (directional observed/baseline for increases and baseline/observed for decreases; omit the ratio when observed is zero and report `zero_observed: true`). A fixed rule has no baseline field. Distribution detail includes `field`, `value`, `count`, `sample_count`, `observed_share`, `baseline: {status: available, kind: configured, value}`, `change_points` (signed), `min_sample_count`, and `min_change_points`. Co-occurrence detail has `members` ordered by ID with each `id`, `count` and `min_count`. Novelty detail has `first_event_id`, `first_seen`, and `retention_seconds`. Non-decisions retain their fixed reasons without fabricated values.

## Quarantine

Use the existing [quarantine record](../../002-identity-sensing/contracts/identified-event.md#quarantine-output) when enabled, replacing the prior collision reason with `pattern_analysis_collision`. Preserve original bytes and nullable key. Recoverable detector limitations on valid input do not enter quarantine.
