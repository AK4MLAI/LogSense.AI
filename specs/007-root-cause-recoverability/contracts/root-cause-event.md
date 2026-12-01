# Root-Cause-Analyzed Event Contract: 1.0

## Input and compatibility

Accept one valid [Log Event 1.0](../../001-agent-log-ingestion/contracts/event-envelope.md) JSON object. Preserve optional enrichments and unknown fields as received, even if an optional enrichment is absent, null, incomplete, unrecognized, or not an object. Ignore unusable enrichment evidence rather than invalidating a supported base event. Reject invalid encoding, duplicate JSON members, invalid or unsupported base envelopes, and a preexisting `root_cause_analysis` member.

Publish exactly the original event plus the [versioned `root_cause_analysis` block](./root-cause-analysis.v1.schema.json). Preserve precise decoded values and raw text; JSON whitespace, member order, and escaping may differ. Preserve a non-null input key, including empty bytes, or use the original event ID in UTF-8. Do not copy Kafka headers or timestamps.

Only a structurally usable `opening_member` or confirmed `member` under [Correlation 1.0](../../006-transaction-request-correlation/contracts/correlation-event.md) can supply evidence. The reported assignment must have corresponding opening or confirmed-match evidence for the same group; an unsupported assignment is forwarded without group membership. The snapshot can expose that assignment's opaque `group_ref`, `membership`, `membership_conflict`, and, when there is a usable operation, `operation_basis` (`group` or `mapped`). Do not emit operation values or borrow another group's result. Absence of group scope does not prevent forwarding.

## Result fields

`root_cause_analysis_version` is `1.0`. A snapshot always contains `status`, `reason`, `findings`, `recovery`, `limitations`, `history_partial`, `lifecycle`, and `omitted_findings`. `scope` is present when there is a usable upstream assignment. `lifecycle` gives the counts of windows expired and evicted on this observation, not cumulative counts. `history_partial` reports known gaps in the current group view, not whether the operation is still active.

| Analysis status | Reasons | Finding behavior |
|---|---|---|
| `analyzed` | `matched` | One or more supported findings; limitations remain visible. |
| `no_findings` | `no_rule_match` | No findings after a complete applicable cause evaluation. Recovery can still reach a decision. |
| `insufficient_evidence` | `missing_scope`, `missing_evidence`, `late`, `history_gap`, `evidence_limit`, `work_limit` | No finding to report; recovery can still reach an independent decision if the required evidence is available. |
| `not_analyzed` | `disabled`, `rule_failure`, `state_failure` | No findings and no state change. |

Use fixed limitation codes (see schema), deduplicated and sorted lexically, for relevant unavailable prerequisites, gaps, conflict qualifications, and limit hits. If multiple nonfatal limitations prevent every cause finding, choose the primary reason in this order: `missing_scope`, `late`, `work_limit`, `evidence_limit`, `history_gap`, `missing_evidence`. Recovery-only limitations do not change a completed cause decision. A complete run with no applicable finding rules for a known scope has `no_findings/no_rule_match`.

### Findings and evidence

Each finding has `type` (`candidate_cause`, `contributing_condition`, or `symptom`), `scope` (`group` or the carrier's `operation`), `subject_event_id` (a canonical support witness, not a private subject value), `rule_id`, `rule_version`, `supporting_evidence`, `contradicting_evidence`, and `qualified`. Each hypothesis also carries `strength` with a `level` and the stable clause IDs that explain it. A symptom does not carry strength. Do not emit a confirmed-root-cause flag, numerical probability, or diagnosis inferred from time alone.

Evidence uses `event_id`, `source`, `reference`, `condition_id`, `rule_id`, `rule_version`, `role`, and `membership_conflict`. `reference` is a validated field alias, relationship label, or relevant upstream finding ID; cite the member that actually carries the evidence, not an assumed member of a pattern window. `source` differentiates observation and provenance (`event`, `identity`, `semantic`, `pattern_analysis`, `correlation`, or `configuration`). For a declared relationship use `configuration`, name its condition, and cite both observed members in the evidence list. Configured metadata is not an observed fact. Do not include raw text, matched values, identifier values, comparison literals or regexes. See the [config contract](./analysis-config.md) for rule and condition identifiers.

Sort findings by configured rule order, then by canonical subject witness event ID. Deduplicate references and order evidence deterministically by condition order, role, source, event ID and reference. Reserve enough evidence for the recovery decision and then whole findings, rather than truncating those proofs. Count omitted findings separately and report `evidence_limit` (or `work_limit` for searches not completed; do not make up a finding count for matches that were never evaluated). Report output as `insufficient_evidence` when a limit prevents all otherwise supportable findings.

### Recovery assessment

`recovery` contains `status`, fixed `reason`, and `evidence`. It describes the carrier's operation, independently of cause findings. Use roles `success`, `failure`, `superseded`, or `active` for the relevant indicators.

| Status | Reason | Evidence |
|---|---|---|
| `recovered` | `success_indicator` or `superseding_success` | Qualifying success; for supersession cite success and the earlier failure(s) it supersedes. |
| `failed` | `terminal_failure` | Qualifying terminal failure with no unresolved competing success. |
| `ongoing` | `active_indicator` | Positive active indicator and no terminal decision. |
| `unknown` | `terminal_conflict`, `no_indicator`, `missing_scope`, `missing_operation`, `missing_evidence`, `late`, `history_gap`, `evidence_limit`, `work_limit`, or `analysis_failure` | Cite both remaining sides for `terminal_conflict`. For other reasons, include usable indicator evidence if it helps explain the limitation without implying a terminal conclusion. |
| `not_assessed` | `disabled` or `not_applicable` | No evidence is required; this is not a synonym for missing telemetry. |

If a disabled stage or disabled recovery precludes assessment, use `not_assessed/disabled`. If enabled recovery cannot complete due to an analysis error, use `unknown/analysis_failure`. Otherwise, a definite inapplicable selector yields `not_assessed/not_applicable`, not a guessed operation. Return `unknown` when mandatory scope, operation or evidence is missing, or when work, history or evidence limits prevent an explanation. When an identified conflict cannot be shown with sufficient evidence, report the limit as unknown rather than asserting a terminal result. Expiry, silence and an unrelated success never resolve recovery.

## Invalid input

Reuse the [restricted quarantine record](../../002-identity-sensing/contracts/identified-event.md#quarantine-output) when enabled, with `root_cause_analysis_collision` for a preexisting addition. Preserve the original value bytes and nullable key. Otherwise use reported skip. Valid events with unusable correlation, insufficient evidence, a recoverable evaluation error, or a lifecycle limit always get a normal snapshot.
