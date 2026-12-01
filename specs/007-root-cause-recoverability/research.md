# Research: Root-Cause and Recoverability Analysis

## What identifies an analyzable incident?

**Decision**: Track only well-formed Epic 6 `opening_member` and `member` assignments. Treat the opaque group reference as a local lookup key, not a durable incident or transaction ID. Use a configured group-as-operation or a single explicit operation field for recovery. Retain the qualification on explicitly resolved membership conflicts.

**Rationale**: The [correlation contract](../006-transaction-request-correlation/contracts/correlation-event.md) distinguishes confirmed membership from a probable reference. The [correlation model](../006-transaction-request-correlation/data-model.md) counts accepted observations, including possible replays. A missing opener or missing positions in the upstream count can indicate a gap; counts do not identify missing events or prove an operation's history is complete. A replay can repeat a group reference. Requires coherent upstream routing and no mixing of independent correlation contexts.

**Alternatives considered**: Use identifiers or temporal proximity to reconstruct groups (duplicates upstream correlation and risks false links); treat every referenced group as membership (violates the upstream distinction); add a new upstream epoch and replay protocol (changes Epic 6 and is outside the feature).

## How is local history bounded?

**Decision**: Use the existing parsed UTC `ingested_at` for monotonic process progress. Compare lateness against previous progress, expire at the fixed per-window boundary, then evict the least recently accepted group with a deterministic tie-breaker. Prepare an observation's complete bounded state change before applying it. Retain event identities, approved derived facts, and provenance only, using distinct count positions as gap signals rather than as observations.

**Rationale**: The [envelope](../001-agent-log-ingestion/contracts/event-envelope.md) already distinguishes application time from validated ingestion time. A process-local, single-input update is straightforward, reproducible in preview, and cannot confuse expiry with evidence of a terminal operation. Boundary comparisons do not depend on host time or broker metadata.

**Alternatives considered**: Wall time and scheduled idle expiry (not deterministic on replay); borrowing application timestamps to expire windows (missing/skewed source clocks); a persistent or distributed store (unrequired, adds ownership and recovery semantics).

## What counts as evidence?

**Decision**: Map bounded typed facts explicitly. Use only supported upstream versions, language-independent structured values, and an opt-in bounded extraction from the parsed message using the existing RE2 dependency if needed. Cite source event IDs, upstream finding IDs, and safe configured aliases; do not copy source values or templates into the new extension. Treat cross-event pattern summaries as upstream context unless their documented provenance links the specific observation to retained members.

**Rationale**: [Semantic evidence](../003-semantic-understanding/contracts/semantic-event.md) distinguishes disputes and extraction errors, and [pattern findings](../005-pattern-anomaly-novelty/contracts/pattern-event.md) distinguish the carrier from observations. A finding attached to a member may describe a wider population. Counting it as a correlated event would manufacture a relationship.

**Alternatives considered**: Pattern carrier as witness (incorrect); general-purpose scripting or implicit message parsing (unbounded and unsafe to interpret); including raw values for convenience (unnecessary for provenance and inconsistent with prior-stage diagnostics).

## How do rules and recovery resolve competing evidence?

**Decision**: Use typed, named predicates and one anchor plus at most one related witness per clause. Require explicit non-time relations for multi-event cause/symptom support. Separate true, false, and undetermined evaluations. Group findings by rule, type, and subject and apply named strength criteria; an explicit contradiction can qualify, lower, or withhold the finding. Assess recovery separately using single-observation indicators and explicit successful supersession of selected prior terminal indicators. Do not rank away unresolved terminal conflict.

**Rationale**: Operators can audit every decision and distinguish a missing witness from a non-matching rule. Strict application timestamp order is useful only when valid on both sides. A later success at the same time or with no qualifying operation evidence cannot overrule a terminal failure. A group can validly have findings and an unknown recovery result.

**Alternatives considered**: Last event wins, rank conflicting indicators, or infer success from silence (unsupported conclusions); numeric confidence or learned models (not required and not supported by this evidence).

## How should the feature integrate and be accepted?

**Decision**: Add `logsense-root-cause` to the existing Python 3.13+ package. Reuse shared YAML/config validation, precise JSON codec, Kafka transport, ordered preview, and one-record confirmation/checkpoint workflow. Add an opt-in base-envelope-only decode for Epic 7 so optional malformed enrichments are preserved but ignored; older callers retain their validation policy. Version the additive `root_cause_analysis` block and validate it with the existing JSON Schema test tooling.

**Rationale**: The [delivery contract](../002-identity-sensing/contracts/delivery.md) already handles ownership and acknowledgement, and the [Epic 6 delivery guide](../006-transaction-request-correlation/contracts/cli-delivery.md) establishes the preview/live split. Reuse avoids divergent retry behavior and keeps invalid envelopes distinct from valid-but-inconclusive events.

**Alternatives considered**: New worker or transport (duplicates checkpoint logic); separate results or rewriting prior outputs (violates snapshots); treating unusable enrichment as invalid (drops evidence that downstream consumers still need); adding libraries or an external inference service (no requirement).
