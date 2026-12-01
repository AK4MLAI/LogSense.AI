# Feature Specification: Transaction and Request Correlation

**Feature Branch**: `main` (current branch; no feature branch created)

**Created**: 2026-11-30

**Status**: Draft

**Input**: Epic 6: Help operators follow a request, transaction, or workflow across services by linking enriched log events using explicit evidence and showing where that evidence falls short.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Follow an operation across services (Priority: P1)

As an on-call operator, I want to recognize which events came from the same operation so I can follow its path without piecing together unrelated log entries.

**Why this priority**: A reliable, explainable cross-service link is the core value of this epic.

**Independent Test**: Process synthetic events with matching configured request identifiers from two services. Repeat with different scope values, unconfigured fields, a rule requiring two identifiers, and explicit span relationships.

**Acceptance Scenarios**:

1. **Given** a rule that trims request identifiers and admits both services to the same scope, **When** the first event has ` R-12 ` and the second has `R-12`, **Then** the first opens a group awaiting another event and the second confirms a link to the same group. The result names the rule, identifier source, and normalization.
2. **Given** the same request identifier appears in a different configured scope, **When** that event arrives, **Then** it cannot join the original group. An unconfigured `id` field or a value that becomes empty after normalization cannot establish a group.
3. **Given** a rule requires both a workflow and a transaction identifier to match, **When** one event matches only the workflow and a later event matches both, **Then** the first does not link to the group through that rule and the later event does.
4. **Given** a known parent span in a configured trace scope, **When** a child names that parent in the same trace, **Then** the result records the supported parent-child relationship. The same parent-span value in another trace, or an unresolved parent, cannot confirm that relationship.

---

### User Story 2 - Distinguish a match from missing or conflicting evidence (Priority: P1)

As an incident investigator, I want each result to say how certain the association is and why, so I don't mistake a plausible link for a confirmed one or for a cause.

**Why this priority**: An incorrect link can send an investigation toward the wrong service or operation.

**Independent Test**: Establish two groups, then feed events with conflicting identifiers, missing evidence, and nearby timestamps. Repeat with an approved conflict policy and an opt-in bounded rule.

**Acceptance Scenarios**:

1. **Given** two configured identifiers on one event point to different active groups, **When** no explicit conflict policy resolves them, **Then** the result is ambiguous, cites both candidates and the conflict, and joins neither group. If an explicit policy selects one eligible group, the result records the policy and rejected evidence without merging the groups.
2. **Given** a rule allows a qualified link to a transaction group with the same workflow identifier within five minutes, and that workflow identifier cannot confirm a transaction by itself, **When** an event matches exactly one candidate at 4 minutes 59 seconds from its last observed event, **Then** the result is probable, not confirmed. Exactly five minutes is outside the window. An event with proximity alone cannot meet the rule, and multiple qualifying candidates remain ambiguous unless an explicit conflict policy leaves exactly one eligible choice.
3. **Given** one valid event has no usable configured identifiers and another names a parent that has not been seen, **When** they are processed, **Then** the first is uncorrelated with a reason and the second is incomplete with an unresolved-parent reason if no other rule resolves it. Both are forwarded. The later arrival of the parent does not rewrite either published event.

---

### User Story 3 - Preserve the event stream and recover from failures (Priority: P2)

As a pipeline operator, I want correlation to preserve inputs, respect state limits, and report failures, so downstream consumers can keep using the event stream and understand gaps in its correlation history.

**Why this priority**: Correlation is useful only if it preserves the evidence and makes processing limits visible.

**Independent Test**: Use synthetic events and small state limits to exercise expiration, late input, capacity, restart, and recovery. Replay the same ordered fixture with unchanged settings and initial state, and verify live delivery separately.

**Acceptance Scenarios**:

1. **Given** a supported event containing raw content, prior enrichments, and an extension the stage does not recognize, **When** it is published, **Then** all existing values and the original event ID are unchanged and exactly one versioned correlation result is added. An unchanged original delivery key is used when present. A valid event is forwarded even if correlation is disabled or evidence is insufficient.
2. **Given** a group last observed at 10:00 with a five-minute retention limit, **When** eligible observations in its scope reach 10:05, **Then** the group expires and no subsequent event joins that expired group. An older input outside the allowed lateness is forwarded without changing correlation membership or reviving the group. A restart begins with empty observed state.
3. **Given** the active-group limit is two and neither group has expired, **When** an eligible third group opens, **Then** the least recently observed group is evicted using the documented tie-breaker, the third opens, and both the output and diagnostics indicate the capacity action. Hitting a per-group reference limit does not silently erase the settled membership of already published events.
4. **Given** a malformed envelope, unsupported extraction method, or failed rule evaluation, **When** the problem is encountered, **Then** the envelope follows the configured invalid-input policy, the unsupported setting stops startup, or the affected valid event records that evaluation could not complete without leaving a partial association. Diagnostics explain the outcome without echoing private values.
5. **Given** publication cannot be confirmed after bounded retries, **When** the stage stops, **Then** saved progress does not pass the unresolved event. A retry in one attempt reuses the result and does not apply the observation again. After recovery, the input can be replayed with its original event identifier and key.

### Edge Cases

- The same literal value in different identifier types or scopes is not a match unless a declared rule explicitly relates the types within an eligible scope. Do not equate distinct values through unspecified case or prefix changes, or fill a missing scope with invented identity.
- A span identifier alone does not group a trace. If identifiers provide incompatible trace or scope evidence, precedence, proximity, or a conflict policy cannot override that incompatibility.
- An opted-in time rule requires usable timestamps on both sides. A timestamp outside the allowed clock skew is not usable event time; use ingestion time only if enabled and valid. Report the basis or the missing time. Failure to meet an optional time rule must not block an independent exact match when the observation is otherwise eligible.
- An event exactly at a group's expiration boundary cannot match that group. An event exactly at the allowed lateness boundary is still eligible. An eligible out-of-order event can move a group's first observed time earlier but cannot move its last observed time backwards.
- Expired or evicted state is not evidence that an operation never existed. An eligible event can open a new group when an opening rule allows it, but cannot claim continuity with a lost group.
- An existing correlation result on input is invalid rather than overwritten. A null delivery key is absent; a present key of zero length is preserved.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The stage MUST consume the shared enriched event from a configurable input stream (default `logs-pattern-analyzed`) and publish to a distinct configurable output stream (default `logs-correlated`). It MUST preserve the event ID, original message and raw content, decoded values, unknown extensions, and all prior enrichments, adding only one separately versioned correlation result. Preserve the original delivery key if present; otherwise use the original event ID.
- **FR-002**: The stage MUST validate the shared base envelope. For supported inputs, retain optional upstream enrichments as received, including absent, incomplete, null, and unrecognized-version enrichments, and use only supported evidence. Missing or invalid correlation attributes alone MUST NOT make a valid envelope invalid. An invalid or unsupported envelope or a preexisting correlation block MUST use the configured invalid-input disposition.
- **FR-003**: Operators MUST be able to map one or more identifiers per event: request, correlation, transaction, trace, span, parent-span, and workflow or business-process identifiers. Each mapping MUST name its identifier type, approved source field or extraction mechanism, and normalization policy. Support explicit mappings from structured, parsed, and source-metadata fields. Reject unsupported mechanisms. Ignore unconfigured fields and do not guess identifiers from free text. Record the source and normalization used for each usable identifier and why required evidence was unusable.
- **FR-004**: Normalization MUST use only explicitly configured, validated transformations: no change, trim, allowed case policy, configured prefix or wrapper removal, and optional format validation. Reject empty, invalid, or nonconforming values as keys. Document transformations that can make distinct source values equivalent. Operators MUST be able to configure type, scope, grouping dimensions, and precedence; the same scoped, normalized identity under the same rules MUST produce the same key. Missing required scope MUST NOT join unrelated events. Rules MAY explicitly define a scope shared by multiple services.
- **FR-005**: The stage MUST support exact identifier matches, scoped parent-child span links with compatible trace identifiers, and matches requiring every configured component of a combined identifier. Only a configured opening rule with usable explicit evidence MAY create a group with an initial event. Adding members or identifiers to an existing group MUST require confirmed evidence under the configured rules. Do not merge groups in this release.
- **FR-006**: Operators MUST be able to opt in to bounded candidate association using non-time evidence and a configured maximum time difference. Compare usable observation time to the candidate group's last observed time before this event; the absolute difference MUST be less than the configured maximum. Proximity alone MUST NOT create a group, establish membership, resolve an identifier conflict, or imply cause. A qualified rule requires a unique eligible candidate and yields at most a probable reference. Probable references MUST NOT establish confirmed membership or refresh the referenced group's retention.
- **FR-007**: Operators MUST be able to configure allowed lateness, future clock skew, and whether ingestion time substitutes for unavailable event time. Prefer valid event time within the allowed future skew relative to ingestion time. Advance observation progress monotonically within each configured scope using eligible timestamps, including events with no usable identifier in an established scope. Input older than scope progress minus allowed lateness MUST be forwarded with a late reason, without changing group membership or opening a group. If no permitted timestamp is usable, forward the event with an incomplete result and no membership change. Record the time basis when it affects a decision.
- **FR-008**: The stage MUST expose conflicts between usable identifiers and competing groups even when precedence ranks one first. By default, conflicting identifiers or multiple unresolved candidates MUST yield an ambiguous result with no assigned membership. An explicitly configured policy MAY select one eligible candidate; the result MUST retain the conflict and selection evidence, respect scope and trace requirements, and not confer confirmation without sufficient evidence from a confirmed-match rule. No ambiguous result changes group membership.
- **FR-009**: Each supported event MUST receive a decision independent of severity: **confirmed** for a supported link to an existing group; **probable** for a unique qualified link; **ambiguous** for unresolved conflict or competing candidates; **incomplete** for a started evaluation with an unmet prerequisite, such as a missing parent, unusable or late time, or a peer for a newly opened group, or when state capacity prevents a decision; **uncorrelated** when no applicable evidence is found; and **not analyzed** when disabled or an operational failure prevents a decision. Show the applicable reason and distinguish candidate references, a group awaiting peers, and confirmed membership. If later observations resolve a gap, their outputs may reflect the new evidence; do not revise prior outputs or publish a separate update.
- **FR-010**: Correlation evidence MUST name the rule and version, the scoped identifier type and source, applied normalization, relevant member or candidate references, and any span relationship, time condition, or conflict that affected the decision. Include values only when the data policy permits; use safe references or redacted values otherwise. Output MUST not claim that membership establishes causality, root cause, or recoverability.
- **FR-011**: Operators MUST be able to configure finite bounds on tracked scopes, active groups, retained member references and identifiers per group, and evidence per result, plus group retention. Groups MUST have a stable reference for their active lifetime, first and last observed times, an expiration boundary, a member count, and a bounded summary of participating services or components where known. Bound candidate lookup to relevant retained state rather than reviewing every retained event per input. If limits prevent a reliable decision, report the limitation; never present a partial candidate search as a unique match. Additional detail may be omitted with an explicit indication, but every confirmed, probable, or ambiguous result MUST retain enough evidence to explain its outcome. Omitted detail MUST NOT silently alter previously reported membership.
- **FR-012**: The stage MUST expire groups when scope progress reaches their last observed time plus retention; expired groups are ineligible for matching. Under group capacity pressure, expire eligible groups first, then evict the group with the oldest last observed time, breaking ties by stable group reference. Report expiry and eviction, and do not reuse a lost group's reference for a new lifetime in the same run. Retain scope progress for the run; if its limit prevents tracking a new scope, forward the event with an explicit capacity reason and do not use another scope's context. Observed state is local to the running stage and starts empty after restart.
- **FR-013**: Operators MUST be able to disable correlation and still forward supported inputs with a disabled result and no correlation state changes. Before normal processing, reject unsupported settings, identifier types, extraction or normalization policies, invalid precedence or conflict policies, invalid time or state limits, and overlapping delivery destinations. Report actionable, sanitized errors. Apply settings at startup; changing them requires a restart.
- **FR-014**: The stage MUST follow established invalid-input skip or restricted quarantine and bounded, at-least-once delivery conventions. Preserve replay eligibility until publication is confirmed or the configured invalid-input disposition completes. Retry the same result and key for one attempt without reapplying membership. A state or rule failure MUST NOT leave partial group changes; if a safe result can be produced, forward the valid event with an explicit failure reason, otherwise leave it replayable and report the failure. A controlled stop MUST give pending work a bounded chance to complete and report unresolved work.
- **FR-015**: Diagnostics MUST distinguish received and confirmed outputs, each correlation status, conflicts, current group and retained-state counts, expiration, eviction and other limit hits, invalid inputs, evaluation failures and final publication failures. Report the safe rule or operation and failure category without including raw messages, private identifier values, key bytes or credentials.
- **FR-016**: Supply operating instructions for mapping, scope and precedence, status and evidence interpretation, state limits, expiry, restart, late observations, and delivery recovery. Correlation MUST use the shared event model rather than assumptions about an application's language or log wording. Identical ordered inputs, settings, and initial state MUST produce identical decisions, group references, and evidence. Automated tests delivered with the feature MUST cover independent rule and lifecycle cases using synthetic events, plus live delivery, forwarding, configuration validation, and recovery; tests MUST NOT depend on production logs or an external inference service.

### Key Entities

- **Enriched Event**: The unchanged upstream record with its event identity, timestamps, optional correlation attributes, and prior analysis.
- **Correlation Identifier and Scope**: The type, source, normalization, and eligible operation context for an observed value, distinct from a generated group reference.
- **Correlation Rule**: The required evidence, precedence, and scope for a decision, with optional timing and explicit conflict policy.
- **Correlation Group**: A bounded, time-limited set of associated event references and summary information, including its participating services and observed time range.
- **Correlation Result and Evidence**: The versioned status, reason, optional group or candidate references, and facts that explain what was decided about this event.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In a healthy acceptance run of at least 1,000 valid synthetic events, 100% reach the destination with original values intact and exactly one added result, including events with no evidence, conflicts, late arrival, or disabled evaluation.
- **SC-002**: In a labeled fixture, all eligible exact, combined-identifier, and same-trace parent-child links select the expected group. Zero scope-incompatible, trace-incompatible, time-only, or unresolved-conflict cases are confirmed. Every confirmed, probable, or ambiguous result identifies the decision evidence.
- **SC-003**: Across three runs with identical order, settings, and starting state, all statuses, group references, evidence, and eviction decisions agree. The fixture checks the time-window rule at 4 minutes 59 seconds and at five minutes, matches before expiry but not at expiry, tests both sides of the lateness boundary, and never exceeds the configured state limits.
- **SC-004**: In a delivery recovery exercise, every unconfirmed valid input remains eligible to replay and reaches the destination after recovery with the original identity and key. Each invalid-input disposition permits the following valid event to advance after the disposition completes. Diagnostics contain none of the synthetic private payload, identifier, key, or credential markers.
- **SC-005**: With the operating instructions and prepared output examples, two first-time operators can each identify the supporting evidence for one confirmed cross-service link, explain why one ambiguous example was not confirmed, and distinguish one incomplete example from an uncorrelated one within 15 minutes without assistance.

## Assumptions

- Epics 1-5 supply the [shared event envelope](../001-agent-log-ingestion/contracts/event-envelope.md), identity, semantics, noise and repetition information, and [pattern analysis](../005-pattern-anomaly-novelty/contracts/pattern-event.md). The existing delivery uses Kafka and follows the [shared retry and recovery conventions](../005-pattern-anomaly-novelty/contracts/cli-delivery.md). Earlier epics do not need to change, and Epics 7 and 8 may consume correlation results without being dependencies.
- There is no universal precedence or capacity suitable for all sources. When correlation is enabled, operators declare an applicable scope, at least one rule, its precedence when rules compete, and finite retention and capacity values. Structured fields and explicit mappings are sufficient for the first release; no general-purpose message parsing is required. Time-bounded and probable rules are off unless explicitly configured.
- Observed state is run-local. Cross-service links are available only for events observed within the same active correlation context; deployments that need those links are responsible for keeping the relevant event scopes together. Observation progress comes from input, not idle wall-clock time. Restarts and settings changes clear observed context. The stage does not promise global ordering, cross-instance history, exactly-once counts, or recovery of evicted context. A replay processed as a new attempt can be a new observation.
- Out of scope: causal or root-cause analysis, recovery or remediation recommendations, full trace reconstruction from missing instrumentation, inventing source identifiers, repeating earlier semantic or anomaly analyses, dashboards, alert delivery, persistent or distributed correlation state, unbounded history, and ML/DL, LLMs, or RAG.
