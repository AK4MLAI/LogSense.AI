# Feature Specification: LogSense Agent Semantic and Event Understanding

**Feature Branch**: `main` (current branch; no feature branch created)

**Created**: 2026-11-30

**Status**: Draft

**Input**: Epic 3: Describe what an individual log event communicates with versioned, explainable semantics while retaining the complete original event and identity context.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Understand an event without changing its evidence (Priority: P1)

As a downstream consumer, I want to distinguish what happened from who emitted the log so that I can use its meaning without losing the source evidence.

**Why this priority**: Per-event interpretation is the foundation for later analysis, and it must not block valid events whose meaning is unclear.

**Independent Test**: Process an application startup, a successful request, a dependency timeout, an outcome-only event, and an event with no usable evidence. Compare output labels and explanations with the fixture and verify that the input event is preserved.

**Acceptance Scenarios**:

1. **Given** a supported identified event with explicit dependency-timeout evidence, **When** a matching rule is applied, **Then** the output describes the category, action, and outcome separately, includes the rule and supporting evidence, and adds a separately versioned semantic result.
2. **Given** a valid event with incomplete parsed or identity data and usable configured evidence, **When** it is interpreted, **Then** unsupported fields do not prevent classification, and all supplied upstream data is unchanged.
3. **Given** an event containing only a log level, identity context, or unrelated text, **When** no usable semantic evidence exists, **Then** it is still published as `unknown`, with no invented outcome or attribute.
4. **Given** evidence for only some semantic dimensions, **When** the event is interpreted, **Then** it is published as `partial` with supported values and explicit unknowns for the rest.
5. **Given** equivalent evidence from different application languages and other events that appear related, **When** the input is evaluated alone and again in a reordered batch, **Then** the same event receives the same decisions and evidence, without sequence, transaction, or causal claims.

---

### User Story 2 - Configure rules and explain disagreements (Priority: P1)

As a LogSense operator, I want to extend the interpretation rules and see why a result was selected or left ambiguous so that I can adapt LogSense to new logging conventions without changing the source applications.

**Why this priority**: Configurable and explainable rules help operators distinguish a genuine match from a plausible but unsupported interpretation.

**Independent Test**: Use two rule packs and local rules to evaluate an event with a decisive priority, an agreeing tie, a conflicting tie, and valid and invalid attribute captures. Reverse the rule and pack order, then attempt startup with invalid rules.

**Acceptance Scenarios**:

1. **Given** a configured higher-priority rule and a contradictory lower-priority rule, **When** both match, **Then** the higher-priority claim is used and the lower-priority rule cannot fill gaps in that interpretation.
2. **Given** top-priority matching rules with compatible claims or distinct valid attributes, **When** they are evaluated, **Then** supported values and their evidence can be combined without an order-based preference. Disagreeing optional attribute values are omitted with an explanation.
3. **Given** equally ranked rules disagree on a category, action, outcome, or canonical event type, **When** no rule has decisive priority, **Then** the result is `ambiguous`, the disputed values are not asserted, and opposing rules and evidence are recorded.
4. **Given** a rule matches and its extraction finds a duration with an explicit unit and an error code but no dependency name, **When** the event is processed, **Then** supported attributes and their evidence are recorded, missing values are omitted, and the original classification survives a failed optional extraction.
5. **Given** a configured rule pack and a malformed path, invalid pattern, duplicate rule identifier, unsupported operator, or invalid result value, **When** the stage starts, **Then** it reports the configuration error before consuming input. With valid configuration, enabling and disabling a pack changes only the rules available for matching, not the underlying vocabulary semantics or upstream event.
6. **Given** an event that reaches the documented matching limit before its interpretation can be decided, **When** the stage reaches the limit, **Then** it publishes a safe `unknown` result with a limit reason and continues to the next event.

---

### User Story 3 - Deliver and replay without losing valid events (Priority: P2)

As a LogSense operator, I want valid unknown or ambiguous events delivered, malformed inputs accounted for, and unconfirmed deliveries replayable so that semantic enrichment does not silently lose evidence.

**Why this priority**: Later analysis depends on the complete event stream, including events that could not be interpreted.

**Independent Test**: Run with a custom input, output, and consumer group. Send valid unknown and ambiguous events and one malformed message. Interrupt publication, restart, and verify saved progress and replay behavior with both invalid-input policies.

**Acceptance Scenarios**:

1. **Given** distinct configured input and output topics and a consumer group, **When** the stage processes valid events, **Then** it publishes all statuses, including `unknown` and `ambiguous`, to the selected destination and uses the group's saved position or its configured fallback.
2. **Given** a valid event with unconfirmed output, **When** eligible bounded retries cannot confirm it, **Then** the stage reports the failure and stops without advancing saved progress past that input. After recovery the event remains eligible for replay with its original identifier and key.
3. **Given** malformed or unsupported input, **When** it is encountered, **Then** the configured policy reports and skips it or delivers it to the restricted error destination before progress advances. When the error destination fails, the stage does not silently skip the message.
4. **Given** an operator requests a controlled stop while work is pending, **When** the stage exits, **Then** it stops fetching new work, reports unresolved work, and leaves incomplete dispositions eligible for replay.

---

### User Story 4 - Preview meaning and measure outcomes (Priority: P2)

As a LogSense operator, I want to preview rules on sample events without connecting to the live stream, and see operational outcomes without exposing sensitive log content.

**Why this priority**: Operators need to validate rule changes safely and distinguish incomplete interpretation from infrastructure failure.

**Independent Test**: Evaluate a sample set locally without Kafka, then process the same set live. Compare decisions, check separate interpretation and publication counts, and inspect diagnostics for synthetic sensitive values.

**Acceptance Scenarios**:

1. **Given** a sample file and rule configuration, **When** the operator evaluates them locally, **Then** the local and live decisions agree apart from processing timestamps, and no publication or consumer progress is changed by local evaluation.
2. **Given** a run with all four semantic statuses, malformed input, and a publication failure, **When** an operator reviews reporting, **Then** each outcome is distinguishable from infrastructure failures and confirmed publishing, with no full payloads, sensitive evidence values, or credentials in operational diagnostics.
3. **Given** the documented prerequisites, **When** a first-time operator follows the local guide, **Then** they can preview an event and use its rule evidence to explain a classified outcome and an ambiguous outcome.

### Edge Cases

- Missing, null, blank, or incompatible evidence values do not match by accident. An optional parsed or identity section that is absent, null, or incomplete does not by itself invalidate an otherwise supported event.
- Severity and identity can narrow a rule's context, but neither alone nor together establishes event meaning or success or failure. A request received or retry scheduled does not establish a successful final outcome. A stack trace can indicate a reported exception but does not establish root cause.
- Attributes missing a required unit, containing an invalid value, or contradicted at the winning priority are omitted rather than replaced with a guess. A failed optional extraction does not make an otherwise classified event invalid.
- If an input hits a documented classification work limit before rule priority or conflict can be decided, publish it as `unknown` with a safe limit reason. If only optional extraction reaches a limit after classification, preserve the established decision and omit the affected attributes.
- An incoming top-level semantic result must not be overwritten. Treat the collision as invalid input, as with unsupported envelope versions or undecodable input.
- A confirmed publication followed by interrupted progress saving can be replayed and yield duplicate output. A non-null empty message key is a present key and must be retained.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The stage MUST consume supported events from a configurable input topic (default `logs-identified`) and publish to a distinct configurable output topic (default `logs-semantic`) without altering the operation of earlier stages.
- **FR-002**: The stage MUST validate the supported upstream envelope and preserve every supplied field and decoded value, including original event ID, raw text, source, parsed data, identity status and evidence, and extension fields. It MUST tolerate optional parsed and identity sections that are absent, null, or incomplete, and MUST never overwrite an existing semantic result. Retain the incoming message key when present and use the original event ID otherwise.
- **FR-003**: The resolver MUST evaluate configured parsed fields, explicitly selected raw text, and optional identity context. It MUST require evidence of the event's meaning independently of severity and identity, and MUST interpret each event without using neighboring events or producing causal or transaction claims.
- **FR-004**: Operators MUST be able to configure deterministic rules independently of the stage, including rule IDs, priority, field paths, match conditions, declared semantic claims, and optional extraction. The first release MUST support exact-match and literal substring conditions and grouping by all or any conditions. It MUST reject unsupported pattern types, bound configured pattern work, and report when a limit prevents reaching a decision.
- **FR-005**: The stage MUST support optional named rule packs that can be enabled or disabled and extended without changing the core interpretation behavior. Minimal configuration MUST work without custom rules. The default generic pack MUST support representative events across languages; convention-specific packs MUST be optional and independent of the core vocabulary.
- **FR-006**: The resolver MUST represent category, action, outcome, and optional canonical event type separately. Provide initial categories for lifecycle, request, dependency, operation, validation, exception, security, and audit; allow declared additions to categories and actions. Outcomes MUST be `success`, `failure`, `unknown`, or `not_applicable`, with success, failure, and not-applicable asserted only by a supported rule.
- **FR-007**: Higher numeric priority MUST win among applicable rules. Evaluate the top-priority group independently of rule or pack order. Compatible claims can fill distinct dimensions and contribute distinct attributes; unset or `unknown` claims do not contradict known values. If top-priority rules assert different known values for the same semantic dimension or event type, mark the result `ambiguous`, omit the disputed assertions, and record the conflicting rules and evidence. Lower-priority rules MUST NOT break ties or fill gaps.
- **FR-008**: The resolver MUST support extracting explicitly evidenced operation, dependency, resource type, error code, and duration, plus configured extension attributes. Validate extracted values, including the unit and nonnegative value of a duration. Omit unsupported, invalid, or conflicting attribute values and indicate the reason when an extraction was attempted. Optional extraction failure alone MUST NOT change an otherwise supported classification.
- **FR-009**: The semantic result MUST distinguish `ambiguous` when top-priority claims conflict, `classified` when category, action and outcome are all supported with no semantic conflict, `partial` when some semantic claims or attributes are supported without a semantic conflict, and `unknown` when none are supported. The stage MUST publish supported events regardless of semantic status.
- **FR-010**: The stage MUST record contributing rule identifiers, optional pack identifiers, and traceable evidence for asserted or conflicting claims and extracted attributes. Add a semantic model version, resolver version, and processing timestamp. Under unchanged input, configuration, and resolver version, decisions and evidence MUST be repeatable, apart from the processing timestamp.
- **FR-011**: The stage MUST validate and document versioned rule configuration before processing, rejecting duplicate identifiers, unknown packs or settings, invalid field paths or priorities, invalid pattern or extraction definitions, unsupported vocabulary values, and overlapping input and destination topics. Errors MUST identify the failed setting without exposing secrets or payloads.
- **FR-012**: Operators MUST be able to configure the consumer group, beginning or end fallback when no saved position is usable, and bounded delivery retries. The stage MUST save progress per input partition only through a contiguous sequence of confirmed output deliveries or completed invalid-input dispositions. Exhausted or unconfirmed valid deliveries MUST remain eligible for replay. Delivery is at least once; duplicate publications retain the original identifiers.
- **FR-013**: Invalid input MUST follow a configured policy: report and skip by default, or preserve the original message at an explicitly configured restricted error topic with a sanitized reason. Do not retry semantic evaluation of malformed messages. Error-topic delivery requires confirmation before saving progress; if it cannot be confirmed after bounded retries, stop rather than skip it.
- **FR-014**: On a controlled stop, the stage MUST stop fetching new work, give pending work a documented bounded opportunity to complete, report outstanding work, and preserve replay eligibility for unfinished inputs.
- **FR-015**: Operational reporting MUST separately account for received events, each semantic status, extraction problems, invalid input, infrastructure failures, and confirmed publications. It MUST NOT expose raw payloads, sensitive evidence values, or credentials in diagnostics.
- **FR-016**: Operators MUST be able to evaluate local samples with the same validator and resolver as the live stage, without reaching a broker or publishing or saving progress. The resolver MUST NOT depend on any application language, AI model, or external inference service.
- **FR-017**: Deliver local operating instructions, configuration and rule-pack examples, and a versioned semantic event contract. Automated broker-free tests MUST check field lookup, matching, priority, composition, conflicts, extraction, evidence, validation, determinism, and event preservation. Automated integration tests MUST cover configured topics, group progress, publication of unknown and ambiguous results, invalid input, publication failure and replay, using a local or containerized broker.

### Key Entities

- **Input Event**: The versioned upstream log and optional identity data with a stable event identifier. Its contents are the immutable input to per-event resolution.
- **Semantic Rule and Rule Pack**: An operator-defined rule ties match criteria to named claims and optional extraction. A named pack groups rules for a convention or source family.
- **Semantic Evidence**: The field or selected content, matching condition, rule and pack provenance, and extraction support used to explain a claim or conflict.
- **Semantic Result**: The additive, versioned category, action, outcome, event type, attributes, evidence, and overall status for one event.
- **Processing Disposition**: A confirmed publication, a reported skip or confirmed error publication, or an unfinished attempt. It governs whether consumer progress can advance.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: All 16 valid fixture cases are published in a healthy run, including startup; request receipt, completion and failure; dependency success and timeout; validation rejection; resource creation, update and deletion; retry; exception; unknown; ambiguous; non-Java; and partial. Every output retains all input fields and values outside the added semantic result.
- **SC-002**: Every expected category, action, outcome, status, and supported attribute in the rule fixture matches the expected decision. In three repeated evaluations and one with rule, pack, and event order reversed, decisions and evidence remain identical apart from processing timestamps. Severity-only and identity-only cases yield no unsupported outcomes.
- **SC-003**: In an outage and restart exercise, every unconfirmed valid input remains replayable and is eventually delivered with its original identifier after recovery. Under each invalid-input policy, the next valid event is delivered after the malformed input reaches its configured disposition.
- **SC-004**: In a controlled stop exercise with publication unavailable, the stage exits within its documented stop limit and all unresolved inputs remain eligible for replay. Operational reports distinguish each semantic status, failed delivery, and confirmed publication without containing any fixture payload or synthetic secret markers.
- **SC-005**: Given the documented prerequisites, two out of two first-time operators can run local evaluation and correctly explain one classified and one ambiguous result using the displayed evidence within 15 minutes each, without assistance.

## Assumptions

- Live operation uses Kafka and initially targets a Windows development environment. The [Epic 1 envelope](../001-agent-log-ingestion/contracts/event-envelope.md) and [Epic 2 identified event contract](../002-identity-sensing/contracts/identified-event.md) remain authoritative. Epic 3's tolerance for optional evidence does not require either producer to change. The default consumer group is `logsense-semantic`; a new group starts from the beginning unless configured otherwise.
- Rules are curated by operators. The initial vocabulary includes `started`, `received`, `called`, `completed`, `failed`, `retried`, `timed_out`, `rejected`, `created`, `updated`, and `deleted`, as well as `unknown` for unsupported category or action. Literal text matching and explicitly bounded extraction are in scope; arbitrary regular expressions are deferred. Exact representation, supported literal extraction notation, and runtime limits are planning decisions.
- Evidence is available to authorized downstream consumers; operational reports use safe identifiers, categories, and counts instead of sensitive values. Quarantine is opt-in because it contains original input; operators control access and retention for that destination.
- Out of scope: cross-event correlation, request or sequence reconstruction, causality and root-cause analysis, recovery recommendations, noise and duplicate suppression, pattern discovery and anomaly detection, AI interpretation or retrieval, dashboards, changes to earlier event models, and new ingestion adapters.
