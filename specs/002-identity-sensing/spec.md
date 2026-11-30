# Feature Specification: LogSense Agent Identity Sensing

**Feature Branch**: `main` (current branch; no feature branch created)

**Created**: 2026-11-30

**Status**: Draft

**Input**: Epic 2: Add explainable, language-agnostic identity to the events produced by Epic 1, without modifying original log data or guessing when evidence is insufficient.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Attribute logs without losing original data (Priority: P1)

As a downstream consumer, I want to know which application, service, component, host, execution instance, and environment a log belongs to, while retaining the original event for further analysis.

**Why this priority**: Attribution provides the foundation for later analysis. Missing identity must not block delivery of otherwise valid evidence.

**Independent Test**: Process an Epic 1 event with explicit identity fields, an event with just a logger, and an event with no usable evidence. Repeat with equivalent events from Java and non-Java sources. Compare the enriched outputs against the original events and the expected decisions.

**Acceptance Scenarios**:

1. **Given** a supported event with usable explicit evidence for all six dimensions, **When** it is processed, **Then** the configured output receives the original event plus a `resolved` result identifying the evidence and rule for each value.
2. **Given** a valid event with only a usable logger, **When** it is processed, **Then** the component resolves, each unsupported dimension is `unknown`, and the overall result is `partial`; the logger does not imply a service or execution instance.
3. **Given** an event with no usable identity evidence, **When** it is processed, **Then** its overall status and all six dimensions are `unknown`, and it is still published.
4. **Given** two valid events from different application languages with equivalent identity evidence, **When** the same rules are applied, **Then** their identity decisions and supporting evidence are equivalent, with no dependency on the source language or an external inference service.
5. **Given** a supported event with additional fields, source metadata, a message key, and raw content containing whitespace or multiple lines, **When** enrichment succeeds, **Then** every original event field and value remains unchanged, only the identity result is added, and the incoming key is retained when present.

---

### User Story 2 - Configure and explain identity rules (Priority: P1)

As a LogSense operator, I want to configure field mappings, source profiles, aliases, and precedence so identity matches the names used in my environment and disagreements are visible.

**Why this priority**: Naming conventions vary by source; explainable, configurable rules let operators resolve known variation without modifying their applications.

**Independent Test**: Evaluate a fixture with a configured alternate field path, a matching source profile, two aliases for the same name, and a pair of competing candidates. Compare the results before and after a precedence change, then attempt startup with invalid configuration.

**Acceptance Scenarios**:

1. **Given** a source profile with an explicit source identifier, location, or location prefix and a matching event, **When** it is processed, **Then** the configured identity values participate as evidence for their specified dimensions and reference the matched profile. An unmapped path alone supplies no identity.
2. **Given** two candidates that normalize to the same canonical value, **When** the resolver applies configured trimming, case handling, prefix or suffix removal, and aliases as applicable, **Then** they do not conflict and the original evidence and normalization are traceable.
3. **Given** incompatible candidates at different configured precedence ranks, **When** the resolver evaluates that dimension, **Then** it selects the higher-ranked value, records the winning rule, and makes rejected contradictory evidence visible.
4. **Given** incompatible candidates at the highest applicable rank, including overlapping profiles with differing values, **When** the resolver evaluates that dimension, **Then** it reports `conflict` with no selected value and cites the competing evidence regardless of candidate order; other dimensions retain their own outcomes.
5. **Given** a malformed field path, duplicate profile identifier, invalid precedence, or malformed or ambiguous alias settings, **When** the operator starts the stage, **Then** it exits unsuccessfully before consuming input and identifies the setting and problem without disclosing secrets.

---

### User Story 3 - Recover and replay without silently losing events (Priority: P2)

As a LogSense operator, I want predictable behavior when deliveries fail, processing restarts, or an input is malformed so that I can account for what was published and what must be replayed.

**Why this priority**: The output feeds later analysis. A failed delivery must not cause valid input to be silently skipped, and one bad input must not stall processing indefinitely.

**Independent Test**: Run with a custom input, output, and consumer group. Send valid and malformed inputs, interrupt publication, then restart and inspect both delivery results and the saved input position. Repeat with the error destination enabled.

**Acceptance Scenarios**:

1. **Given** a configured input topic, output topic, consumer group, and starting position policy, **When** the stage starts, **Then** it consumes from the group's saved position or uses the configured fallback if one is unavailable, and publishes only to the configured destination.
2. **Given** a valid input whose publication cannot be confirmed, **When** delivery is interrupted, **Then** the stage retries within its configured limit and does not advance the saved position past that input. If retry is exhausted, it reports failure and stops without discarding the input.
3. **Given** publication succeeds but processing restarts before progress is saved, **When** the event is replayed with the same rules and input, **Then** it can be published again with the same identifier, key, and identity decisions. The consumer can recognize the duplicate by identifier; the stage does not claim exactly-once delivery.
4. **Given** a malformed or unsupported message, **When** it is processed, **Then** the stage follows the configured disposition, reports it without placing the payload in operational logs, and advances only after the skip is reported or error-topic delivery is confirmed. With a healthy destination, subsequent valid input continues.
5. **Given** the operator requests a controlled stop with work in progress, **When** the stage shuts down, **Then** it stops fetching new work, reports unresolved work, and leaves inputs with no confirmed disposition eligible for replay.

---

### User Story 4 - Preview rules and monitor outcomes (Priority: P2)

As a LogSense operator, I want to preview rule changes without publishing events and review production outcomes without exposing sensitive log content.

**Why this priority**: An operator should be able to check decisions and diagnose delivery problems without experimenting on a live stream or copying raw logs into operational reporting.

**Independent Test**: Evaluate a sample set locally with no broker available. Run the same samples through the live stage and compare decisions; then inspect reporting for valid unknown and conflicting outcomes, invalid input, and a failed publication.

**Acceptance Scenarios**:

1. **Given** sample events and a valid rule configuration, **When** the operator runs local evaluation without a broker, **Then** the operator can inspect the same identity decisions and evidence as in live processing without publishing to any topic or changing saved positions.
2. **Given** a run with resolved, partial, unknown, conflicting, invalid, and failed deliveries, **When** an operator checks reporting, **Then** separate counts distinguish resolution outcomes, failures, and confirmed publications, and operational logs do not reveal raw payloads, sensitive evidence values, or credentials.
3. **Given** a first-time operator with the documented prerequisites available, **When** they follow the local guide, **Then** they can preview one event, confirm a published identity result, and explain an unknown or conflict using the displayed evidence.

### Edge Cases

- Missing, null, empty, whitespace-only, and non-text candidate values do not count as identity evidence. An absent, null, or incomplete parsed section is tolerated when the rest of the required envelope is valid; tolerated original values are preserved as supplied.
- Matching profiles can supply complementary dimensions. Different values for the same dimension at the same highest rank conflict unless they normalize to the same canonical value. Configuration order and arrival order do not break ties.
- A logger can establish a component, but not a service, host, or instance without a separate configured rule. A path, host-like string, or source identifier does not implicitly establish a different dimension.
- The raw input's `identity` name is reserved for enrichment. An input already containing it is handled by the invalid-input policy rather than overwriting existing data.
- An unknown result is valid and does not go to the error destination. A conflict is a valid result, even if all other dimensions are unknown. An unsupported envelope version is invalid input, not an unknown identity.
- If an error topic was selected and is unavailable, the input does not silently fall back to skip. If confirmed publication is followed by a failed progress save, replay may produce a duplicate.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The stage MUST consume supported Epic 1 events from a configurable input topic (default `logs-raw`) and publish enriched events to a distinct configurable output topic (default `logs-identified`), independently of Epic 1 collection.
- **FR-002**: The stage MUST validate the supported input envelope and distinguish malformed or unsupported input from a valid event with incomplete identity evidence. Missing, null, and incomplete parsed data MUST NOT by themselves make an otherwise valid event invalid.
- **FR-003**: The stage MUST add a separately versioned identity result without modifying or removing any input field or value, including the original event identifier, envelope version, raw text, source metadata, parsed fields, and extensions. An existing `identity` field MUST NOT be overwritten. Use the incoming message key when present and the event identifier otherwise.
- **FR-004**: The resolver MUST represent application, service, component, host, execution instance, and environment as separate dimensions. A dimension MUST be `resolved`, `unknown`, or `conflict`; only a resolved dimension has a selected value. Insufficient evidence MUST NOT create an identity or prevent publication.
- **FR-005**: The operator MUST be able to map dimensions to configurable event field paths, including nested fields, and associate explicit identity values with source profiles. The default mappings MUST recognize existing Epic 1 parsed identity fields such as service, component, host, and environment, with logger evidence eligible for component only. Profiles MUST support matching a source identifier, an exact source location, or a location prefix; all conditions within a profile must match. Path-derived values MUST come from explicit configuration.
- **FR-006**: The resolver MUST normalize candidates using configurable trimming, case handling, prefix or suffix removal, and canonical aliases. By default, trim surrounding whitespace but preserve case. Candidates that normalize to the same value MUST be treated as agreement, and normalization MUST NOT alter the input event.
- **FR-007**: The resolver MUST support configurable precedence by dimension. The default order is explicit source profiles, recognized parsed identity fields, configured source metadata evidence, then configured extraction from other parsed fields. Compare normalized candidates at the highest applicable rank: one distinct value resolves, multiple distinct values conflict, and no usable evidence yields unknown. Candidate order MUST NOT choose a winner.
- **FR-008**: Each resolved dimension MUST disclose the supporting evidence location or profile, the deciding rule identifier, and any applied normalization. Lower-ranked contradictions and same-rank conflicts MUST be traceable in the enriched result. Unknown dimensions MUST NOT receive an invented value, rule, or confidence. The initial result MUST communicate evidence strength through provenance rather than a numeric probability.
- **FR-009**: The overall status MUST be `conflict` if any dimension conflicts, otherwise `resolved` if all six are resolved, `partial` if some are resolved, and `unknown` if none are resolved. Output MUST carry an identity model version, a resolver version, and a processing timestamp. Reprocessing the same input with the same configuration and resolver version MUST produce the same decisions and evidence; the processing timestamp may change.
- **FR-010**: The stage MUST validate configuration before processing and report actionable errors for invalid field paths, duplicate profile IDs, unsupported settings, invalid precedence entries, malformed aliases, and input, output, or error destinations that are not distinct. Minimal configuration MUST work without profiles or custom mappings.
- **FR-011**: Operators MUST be able to configure a consumer group, choose beginning or end when no saved position is usable, and set bounded retry behavior. Progress MUST advance per input partition only through a contiguous sequence of confirmed output deliveries or completed invalid-input dispositions. A failed or unconfirmed valid delivery MUST remain eligible for replay; after the retry limit the stage MUST stop rather than skip it. The delivery policy is at least once, with duplicate publications possible after a failure or restart.
- **FR-012**: The invalid-input policy MUST support reporting and skipping by default, or quarantining the original message to an explicitly configured restricted error topic with a sanitized reason. Malformed or unsupported input MUST NOT be retried for resolution. Quarantine delivery is subject to bounded retries and requires confirmation before progress advances; if retries are exhausted, stop without saving past that input.
- **FR-013**: On a controlled stop the stage MUST stop fetching new work, give pending work a documented bounded opportunity to complete, report outstanding work, and preserve replay eligibility for any input without a confirmed disposition.
- **FR-014**: Operational reporting MUST separately count consumed events, each overall identity status, failures, and confirmed publications. It MUST distinguish resolution outcomes from invalid-input and infrastructure failures, and MUST NOT include full raw log contents, sensitive evidence values, or credentials.
- **FR-015**: Operators MUST be able to evaluate representative sample events locally with the same resolution rules, without requiring the broker, publishing messages, or changing consumer progress. The resolver MUST work without language-specific parsing or external inference services.
- **FR-016**: Deliver local operating instructions, configuration examples, a versioned identity contract, and verification of supported evidence, precedence, failure disposition, and replay limits. Automated unit tests MUST exercise nested field lookup, incomplete evidence, normalization and aliases, profile matching, precedence, conflicts, status and provenance, and input preservation without a broker. Automated integration tests MUST cover configured input and output, consumer groups and saved positions, malformed input, and failed publication using a local or containerized broker. Fixtures MUST include all overall statuses and non-Java input; no tests may require external inference.

### Key Entities

- **Original Log Event**: A versioned Epic 1 event containing its stable event identifier, original text, source provenance, and any interpreted or extension values.
- **Identity Profile and Rule**: Operator-provided criteria selecting evidence from a source or event and identifying the dimension, normalization, or priority to apply.
- **Identity Evidence**: The traceable field location or profile, rule, and relevant candidate information supporting or contradicting a decision.
- **Identity Result**: The aggregate status and independently evaluated dimensions, with decision evidence, model version, resolver version, and processing timestamp. It is an additive part of the enriched event.
- **Processing Disposition**: A confirmed publication, a configured invalid-input disposition, or a pending or failed attempt. It determines whether saved consumer progress can advance.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: All valid events in an acceptance fixture covering fully identified, source-only, logger-only, missing-parsed, conflicting, unknown, and non-Java cases are published in a healthy run. Comparing each output with its input shows no changes outside the added identity result.
- **SC-002**: Every expected dimension and aggregate status in the resolution fixture matches the expected decision, and all resolved and conflicting dimensions show supporting evidence. Repeating the fixture three times and reversing the order of tied candidates produces the same decisions and evidence, apart from processing timestamps.
- **SC-003**: In a simulated outage and restart, every valid input awaiting confirmation remains replayable and is eventually delivered after recovery; any duplicates retain their original event identifiers. Test both configured invalid-input policies and verify that the next valid input is processed after each successful disposition.
- **SC-004**: In one bounded stop exercise with publication unavailable, processing exits within the documented stop limit and all unresolved inputs remain eligible for replay. Operational reporting distinguishes unresolved deliveries from confirmed publications and contains none of the synthetic secret or raw payload markers.
- **SC-005**: With documented prerequisites available, at least two of two first-time operators can preview a sample, confirm a published result, and correctly explain one unknown or conflicting decision within 15 minutes each without assistance.

## Assumptions

- Epic 1 provides the [Log Event 1.0 envelope](../001-agent-log-ingestion/contracts/event-envelope.md). Existing field names and values are authoritative; illustrative input examples are not a replacement contract. The initial stage uses a reachable Kafka broker for live operation, with Windows as the first development environment. The default consumer group is `logsense-identity`, and a group with no usable saved position starts at the beginning unless configured otherwise.
- Rules are operator-maintained. The first release resolves from existing event fields and explicit configuration, including known source paths. It does not scan arbitrary raw log messages for identity or discover topology. Planning will finalize the result shape, field-path notation, setting names, supported matching details, and retry and shutdown intervals before implementation.
- Evidence in enriched events is available to authorized downstream consumers. Operational reporting uses identifiers, stages, categories, and counts rather than event text; quarantine is opt-in because it contains original input. The operator is responsible for controlling access to the error destination.
- Out of scope: request or transaction correlation, semantics or error classification, root-cause analysis, anomaly and noise detection, ML or other AI inference, dashboards, collection adapters, and changes to source applications or their log formats.
