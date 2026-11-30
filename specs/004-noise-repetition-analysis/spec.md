# Feature Specification: LogSense Agent Noise and Repetition Analysis

**Feature Branch**: `main` (current branch; no feature branch created)

**Created**: 2026-11-30

**Status**: Draft

**Input**: Epic 4: Identify repeated log activity, measure it over configurable windows, and explain whether an explicit policy considers it noise without suppressing any event.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Identify repeated activity without losing the source event (Priority: P1)

As an operations analyst, I want to see which events repeat and how often so that I can investigate bursts without losing the original message or context.

**Why this priority**: Reliable group membership and counts are useful even when no noise policies are enabled.

**Independent Test**: With no noise policies enabled, run a timestamped sequence containing identical messages, messages that vary only in configured identifiers or durations, and identical messages from different services and components. Compare group IDs, window metrics, and upstream fields with the expected results.

**Acceptance Scenarios**:

1. **Given** two events with the same configured grouping values in one window, **When** they are processed, **Then** they share a stable group ID, the first is `new_group`, the second is `matched`, and the reported counts are one and two.
2. **Given** a sequence with values covered by a configured normalization rule, **When** the rule is enabled, **Then** the affected events share a group and the result identifies the rule used. Without that rule, exact matching keeps the distinct messages apart. Changing any configured service or component value also keeps the events apart, even when the messages match.
3. **Given** a window of 60 seconds and observations at seconds 5, 25, and then 10 within the same window, **When** the third observation is evaluated, **Then** its count is three, its earliest and latest times are seconds 5 and 25, and its window rate is 0.05 events per second. An observation at the next window boundary starts that window at one; a later delivery belonging to the closed window does not change either window's previously published results.
4. **Given** an event with missing identity, semantic, or timestamp evidence, **When** it is evaluated, **Then** configured missing-value rules apply without inventing evidence; valid ingestion time supplies the window time only if fallback is enabled. If no group or metrics can be determined, the output reports what is unavailable and why.
5. **Given** any supported event, **When** it is published, **Then** all original fields and values, including custom fields and all prior enrichments, are unchanged outside the added analysis.

---

### User Story 2 - Distinguish noise from operationally important repetition (Priority: P1)

As an on-call operator, I want noise classifications backed by explicit policies and evidence so that a burst of failures or retries is not mistaken for harmless activity.

**Why this priority**: Repetition signals volume, not importance; an incorrect noise label can mislead responders.

**Independent Test**: Evaluate a repeated successful health check, repeated failures, an explicitly excluded event, an event below threshold, and an event missing a required policy field. Use overlapping policies and compare both the classification and the reasoning.

**Acceptance Scenarios**:

1. **Given** a successful health-check policy with a minimum count of 100 in one window, **When** the 100th matching observation is evaluated, **Then** it is classified as `noise` with the policy, reason, and threshold evidence; the 99th is not classified as `noise` by that policy. Both are published.
2. **Given** repeated failures or retries, **When** no explicit evidence-qualified noise policy matches, **Then** their repetition is reported without a `noise` label. If the evidence establishes that no rule applies, the result is `not_noise`. A matching review rule can return `potential_noise`; an explicit rule identifying a known expected failure pattern can return `noise` with its evidence.
3. **Given** a broad match and an applicable exclusion, **When** both are evaluated, **Then** the exclusion wins and is explained. Without an exclusion, the highest-priority applicable rule wins; insufficient evidence to resolve the winning decision produces `unknown`, not an affirmative noise label.
4. **Given** an operator disables evaluation for a valid event, **When** the event is processed, **Then** its result explains `not_evaluated` and the event is still published.

---

### User Story 3 - Keep the enriched stream recoverable (Priority: P2)

As a pipeline operator, I want each valid event to remain publishable, malformed input to be accounted for, and unconfirmed deliveries to be replayable so that analysis never silently removes evidence.

**Why this priority**: Later stages depend on complete delivery, including during outages or degraded analysis.

**Independent Test**: Run with the configured consumer group and distinct topics. Send valid events with varied analysis outcomes, one malformed input, and one event beyond state capacity. Interrupt delivery and restart to check progress and replay.

**Acceptance Scenarios**:

1. **Given** default or custom input and output topics and a consumer group, **When** a valid event is received, **Then** the event is published to the configured output with its original event ID and message key when present, including for `noise`, `partial`, `unknown`, and `not_evaluated` results.
2. **Given** malformed or unsupported input, **When** the configured invalid-input policy is applied, **Then** the operator sees a sanitized reason, and progress advances only after the reported skip or confirmed delivery to the selected error destination. An already-present noise analysis is handled as invalid input, never overwritten.
3. **Given** a valid publication or error delivery that cannot be confirmed, **When** delivery is retried, **Then** the current input is not recounted within that attempt. If the retry limit is exhausted, progress does not advance past the unresolved input. After recovery the input is eligible for replay with its original identifier and is counted as a new observation if eligible for the active window.
4. **Given** all configured group slots are in use, **When** another group arrives, **Then** tracked groups keep their counts, the new event is published with unavailable metrics and a capacity reason, and its group can be tracked once a slot expires. A controlled stop reports unresolved work, and a restart starts with no prior repetition history.

---

### User Story 4 - Preview rules and monitor analysis health (Priority: P2)

As a LogSense operator, I want to test configuration on sample sequences and see operational outcomes without exposing sensitive logs so that I can explain a decision before deploying a change.

**Why this priority**: A safe preview and distinct operational outcomes make it easier to diagnose rules, capacity limits, and delivery problems.

**Independent Test**: Preview the same sequence three times with identical settings, starting state, and observation times. Compare decisions, metrics, and evidence with a live run starting under the same conditions. Try invalid settings and inspect diagnostics from runs with synthetic sensitive data and delivery failures.

**Acceptance Scenarios**:

1. **Given** an ordered sample sequence and valid configuration, **When** the operator previews it without a live broker, **Then** it produces the same analysis decisions and evidence as an equivalent live run, apart from completion timestamps, and neither publishes records nor moves live progress.
2. **Given** invalid dimensions, unsafe or invalid patterns, or contradictory settings, **When** the operator starts analysis or preview, **Then** validation fails before any event is processed and identifies the setting to correct. If a valid rule reaches a processing limit on an individual message, the stage publishes that event with an explicit incomplete result and continues.
3. **Given** a run with new and repeated groups, different noise outcomes, expired and capacity-limited state, malformed input, and a publication failure, **When** the operator reviews diagnostics, **Then** those outcomes are distinguishable from each other and from confirmed delivery, without raw messages, sensitive evidence values, or credentials in the diagnostics.

### Edge Cases

- Missing, blank, or unsupported values are treated as unavailable, not inferred. A missing required dimension or a grouping made solely of missing values cannot produce a group. A normalization limit is not a successful exact match.
- Windows include their start and exclude their end. Out-of-order observations for a group's active window update its earliest and latest times; arrivals for older windows do not reopen them while that group's state is retained. An invalid or implausibly future event timestamp follows the configured fallback; without usable time, the event is still published without fabricated metrics.
- Capacity, expiry, and restart can make history unavailable. Counts describe observations tracked by one running stage instance, not a complete historical or cross-instance total. A new observation after expiry starts a fresh count if eligible; results already published do not change.
- A delivery retry within one processing attempt uses the same analysis and does not increase its count again. A source replay processed as a new observation can increase the count if the relevant window state is still present. An empty but present message key is preserved.
- An outcome marked `unknown` is not a clean bill of health. An explicit exclusion takes precedence even when another rule would classify the event as `noise`; an exclusion that cannot be resolved due to missing evidence must not be bypassed to assert noise.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The stage MUST consume supported Epic 3 events from a configurable input topic (default `logs-semantic`) and publish analyzed events to a distinct configurable output topic (default `logs-noise-analyzed`).
- **FR-002**: The stage MUST preserve every supplied field and decoded value, including the original identifier, raw text, source, parsed values, identity, semantics, and extensions. Missing, null, or incomplete optional analysis evidence MUST NOT by itself invalidate the event. The stage MUST add a separate `noise_analysis` result rather than overwrite any existing field. Preserve the incoming message key when present and use the original event ID otherwise.
- **FR-003**: Operators MUST be able to select grouping dimensions independently: application, service, component, host, instance, environment, semantic category, action, outcome, event type and error code, message representation, and log level. Each dimension MUST support an explicit missing-value choice: use a distinct missing marker, omit the dimension, or require it. The same supported values and grouping configuration MUST produce the same versioned group ID, and values that differ on an included dimension MUST not be grouped together.
- **FR-004**: The stage MUST support exact message matching and configurable pattern replacements for selected variable text. It MUST apply enabled rules in a documented deterministic order, record which rules applied, and leave the raw message unchanged. With no matching rule, a usable message is matched literally. Built-in masking of common values is not enabled. The stage MUST validate pattern syntax and limits before processing, enforce documented work limits per event, and report a limit as unavailable grouping when normalization cannot be completed.
- **FR-005**: Operators MUST be able to configure a positive window duration and a repetition threshold of at least two observations. The first release MUST use one active fixed window per tracked group, aligned to UTC boundaries measured from a common epoch. The first observation in a tracked window is `new_group`; subsequent observations are `matched`, whether or not the configured threshold is reached. The result MUST make the threshold outcome distinguishable from group membership.
- **FR-006**: The stage MUST prefer valid event time within the allowed future clock skew relative to ingestion time when that reference is available. The stage MUST use valid ingestion time for missing, invalid, or excessively future event time only when fallback is enabled. Otherwise it MUST report unavailable time metrics. Window metrics MUST include the current observation, the exact count of observations tracked in that window, earliest and latest accepted timestamps, configured duration, and count divided by duration in seconds. Same-window arrivals update those metrics regardless of order. An arrival in an older window than the group's retained active window MUST leave existing state unchanged and report metrics unavailable for that event.
- **FR-007**: Operators MUST be able to set a maximum number of tracked groups and an inactivity expiry at least as long as the window. Expired groups MUST release their slots. At capacity, the stage MUST keep existing groups and publish new-group observations with a capacity reason and no fabricated metrics until a slot is available. Counts are scoped to one running instance and reset for a group after expiry or for all groups after restart; neither history recovery nor distributed totals are promised.
- **FR-008**: The stage MUST evaluate noise separately from repetition. Operators MUST be able to qualify rules using count, rate, window duration, selected identity and semantic fields (including error code), log level, and message representation. Exclusions MUST precede classification rules, and the highest-priority applicable rule MUST win among those remaining. Configuration MUST reject ambiguous rule ordering. The stage MUST report `unknown` when unavailable evidence could change the winning rule or exclusion rather than fall through to a lower-priority decision.
- **FR-009**: The stage MUST support `noise`, `potential_noise`, `not_noise`, and `unknown`. A `noise` rule MUST require a specific event-identifying predicate, such as a canonical event type or a configured message match, in addition to a repetition criterion, and MUST NOT label the first observation in a window as `noise`. Frequency, severity, or failure outcome alone MUST NOT establish that an event is noise. A rule labeling a known expected failure as `noise` MUST explicitly identify that pattern and give a reason. `potential_noise` requires an applicable review rule; `not_noise` applies for an explicit exclusion or when evaluation establishes that no policy applies. No outcome authorizes suppression.
- **FR-010**: The versioned additive result MUST report `analyzed` when window metrics and a noise decision are both available, `partial` when a group ID or noise decision is available but the result is incomplete, `unknown` when neither is available, and `not_evaluated` when analysis is disabled by configuration. Record repetition status (`new_group`, `matched`, `unknown` when metrics are unavailable, or `not_evaluated` when skipped), grouping key version, available group and window metrics, grouping dimensions, applicable normalization rule IDs, and missing-evidence or skip reasons. Separately record noise evaluation status (`classified` for a rule or exclusion, `not_classified` for a confirmed no-match, `unknown` for insufficient evidence, or `not_evaluated` when skipped), classification, applicable policy ID and version, reason, and supporting evidence. Include the analyzer version and completion time, without inventing unavailable values or making causal claims.
- **FR-011**: The stage MUST publish valid events regardless of repetition, classification, or unknown evidence, including when a recoverable analysis failure prevents a decision. A malformed record, unsupported base envelope, or preexisting result MUST follow a configured invalid-input disposition: reported skip by default, or delivery to a distinct, access-restricted error destination with a sanitized reason. Valid events with missing evidence MUST NOT be sent there solely because analysis was incomplete.
- **FR-012**: Operators MUST be able to configure the consumer group, starting position if no saved position is usable, and bounded delivery retries. The stage MUST save progress per input partition only through confirmed output deliveries or completed invalid-input dispositions. Exhausted retries MUST leave unresolved input eligible for replay. Within an attempt, delivery retries reuse the analysis without recounting; source replays are new observations. At-least-once delivery permits duplicate output with the original event ID. A controlled stop MUST give pending work a bounded chance to complete and report unresolved input.
- **FR-013**: Startup and preview MUST reject invalid grouping choices, unsafe or invalid normalization settings, invalid windows, limits or thresholds, ambiguous or invalid policies, and overlapping configured destinations before consuming events. Errors MUST identify what operators can correct without exposing data or credentials.
- **FR-014**: Operational reporting MUST separately account for received events, new and matched groups, each overall status and noise outcome, active groups, expiry and capacity hits, invalid input, analysis failures, delivery failures, and confirmed publications. Diagnostics MUST NOT duplicate raw payloads, sensitive evidence values, message keys, or credentials.
- **FR-015**: Operators MUST be able to preview ordered samples without connecting to the live stream, publishing, or saving live progress. Identical event sequences, configuration, observation times, and starting state MUST produce identical decisions, counts, and evidence apart from completion timestamps. Analysis MUST be independent of application language and MUST NOT require an inference model or external AI service.
- **FR-016**: Deliver a documented versioned analysis contract, configuration examples, limits and recovery behavior, and local operating instructions. Automated tests MUST cover grouping, missing evidence, normalization and pattern limits, window edges and time fallback, policy precedence and failure protection, state limits and restart, event preservation, and local preview without a broker. Live integration tests MUST cover both default and custom topics, consumer progress, noise-labeled output, malformed input, and outage and replay behavior using a local or containerized broker.

### Key Entities

- **Semantic Event**: The versioned upstream log with its original ID, raw content, source, and available parsed, identity, and semantic evidence.
- **Grouping Profile and Normalization Rule**: The selected dimensions, missing-value choices, and optional ordered text replacements that define which observations are comparable.
- **Repetition Group and Window**: The stable group identifier and the current tracked window, with observed count, threshold result, earliest and latest times, and rate. A group represents similarity, not a transaction or cause.
- **Noise Policy**: An operator-defined exclusion or classification rule with explicit criteria, precedence, outcome, identity, version, and decision reason.
- **Noise Analysis Result**: The event's additive, versioned grouping and policy decisions, available metrics, supporting evidence, and unavailable or skipped reasons.
- **Processing Disposition**: A confirmed publication, a reported configured skip, a confirmed error delivery, or an unfinished attempt eligible for replay.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In a healthy acceptance run, 100% of valid fixture observations are published with every original value unchanged, including outputs for exact matches, configured normalization, different services and components, missing identity, missing semantics, missing timestamps, and each overall analysis status.
- **SC-002**: In three identical evaluations of the ordered grouping fixture, all group assignments, counts, first and last times, rates, threshold outcomes, and decision evidence match the expected values. The fixture includes a boundary, a same-window late arrival, a closed-window arrival, an ingestion-time fallback, a capacity hit, expiry, and a restart.
- **SC-003**: In the policy fixture, zero failures, warnings, or retries are labeled `noise` on frequency alone, every excluded case avoids a noise label, and 100% of `noise` results identify the matching rule and evidence. The successful health-check fixture crosses its configured threshold on the 100th observation, and all 100 observations are delivered.
- **SC-004**: In an outage and restart exercise, 100% of unconfirmed valid inputs remain replayable with their original identifier and reach the destination after recovery. Under both malformed-input policies, the next valid input reaches the destination once the malformed input's disposition is complete. Operational diagnostics include no synthetic secret or raw-payload markers.
- **SC-005**: Given the documented prerequisites, two out of two first-time operators can run a local preview and correctly explain one repetition count and one noise or exclusion decision from the displayed evidence within 15 minutes each, without assistance.

## Assumptions

- Live delivery uses Kafka and builds on the [Epic 1 envelope](../001-agent-log-ingestion/contracts/event-envelope.md), [Epic 2 identity contract](../002-identity-sensing/contracts/identified-event.md), and [Epic 3 semantic contract](../003-semantic-understanding/contracts/semantic-event.md). Unknown upstream enrichment versions are retained but are not used as evidence. Earlier stages are not changed.
- Default grouping uses service, component, canonical event type, outcome, and message representation. The first four use a stable missing marker. The message is required by default; prefer usable parsed message text, then the original raw text. Normalization is opt-in. The initial text rules support bounded regular-expression replacement; automatic masking and built-in variable-type libraries are deferred.
- Ingestion-time fallback is enabled by default. The default future-skew tolerance and state limits must be set and documented in the configuration contract before implementation. Fixed windows, observation-based counting, and run-local history are first-release choices, not promises of complete historical, unique-event, or distributed counts.
- Operators own policy definitions and review. No default policy declares an event noise, and the first release does not provide a policy approval workflow. Evidence is available to authorized downstream consumers; access and retention for the opt-in error destination are operator responsibilities.
- The default group is `logsense-noise`; a new group starts from the beginning unless configured otherwise. The versioned contracts will specify exact event and configuration field shapes and the supported pattern syntax and limits before implementation.
- Out of scope: dropping or suppressing events based on analysis, changing source logging or reducing log volume at the source, automatic threshold tuning or claims of harmlessness, AI/ML and retrieval-based methods, anomaly or novelty detection, transaction or request correlation, cross-service causality, root-cause analysis, dashboards, and new ingestion adapters.
