# Feature Specification: LogSense Agent Pattern, Anomaly, and Novelty Detection

**Feature Branch**: `main` (current branch; no feature branch created)

**Created**: 2026-11-30

**Status**: Draft

**Input**: Epic 5: Detect unusual, new, and changing log behavior using the existing enriched stream, and explain findings without changing the original events or inferring causes.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Detect unexpected increases and decreases (Priority: P1)

As an on-call operator, I want to know when a service's event count or rate departs from its expected range so that I can investigate meaningful changes rather than every repeated message.

**Why this priority**: A burst and a loss of expected activity are both operational signals; repetition labels alone cannot distinguish them.

**Independent Test**: Enable only frequency detection for a five-minute window. Send synthetic sequences with values below, at, and above fixed and baseline-relative thresholds, including a zero-count interval, a zero baseline, and activity in a different service.

**Acceptance Scenarios**:

1. **Given** a five-minute rule for at least 20 matching events, **When** two completed windows contain 19 and 20 events, **Then** only the second meets the rule and its finding reports the observed count, rate, window, scope, and threshold.
2. **Given** a known group with an expected count of 10 and a configured lower threshold, **When** zero matching events occur in the next complete window and another valid event in the same scope advances it past closure, **Then** the carrier event reports a decrease with observed count zero. A completely silent scope does not produce a finding independently of the stream.
3. **Given** a comparison against zero, **When** a percentage or ratio rule is evaluated, **Then** it reports that the comparison is unavailable rather than emitting an infinite or misleading result. An independently configured absolute rule can still produce a finding.
4. **Given** an opt-in rolling baseline requiring three eligible completed windows, **When** a fourth window closes after three eligible windows of 8, 10, and 12 events, **Then** it is compared against an expected count of 10 without adding itself. Earlier comparisons report `warming_up`; if the fourth window is flagged by an applicable frequency rule, it is excluded from training by default.
5. **Given** an observation arrives out of order before the window closes and a second observation for that window arrives after closure, **When** both are processed, **Then** only the first changes the aggregate. Both events are forwarded; the second has an explicit late disposition and does not change or reissue the finding.

---

### User Story 2 - Recognize a new event within the right scope (Priority: P1)

As a support engineer, I want to know whether a semantic event or group is new for the service I am investigating so that I can distinguish a change from familiar activity elsewhere.

**Why this priority**: First-seen behavior can be worth reviewing without being an incident or a severity judgment.

**Independent Test**: Enable only novelty detection and feed the same semantic signature twice from one service, once from another, once without required identity, and again after the configured history expires. Repeat under the setting that disables re-detection after expiry.

**Acceptance Scenarios**:

1. **Given** the same known signature from services A and B, **When** each is observed for the first time, **Then** each receives a scoped novelty finding. Further in-retention observations in that service do not repeat the finding.
2. **Given** a required service or signature field is missing, **When** the detector runs, **Then** it uses the configured missing-value behavior without inventing identity or treating all missing services as one by default. Other detectors with usable evidence still run.
3. **Given** a previously seen signature's record has expired, **When** it returns, **Then** it is eligible for a new finding if configured to re-detect. If re-detection is disabled, an unrecognized signature after loss of history is reported as insufficient evidence. Neither result claims the event has never appeared before.
4. **Given** a repetition or noise label and no configured severity rule matching the novelty finding, **When** the finding is published, **Then** it includes the scope and observation evidence but has no assigned severity and does not declare an incident or harmlessness.

---

### User Story 3 - Recognize shifts in event mix and configured combinations (Priority: P2)

As an operations analyst, I want to flag changes in the mix of events and known combinations of event groups so that I can see emerging patterns without manually comparing windows.

**Why this priority**: These views add context beyond individual count changes, but operators need to opt in and choose meaningful comparisons.

**Independent Test**: Use only the distribution or co-occurrence detector with predefined categories, group conditions, scopes, thresholds, and synthetic five-minute windows. Repeat with each detector disabled.

**Acceptance Scenarios**:

1. **Given** a configured failure share of 10%, a minimum sample of 100 usable observations, and a 20-percentage-point change threshold, **When** a closed window contains 40 failures among 100 usable outcomes, **Then** the detector reports a 30-point increase with the numerator, denominator, baseline share and threshold. A window with only 99 usable outcomes reports insufficient samples even if its proportion is higher.
2. **Given** a rule requiring at least five timeouts and five connection failures in one scope and window, **When** both minima are met, **Then** the result identifies both groups and their observed counts. Events split across services or window boundaries, or combinations without a configured rule, do not produce that finding.
3. **Given** either optional detector is disabled or lacks its own evidence, **When** the stage processes a valid input, **Then** it records the relevant detector status and does not block the other detectors or publication. A co-occurrence finding makes no claim about order, shared transactions, or causation.

---

### User Story 4 - Explain findings and keep the stream recoverable (Priority: P2)

As a pipeline operator, I want versioned, traceable results and clear failure reporting so that downstream users can distinguish a normal observation, an incomplete evaluation, and a delivery problem.

**Why this priority**: A finding is only useful if operators can explain its evidence and valid events are still available to downstream users.

**Independent Test**: Replay an ordered fixture three times with the same configuration and fresh state, then exercise live delivery with malformed input, recoverable detector and capacity limits, an interrupted output, and a restart. Compare decisions, accepted input values, findings, and diagnostics.

**Acceptance Scenarios**:

1. **Given** a valid event with an existing identity, semantic, and noise result, **When** it is published, **Then** every original field and value remains unchanged and one versioned analysis result is added. Evaluated events without findings, incomplete analyses, and explicitly disabled analyses are all forwarded.
2. **Given** two detectors independently find relevant patterns at the same time, **When** the findings are assembled, **Then** each keeps its own evidence and stable identity. The same detector does not repeat the same finding merely because another carrier event arrives. Severity follows explicit configuration, not the presence of a finding.
3. **Given** an unsupported base envelope, overlapping destinations, or an invalid threshold, **When** the failure is encountered, **Then** malformed or unsupported envelopes follow the configured invalid-input policy, while invalid settings stop startup before input is consumed. Diagnostics name the safe reason or setting without echoing sensitive values.
4. **Given** a publication cannot be confirmed after bounded retries, **When** the stage stops, **Then** saved progress does not pass the unresolved event; recovery can replay it with its original ID and key. Retrying publication in the same attempt does not apply the observation again.
5. **Given** a capacity limit, recoverable detector failure, or restart, **When** processing continues, **Then** affected results state the limitation, unaffected detectors continue, and no silently partial update changes another detector's observations. If a carrier has more findings than its configured limit, the output reports how many could not be attached. A new process starts with empty observed history and restores only configured baselines.

### Edge Cases

- A window includes its start and excludes its end. Per-scope progress never moves backwards. An eligible out-of-order observation can change an open window; one beyond its allowed lateness cannot change aggregates, novelty history, or any result already issued.
- A group with observed count zero is not the same as a window with no established coverage. Evaluate absence only for a tracked or explicitly configured expected group in a complete window advanced by that scope. Do not generate absence findings for periods before tracking established coverage or after retained state expires.
- A zero baseline is not a valid denominator. Very small positive baselines can still magnify changes, so relative comparisons require a configured positive minimum absolute deviation. An unavailable comparison is not a finding of normal behavior.
- Unknown or missing category or outcome values do not enter a distribution's usable sample denominator. Insufficient samples do not imply that the distribution is unchanged. Upstream `noise`, `unknown`, and disabled results do not suppress a valid observation.
- Bounded history can expire, fill, or be lost on restart. Results never claim global or lifetime novelty, exact-once counts, or a permanent absence. A replay can change observed counts in a run; identifiers let downstream consumers recognize duplicate deliveries.
- A reserved analysis field on input is invalid rather than overwritten. A null key is absent; a non-null key with zero bytes is present and must be preserved.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The stage MUST consume the shared enriched event from a configurable input topic (default `logs-noise-analyzed`) and publish to a distinct configurable output topic (default `logs-pattern-analyzed`). It MUST preserve the event ID, original content and decoded values, keys when present, all prior enrichments, and extension fields, adding only one separately versioned pattern analysis. If the key is absent, use the original event ID.
- **FR-002**: The stage MUST accept supported events with absent, null, incomplete, or unsupported-version enrichment objects, preserve those objects, and use only supported evidence. Missing or unusable evidence MUST affect only the detectors that require it. A malformed envelope, unsupported base version, or preexisting pattern analysis MUST follow the configured invalid-input policy rather than be rewritten.
- **FR-003**: Operators MUST be able to configure scope and grouping independently per detector from supported identity and semantic dimensions, including application, service, component, host, instance, environment, event type, category, action, outcome, error code, operation, dependency and resource, plus the upstream repetition group when its contract is supported. A versioned grouping definition MUST give the same identifier for the same values. Missing-value handling MUST support skipping, an explicit configured fallback, or a distinct unknown marker. By default, detectors require a usable service scope; combining distinct services requires explicit configuration. Never infer a missing identity or treat an unknown marker as an observed value.
- **FR-004**: The stage MUST use configurable, UTC-aligned fixed windows. Prefer valid event time within the configured future-skew margin relative to ingestion; fall back to valid ingestion time only when enabled. An operator MUST be able to set allowed lateness. Advance each detector's scope progress from eligible observations in that scope, including events that do not match a particular tracked group. Finalize windows when progress reaches the exclusive window end plus allowed lateness. An older observation MUST NOT reopen a finalized window. Report unavailable time if neither permitted timestamp is usable.
- **FR-005**: Operators MUST be able to configure upper and lower count or rate thresholds and relative changes. Use observations from the current stage in completed windows, counting each eligible processing attempt once and dividing by the full window duration for rates. Do not sum upstream repetition counters or exclude events because of upstream noise labels. Fixed and relative thresholds are inclusive in the configured direction. For a positive reference, express percentage change as the difference divided by the baseline; for a ratio factor above one, an increase reaches baseline times the factor, and a decrease reaches baseline divided by the factor. Support a minimum observed count for increases and require a positive minimum absolute deviation for relative rules. With a zero baseline, unavailable relative comparisons MUST NOT divide by zero or silently switch methods.
- **FR-006**: Baselines MUST be scoped to the same detector, group and compatible observation definition. Support operator-supplied baselines and an opt-in rolling average of a configurable, bounded number of prior eligible completed windows for frequency, with a configurable minimum for warm-up. Exclude windows without established coverage. Evaluate a window before considering it for the baseline. By default a window flagged by an applicable frequency rule MUST NOT update its rolling baseline; an explicit option may allow that update. Distinguish an available baseline, warm-up, an unavailable or expired baseline, and incompatible or invalid baseline evidence. Reject invalid configured baselines at startup; never use an incompatible historical comparison.
- **FR-007**: Novelty MUST evaluate the first accepted observation of a configured signature within a scope, using observed history and configurable retention measured from the most recent accepted observation. A within-retention repeat MUST NOT reissue the finding. When re-detection after expiry is enabled, the next eligible observation can produce a new finding. When it is disabled, retained signatures still establish repeats, but if the detector has lost history during the run, an unrecognized signature MUST report insufficient evidence unless reliable history for that scope establishes it as new. Do not retain unbounded seen-ever records. Results MUST describe the extent of retained history and reset behavior, not claim an incident or lifetime novelty.
- **FR-008**: The opt-in distribution detector MUST compare the share of configured categories, outcomes, or canonical event types against operator-supplied shares for the same scope. Compute the share using the count of usable observations for the selected dimension as the denominator. Require a configurable minimum usable sample and report the observed count, denominator, baseline share, and difference in percentage points when the configured absolute change boundary is reached. Missing or invalid baseline and an insufficient sample MUST have explicit, distinct dispositions.
- **FR-009**: The opt-in co-occurrence detector MUST evaluate only explicitly named combinations of at least two distinct event-group selectors, with a configurable minimum for each group in the same completed window and scope. Report the group counts and minima when all conditions are met. Do not discover unconfigured combinations, infer sequence order, or relate individual requests.
- **FR-010**: Findings MUST include a deterministic identifier, detector and finding type, scope and relevant group, observation window and time basis, rule and version, threshold, observed measures, applicable baseline status and values, and traceable evidence from an event or aggregate. Emit at most one finding per matching rule, scope, group and completed window; novelty uses the first accepted observation of an eligible retained-history episode. Attach immediate novelty to its input and completed-window findings to the eligible input that advances that scope past closure. Keep findings from different detectors distinct. Assign severity only by explicit rules; leave it unassigned otherwise, independently of the detection decision.
- **FR-011**: The versioned result MUST distinguish `analyzed` (all enabled detectors reached a decision), `partial` (some completed and some could not), `unknown` (none could reach a decision), and `not_evaluated` (stage or all detectors disabled). An open window waiting for closure is not a completed comparison. Record detector-level outcomes distinguishing evaluated with or without a finding, awaiting window closure, disabled, missing evidence, late input, baseline state, insufficient samples, capacity, and recoverable failure. Always forward supported events regardless of outcome, without suppression or modification to previously published results.
- **FR-012**: Operators MUST be able to bound active groups, open windows, retained baseline windows and signatures, and retention. Keep only the bounded observations or aggregates needed to support decisions and never scan unbounded history. Expire stale state deterministically and enforce limits without silently evicting active groups. Report refused work. When a configured per-result finding limit is reached, retain findings in a documented deterministic order and report how many could not be attached. A recoverable failure MUST leave that detector's observation unchanged if its update could not be completed; unaffected detectors proceed. Document reset, expiry, capacity, and the effects of changing configuration or restarting.
- **FR-013**: Operators MUST be able to enable and disable detectors independently. Before consuming input, reject unknown settings, invalid grouping or thresholds, overlapping destinations, unsupported detector combinations, and incompatible baseline definitions with actionable errors that do not expose credentials or input. Settings apply at startup; running with new settings requires restart. Do not introduce inference models or dependence on any application language.
- **FR-014**: Reuse the established reported-skip or restricted-quarantine disposition for invalid input and bounded, at-least-once delivery. Save progress only through confirmed publication or a completed invalid-input disposition. Preserve replay eligibility after failed delivery or quarantine. Reuse the same result and key for a retry of one attempt; a source replay processed as a new attempt can affect run-local counts. A controlled stop MUST give pending work a bounded chance to complete and report unresolved input.
- **FR-015**: Diagnostics MUST separately account for received and confirmed outputs, detector execution and skips by reason, findings by type, active state sizes, expiry and capacity hits, invalid input, detector failures and publication failures. Do not copy raw payloads, sensitive evidence values, key bytes or credentials into operational diagnostics.
- **FR-016**: Deliver a documented versioned event and configuration contract, examples, and operating and interpretation instructions. Automated broker-free tests MUST use synthetic ordered observations and verify all detectors, thresholds, missing evidence, baseline rules, capacity and expiry, deterministic results, and unchanged envelopes. Live integration tests MUST verify configured transport, detector activation, forwarding without findings, publication failure and restart behavior. No tests may require production logs or an external inference service.

### Key Entities

- **Enriched Event**: The shared upstream record with its stable identifier and optional identity, semantic, and repetition or noise evidence.
- **Detection Scope and Signature**: The selected context and versioned identity of the event group under evaluation, with an explicit missing-value policy.
- **Observation Window**: A bounded period containing relevant counts, rates, distribution samples, or configured group occurrences, with documented progress and closure.
- **Baseline**: Expected behavior for a compatible scope and observation definition, supplied by the operator or learned from permitted completed windows, with an availability status.
- **Novelty History**: Retained scoped signature sightings and their last accepted times, used to distinguish first observations, repeats, and incomplete history.
- **Finding and Pattern Analysis**: A versioned result added to the event, containing detector outcomes and zero or more findings with evidence, provenance, and optional severity.
- **Processing Disposition**: A confirmed normal output, reported invalid-input skip, confirmed restricted quarantine, or unresolved attempt eligible for replay.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In a healthy acceptance run, 100% of valid fixture observations reach the output with all original values intact and exactly one added versioned result, including noisy, no-finding, incomplete, and disabled events.
- **SC-002**: Across three runs of the same ordered fixture with unchanged settings and initial state, all grouping decisions, detector statuses, finding IDs, evidence, and severity assignments match apart from completion timestamps. The fixture verifies the 19-versus-20 threshold, zero-baseline behavior, same-scope zero-count decrease, out-of-order and late input, warm-up, expiry, and restart.
- **SC-003**: In independent detector fixtures, each service's first eligible signature is flagged once per retained-history episode, no in-retention repeat is flagged, and zero cross-service or unconfigured combinations produce a finding. A change from 10% to 40% is reported as 30 percentage points at 100 usable observations and withheld at 99; those and the co-occurrence fixtures report the configured triggering evidence.
- **SC-004**: In a recovery exercise, every unconfirmed valid input remains eligible to replay and reaches the destination after service recovery with its original event ID and key. Both invalid-input dispositions allow the following valid event to advance after the configured disposition. State and per-result findings stay within the configured limits, with explicit notices when a limit is reached. Diagnostics contain none of the synthetic private payload, evidence, key, or credential markers.
- **SC-005**: Given the operating instructions and prepared examples, two out of two first-time operators can correctly explain one frequency finding, one novelty finding and one insufficient-evidence outcome within 15 minutes each, without assistance.

## Assumptions

- Live delivery uses Kafka and depends on the existing [event envelope](../001-agent-log-ingestion/contracts/event-envelope.md), [identity evidence](../002-identity-sensing/contracts/identified-event.md), [semantic evidence](../003-semantic-understanding/contracts/semantic-event.md), and [noise analysis](../004-noise-repetition-analysis/contracts/noise-event.md). Delivery follows the [existing retry and recovery conventions](../004-noise-repetition-analysis/contracts/cli-delivery.md). Earlier epics do not need to change, and later epics are not dependencies.
- First release includes count and rate, scoped novelty, and explicitly configured distribution and co-occurrence. The latter two and rolling baseline learning are off by default. No default threshold or baseline is treated as an operator's expectation. Distribution uses configured shares and co-occurrence uses configured minima; automated discovery and order-sensitive sequences are deferred.
- Default window is five minutes with 30 seconds of allowed lateness; event time is preferred, with ingestion fallback and a 30-second future-skew margin by default. Scope progress comes from input observations, not idle wall-clock time. No separate finding stream, timer-only output, or historical backfill is required in the first release.
- Observed state is local to one running process. Restart or changed configuration clears observed history and resets warm-up; the same scoped data and policy are needed for meaningful comparison. Novelty is relative to the retained history of that run. Re-detection after expiry is enabled by default; when disabled and history has expired, a scope that no longer has reliable history must not assert first-seen merely from a missing record.
- Grouping and evidence use the generic event model. Findings may expose approved operational dimensions and aggregate measures to authorized downstream consumers, but not copied raw messages. Credentials are supplied through the established protected configuration conventions.
- Out of scope: request or transaction correlation, distributed tracing, causal or root-cause analysis, remediation advice, automatic suppression, alert integrations, dashboards, ML/DL, LLMs, RAG, persistent or distributed detection state, and automatic baseline learning without an explicit opt-in.
