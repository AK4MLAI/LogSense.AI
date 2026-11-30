---
description: "Implementation tasks for Epic 5 pattern, anomaly, and novelty detection"
---

# Tasks: LogSense Agent Pattern, Anomaly, and Novelty Detection

**Input**: [Implementation plan](./plan.md), [feature spec](./spec.md), [research](./research.md), [data model](./data-model.md), [contracts](./contracts), and [quickstart](./quickstart.md).

**Tests**: FR-016 requires broker-free unit and contract coverage, dedicated Kafka integration checks, and a separate operator exercise for SC-005. Write tests before implementing the corresponding behavior, confirm they fail for the intended reason, and rerun them before completing the story.

**Organization**: Tasks are grouped by user story and use repository-relative paths.

## Format: `[ID] [P?] [Story] Description`

- `[P]` marks work that can proceed alongside another ready task without editing the same files or depending on its implementation.
- `[US1]` through `[US4]` tie tasks to story phases. Setup, foundation, and polish tasks have no story label.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Prepare the package and deterministic inputs without altering earlier stages.

- [X] T001 [P] Create the Epic 5 package marker in `src/logsense_agent/pattern/__init__.py`; verify that the existing Python 3.13 editable package and test environment can import it without adding dependencies or registering an unfinished command.
- [X] T002 [P] Create `tests/fixtures/pattern/analysis.yaml` and `tests/fixtures/pattern/samples.ndjson` for the quickstart. Use valid synthetic Epic 4-compatible envelopes with stable IDs, controlled timestamps, and a precise custom value; include a first sighting, an in-retention repeat, the same signature in a second service, an eligible carrier that closes a frequency window, and a final open window. Use isolated synthetic sequences for high counts and limit tests.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Establish typed common settings, exact event preservation, and versioned keys shared by all detectors.

- [X] T003 [P] Add common configuration contract tests in `tests/unit/test_pattern_config.py` from `specs/005-pattern-anomaly-novelty/contracts/analysis-config.md`: time defaults and skew/lateness bounds, retention and cardinality constraints, supported scope and grouping options, duplicate keys, overlapping destinations, and preview validation without resolving credentials. Test that precise decimal numeric loading is opt-in and does not change existing callers.
- [X] T004 [P] Add event/key contract tests in `tests/unit/test_pattern_analysis.py` using `specs/005-pattern-anomaly-novelty/contracts/pattern-analysis.v1.schema.json`. Exercise absent, null, incomplete and unsupported-version enrichment, disputed evidence, actual versus fallback/unknown dimension values, deterministic IDs, exact original-value round-trip, reserved-result collisions, and absent, empty and nonempty message keys.
- [X] T005 Implement common types and early validation in `src/logsense_agent/pattern/config.py` for time, state, dimensions, and topic/group defaults. Extract the opt-in exact decimal YAML loader into `src/logsense_agent/config.py` and update `src/logsense_agent/noise/config.py` to use it without changing Epic 4 behavior. Reuse shared live settings, avoid resolving secrets in preview, and reject invalid inputs with setting paths, not rejected values.
- [X] T006 Implement input validation, evidence extraction, and canonical scope/group key helpers in `src/logsense_agent/pattern/events.py` per `specs/005-pattern-anomaly-novelty/data-model.md`. Use the common dimension types and shared codec to preserve decoded values and keys; read only supported versioned evidence, distinguish missing modes, and reject `pattern_analysis_collision` without overwriting.

**Checkpoint**: Base config, event/key and schema tests pass; the new stage introduces no dependency, competing envelope, or delivery framework.

## Phase 3: User Story 1 - Detect unexpected increases and decreases (Priority: P1, MVP)

**Goal**: Detect and explain deviations using completed, covered windows in one scope without requiring any other detector.

**Independent Test**: With only frequency enabled, check 19 versus 20 observations, a same-scope carrier for a covered zero, another service that cannot close the window, relative comparisons against zero, and rolling history of 8, 10 and 12 yielding an expected count of 10 for the next window. Verify eligibility on both sides of the lateness boundary.

### Tests for User Story 1

- [X] T007 [P] [US1] Extend `tests/unit/test_pattern_config.py` to verify frequency-only settings, fixed/percent/ratio bounds and numeric precision, required and incompatible baselines, exact expected groups, scope filters, warm-up limits, anomaly-learning options, and safe path-based errors.
- [X] T008 [P] [US1] Add frequency and window acceptance cases to `tests/unit/test_pattern_analysis.py`: 19/20, inclusive cutoff, scoped zero versus uncovered/missing evidence, in-grace and closed arrivals, future skew and fallback, mixed versus carrier time provenance, exact rate, zero-baseline non-decision, zero-observed decrease evidence, warm-up and anomaly exclusion, age-out, bounded catch-up and omitted findings, capacity and no reopening after expiry. Assert stage counts are its own and noisy inputs still count.

### Implementation for User Story 1

- [X] T009 [US1] Add typed frequency and rolling-baseline rule validation to `src/logsense_agent/pattern/config.py`. Enforce units, directions, selector completeness, minimum counts/deviations, inclusive bounds, rule revisions, and enabled/default behavior from `specs/005-pattern-anomaly-novelty/contracts/analysis-config.md`. Allow configured zero baselines but do not evaluate relative rules against them.
- [X] T010 [P] [US1] Implement selected UTC time, per-detector scope frontier, and bounded frequency aggregation in `src/logsense_agent/pattern/state.py`. Plan coverage, observed and expected group admission, grace-aware closure, zero counts, tainted windows, expiry, retired frontier and bounded catch-up with exact skipped counts. Maintain the bounded rolling sample deque; expose a snapshot before training and apply updates atomically.
- [X] T011 [P] [US1] Implement frequency-rule comparisons in `src/logsense_agent/pattern/detectors.py` using the contract's scalar count, window duration and prior baseline values, independently of state storage. Evaluate fixed and relative thresholds with exact rational arithmetic, report warm-up/invalid/incompatible/unavailable/zero references distinctly, and round only published metrics.
- [X] T012 [US1] Connect frequency evaluation to `src/logsense_agent/pattern/analyzer.py`. Close each eligible window once on the same-scope carrier, decide all applicable rules before updating the rolling history, and exclude flagged or uncovered windows as configured. Assemble the common versioned result, deterministic finding IDs and bounded top-N ordering, preserve the original event, and expose a broker-free analyzer entry point for the frequency-only fixture.

**Checkpoint**: The frequency-only analyzer emits one explainable finding for each qualifying completed comparison. No optional detector or live broker is required.

## Phase 4: User Story 2 - Recognize a new event within the right scope (Priority: P1)

**Goal**: Identify first accepted signatures in retained scoped history without equating novelty with severity or incidents.

**Independent Test**: Enable only novelty. Observe one signature twice in service A, once in service B, without required identity, and again after expiry. Repeat with re-detection disabled and a small capacity; checked-in finding evidence must identify the first event and scope without severity unless explicitly assigned.

### Tests for User Story 2

- [X] T013 [P] [US2] Add novelty configuration tests in `tests/unit/test_pattern_config.py` for scope and signature selection, fallback and unknown handling, revision, retention, re-detection options, enablement, and separate severity assignments with no implicit default.
- [X] T014 [P] [US2] Add novelty cases in `tests/unit/test_pattern_analysis.py` for first sighting per service, no in-retention reissue, expiry with and without re-detection, late or already stale input, capacity/history loss, restart, and unknown upstream evidence. Check first-event provenance and IDs, and verify that severity configuration does not change detection, grouping, or finding identity.

### Implementation for User Story 2

- [X] T015 [P] [US2] Add novelty settings and exact severity assignment validation to `src/logsense_agent/pattern/config.py`. Support the default rule ID/revision, per-detector scope and signature, retention, explicit opt-out from re-detection, and a separate detector/rule severity lookup. Reject duplicated or undeclared assignments.
- [X] T016 [P] [US2] Extend `src/logsense_agent/pattern/state.py` with a bounded novelty signature store driven by scope progress, using retention and re-detection as explicit inputs. Track latest accepted sightings, the first event of each episode, scope eviction and expiry, and sticky history loss for the conservative no-re-detection case; reject stale signatures without refreshing them.
- [X] T017 [US2] Implement the novelty evaluator in `src/logsense_agent/pattern/detectors.py`. Distinguish accepted first observations, repeats, and insufficient history; include episode evidence and a fixed observation window without looking for a completed frequency comparison or inferring incident status.
- [X] T018 [US2] Wire immediate novelty into `src/logsense_agent/pattern/analyzer.py` with isolated scope state and original first-event IDs. Apply explicit severity after detectors decide, omit it otherwise, and ensure the same ordered inputs give the same keys, decisions and IDs apart from completion time.

**Checkpoint**: Novelty can run with frequency disabled. Known repeats, expired history and explicitly configured severity are distinct.

## Phase 5: User Story 3 - Recognize shifts in event mix and configured combinations (Priority: P2)

**Goal**: Add independently enabled distribution and explicitly configured co-occurrence without inferring sequence, transactions, or causes.

**Independent Test**: With distribution alone, compare 40/100 with a 10% baseline and with a 99-sample window. With co-occurrence alone, test five of each selected group in one closed scope/window, then split the members across scopes and boundaries. Re-run each configuration disabled.

### Tests for User Story 3

- [X] T019 [P] [US3] Extend `tests/unit/test_pattern_config.py` to verify opt-in behavior, distribution share and percentage-point bounds, allowed sample fields, unique member IDs, mutually exclusive selectors, and startup rejection of invalid scope filters, missing or invalid baselines, and enabled empty rule lists.
- [X] T020 [P] [US3] Extend `tests/unit/test_pattern_analysis.py` with independent distribution and co-occurrence cases: 40/100 versus 10% yields 30 points, 99 usable samples is insufficient, unknown values do not inflate the denominator, both counts meet five exactly, missing predicates differ from definite mismatches, and split or unconfigured members never match. Validate outputs and disabled reasons against the event schema.

### Implementation for User Story 3

- [X] T021 [US3] Implement distribution and co-occurrence configuration in `src/logsense_agent/pattern/config.py`: independently opt in, bound and validate exact selectors, distribution baselines, sample sizes and member minima, enforce selector exclusivity, and validate severity targets for the added rules.
- [X] T022 [P] [US3] Extend scope/window state in `src/logsense_agent/pattern/state.py` to keep bounded per-field usable denominators, per-value numerators and per-member matches and indeterminate flags. Apply shared closure and evidence coverage, never synthesize an unconfigured group, and expose only counts and provenance to comparison logic.
- [X] T023 [P] [US3] Implement pure distribution and co-occurrence comparisons in `src/logsense_agent/pattern/detectors.py` against closed-window scalar counts and indicators. Compute signed percentage points with exact arithmetic, distinguish insufficient samples or unavailable baseline, and require every configured member minimum while preserving missing-evidence dispositions.
- [X] T024 [US3] Wire the opt-in detectors into `src/logsense_agent/pattern/analyzer.py` and extend `src/logsense_agent/pattern/events.py` for canonical distribution and combination group identities. Attach evidence only on the correct scope's carrier, preserve independent detector reasons, and emit the schema's distinct finding variants.

**Checkpoint**: Either optional detector can run alone or alongside the core detectors; no unconfigured combination or cross-scope finding is emitted.

## Phase 6: User Story 4 - Explain findings and keep the stream recoverable (Priority: P2)

**Goal**: Publish additive, deterministic decisions with bounded isolated updates, privacy-safe diagnostics, and at-least-once recovery.

**Independent Test**: Compare three ordered previews and an equivalent single-partition live run, ignoring only completion timestamps. Verify every valid event is preserved, a failed detector leaves its state unchanged while other detectors proceed, and interrupting normal or quarantine delivery leaves the original event eligible for replay.

### Tests for User Story 4

- [X] T025 [P] [US4] Add CLI/delivery contract and fake-transport tests in `tests/unit/test_pattern_runtime.py` from `specs/005-pattern-anomaly-novelty/contracts/cli-delivery.md`. Check configuration failure before input, offline validation and exit codes, no synthetic EOF flush, atomic isolated failure, severity and top-N evidence ordering, omitted counts, retry byte reuse without recounting, confirmed-disposition order, and sanitized diagnostics.
- [X] T026 [P] [US4] Add dedicated-broker tests in `tests/integration/test_pattern_kafka.py` guarded by `LOGSENSE_TEST_BOOTSTRAP`. Cover default/custom topics and groups, detector activation, three previews versus live in fixture order, every valid status and original field/key, reported skip and restricted quarantine, output/quarantine failure, controlled stop, replay with unchanged ID/key, and state reset across restart. Use disposable topics and groups.

### Implementation for User Story 4

- [X] T027 [P] [US4] Complete recoverable failure isolation and metrics in `src/logsense_agent/pattern/analyzer.py` and `src/logsense_agent/pattern/state.py`. Keep detector updates atomic without copying all state, report bounded state and omitted findings and fixed reasons, and distinguish detected, attached and omitted findings. Do not mask an unexpected error as a valid analyzed result.
- [X] T028 [P] [US4] Add `run` and `preview` in `src/logsense_agent/pattern/cli.py` and register `logsense-pattern` in `pyproject.toml`. Reuse the shared runtime and transport for acknowledgements, checkpoints, retries, quarantine, and bounded stop; reuse one analyzer per run. Preview reads ordered NDJSON, opens no broker, resolves no credentials, and never flushes pending windows at EOF.
- [X] T029 [US4] Connect Epic 5 reporting through the shared stream reporting hook from `src/logsense_agent/pattern/cli.py`; expose received, published, invalid, quarantined and failed outcomes, per-detector statuses and reasons, findings by type, live scope/group/window/signature/baseline gauges, expiry, catch-up skips and capacity. Confirm diagnostics omit sensitive values and previous-stage reporting is unchanged.

**Checkpoint**: Output is deterministic and additive; replay eligibility depends on confirmed disposition, not on whether the event carries a finding.

## Phase 7: Polish & Cross-Cutting Concerns

- [X] T030 Update `README.md` and `specs/005-pattern-anomaly-novelty/quickstart.md` with the final commands, sample detectors, carrier requirement for closed windows, local coverage/retention and replay caveats, and links to the versioned contracts.
- [X] T031 Run the broker-free regression suite in `tests/unit/` and the dedicated Kafka suite in `tests/integration/`, including Identity, Semantic and Noise regressions. Build and verify the installed console entry point, execute the live and preview quickstart, and record actual SC-001 through SC-004 results in `specs/005-pattern-anomaly-novelty/quickstart.md`. Skipped checks are not passes.
- [X] T032 Run and record the SC-005 operator exercise in `specs/005-pattern-anomaly-novelty/quickstart.md`: two first-time operators explain a frequency, novelty and insufficient-evidence result within 15 minutes each. If participants are unavailable, record that and leave the criterion unverified.

**Verification record**: 253 unit tests, six Epic 5 Kafka integration tests, and 24 prior-stage Kafka regression tests passed. The installed preview and live commands matched for all six fixture events; the wheel includes the new console entry point. SC-005 remains unverified because two first-time operators were unavailable.

## Dependencies & Execution Order

**Story completion order**: Setup -> Foundation -> US1 (frequency) -> US2 (novelty) -> US3 (opt-in detectors) -> US4 (delivery, preview and diagnostics) -> Polish. Story implementation is ordered where modules are shared. US2 and either US3 detector can be verified without enabling an earlier detector. Live and preview use the same analyzer and require the assembled contract behavior.

| Tasks | Prerequisites |
|---|---|
| T001, T002 | None |
| T003, T004 | T001, T002 |
| T005 | T003, T004 |
| T006 | T005 |
| T007, T008 | T006 |
| T009 | T007, T008 |
| T010, T011 | T009 |
| T012 | T010, T011 |
| T013, T014 | T012 |
| T015, T016 | T013, T014 |
| T017 | T015, T016 |
| T018 | T017 |
| T019, T020 | T018 |
| T021 | T019, T020 |
| T022, T023 | T021 |
| T024 | T022, T023 |
| T025, T026 | T024 |
| T027, T028 | T025, T026 |
| T029 | T027, T028 |
| T030 | T029 |
| T031 | T030 |
| T032 | T031 |

### Requirement and Acceptance Coverage

| Scope | Requirements and tasks | Validation |
|---|---|---|
| Foundation | FR-001, FR-002, FR-003, FR-013: T003-T006 | Compatible envelope, versioned keys, validated settings |
| US1 | FR-003 through FR-006, FR-010, FR-011, FR-012: T007-T012 | SC-001 and SC-002 |
| US2 | FR-003, FR-007, FR-010, FR-011, FR-012: T013-T018 | SC-002 and SC-003 |
| US3 | FR-008, FR-009, FR-010, FR-011, FR-013: T019-T024 | SC-002 and SC-003 |
| US4 | FR-001, FR-002, FR-010 through FR-015: T025-T029 | SC-001, SC-002 and SC-004 |
| Across stories | FR-016: schema and contract tests in T003, T004, T007, T008, T013, T014, T019, T020, T025 and T026; delivery and operating verification in T030-T032 | SC-001 through SC-005 |

### Parallel Execution Examples

- **Setup and foundation**: T001 (package) and T002 (fixtures) can run together. T003 (settings tests) and T004 (event tests) work in separate files. T006 uses the common dimension types delivered by T005.
- **US1**: T007 (settings tests) and T008 (state and threshold tests) can run together. After T009, T010 (state) and T011 (pure comparisons) work against the same documented scalar contract in distinct files before T012 connects them.
- **US2**: T013 (settings tests) and T014 (novelty tests) can run together. T015 (settings) and T016 (signature state) are independent; join them at T017.
- **US3**: T019 (validation tests) and T020 (detector tests) can run together. T022 (aggregate state) and T023 (pure comparisons) can proceed independently after T021, then T024 integrates them.
- **US4**: T025 (CLI/fake transport tests) and T026 (Kafka tests) can run together. T027 (atomic state and diagnostics) and T028 (CLI wiring) edit separate files against the existing analyzer interface; connect them at T029.

## Implementation Strategy

### MVP First (User Story 1 Only)

Complete T001-T012 and run the broker-free frequency fixture with other detectors disabled. Demonstrate the 19/20 threshold, a covered zero with a same-scope carrier, baseline warm-up, and unchanged upstream values. Live deployment requires the US4 CLI and delivery wiring.

### Incremental Delivery

1. Add scoped novelty and verify retentions and independent decisions with frequency disabled.
2. Add optional distribution and co-occurrence and verify each in isolation before combined analysis.
3. Add preview and Kafka delivery; compare ordered results, verify failure isolation and replay, and rerun upstream regressions.
4. Record automated, live, and operator validation separately.
