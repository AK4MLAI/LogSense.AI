---
description: "Implementation tasks for Epic 4 noise and repetition analysis"
---

# Tasks: LogSense Agent Noise and Repetition Analysis

**Input**: [Implementation plan](./plan.md), [feature spec](./spec.md), [research](./research.md), [data model](./data-model.md), [contracts](./contracts), and [quickstart](./quickstart.md).

**Tests**: FR-016 requires broker-free unit and contract coverage, dedicated Kafka integration coverage, and a separate operator exercise for SC-005. Write the tests in each phase before the behavior they verify, observe the expected failures, then rerun them after implementation.

**Organization**: Tasks are grouped by user story and use repository-relative paths.

## Format: `[ID] [P?] [Story] Description`

- `[P]` means the task can run with other ready work on different files after its prerequisites are complete.
- `[US1]` through `[US4]` tie a task to one story. Setup, foundation, and polish tasks have no story label.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Prepare the package and synthetic test inputs without changing the existing stages.

- [X] T001 [P] Scaffold `src/logsense_agent/noise/__init__.py` and add `google-re2>=1.1.20251105,<1.2` to `pyproject.toml`; verify Windows x64 CPython 3.13 installs the wheel and imports `re2` with the existing test extra.
- [X] T002 [P] Create broker-free `tests/fixtures/noise/analysis.yaml` and ordered `tests/fixtures/noise/samples.ndjson` per the quickstart; include exact repeats, replacements, different services and components, missing evidence, out-of-order times, and window rollover. Keep input payloads synthetic, with valid upstream UUIDs and timestamps; generate capacity, restart, and high-volume sequences in their respective tests.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Share a lossless input/output boundary and typed base configuration with all stories.

- [X] T003 [P] Add base configuration contract tests in `tests/unit/test_noise_config.py` from `specs/004-noise-repetition-analysis/contracts/analysis-config.md`: defaults and bounds for dimensions, timing, threshold and capacity, duplicate and unknown keys, and default/custom or overlapping Kafka destinations.
- [X] T004 [P] Add event contract tests in `tests/unit/test_noise_analysis.py` using `specs/004-noise-repetition-analysis/contracts/noise-event.md` and `specs/004-noise-repetition-analysis/contracts/noise-analysis.v1.schema.json`. Verify optional object/null/missing sections, unsupported enrichment versions preserved, lossless decoded values including precision and custom fields, rejection of malformed input and a reserved result, and present, empty, and missing keys.
- [X] T005 [P] Implement `src/logsense_agent/noise/events.py` using `src/logsense_agent/event_codec.py` with the `noise_analysis` addition. Validate the optional `semantic` section's outer shape without rejecting incomplete or unknown versions; preserve the upstream envelope, values and key behavior, and surface `noise_analysis_collision` without overwriting.
- [X] T006 [P] Implement typed base settings in `src/logsense_agent/noise/config.py` using the existing YAML loader and `src/logsense_agent/stream_config.py`. Validate dimension names, missing modes, scalar types, timing and state bounds; set topic/group defaults, reject overlapping destinations, and report sanitized setting paths before input is opened. Reuse structural live validation without credential resolution in preview mode.

**Checkpoint**: Base config and codec tests pass; no separate Kafka client or replacement event envelope is introduced.

## Phase 3: User Story 1 - Identify repeated activity without losing the source event (Priority: P1, MVP)

**Goal**: Produce stable group identities and explainable, exact fixed-window metrics without needing a noise policy.

**Independent Test**: Decode and analyze the ordered fixture with no noise policies. Verify exact versus normalized grouping, separate included service and component values, unchanged upstream data, identical IDs across windows, counts and times for seconds 5/25/10, the half-open boundary and late arrival, and explicit unknown or partial results.

### Tests for User Story 1

- [X] T007 [P] [US1] Extend `tests/unit/test_noise_analysis.py` with grouping, normalization, window and state tests: dimension modes and missing markers, no fabricated evidence, deterministic key bytes, unchanged source values, rule order and literal replacement, text and replacement budgets, 5/25/10 yielding count 3 and rate 0.05, next boundary and older-window arrival, invalid time/fallback and future-skew cutoff, threshold, max groups, expiry at the logical cutoff, and empty fresh state. Validate the produced result against the schema.
- [X] T008 [P] [US1] Extend `tests/unit/test_noise_config.py` to reject invalid or duplicate normalization rules, bad syntax, empty-input matching patterns, and oversized rules; verify safe errors omit rejected patterns and validation still runs when analysis is disabled.

### Implementation for User Story 1

- [X] T009 [P] [US1] Implement `src/logsense_agent/noise/normalization.py` with ordered, precompiled RE2 rules, the 1 MiB per-pattern engine budget, at most 16 rules, 16 KiB UTF-8 input/intermediate limits, and at most 256 total replacements. Use literal replacement, reject zero-width runtime matches as a limit, report applied rule IDs only on completion, and never fall back to exact matching if processing fails.
- [X] T010 [P] [US1] Implement `src/logsense_agent/noise/state.py` with integer UTC window math, event/ingestion time selection, one aggregate and one expiry entry per group, exact counts and extrema, and the monotonic ingestion-time watermark. Handle rollover, stale windows, inclusive expiry, and refused admission at capacity without eviction; provide counts, threshold and rounded rate without per-occurrence buffers.
- [X] T011 [P] [US1] Extend `src/logsense_agent/noise/events.py` to extract supported parsed, Identity 1.0, and undisputed Semantic 1.0 evidence; select parsed message or raw text; encode dimension values and missing markers distinctly and compute the versioned SHA-256 group ID. Do not retain or leak dimension values in grouping evidence.
- [X] T012 [P] [US1] Wire normalization loading in `src/logsense_agent/noise/config.py`, validating IDs, patterns and replacement constraints and compiling once before processing. Return actionable setting paths without raw values or native regex messages.
- [X] T013 [US1] Compose codec evidence, normalization, key construction and `state.py` in `src/logsense_agent/noise/analyzer.py`. Emit the versioned repetition block, key/metric availability and time source, confirmed `no_policy_match` when no policy is configured, and the correct overall status; keep the event immutable and expose a broker-free analyzer entry for the fixture.

**Checkpoint**: The repetition core is demonstrable with the fixture and no Kafka or noise policy. Pattern limits produce explicit results and do not erase other usable evidence.

## Phase 4: User Story 2 - Distinguish noise from operationally important repetition (Priority: P1)

**Goal**: Add explicit policy decisions, precedence, failure protections, and evidence without granting suppression.

**Independent Test**: Evaluate a known health-check sequence through observation 100, a repeated failure with and without a specific rule, overlap with an exclusion, an indeterminate higher rule, and a disabled configuration; check policy ID, revision, reason, and classified/unknown/no-match outcomes.

### Tests for User Story 2

- [X] T014 [P] [US2] Add policy configuration contract cases to `tests/unit/test_noise_config.py` for operators, numeric bounds, IDs and revisions, unknown fields, same-tier priority ties, and rejection of `noise` policies without repetition and explicit event evidence.
- [X] T015 [P] [US2] Add policy and composed-result tests to `tests/unit/test_noise_analysis.py` for 99/100 threshold crossing, exact rate comparisons, false predicates versus missing evidence, exclusion precedence and indeterminate candidates, the highest eligible priority, noisy versus review outcomes, failure protection and explicit expected-failure rules, and disabled analysis. Validate each overall status and show that a noise label leaves the event intact.

### Implementation for User Story 2

- [X] T016 [US2] Implement typed policy loading in `src/logsense_agent/noise/config.py` according to `specs/004-noise-repetition-analysis/contracts/analysis-config.md`, including policy/rule limits, supported predicates, priorities per tier, decimal validation, revision and reason constraints, and no default noise policies.
- [X] T017 [US2] Implement `src/logsense_agent/noise/policy.py` with exclusion-first ordering, three-valued AND evaluation, exact rate predicates, and an independent repetition threshold gate for `noise` and `potential_noise`. Protect known failures unless the rule explicitly names them; emit deterministic field and numeric evidence without copying raw values.
- [X] T018 [US2] Integrate the evaluator and disabled-analysis path in `src/logsense_agent/noise/analyzer.py`; keep repetition metrics and noise decisions independent, combine their availability as specified by `specs/004-noise-repetition-analysis/contracts/noise-event.md`, and preserve explicit unknowns without suppressing results.

**Checkpoint**: Policy decisions and repetition metrics are independently verifiable with ordered broker-free inputs.

## Phase 5: User Story 3 - Keep the enriched stream recoverable (Priority: P2)

**Goal**: Publish every valid result and preserve replay eligibility with the shared delivery loop.

**Independent Test**: With mock transport and a dedicated Kafka broker, check defaults and custom delivery, count capacity and restart behavior, both invalid-input policies, recovery with unchanged ID/key, and bounded controlled stop. Prove a retry uses the same payload and does not increase its count.

### Tests for User Story 3

- [X] T019 [P] [US3] Add live-command and fake-transport contract tests in `tests/unit/test_noise_runtime.py` from `specs/004-noise-repetition-analysis/contracts/cli-delivery.md`. Check invalid-config exit, confirmed-disposition checkpoint order, bounded retry with identical payload and one count, source replay as a new observation, and unresolved output or quarantine remaining uncommitted.
- [X] T020 [P] [US3] Add dedicated-broker tests in `tests/integration/test_noise_kafka.py` for default and custom topics/groups, beginning/end baseline and saved progress, retained original IDs and keys, cap and restart, valid outputs of all analysis statuses, all 100 health-check deliveries including the noise label, malformed skip/quarantine, publication and quarantine recovery, and the stop bound. Guard broker access with `LOGSENSE_TEST_BOOTSTRAP`, and isolate or provision the default topics only on the dedicated broker.

### Implementation for User Story 3

- [X] T021 [US3] Wire foreground `run` in `src/logsense_agent/noise/cli.py` and register `logsense-noise` in `pyproject.toml`; reuse `src/logsense_agent/stream_runtime.py` and `src/logsense_agent/identity/transport.py` for the per-partition baseline, ownership, acknowledgements, checkpoints, quarantines, retries, and shutdown. Construct one analyzer per process; enrich once per input attempt and leave earlier stage behavior unchanged.

**Checkpoint**: Confirmed output and disposition control progress; valid `noise`, `partial`, `unknown`, and disabled results remain publishable, including under capacity pressure or other recoverable analysis limits.

## Phase 6: User Story 4 - Preview rules and monitor analysis health (Priority: P2)

**Goal**: Evaluate samples offline and report safe analysis, state, and infrastructure outcomes.

**Independent Test**: Run preview three times with identical inputs and fresh state, compare decisions to equivalent live processing apart from completion timestamps, reject invalid settings before reading input, and inspect diagnostics for separated outcomes and absence of synthetic sensitive markers.

### Tests for User Story 4

- [X] T022 [P] [US4] Extend `tests/unit/test_noise_runtime.py` with preview contract and reporting tests: no Kafka client or secret lookup, ordered valid NDJSON output, sanitized rejected-line reasons and documented exit codes, no processing on invalid config, and separate counters and gauge for analysis, delivery and state. Assert diagnostics omit payload, key, credential and policy reason markers.
- [X] T023 [P] [US4] Extend `tests/integration/test_noise_kafka.py` to compare three local evaluations and equivalent single-partition live output of `tests/fixtures/noise/samples.ndjson`, ignoring only `analyzed_at`. Compare decoded upstream values and validate the analysis block; verify no skipped valid records or polluted consumer progress.

### Implementation for User Story 4

- [X] T024 [P] [US4] Add broker-free `preview` in `src/logsense_agent/noise/cli.py` using the shared `preview_events` helper, the same decoder/analyzer, and fresh state per run; validate before opening input, write only enriched NDJSON to stdout and sanitized diagnostics to stderr, and never create transport or resolve credentials.
- [X] T025 [P] [US4] Add analyzer outcome counters and the active-group gauge in `src/logsense_agent/noise/analyzer.py`; add opt-in reporting at the periodic/final report points in `src/logsense_agent/stream_runtime.py`, distinguishing final unconfirmed publication from checkpoint, consumption, and shutdown failures. Keep existing Identity and Semantic report output unchanged.
- [X] T026 [US4] Connect Epic 4 diagnostics in `src/logsense_agent/noise/cli.py`, exposing received/invalid/quarantined/published, group and noise outcomes, expiry, capacity and normalization limits, other analysis failures and final publication failures via sanitized metrics and fixed reasons. Ensure retries do not count as new observations or emit sensitive event data.

**Checkpoint**: Preview is deterministic and broker-free; operational reports identify degraded analysis or delivery without exposing input evidence.

## Phase 7: Polish & Cross-Cutting Concerns

- [X] T027 Update `README.md` and reconcile `specs/004-noise-repetition-analysis/quickstart.md` with the final CLI, sample configuration, state/restart and replay caveats, normalization limits, and operator validation steps. Link the versioned event, configuration, and delivery contracts.
- [X] T028 Run the broker-free regression suite in `tests/unit/` and dedicated Kafka suite in `tests/integration/`, including Identity and Semantic regressions; execute the automated and live scenarios in `specs/004-noise-repetition-analysis/quickstart.md`. Record actual SC-001 through SC-004 results and any unavailable checks; do not treat skipped integrations as a pass.
- [X] T029 Complete and record the SC-005 operator exercise in `specs/004-noise-repetition-analysis/quickstart.md`: two first-time operators independently explain one repetition count and one noise or exclusion decision in 15 minutes each. If unavailable, record the missing observations and leave SC-005 unverified.

**Verification record**: On Windows x64, 200 broker-free tests and 24 Kafka integration tests passed against a dedicated Kafka 4.4 broker. The installed quickstart preserved all eight fixture events and matched live and preview decisions; the 100th health-check observation was labeled `noise` and all 100 were delivered. The recovery tests confirmed replay after rejected normal and quarantine publication and after interrupted acknowledgement. SC-005 remains unverified because two first-time operators were unavailable.

## Dependencies & Execution Order

**Story completion order**: Setup -> Foundation -> US1 (repetition) -> US2 (policy decisions) -> US3 (live and replay) -> US4 (preview and reporting) -> Polish. US2 consumes US1 metrics; US3's full acceptance includes the classified cases from US2; US4's parity check uses the live stage from US3. Each story can be verified at its checkpoint without implementing later stories.

| Tasks | Prerequisites |
|---|---|
| T001, T002 | None |
| T003, T004 | T001, T002 |
| T005 | T004 |
| T006 | T003 |
| T007, T008 | T005, T006 |
| T009 | T007, T008 |
| T010, T011 | T007, T008 |
| T012 | T009 |
| T013 | T009, T010, T011, T012 |
| T014, T015 | T013 |
| T016 | T014, T015 |
| T017 | T016 |
| T018 | T017 |
| T019, T020 | T018 |
| T021 | T019, T020 |
| T022, T023 | T021 |
| T024 | T022, T023 |
| T025 | T022 |
| T026 | T024, T025 |
| T027 | T026 |
| T028 | T027 |
| T029 | T028 |

### Requirement and Acceptance Coverage

| Scope | Requirements and task coverage | Validation |
|---|---|---|
| Foundation and US1 | FR-002 through FR-007, FR-010: T003-T013 | SC-001 and SC-002 |
| US2 | FR-008, FR-009, FR-010: T014-T018 | SC-003 |
| US3 | FR-001, FR-002, FR-007, FR-011, FR-012: T019-T021 | SC-001, SC-003, and SC-004 |
| US4 | FR-004, FR-013, FR-014, FR-015: T008, T022-T026 | SC-002 and SC-004 |
| Across stories | FR-016: contract tests and acceptance tests in T003, T004, T007, T008, T014, T015, T019, T020, T022 and T023; documentation and validation in T027-T029 | SC-001 through SC-005 |

### Parallel Execution Examples

- **Setup and foundation**: T001 (package/dependency) and T002 (fixtures) can run together. T003 and T004 work in separate test files; their respective implementations T006 and T005 can also proceed independently once their tests are written and fail.
- **US1**: Write T007 (analysis tests) and T008 (configuration tests) concurrently. Then T009 (normalization), T010 (state), and T011 (grouping evidence) can run together; T012 can start once T009 completes.
- **US2**: Run T014 (configuration contract cases) and T015 (analysis/policy cases) together before T016. Policy config, evaluation, and analyzer integration are ordered.
- **US3**: T019 (fake transport and command tests) and T020 (Kafka integration tests) can run concurrently in separate files before T021.
- **US4**: T022 (preview/reporting unit cases) and T023 (broker parity) can run concurrently. Then T024 (CLI preview) and T025 (analyzer/runtime reporting) can run together before T026.

## Implementation Strategy

### MVP First (User Story 1 Only)

Complete T001-T013, then run the broker-free grouping fixture with no noise policies. Demonstrate exact and normalized repetition, counts and timestamps at the window boundary, and preservation of the event. This validates the analysis core; a deployable live pipeline also needs the US3 delivery wiring.

### Incremental Delivery

1. Add US2 and verify that explicit policies, exclusions and unknown evidence do not change the repetition result or suppress an event.
2. Add US3 and validate normal delivery, progress, and replay with a dedicated broker and the prior-stage regression cases.
3. Add US4 and verify broker-free parity, safe diagnostics, and unchanged earlier-stage reporting.
4. Finish operator documentation and record automated, live, and human acceptance results separately.
