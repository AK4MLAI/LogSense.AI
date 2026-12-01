---
description: "Implementation tasks for Transaction and Request Correlation"
---

# Tasks: Transaction and Request Correlation

**Input**: [Specification](./spec.md), [implementation plan](./plan.md), [research](./research.md), [data model](./data-model.md), [contracts](./contracts/), and [quickstart](./quickstart.md).

**Tests**: FR-016 requires broker-free synthetic tests and dedicated Kafka integration tests. Write each phase's tests first and verify they fail for the intended missing behavior. Do not use production logs.

## Format: `[ID] [P?] [Story] Description`

- `[P]` marks work that can run in parallel with the specified peers once their prerequisites are complete. Do not concurrently edit the same file.
- `[US1]`, `[US2]`, and `[US3]` map to the stories in the specification.

## Path Conventions

Paths in task descriptions are relative to the repository root. Add the stage to the existing Python package; reuse the current dependencies, test layout, and shared stream components.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the stage namespace and synthetic settings without changing existing stages.

- [X] T001 [P] Establish the correlation package namespace in `src/logsense_agent/correlation/__init__.py`.
- [X] T002 [P] Add the contract's correlation-only pilot configuration to `tests/fixtures/correlation/correlation.yaml`: deployment scope, trimmed request and transaction identifiers, workflow time rule, explicit bounds, and no live secrets or credentials.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Implement the validated settings, additive event interface, and reusable bounded state needed by all stories.

- [X] T003 [P] Add configuration contract tests in `tests/unit/test_correlation_config.py` for disabled defaults, explicit enabled settings, invalid paths/types/priorities/limits, unsupported rules, preview isolation from live credentials, and overlapping topics.
- [X] T004 [P] Add event contract tests in `tests/unit/test_correlation_runtime.py` and validate result variants against `specs/006-transaction-request-correlation/contracts/correlation.v1.schema.json`. Verify precise decoded values, optional upstream enrichments, correlation collisions, unsupported envelopes, and present, empty, and absent keys.
- [X] T005 [P] Implement typed correlation settings and startup validation in `src/logsense_agent/correlation/config.py` following `specs/006-transaction-request-correlation/contracts/correlation-config.md`. Reuse `src/logsense_agent/stream_config.py` for live defaults and validation, with broker-free settings and no secret resolution for preview.
- [X] T006 [P] Implement stage-specific decode and the versioned result, observation, and evidence types in `src/logsense_agent/correlation/events.py`. Reuse `src/logsense_agent/event_codec.py` for additive encoding, envelope validation, and exact key preservation; enforce optional enrichment object shapes without discarding unknown versions.
- [X] T007 Define run-local scopes, group references, membership summaries, and scoped posting lists with first-witness provenance in `src/logsense_agent/correlation/state.py`. Provide a read-only candidate view and a staged update interface, and keep decision-bearing postings separate from display summaries.

**Checkpoint**: Configuration and envelope contract tests pass. Rule code can use scoped lookups and plan updates without touching raw event history.

## Phase 3: User Story 1 - Follow an operation across services (Priority: P1) - MVP

**Goal**: Confirm an explicit operation link across services, with evidence a reader can trace.

**Independent Test**: Using fresh state, preview a trimmed request ID from two services in one deployment and then in another scope. Run separate synthetic fixtures for unconfigured fields, partial composite keys, and supported versus wrong-trace parent-child links.

### Tests for User Story 1

- [X] T008 [P] [US1] Add labeled synthetic cases in `tests/unit/test_correlation_analysis.py` for cross-service exact matches, scope isolation, normalization provenance, source selectors, invalid or unconfigured fields, co-observed composite components, and same-trace parent witnesses. Assert that an incompatible trace or unresolved parent does not establish a span link (SC-002).
- [X] T009 [P] [US1] Create the first three ordered preview records in `tests/fixtures/correlation/samples.ndjson`: a request opening a group, a matching request from another service, and the same ID in a different deployment. Preserve distinct original event IDs and upstream enrichment.

### Implementation for User Story 1

- [X] T010 [P] [US1] Resolve mapped observation scope, source fields, normalized identifiers, and event or ingestion time in `src/logsense_agent/correlation/events.py`. Check supported upstream evidence versions, refuse implicit or disputed values, and retain ordered provenance and safe evidence issues.
- [X] T011 [P] [US1] Implement read-only exact, composite, and parent-child key construction, lookup, and opening-rule selection in `src/logsense_agent/correlation/rules.py`. Require same-event composite witnesses and compatible trace and scope; expose the actual parent evidence even when a trace rule ranks first.
- [X] T012 [P] [US1] Implement scope progress, lateness, expiration before lookup, deterministic eviction, and admission planning in `src/logsense_agent/correlation/state.py`. Enforce scope, group, identifier, and reference limits; refuse overflowing postings instead of truncating candidate lookup, maintain history loss and time bounds, and apply each validated transition once.
- [X] T013 [US1] Compose observations, strong rules, state transitions, and result building in `src/logsense_agent/correlation/analyzer.py`. Create initial groups only via eligible opening rules, confirm supported members, emit explicit no-evidence and incomplete results, and leave competing candidates unassigned in the MVP.
- [X] T014 [US1] Expose broker-free preview in `src/logsense_agent/correlation/cli.py` through `src/logsense_agent/stream_runtime.py` and register `logsense-correlate` in `pyproject.toml`. Verify the installed preview against the three-record fixture and validate its added results.

**Checkpoint**: Preview demonstrates opening, confirmed cross-service membership, and scope isolation. Strong-rule fixtures prove exact, composite, and parent-child decisions without live Kafka or probable matching.

## Phase 4: User Story 2 - Distinguish a match from missing or conflicting evidence (Priority: P1)

**Goal**: Separate confirmed membership, probable references, unresolved conflicts, and missing evidence.

**Independent Test**: Seed two groups through a synthetic ordered fixture. Verify default ambiguity, explicit precedence with one eligible winner, unresolved parent versus absent evidence, and a workflow-qualified candidate at 4:59 but not at 5:00. No live broker is needed.

### Tests for User Story 2

- [X] T015 [P] [US2] Add tests in `tests/unit/test_correlation_analysis.py` for conflicting same-type mappings, ambiguous groups, explicit precedence, top-rule ties and hard trace disqualification, no copying of losing aliases, unresolved parent without retroactive updates, and time boundaries. Verify no membership or retention refresh for probable references, no time-only match, and no false uniqueness when result evidence is capped (SC-002, SC-003).
- [X] T016 [P] [US2] Extend `tests/fixtures/correlation/samples.ndjson` to the seven-record sequence in `specs/006-transaction-request-correlation/quickstart.md` with a separate transaction, a probable workflow reference, a conflicting request/transaction pair, and an uncorrelated event.

### Implementation for User Story 2

- [X] T017 [P] [US2] Implement the read-only conflict policy and time-bounded candidate selection in `src/logsense_agent/correlation/rules.py`. Resolve all relevant postings before ranking, preserve hard scope/trace guards and same-type disputes, require one eligible top rule match for explicit resolution, and use the exclusive time bound only after strong conflicts are ruled out.
- [X] T018 [P] [US2] Implement deterministic evidence ordering, conflict provenance, group relations, time condition, omitted-evidence accounting, and privacy-safe output in `src/logsense_agent/correlation/events.py`. Preserve the deciding evidence and the applicable rejected or parent evidence within the configured limit.
- [X] T019 [US2] Wire conflict and probable decisions through `src/logsense_agent/correlation/analyzer.py`. Keep qualified references out of membership and retention, never merge groups or admit losing keys, retain unresolved parent and missing-evidence dispositions, and emit only the current event without correcting prior outputs.

**Checkpoint**: The seven-record preview and the independent conflict and timing suites pass. Ambiguity is visible, and proximity alone never establishes a group or link.

## Phase 5: User Story 3 - Preserve the event stream and recover from failures (Priority: P2)

**Goal**: Preserve all valid events through live delivery, make state limits visible, and keep unresolved input replayable.

**Independent Test**: Use only exact correlation rules and small limits. Drive before/at expiry, at/beyond allowed lateness, capacity, and restart boundaries. Inject output failure and recover with the original ID and key. Compare three fresh ordered runs and verify the same preservation guarantees with a dedicated broker.

### Tests for User Story 3

- [X] T020 [P] [US3] Add lifecycle and rollback tests in `tests/unit/test_correlation_analysis.py`: timestamps and fallback, exact expiry and lateness boundaries, out-of-order time bounds, progress without identifiers, deterministic eviction, restart and reopened references, scope/identifier/evidence bounds, surviving witness lookups, and safe rule or state failure without partial updates (SC-003).
- [X] T021 [P] [US3] Add command and fake-transport tests in `tests/unit/test_correlation_runtime.py` for disabled forwarding with unchanged state, invalid configuration before consumption, sanitized diagnostics, skip and restricted quarantine, retry of the same encoded result, checkpoint only after confirmed disposition, and unresolved work on stop or failed output or quarantine (SC-004).
- [X] T022 [P] [US3] Add dedicated-broker tests in `tests/integration/test_correlation_kafka.py` for configured topics, cross-service output, and preview/live parity on ordered input. Verify preservation across at least 1,000 valid inputs including non-matches, conflicts, late input, and disabled runs, plus skip, quarantine, replay after unconfirmed publication, and restart (SC-001, SC-004).

### Implementation for User Story 3

- [X] T023 [US3] Guard state transition application and expected recoverable state errors in `src/logsense_agent/correlation/state.py`; commit validated group, index, and lifecycle changes together, leave a failed transition without partial mutation, and expose safe capacity and lifecycle counters.
- [X] T024 [US3] Handle rule and state failures and report safe analysis details in `src/logsense_agent/correlation/analyzer.py`. Emit `not_analyzed` only when safe to forward, otherwise surface an unresolved failure; distinguish statuses, conflicts, evaluation failures, and lost history without logging identifiers or raw content.
- [X] T025 [US3] Wire `run`, live settings, Kafka transport, and bounded stop in `src/logsense_agent/correlation/cli.py`, reusing `src/logsense_agent/stream_runtime.py` and `src/logsense_agent/identity/transport.py` for acknowledgement, retries, checkpointing, and quarantine. Preserve keys and reuse the result within one delivery attempt; distinguish final publication failures from checkpoint failures.

**Checkpoint**: The exact-only recovery fixture works independently of probable association. State-loss and failure diagnostics are explicit, and the live tests confirm forwarding and recovery without changing upstream behavior.

## Phase 6: Polish & Cross-Cutting Concerns

- [X] T026 [P] Document run and preview, mappings, scope and precedence, statuses and evidence, retention and eviction, restart, delivery recovery, and privacy limits in `README.md`. Link the Epic 6 quickstart and explain why correlation is not a causal claim (FR-016).
- [X] T027 [P] Run and record the broker-free and dedicated Kafka suites, previous-stage regressions, three ordered previews, seven-record live parity, and preservation of at least 1,000 valid events in `specs/006-transaction-request-correlation/quickstart.md`. Verify SC-001 through SC-004; do not treat skipped tests as passed.
- [X] T028 Run the SC-005 handoff with two first-time operators following `specs/006-transaction-request-correlation/quickstart.md`. Record actual timed, unassisted outcomes or explicitly mark SC-005 unverified if operators are unavailable.

## Dependencies & Execution Order

### Phase Dependencies

```text
Setup -> Foundation -> US1 (preview MVP) -> US2 (uncertainty) -> US3 (live/recovery) -> Polish
```

### User Story Dependencies

- **US1 (P1)** depends on the shared settings, event, and state foundation. Its preview and tests do not depend on other stories.
- **US2 (P1)** extends US1's exact/composite/span evaluation and uses it to seed groups. Its independent fixture verifies uncertainty without live delivery.
- **US3 (P2)** uses US1's exact correlation and shared delivery for its independent recovery test. Integrate US2 first on the main implementation path because both change the analyzer and the live parity fixture exercises all result classes.

### Within Each Phase

- **Setup and foundation**: T001 and T002 in parallel; T003 and T004 in parallel after setup. Run the red contract tests, then T005 and T006 in parallel. T007 follows the settings and event types.
- **US1**: T008 and T009 in parallel. After tests and foundation, T010, T011, and T012 can proceed on separate files using the agreed observation and state interfaces. T013 needs all three; T014 needs T013 and the preview fixture.
- **US2**: T015 and T016 in parallel after US1. After the red tests, T017 and T018 in parallel; T019 needs both and the expanded fixture.
- **US3**: T020, T021, and T022 in parallel after US2. After the red tests, apply T023, then T024, then T025 before running the integrated suites.
- **Polish**: T026 and T027 in parallel after live and recovery tests pass. T028 follows both; it uses the updated operating instructions and adds results to the same quickstart as T027.

## Parallel Examples

| Story | Parallel work after its dependencies are ready |
|---|---|
| US1 | T008 tests the strong rules while T009 prepares the short preview fixture. Once the tests exist, T010 handles mapping, T011 handles read-only matching, and T012 handles lifecycle planning. |
| US2 | T015 exercises uncertainty in synthetic tests while T016 extends the fixture. Then T017 develops candidate selection while T018 develops the result evidence. |
| US3 | T020 tests lifecycle and atomicity, T021 tests the command and fake transport, and T022 writes the dedicated Kafka coverage in separate files. |

## Implementation Strategy

### MVP First (User Story 1 Only)

Complete setup, foundation, and US1. Demonstrate the scope-safe cross-service match through ordered preview with no live broker. Do not present this checkpoint as the complete Epic 6 release.

### Incremental Delivery

1. Deliver the independently tested US1 preview.
2. Add US2 confidence distinctions, time boundaries, and evidence without weakening confirmed membership.
3. Add US3 live delivery, recovery, and diagnostics. Verify cross-story acceptance and previous-stage regressions before release.

### Parallel Team Strategy

Split test, fixture, rule, state, and event work at the boundaries above. Keep analyzer assembly serial and run the independent tests at each checkpoint.

## Notes

| Traceability | Tasks |
|---|---|
| FR-001, FR-002: additive event and stream contracts | T004, T006, T014, T021, T022, T025 |
| FR-003 through FR-005: mapping, scope, and strong links | T003, T005, T008, T010, T011, T013 |
| FR-006 through FR-010: time, uncertainty, and evidence | T008, T010 through T013, T015, T017 through T020 |
| FR-011 and FR-012: bounded state and lifecycle | T007, T012, T015, T018, T020, T023 |
| FR-013 through FR-015: configuration, recovery, and diagnostics | T003, T005, T021 through T025 |
| FR-016 and SC-001 through SC-005: automated validation and operating guidance | T008, T015, T020 through T022, T026 through T028 |
