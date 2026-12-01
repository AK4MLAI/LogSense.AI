---
description: "Implementation tasks for Root-Cause and Recoverability Analysis"
---

# Tasks: Root-Cause and Recoverability Analysis

**Input**: [Specification](./spec.md), [plan](./plan.md), [research](./research.md), [data model](./data-model.md), [contracts](./contracts/), and [quickstart](./quickstart.md).

**Tests**: FR-016 requires broker-free synthetic tests and dedicated Kafka integration. Write each phase's tests first and verify they fail for the intended missing behavior. No production logs or external inference services.

## Format: `[ID] [P?] [Story] Description`

- `[P]` marks tasks that may run together after the listed prerequisites are done. Do not assign tasks that edit the same file concurrently.
- `[US1]`, `[US2]`, and `[US3]` trace to the specification.

## Path Conventions

Task paths are relative to the repository root. Use the existing Python 3.13+ package, dependencies, and test harness. Do not add a separate transport, state service, or inference dependency.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the stage namespace and synthetic settings without changing existing stages.

- [X] T001 [P] Create the Epic 7 package namespace in `src/logsense_agent/root_cause/__init__.py`.
- [X] T002 [P] Add the example pack from `specs/007-root-cause-recoverability/contracts/analysis-config.md` to `tests/fixtures/root_cause/analysis.yaml`: explicit operation and bounds, candidate/contributor/symptom rules, completion/retry/terminal/active indicators, and no Kafka credentials.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Supply one validated configuration, event boundary, bounded state model, and shared evaluator behavior for all stories.

- [X] T003 [P] Add configuration contract tests in `tests/unit/test_root_cause_config.py` for disabled and enabled settings, invalid and overlapping destinations, unresolved preview credentials, typed facts and operators, unsupported extraction and paths, rule/pack and clause uniqueness, invalid relationship shapes or supersession targets, and per-limit and combined capacity bounds.
- [X] T004 [P] Add envelope and result contract tests in `tests/unit/test_root_cause_runtime.py` against `specs/007-root-cause-recoverability/contracts/root-cause-analysis.v1.schema.json`. Verify precise decoded values, unknown or malformed optional enrichments, base envelope rejection, an existing Epic 7 result collision, present/empty/absent keys, and no state change on disabled or unassigned input.
- [X] T005 [P] Add shared state and evidence tests in `tests/unit/test_root_cause_analysis.py` for eligible Epic 6 status/relation pairs, unresolved and explicitly resolved conflicts, version-gated facts, caller-visible retained snapshots, refusal at event/fact capacity, and three-valued predicates with a bounded work budget.
- [X] T006 [P] Implement immutable analysis settings and strict startup validation in `src/logsense_agent/root_cause/config.py` per `specs/007-root-cause-recoverability/contracts/analysis-config.md`. Reuse `src/logsense_agent/stream_config.py` with Epic 7 defaults; validate packs, configured bounds, facts, clauses and indicators, and keep preview free of credential or trust-file resolution.
- [X] T007 [P] Implement Epic 7 base-envelope decode, membership and typed observation/provenance/result shapes in `src/logsense_agent/root_cause/events.py`. Reuse precise encoding and keys from `src/logsense_agent/event_codec.py` with an opt-in base-only decode; leave earlier stages' validation unchanged. Accept only usable opening/confirmed assignments, and carry the resolved upstream conflict qualification without copying private values.
- [X] T008 [P] Implement staged observation and ingestion-time progress in `src/logsense_agent/root_cause/state.py` per `specs/007-root-cause-recoverability/data-model.md`. Enforce strict lateness and fixed lifetime boundaries, expire before deterministic eviction, deduplicate event IDs, track gaps with bounded distinct count positions and opener evidence, and refuse overflowing observations without losing retained evidence. Provide a read-only proposed view and atomic commit of observation, progress, and lifecycle changes.
- [X] T009 [P] Implement shared read-only typed predicates and comparison accounting in `src/logsense_agent/root_cause/rules.py`. Distinguish true, false and undetermined, require a valid strictly earlier application timestamp when testing order, and stop incomplete searches at the work limit without treating a partial search as a no-match.
- [X] T010 Implement shared fact extraction in `src/logsense_agent/root_cause/events.py` and the observation-to-snapshot coordination in `src/logsense_agent/root_cause/analyzer.py`. Reuse `src/logsense_agent/event_evidence.py` for supported upstream evidence; map approved typed fields and bounded opt-in RE2 captures, qualify gaps, and reject pattern carriers as proxy witnesses. Resolve the configured operation without using missing values as equality, expose the same proposed observation view to independent evaluators, and commit it once after building a valid bounded snapshot. Forward disabled or unassigned input explicitly without evaluating or mutating group history.

**Checkpoint**: Shared contract, state and evidence tests pass. Both evaluators can use the typed state view without retaining raw events.

## Phase 3: User Story 1 - Investigate likely causes without mistaking them for facts (Priority: P1) - MVP

**Goal**: Publish distinct, traceable candidate causes, contributors, and symptoms without claiming confirmed causality.

**Independent Test**: Disable recovery and replay two synthetic operations through preview. Check separately typed findings, cause/support traceability, a competing hypothesis and later contradiction, scope isolation, unchanged earlier outputs, and no finding from time order or a probable reference alone (SC-002).

### Tests for User Story 1

- [X] T011 [P] [US1] Add finding and relationship cases in `tests/unit/test_root_cause_analysis.py`: labeled candidate/contributor/symptom decisions, multiple subjects and hypotheses, contradiction qualification or downgrade, missing versus non-matching evidence, recognized upstream parent/dependency relationships, pattern provenance, duplicate witnesses, and rejection of time-only, unassigned, or cross-group support.
- [X] T012 [P] [US1] Add a broker-free finding output contract test in `tests/unit/test_root_cause_runtime.py` using `specs/007-root-cause-recoverability/contracts/root-cause-analysis.v1.schema.json`. Check support and contradiction provenance, correct scope and rule IDs, named strength only for hypotheses, immutable previous results, visible omission, and no copied private data.
- [X] T013 [P] [US1] Add the synthetic cause-analysis sequence to `tests/fixtures/root_cause/samples.ndjson`: a timeout opening a group, two distinct retries, an unrelated completion, a linked operation failure, and an ambiguous event. Preserve distinct source IDs and proper Epic 6 count/relationship evidence.

### Implementation for User Story 1

- [X] T014 [P] [US1] Evaluate configured anchor/related clauses and supported non-time relationships in `src/logsense_agent/root_cause/rules.py`. Enforce same-group and optional operation scope, aggregate by rule/type/subject, deduplicate source witnesses, retain opposing evidence, and apply named strength and qualification without counting missing evidence as support.
- [X] T015 [P] [US1] Build finding and evidence references in `src/logsense_agent/root_cause/events.py` per `specs/007-root-cause-recoverability/contracts/root-cause-event.md`. Include source and configured relationship provenance without source values; sort deterministically and admit only whole explainable findings to the output budget.
- [X] T016 [US1] Connect cause findings to snapshots in `src/logsense_agent/root_cause/analyzer.py`: distinguish `analyzed`, `no_findings`, and `insufficient_evidence`, report limits separately from a no-match, and publish no corrections or extra records. Exercise this MVP with `recovery.enabled: false` and verify `not_assessed/disabled`.
- [X] T017 [US1] Expose `logsense-root-cause preview` in `src/logsense_agent/root_cause/cli.py`, reuse `src/logsense_agent/stream_runtime.py`, and register the entry point in `pyproject.toml`. Verify synthetic preview with recovery disabled, empty startup state, valid output on stdout, and sanitized failures on stderr.

**Checkpoint**: The SC-002 fixture passes with recovery disabled. An operator can trace each finding to its observed and configured evidence without Kafka.

## Phase 4: User Story 2 - Tell whether the affected operation recovered (Priority: P1)

**Goal**: Report independent recovery outcomes tied to the input event's operation.

**Independent Test**: Run indicator-only synthetic settings with no cause rules. For the same initial failure compare qualifying recovery, unrelated success, positive in-progress evidence, terminal failure, silence, unresolved conflict, and explicitly disabled or inapplicable assessment (SC-003).

### Tests for User Story 2

- [X] T018 [P] [US2] Add indicator-only cases in `tests/unit/test_root_cause_analysis.py` for both operation modes, isolation within the same group and across groups, active and terminal indicators, conflicts, qualifying supersession, tied or missing application times, known history gaps, and no inference from silence or expiry.
- [X] T019 [P] [US2] Add recovery result contract tests in `tests/unit/test_root_cause_runtime.py` against `specs/007-root-cause-recoverability/contracts/root-cause-analysis.v1.schema.json`: one assessment on every snapshot, both sides of conflict and supersession, no confident result without minimum proof, distinct disabled/inapplicable/missing reasons, and no requirement for cause findings.
- [X] T020 [P] [US2] Add the strictly later successful retry before the ambiguous event in `tests/fixtures/root_cause/samples.ndjson` to complete the ordered seven-record sequence in `specs/007-root-cause-recoverability/quickstart.md`.

### Implementation for User Story 2

- [X] T021 [P] [US2] Evaluate configured carrier applicability and bounded operation indicators in `src/logsense_agent/root_cause/rules.py`. Supersede only named earlier failures using usable strict application order; preserve unresolved conflict, require positive active evidence for ongoing, and report unknown on decision-relevant gaps without executing remediation.
- [X] T022 [P] [US2] Encode recovery statuses, reasons, and indicator evidence in `src/logsense_agent/root_cause/events.py` per `specs/007-root-cause-recoverability/contracts/root-cause-event.md`. Require deciding provenance for successful, failed and ongoing states and both sides of conflicts or supersessions; separate disabled, inapplicable, and no-evidence cases.
- [X] T023 [US2] Integrate the independent assessment in `src/logsense_agent/root_cause/analyzer.py`, reserving the minimum recovery proof before admitting complete findings. Do not hide a conflict by truncating evidence or rank it away. Verify the indicator-only fixture and the seven-record preview with findings and recovery enabled.

**Checkpoint**: Every SC-003 case works without cause rules, and the combined preview shows that cause status and recovery can differ.

## Phase 5: User Story 3 - Operate a predictable, non-disruptive analysis stage (Priority: P2)

**Goal**: Preserve valid events through bounded analysis and replay-safe delivery, with visible limits and failures.

**Independent Test**: Use synthetic events and small limits with a single configured indicator or injected evaluator. Exercise exactly at and past the lateness/expiry cutoffs, capacity, restart and atomic rollback. Inject publication failure, confirm no checkpoint passes it, and replay with the original ID and key. Compare three fresh runs and verify the same preservation and replay guarantees on dedicated Kafka (SC-001, SC-004, SC-005).

### Tests for User Story 3

- [X] T024 [P] [US3] Add coordinator lifecycle and rollback tests in `tests/unit/test_root_cause_analysis.py`. Check 10:04:00 and 10:03:59 at 10:05 with 60 seconds allowed lateness, five-minute expiry before eviction, tied eviction recency, duplicate/count gaps and restart, event/fact/output/work cap stress, and injected rule/state failures that leave progress and unrelated windows intact.
- [X] T025 [P] [US3] Add CLI and fault-injecting transport tests in `tests/unit/test_root_cause_runtime.py` against `specs/007-root-cause-recoverability/contracts/cli-delivery.md`. Check invalid config before receive, disabled forwarding, sanitized reports, skip/quarantine, same-payload/key retry without re-evaluation, ownership/checkpoint gates, and unresolved output/quarantine or bounded stop.
- [X] T026 [P] [US3] Add dedicated-broker acceptance in `tests/integration/test_root_cause_kafka.py`. Check default and configured topics, one-partition preview parity, both invalid-input policies, recovery of unconfirmed delivery and fresh state after restart, and at least 1,000 supported events with all original values, IDs and keys intact, exactly one addition each, and evidence-missing, ambiguous, late and disabled cases.

### Implementation for User Story 3

- [X] T027 [US3] Finalize fault handling and report counters in `src/logsense_agent/root_cause/analyzer.py`. Apply a validated transition once; recoverable rule/state failures emit explicit results without partial mutation, and unrecoverable failures stop without a checkpoint. Distinguish retained evidence, evaluation, outcomes, lifecycle limits, lateness and safe failure categories without native exception text or sensitive values.
- [X] T028 [US3] Wire `run`, live configuration, reports, and bounded stop in `src/logsense_agent/root_cause/cli.py`. Reuse `src/logsense_agent/stream_runtime.py` and `src/logsense_agent/identity/transport.py` for confirmed publication, exact-result retry, protected invalid-input disposition, and ownership-aware checkpoints. Report output versus checkpoint failures separately; keep preview isolated from live operations.

**Checkpoint**: Small-limit and fault-injection fixtures preserve valid inputs and explain missing history; the dedicated live suite verifies replay and forwarding with prior stage behavior unchanged.

## Phase 6: Polish & Cross-Cutting Concerns

- [X] T029 [P] Document installation, preview/run, safe rule and operation mappings, hypotheses and recovery interpretation, limits, expiry, eviction, lateness, restart, and delivery recovery in `README.md`. Link `specs/007-root-cause-recoverability/quickstart.md` and explain the no-remediation boundary.
- [X] T030 [P] Run broker-free and dedicated Kafka tests, earlier-stage regressions, and three ordered previews; record reproducibility, live parity, 1,000-event preservation, and recovery results for SC-001 through SC-005 in `specs/007-root-cause-recoverability/quickstart.md`. Skips are not passes; record unavailable checks explicitly.
- [ ] T031 Run the SC-006 independent 15-minute handoff with two first-time operators using `README.md` and `specs/007-root-cause-recoverability/quickstart.md`. Record actual unassisted outcomes in the quickstart; if operators are unavailable, record that the criterion remains unverified.

## Dependencies & Execution Order

### Phase Dependencies

```text
Setup -> Foundation -> US1 (broker-free MVP) -> US2 (recovery) -> US3 (live and lifecycle) -> Polish
```

### User Story Dependencies

- **US1 (P1)** uses the shared event, config and state foundation. Its preview requires neither recovery rules nor Kafka.
- **US2 (P1)** uses the same foundation and preview shell. Execute after US1 in this worktree to avoid concurrent edits to the evaluator, snapshot and fixture. Its indicator tests do not depend on any cause rule or cause finding.
- **US3 (P2)** uses the shared contracts and builds the live path on the preview shell. Test operational failures independently with a single indicator or an injected decision. Run after US1 and US2 in this worktree because integration also checks complete preview parity.

### Within Each Phase

| Tasks | Prerequisites |
|---|---|
| T001-T002 | None |
| T003-T005 | T001-T002 |
| T006-T007 | T003-T005 written and checked red |
| T008-T009 | T006-T007 |
| T010 | T008-T009 |
| T011-T013 | T010 and the foundation checkpoint |
| T014-T015 | T011-T013; verify the story tests are red |
| T016 | T014-T015 |
| T017 | T016 |
| T018-T020 | T017 and the US1 checkpoint |
| T021-T022 | T018-T020; verify the story tests are red |
| T023 | T021-T022 |
| T024-T026 | T023 and the US2 checkpoint |
| T027 | T024-T026; verify the story tests are red |
| T028 | T027 |
| T029-T030 | T028 and the US3 checkpoint |
| T031 | T029-T030 |

### Parallel Opportunities

- Foundation: config, runtime and analysis tests (T003/T004/T005); then config and event boundaries (T006/T007); then state and shared predicates (T008/T009).
- Story test batches use separate analysis/runtime files and a fixture or dedicated integration file. Cause and recovery phases each pair pure evaluation with serialization once their tests are written. Do not run cause and recovery edits to the same files at the same time.
- Final operator documentation (T029) and automated acceptance evidence (T030) can proceed independently. T031 uses both and shares its output file with T030.

## Parallel Examples

| Story | Parallel after prerequisites |
|---|---|
| US1 | T011 causal cases in `tests/unit/test_root_cause_analysis.py`, T012 output contract in `tests/unit/test_root_cause_runtime.py`, and T013 records in `tests/fixtures/root_cause/samples.ndjson`. Then T014 and T015. |
| US2 | T018 operation indicators in `tests/unit/test_root_cause_analysis.py`, T019 wire variants in `tests/unit/test_root_cause_runtime.py`, and T020 retry record in `tests/fixtures/root_cause/samples.ndjson`. Then T021 and T022. |
| US3 | T024 bounded-state integration in `tests/unit/test_root_cause_analysis.py`, T025 fake transport in `tests/unit/test_root_cause_runtime.py`, and T026 live Kafka in `tests/integration/test_root_cause_kafka.py`. |

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete setup and foundation, and verify shared contracts.
2. Deliver US1 with recovery disabled and demonstrate the broker-free finding fixture.
3. Stop at the US1 checkpoint. Do not claim recovery or live acceptance for the preview MVP.

### Incremental Delivery

1. Add US2 and verify indicator-only behavior, then run combined preview.
2. Add US3 and confirm stream preservation, limits, failure isolation and replay on dedicated Kafka.
3. Finish the operating instructions and record automated and timed operator results separately.

### Parallel Team Strategy

Work in the `[P]` batches. Agree the shared typed observation and result shapes before splitting evaluator and encoder work. Integrate changes to the common analyzer and live command in task order.

## Requirements Traceability

| Coverage | Tasks |
|---|---|
| FR-001, FR-002: additive event and delivery | T004, T007, T025-T028 |
| FR-003, FR-004: group/operation scope and provenance | T005, T007-T012, T018 |
| FR-005, FR-006, FR-007: configuration, explainable findings and strength | T002-T003, T006, T011-T016 |
| FR-008, FR-009: separate recovery and uncertainty | T018-T023 |
| FR-010: status and immutable snapshots | T004, T012, T015-T016, T019, T023, T027 |
| FR-011, FR-012: bounds, lifecycle and partial history | T003, T005-T010, T015, T023-T024, T027 |
| FR-013, FR-014, FR-015: validation, reliability and diagnostics | T003, T006, T017, T024-T028 |
| FR-016: determinism, automated tests and operating instructions | T005, T011-T012, T018-T019, T024-T026, T029-T031 |
| SC-001, SC-004, SC-005: preservation, repeatability and replay | T024-T026, T030 |
| SC-002, SC-003: correct scope, cause and recovery decisions | T011-T012, T018-T019, T030 |
| SC-006: two timed operator checks | T029, T031 |

## Notes

- Keep all fixture data synthetic. Store only bounded references and approved derived facts; never log source payloads, private keys/identifiers, or native exception contents.
- Run the smallest relevant test set at each checkpoint. Full regressions and dedicated Kafka come after live integration; report missing manual observations rather than treating automated tests as a substitute.
