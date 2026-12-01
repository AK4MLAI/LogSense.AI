---
description: "Implementation tasks for Operator and Enterprise Capabilities"
---

# Tasks: Operator and Enterprise Capabilities

**Input**: [Implementation plan](./plan.md), [feature spec](./spec.md), [research](./research.md), [data model](./data-model.md), [interface contracts](./contracts/), and [validation quickstart](./quickstart.md).

**Tests**: Required by FR-015. Write the story and contract tests first; verify they fail for the intended missing behavior before implementing it. Use synthetic records, locally signed test identities, controlled clocks, and disposable infrastructure.

**Organization**: Setup and Foundation are shared. Each story defines an independently verifiable increment. No outbound connector, separate upstream result source, web UI, or remediation action is in this release.

## Format: `[ID] [P?] [Story] Description`

- `[P]` marks work that can run alongside the named tasks in the parallel examples once their prerequisites are complete. No parallel pair writes the same file.
- `[US1]` through `[US4]` identify the owning story. `(after ...)` lists direct prerequisites; transitive prerequisites still apply.
- Task paths are relative to the repository root.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Set up the optional operator install and reusable synthetic data without affecting existing stages.

- [X] T001 [P] Add the `operator` extra with compatible FastAPI, Uvicorn, and PyJWT crypto versions in `pyproject.toml`; leave base and existing commands' dependencies unchanged.
- [X] T002 [P] Create `tests/fixtures/operator/final-stream.ndjson` with supported final-stream snapshots across two environments, including pattern/anomaly/novelty, confirmed and probable correlation, candidate with contrary evidence, later recovery, a repeated carrier decision, and non-sensitive markers for omitted raw fields. Cover unsupported and missing material in story-specific test variants.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Establish transport-independent HTTP authorization, safe bootstrap, and durable local database primitives.

- [X] T003 [P] Write foundational trust and protected HTTP contract tests in `tests/unit/test_operator_api.py`: locally pinned signing keys, token type/issuer/audience/time checks and lifetime bounds, no forwarded identity, capability separation, no-store responses, and sanitized failures. (after T001, T002)
- [X] T004 [P] Write database startup and transaction tests in `tests/unit/test_operator_store.py` for the patched SQLite floor, local database settings, independent write ownership, read-only connections, rollback, and busy/deadline behavior. (after T001, T002)
- [X] T005 [P] Define strict deployment bootstrap parsing in `src/logsense_agent/operator/cli.py`: bounded YAML, approved local paths and secret references, TLS, local identity policy, source generation/group, work/disk limits, and finite per-class retention. Reject invalid startup with safe diagnostics. (after T001, T002)
- [X] T006 [P] Implement token verification and explicit capability/data-scope grants in `src/logsense_agent/operator/access.py`: Bearer only, `at+jwt`/`RS256` with pinned `kid`, 15-minute maximum lifetime and 30-second leeway, approved issuer/subject mapping, and deny-by-default unclassified and evidence access. (after T003, T005)
- [X] T007 [P] Implement shared local SQLite primitives in `src/logsense_agent/operator/store.py`: separate projection/control connections, a writer/checkpoint owner per DB, WAL with verified `synchronous=FULL`, schema compatibility checks, bounded readers, and safe storage errors. Enforce the documented patched SQLite floor for live operation. (after T004, T005)
- [X] T008 Implement the common `/v1` routing, per-route authorization, safe request IDs and errors, body/concurrency limits, and no-store handling in `src/logsense_agent/operator/api.py`; disable public framework metadata and prevent token/body/query-value logging. (after T006)
- [X] T009 Register `logsense-operator` in `pyproject.toml` and implement foreground `supervise --bootstrap` hosting in `src/logsense_agent/operator/cli.py`; require verified TLS, default to loopback, and keep bounded intake, query, and admin work off the HTTP event loop. Verify the foundation tests and help/invalid startup without starting an analysis stage. (after T007, T008)

**Checkpoint**: A testable protected host and storage primitives are available. Story endpoints are not reported as ready before their implementations exist.

## Phase 3: User Story 1 - Review a finding and its evidence (Priority: P1, MVP)

**Goal**: Search and review authorized findings without inventing causal certainty or confusing a recovery assessment with a cause.

**Independent Test**: Populate two synthetic scopes and search with a finding-review account. On unchanged data, page through exactly 1,000 distinct authorized matching occurrences once each despite repeated delivery. Verify source qualifiers, separate recovery, later snapshots, and correct evidence links for retained, expired, missing, and restricted targets (SC-001).

### Tests for User Story 1

- [X] T010 [P] [US1] Write projection contract tests in `tests/unit/test_operator_projection.py` for required root data, optional invalid enrichments, upstream semantics and version preservation, stable occurrence identities, qualified correlation, and exact evidence provenance with no raw fields. (after T009)
- [X] T011 [P] [US1] Write storage tests in `tests/unit/test_operator_store.py` for atomic dispositions, duplicate coordinates versus distinct snapshots, ordered/filterable and scope-limited pages, independent expiry, and safe evidence resolution when records arrive out of order. (after T009)
- [X] T012 [P] [US1] Write finding/evidence HTTP contract tests in `tests/unit/test_operator_api.py` for combined filters, tie-break order, cursor binding and expiry, pagination limits, correct detail and HTTP errors, and indistinguishable restricted or unresolvable links. (after T009)
- [X] T013 [P] [US1] Build the first live Kafka test in `tests/integration/test_operator_kafka.py`: use disposable final topics and an independent group, publish the synthetic result corpus, cover restart and replay, and assert no checkpoint before durable save or completed skip/quarantine. (after T009)

### Implementation for User Story 1

- [X] T014 [US1] Implement typed, policy-filtered normalization in `src/logsense_agent/operator/projection.py`, reusing `src/logsense_agent/event_codec.py`. Require a valid base and Root-Cause 1.0; count unusable optional blocks, preserve approved upstream values and immutable timestamps, and create canonical occurrence keys and exact evidence links without storing raw text or deriving new findings. (after T010, T011, T012, T013)
- [X] T015 [US1] Implement the projection schema and atomic write/disposition path in `src/logsense_agent/operator/store.py`: source positions, immutable snapshots, unique occurrence keys, independent evidence/expiry, link provenance, and known coverage gaps. Keep replayed coordinates and equivalent deliveries idempotent while retaining materially different snapshots. (after T014)
- [X] T016 [P] [US1] Implement authorized finding/detail/evidence queries in `src/logsense_agent/operator/store.py`: scope/expiry before pagination, indexed descending keyset, bounded query/lock deadlines, exact safe evidence lookup, and separate missing/expired/unavailable states where authorized. (after T015)
- [X] T017 [P] [US1] Implement one-in-flight result intake in `src/logsense_agent/operator/intake.py`, reusing `src/logsense_agent/stream_config.py` and `src/logsense_agent/identity/transport.py`. Enforce the 4 MiB envelope bound, durable local baseline/disposition before Kafka confirmation, bounded retry and stop, safe skip or restricted confirmed quarantine, and explicit no-silent-reset reconciliation against broker watermarks. (after T015)
- [X] T018 [US1] Implement `/findings`, detail, and evidence routes in `src/logsense_agent/operator/api.py`; enforce the exact-match filter set, bound range to 31 days and pages to 1-200 (default 50), and integrity-bind 15-minute continuation tokens to caller, policy, filter and sort state. Distinguish invalid requests, unavailable storage, and empty results. (after T016)
- [X] T019 [US1] Wire projection, protected query routes, and the separately owned final-stream intake into `src/logsense_agent/operator/cli.py`; start with approved initial retention and ensure the operator never publishes to analysis topics or changes analysis settings. (after T017, T018)
- [X] T020 [US1] Run `tests/unit/test_operator_projection.py`, `tests/unit/test_operator_store.py`, `tests/unit/test_operator_api.py`, and `tests/integration/test_operator_kafka.py` on a dedicated local broker for the live cases. Verify the 1,000-occurrence comparison against the source fixture, preserved uncertainty and recovery, and authorized evidence links (SC-001). (after T019)

**Checkpoint**: The MVP can serve protected, read-only finding and evidence review without status or administrative routes.

## Phase 4: User Story 2 - Diagnose the pipeline without confusing it with application health (Priority: P1)

**Goal**: Show pipeline readiness, measured processing progress, and coverage gaps independently of application findings.

**Independent Test**: Drive startup, healthy idle, application failure, backlog, required dependency loss, and recovery with a controlled status feed. Verify transitions within 15 seconds, a live-but-unready state, safe gap reporting, and uninterrupted upstream output for 1,000 events during operator store/query outages (SC-003).

### Tests for User Story 2

- [X] T021 [P] [US2] Write status and probe contract tests in `tests/unit/test_operator_status.py` with fake component snapshots, dependency and failure states, clock boundaries, counter resets, unsupported versus stale observations, and independent application findings. (after T009)
- [X] T022 [P] [US2] Add the live outage and coverage scenarios to `tests/integration/test_operator_kafka.py`: 1,000 upstream events under operator store/query failure, recovery with known retention gap, and verification that operator failures and diagnostics never interrupt upstream output. (after T020)

### Implementation for User Story 2

- [X] T023 [P] [US2] Implement liveness/readiness states, five-second sampling and 15-second freshness, same-generation rates, offset backlog, safe dependency/failure reasons, and gap representation in `src/logsense_agent/operator/status.py`. Keep stale, unavailable, and unsupported states distinct. (after T021, T022)
- [X] T024 [P] [US2] Adapt trusted stage reports in `src/logsense_agent/stream_runtime.py` and `src/logsense_agent/root_cause/cli.py` using an optional, bounded nonblocking reporting path; expose supported input/output and failure counters, last activity, actual configured state capacity/use, evictions, and active revision where attributed without changing prior analysis or report semantics. (after T021, T022)
- [X] T025 [US2] Wire operator intake, dependency checks, confirmed positions/backlog, known gaps, and safe operational records in `src/logsense_agent/operator/intake.py` and `src/logsense_agent/operator/cli.py`; keep collector failure isolated and report degraded observations rather than zero or success. (after T020, T023, T024)
- [X] T026 [US2] Add protected `/health/live`, `/health/ready`, and `/status` in `src/logsense_agent/operator/api.py`; enforce probe/status permissions independently of findings and distinguish `503 not_ready` from liveness and a successful read of degraded status. (after T018, T025)
- [X] T027 [US2] Run controlled status and live isolation checks in `tests/unit/test_operator_status.py` and `tests/integration/test_operator_kafka.py`; verify the six states, exact interval, safe gaps, and 1,000 unaffected upstream outputs (SC-003). (after T026)

**Checkpoint**: Pipeline diagnostics can be demonstrated with scripted observations and do not require administration or retention-policy changes.

## Phase 5: User Story 3 - Change settings and operate LogSense safely (Priority: P1)

**Goal**: Stage and validate settings, then apply them only at a supervised restart with durable authorization and audit.

**Independent Test**: As separate probe, reader and administrator principals, inspect the active revision, attempt denied and invalid changes, then activate a valid one through the real supervised path and stop with pending work. Verify audit fields, first-start readiness, known rollback, and no newly authorized effect if audit cannot be saved (SC-004).

### Tests for User Story 3

- [X] T028 [P] [US3] Write deployment-control and admin HTTP contract tests in `tests/unit/test_operator_control.py` covering body bounds, secret references, denied attempts, invalid/valid candidates, immutable revisions, idempotency/stale revisions, scoped `/audit`, and audit-before-effect failure injection. (after T009)
- [X] T029 [P] [US3] Write supervised restart/rollback/stop acceptance tests in `tests/integration/test_operator_acceptance.py` for prepared-but-fenced startup, failed preparation, journal/worker failure, a 10-second default drain with unresolved work reported, and a released managed Epic 7 worker surviving operator-host failure. Use controlled dependencies and signed test principals. (after T009)

### Implementation for User Story 3

- [X] T030 [US3] Implement immutable revision, lifecycle operation, and append-only audit persistence in `src/logsense_agent/operator/control.py`; commit mutation state and required audit together, handle denied/unknown actors safely, bind requests to idempotency keys, and reject incompatible concurrent operations. (after T028, T029)
- [X] T031 [US3] Implement staging, sanitized effective-settings inspection, and validation in `src/logsense_agent/operator/control.py`; enforce the 256 KiB mutation bound in conjunction with the API, use existing validators, validate component/approved roots/secret references, preserve last-known-good state, and revalidate the exact hashed revision on activation. (after T030)
- [X] T032 [US3] Implement the trusted lifecycle supervisor and worker handoff in `src/logsense_agent/operator/control.py`: durable authorized intent before effects, bounded stop, prepare without consuming, atomically commit release/revision/audit, and reconcile failed or indeterminate outcomes without blind restart or claiming success. (after T031)
- [X] T033 [P] [US3] Add the optional fixed Epic 7 prepare/release adapter in `src/logsense_agent/root_cause/cli.py`; reuse `src/logsense_agent/root_cause/config.py` and existing runtime behavior, do not accept arbitrary commands, and keep a released analysis process independent of operator host or terminal failures. (after T024, T032)
- [X] T034 [P] [US3] Implement `/config`, `/lifecycle`, and paginated `/audit` routes in `src/logsense_agent/operator/api.py`; enforce each permission and expected revision, audit rejected administrative requests as well as accepted ones, and return `202` only for durably recorded intent. (after T026, T032)
- [X] T035 [US3] Connect bootstrap and the control host/guarded worker in `src/logsense_agent/operator/cli.py`; keep the HTTP host available during worker restart and expose actual readiness and lifecycle outcomes, never a successful spawn as confirmed activation. (after T027, T033, T034)
- [X] T036 [US3] Run the protected administration scenarios in `tests/unit/test_operator_control.py` and `tests/integration/test_operator_acceptance.py`; verify record fields and secret absence, fault-safe authorization, restart-only activation, bounded stop, and rollback (SC-004). (after T035)

**Checkpoint**: Administrators can safely change only supported components while operator outages cannot stop an already running upstream process.

## Phase 6: User Story 4 - Govern retention and approved delivery (Priority: P2)

**Goal**: Enforce independently configured retention for each data class, without creating an outbound delivery path.

**Independent Test**: Give findings, evidence, audit, and operational records distinct expiry times under a controlled clock. Verify visibility stops at expiry even if cleanup has not run, replay does not resurrect data, authorized links expose proven expiry, and no notification is attempted (SC-005).

### Tests for User Story 4

- [X] T037 [P] [US4] Add retention contract tests in `tests/unit/test_operator_store.py` for exact expiry, bounded cleanup, retained link expiry markers, independent lifetimes, policy changes, restored historical source anchors, and replay after cleanup. (after T020, T036)
- [X] T038 [P] [US4] Add first-release governance acceptance cases in `tests/integration/test_operator_acceptance.py` for audit/operational expiry, cleanup error visibility and pipeline isolation, rejection of external destinations, and zero outbound notifications. (after T027, T036)

### Implementation for User Story 4

- [X] T039 [US4] Persist authoritative retention epochs with activation in `src/logsense_agent/operator/control.py` and have intake resolve original source anchors in `src/logsense_agent/operator/intake.py`; use immutable prior expiry, honor supported history floors, and keep only the epoch history needed to enforce replay rules. (after T037, T038)
- [X] T040 [P] [US4] Implement indexed projection/evidence/operational cleanup in `src/logsense_agent/operator/store.py`; guard reads independently of deletion, bound batches to 200 rows with intake opportunity between batches, preserve policy-safe expiry markers, and surface disk-budget or cleanup failures without mutating upstream records. (after T039)
- [X] T041 [P] [US4] Apply the audit and lifecycle metadata retention rules in `src/logsense_agent/operator/control.py`; filter expired entries before audit pagination, keep audit append-only until expiry, preserve necessary pending intent and last-known-good state, and keep maintenance inside the approved writer and finite budget. (after T039)
- [X] T042 [P] [US4] Enforce disabled-only external delivery settings at bootstrap and revision validation in `src/logsense_agent/operator/cli.py`; reject unapproved destinations and ship no connector or delivery queue. (after T038, T039)
- [X] T043 [US4] Run controlled retention and governance acceptance in `tests/unit/test_operator_store.py` and `tests/integration/test_operator_acceptance.py`; verify all four retention classes, expiry markers, irreversible expiry, safe maintenance errors, and the zero-delivery result (SC-005). (after T040, T041, T042)

**Checkpoint**: Retention is independently verifiable without an external provider. A future integration requires a separate approved scope.

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: Validate the reference release and ship instructions that operators can follow without assistance.

- [X] T044 [P] Publish installation, upgrade and paired DB/checkpoint recovery, startup/shutdown, settings rollback, metrics, access, evidence, retention, and troubleshooting instructions in `README.md` and `specs/008-operator-enterprise-capabilities/quickstart.md`. Add the secret-free sample in `tests/fixtures/operator/bootstrap.example.yaml`; document required patched SQLite and absent outbound integrations. (after T020, T027, T036, T043)
- [X] T045 [P] Implement and run the reference HTTPS benchmark in `tests/integration/test_operator_acceptance.py`: retain 10,000 synthetic findings and time 40 initial list requests, 20 continuations, and 40 detail requests; at least 95 correct responses must complete within two seconds. Record the Windows host, runtime versions, and exact pass count (SC-002). (after T043)
- [X] T046 Smoke-test wheel installation from `pyproject.toml` with and without the operator extra, then run the validation commands in `specs/008-operator-enterprise-capabilities/quickstart.md` and the existing unit and dedicated Kafka regression suites. Preserve prior stage output and checkpoint behavior; skipped required live checks are not a pass. (after T044, T045)
- [ ] T047 Run and record the manual operator exercise in `specs/008-operator-enterprise-capabilities/quickstart.md`: at least four of five representative operators must distinguish pipeline from application findings, locate candidate evidence, and correctly describe uncertainty and recovery within five minutes each without assistance. Leave SC-006 unverified if participants are unavailable. (after T046)

## Dependencies & Execution Order

### Phase dependencies

```text
Setup -> Foundation -> US1 (read-only MVP) -> US2 (status/isolation)
             |                                 |
             v                                 v
      US3 contract tests -----------------> US3 host integration
                                               |
                                               v
                                        US4 (retention)
                                               |
                                               v
                                             Polish
```

### User story dependencies

| Story | Standalone test boundary | Production integration dependency |
|---|---|---|
| US1 (P1) | Real projection, temporary DB, review principals; no admin or status routes | Foundation only |
| US2 (P1) | Scripted samples and deterministic outage/gap inputs; no admin or retention changes | US1's real intake for position/backlog and Kafka isolation |
| US3 (P1) | Isolated journal and controlled supervisor; contract tests need no findings | US1 host/worker and US2 readiness/telemetry at the final merge |
| US4 (P2) | Controlled time and staged epochs; no outbound provider | US1 projection/evidence, US2 operational records, and US3 control/audit |

### Within each story

Write and observe the contract tests failing before implementation. Build the data/service behavior before wiring endpoints and workers. A story is ready only when its checkpoint passes; earlier checks remain regression coverage. Task-level `(after ...)` references take precedence over numeric adjacency.

### Parallel opportunities

- Setup: T001 and T002. Foundation: T003-T005 in separate files, then T006 and T007 when their prerequisites are satisfied.
- US1: T010-T013 write distinct test files after Foundation. T016 (query path) and T017 (intake path) can proceed independently after the projection write contract is in place.
- US2: T021 can start after Foundation; T022 starts after the US1 Kafka checkpoint and can run alongside T021 if pending. After both tests are written, T023 and T024 can run together.
- US3: T028 and T029 can start after Foundation with controlled dependencies. T033 and T034 can run together after the supervisor is ready and their separate integration prerequisites are satisfied.
- US4: T037 and T038 use distinct test files. T040-T042 can run together after policy epochs are wired.
- Polish: T044 and T045 edit different files. Keep runtime suites that share the disposable broker or environment sequential unless they have isolated resources.

## Parallel examples by user story

| Story | Launch together | Condition |
|---|---|---|
| US1 | T010 projection tests and T012 API contract tests | Foundation complete; distinct unit test files |
| US2 | T023 status aggregator and T024 trusted stage reporting | T021 and T022 written and verified red; distinct implementation files |
| US3 | T033 Epic 7 adapter and T034 protected admin routes | T032 complete and the US2 prerequisites for both tasks satisfied |
| US4 | T040 projection retention and T041 control retention | T039 complete; separate projection and control writers |

## Implementation Strategy

### MVP first (User Story 1 only)

Complete Setup, Foundation and US1. Demonstrate authenticated finding list/detail, filtering and pagination, provenance-safe evidence, explicit uncertainty, separate recovery, and replay without duplicate visible occurrences. Do not treat the read-only MVP as the full operational release.

### Incremental delivery

Add US2 diagnostics and the live isolation result, then US3 audited administration, then US4 retention and disabled delivery. Finish the reference benchmark, regression suite, operating documentation, and manual acceptance before declaring the epic complete. Separate the independent story checks from full-release goals.

### Parallel team strategy

After Foundation, start independent story contract tests. Keep shared writes to `api.py`, `cli.py`, the respective stores, and reused test files in the dependency order above. Merge only the tested increment at each checkpoint.

## Notes

- The project constitution is an unratified template; the gates in the plan apply. Provision the documented patched SQLite runtime before running live checks.
- Traceability: US1 covers FR-001-004, FR-008, FR-011 and SC-001; US2 covers FR-005-008, FR-011 and SC-003; US3 covers FR-007, FR-009-012 and SC-004; US4 covers FR-007, FR-013-014 and SC-005. Polish completes FR-015, SC-002, and SC-006.
