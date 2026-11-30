---
description: "Test-first implementation tasks for LogSense Agent Identity Sensing"
---

# Tasks: LogSense Agent Identity Sensing

**Input**: Design documents in `specs/002-identity-sensing/`.

**Prerequisites**: [spec.md](./spec.md), [plan.md](./plan.md), [research.md](./research.md), [data-model.md](./data-model.md), [CLI contract](./contracts/cli-config.md), [event contract](./contracts/identified-event.md), and [delivery contract](./contracts/delivery.md).

**Tests**: FR-016 requires broker-free unit and contract tests and local Kafka integration tests. Write each story's tests first and observe the expected failures before implementing its behavior. Use a disposable broker, unique topics and groups, and deadline-based polling. Supplying an unreachable `LOGSENSE_TEST_BOOTSTRAP` must fail the integration tests, not skip them.

## Format: `[ID] [P?] [Story?] Description`

- `[P]` indicates a parallel batch listed below; start it only once its prerequisites are complete.
- `[US1]` through `[US4]` tie a task to its specification story.

## Path Conventions

Paths are relative to the repository root. Add the identity stage under `src/logsense_agent/identity/` and keep the existing ingestion CLI and event contract compatible.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Extend the existing distribution and establish reproducible local testing.

- [X] T001 [P] Add the `logsense-identity` console entry point, `simplejson>=3.20,<4`, the `test` extra for `pytest>=8.3,<10` and `jsonschema>=4.23,<5`, and the broker-integration marker in `pyproject.toml`; leave the existing `logsense-agent` entry point and dependency ranges intact.
- [X] T002 [P] Create the importable identity package in `src/logsense_agent/identity/__init__.py` without importing broker clients or constructing runtime resources.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Establish shared configuration, event-independent types, and fixtures before story work.

- [X] T003 [P] Extract or expose reusable safe YAML loading, duplicate/unknown-key checks, path and topic validation, and Kafka connection validation in `src/logsense_agent/config.py`; preserve Epic 1 settings and diagnostics, and separate validation of credential references from reading their values.
- [X] T004 [P] Create the seven synthetic cases in `tests/fixtures/identity/samples.ndjson` and matching rule-only `tests/fixtures/identity/rules.yaml`: fully resolved, profile-only, logger-only, missing parsed data with no match, same-rank conflict, no usable identity, and a non-Java producer. Because custom mappings replace defaults, include the default paths needed by the fixture when supplying custom ones. Include original multiline content, optional metadata, and a decimal extension value that would round through a binary float.
- [X] T005 Define immutable identity run and rule settings in `src/logsense_agent/identity/config.py`: minimal live connection, distinct input/output topics, default group, default field rules and precedence, and safe validation of the minimal config (after T003). Model the six dimensions and four evidence kinds without broker dependencies; introduce additional setting validation with the story that uses it.

**Checkpoint**: Settings and representative inputs are available without changing Epic 1 behavior; story tests can use the contracts and fixtures.

## Phase 3: User Story 1 - Attribute logs without losing original data (Priority: P1, MVP)

**Goal**: Deliver Log Event 1.0 with a deterministic, separately versioned identity result, even if some or all identity is unknown.

**Independent Test**: Against a disposable broker with default rules and custom input/output names, send a fully identified event, a logger-only event, an event without parsed data, and equivalent Java and non-Java evidence. Verify `resolved`, `partial`, and `unknown`, exact preservation of source and raw content, added evidence, retained non-null keys and ID fallback for a null key.

### Tests for User Story 1

- [X] T006 [P] [US1] In `tests/unit/test_identity_events.py`, test accepted Epic 1 envelopes, absent/null/incomplete parsed data, exact decoded preservation including high-precision extension values, no input mutation, and rejected unsupported versions, identity collisions, duplicate members, malformed JSON/encoding and non-finite numbers. Validate generated identity blocks against `specs/002-identity-sensing/contracts/identity.v1.schema.json`.
- [X] T007 [P] [US1] In `tests/unit/test_identity_resolver.py`, cover the six default dimensions, component-only logger evidence, absent/unusable values, resolved/partial/unknown status, rule provenance, and equivalent evidence from different source languages.
- [X] T008 [P] [US1] In `tests/integration/test_identity_kafka.py`, add isolated topic/group setup and a healthy run checking selected topics, well-formed enriched output, source/key preservation (including an empty non-null key and a null-key fallback), and the corresponding saved next offset. Use only a minimal/default rule config for this increment.

### Implementation for User Story 1

- [X] T009 [P] [US1] Implement the strict, precise UTF-8 JSON decoder, tolerant parsed-evidence validation, sanitized rejection categories, Kafka key selection, and additive enrichment in `src/logsense_agent/identity/events.py` after T006–T008. Preserve values using Decimal handling and reject collisions rather than overwriting them.
- [X] T010 [P] [US1] Implement default identity candidate selection, dimension and aggregate status, evidence records, package resolver version, and UTC resolution timestamps in `src/logsense_agent/identity/resolver.py` after T006–T008. Make the resolver accept a decoded event and injectable clock, not a Kafka message.
- [X] T011 [P] [US1] Implement the normal Kafka path in `src/logsense_agent/identity/transport.py` after T006–T008: one classic-group consumer and one idempotent producer with `acks=all`, no auto-store/commit, no auto creation, explicit acknowledged starting/next offsets, and bounded polling of delivery and asynchronous commit results. Begin with the `beginning` fallback and fail closed on errors or lost ownership; never advance before acknowledgement.
- [X] T012 [US1] Connect validation, default resolution, enrichment, normal publish and confirmed `offset + 1` in `src/logsense_agent/identity/runtime.py` (after T009–T011). Process one message at a time; stop without progress on an invalid input or unconfirmed write in this increment, leaving configurable invalid-input handling to US3.
- [X] T013 [US1] Implement `logsense-identity run --config` and `--help` in `src/logsense_agent/identity/cli.py` (after T012). Validate before constructing clients, keep diagnostics on stderr, report usage/config errors as exit `2` and fatal run errors as exit `1`, and keep the command independent of Epic 1 ingestion.

**Checkpoint**: Default attribution and preservation can be demonstrated end to end (FR-001–FR-004, default behavior of FR-005 and FR-009, SC-001 for default-rule cases).

## Phase 4: User Story 2 - Configure and explain identity rules (Priority: P1)

**Goal**: Apply operator-defined mappings, normalization, profiles, and precedence with stable evidence for each decision.

**Independent Test**: Evaluate a nested-field fixture with matching profiles, alias-equivalent candidates, higher/lower rank disagreement, and a highest-rank tie. Check that changing precedence can change a decision, reversing tied candidates does not select a winner, and invalid rules are rejected before processing.

### Tests for User Story 2

- [X] T014 [P] [US2] In `tests/unit/test_identity_config.py`, cover nested literal path grammar and allowed roots, complete precedence permutations, duplicate rule/profile IDs, incompatible settings, and malformed aliases including normalized duplicates, chains, and cycles. Check sanitized error diagnostics.
- [X] T015 [P] [US2] Extend `tests/unit/test_identity_resolver.py` with path lookup over missing/null/non-text values, exact and prefix profile matching with all predicates, alias agreement, per-dimension overrides, lower-rank contradictions, top-rank conflicts and aggregate conflict. Repeat fixtures three times, reverse candidates, and assert identical decisions and evidence apart from the timestamp.

### Implementation for User Story 2

- [X] T016 [US2] Implement rule config validation in `src/logsense_agent/identity/config.py` after T014–T015: complete field-map replacement, allowed path/kind pairs, source profiles, per-dimension precedence, and ordered normalization/alias validation. Keep duplicate and invalid setting errors actionable without printing values.
- [X] T017 [US2] Implement configured lookup, matching, transformations, and ranking in `src/logsense_agent/identity/resolver.py` after T016. Preserve traceable lower-rank evidence, classify same-rank ties without choosing a winner, and apply canonical evidence ordering and representative rule selection as defined in the data model.

**Checkpoint**: All four statuses, provenance, and deterministic precedence pass broker-free checks (FR-005–FR-010, SC-002).

## Phase 5: User Story 3 - Recover and replay without silently losing events (Priority: P2)

**Goal**: Recover from unconfirmed work safely, handle malformed input by configured disposition, and bound shutdown.

**Independent Test**: With a disposable Kafka broker, reject a valid publication while the group coordinator remains reachable, verify no progress past its offset, restore the destination, and restart the same group. Verify `end` does not skip a failed first new record. Run both invalid-input policies and signal a stop while processing cannot finish.

### Tests for User Story 3

- [X] T018 [P] [US3] In `tests/unit/test_identity_runtime.py`, inject buffered records, enqueue-only success, retriable and permanent delivery errors, delayed/missing callbacks, mismatched/stale generations, and failed/partial checkpoints; assert exact acknowledgement ordering, no unsafe progress, identical retry bytes/key, and one monotonic stop deadline including stalled cleanup.
- [X] T019 [P] [US3] Extend `tests/integration/test_identity_kafka.py` to cover usable saved positions, fresh `beginning` and `end` starts, durable `end` baseline before first failed publication, replay with original key/ID, confirmed write interrupted before commit, skip/quarantine followed by valid input, failed quarantine, assignment loss, and Windows Ctrl+C during unconfirmed work. Assert broker offsets and payloads, and keep the consumer coordinator reachable for publication-rejection tests.

### Implementation for User Story 3

- [X] T020 [P] [US3] Add `start_from`, quarantine topic/policy, and bounded delivery, checkpoint, retry, and shutdown options in `src/logsense_agent/identity/config.py` after T018–T019; reject topic collisions even when defaults are used and reject an error topic configured with `skip`.
- [X] T021 [P] [US3] Add versioned quarantine serialization with sanitized reason and Base64 of the original nullable bytes in `src/logsense_agent/identity/events.py` after T018–T019. Forward the original nullable key and never treat valid unknown/conflict as invalid input.
- [X] T022 [P] [US3] Extend `src/logsense_agent/identity/transport.py` after T018–T019 with bounded watermark/saved-position lookup and confirmed fallback baselines, assignment-generation fencing, pausing and replaying buffered offsets by seek, opaque-key routing for both destinations, and deadline-bounded purge and isolated native close. Never reset offsets silently in a live assignment or commit from a revoke/loss callback.
- [X] T023 [US3] Extend `src/logsense_agent/identity/runtime.py` (after T020–T022) with report-before-skip and ack-before-quarantine progress, bounded retry and backoff only for eligible failures, and explicit unresolved outcomes on failed delivery/checkpoint, stale ownership, or stop. Keep one outstanding checkpoint and cap work and cleanup against the shared stop deadline.
- [X] T024 [US3] Handle Ctrl+C and supported SIGTERM in `src/logsense_agent/identity/cli.py` (after T023). Stop accepting new work, retain replay eligibility, report the final disposition, and exit nonzero for unresolved work.

**Checkpoint**: Both policies, outage replay, rebalance/commit safety, and shutdown pass contract and broker-backed acceptance (FR-010–FR-013, SC-003, SC-004 for replay and timing).

## Phase 6: User Story 4 - Preview rules and monitor outcomes (Priority: P2)

**Goal**: Review the same decisions offline and diagnose live outcomes without putting sensitive values into diagnostics.

**Independent Test**: Preview all seven fixtures with no accessible broker and unset credentials; compare decisions with live output apart from `resolved_at`. Exercise an invalid preview line and live failures; check output and counters independently of sanitized stderr.

### Tests for User Story 4

- [X] T025 [P] [US4] Extend `tests/unit/test_identity_config.py` with broker-free CLI preview checks for a rules-only document and a live-shaped config with unresolved credentials, using the same golden outputs as resolution. Verify one result per valid line, invalid-line diagnostics/exit `1`, output separation, and no Kafka client construction.
- [X] T026 [P] [US4] Extend `tests/unit/test_identity_runtime.py` to check independently counted identity statuses, invalid and failed inputs, confirmed normal output and quarantine, and active/stop summaries; prove synthetic raw, key, credential and evidence markers stay out of stderr, even on errors.

### Implementation for User Story 4

- [X] T027 [P] [US4] Implement preview-aware settings in `src/logsense_agent/identity/config.py` after T025–T026. Accept rule-only settings and validate supplied live settings structurally without resolving credential references or contacting a broker.
- [X] T028 [P] [US4] Implement live outcome counters and privacy-safe operational reporting in `src/logsense_agent/identity/runtime.py` after T025–T026. Distinguish invalid inputs, infrastructure failures, and confirmed outputs; keep mandatory disposition notices visible regardless of routine verbosity.
- [X] T029 [US4] Add `preview --config --input` in `src/logsense_agent/identity/cli.py` (after T027). Reuse live decode/enrich logic, stream UTF-8 NDJSON to stdout, report invalid lines and read/write failures on stderr, and never publish, quarantine, or save progress in preview.

**Checkpoint**: The operator can compare preview and live results, and live reports distinguish outcomes without leaking payloads (FR-014–FR-016, SC-004 for privacy, ready for SC-005).

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: Make deployment and validation reproducible without changing ingestion behavior.

- [X] T030 Document preview and live commands, security/retention expectations for quarantine, replay and deduplication limits, and local test setup in `README.md`; link to `specs/002-identity-sensing/quickstart.md` and the CLI/delivery/event contracts.
- [X] T031 Run the broker-free tests in `tests/unit/`, the live suite in `tests/integration/test_identity_kafka.py`, and a package build and CLI smoke check using `pyproject.toml`. Run sections 1–3 of `specs/002-identity-sensing/quickstart.md`, comparing all seven live outputs with preview and original fixture values, and the existing ingestion smoke path in `specs/001-agent-log-ingestion/quickstart.md`. Use fresh topics and record results without claiming unrun checks passed.
- [X] T032 Record the operator handoff in `specs/002-identity-sensing/quickstart.md`: collect two independent 15-minute observations for SC-005 when participants are available, or record participant unavailability. The unavailability path was used; no human observations were collected.

**Verification record**: On Windows, 38 unit tests and 10 local Kafka integration tests passed, including live/preview parity for all seven fixtures. The package wheel and both CLI entry points were verified. The Epic 1 smoke test delivered all 100 appended records with the correct keys and no old or duplicate records. The operator handoff was documented, but SC-005 remains unverified because two first-time operators were unavailable.

## Dependencies & Execution Order

### Phase dependencies

```text
Setup -> Foundation -> US1 (MVP) -> US2 -> US3 -> US4 -> Polish
```

### User story dependencies

- **US1** depends on the foundation; it can demonstrate default live attribution without profiles, quarantine, or preview. Minimum checkpoint safety is required even in the MVP.
- **US2** builds on US1's resolver, but its acceptance is broker-free. **US3** reuses the US1 live path and follows US2 to exercise the final rules against existing envelopes; its replay checks can still use default rules.
- **US4** compares the proven resolver with preview and observes US3's live outcomes. The preview itself must work without the transport.
- **Polish** follows all story checkpoints. T031 and T032 use distinct topics and groups; complete the build and smoke checks before the operator handoff.

### Parallel execution examples

| Phase | Independent work once prerequisites are complete |
|---|---|
| Setup | T001 packaging and T002 package initialization. |
| Foundation | T003 shared configuration and T004 synthetic fixtures; T005 waits for T003. |
| US1 | T006 event tests, T007 resolver tests, T008 live tests; then T009 event code, T010 resolver code, T011 healthy transport. T012 and T013 integrate sequentially. |
| US2 | T014 config tests and T015 rule tests; then T016 settings, followed by T017 resolver. |
| US3 | T018 runtime tests and T019 broker tests; then T020 settings, T021 quarantine values, T022 transport. T023 and T024 integrate sequentially. |
| US4 | T025 preview tests and T026 reporting tests; then T027 preview settings and T028 runtime reporting. T029 waits for T027 and completes the story. |

## Implementation Strategy

**MVP first**: Complete T001–T013, then run the US1 unit, schema, and healthy Kafka checks. Demonstrate additive, versioned attribution with default rules and safe acknowledgements. Do not claim profile customization, recovery, or preview yet.

**Incremental delivery**: Add configurable rules next, then prove replay and both invalid-input dispositions with actual broker offsets, then add offline preview and reporting. Use independent tests at every checkpoint before running the integrated quickstart and operator handoff.
