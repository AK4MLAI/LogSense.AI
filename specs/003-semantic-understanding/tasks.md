---
description: "Test-first implementation tasks for LogSense Agent Semantic and Event Understanding"
---

# Tasks: LogSense Agent Semantic and Event Understanding

**Input**: Design documents in `specs/003-semantic-understanding/`.

**Prerequisites**: [spec.md](./spec.md), [plan.md](./plan.md), [research.md](./research.md), [data-model.md](./data-model.md), [rules](./contracts/rules.md), [event contract](./contracts/semantic-event.md), and [CLI and delivery contract](./contracts/cli-delivery.md).

**Tests**: FR-017 requires broker-free unit and contract tests and local Kafka integration tests. Write each story's tests before its implementation and observe the expected failures. When `LOGSENSE_TEST_BOOTSTRAP` is supplied, use disposable topics and groups; an unreachable broker fails the tests rather than causing a skip.

## Format: `[ID] [P?] [Story?] Description`

- `[P]` identifies a file-disjoint parallel batch after its prerequisites are complete.
- `[US1]` through `[US4]` tie a task to its specification story.

## Path Conventions

Paths are relative to the repository root. Add the semantic stage beneath `src/logsense_agent/semantic/`. Keep the prior entry points and upstream data contracts compatible when extracting common code.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Add the semantic stage to the existing distribution without adding dependencies.

- [X] T001 [P] Register `logsense-semantic` and package the generic YAML resource in `pyproject.toml`; leave dependency ranges, the test extra, and the two earlier entry points unchanged.
- [X] T002 [P] Create the importable package in `src/logsense_agent/semantic/__init__.py` without creating broker clients or loading rules at import time.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Prepare reusable live settings, typed rule settings, and fixtures before story work.

- [X] T003 [P] Create the 16 synthetic cases in `tests/fixtures/semantic/samples.ndjson` in the order specified by `specs/003-semantic-understanding/quickstart.md`. Use supported Epic 1 envelopes, at least one valid Identity 1.0 result with evidence, absent or incomplete optional data, multiline raw text, a high-precision extension number, and language-equivalent evidence. Give the ambiguous and outcome-only cases distinct matching tokens for inline fixture rules.
- [X] T004 [P] Extract common bootstrap, security, consumer, topic, retry, and shutdown settings to `src/logsense_agent/stream_config.py` from `src/logsense_agent/identity/config.py`. Parameterize caller defaults while preserving Identity's existing imports, validation, and no-secret preview behavior; apply the common settings type to `src/logsense_agent/identity/transport.py` without changing delivery logic.
- [X] T005 Define immutable rule, condition, claim, pack, and extractor models and Semantic 1.0 defaults in `src/logsense_agent/semantic/config.py` (after T004). Use semantic default topics and group, and reuse the strict common YAML/connection validation. Keep broker objects out of config models.

**Checkpoint**: Shared live settings preserve Epic 2 behavior and the semantic stages can implement against typed settings and synthetic fixtures.

## Phase 3: User Story 1 - Understand an event without changing its evidence (Priority: P1, MVP)

**Goal**: Publish a default-rule semantic result independently for each admitted event while preserving upstream values.

**Independent Test**: With a disposable broker and only the bundled pack, publish a supported startup, dependency timeout, and events without usable semantics or optional fields. Compare persisted output to input and schema, including the key and all raw/identity/extension values. In broker-free tests, evaluate equivalent events alone and reordered to confirm no cross-event state.

### Tests for User Story 1

- [X] T006 [P] [US1] Add envelope, preservation, and result contract tests in `tests/unit/test_semantic_events.py` against `specs/003-semantic-understanding/contracts/semantic.v1.schema.json`. Verify unchanged nested Identity 1.0 evidence, unusual or missing optional evidence objects, precise numbers, raw whitespace, no input mutation, schema-version and collision rejection, and null versus empty Kafka keys.
- [X] T007 [P] [US1] Add default-rule cases in `tests/unit/test_semantic_resolver.py` for separate category/action/outcome, partial and unknown evidence, case-sensitive literals, language independence, no outcome from severity or identity alone, and decisions unchanged when unrelated events move around the input.
- [X] T008 [P] [US1] Add the healthy broker case in `tests/integration/test_semantic_kafka.py` to verify configured topics/group, legitimate output with missing evidence, key and event preservation, and the saved next offset. Use fresh topics and bounded polling.

### Implementation for User Story 1

- [X] T009 [P] [US1] Extract shared strict JSON decoding, base envelope checks, precise `simplejson` encoding and key selection to `src/logsense_agent/event_codec.py` from `src/logsense_agent/identity/events.py`. Implement `src/logsense_agent/semantic/events.py` using the shared codec: allow optional identity objects, preserve all original values, reject `semantic_collision`, and add only `semantic`. Retain existing Identity imports, error categories, and outcomes.
- [X] T010 [P] [US1] Create the built-in `src/logsense_agent/semantic/packs/generic-common.yaml` with narrow evidence-backed rules for lifecycle, request, dependency, validation, resource operations, retry, and exception. Use literal meanings rather than log level or identity; distinguish observed receipt and retry from a final outcome.
- [X] T011 [US1] Load the bundled resource and minimal live config in `src/logsense_agent/semantic/config.py` (after T010). Validate built-in rules and the compatible live setting names before any client is created.
- [X] T012 [US1] Implement field lookup, guarded literal matching, semantic evidence references, bounded classification, and default versioned results in `src/logsense_agent/semantic/resolver.py` (after T011). Keep category/action/outcome independent, return `unknown` or `partial` as appropriate, and never fall back to a lower group after a classification limit.
- [X] T013 [US1] Extract common transport orchestration to `src/logsense_agent/stream_runtime.py` from `src/logsense_agent/identity/runtime.py` (after T009). Inject the stage's decoding/enrichment and diagnostics labels rather than forking the loop. Preserve `IdentityStage` and its behavior, using `src/logsense_agent/identity/transport.py` for ACK-before-checkpoint, ownership checks, and replay-safe starting offsets.
- [X] T014 [US1] Wire `run --config` and `--help` in `src/logsense_agent/semantic/cli.py` after T011–T013. Connect the resolver and shared live loop, report usage/config failures as exit `2` before creating clients, and demonstrate healthy publication through the semantic command.

**Checkpoint**: Bundled-rule interpretation and additive live publishing are demonstrable independently of local preview and operator-defined packs (FR-001–FR-003, FR-006, FR-009, FR-010; default-rule portion of SC-001).

## Phase 4: User Story 2 - Configure rules and explain disagreements (Priority: P1)

**Goal**: Support operator-managed rule packs, repeatable priority and conflict decisions, and bounded, explicit extraction.

**Independent Test**: Broker-free, load two local packs plus inline rules. Reverse rule, pack, and event order and verify identical provenance and results; show higher-priority wins, compatible ties, semantic ambiguity, conflicting attributes, missing units, and safe work-limit behavior. Verify invalid configurations fail before processing.

### Tests for User Story 2

- [X] T015 [P] [US2] In `tests/unit/test_semantic_config.py`, test versioned YAML shape, duplicate keys and IDs including disabled packs, unsupported patterns, context-only rules, allowed paths and vocabulary, delimiters/unit validation, relative pack loading, and exact configuration size/count limits. Check actionable diagnostics omit raw values.
- [X] T016 [P] [US2] Extend `tests/unit/test_semantic_resolver.py` with literal `all`/`any`, typed versus textual matches, case folding, resolved and unsupported identity versions, precedence permutations, compatible and conflicting ties, and per-field and total budget boundaries. Test direct and delimiter extraction, exact duration conversion, invalid or missing captures, attribute-only `partial`, and deterministic evidence after three repeats and reordered inputs.

### Implementation for User Story 2

- [X] T017 [P] [US2] Extend `src/logsense_agent/semantic/config.py` after T015–T016 with safe bounded YAML and rule validation, declared vocabulary, external pack files and enablement, global IDs, priority and clause validation, evidence gating, and typed extractors. Reject invalid configurations without rejecting valid same-priority ties.
- [X] T018 [P] [US2] Add the portable inline rules in `tests/fixtures/semantic/rules.yaml` after T015–T016 to reach the documented decisions for all 16 cases, including conflicting top-rank outcomes and an outcome-only partial result. Use bundled and inline rules only so the quickstart can copy the file contents next to live settings.
- [X] T019 [US2] Extend `src/logsense_agent/semantic/resolver.py` after T017 with ordered priority groups, compatible same-rank claim composition, conflict reasons, rule/pack evidence, and separate classification work limits. Preserve undisputed values, omit disputed ones, and do not run extractors for ambiguous classifications.
- [X] T020 [US2] Add direct/named-delimiter extraction and exact type/unit conversion in `src/logsense_agent/semantic/resolver.py` after T019. Use separate extraction budgets, attach evidence and structured issues, and omit only conflicted or unavailable attributes while preserving the classification.

**Checkpoint**: All four statuses, rule-pack and precedence semantics, and supported extraction results pass broker-free checks with order-independent evidence (FR-004–FR-011; SC-002).

## Phase 5: User Story 3 - Deliver and replay without losing valid events (Priority: P2)

**Goal**: Confirm semantic delivery or controlled invalid disposition before advancing progress, and preserve replay under faults and shutdown.

**Independent Test**: Reject a valid output on a dedicated broker and verify its saved position does not move before restoration and replay of the same key and ID. Verify an `end` baseline, processed unknown and ambiguous events, both invalid-input policies, and stop with pending delivery.

### Tests for User Story 3

- [X] T021 [P] [US3] In `tests/unit/test_semantic_runtime.py`, exercise the semantic callbacks with a fake transport: enqueue/unconfirmed delivery cannot advance progress, eligible retry reuses bytes, both malformed input dispositions and failed quarantine are visible, and stale ownership and a bounded stop preserve replay.
- [X] T022 [P] [US3] Extend `tests/integration/test_semantic_kafka.py` to verify durable `end` baselines, existing saved offsets, persisted unknown/ambiguous results, refused output and restart, default skip versus byte-preserving quarantine, rejected quarantine, and Windows Ctrl+C during unconfirmed work. Assert broker offsets, later valid output and stable keys rather than relying on diagnostics alone.

### Implementation for User Story 3

- [X] T023 [US3] Wire semantic invalid-input classification and quarantine serialization in `src/logsense_agent/semantic/events.py` after T021–T022 using `src/logsense_agent/event_codec.py` for the shared Base64 envelope. Support fixed reason codes, including `semantic_collision`, and preserve the original nullable key and bytes for quarantine.
- [X] T024 [US3] Integrate the semantic malformed-input disposition and delivery retry settings in `src/logsense_agent/semantic/cli.py` and `src/logsense_agent/stream_runtime.py` (after T023). Confirm skips are reported and both output paths wait for ACK before saving progress; reuse the checkpoint and ownership mechanics in `src/logsense_agent/identity/transport.py` with stage-appropriate reset diagnostics. Ensure unknown/ambiguous results take the normal path.
- [X] T025 [US3] Complete the controlled stop path and documented return status in `src/logsense_agent/semantic/cli.py` (after T024). Route Ctrl+C and supported SIGTERM to the shared deadline, preserve unfinished offsets, and report unconfirmed delivery or checkpoint state without claiming absence at the broker.

**Checkpoint**: Real-broker replay and both invalid-input policies pass, and Ctrl+C leaves unfinished inputs eligible for replay (FR-012–FR-014; SC-003; timing and replay portion of SC-004).

## Phase 6: User Story 4 - Preview meaning and measure outcomes (Priority: P2)

**Goal**: Preview the live decisions without connecting to Kafka and report sanitized outcome counts.

**Independent Test**: With no broker or live credentials, preview all 16 fixtures and one malformed line. Compare valid results with live output after removing only the processing timestamp, and verify that output is separate from diagnostics and that status/extraction counters cannot be confused with delivery failures.

### Tests for User Story 4

- [X] T026 [P] [US4] Add CLI preview contract cases to `tests/unit/test_semantic_config.py`: rule-only and live-shaped YAML, unresolved credential references, no CA read or client construction, invalid NDJSON line disposition and exit codes, and one UTF-8 output per valid line.
- [X] T027 [P] [US4] Extend `tests/unit/test_semantic_runtime.py` with separate interpretation, per-issue extraction, invalid, infrastructure and confirmed output counters, and assert raw, key, credential and evidence markers stay out of diagnostics regardless of verbosity.

### Implementation for User Story 4

- [X] T028 [P] [US4] Allow broker-free loading and live-shape-only validation in `src/logsense_agent/semantic/config.py` after T026–T027, reusing shared config without reading secrets or the CA. Keep `run` validation and safe configuration errors intact.
- [X] T029 [P] [US4] Provide semantic status and extraction-issue reporting in `src/logsense_agent/stream_runtime.py` after T026–T027. Keep mandatory skip, fatal, and unresolved notices separate from routine verbosity and preserve the earlier Identity counter names.
- [X] T030 [US4] Add `preview --config --input` in `src/logsense_agent/semantic/cli.py` after T028, calling the same decoder, resolver and encoder as live processing. Stream valid results to stdout; send sanitized invalid-line notices and read/write errors to stderr; exit without any transport side effects.

**Checkpoint**: Offline and live decisions can be compared, and operators can distinguish resolution and extraction issues from Kafka failures without exposing payloads (FR-015–FR-017; reporting portion of SC-004; ready for SC-005).

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: Finish documentation, packaging, and acceptance without overstating verification.

- [X] T031 Update `README.md` with the semantic live and preview commands, pack and work-limit behavior, replay and quarantine limits, and links to `specs/003-semantic-understanding/quickstart.md` and the semantic contracts.
- [X] T032 Build the wheel with `pyproject.toml` and check `src/logsense_agent/semantic/packs/generic-common.yaml` is present and loadable from the installed wheel. Run `tests/unit/`, `tests/integration/test_semantic_kafka.py`, and `tests/integration/test_identity_kafka.py`; compare all 16 outputs in `specs/003-semantic-understanding/quickstart.md` with the original fixture and preview and run the ingestion regression in `specs/001-agent-log-ingestion/quickstart.md`. Record actual results only.
- [X] T033 Record the operator handoff in `specs/003-semantic-understanding/quickstart.md`: collect two independent 15-minute observations for SC-005 when participants are available; otherwise document participant unavailability and leave SC-005 unverified.

**Verification record**: On Windows, 148 unit tests and 17 local Kafka integration tests passed. All 16 fixture events retained their original values and matched the live and offline semantic decisions. The installed wheel loaded the bundled pack. The Epic 1 regression delivered 100 appended records with correct keys and no old or duplicate records. SC-005 remains unverified because two first-time operators were unavailable.

## Dependencies & Execution Order

### Phase dependencies

```text
Setup -> Foundation -> US1 (MVP) -> US2 -> US3 -> US4 -> Polish
```

### User story dependencies

- **US1** depends on the foundation; it needs the bundled pack and the shared ACK-safe live path, not custom packs, failure scenarios, or preview. Keep the existing transport semantics when extracting common code.
- **US2** builds on US1's codec and resolver. Its acceptance is broker-free. **US3** reuses the established output path and uses US2's ambiguous fixtures; it does not depend on preview.
- **US4** compares the same resolver used in US1–US3 with offline output; it observes the transport but preview must not instantiate it.
- **Polish** follows all story checkpoints. Finish the build, automated acceptance, and ingestion regressions before recording the separate human handoff.

### Parallel execution examples

| Phase | File-disjoint work once prerequisites are complete |
|---|---|
| Setup | T001 packaging with T002 package initialization. |
| Foundation | T003 synthetic events with T004 shared settings; T005 waits for T004. |
| US1 | T006 event/schema tests with T007 rule tests and T008 broker smoke test; then T009 shared codec with T010 bundled rules. Wire the CLI after config, resolver, and reusable runtime are ready. |
| US2 | T015 configuration tests with T016 resolver tests, then T017 config with T018 fixture rules. Run T019 then T020 because both edit the resolver. |
| US3 | T021 transport-fault unit tests with T022 broker tests; then implement T023–T025 in order. |
| US4 | T026 preview tests with T027 reporting tests, then T028 preview settings with T029 counters. T030 waits for T028. |

## Implementation Strategy

**MVP first**: Complete T001–T014. Demonstrate additive, versioned meaning with default rules and acknowledge-before-checkpoint delivery. No claim about operator packs, replay under failure or local preview until their checkpoints pass.

**Incremental delivery**: Add configured rules and precise extraction, verify replay/quarantine/shutdown against broker offsets, and then expose offline preview and privacy-safe counters. Use the existing ingestion and identity regression suites to prevent shared-code changes from altering upstream behavior.
