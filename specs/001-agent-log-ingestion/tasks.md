---
description: "Implementation tasks for the LogSense Agent ingestion pilot"
---

# Tasks: LogSense Agent Foundation and Log Ingestion

**Input**: Design documents in `specs/001-agent-log-ingestion/`.

**Prerequisites**: [plan.md](./plan.md), [spec.md](./spec.md), [research.md](./research.md), [data-model.md](./data-model.md), [CLI contract](./contracts/cli-config.md), and [event contract](./contracts/event-envelope.md).

**Tests**: The checkpoints describe manual acceptance after implementation; they are not test implementation tasks. Automated coverage and its execution remain a separate follow-up.

## Format: `[ID] [P?] [Story?] Description`

- `[P]` tasks can run alongside the listed peers once all their prerequisites are complete; tasks in the same parallel batch do not edit the same file.
- `[US1]` through `[US4]` tie implementation to the corresponding spec story.

## Path Conventions

Paths in task descriptions are relative to the repository root. The application is a single installed package under `src/logsense_agent/`.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the Windows development baseline and editable installation.

- [X] T001 Configure setuptools `src/` discovery, the `logsense-agent` console entry point, Python 3.13 as the pilot baseline, and the planned PyYAML 6.x and confluent-kafka 2.16.x dependency ranges in `pyproject.toml`.
- [X] T002 Create the package tree with `src/logsense_agent/__init__.py`, `src/logsense_agent/sources/__init__.py`, and `src/logsense_agent/parsers/__init__.py`; leave the console target for the CLI implementation rather than adding a stub command.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Define shared contracts before implementing a source-to-destination flow.

- [X] T003 [P] Implement immutable config types and safe UTF-8 YAML loading in `src/logsense_agent/config.py`. Reject duplicate keys and source IDs, unknown keys and profiles, explicit nulls, invalid types, and missing required settings. Resolve relative paths and TLS/SASL options without disclosing secret values or treating a missing log file as invalid config. Enable only implemented parser profiles at each increment.
- [X] T004 [P] Define source provenance, exclusive byte ranges, timestamped fragments, unchanged logical raw records, and explicit error and delivery dispositions in `src/logsense_agent/records.py`; keep them independent of file and Kafka clients.
- [X] T005 [P] Define the bounded read, source readiness/error, and stop contract in `src/logsense_agent/sources/base.py` using shared fragments and record provenance (after T004).
- [X] T006 [P] Define independent boundary classification and interpretation contracts in `src/logsense_agent/parsers/base.py`: header, continuation, or unrelated input classification, plus parsed fields, status, and parser provenance for a raw record (after T004).

**Checkpoint**: Shared types and contracts are ready. No arbitrary broker properties, site secrets, or file-specific fields are required by the common parsing or delivery contracts.

## Phase 3: User Story 1 - Start collecting local logs (Priority: P1, MVP)

**Goal**: Start the CLI with valid config, follow multiple text files, and deliver versioned raw events to the chosen topic without application changes.

**Independent Test**: With `parser` absent or `none` on both sources, follow [quickstart sections 1 and 2](./quickstart.md#2-verify-normal-delivery-sc-001). Start with two existing files; verify that 100 unique appends (50 per source) arrive once with correct source, raw text, and default key, with no pre-start events. In a separate run verify `beginning`, a different topic, and `event_id` keys; invalid config exits `2` before collection.

### Implementation for User Story 1

- [X] T007 [P] [US1] Implement bounded binary reads, configurable poll timing, end/beginning startup positioning, exclusive byte cursors, and typed access errors for regular local files in `src/logsense_agent/sources/file.py`. Report readiness after positioning and avoid rescanning consumed bytes.
- [X] T008 [P] [US1] Implement per-source LF framing in `src/logsense_agent/assembly.py`, preserving CRLF/LF, whitespace, byte offsets and split writes. Emit collected trailing fragments after the documented idle boundary or explicit finalization; strictly decode UTF-8, report invalid or oversize records, and resume at the next boundary.
- [X] T009 [P] [US1] Construct and serialize the v1 envelope in `src/logsense_agent/events.py` using `specs/001-agent-log-ingestion/contracts/log-event.v1.schema.json`. Generate UUIDv4 identifiers and UTC timestamps, preserve `raw.content`, represent `not_attempted` and optional interpreted fields correctly, and reject JSON values larger than 900 KiB without truncating them.
- [X] T010 [P] [US1] Implement the Kafka publisher in `src/logsense_agent/publisher.py`: configured topic, broker and TLS/SASL settings, both key strategies, `acks=all`, idempotence, 10-second client delivery timeout, and the 1,000-event/16 MiB queue. Poll callbacks and distinguish local queue acceptance, queue-full deferral, confirmed delivery, and terminal failure.
- [X] T011 [US1] Wire sources, framing, event serialization, and publisher into one cooperative loop in `src/logsense_agent/runtime.py` (after T007-T010). Service callbacks even while idle, visit due sources fairly, stage at most one serialized event on queue saturation, and pause new reads until it is enqueued. Expose a cooperative stop request and a typed run result for the CLI; leave the bounded drain to US4.
- [X] T012 [US1] Implement `--config` and `--help`, safe startup and validation reporting on stderr, exit `2` for invalid input, and invocation of the runtime in `src/logsense_agent/cli.py` (after T011). Report configured source readiness and never claim that queue acceptance is delivery.

**Checkpoint**: Raw file-to-Kafka ingestion is demonstrable without a parser (FR-001–FR-003, FR-005–FR-007, FR-010; SC-001).

## Phase 4: User Story 2 - Preserve and interpret mixed-format logs (Priority: P1)

**Goal**: Add optional Java/Spring Boot interpretation and supported multiline grouping without changing raw log text or preventing unknown text from flowing.

**Independent Test**: Run [quickstart section 3](./quickstart.md#3-verify-parsing-and-raw-fidelity-sc-002) on a fresh fixture. Verify complete exception grouping through the next header and idle boundary, exact decoded raw text and offsets, the four parse statuses, and no fabricated event timestamp. Check that the common contracts accept representative values from another source or parser without requiring a second implementation.

### Implementation for User Story 2

- [X] T013 [P] [US2] Implement `java` profile v1 in `src/logsense_agent/parsers/java.py` using the anchored Spring Boot and time-only Java header families and Java continuation patterns in `specs/001-agent-log-ingestion/research.md`. Extract recognizable header and exception fields and UTC event timestamps only when a date, time, and offset are present; return partial or unsuccessful results for incomplete or unknown records.
- [X] T014 [P] [US2] Extend `src/logsense_agent/assembly.py` to use the boundary classifier contract from T006. Group recognized continuations with their header, flush on a new header or unrelated line, and keep orphan or late continuations as subsequent raw content. Finalize on idle or explicit stop without mixing sources, and resynchronize after any over-limit candidate without emitting a truncated record.
- [X] T015 [US2] Enable the `java` selector in `src/logsense_agent/config.py` and connect its boundary classifier and interpretation to `src/logsense_agent/runtime.py` (after T013 and T014). Preserve independent source and publisher inputs; make the `none` path continue producing `not_attempted` events.

**Checkpoint**: All four statuses are observable and grouped records preserve original evidence (FR-005–FR-009, FR-015; SC-002).

## Phase 5: User Story 3 - Diagnose and recover from ingestion interruptions (Priority: P2)

**Goal**: Keep healthy sources active, resume after temporary outages, and make unresolved or abandoned work visible without exposing log text or credentials.

**Independent Test**: Follow [quickstart section 4](./quickstart.md#4-verify-configuration-and-recovery-sc-003) with one healthy file, one initially missing file, and a temporary Kafka outage. Confirm that the late file is read from the beginning, recovered paths deliver new markers without restart, and abandoned events are not reported as successes. Recovery should not require Java parsing.

### Implementation for User Story 3

- [X] T016 [P] [US3] Add missing/unreadable states, scheduled retry, cursor-preserving recovery for unchanged files, and visibility for detected truncation or replacement in `src/logsense_agent/sources/file.py`. Read a file confirmed missing before first open from the beginning when it appears; do not silently reset the cursor of an opened file.
- [X] T017 [P] [US3] Handle temporary client outage, queue-full backpressure, terminal delivery errors, and fatal broker errors in `src/logsense_agent/publisher.py`. Keep event/source context, use client-managed retries without resubmitting terminal callbacks, distinguish generic connection errors from per-event outcomes, and never label unconfirmed work as definitively absent from Kafka.
- [X] T018 [US3] Isolate source, unexpected parser, serialization, and delivery problems in the runtime path in `src/logsense_agent/runtime.py` (after T016 and T017). Preserve a publishable raw event with an `unsuccessful` status on parser failure, continue after isolated record failures, and distinguish fatal failures from recoverable or abandoned work.
- [X] T019 [US3] Report source transitions, periodic per-source read and delivery counts, safe debug enqueue notices, and failures with stage, category, source, event or byte range, and disposition in `src/logsense_agent/runtime.py` (after T018). Keep payload text, credentials, and unsanitized client or configuration exceptions out of operational logs.

**Checkpoint**: Operators can distinguish healthy delivery, pending recovery, and terminal failures (FR-004, FR-011, FR-012, FR-014; SC-003).

## Phase 6: User Story 4 - Stop the agent cleanly (Priority: P2)

**Goal**: On a supported stop request, stop reads and give collected work a bounded chance to finish without hiding pending deliveries.

**Independent Test**: Follow [quickstart section 5](./quickstart.md#5-verify-shutdown-and-operator-handoff-sc-004-sc-005) with a fresh process for each broker-available and broker-unavailable trial. Send `Ctrl+C` while work is pending and verify process exit within 10 seconds, documented exit status, and confirmed or explicitly unfinished dispositions.

### Implementation for User Story 4

- [X] T020 [P] [US4] Implement deadline-aware polling, draining, and purge of outstanding work in `src/logsense_agent/publisher.py`; classify unresolved outcomes, release drained producer resources, and avoid unbounded close while work is pending.
- [X] T021 [P] [US4] Register `SIGINT` and supported `SIGTERM` handling in `src/logsense_agent/cli.py`; have signal handlers only request stop, leaving resource cleanup to the main loop, and restore previous handlers on exit.
- [X] T022 [US4] Coordinate shutdown in `src/logsense_agent/runtime.py` (after T020 and T021): stop new reads, close sources, finalize already-collected bytes, and offer delivery up to 5 seconds from the stop request. Use a single 10-second monotonic deadline including purge and reporting; count all remaining staged or queued work, and summarize confirmed and abandoned outcomes.
- [X] T023 [US4] Map runtime outcomes in `src/logsense_agent/cli.py` (after T022) to exit `0` for a clean stop without abandonment, `1` for abandoned records or fatal runtime failure, and `2` for invalid input; preserve `--help` exit `0`.

**Checkpoint**: Shutdown is bounded and its report does not imply successful delivery without broker acknowledgement (FR-013, FR-014; SC-005).

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: Make the Windows pilot usable without an engineer walking the operator through setup.

- [X] T024 Document Windows prerequisites and installation, local Kafka/topic setup, safe configuration, startup and shutdown, and supported formats and limitations in `README.md`. Link to `specs/001-agent-log-ingestion/quickstart.md` and the CLI/event contracts for the exact acceptance procedure; document buffering, restart and rotation limits without claiming that unrun checks passed.

**Checkpoint**: The handoff supports the first-time developer exercise: three out of three can configure a file, confirm an appended record, and stop within 10 minutes each without assistance once prerequisites are running (FR-016; SC-004).

## Dependencies & Execution Order

### Phase dependencies

```text
Setup -> Foundation -> US1 (MVP) -> US2 -> US3 -> US4 -> Operator handoff
```

### User story dependencies

- **US1** depends only on the foundation; it needs no Java parsing, outage recovery, or bounded shutdown to demonstrate normal delivery.
- **US2** builds on US1's raw-record path and publisher; it does not depend on outage handling or graceful shutdown to validate idle assembly.
- **US3** reuses US1 collection and delivery and follows US2 integration so both parsing and serialization failures have a runtime path to isolate. Its file and Kafka recovery scenario can run with parsing disabled.
- **US4** depends on the cooperative stop request and the outcome tracking introduced in US1–US3. Validate it without requiring Java parsing or a prior recovery exercise.
- **Polish** follows the implementation so the operator guidance reflects the delivered behavior.

### Parallel opportunities

- Foundation: T003 and T004 can start together. T005 and T006 can start together after T004, alongside any remaining T003 work.
- **US1**: T007 (file adapter), T008 (plain framing), T009 (events), and T010 (Kafka publisher) can run together. Integrate with T011, then T012.
- **US2**: T013 (Java interpreter and classifier) and T014 (assembly against the already-defined classifier contract) can run together; both precede T015.
- **US3**: T016 (file recovery) and T017 (Kafka recovery) can run together. T018 and T019 edit the same runtime file and run in order.
- **US4**: T020 (producer drain) and T021 (CLI signal registration) can run together. T022 connects them; T023 consumes the resulting run status.

## Implementation Strategy

### MVP first

Complete T001–T012 only, then use the US1 checkpoint to demonstrate append-to-Kafka delivery. Start with `parser: none` on each source and treat the demonstration as a normal-operation MVP, not proof of outage recovery or graceful drain.

### Incremental delivery

Add Java enrichment and multiline assembly (US2), then add visible source and Kafka recovery (US3) and bounded clean shutdown (US4). Keep the previous increment's raw-content and acknowledgement behavior intact. Use the independent manual criteria as the handoff for later acceptance; do not add an automated suite in this implementation pass.

## Notes

- Keep work on the source, parser, event, and publisher boundaries defined in [data-model.md](./data-model.md). Do not add a second adapter, durable storage, or a plugin framework in this epic.
- The acceptance record count and timing are pilot checks, not production throughput or delivery guarantees.
