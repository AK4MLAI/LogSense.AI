# Implementation Plan: LogSense Agent Semantic and Event Understanding

**Branch**: `main` (Git) | **Spec Kit feature**: `003-semantic-understanding` | **Date**: 2026-11-30 | **Spec**: [spec.md](./spec.md)

**Input**: Epic 3 specification, resolved through the active feature directory.

## Summary

Add a standalone semantic stage in the existing LogSense package. It reads identified events, evaluates bounded literal rules independently for each event, and adds a versioned semantic result with rule evidence. It preserves unknown and ambiguous events, distinguishes optional extraction problems from delivery failures, and shares Kafka checkpoint semantics with Identity Sensing. Offline preview uses the same validator and resolver without Kafka.

## Technical Context

**Language/Version**: CPython 3.13, Windows x64 pilot; typed standard-library models, `argparse`, `decimal`, and package resources.

**Primary Dependencies**: Existing PyYAML 6.x, `simplejson` 3.x, `confluent-kafka` 2.16.x, pytest, and jsonschema. No new dependencies.

**Storage**: Kafka input, output, optional restricted quarantine, and consumer-group checkpoints. Local YAML and NDJSON preview files; no local database or cross-event state.

**Testing**: Broker-free rule, codec, config, and schema tests; integration tests on a dedicated local Kafka broker with disposable topics/consumer groups; Epic 1 and Epic 2 regression checks; separate operator handoff. See [quickstart.md](./quickstart.md).

**Target Platform**: Windows local development. Kafka can run in a local Linux container or already be available.

**Project Type**: A separate `logsense-semantic` command in the existing Python package, alongside ingestion and identity.

**Performance Goals**: One in-flight record per stage process. Deterministic limits on configuration, enabled rules, field lengths, and scanned text per event. No production throughput target.

**Constraints**: Preserve all original JSON values and present key bytes; classify from semantic evidence, never from severity or identity context alone; avoid unrestricted patterns, external inference, and sensitive diagnostics. Save progress only after a completed disposition. At-least-once, with no exactly-once claim.

**Scale/Scope**: One input, one output, and an optional restricted quarantine topic per process. Per-event decisions only; no correlation, deduplication, or cross-event sequence state.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Pre-research**: The repository constitution is an unratified template with no project-specific mandates. Apply the epic's explicit gates: additive upstream compatibility, independent bounded interpretation, deterministic provenance, privacy-safe diagnostics, completed-disposition checkpoints, and automated verification.
- **Post-design**: Pass. The [event contract](./contracts/semantic-event.md) preserves original data and separates statuses from delivery. The [rule contract](./contracts/rules.md) specifies evidence gating and deterministic work limits. The [CLI and delivery contract](./contracts/cli-delivery.md) preserves replay and preview isolation. The [quickstart](./quickstart.md) distinguishes automated outcomes from operator observations. No gate exceptions.

## Project Structure

### Documentation (this feature)

```text
specs/003-semantic-understanding/
|-- spec.md
|-- plan.md
|-- research.md
|-- data-model.md
|-- quickstart.md
`-- contracts/
    |-- cli-delivery.md
    |-- rules.md
    |-- semantic-event.md
    `-- semantic.v1.schema.json
```

### Source Code (repository root)

```text
pyproject.toml                 # Console entry point and generic pack package data
README.md
src/logsense_agent/
|-- event_codec.py             # Shared lossless envelope validation and encoding
|-- stream_config.py           # Shared live settings; caller supplies defaults
|-- stream_runtime.py          # Extracted checkpoint/retry/stop loop
|-- identity/                  # Existing commands and interfaces remain compatible
|   |-- config.py
|   |-- events.py
|   |-- runtime.py
|   `-- transport.py           # Reuse with the shared live setting type
`-- semantic/
    |-- __init__.py
    |-- cli.py
    |-- config.py
    |-- events.py
    |-- resolver.py
    `-- packs/generic-common.yaml
tests/
|-- unit/test_semantic_config.py
|-- unit/test_semantic_events.py
|-- unit/test_semantic_resolver.py
|-- unit/test_semantic_runtime.py
|-- integration/test_semantic_kafka.py
`-- fixtures/semantic/
    |-- rules.yaml
    `-- samples.ndjson
```

**Structure Decision**: Keep rule evaluation, config validation, and event assembly inside the semantic package. Reuse the existing transport rather than adding a second Kafka client loop or relocating the tested transport. Preserve `IdentityStage`, its configuration/event helpers, and their observable contracts while extracting shared behavior. The transport takes common live settings; each stage supplies its own command defaults, decoder, enrichment and counters. Preview never constructs the transport or resolves live secrets.

## Design and delivery sequence

1. Define config and event models and fixture expectations. Establish precise upstream preservation and regress Epic 2's codec. Implement default and custom rules and schema-validated output with broker-free tests.
2. Verify evidence gating, deterministic priority and ambiguity, attribute conversions, and work-limit handling, then expose the same behavior through local preview.
3. Extract and reuse the replay-safe loop, add live publication and sanitized reporting, and test with a dedicated broker and existing Identity tests. Validate the installed wheel contains the default pack.
4. Run the [quickstart](./quickstart.md), the ingestion and identity regressions, and the separately recorded operator exercise.

## Complexity Tracking

No constitution violations or exceptions.
