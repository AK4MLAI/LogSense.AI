# Implementation Plan: LogSense Agent Identity Sensing

**Branch**: `main` (Git) | **Spec Kit feature**: `002-identity-sensing` | **Date**: 2026-11-30 | **Spec**: [spec.md](./spec.md)

**Input**: Epic 2 Identity Sensing specification, resolved through the active feature directory.

## Summary

Add a standalone identity stage inside the existing LogSense package. The stage consumes Log Event 1.0, resolves six independent dimensions from configured evidence, and publishes the original event plus a versioned identity result. Operators can run the same resolver locally without Kafka. Live processing confirms a delivery or records an intentional invalid-input disposition before saving progress; it may replay an event after a failure, but cannot silently skip a failed valid delivery.

## Technical Context

**Language/Version**: CPython 3.13, Windows x64 pilot; typed standard-library models and `argparse`.

**Primary Dependencies**: Existing PyYAML 6.x and `confluent-kafka` 2.16.x; `simplejson>=3.20,<4` for precise round trips. Test-only `pytest>=8.3,<10` and `jsonschema>=4.23,<5`.

**Storage**: Kafka input, output, optional restricted quarantine, and consumer-group checkpoints. Local YAML and optional NDJSON preview files; no local database or durable queue.

**Testing**: Broker-free unit and contract tests; integration tests against a dedicated local Kafka broker with disposable topics and groups; separate timed operator handoff. See [quickstart.md](./quickstart.md).

**Target Platform**: Windows local development; broker may run in a local Linux container or already be available.

**Project Type**: A second CLI in the existing installable Python package.

**Performance Goals**: One in-flight record per stage process; bounded input prefetch, retry, and shutdown. Prioritize visible outcomes and replay correctness over throughput; no production throughput guarantee.

**Constraints**: Preserve all original JSON values and present key bytes; rule decisions must be deterministic and explainable; no payloads, sensitive evidence values, or secrets in diagnostics. Do not advance consumer progress across an input without a completed disposition. No exactly-once claim or new external inference service.

**Scale/Scope**: One foreground stage per process, one input topic and one normal output, optional quarantine, independent consumer groups, and six dimensions under the first identity schema version.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Pre-research**: The repository constitution is an unratified template with no project-specific mandates. Apply the epic's explicit gates: additive Epic 1 compatibility, independent deterministic resolution, privacy-safe diagnostics, commit after completed disposition, and automated verification.
- **Post-design**: Pass. The [event contract](./contracts/identified-event.md) specifies preservation and provenance. The [delivery contract](./contracts/delivery.md) gates commits and handles startup fallback, group changes, and deadlines. The [CLI contract](./contracts/cli-config.md) separates preview from Kafka. The [quickstart](./quickstart.md) defines broker-backed, broker-free, and operator acceptance. No gate exceptions.

## Project Structure

### Documentation (this feature)

```text
specs/002-identity-sensing/
|-- spec.md
|-- plan.md
|-- research.md
|-- data-model.md
|-- quickstart.md
`-- contracts/
    |-- cli-config.md
    |-- delivery.md
    |-- identified-event.md
    `-- identity.v1.schema.json
```

### Source Code (repository root)

```text
pyproject.toml
README.md
src/logsense_agent/
|-- config.py                  # Reuse shared YAML and connection validation
`-- identity/
    |-- __init__.py
    |-- cli.py
    |-- config.py
    |-- events.py              # Decode, validate, and enrich without mutation
    |-- resolver.py            # Candidate collection, normalization, decisions
    |-- transport.py           # Kafka consumer, delivery reports, checkpoints
    `-- runtime.py             # Processing state, lifecycle, reporting
tests/
|-- unit/test_identity_config.py
|-- unit/test_identity_events.py
|-- unit/test_identity_resolver.py
|-- unit/test_identity_runtime.py
|-- integration/test_identity_kafka.py
`-- fixtures/identity/
    |-- rules.yaml
    `-- samples.ndjson
```

**Structure Decision**: The identity transport accepts opaque keys and does not change the existing ingestion publisher. Preview calls the shared event decoder and resolver without instantiating the transport. Keep rule semantics within the identity subpackage and use the smallest test seams necessary to inject an acknowledgement, rejection, rebalance, or stop.

## Design and delivery sequence

1. Define the [configuration](./contracts/cli-config.md) and [identity schema](./contracts/identity.v1.schema.json), precise event round trips, and fixtures for all statuses. Implement the resolver and preview with broker-free tests.
2. Connect live consumption and publishing using the [delivery contract](./contracts/delivery.md). Verify progress after acknowledgement, uncommitted replay, consumer groups, startup fallback, and both invalid-input policies.
3. Finish bounded stop and privacy-safe counters. Run the existing ingestion smoke path to check compatibility, then the [quickstart](./quickstart.md) and two-operator exercise before claiming all acceptance criteria are met.

## Complexity Tracking

No constitution violations or exceptions.
