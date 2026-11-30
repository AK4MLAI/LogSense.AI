# Implementation Plan: LogSense Agent Noise and Repetition Analysis

**Branch**: `main` (Git) | **Spec Kit feature**: `004-noise-repetition-analysis` | **Date**: 2026-11-30 | **Spec**: [spec.md](./spec.md)

**Input**: Epic 4 specification resolved through the active feature directory.

## Summary

Add a `logsense-noise` stage that consumes Epic 3 events from `logs-semantic` and publishes every valid event to `logs-noise-analyzed` by default. It adds a versioned block with deterministic repetition groups, fixed-window metrics, and an independent policy decision with evidence. Reuse the shared stream runtime and Kafka delivery behavior. A broker-free preview uses the same analyzer and event codec.

## Technical Context

**Language/Version**: Python 3.13 x64 for the Windows pilot; maintain the package's existing Python minimum.

**Primary Dependencies**: Existing PyYAML, simplejson, and confluent-kafka; add `google-re2>=1.1.20251105,<1.2` for bounded message normalization during implementation. Existing pytest and jsonschema for tests. See [research.md](./research.md).

**Storage**: One in-memory aggregate and one expiry entry per tracked group. Kafka holds the input, output, optional restricted quarantine, and consumer progress. Preview reads local NDJSON; no persistent analysis state.

**Testing**: Broker-free tests for configuration, pattern limits, schema, preserved values, grouping, windows and expiry, policy decisions, and deterministic preview. Live integration tests on a dedicated local Kafka broker plus prior-stage regressions. Operator validation is separate. See [quickstart.md](./quickstart.md).

**Target Platform**: Windows local development with a dedicated local or containerized Kafka broker; preview needs no broker.

**Project Type**: A separate CLI and stream stage in the existing Python package.

**Performance Goals**: One in-flight record per stage process. Default 10,000 live groups; no per-occurrence buffers. Cap normalization at 16 rules, 16 KiB per intermediate representation, and 256 total replacements per event. No production throughput target.

**Constraints**: Preserve all input values and present key bytes. Repetition and noise must remain separate; no implicit failure or frequency-only noise decision, event suppression, or sensitive diagnostics. Save progress only after a completed disposition. At-least-once delivery; no exactly-once counts.

**Scale/Scope**: One configured input and output and an optional restricted quarantine topic per process. Exact counts cover observations retained in one process, not distinct events or a distributed history. No anomaly detection, AI interpretation, or causal claims.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Pre-research**: The repository constitution is an unratified template with no project-specific mandates. Apply the spec's gates: additive compatibility, independent and deterministic grouping and classification, bounded work and state, privacy-safe diagnostics, completed-disposition checkpoints, and verification.
- **Post-design**: Pass. The [event contract](./contracts/noise-event.md) preserves data and separates statuses. The [configuration contract](./contracts/analysis-config.md) bounds normalization and prevents implicit noise labels. The [data model](./data-model.md) bounds state and defines exact counting, expiry, and restart semantics. The [CLI and delivery contract](./contracts/cli-delivery.md) preserves replay, preview isolation, and sanitized reporting. The [quickstart](./quickstart.md) covers SC-001 through SC-005. No gate exceptions.

## Project Structure

### Documentation (this feature)

```text
specs/004-noise-repetition-analysis/
|-- spec.md
|-- plan.md
|-- research.md
|-- data-model.md
|-- quickstart.md
`-- contracts/
    |-- analysis-config.md
    |-- cli-delivery.md
    |-- noise-event.md
    `-- noise-analysis.v1.schema.json
```

### Source Code (repository root)

```text
pyproject.toml                  # Add logsense-noise entry point and RE2 dependency
README.md                       # Describe live and preview operation
src/logsense_agent/
|-- event_codec.py              # Reuse envelope validation and precise encoding
|-- stream_config.py            # Reuse live configuration with Epic 4 defaults
|-- stream_runtime.py           # Reuse lifecycle and add optional reporting details
|-- identity/transport.py       # Reuse the existing Kafka transport
`-- noise/
    |-- __init__.py
    |-- cli.py
    |-- config.py
    |-- events.py
    |-- normalization.py
    |-- state.py
    |-- policy.py
    `-- analyzer.py
tests/
|-- unit/test_noise_config.py
|-- unit/test_noise_analysis.py
|-- unit/test_noise_runtime.py
|-- integration/test_noise_kafka.py
`-- fixtures/noise/
    |-- analysis.yaml
    `-- samples.ndjson
```

**Structure Decision**: Keep Epic 4 evidence extraction, grouping, aggregation, and policy logic within `noise`. Compose them through one analyzer per preview or live process. Reuse the existing stream loop and transport rather than implementing a second offset or retry workflow. Add an opt-in reporting surface for analyzer counters and the active-group gauge, with separate delivery-failure accounting; leave existing Identity and Semantic behavior and reporting unchanged.

## Design and delivery sequence

1. Establish fixture expectations and test schema, grouping settings, policy definitions, and safe normalization. Verify dependency installation on Windows x64; compare original decoded values and key handling with the shared codec.
2. Implement and verify deterministic group IDs, window boundaries, exact metrics, threshold crossing, expiry, capacity, and policy precedence. Cover unknown, partial, and disabled results and compare repeated fixture runs apart from completion timestamps.
3. Add broker-free preview and wire live operation to the existing runtime. Verify default and custom topics, reporting, at-least-once replay, stop deadlines, and no suppression. Re-run prior-stage suites.
4. Run the [quickstart](./quickstart.md) and record actual results. Report SC-005 separately if the two first-time operators are unavailable.

## Complexity Tracking

No constitution violations or exceptions.
