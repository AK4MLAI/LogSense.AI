# Implementation Plan: Transaction and Request Correlation

**Branch**: `main` (Git) | **Spec Kit feature**: `006-transaction-request-correlation` | **Date**: 2026-11-30 | **Spec**: [spec.md](./spec.md)

**Input**: Epic 6 specification resolved through the active feature directory.

## Summary

Add a `logsense-correlate` stage that consumes `logs-pattern-analyzed` and publishes every supported input to `logs-correlated` by default, adding exactly one versioned `correlation` block. Use explicit scoped identifiers, bounded process-local groups, and deterministic evidence to distinguish confirmed membership from a probable or unresolved relationship. Reuse shared live delivery and broker-free preview. Do not rewrite prior outputs or draw causal conclusions.

## Technical Context

**Language/Version**: Python 3.13 or later under the existing package requirement; Windows x64 pilot.

**Primary Dependencies**: Reuse PyYAML, simplejson, confluent-kafka, google-re2 (optional configured identifier format checks), pytest, and jsonschema. No new dependency.

**Storage**: Bounded process-local scopes, group summaries, identifier index, and evidence references; no retained raw events or persistent/distributed group state. Kafka holds input, output, restricted quarantine when enabled, and consumer progress.

**Testing**: Broker-free synthetic tests for mapping, configuration, resolution, schema, boundaries, state atomicity, determinism, preview, and injected transport failures. Dedicated Kafka integration and previous-stage regressions. Independent timed operator checks for SC-005.

**Target Platform**: Windows local development and a dedicated local or containerized broker for live checks. Preview only needs the installed package and local files.

**Project Type**: A `logsense-correlate` console command and stage in the existing Python package.

**Performance Goals**: One in-flight input per process. Look up candidates by scoped rule keys and retained aliases, not by walking event histories. Bound identifier lengths, configuration sizes, scope count, active groups, per-group detail, and emitted evidence. Validate preservation across at least 1,000 valid records; no production throughput target.

**Constraints**: Preserve all original decoded values and present keys. Time alone never confirms or qualifies an association. No silent merges, time-order inference, or application-language assumptions. Reuse confirmed-disposition checkpoints and sanitize diagnostics.

**Scale/Scope**: One input, one output, and an optional restricted quarantine topic per process. Reproducibility requires the same ordered inputs, settings, and initial state. Operations spanning services must reach the same running stage instance and configured scope. No exact-once membership counts or restart continuity guarantee.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Pre-research: Pass.** The constitution is an unratified template with no project-specific mandates. Apply the spec's gates: additive compatibility, deterministic and traceable decisions, bounded state, uncertainty without unsupported membership, replay-safe delivery, and privacy-safe diagnostics.
- **Post-design: Pass.** The [event contract](./contracts/correlation-event.md) preserves data and separates evidence, references, and membership. The [data model](./data-model.md) and [config contract](./contracts/correlation-config.md) bound state and distinguish ambiguous, incomplete, and failed evaluation. The [delivery contract](./contracts/cli-delivery.md) preserves replay and preview isolation; the [quickstart](./quickstart.md) covers SC-001 through SC-005. No gate exceptions.

## Project Structure

### Documentation (this feature)

```text
specs/006-transaction-request-correlation/
|-- spec.md
|-- plan.md
|-- research.md
|-- data-model.md
|-- quickstart.md
`-- contracts/
    |-- correlation-config.md
    |-- correlation-event.md
    |-- correlation.v1.schema.json
    `-- cli-delivery.md
```

### Source Code (repository root)

```text
pyproject.toml                          # Register logsense-correlate
README.md                               # Document stage, configuration, and validation
src/logsense_agent/
|-- event_codec.py                      # Reuse envelope validation and precise encoding
|-- stream_config.py                    # Reuse with Epic 6 defaults
|-- stream_runtime.py                   # Reuse preview, delivery, and reporting
|-- identity/transport.py               # Reuse Kafka transport
`-- correlation/
    |-- __init__.py
    |-- cli.py
    |-- config.py
    |-- events.py
    |-- rules.py
    |-- state.py
    `-- analyzer.py
tests/
|-- unit/test_correlation_config.py
|-- unit/test_correlation_analysis.py
|-- unit/test_correlation_runtime.py
|-- integration/test_correlation_kafka.py
`-- fixtures/correlation/
    |-- correlation.yaml
    `-- samples.ndjson
```

**Structure Decision**: Keep correlation state and rule evaluation inside the new stage. Make rule evaluation read-only and apply a validated state change once through the analyzer. Reuse the shared processing loop, transport, configuration, and serialization without changing upstream public contracts. Use explicit field extraction and the existing evidence/version conventions rather than interpreting message text or treating prior findings as grouping evidence.

## Design and delivery sequence

1. Establish additive schema, validated configuration, and synthetic fixtures. Verify supported input versions, precise value round-tripping, and key behavior.
2. Verify deterministic resolution and evidence for exact, composite, and parent-child rules. Cover scope and trace isolation, precedence, unresolved parents, ambiguous candidates, and optional probable references.
3. Enforce event-time boundaries, expiry, deterministic eviction, capacity limits, and atomic state updates. Verify replay determinism, missing evidence, and output bounds.
4. Wire preview and Kafka operation through the shared runtime. Run broker-free and dedicated Kafka suites, previous-stage regressions, and the timed operator exercise when operators are available.

## Complexity Tracking

No constitution violations or exceptions.
