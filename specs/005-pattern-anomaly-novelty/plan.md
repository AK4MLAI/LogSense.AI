# Implementation Plan: LogSense Agent Pattern, Anomaly, and Novelty Detection

**Branch**: `main` (Git) | **Spec Kit feature**: `005-pattern-anomaly-novelty` | **Date**: 2026-11-30 | **Spec**: [spec.md](./spec.md)

**Input**: Epic 5 specification resolved through the active feature directory.

## Summary

Add a `logsense-pattern` stage that consumes `logs-noise-analyzed` and publishes every valid input to `logs-pattern-analyzed` by default, adding exactly one versioned `pattern_analysis` block. Use deterministic, bounded event-time windows for frequency, optional distribution and configured co-occurrence, and immediate scoped novelty from retained sightings. Completed-window findings ride on the input that closes their scope; silence alone does not produce a finding. Reuse shared delivery and an offline preview for reproducible checks.

## Technical Context

**Language/Version**: Python 3.13 or later under the existing package requirement; Windows x64 pilot.

**Primary Dependencies**: Existing PyYAML, simplejson, and confluent-kafka. Standard-library `datetime`, `decimal`, `fractions`, `hashlib`, and bounded collections for the new stage; existing pytest and jsonschema for tests. No new dependency.

**Storage**: Process-local bounded scopes, observation aggregates, and signature and baseline history. Kafka holds input, output, optional restricted quarantine, and consumer progress. Preview reads ordered local NDJSON. No persistent or distributed detector state.

**Testing**: Broker-free synthetic tests for stage and detector contracts, comparison boundaries, closure, warm-up, expiry, atomic state changes and isolation, traceability, and deterministic preview. Dedicated Kafka integration and previous-stage regressions. Operator observations are measured separately.

**Target Platform**: Windows local development with a dedicated local or containerized broker for live checks; preview is broker-free.

**Project Type**: A separate `logsense-pattern` console command and stage within the existing Python package.

**Performance Goals**: One in-flight input per process. Bound aggregate work by configured scope, group, window, and rule limits. Do not retain event bodies or scan across arbitrary elapsed intervals. Default to 128 scopes per detector, 1,024 frequency groups process-wide, 4,096 novelty signatures, at most four empty catch-up windows per scope per observation, and 32 attached findings per input. No production throughput target.

**Constraints**: Preserve all original decoded values and present keys. Do not infer identity, cause, severity, or incident status, and never suppress a valid event. Comparisons are exact before display rounding. Preserve confirmed-disposition checkpoints and privacy-safe diagnostics.

**Scale/Scope**: One input, one output, and an optional restricted quarantine topic per process. Reproducibility is for a fixed input order and starting state, not for different partition interleavings. No output without a carrier, no exactly-once counts, and no alerting, sequence discovery, request correlation, or causal analysis.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Pre-research**: The repository constitution is an unratified template with no project-specific mandates. Apply the spec's gates: additive compatibility, deterministic and traceable findings, bounded and isolated detector state, confirmed dispositions, privacy-safe diagnostics, and automated verification.
- **Post-design**: Pass. The [event contract](./contracts/pattern-event.md) preserves data while separating findings and severity. The [data model](./data-model.md) and [config contract](./contracts/analysis-config.md) bound state, coverage, and detector work and distinguish unavailable evidence. The [CLI contract](./contracts/cli-delivery.md) preserves replay and preview isolation. The [quickstart](./quickstart.md) covers SC-001 through SC-005. No gate exceptions.

## Project Structure

### Documentation (this feature)

```text
specs/005-pattern-anomaly-novelty/
|-- spec.md
|-- plan.md
|-- research.md
|-- data-model.md
|-- quickstart.md
`-- contracts/
    |-- analysis-config.md
    |-- cli-delivery.md
    |-- pattern-event.md
    `-- pattern-analysis.v1.schema.json
```

### Source Code (repository root)

```text
pyproject.toml                  # Add logsense-pattern entry point
README.md                       # Explain live operation and preview
src/logsense_agent/
|-- config.py                   # Share opt-in precise numeric YAML loading
|-- event_codec.py              # Reuse envelope validation and precise encoding
|-- event_evidence.py           # Share versioned Identity and Semantic evidence with Epic 4
|-- stream_config.py            # Reuse with Epic 5 defaults
|-- stream_runtime.py           # Reuse delivery loop, reporting hook and preview
|-- identity/transport.py       # Reuse Kafka transport
`-- pattern/
    |-- __init__.py
    |-- cli.py
    |-- config.py
    |-- events.py
    |-- state.py
    |-- detectors.py
    `-- analyzer.py
tests/
|-- unit/test_pattern_config.py
|-- unit/test_pattern_analysis.py
|-- unit/test_pattern_runtime.py
|-- integration/test_pattern_kafka.py
`-- fixtures/pattern/
    |-- analysis.yaml
    `-- samples.ndjson
```

**Structure Decision**: Keep window and detection state inside `pattern`. Compose small detector evaluators through a single analyzer per run; each handles an isolated observation update. Reuse the Epic 4 runtime extension for report fields. Reuse or extract existing upstream evidence selection and the opt-in decimal YAML parser where the semantics match, preserving Epic 4's existing evidence, settings, and output. Do not change upstream public contracts or introduce another transport.

## Design and delivery sequence

1. Establish additive schema, configuration, and test fixtures. Verify supported input versions, byte-preserving message keys, and exact value round-tripping.
2. Verify scope admission, window completeness and closure, bounded catch-up, exact frequency thresholds and baseline warm-up. Add immediate novelty and its history-loss safeguards.
3. Add opt-in distribution and co-occurrence, deterministic evidence and finding IDs, output bounds, and separate severity mapping.
4. Wire preview and live operation through the shared runtime. Run broker-free and dedicated Kafka suites, previous-stage regressions, and the timed operator exercise when operators are available.

## Complexity Tracking

No constitution violations or exceptions.
