# Implementation Plan: Root-Cause and Recoverability Analysis

**Branch**: `main` (Git) | **Spec Kit feature**: `007-root-cause-recoverability` | **Date**: 2026-12-01 | **Spec**: [spec.md](./spec.md)

**Input**: Epic 7 specification resolved through the active feature directory.

## Summary

Add a `logsense-root-cause` stage between `logs-correlated` and `logs-root-cause-analyzed`. Preserve every supported input and attach one versioned snapshot with scoped, rule-backed findings and a separate recovery result. Only Epic 6 opening and confirmed members contribute evidence. Use bounded run-local history, explicit missing-evidence decisions, and the shared live delivery and preview workflow. Never execute remediation or claim a confirmed root cause.

## Technical Context

**Language/Version**: Python 3.13 or later, matching the existing package; Windows x64 pilot.

**Primary Dependencies**: Existing PyYAML, simplejson, confluent-kafka, optional configured extraction with google-re2, and pytest plus jsonschema for tests. No new dependencies.

**Storage**: Bounded process-local observation progress and per-group references, count positions, and approved typed facts. No raw event history, persistent analysis state, or distributed store. Kafka retains streams and checkpoints.

**Testing**: Broker-free synthetic rule, lifecycle, schema, transport failure, application-clock-boundary, and reproducibility tests; dedicated local Kafka integration; previous-stage regression tests; two independent timed operator checks for SC-006.

**Target Platform**: Windows local development. Preview uses local files only; integration uses a dedicated local or containerized broker.

**Project Type**: Console command and streaming stage in the existing `logsense-agent` package.

**Performance Goals**: Keep one input in flight; look up the assigned group directly; bound rule checks, retained observations, fact size, and result evidence. Never scan historical logs. Verify preservation across at least 1,000 supported events; no production throughput guarantee.

**Constraints**: Facts and inferences are separate; no causality from time or co-occurrence alone, no cross-group evidence, no numerical confidence, and no ML/DL, LLM, or RAG. Preserve exact decoded content and present keys. Do not copy private values into additions or diagnostics. Keep shared delivery acknowledgements and checkpoints.

**Scale/Scope**: One input, one output, and optional restricted quarantine per process. Matching order, settings, and initial state are required for reproducibility. Route related observations from a coherent upstream correlation context to the same analyzer; no global ordering, durable group identity, or restart continuity.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Before research: Pass.** The [constitution](../../.specify/memory/constitution.md) is an unratified template with no project-specific mandates. Apply the spec's additive compatibility, scope isolation, explainability, determinism, bounded state, privacy, and replay gates.
- **After design: Pass.** The [event contract and schema](./contracts/root-cause-event.md) preserve source data and require decision evidence. The [data model](./data-model.md) and [config contract](./contracts/analysis-config.md) bound state and make incomplete evidence and conflicting recovery explicit. The [delivery contract](./contracts/cli-delivery.md) preserves the shared replay semantics; the [quickstart](./quickstart.md) covers SC-001 through SC-006. No exceptions.

## Project Structure

### Documentation (this feature)

```text
specs/007-root-cause-recoverability/
|-- spec.md
|-- plan.md
|-- research.md
|-- data-model.md
|-- quickstart.md
`-- contracts/
    |-- analysis-config.md
    |-- root-cause-event.md
    |-- root-cause-analysis.v1.schema.json
    `-- cli-delivery.md
```

### Source Code (repository root)

```text
pyproject.toml                          # Register logsense-root-cause
README.md                               # Document stage, configuration, and validation
src/logsense_agent/
|-- event_codec.py                      # Reuse codec; opt into base-only envelope validation
|-- event_evidence.py                   # Reuse safe extraction primitives
|-- stream_config.py                    # Reuse live configuration
|-- stream_runtime.py                   # Reuse preview, delivery, and reports
|-- identity/transport.py               # Reuse Kafka transport
`-- root_cause/
    |-- __init__.py
    |-- cli.py
    |-- config.py
    |-- events.py
    |-- rules.py
    |-- state.py
    `-- analyzer.py
tests/
|-- unit/test_root_cause_config.py
|-- unit/test_root_cause_analysis.py
|-- unit/test_root_cause_runtime.py
|-- integration/test_root_cause_kafka.py
`-- fixtures/root_cause/
    |-- analysis.yaml
    `-- samples.ndjson
```

**Structure Decision**: Keep membership validation, evidence mapping, and result construction in `events`, pure rule and recovery evaluation in `rules`, bounded mutation in `state`, and ordering and fault isolation in `analyzer`. Use the shared transport and stream contracts without changing public contracts for previous stages. `analysis.yaml` is the documented first-release example pack.

## Design and delivery sequence

1. Establish additive serialization, schema validation, typed config and an example pack. Verify precise upstream preservation, collision, and key behavior, including malformed optional enrichments.
2. Verify eligible membership, evidence provenance, typed matching, subject aggregation, contradiction and strength, and independent recovery. Cover non-time relationships, unsupported pattern carrier claims, and positive-vs-conflicting recovery.
3. Enforce deterministic scope progress, boundaries, count-gap detection, admission refusal, atomic state transition, and explanation budgets. Verify exact thresholds and independent scopes.
4. Wire preview, live delivery, and diagnostics. Verify retry/replay, both invalid-input policies, controlled stop, 1,000-record preservation, prior stages, and the operator exercise.

## Complexity Tracking

No constitution violations or exceptions.
