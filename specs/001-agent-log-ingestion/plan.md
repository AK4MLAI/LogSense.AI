# Implementation Plan: LogSense Agent Foundation and Log Ingestion

**Branch**: `main` (Git) | **Spec Kit feature**: `001-agent-log-ingestion` | **Date**: 2026-11-30 | **Spec**: [spec.md](./spec.md)

**Input**: EPIC-001 specification, resolved through the active feature directory.

## Summary

Build a Windows-first Python CLI that follows one or more configured UTF-8 files, assembles and optionally interprets Java/Spring Boot entries, and publishes versioned JSON events to Kafka without changing raw log text. Use a single runtime loop to keep cursor state, parsing, broker acknowledgements, and shutdown independent. Bound in-memory delivery, make failures and unconfirmed delivery visible, and do not promise replay after a process restart.

## Technical Context

**Language/Version**: CPython 3.13 (Windows x64 pilot baseline); typed standard-library data models and `argparse`.

**Primary Dependencies**: PyYAML 6.0.3 or later within 6.x; `confluent-kafka` 2.16.2 or later within 2.16.x; setuptools and pip for packaging and local installation.

**Storage**: Configured local text files are the inputs; Kafka is the destination. Source cursors, incomplete records, and pending deliveries are in memory only.

**Testing**: [Manual acceptance guide](./quickstart.md) for the pilot; independent collection, parsing, event, and delivery contracts make future automated tests possible. The requested automated test work remains a follow-up.

**Target Platform**: Windows development machine with regular local files; avoid Windows-specific path logic. Linux and production support are not validated here.

**Project Type**: One installable CLI package with reusable ingestion components.

**Performance Goals**: Incremental bounded reads, fair progress across sources, and the 100-record no-duplicate acceptance check. No production throughput or latency claim.

**Constraints**: Exact raw text; no secrets or payloads in operational errors; broker callbacks required for confirmed delivery; 10-second client delivery timeout and 10-second overall shutdown deadline; no durable buffering or guaranteed rotation/restart recovery.

**Scale/Scope**: One foreground agent process, multiple configured local files, one configured Kafka destination, and one optional Java parser profile.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Pre-research**: The repository constitution is an unratified template with no project-specific mandates. Apply the epic's explicit gates: local-first operation, raw-text fidelity, independently testable boundaries, observable loss and recoverable outages, and deferred automated tests.
- **Post-design**: Pass. The [data model](./data-model.md) and [event contract](./contracts/event-envelope.md) keep source text and interpreted data separate. The [CLI contract](./contracts/cli-config.md) makes failure and shutdown behavior explicit. The [quickstart](./quickstart.md) covers the specified acceptance outcomes without claiming runtime verification. No exception to the epic's scope or constraints is needed.

## Project Structure

### Documentation (this feature)

```text
specs/001-agent-log-ingestion/
|-- spec.md
|-- plan.md
|-- research.md
|-- data-model.md
|-- quickstart.md
`-- contracts/
    |-- cli-config.md
    |-- event-envelope.md
    `-- log-event.v1.schema.json
```

### Source Code (repository root)

```text
pyproject.toml
README.md
src/
`-- logsense_agent/
    |-- cli.py
    |-- config.py
    |-- runtime.py
    |-- records.py
    |-- assembly.py
    |-- events.py
    |-- publisher.py
    |-- sources/
    |   |-- base.py
    |   `-- file.py
    `-- parsers/
        |-- base.py
        `-- java.py
```

**Structure Decision**: One installable package. The CLI loads configuration and delegates lifecycle to the runtime. Adapters yield positional input without knowing parser or broker settings; assembly emits logical records. The parser sees records, not files or Kafka. Event construction and Kafka delivery consume the corresponding common types. Add future implementations at the source, parser, or publisher boundary rather than creating a plugin framework now.

## Design and delivery sequence

1. **Foundation**: Package the CLI, validate config before collection, define common source/parser records and event/delivery types, and establish separate agent logging. See the [CLI and configuration contract](./contracts/cli-config.md).
2. **Collection and interpretation**: Implement regular-file following, byte offsets and temporary recovery. Group supported multiline entries per source and keep unknown content collectible. Use the record/status rules in the [data model](./data-model.md) and [research](./research.md).
3. **Kafka and lifecycle**: Serialize and enqueue one event per logical record. Track acknowledgements separately from enqueues, apply backpressure on a full queue, and keep polling even when files are idle. Stop reads on signal, finalize collected records, and apply one shutdown deadline to all sources and deliveries.
4. **Operator handoff**: Document setup and known limitations in the repository README and use the [quickstart](./quickstart.md) for later acceptance. Automated tests are a separate work item; `/speckit-tasks` can now derive the implementation tasks.

## Complexity Tracking

No constitution violations or exceptions.
