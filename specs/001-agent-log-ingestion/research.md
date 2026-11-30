# Phase 0 Research: LogSense Agent Foundation and Log Ingestion

## Runtime and packaging

- **Decision**: Use CPython 3.13 on Windows x64 as the pilot baseline, one `src/` package, a setuptools-based `pyproject.toml`, and a `logsense-agent` console script installed with pip into a virtual environment. Use the standard library for the CLI, time, file I/O, logging, and typed data models.
- **Rationale**: Python 3.13 is available on the development machine (`py -0p`). The [Python Packaging User Guide](https://packaging.python.org/en/latest/guides/writing-pyproject-toml/) defines project dependencies and console entry points without a separate launcher. The source layout keeps local acceptance runs on the installed entry point.
- **Alternatives considered**: A dependency-manager-specific workflow, multiple packages, or an application framework. None is needed for one local command with two runtime dependencies.

## Configuration and security

- **Decision**: Use PyYAML's safe loader semantics and explicit validation into typed configuration. Reject duplicate mapping keys, unknown fields, wrong types, and unknown source, parser, or key strategy names before reading a source. Offer plaintext for a local development broker and a narrow, documented TLS/SASL-over-TLS configuration for other setups. Resolve SASL credentials from named environment variables.
- **Rationale**: [PyYAML's documentation](https://pyyaml.org/wiki/PyYAMLDocumentation#loading-yaml) distinguishes safe loading from arbitrary Python object construction. Post-load validation gives predictable operator errors; duplicate keys must be rejected during loading rather than silently overwritten. A narrow broker configuration keeps retry guarantees and secret handling under the agent's control.
- **Alternatives considered**: A general schema framework, arbitrary broker property pass-through, or inline secrets in YAML. These increase dependencies, make behavior hard to guarantee, or risk exposing secrets.

## File following and record boundaries

- **Decision**: Follow regular local UTF-8 files using bounded binary reads with a byte cursor per source. Preserve CRLF/LF and incomplete lines across polls; decode complete logical records strictly. Start at the current byte end by default and at zero when explicitly configured or when a source known to be missing first appears. Retry temporary read failures at the in-memory cursor. Reject invalid encoding or an undeliverably large record visibly; do not emit replacement text or a truncated event. Do not promise rotation recovery or checkpoint replay.
- **Rationale**: [Python's I/O documentation](https://docs.python.org/3/library/io.html) distinguishes binary byte positions from text decoding and possible newline translation. UTF-8 allows framing on LF without interpreting arbitrary content or normalizing the original text. Binary reads also support reproducible offsets across Windows newline conventions and split writes.
- **Alternatives considered**: Re-read files, use a platform-specific watcher, or read text with default newline translation or substitution for undecodable bytes. These risk duplicate work, platform coupling, or losing the original text and byte positions.

## Java and Spring Boot parsing

- **Decision**: Keep parsing off unless opted in. The `java` profile enables multiline recognition and interpretation for two anchored header families: Spring Boot default-style headers with date, time, level, PID, `---`, optional application/group brackets, thread, logger and `:`; and time-only Java headers with thread, level, logger and ` - `. Recognize Java exception declarations, `at` frames, nested `Caused by:` and `Suppressed:` entries, and abbreviated `... N more` or `... N common frames omitted` continuations. Emit at the next boundary, after 1,000 ms of inactivity at observed EOF, or at shutdown.
- **Rationale**: [Spring Boot's logging documentation](https://docs.spring.io/spring-boot/reference/features/logging.html#features.logging.log-format) explains header fields and optional brackets. [Java's `Throwable` documentation](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/lang/Throwable.html#printStackTrace()) defines stack frames and chained exceptions. A conservative recognizer preserves unknown lines rather than attaching unrelated text. Parse complete offset-bearing timestamps into UTC; time-only or zone-less headers cannot supply an authoritative event timestamp.
- **Alternatives considered**: Treat all non-headers as continuations, assume the local timezone, or require a universal Java format. These choices would merge unrelated records, invent metadata, or reject valid inputs.

## Event representation and runtime control

- **Decision**: Publish a single UTF-8 JSON object per event; use UUIDv4 identifiers, UTC RFC 3339 timestamps, version `1.0`, omitted unavailable interpreted fields, and additive attributes. Keep record state per source, with one cooperative runtime loop and separate collection, assembly, parsing, event, and publishing boundaries. A `SIGINT` (Ctrl+C) or registered `SIGTERM` handler requests stop; cleanup runs in the main loop, not in the handler.
- **Rationale**: The [JSON Schema 2020-12 specification](https://json-schema.org/draft/2020-12) supports an inspectable consumer contract without a runtime validation framework. [Python's signal documentation](https://docs.python.org/3/library/signal.html#signal.signal) describes main-thread handlers and signals available on Windows. The loop can visit sources fairly in bounded steps, service broker callbacks during quiet periods, and coordinate shutdown against one deadline.
- **Alternatives considered**: An async framework, per-source threads, a schema registry, or a persistent queue. The local pilot does not require the synchronization, deployment, or replay complexity.

## Kafka delivery and recovery

- **Decision**: Use one `confluent-kafka` 2.16.x `Producer`, starting with 2.16.2, with `acks=all`, idempotence, and client-managed retry. Poll throughout the run; call a record confirmed only on its successful delivery callback. Use a 10-second client delivery timeout and a bounded in-memory producer queue (1,000 messages or 16 MiB, whichever limit is reached first). Hold at most one serialized event outside the queue during normal backpressure, pausing file reads rather than dropping it on a full queue. Do not retry terminal callbacks at the application layer. At shutdown allow delivery for up to 5 seconds from the stop request, then purge outstanding producer work and serve callbacks within a total 10-second local shutdown deadline.
- **Rationale**: The [package files](https://pypi.org/project/confluent-kafka/2.16.2/#files) include CPython 3.13 Windows x64 wheels. The [producer API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#producer) distinguishes enqueue, callback, flush, and purge. The [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) and [delivery guide](https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md) explain the queue caps, client-managed retries, idempotence, and ambiguous in-flight outcomes. Report waiting and terminal dispositions without claiming individual internal retry attempts or certainty that an unconfirmed event was never stored.
- **Alternatives considered**: Flush per record, implement a second retry queue, block startup on a broker preflight, or persist pending events to disk. These would reduce throughput, risk duplicate sends, prevent recovery from outages at startup, or exceed the pilot scope.

## Local broker and acceptance tooling

- **Decision**: Use a user-provided reachable Kafka broker or the official standalone Apache Kafka container from the [Apache Kafka quickstart](https://kafka.apache.org/quickstart), with explicit topic creation and a console consumer. Restrict the example's host listener to loopback. Keep the agent independent of Docker.
- **Rationale**: One broker is sufficient to verify real append-to-Kafka delivery and repeatable temporary outages. A console consumer checks the actual published JSON and Kafka key, independently of operational logs.
- **Alternatives considered**: Include a broker deployment in the application, add a second Python Kafka client for acceptance, or use a mock as proof of end-to-end recovery. None is needed for the Windows pilot.

## Verification scope

- **Decision**: Define a Windows manual acceptance guide and keep collection, parsing, and delivery independently testable. Track automated coverage as follow-up, as required by the epic. Treat the sample counts and time limits as acceptance cases, not production capacity targets.
- **Rationale**: The acceptance criteria require real appended files, broker acknowledgements, outage recovery, and a bounded exit; a synthetic benchmark or configuration-only check cannot prove those outcomes.
- **Alternatives considered**: Declare the design verified by reviewing artifacts alone, or expand this phase into implementation and automated coverage. Neither matches the requested planning scope.
