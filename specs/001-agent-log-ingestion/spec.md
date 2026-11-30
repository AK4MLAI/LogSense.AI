# Feature Specification: LogSense Agent Foundation and Log Ingestion

**Feature Branch**: `main` (current branch; no feature branch created)

**Created**: 2026-11-30

**Status**: Draft

**Input**: EPIC-001: Establish LogSense Agent and reliably collect local application logs for downstream use, beginning with Java and Spring Boot without requiring changes to the applications.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Start collecting local logs (Priority: P1)

As a LogSense developer, I want to configure local log files and start the agent from the command line so that new records reach the configured Kafka topic without changing the source applications.

**Why this priority**: Continuous, configurable delivery is the foundation for all later LogSense capabilities.

**Independent Test**: Start the agent with two local text files and an available Kafka topic. Append distinct records to each file and inspect the resulting events and agent status without enabling parsing.

**Acceptance Scenarios**:

1. **Given** a valid configuration with multiple file sources, **When** the developer starts the agent with that configuration, **Then** the agent reports startup, identifies each active source, and remains running while collecting.
2. **Given** a file already contains records and the default start position is selected, **When** the agent starts and new records are appended, **Then** only the appended records are published, exactly once per append during normal, uninterrupted operation.
3. **Given** a file already contains records and the start-from-beginning option is selected, **When** the agent starts and the file grows, **Then** both the existing and appended records are published without repeated reads during normal operation.
4. **Given** the developer changes the configured topic or message key strategy, **When** the agent publishes records, **Then** delivery uses the selected topic and keys without a source change; the documented defaults are `logs-raw` and source identifier.
5. **Given** a configuration cannot be loaded or is invalid, such as a missing required broker or source setting, duplicate source identifiers, or an unknown source type, **When** the developer starts the agent, **Then** it identifies the problem, starts no ingestion, and exits with a non-zero status.

---

### User Story 2 - Preserve and interpret mixed-format logs (Priority: P1)

As a LogSense developer, I want Java and Spring Boot logs enriched when recognizable, and logs from any application preserved even when they cannot be interpreted.

**Why this priority**: Downstream users need both trustworthy original evidence and useful context when it can be extracted.

**Independent Test**: Feed known Java and Spring Boot examples, a multiline exception, and unsupported records to a configured file source, then compare the Kafka events against the inputs.

**Acceptance Scenarios**:

1. **Given** a supported Java or Spring Boot entry, **When** it is collected with the corresponding parser enabled, **Then** the event preserves the original text, adds only recognized fields, and reports the appropriate parse status and parser provenance.
2. **Given** a supported exception entry with stack frames and cause lines followed by a recognized log header, **When** the entries are collected, **Then** the complete exception is one event with its original line breaks, and the next header begins a separate event.
3. **Given** the final entry is a supported exception and no next header arrives, **When** the documented idle boundary is reached or collection stops cleanly, **Then** the accumulated exception is emitted rather than waiting indefinitely for another header.
4. **Given** an unrecognized or malformed record, or a source with no parser configured, **When** it is collected, **Then** an event still carries the original text and the appropriate unsuccessful, partial, or not-attempted status, and following records continue to flow.
5. **Given** a mix of recognized, unrecognized, and non-Java records, **When** their published events are inspected, **Then** each event has a distinct identifier, a schema version, an ingestion time, source provenance, and intact raw content, regardless of optional values.
6. **Given** a representative raw record from another source type or an interpretation from another parser, **When** it is supplied through the corresponding common contract, **Then** existing downstream processing accepts it without changes and preserves the event's raw content and provenance. This check does not require delivering a second source or parser.

---

### User Story 3 - Diagnose and recover from ingestion interruptions (Priority: P2)

As a LogSense operator, I want the agent to make disruptions visible and recover from temporary failures so that I can tell what reached the destination and what did not.

**Why this priority**: The operator needs to distinguish an empty stream from a broken source or destination and avoid relying on records that were not delivered.

**Independent Test**: Start with one available file and one missing file, then make the missing file available. Interrupt Kafka, restore it, and verify visible failure and recovery while sending additional records.

**Acceptance Scenarios**:

1. **Given** a configured file is missing at startup or becomes temporarily unreadable, **When** the agent encounters the read problem, **Then** it reports the affected source, keeps healthy sources active, and resumes collection when that file becomes readable.
2. **Given** Kafka becomes unavailable, **When** a publish is attempted, **Then** the agent reports the affected event and source, indicates whether it is retrying or abandoning the event, and does not report delivery without confirmation. **When** Kafka returns, **Then** later records can be published without restarting the agent.
3. **Given** one record triggers an unexpected parser or serialization error, **When** it is processed, **Then** the agent reports the stage, error category, and record disposition without including sensitive raw text or credentials by default, and continues processing subsequent records where safe.
4. **Given** the agent has processed records and encountered an interruption, **When** an operator reviews its status, **Then** the operator can identify active sources, read and publish activity, and the failure from operational logs that are distinct from the collected application logs.

---

### User Story 4 - Stop the agent cleanly (Priority: P2)

As a LogSense operator, I want to stop the local agent from the command line without abruptly abandoning its resources or concealing unfinished delivery.

**Why this priority**: Developers need a predictable way to end a local run and understand which work completed.

**Independent Test**: Stop an active run with pending records using a supported termination signal and inspect the shutdown outcome with Kafka available and again with Kafka unavailable.

**Acceptance Scenarios**:

1. **Given** the agent is running, **When** it receives a supported termination signal, **Then** it stops reading new records, finalizes accumulated records, gives pending deliveries a bounded opportunity to complete, closes resources, reports the outcome, and exits.
2. **Given** pending deliveries cannot complete during shutdown, **When** the delivery grace period expires, **Then** the agent reports the unfinished disposition and exits by the documented shutdown deadline without claiming those deliveries succeeded.

### Edge Cases

- If a file is confirmed missing at startup and later appears, collect from the beginning of that new file. If an already-open, unchanged file becomes temporarily unreadable, resume from its last read position when access returns.
- If an entry has no recognizable boundary or arrives without a preceding header, preserve the available text rather than discarding it or assigning unsupported fields. Continuations arriving after a record has already been emitted are preserved as subsequent raw content; the grouping limitation is documented.
- If a Java entry supplies a time without a date or time zone, do not invent a complete event timestamp. Source event time and agent ingestion time are distinct.
- If Kafka remains unavailable, report the final disposition of abandoned events and document whether pending events are held in memory and what can be lost. Durable buffering, restart replay, and exactly-once delivery across failures are not guaranteed.
- File rotation and truncation recovery are not guaranteed in this release. Document their limits separately from normal append and temporary read recovery.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The agent MUST run locally on Windows, accept a configuration file path from the command line, and stay active while collecting until stopped or a fatal condition prevents operation.
- **FR-002**: The agent MUST validate configuration before collecting. Configuration MUST support one or more sources with unique identifiers, source types and locations, optional parser selection, file start position and follow interval, broker connection and security settings appropriate for the local setup, destination topic, message key strategy, and operational log verbosity. Invalid or unreadable configuration MUST identify the problem and result in a non-zero exit.
- **FR-003**: The agent MUST collect from configured local text files without requiring changes to the originating applications. It MUST follow appended records without rescanning the entire file or re-emitting consumed records during normal operation. It MUST default to reading from the end of existing files and allow reading from the beginning.
- **FR-004**: A missing or temporarily unreadable source MUST be reported and retried without stopping healthy sources. For the same unchanged file, collection MUST resume from the last read position after a temporary interruption.
- **FR-005**: The agent MUST represent each collected record with original content, source identifier, source type, source location or equivalent reference, collection time, and record position when available. It MUST accept text independent of the producing application's language or log format.
- **FR-006**: Each event MUST contain a unique event identifier, schema version, ingestion time, source provenance, original content, and parse status. It MUST remain valid without interpreted values and allow optional attributes to be added without requiring existing sources to supply them.
- **FR-007**: Published events MUST preserve complete record text, including whitespace and multiline breaks, without parser-driven replacement, normalization, or truncation. Extracted values MUST be additive.
- **FR-008**: Parsing MUST be optional per source. For documented Java and Spring Boot patterns, the agent MUST extract recognizable timestamps, levels, threads, loggers, messages, and exception details, including stack traces when present. It MUST distinguish successful, partial, unsuccessful, and not-attempted parsing; identify the parser and version when available; and identify inferred values as such rather than presenting them as authoritative.
- **FR-009**: For supported multiline patterns, the agent MUST group recognized continuations with their opening entry and begin a separate event at the next recognized header. It MUST release an accumulated entry after a documented idle interval or on controlled shutdown, and preserve content even when it cannot reliably group it.
- **FR-010**: The agent MUST publish events with their event identifiers to the configured Kafka topic (default `logs-raw`) and honor the configured message key strategy (default source identifier). Delivery MUST be reported as successful only after confirmation from the destination.
- **FR-011**: The agent MUST distinguish source, parsing, serialization, and delivery errors; report the affected source and event when known, processing stage, error category, and retry or final disposition as applicable; and continue after an individual record failure where safe. If parsing fails but the record can still be published, the raw event MUST be delivered with an unsuccessful parse status.
- **FR-012**: The agent MUST use a documented retry policy for temporary delivery failures and resume publishing new events when the destination becomes available again without restart. It MUST document any buffering limits and the conditions under which pending records can be abandoned or lost.
- **FR-013**: On a supported termination signal, the agent MUST stop accepting new records, finalize accumulated data, allow pending deliveries a bounded opportunity to finish, close resources, and exit within a documented shutdown deadline. It MUST report a process and delivery outcome consistent with what completed.
- **FR-014**: Operational logs MUST be distinguishable from collected application logs. They MUST expose configuration and startup status, active sources, read and publish activity (counts or periodic summaries), errors, and shutdown. Operational messages MUST exclude raw application logs by default and MUST NOT expose credentials. Security-sensitive settings MUST be kept out of committed configuration.
- **FR-015**: The collection and interpretation contracts MUST allow a future source or parser to be added without changing existing parsers or publishers for a new source, or existing sources or publishers for a new parser. Future destinations and optional identity attributes MUST be supportable without changing what existing sources provide.
- **FR-016**: Local operating instructions MUST cover prerequisites, Kafka and topic setup, file configuration, startup and shutdown, supported parsing and boundary behavior, retry and buffering, and limitations around downtime, restarts, and file rotation.

### Key Entities

- **Configured Source**: A named input with a unique identifier, type, location, collection settings, and optional parser selection. A local text file is the only supported source type in this epic.
- **Raw Record**: A single line or assembled logical entry with intact text, collection time, source provenance, and an optional position.
- **Log Event**: A versioned envelope for one raw record with an agent-generated identifier, ingestion time, source metadata, parse status and provenance, and extensible attributes. Optional interpreted values include event time, severity, service and component, host and environment, namespace, container, pod, process and thread, logger, message, and exception class, message, and stack trace.
- **Delivery Outcome**: The disposition of a publish attempt for an event and its source: confirmed, pending retry, or abandoned.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In a normal run that follows two existing files from their ends, all 100 newly appended standalone records (50 per source) appear once in the chosen topic with correct source attribution, and no pre-start records are delivered.
- **SC-002**: Every record in a representative mixed-format fixture retains its original text after delivery. Each supported exception in the fixture arrives as one complete event, and every event reports the expected parsing status.
- **SC-003**: In one missing-file recovery exercise and one temporary destination outage exercise, the operator can identify the affected stage and source from operational logs. The next verification record from each recovered path is delivered without restarting the agent, and no failed delivery is reported as successful.
- **SC-004**: During initial acceptance, three out of three first-time developers can use the local instructions to configure a source, confirm receipt of an appended log, and stop the agent within 10 minutes each once prerequisites are running, without modifying an application or receiving help.
- **SC-005**: Both shutdown exercises (destination available and unavailable) finish within the documented shutdown deadline; all pending records are either confirmed delivered or reported as unfinished or abandoned.

## Assumptions

- Initial delivery constraints from EPIC-001: a standalone Python agent on a local Windows development machine, YAML for operator-supplied configuration, and JSON events sent to a reachable Kafka broker. The broker and usable topic are provided for end-to-end acceptance. Files originate from applications that already produce local text logs; no application changes are required.
- Windows is the initial supported environment, but source locations are not tied to a machine-specific path. Exact serialization fields and missing-value conventions, tool and dependency choices, command syntax, supported pattern fixtures, and retry and idle intervals are planning decisions.
- Completing this specification does not verify the agent. The initial implementation is structured for independent testing; automated coverage and execution are tracked as follow-up work. The sample counts above are acceptance checks, not throughput, latency, or production capacity promises.
- Out of scope: Graylog, direct IDE console collection, container, Kubernetes or VM collection, durable disk buffering, production deployment and enterprise controls, dashboards and alerts, transaction correlation, identity and semantic sensing, anomaly or noise analysis, root-cause and recoverability reasoning, ML, LLM or RAG processing, and automated remediation.
