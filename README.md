# LogSense.AI

LogSense Agent follows local application log files and sends versioned JSON events to Kafka. It preserves the original UTF-8 text, including line endings, even when a log format is unknown. An optional profile groups common Java stack traces and extracts recognizable Java and Spring Boot fields.

## Operator service

The optional `logsense-operator` service provides authenticated HTTPS finding and evidence review, pipeline diagnostics, and audited restart-based configuration. It consumes the final analysis stream through its own Kafka group. It does not alter upstream findings, archive complete raw events, or send external notifications.

Use Python 3.13 or later with SQLite 3.50.7+ on the 3.50 branch or 3.51.3+. Check the loaded SQLite version (a Python version alone is not sufficient), then install the operator extra and follow the [operator quickstart](specs/008-operator-enterprise-capabilities/quickstart.md) for a protected bootstrap and verification:

```powershell
& .\.venv\Scripts\python.exe -c "import sqlite3; print(sqlite3.sqlite_version)"
& .\.venv\Scripts\python.exe -m pip install -e '.[operator]'
& .\.venv\Scripts\logsense-operator.exe supervise --bootstrap .\.logsense-pilot\operator-bootstrap.yaml
```

## Run locally on Windows

Use CPython 3.13 (x64) and a reachable Kafka broker. Create the topic before starting the agent; the default is `logs-raw`. The [Windows quickstart](specs/001-agent-log-ingestion/quickstart.md) shows how to start a local broker, configure two sources, and verify delivery.

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e .
```

Save a configuration such as the following in `.logsense-pilot\agent.yaml`. A relative log path is resolved from the YAML file's directory. Keep local configuration and logs out of version control.

```yaml
kafka:
  bootstrap_servers: ['localhost:9092']
sources:
  - source_id: pilot-app
    source_type: file
    path: './application.log'
    parser: java
```

```powershell
& .\.venv\Scripts\logsense-agent.exe --config .\.logsense-pilot\agent.yaml
```

The agent starts from the end of existing files by default. Set `read_from: beginning` to include existing records, or omit `parser` to publish without interpretation. Wait for source readiness before appending records when following from the end. Use `Ctrl+C` to stop; startup, delivery status, and shutdown results appear on stderr. The [CLI contract](specs/001-agent-log-ingestion/contracts/cli-config.md) documents configuration, TLS and environment-variable credentials, and exit status. The [event contract](specs/001-agent-log-ingestion/contracts/event-envelope.md) describes the Kafka key and payload.

## Pilot limits

- The agent reads regular local UTF-8 files. `java` recognizes the common Spring Boot and time-only Java headers and stack trace forms described in the [parsing decisions](specs/001-agent-log-ingestion/research.md#java-and-spring-boot-parsing). Pending entries close at a recognized boundary, after one second of idle time observed on a poll, or on shutdown. Later continuations may be published separately.
- Delivery is confirmed only after a Kafka acknowledgement. The client retries for up to 10 seconds per enqueued event. It buffers at most 1,000 events or 16 MiB in the producer, whichever limit is reached first; the agent pauses reads when the queue is full. On shutdown it gives collected work up to 5 seconds to deliver before marking unfinished work, within a 10-second shutdown deadline under supported local operation.
- Positions and pending work are in memory. An outage, forced stop, invalid UTF-8, or a record exceeding the 900 KiB event value limit can leave data unconfirmed. The agent reports affected work rather than publishing truncated content. There is no guaranteed rotation/truncation recovery, restart replay, or exactly-once delivery across failures.

## Identity Sensing

The separate `logsense-identity` command reads Log Event 1.0 from `logs-raw` and publishes it with a versioned identity result to `logs-identified` by default. It leaves all original fields unchanged. Each of the six identity dimensions reports its evidence, or is marked unknown or conflicting without guessing.

```powershell
& .\.venv\Scripts\logsense-identity.exe preview --config .\tests\fixtures\identity\rules.yaml --input .\tests\fixtures\identity\samples.ndjson
& .\.venv\Scripts\logsense-identity.exe run --config .\.logsense-pilot\identity.yaml
```

Preview needs no broker and writes enriched NDJSON to stdout. Provision separate Kafka topics before running live. See the [Identity Sensing quickstart](specs/002-identity-sensing/quickstart.md) for a sample live configuration and local tests, and the [CLI](specs/002-identity-sensing/contracts/cli-config.md), [event](specs/002-identity-sensing/contracts/identified-event.md), and [delivery](specs/002-identity-sensing/contracts/delivery.md) contracts for details.

The live stage saves progress only after confirmed delivery or a reported invalid-input skip. A crash or uncertain confirmation can cause replay; consumers can reconcile duplicate outputs using the original event ID. Invalid input is reported and skipped by default. If you enable quarantine, provision a topic with restricted access, an appropriate retention policy, and enough room for the original payload encoded as Base64.

## Semantic and Event Understanding

The `logsense-semantic` command interprets individual events from `logs-identified` and publishes them with a versioned semantic result to `logs-semantic` by default. It leaves raw text, identity evidence, and all other upstream data unchanged. Unknown and ambiguous meanings are valid outputs.

```powershell
& .\.venv\Scripts\logsense-semantic.exe preview --config .\tests\fixtures\semantic\rules.yaml --input .\tests\fixtures\semantic\samples.ndjson
& .\.venv\Scripts\logsense-semantic.exe run --config .\.logsense-pilot\semantic.yaml
```

The [Windows quickstart](specs/003-semantic-understanding/quickstart.md) shows how to configure Kafka and compare preview and live results. Preview needs no broker and writes enriched NDJSON to stdout. The [rule contract](specs/003-semantic-understanding/contracts/rules.md) covers the bundled pack, enabling local YAML packs, literal matching, priority, and work limits. A classification limit yields `unknown`; an extraction limit leaves any established classification intact. Neither changes the original event.

The [delivery contract](specs/003-semantic-understanding/contracts/cli-delivery.md) documents replay and offset confirmation. Deliveries may repeat, but retain their original event ID. Malformed input is reported and skipped by default; optional quarantine requires a restricted topic because it retains the original input bytes.

## Noise and Repetition Analysis

The `logsense-noise` command reads `logs-semantic` and publishes every valid event with an additional `noise_analysis` result to `logs-noise-analyzed` by default. It counts exact or configured similar observations in fixed time windows. Repetition alone does not classify an event as noise, and no policy suppresses events.

```powershell
& .\.venv\Scripts\logsense-noise.exe preview --config .\tests\fixtures\noise\analysis.yaml --input .\tests\fixtures\noise\samples.ndjson
& .\.venv\Scripts\logsense-noise.exe run --config .\.logsense-pilot\noise.yaml
```

Preview needs no broker. The [Windows quickstart](specs/004-noise-repetition-analysis/quickstart.md) shows how to configure and verify a live run. See the [analysis configuration](specs/004-noise-repetition-analysis/contracts/analysis-config.md) for grouping, normalization limits, and policy examples, and the [event contract](specs/004-noise-repetition-analysis/contracts/noise-event.md) for result fields. Treat preview output as log data; it includes the original event.

Counts are local to one running process and reset on restart. A source replay counts as a new observation when eligible, but a delivery retry within one attempt does not. The [CLI and delivery contract](specs/004-noise-repetition-analysis/contracts/cli-delivery.md) explains confirmed checkpoints, replay, and optional quarantine.

## Pattern, Anomaly, and Novelty Detection

The `logsense-pattern` command reads `logs-noise-analyzed` and publishes every valid event with an additional `pattern_analysis` result to `logs-pattern-analyzed` by default. It detects scoped frequency changes and first sightings; configured distribution and co-occurrence detectors are opt-in. Findings are not incident declarations and do not suppress events.

```powershell
& .\.venv\Scripts\logsense-pattern.exe preview --config .\tests\fixtures\pattern\analysis.yaml --input .\tests\fixtures\pattern\samples.ndjson
& .\.venv\Scripts\logsense-pattern.exe run --config .\.logsense-pilot\pattern.yaml
```

Frequency comparisons use completed windows. A later eligible event in the same scope carries the finding; silence alone does not close a window. Observed state is bounded and local to a run. Restart clears it, and replay can repeat an observation. See the [Windows quickstart](specs/005-pattern-anomaly-novelty/quickstart.md), [configuration contract](specs/005-pattern-anomaly-novelty/contracts/analysis-config.md), [event contract](specs/005-pattern-anomaly-novelty/contracts/pattern-event.md), and [delivery contract](specs/005-pattern-anomaly-novelty/contracts/cli-delivery.md).

## Transaction and Request Correlation

The `logsense-correlate` command reads `logs-pattern-analyzed` and publishes every valid event to `logs-correlated` by default, preserving the original values and adding a versioned `correlation` result. Configure explicit identifier mappings, a shared scope for services that should correlate, and rule precedence. Correlation is disabled when its settings are absent; valid events still flow.

```powershell
& .\.venv\Scripts\logsense-correlate.exe preview --config .\tests\fixtures\correlation\correlation.yaml --input .\tests\fixtures\correlation\samples.ndjson
& .\.venv\Scripts\logsense-correlate.exe run --config .\.logsense-pilot\correlation.yaml
```

Preview needs no broker and includes the original log data. The [Windows quickstart](specs/006-transaction-request-correlation/quickstart.md) shows how to configure and verify a live run. The [configuration contract](specs/006-transaction-request-correlation/contracts/correlation-config.md) covers mappings, precedence, time, and state limits. The [event contract](specs/006-transaction-request-correlation/contracts/correlation-event.md) explains confirmed membership, probable references, and unresolved results. Time proximity alone cannot establish a relationship, and correlation does not establish cause. Added evidence and diagnostics do not copy normalized identifier values or raw messages.

Groups expire as their scope's observed time advances. Capacity may evict a group, and restart clears all observed context. Prior outputs are not rewritten. Route all events for a scope to the same running stage when they need cross-service links. The [delivery contract](specs/006-transaction-request-correlation/contracts/cli-delivery.md) covers confirmed checkpoints, replay, and optional restricted quarantine.

## Root-Cause and Recoverability Analysis

The `logsense-root-cause` command reads `logs-correlated` and publishes every supported event to `logs-root-cause-analyzed` by default, preserving the original values and key and adding one versioned `root_cause_analysis` snapshot. Install or refresh the existing editable package to register the command.

```powershell
& .\.venv\Scripts\python.exe -m pip install -e .
& .\.venv\Scripts\logsense-root-cause.exe preview --config .\tests\fixtures\root_cause\analysis.yaml --input .\tests\fixtures\root_cause\samples.ndjson
& .\.venv\Scripts\logsense-root-cause.exe run --config .\.logsense-pilot\root-cause.yaml
```

In the [analysis settings](specs/007-root-cause-recoverability/contracts/analysis-config.md), choose the rule packs, approved fact sources, operation scope, recovery indicators, and finite limits. Only opening or confirmed members can contribute group evidence. The [event contract](specs/007-root-cause-recoverability/contracts/root-cause-event.md) distinguishes candidate causes, contributors, and symptoms from a separate operation recovery assessment. Review its rule IDs, source events, contrary evidence, and limitations before drawing a conclusion. A nearby success, missing error, or expired window does not prove recovery. The stage does not execute remediation.

Preview needs no broker and emits original log data, so protect its output. The addition and diagnostics do not copy private values. The [Windows quickstart](specs/007-root-cause-recoverability/quickstart.md) shows preview and dedicated Kafka validation. Windows expire as observed ingestion time advances; capacity can evict a window, late input cannot change it, and restart starts empty. Route one upstream group's observations to one analyzer when shared history is required. Earlier outputs are not rewritten. The [delivery contract](specs/007-root-cause-recoverability/contracts/cli-delivery.md) explains confirmed checkpoints, replay, and restricted quarantine.
