# CLI and Configuration Contract

## Invocation

```text
logsense-agent --config <path-to-agent.yaml>
logsense-agent --help
```

`--config` is required for a run. Relative configuration paths are relative to the invocation directory; relative file paths and CA certificate paths inside the configuration are relative to the configuration file's directory. The agent runs in the foreground. `Ctrl+C` (`SIGINT`) is the Windows acceptance path for graceful shutdown; also handle `SIGTERM` when delivered as a supported process signal. A force-kill or a terminal closure is not guaranteed to be graceful.

| Exit status | Meaning |
|---|---|
| `0` | Help displayed, or controlled stop with no abandoned records. |
| `1` | Fatal runtime failure or at least one record abandoned during the run, including unresolved delivery on shutdown. |
| `2` | Invalid arguments or configuration. No collection starts. |

## YAML fields

Use one UTF-8 YAML document. Omitted values with defaults are accepted; explicit `null`, duplicate mapping keys, unrecognized fields, and invalid types or values are errors. Paths can be relative; use single quotes around literal Windows paths containing backslashes.

| Setting | Type, values, and default |
|---|---|
| `agent.log_level` | Optional: `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`. Default `INFO`. |
| `kafka.bootstrap_servers` | Required nonempty list of `host:port` endpoints. |
| `kafka.topic` | Valid Kafka topic name. Default `logs-raw`. Provision the topic before running. |
| `kafka.key_strategy` | `source_id` or `event_id`. Default `source_id`. |
| `kafka.security.protocol` | `PLAINTEXT`, `SSL`, or `SASL_SSL`. Default `PLAINTEXT` for local development. |
| `kafka.security.ssl_ca_location` | Optional CA bundle path for `SSL` or `SASL_SSL`; otherwise use the client's trust configuration. Keep server certificate and hostname verification enabled. |
| `kafka.security.sasl_mechanism` | Required for `SASL_SSL`: `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512`. |
| `kafka.security.sasl_username_env` and `sasl_password_env` | Names of environment variables, both required and set to nonempty values for `SASL_SSL`. Do not accept inline credentials. |
| `sources` | Required nonempty list. Only `file` is supported initially. |
| `sources[].source_id` | Required unique identifier, 1-64 letters (ASCII), digits, underscores, dots, or hyphens. |
| `sources[].source_type` and `path` | Required: `file` and a nonempty path to a regular local UTF-8 text file. A file that is not present at validation time is a runtime recovery condition, not a configuration error. |
| `sources[].parser` | `none` or `java`. Default `none`. `java` also selects supported multiline framing. |
| `sources[].read_from` | `end` or `beginning`. Default `end` for existing files. A file confirmed missing before first open is read from the beginning when it appears. |
| `sources[].poll_interval_ms` | Integer between `1` and `2^53 - 1` milliseconds. Default `500`. |

Credentials must not be stored in tracked files. Use `PLAINTEXT` only for a trusted local development broker; do not use the example to send logs over a shared network without the appropriate security settings.

## Operator-visible behavior

- Write the agent's operational logs to stderr. At default verbosity, expose startup, source readiness and recovery, periodic activity counts, delivery problems, and shutdown results. Source readiness is logged after positioning the file cursor, so operators can safely append verification records after it appears. At `DEBUG`, log enqueue transitions with event and source identifiers, without payloads.
- Report configuration problems by field and category, and runtime failures by stage, category, source, event identifier or source position when known, and disposition. Suppress raw records, secret values, and unsanitized client or configuration exception text.
- Kafka retries run in the client for up to 10 seconds per enqueued event. When the 1,000-event or 16 MiB queue is full, pause reading and wait for space for the staged event. A successful enqueue is not delivery. A terminal error or shutdown expiry emits an explicit unconfirmed/abandoned disposition; do not promise that an unconfirmed event was never written.
- On a stop signal, do not read more file bytes. Finalize already collected records and continue delivery for at most 5 seconds from the stop request. Purge remaining pending work, service callbacks, report unresolved deliveries, and release resources within the 10-second total shutdown deadline under supported local operation. Do not call an unbounded producer close while outstanding messages remain.
- Pending work and source positions are not persistent. A crash, forced termination, prolonged outage, invalid UTF-8, an event over the 900 KiB JSON value cap, or broker size rejection can result in no confirmed event. File replacement/truncation recovery and replay are not guaranteed. At `end` on restart, data already present is skipped; selecting `beginning` can re-emit historical data.

See the [quickstart](../quickstart.md) for a runnable example and acceptance checks.
