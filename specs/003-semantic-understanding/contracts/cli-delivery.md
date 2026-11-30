# Semantic CLI, Configuration, and Delivery

```text
logsense-semantic run --config <semantic.yaml>
logsense-semantic preview --config <semantic.yaml> --input <samples.ndjson>
logsense-semantic --help
```

`run` operates in the foreground and supports Ctrl+C and supported `SIGTERM`. It writes diagnostics to stderr. `preview` reads UTF-8 NDJSON from a file and writes one enriched JSON object per valid line to stdout. Invalid lines emit sanitized line numbers and reason codes to stderr; they are skipped locally. Preview never opens Kafka clients, looks up credentials, publishes, quarantines, or changes offsets. Its event data on stdout is intentional and should be handled as log data.

| Exit code | Meaning |
|---|---|
| `0` | Help, completed preview with no rejected lines, or controlled stop with no unresolved work. |
| `1` | Runtime failure, stop with unresolved work, preview input/output failure, or preview with invalid records. |
| `2` | Command usage or configuration error; no event processing starts. |

## Configuration

The top-level keys are `agent`, `kafka`, and `semantic`. Validation follows the [rule contract](./rules.md). `run` requires Kafka bootstrap settings; `preview` accepts rule-only configuration. Validate any provided live settings structurally in preview, but do not load credentials or inspect a CA bundle. Resolve relative paths for rule packs and live CA bundles from the configuration file's directory.

| Setting | Contract |
|---|---|
| `agent.log_level` | Existing [`agent.log_level` setting](../../002-identity-sensing/contracts/cli-config.md#connection-and-delivery-settings). Required disposition notices remain visible at every level. |
| `kafka.bootstrap_servers`, `kafka.security` | Existing [Kafka endpoint, TLS, and SASL settings](../../001-agent-log-ingestion/contracts/cli-config.md#yaml-fields). Plaintext is only for a trusted local broker. Reference secrets by environment-variable name. |
| `kafka.input_topic`, `kafka.output_topic`, `kafka.consumer_group` | Defaults `logs-identified`, `logs-semantic`, and `logsense-semantic`. Create the topics explicitly; no automatic topic creation. |
| `kafka.start_from` | `beginning` (default) or `end` when no saved position is usable. |
| `kafka.invalid_input.policy`, `kafka.invalid_input.error_topic` | `skip` (default) or `quarantine`. Quarantine requires a distinct, pre-created, access-restricted topic; skip does not accept an error topic. All configured topics must differ. |
| `kafka.delivery_timeout_ms`, `kafka.retry_attempts`, `kafka.retry_backoff_ms`, `kafka.checkpoint_timeout_ms`, `kafka.shutdown_timeout_ms` | Same defaults and bounds as the [identity stage](../../002-identity-sensing/contracts/cli-config.md#connection-and-delivery-settings), including the 10-second default stop deadline. |
| `semantic` | Versioned vocabulary, rules, and optional pack settings. See [Rule Configuration 1.0](./rules.md). |

## Delivery and checkpoints

Use the [Epic 2 delivery and replay contract](../../002-identity-sensing/contracts/delivery.md) with the semantic topics and dispositions:

- Confirm the `beginning` or `end` baseline before processing when a saved position is unavailable. Use one in-flight input and manual per-partition next-offset commits. Advance only after successful output acknowledgement, a reported configured skip, or confirmed quarantine.
- Excessively expensive or incomplete interpretation yields a supported semantic result; do not quarantine or discard an event based on semantic status or failed optional extraction.
- Reuse the same encoded destination payload and selected key across retries of an event. Bound retries, callback polling, checkpoints, and shutdown using the shared delivery settings. Stop without advancing past an unresolved valid delivery or failed quarantine; ownership loss never triggers a commit from the old assignment.
- At-least-once delivery can replay a confirmed output if its progress could not be saved. Consumers can use the original `event_id` to reconcile duplicates. The guarantee depends on Kafka retaining the input and group offsets.
- Report received, classified, partial, unknown, ambiguous, extraction issues, invalid, failed, published, and quarantined counts separately. Count extraction issues per issue; count other outcomes per event. Use stage, location, and fixed reason codes, not payloads, key bytes, sensitive evidence values, credentials, or raw native errors.
