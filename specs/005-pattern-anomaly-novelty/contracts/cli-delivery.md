# Pattern Analysis CLI, Configuration, and Delivery

```text
logsense-pattern run --config <pattern.yaml>
logsense-pattern preview --config <pattern.yaml> --input <samples.ndjson>
logsense-pattern --help
```

`run` operates in the foreground with Ctrl+C and supported `SIGTERM`; diagnostics go to stderr. `preview` reads UTF-8 NDJSON in file order with empty runtime state, writes one enriched JSON object per supported line to stdout, and reports sanitized invalid line numbers and reasons to stderr. It never initializes Kafka, resolves live credentials, publishes, quarantines, or changes saved progress. Preview stdout is sensitive event data. Neither preview EOF nor controlled stop closes a window without an eligible input.

| Exit code | Meaning |
|---|---|
| `0` | Help, completed preview without rejected lines, or controlled stop without unresolved work |
| `1` | Runtime failure, stop with unresolved work, preview input/output failure, or preview with invalid records |
| `2` | Command usage or invalid configuration; input processing does not start |

## Configuration and topics

Use the [pattern settings](./analysis-config.md) alongside the existing [live settings and security rules](../../004-noise-repetition-analysis/contracts/cli-delivery.md). Live operation requires bootstrap settings. Preview accepts analysis-only configuration; validate supplied live settings structurally without consulting secrets or trust files.

| Setting | Default or constraint |
|---|---|
| `kafka.input_topic` | `logs-noise-analyzed` |
| `kafka.output_topic` | `logs-pattern-analyzed` |
| `kafka.consumer_group` | `logsense-pattern` |
| `kafka.start_from` | `beginning`; `end` can be used when no saved position exists |
| `kafka.invalid_input.policy` | `skip`; `quarantine` requires a distinct restricted `error_topic` |

Provision distinct topics before running. Do not write secrets in the configuration.

## Delivery and state

- Follow the [shared checkpoint and replay contract](../../002-identity-sensing/contracts/delivery.md). Handle one input at a time; save progress per input partition after acknowledgement of normal output, reported invalid-input skip, or confirmed quarantine. Never commit from an assignment that no longer owns the input. Preserve the configured baseline offset before the first input if no prior checkpoint is usable.
- Retry the same encoded analysis and key without evaluating the event again. Exhausted retries leave unresolved work eligible for replay. A rejected quarantine delivery must not quietly become a skip. Controlled stop stops fetching, allows bounded completion (10 seconds by default), and reports any unresolved disposition.
- Observation state is independent of Kafka checkpoints: no state rollbacks on delivery failure, no shared or persisted detector state, and replay can repeat an observation. Results preserve the original event ID and present key, as specified by the [event contract](./pattern-event.md). Delivery is at least once, subject to input and checkpoint retention. A fixed sequence is reproducible; concurrent partitions or multiple instances are not a global event-time order. Keep a scope on one ordered input stream and one stage instance when its counts must be compared together; preview/live parity requires matching order and initial state.
- Recoverable detector failures, capacity, and missing evidence return normal analyzed-stream output with explicit statuses. Invalid envelopes use the configured skip or quarantine disposition. Unexpected failures must be surfaced, not disguised as a successful decision.

## Reporting

At the shared periodic and final report points distinguish received, confirmed, invalid, quarantined, and failed deliveries; overall statuses; detector attempts, decisions, and incomplete reasons by detector; findings by type, attached versus omitted; active scopes, groups, windows, signatures, and retained baseline samples; expiry, capacity refusals, skipped catch-up windows, and detector failures. Stages, input locations, fixed reason codes, and aggregate counts are sufficient. Do not log payloads, scope/key values, sensitive evidence, credentials, or raw native errors.
