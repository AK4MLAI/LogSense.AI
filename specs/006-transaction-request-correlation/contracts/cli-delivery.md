# Correlation CLI, Configuration, and Delivery

```text
logsense-correlate run --config <correlation.yaml>
logsense-correlate preview --config <correlation.yaml> --input <samples.ndjson>
logsense-correlate --help
```

`run` operates in the foreground with Ctrl+C and supported `SIGTERM`; diagnostics go to stderr. `preview` reads UTF-8 NDJSON in file order with empty state, writes one enriched JSON object per supported line to stdout, and reports sanitized invalid line numbers and reasons to stderr. Preview does not connect to Kafka, resolve credentials, publish, quarantine, change saved progress, or trigger work at EOF. Treat stdout as event data.

| Exit code | Meaning |
|---|---|
| `0` | Help, completed preview without rejected lines, or controlled stop without unresolved work |
| `1` | Runtime failure, stop with unresolved work, preview input/output failure, or preview with invalid records |
| `2` | Command usage or invalid settings; no input processed |

Use the [correlation settings](./correlation-config.md) and [existing protected live configuration](../../005-pattern-anomaly-novelty/contracts/cli-delivery.md). Live operation requires bootstrap settings. Preview accepts correlation-only configuration; validate supplied live settings structurally without looking up secrets or reading trust files.

| Setting | Default or constraint |
|---|---|
| `kafka.input_topic` | `logs-pattern-analyzed` |
| `kafka.output_topic` | `logs-correlated` |
| `kafka.consumer_group` | `logsense-correlate` |
| `kafka.start_from` | `beginning`; `end` can be used when no saved position exists |
| `kafka.invalid_input.policy` | `skip`; `quarantine` requires a distinct restricted `error_topic` |

Provision distinct topics before running. Do not put credentials in configuration files.

## Delivery and state

- Use the [shared checkpoint and replay contract](../../002-identity-sensing/contracts/delivery.md). Handle one input at a time; save progress per input partition after acknowledgement of normal output, reported invalid-input skip, or confirmed quarantine. Never checkpoint an input no longer owned by the instance. Save the configured baseline before handling the first input if no prior checkpoint is usable.
- Retry the same encoded result and key, not another evaluation. Exhausted retries leave unresolved work eligible for replay. A rejected quarantine delivery never becomes a skip. Controlled stop stops fetching, allows bounded completion (10 seconds by default), and reports unresolved work.
- Recoverable rule or state failures that can be represented safely produce a normal `not_analyzed` result with a fixed reason and no partial mutation. If safe output is not possible, stop processing with a sanitized failure and leave the input replayable. Use the existing invalid-input disposition only for invalid envelopes, not for uncorrelatable events.
- State is not rolled back after delivery or checkpoint failure. A source replay processed as a new attempt may count as a new observation. Delivery is at least once, subject to input and checkpoint retention. Consumers can use the preserved original event ID to recognize replayed records. Group references are meaningful within the source run's context, not a durable operation identity.
- Ordered preview and live results match for the same configuration, input order, and starting state. Multiple partitions do not establish a global order; multiple instances do not share groups. Arrange for each operation scope to be observed by one instance if it must link across services, without rewriting the existing output key.

## Reporting

Use the shared periodic and final report points for received, published, invalid, quarantined, and failed deliveries; correlation outcomes and reason counts; conflicts (including resolved ones); active scopes, groups, retained aliases and member references as gauges; expiry, eviction, and state and evidence limits; and rule and state failures. Distinguish final unconfirmed publication from checkpoint, consume, and shutdown failures. Report fixed reason codes, safe rule or operation labels, aggregate counts, and input location as appropriate. Omit event payloads, normalized identifiers, scope values, delivery key bytes, credentials, and raw native exceptions.
