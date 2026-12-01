# Root-Cause Analysis CLI and Delivery

```text
logsense-root-cause run --config <analysis.yaml>
logsense-root-cause preview --config <analysis.yaml> --input <samples.ndjson>
logsense-root-cause --help
```

`run` operates in the foreground with Ctrl+C and supported `SIGTERM`; diagnostics go to stderr. `preview` reads UTF-8 NDJSON in file order with empty state, writes one enriched JSON object per supported line to stdout, and reports sanitized invalid line numbers and reasons to stderr. It does not initialize Kafka, resolve credentials, publish, quarantine, change saved progress, or trigger analysis at EOF. Treat stdout as event data. Recoverable rule or state failures produce a reasoned result; if safe output is impossible, stop with an explicit sanitized failure.

| Exit code | Meaning |
|---|---|
| `0` | Help, completed preview without invalid lines, or controlled stop without unresolved work |
| `1` | Runtime or preview failure, stop with unresolved work, or preview with invalid records |
| `2` | Command usage or invalid settings; no input processed |

Use the [analysis configuration](./analysis-config.md) plus [shared Kafka settings](../../004-noise-repetition-analysis/contracts/cli-delivery.md). Live operation requires bootstrap settings. Preview accepts analysis-only configuration; when `kafka` is supplied, validate structurally without consulting secrets or trust files.

| Setting | Default or constraint |
|---|---|
| `kafka.input_topic` | `logs-correlated` |
| `kafka.output_topic` | `logs-root-cause-analyzed` |
| `kafka.consumer_group` | `logsense-root-cause` |
| `kafka.start_from` | `beginning`; `end` can be used if no saved position exists |
| `kafka.invalid_input.policy` | `skip`; `quarantine` requires a distinct restricted `error_topic` |

## Delivery and state

- Provision distinct topics. Use the [shared checkpoint/replay contract](../../002-identity-sensing/contracts/delivery.md). One in-flight input per process. Confirm the configured baseline before handling the first input if no usable checkpoint exists. Save progress only after acknowledgement of eligible output, reported invalid-input skip, or confirmed quarantine for the current assignment.
- Retry the same encoded result and key without evaluating or applying the observation a second time. An unresolved normal or quarantined delivery leaves input replayable, subject to input and checkpoint retention. A missing acknowledgement can still mean the record reached the destination; this is at-least-once delivery. Controlled stop stops fetching, allows bounded completion (10 seconds by default), and reports unresolved disposition.
- Commit the deterministic in-memory change only after a complete analysis decision, before delivery. No delivery or checkpoint rollback, no shared or persisted state, and no global event order. Restart clears analysis history. Match preview/live results only for the same order, settings and starting state. Route a coherent upstream group to one analyzer where its members must be assessed together; do not rewrite keys to change routing.
- Rule or state errors that can produce safe output yield `not_analyzed` with an explicit reason and no partially applied update. Unexpected unrecoverable failures stop processing with a sanitized reason, without saving progress for the affected input. Capacity, late input, or unassigned membership are valid output cases, not invalid-input dispositions.

## Reporting

At the shared periodic and final report points distinguish received, published, quarantined, invalid and failed deliveries; evidence collection attempts, scoped observations and retained fact counts; rules evaluated and rule/state failures; findings by type; recovery outcomes; active windows, expiry, eviction, and state, evidence, work and lateness limits. Distinguish final unconfirmed publication from checkpoint, consume and shutdown failures. Report fixed reason codes, safe rule or operation labels, aggregate counts and input location as appropriate. Omit event payloads, private identifiers and evidence values, key bytes, credentials and native exception text.
