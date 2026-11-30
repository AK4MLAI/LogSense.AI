# Noise Analysis CLI, Configuration, and Delivery

```text
logsense-noise run --config <noise.yaml>
logsense-noise preview --config <noise.yaml> --input <samples.ndjson>
logsense-noise --help
```

`run` operates in the foreground and supports Ctrl+C and supported `SIGTERM`. It writes diagnostics to stderr. `preview` reads UTF-8 NDJSON in file order with empty initial state and writes one enriched JSON object per valid line to stdout. Invalid lines emit a sanitized line number and reason to stderr and do not update state. Preview never opens Kafka clients, looks up credentials, publishes, quarantines, or changes offsets. Its stdout intentionally includes original event data and must be treated as log data.

| Exit code | Meaning |
|---|---|
| `0` | Help, completed preview with no rejected lines, or controlled stop with no unresolved work |
| `1` | Runtime failure, stop with unresolved work, preview input/output failure, or preview with invalid records |
| `2` | Command usage or configuration error; no event processing starts |

## Configuration

`noise` follows [Analysis Configuration 1.0](./analysis-config.md). Reuse `agent` and `kafka` validation, connection security, and lifetime settings from the [semantic CLI and delivery contract](../../003-semantic-understanding/contracts/cli-delivery.md). `run` requires Kafka bootstrap settings. `preview` accepts analysis-only configuration; if live settings are supplied, validate their structure without resolving credentials or inspecting a CA bundle.

| Setting | Contract |
|---|---|
| `kafka.input_topic` | `logs-semantic` by default |
| `kafka.output_topic` | `logs-noise-analyzed` by default |
| `kafka.consumer_group` | `logsense-noise` by default |
| `kafka.start_from` | `beginning` by default; `end` also supported when no saved position is usable |
| `kafka.invalid_input.policy` | `skip` by default, or `quarantine` |
| `kafka.invalid_input.error_topic` | Required for quarantine; forbidden for skip; distinct from input and output |

Topics must be provisioned; the stage does not create them. Default retry, delivery, checkpoint and shutdown options and bounds are shared with the existing live stages, including the 10-second default stop limit.

## Delivery

- Use the [shared delivery and replay contract](../../002-identity-sensing/contracts/delivery.md). Confirm the configured baseline before handling the first input if no saved position is usable. Handle one input at a time; save progress per input partition only after acknowledgement of normal output, a reported configured skip, or confirmed quarantine. Never commit from an assignment that no longer owns the input.
- Analyze once per attempt and retry the same encoded payload and key. Exhausted retries leave the record replayable; a failed quarantine never silently becomes a skip. On controlled stop, stop fetching, allow bounded completion of pending work, and report any unresolved disposition.
- State is run-local and not rolled back after a delivery or checkpoint failure. A source replay processed as a new attempt is a new observation, subject to time and capacity rules; it can increase the current count. A new stage process starts with no counts. Multiple instances do not share groups. Delivery is at least once, subject to the broker retaining input and group offsets; confirmed output can be duplicated if saving progress fails. Downstream consumers can reconcile duplicates by original `event_id`.
- Recoverable analysis limits produce a normal enriched output with explicit status and reason. Malformed input follows the configured disposition. Preserve the original output key and quarantine bytes as described in the [event contract](./noise-event.md).

## Reporting

At the existing periodic and shutdown report points, report received, invalid, quarantined, published, and each overall analysis status; `new_group` and `matched` observations; each noise classification; and normalization limits, other recoverable analysis failures, expiry events, and capacity hits. Report active groups as a current gauge, not a cumulative count. Count final unconfirmed publication failures separately from checkpoint, consumption, and shutdown failures. Retries do not increment the observation or analysis counters. Use stage names, fixed reason codes, and input location to explain failures; do not log raw messages, normalized text, policy reason text, key bytes, sensitive evidence values, credentials, or raw native errors.
