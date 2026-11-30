# CLI and Configuration Contract

```text
logsense-identity run --config <identity.yaml>
logsense-identity preview --config <identity.yaml> --input <samples.ndjson>
logsense-identity --help
```

`run` operates in the foreground and supports a controlled stop via Ctrl+C or a supported `SIGTERM`. It writes operational diagnostics to stderr, not stdout. `preview` reads UTF-8 NDJSON from a file, uses the same input validation and resolver, and writes one enriched JSON object per valid line to stdout. Invalid lines produce sanitized diagnostics on stderr and are skipped; preview never quarantines, connects to a broker, or resolves credentials. No valid input is modified. Preview writes event data to its explicit output; handle redirected output as log data.

| Exit code | Meaning |
|---|---|
| `0` | Help, completed preview with no rejected lines, or a controlled stop with no unresolved work. A live run can still exit `0` after a configured skip or confirmed quarantine. |
| `1` | Runtime failure, stop with unresolved work, or preview with invalid records or read/write failures. |
| `2` | Command usage or configuration error; no processing starts. |

## YAML shape

Use one UTF-8 YAML document with mappings as shown below. Reject duplicate keys, unknown settings, invalid types, and explicit `null` in configuration. Validate all provided settings without printing arbitrary values. `run` requires the `kafka` block and validates referenced environment secrets. `preview` accepts a rule-only document and does not resolve environment secrets even when a valid live configuration is supplied.

```yaml
kafka:
  bootstrap_servers: ['127.0.0.1:9092']
  input_topic: identity-pilot-raw
  output_topic: identity-pilot-identified
  consumer_group: identity-pilot-v1
  start_from: beginning
  invalid_input:
    policy: skip
rules:
  field_mappings:
    - id: service-from-deployment
      dimension: service
      path: attributes.deployment.service
      kind: configured_extraction
  profiles:
    - id: invoice-api-local
      match:
        source_id: invoice-source
      values:
        application: invoice-platform
        environment: development
  normalization:
    environment:
      aliases:
        development: dev
```

### Connection and delivery settings

| Key | Contract |
|---|---|
| `agent.log_level` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`; default `INFO`. Controls routine diagnostics; disposition notices required for skip, unresolved work, or fatal failure are always reported. |
| `kafka.bootstrap_servers`, `kafka.security` | Use the [Epic 1 connection settings](../../001-agent-log-ingestion/contracts/cli-config.md#yaml-fields) for endpoints, TLS and SASL, including environment-variable credentials. Plaintext is for a trusted local broker only. Relative CA paths resolve from the YAML's directory. |
| `kafka.input_topic`, `kafka.output_topic`, `kafka.consumer_group` | Defaults `logs-raw`, `logs-identified`, and `logsense-identity`. A consumer group is nonblank. Topics exist before use; no automatic topic creation. |
| `kafka.start_from` | `beginning` (default) or `end` when no saved position is usable. See the [delivery contract](./delivery.md) for recording the chosen starting position before processing. |
| `kafka.invalid_input.policy`, `kafka.invalid_input.error_topic` | `skip` (default) or `quarantine`. Quarantine requires a distinct, pre-created, access-restricted error topic; skip does not accept an error topic. All three topic names must be distinct when configured. |
| `kafka.delivery_timeout_ms`, `kafka.retry_attempts`, `kafka.retry_backoff_ms` | Per-attempt delivery budget `100..10000` ms (default `5000`), additional attempts after the first `0..3` (default `1`), and backoff `0..2000` ms (default `250`). The stage retries eligible delivery failures only. |
| `kafka.checkpoint_timeout_ms`, `kafka.shutdown_timeout_ms` | Checkpoint confirmation budget `100..5000` ms (default `3000`) and graceful stop budget `1000..15000` ms (default `10000`); the shutdown deadline caps both delivery and checkpoint waits. |

### Rule settings

`rules` and its children are optional. The dimension names are `application`, `service`, `component`, `host`, `instance`, and `environment`. Built-in field rules map each corresponding direct member under `parsed` to its dimension as `parsed_identity_field` (ID `default:<dimension>`); `parsed.logger` maps only to component as `configured_extraction` (ID `default:logger`). If present, `rules.field_mappings` **replaces** the built-in list, and an empty list disables it. To extend rather than replace, include the desired default paths alongside custom mappings. An explicit config is responsible for treating field values as evidence, not as verified identities.

- **Field mappings** accept `id`, `dimension`, `path`, and `kind`. A path is two or more dot-separated literal object-member names of letters, digits, underscores, or hyphens; root is `parsed`, `source`, or `attributes`. No array traversal, wildcard, or escaping. `parsed_identity_field` requires `parsed`; `source_metadata` requires `source`; `configured_extraction` allows `parsed` or `attributes`. No rule reads raw text.
- **Profiles** accept `id`, `match`, and `values`. `match` contains at least one of `source_id`, `source_location`, or `source_location_prefix`; all predicates must match. Locations compare as case-sensitive literal strings with no filesystem access, and a directory prefix should include its trailing separator. `values` contains at least one explicitly named dimension. Profile rule IDs use `profile:<id>:<dimension>`. Field and profile IDs use `[A-Za-z0-9_-]+`, and IDs are unique within each list.
- **Precedence** accepts `rules.precedence.default` and per-dimension overrides (for example `rules.precedence.service`). Each configured list is a complete permutation of `source_profile`, `parsed_identity_field`, `source_metadata`, `configured_extraction`. The order shown is the default from highest to lowest. Same-rank disagreement is a conflict, not a first-match win.
- **Normalization** accepts `rules.normalization.<dimension>` settings: `trim` (Boolean, default true), `case` (`preserve`, `lower`, or `upper`; default `preserve`), `strip_prefix`, `strip_suffix` (optional nonempty literals), and `aliases` (map of text to nonblank canonical text). Compare alias keys and targets after the same pre-alias transforms; reject duplicates after normalization, chains, and cycles. Use the resulting canonical value; preserve original values as evidence.
