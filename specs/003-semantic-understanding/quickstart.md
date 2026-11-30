# Windows Quickstart: Semantic and Event Understanding

Run this guide **after implementation**, from the repository root in PowerShell with CPython 3.13 x64. Use synthetic fixtures only. Preview does not require Kafka. For live checks, provision a dedicated local broker and disposable topics and groups.

## 1. Install and preview (SC-001, SC-002)

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e '.[test]'
& .\.venv\Scripts\logsense-semantic.exe preview --config .\tests\fixtures\semantic\rules.yaml --input .\tests\fixtures\semantic\samples.ndjson
& .\.venv\Scripts\python.exe -m pytest -q .\tests\unit
```

The fixture rule file is broker-free. Expect 16 valid enriched lines and exit `0`, including these cases in the following order:

| Case | Expected category / action / outcome | Status |
|---|---|---|
| Startup completed | `lifecycle` / `started` / `success` | `classified` |
| Request received | `request` / `received` / `not_applicable` | `classified` |
| Request completed successfully | `request` / `completed` / `success` | `classified` |
| Request failed | `request` / `failed` / `failure` | `classified` |
| Dependency call succeeded | `dependency` / `called` / `success` | `classified` |
| Dependency call timed out | `dependency` / `timed_out` / `failure` | `classified` |
| Validation rejected operation | `validation` / `rejected` / `failure` | `classified` |
| Resource created | `operation` / `created` / `success` | `classified` |
| Resource updated | `operation` / `updated` / `success` | `classified` |
| Resource deleted | `operation` / `deleted` / `success` | `classified` |
| Retry observed, not final outcome | `operation` / `retried` / `not_applicable` | `classified` |
| Explicit operation exception and failure | `exception` / `failed` / `failure` | `classified` |
| Insufficient evidence | `unknown` / `unknown` / `unknown` | `unknown` |
| Equal-priority request outcome conflict | `request` / `completed` / `unknown` | `ambiguous` |
| Successful request from non-Java producer | `request` / `completed` / `success` | `classified` |
| Supported operation outcome only | `unknown` / `unknown` / `success` | `partial` |

Confirm optional attributes (including a duration with an explicit unit), provenance, and original values against the [event and rule contracts](./contracts/semantic-event.md). Unit tests must compare three repeat evaluations and one with rule, pack, and event order reversed, ignoring only `semantic.resolved_at`. Also test severity-only and identity-only cases, an incomplete result, exactly-at and over-limit text, and an extraction failure that leaves the classification intact.

## 2. Compare live and preview output (SC-001, SC-002)

Start the dedicated Kafka container from the [Epic 1 guide](../001-agent-log-ingestion/quickstart.md#1-start-the-pilot), or substitute your local broker and equivalent commands. With that container running, create separate topics:

```powershell
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic semantic-pilot-input --partitions 1 --replication-factor 1
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic semantic-pilot-output --partitions 1 --replication-factor 1
```

Combine the same fixture rules with live settings. The fixture uses bundled and inline rules only, so moving the config does not change relative pack paths. For the full set of options, see the [CLI and delivery contract](./contracts/cli-delivery.md).

```powershell
New-Item -ItemType Directory -Force -Path .\.logsense-pilot | Out-Null
$kafka = @'
kafka:
  bootstrap_servers: ['127.0.0.1:9092']
  input_topic: semantic-pilot-input
  output_topic: semantic-pilot-output
  consumer_group: semantic-pilot-v1
  start_from: beginning
'@
$rules = Get-Content -LiteralPath .\tests\fixtures\semantic\rules.yaml -Raw -Encoding UTF8
[IO.File]::WriteAllText((Join-Path $PWD.Path '.logsense-pilot\semantic.yaml'), ($kafka + "`n" + $rules), [Text.UTF8Encoding]::new($false))
& .\.venv\Scripts\logsense-semantic.exe run --config .\.logsense-pilot\semantic.yaml
```

From another terminal, copy the exact fixture bytes into the dedicated broker container, send the file, and read the output. The console consumer may report a timeout after the topic becomes idle.

```powershell
docker cp .\tests\fixtures\semantic\samples.ndjson logsense-kafka-pilot:/tmp/logsense-semantic-samples.ndjson
docker exec logsense-kafka-pilot sh -c '/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic semantic-pilot-input < /tmp/logsense-semantic-samples.ndjson'
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic semantic-pilot-output --from-beginning --timeout-ms 6000 --property print.key=true
```

Expect one output for each of the 16 inputs during this healthy run, including `unknown` and `ambiguous`. Unkeyed input uses the original event ID as the key. Audit preservation and decisions by comparing decoded values against the original fixture and preview, ignoring only the completion timestamp for decision parity. Use the automated comparison for high-precision numeric values rather than rounding them through a console display.

## 3. Verify checkpoint recovery, quarantine, and stop (SC-003, SC-004)

Run both integration suites against the dedicated local broker; neither should modify other workloads. An unreachable configured broker should fail these checks.

```powershell
$env:LOGSENSE_TEST_BOOTSTRAP = '127.0.0.1:9092'
& .\.venv\Scripts\python.exe -m pytest -q .\tests\integration\test_semantic_kafka.py .\tests\integration\test_identity_kafka.py
Remove-Item Env:LOGSENSE_TEST_BOOTSTRAP
```

Verify that:

1. A rejected valid publication does not advance its group's saved position. Restore the topic, restart the same group, and verify replay with the unchanged event ID and key. Test a fresh `end` group with a confirmed baseline and a failure on the first new record. Existing saved positions take precedence over the fallback.
2. Both malformed-input policies continue to a subsequent valid event after the reported skip or confirmed quarantine. Verify original invalid bytes survive quarantine and that a rejected error-topic delivery leaves the input uncommitted.
3. Ctrl+C during unconfirmed work exits within the documented 10-second default deadline; the unfinished input is replayable. Reporting distinguishes all semantic statuses, extraction issues, and failures from confirmed publications and contains none of the synthetic secret, payload, or key markers.
4. The earlier-stage regression suites pass. Verify the supported raw ingestion path separately using the [Epic 1 fixture procedure](../001-agent-log-ingestion/quickstart.md#2-verify-normal-delivery-sc-001).

## 4. Operator handoff (SC-005)

With prerequisites available, have two first-time operators independently run preview and explain a classified and an ambiguous result from the evidence. Record each person's elapsed time and whether either required assistance. Do not count automated runs as operator observations.

**Implementation handoff result**: No first-time operators were available. Zero of the two required timed observations were collected, so SC-005 remains unverified.
