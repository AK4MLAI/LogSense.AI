# Windows Quickstart: Pattern, Anomaly, and Novelty Detection

Run after implementation, from the repository root in PowerShell with Python 3.13 x64. Use synthetic fixtures. A live test needs a dedicated local Kafka broker with disposable topics and groups; preview does not require Kafka.

## 1. Install and preview (SC-001, SC-002, SC-003)

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e '.[test]'
& .\.venv\Scripts\logsense-pattern.exe preview --config .\tests\fixtures\pattern\analysis.yaml --input .\tests\fixtures\pattern\samples.ndjson
& .\.venv\Scripts\python.exe -m pytest -q .\tests\unit
```

Preview should emit six enriched records: an immediate invoice first sighting, an in-retention repeat, a first sighting for the same signature in the payment service, an invoice heartbeat carrying the completed frequency finding (count 2), an invoice observation in an open window, and an observation without usable service identity. Preview does not close that open window at the end of the file. To demonstrate closure, supply a carrier in the same scope at or after the window end plus configured lateness. Compare all original values with the fixture and validate the addition against the [schema](./contracts/pattern-analysis.v1.schema.json).

Use the broker-free test sequences to exercise these boundaries with separate configurations:

| Scenario | Expected decision |
|---|---|
| 19 then 20 matching observations in covered five-minute windows | Only 20 meets the inclusive upper bound |
| A known group is absent from a covered window | A carrier in the same scope reports zero, but another service or silence cannot close the window |
| A zero reference and a rolling baseline | Zero gives no relative decision; three eligible windows of 8, 10 and 12 give a reference of 10 for the next window, not a mean that includes it |
| Out-of-order input before and after the inclusive closure threshold | The open window accepts eligible observations; the closed window is never changed or reissued |
| New signature, repeat, expiry, and restart | First accepted sighting is scoped; a repeat is not flagged; loss of history is visible and does not promise lifetime novelty |
| Failure share 40/100 versus a 10% baseline; then only 99 usable samples | 30-percentage-point change at 100; insufficient samples at 99 |
| At least five observations for each of two configured separate groups | Finding only in the same scope and closed window; no finding from cross-scope or unconfigured combinations |

Compare three fresh evaluations, ignoring only `analyzed_at`. Check configured limits, deterministic omitted findings and catch-up counts, and that reported `unknown`, `partial`, and `not_evaluated` events remain intact. See the [data model](./data-model.md) for exact arithmetic, coverage, and time behavior.

## 2. Compare live and preview (SC-001, SC-002, SC-003)

Start a dedicated broker from the [Epic 1 pilot guide](../001-agent-log-ingestion/quickstart.md#1-start-the-pilot), or substitute a fresh local equivalent. Use a single partition to preserve fixture order:

```powershell
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pattern-pilot-input --partitions 1 --replication-factor 1
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pattern-pilot-output --partitions 1 --replication-factor 1
New-Item -ItemType Directory -Force -Path .\.logsense-pilot | Out-Null
$kafka = @'
kafka:
  bootstrap_servers: ['127.0.0.1:9092']
  input_topic: pattern-pilot-input
  output_topic: pattern-pilot-output
  consumer_group: pattern-pilot-v1
'@
$rules = Get-Content -LiteralPath .\tests\fixtures\pattern\analysis.yaml -Raw -Encoding UTF8
[IO.File]::WriteAllText((Join-Path $PWD.Path '.logsense-pilot\pattern.yaml'), ($kafka + "`n" + $rules), [Text.UTF8Encoding]::new($false))
& .\.venv\Scripts\logsense-pattern.exe run --config .\.logsense-pilot\pattern.yaml
```

From another PowerShell terminal, publish the same fixture used in preview and read the outputs:

```powershell
docker cp .\tests\fixtures\pattern\samples.ndjson logsense-kafka-pilot:/tmp/logsense-pattern-samples.ndjson
docker exec logsense-kafka-pilot sh -c '/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pattern-pilot-input < /tmp/logsense-pattern-samples.ndjson'
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic pattern-pilot-output --from-beginning --timeout-ms 6000 --property print.key=true
```

Expect one output per valid input and identical decisions and original values to preview, ignoring completion timestamps. The console consumer can time out after the topic becomes idle. Unkeyed input falls back to the event ID. Use the automated value comparison for high-precision numeric fields.

## 3. Verify recovery and previous stages (SC-004)

```powershell
$env:LOGSENSE_TEST_BOOTSTRAP = '127.0.0.1:9092'
try {
    & .\.venv\Scripts\python.exe -m pytest -q .\tests\integration
    if ($LASTEXITCODE -ne 0) { throw 'Kafka integration checks failed' }
} finally {
    Remove-Item Env:LOGSENSE_TEST_BOOTSTRAP
}
```

Check default/custom topic and group behavior, output and quarantine failures, both invalid dispositions, and controlled stop. Confirm unsettled inputs can replay with their original ID and key, previous-stage regressions pass, and restarted observed history is empty. Assert that diagnostics distinguish detector, state, and publication failures and omit synthetic sensitive markers. Do not treat skipped tests as a pass. Stop the stage and clean up only the dedicated broker, topics, and files created for this procedure. See the [delivery contract](./contracts/cli-delivery.md) for the expected checkpoint and replay behavior.

**Implementation validation (SC-001 through SC-004)**: 253 broker-free tests and 30 Kafka integration tests passed on Windows x64 against a dedicated Kafka 4.4 broker, including 24 earlier-stage regressions. The installed command published all six fixture events without changing their upstream values; the live decisions matched three broker-free previews. The recovery tests confirmed replay after rejected normal or quarantine publication and after interrupted acknowledgement. Diagnostics omitted the synthetic private values.

## 4. Operator handoff (SC-005)

With prerequisites available, have two first-time operators independently use the prepared examples to explain one frequency finding, one novelty finding and one insufficient-evidence outcome. Record whether each completes without assistance within 15 minutes. Automated checks do not replace these observations.

**Implementation handoff result**: No first-time operators were available. Zero of the two required timed observations were collected; SC-005 remains unverified.
