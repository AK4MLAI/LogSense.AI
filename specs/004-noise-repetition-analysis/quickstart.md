# Windows Quickstart: Noise and Repetition Analysis

Run after implementation, from the repository root in PowerShell with CPython 3.13 x64. Use synthetic fixtures only. Preview is broker-free. Live checks require a dedicated local Kafka broker with disposable topics and consumer groups.

## 1. Install and preview (SC-001, SC-002, SC-003)

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e '.[test]'
& .\.venv\Scripts\logsense-noise.exe preview --config .\tests\fixtures\noise\analysis.yaml --input .\tests\fixtures\noise\samples.ndjson
& .\.venv\Scripts\python.exe -m pytest -q .\tests\unit
```

The fixture run should exit `0` with one enriched output per valid line. Compare decoded values outside `noise_analysis` against the originals and validate the added block against the [schema](./contracts/noise-analysis.v1.schema.json). The automated fixture should verify:

| Case | Expected outcome |
|---|---|
| Same group with times at seconds 5, 25, then 10 in a 60-second window | `new_group`, `matched`, `matched`; third count 3, first seen at 5, last seen at 25, rate 0.05 |
| Observation at the next boundary and then one in the closed window | Boundary starts at count 1 with the same group ID; the late observation has no metrics and does not change the active count |
| Variable message values and distinct services or components | Only configured replacements coalesce text; a different included service or component separates groups |
| Missing application time and missing enrichment | Valid ingestion time supports the configured fallback; with fallback disabled, metrics are unavailable; missing optional dimensions follow their configured mode |
| Capacity, expiry, and restart | At capacity an untracked group gets no count; after logical expiry it can start at 1; a fresh run has no earlier counts |
| Repetition and policy precedence | Repeated failure is not automatically noise; review, exclusion, missing evidence, and disabled analysis are distinct |

Repeat the grouping fixture three times with identical inputs and fresh state, comparing everything except `analyzed_at`. Exercise `partial`, `unknown`, and `not_evaluated` with appropriate settings; a disabled or inconclusive result must not remove an output. See the [data model](./data-model.md) for precise clock, expiry, and replay semantics.

## 2. Compare live and preview results (SC-001, SC-002, SC-003)

Use the dedicated broker from the [Epic 1 pilot guide](../001-agent-log-ingestion/quickstart.md#1-start-the-pilot), or substitute a fresh local equivalent. A single partition preserves the fixture observation order. Create distinct pilot topics:

```powershell
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic noise-pilot-input --partitions 1 --replication-factor 1
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic noise-pilot-output --partitions 1 --replication-factor 1
New-Item -ItemType Directory -Force -Path .\.logsense-pilot | Out-Null
$kafka = @'
kafka:
  bootstrap_servers: ['127.0.0.1:9092']
  input_topic: noise-pilot-input
  output_topic: noise-pilot-output
  consumer_group: noise-pilot-v1
'@
$rules = Get-Content -LiteralPath .\tests\fixtures\noise\analysis.yaml -Raw -Encoding UTF8
[IO.File]::WriteAllText((Join-Path $PWD.Path '.logsense-pilot\noise.yaml'), ($kafka + "`n" + $rules), [Text.UTF8Encoding]::new($false))
& .\.venv\Scripts\logsense-noise.exe run --config .\.logsense-pilot\noise.yaml
```

In another terminal, copy and send the same fixture used in preview, then read the output. The console consumer can time out once the topic is idle.

```powershell
docker cp .\tests\fixtures\noise\samples.ndjson logsense-kafka-pilot:/tmp/logsense-noise-samples.ndjson
docker exec logsense-kafka-pilot sh -c '/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic noise-pilot-input < /tmp/logsense-noise-samples.ndjson'
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic noise-pilot-output --from-beginning --timeout-ms 6000 --property print.key=true
```

Expect the same decisions, counts, and evidence as preview and an output for every valid input. Unkeyed input falls back to the event ID. The integration suite should also generate 100 successful health-check observations of one group in one fresh window: 99 do not meet that policy, observation 100 is `noise` with rule evidence, and all 100 are delivered. Do not mix the health-check sequence with prior state for the same group.

## 3. Verify outage, invalid input, and prior-stage regressions (SC-004)

With the dedicated broker running, use the existing integration environment convention:

```powershell
$env:LOGSENSE_TEST_BOOTSTRAP = '127.0.0.1:9092'
try {
    & .\.venv\Scripts\python.exe -m pytest -q .\tests\integration
    if ($LASTEXITCODE -ne 0) { throw 'Kafka integration checks failed' }
} finally {
    Remove-Item Env:LOGSENSE_TEST_BOOTSTRAP
}
```

Check that default and custom topics work, accepted input key bytes are preserved, and checkpoint progress waits for a confirmed disposition. Rejected normal or quarantine publication must leave the input replayable with its original ID and key after recovery. Confirm `skip` and `quarantine` separately, then check that the next valid input is delivered. Interrupt a run with unresolved work and verify the configured stop bound. Diagnostics must distinguish analysis and infrastructure outcomes and omit synthetic secret, key, and raw-payload markers. Earlier identity and semantic integrations must continue to pass. Use only a broker dedicated to this procedure; clean up only the topics, files and container created for it.

**Implementation validation (SC-001 through SC-004)**: 200 broker-free tests and 24 integration tests passed on Windows x64 with dedicated Kafka 4.4. The installed command published all eight fixture events without changing their upstream values; the live decisions matched three broker-free previews. The 100th health-check observation was labeled `noise`, and all 100 observations were delivered. Unconfirmed output and quarantine deliveries remained replayable, and diagnostics omitted the synthetic private values.

## 4. Operator handoff (SC-005)

With prerequisites available, have two first-time operators independently run preview and explain a repetition count and a noise or exclusion decision using the displayed evidence. Record whether each completes without assistance within 15 minutes. Automated checks do not substitute for these observations.

**Implementation handoff result**: No first-time operators were available. Zero of the two required timed observations were collected; SC-005 remains unverified.
