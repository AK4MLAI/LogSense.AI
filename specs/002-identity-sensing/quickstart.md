# Windows Quickstart: Identity Sensing

Run this guide **after implementation**, from the repository root in PowerShell. Use CPython 3.13 x64 and a dedicated local Kafka broker. Use synthetic fixtures only. The identity stage is independent of the ingestion process; you can publish the fixture directly.

## 1. Install and preview without a broker (SC-001, SC-002)

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e '.[test]'
& .\.venv\Scripts\logsense-identity.exe preview --config .\tests\fixtures\identity\rules.yaml --input .\tests\fixtures\identity\samples.ndjson
```

The planned fixtures include one supported event for each primary evidence case: all six dimensions, source profile only, logger only, absent parsed data with no match, a same-rank conflict, no usable identity, and a non-Java producer. Expect all seven outputs and exit `0`, without Kafka. The config must use the cases in the [rule contract](./contracts/cli-config.md); the [event contract](./contracts/identified-event.md) describes the output. Inspect raw content after parsing JSON and verify that each original member and value remains. Run the broker-free tests to check the four statuses, precision of extension numbers, and stable decisions across three runs and a reversed candidate list:

```powershell
& .\.venv\Scripts\python.exe -m pytest -q .\tests\unit
```

An invalid preview input is skipped with a sanitized diagnostic and nonzero exit; it never affects a topic or offset. To compare live and preview results, use identical rules and input and ignore only `identity.resolved_at`.

## 2. Verify live output

Use the local Kafka container in the [Epic 1 quickstart](../001-agent-log-ingestion/quickstart.md#1-start-the-pilot), or substitute your broker's endpoint and equivalent CLI commands. Do not reuse a shared group's offsets or topics containing prior results. With the dedicated container running, create separate topics:

```powershell
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic identity-pilot-raw --partitions 1 --replication-factor 1
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic identity-pilot-identified --partitions 1 --replication-factor 1
```

Create a local live config by adding a Kafka block to the rules used for preview, as shown in the [CLI contract](./contracts/cli-config.md#yaml-shape). The fixture rules document has no Kafka block. The following creates a UTF-8 file in the ignored pilot directory:

```powershell
New-Item -ItemType Directory -Force -Path .\.logsense-pilot | Out-Null
$kafka = @'
kafka:
  bootstrap_servers: ['127.0.0.1:9092']
  input_topic: identity-pilot-raw
  output_topic: identity-pilot-identified
  consumer_group: identity-pilot-v1
  start_from: beginning
'@
$rules = Get-Content -LiteralPath .\tests\fixtures\identity\rules.yaml -Raw -Encoding UTF8
[IO.File]::WriteAllText((Join-Path $PWD.Path '.logsense-pilot\identity.yaml'), ($kafka + "`n" + $rules), [Text.UTF8Encoding]::new($false))
& .\.venv\Scripts\logsense-identity.exe run --config .\.logsense-pilot\identity.yaml
```

In another terminal, copy the fixture to the dedicated container without transcoding, feed it to the producer, then read the output. The console consumer stops when idle and may report a timeout at that point.

```powershell
docker cp .\tests\fixtures\identity\samples.ndjson logsense-kafka-pilot:/tmp/logsense-identity-samples.ndjson
docker exec logsense-kafka-pilot sh -c '/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic identity-pilot-raw < /tmp/logsense-identity-samples.ndjson'
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic identity-pilot-identified --from-beginning --timeout-ms 6000 --property print.key=true
```

The producer sends unkeyed input, so each output key should be its original event identifier. Expect seven enriched events, each with matching preview decisions and original values. Read the foreground stage's reporting to distinguish received, resolved, partial, unknown, conflict, failed, and confirmed outputs.

## 3. Verify retry, progress, and malformed input (SC-003, SC-004)

Run the integration suite with a **dedicated** broker. It creates its own topics and groups; it must not stop or change other broker workloads.

```powershell
$env:LOGSENSE_TEST_BOOTSTRAP = '127.0.0.1:9092'
& .\.venv\Scripts\python.exe -m pytest -q .\tests\integration\test_identity_kafka.py
Remove-Item Env:LOGSENSE_TEST_BOOTSTRAP
```

Verify these outcomes in the test results and inspect stderr on failure:

1. Both skip and quarantine complete before the associated offset advances, and a later valid input follows. Decode quarantine Base64 to compare the original invalid bytes; check that a failed quarantine send leaves progress unchanged.
2. With the enriched destination rejecting a valid output, the input stays uncommitted. Restore output delivery and restart with the same group; verify the original event ID and key on output. Also exercise an acknowledged write followed by interruption before checkpoint, which may replay an identical decision.
3. Exercise a fresh `end` group: ignore pre-existing history, start accepting new input after the initial position is saved, and prove that a failure on its first new record remains replayable on restart. Check older valid saved positions take priority over the fallback. In a separate case, lose ownership with pending work and verify the old assignment cannot advance progress.
4. Send Ctrl+C to the Windows process while a publication cannot be confirmed. From the signal until process exit, allow at most the configured stop budget (10 seconds by default); verify unresolved progress remains available to replay and reporting contains neither a synthetic payload nor a secret marker.

The [delivery contract](./contracts/delivery.md) defines which failures can be retried and which progress states are observable. The suite should fail rather than report success when its configured broker cannot be reached.

## 4. Operator handoff (SC-005)

With prerequisites already available, ask two first-time operators to independently run a preview, confirm one live result, and explain an unknown or conflict from its evidence. Record whether each completes within 15 minutes without assistance. Use fresh topics and a separate consumer group for each exercise.

**Implementation handoff result**: No first-time operators were available, so zero of the two required observations were collected. SC-005 is unverified. Automated live and preview checks do not substitute for this exercise.
