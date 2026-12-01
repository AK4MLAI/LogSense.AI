# Windows Quickstart: Transaction and Request Correlation

Run after implementation, from the repository root in PowerShell with Python 3.13 x64. Use synthetic fixtures only. Preview is broker-free. Live validation requires a dedicated local Kafka broker with disposable topics and groups.

## 1. Preview and check decisions (SC-001, SC-002, SC-003)

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e '.[test]'
& .\.venv\Scripts\logsense-correlate.exe preview --config .\tests\fixtures\correlation\correlation.yaml --input .\tests\fixtures\correlation\samples.ndjson
& .\.venv\Scripts\python.exe -m pytest -q .\tests\unit
```

The fixture uses the [example rules](./contracts/correlation-config.md#example). Expect seven outputs in order:

1. A request in `prod` opens a group with `incomplete/awaiting_peer`.
2. The same trimmed request from another service in `prod` confirms membership in that group.
3. The same request in `staging` opens a different group.
4. A separate transaction with a workflow identifier in `prod` opens a transaction group.
5. A workflow-only event just inside the time bound references that group as probable without adding a member.
6. An event carrying both the original `prod` request and the separate transaction is ambiguous and joins neither.
7. An event with no usable identifier is uncorrelated and is still forwarded.

Validate the new block against the [schema](./contracts/correlation.v1.schema.json) and compare every original decoded value with the input, including unknown fields and upstream enrichment. Compare three fresh previews in order; the correlation blocks should match exactly. A larger automated fixture must confirm that 1,000 or more valid inputs arrive unchanged except for their additions.

Use independent tests to check the design boundaries:

| Case | Expected outcome |
|---|---|
| Same request value in different scopes; only one component of an otherwise matching composite key | No link through the incompatible scope or incomplete composite key |
| Explicit same-trace parent-child span, then wrong trace or absent parent | Evidence identifies the same-trace parent; neither invalid case confirms a parent link |
| Explicit policy among competing groups, then multiple eligible groups at the highest rule rank or an incompatible trace | Only one eligible winner can be selected; conflicts stay visible and losing identifiers are not copied |
| Matching non-time evidence 4 minutes 59 seconds away, at five minutes, and proximity alone | Probable just inside the window; no qualified reference at the boundary or with time alone |
| One observation at the lateness boundary, one older; candidate before and exactly at expiry | Boundary lateness is eligible; older input cannot mutate membership; expiry excludes the group at the boundary |
| Capacity, omitted summaries, and reopening | Evict the deterministic victim; changing display bounds never drops a posting; excess decision keys refuse admission; a reopened group has a new reference |

## 2. Verify live output and recovery (SC-001 through SC-004)

Start a dedicated broker from the [Epic 1 pilot guide](../001-agent-log-ingestion/quickstart.md#1-start-the-pilot), or substitute a fresh local equivalent. For a manual live run, provision a fresh one-partition input and output and use the same test fixture rules:

```powershell
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic correlation-pilot-input --partitions 1 --replication-factor 1
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic correlation-pilot-output --partitions 1 --replication-factor 1
New-Item -ItemType Directory -Force -Path .\.logsense-pilot | Out-Null
$kafka = @'
kafka:
  bootstrap_servers: ['127.0.0.1:9092']
  input_topic: correlation-pilot-input
  output_topic: correlation-pilot-output
  consumer_group: correlation-pilot-v1
'@
$rules = Get-Content -LiteralPath .\tests\fixtures\correlation\correlation.yaml -Raw -Encoding UTF8
[IO.File]::WriteAllText((Join-Path $PWD.Path '.logsense-pilot\correlation.yaml'), ($kafka + "`n" + $rules), [Text.UTF8Encoding]::new($false))
& .\.venv\Scripts\logsense-correlate.exe run --config .\.logsense-pilot\correlation.yaml
```

From another PowerShell terminal in the same repository:

```powershell
docker cp .\tests\fixtures\correlation\samples.ndjson logsense-kafka-pilot:/tmp/logsense-correlation-samples.ndjson
docker exec logsense-kafka-pilot sh -c '/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic correlation-pilot-input < /tmp/logsense-correlation-samples.ndjson'
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic correlation-pilot-output --from-beginning --max-messages 7 --timeout-ms 6000 --property print.key=true
```

The seven live results should match preview and the unkeyed inputs should have their original event IDs as output keys. Stop the manual stage before running automated integration tests:

```powershell
$env:LOGSENSE_TEST_BOOTSTRAP = '127.0.0.1:9092'
try {
    & .\.venv\Scripts\python.exe -m pytest -q .\tests\integration
    if ($LASTEXITCODE -ne 0) { throw 'Kafka integration checks failed' }
} finally {
    Remove-Item Env:LOGSENSE_TEST_BOOTSTRAP
}
```

Check custom topics, original non-null keys (including zero-length), both invalid-input dispositions, unconfirmed output and quarantine, replay, stop, and restart without observed state. Check that safe failure indicators appear without synthetic private payloads, identifiers, delivery key bytes, or credentials. Verify earlier-stage regressions and do not count skipped tests as a pass. Follow the [delivery contract](./contracts/cli-delivery.md) for expected progress behavior. Clean up only the dedicated broker, topics, and files created for this procedure.

**Implementation validation (SC-001 through SC-004):** 294 broker-free tests and 37 integration tests passed on Windows with dedicated Kafka 4.4. No tests were skipped. Three fresh previews matched the seven-record live output. The live acceptance test preserved all 1,000 valid records across independent scopes, including conflicting, late, disabled, and uncorrelated events. Recovery tests verified that rejected publication and interrupted acknowledgements leave input replayable, and that both invalid-input policies allow later valid events to advance.

## 3. Operator handoff (SC-005)

Give two first-time operators the operating instructions and prepared confirmed, ambiguous, incomplete, and uncorrelated examples. Each must independently identify the evidence for the confirmed cross-service link, explain why the ambiguous result was not confirmed, and distinguish incomplete from uncorrelated within 15 minutes. Record both outcomes; automated checks do not substitute for this exercise.

**Implementation handoff result:** No first-time operators were available. Zero of the two required timed observations were collected; SC-005 remains unverified.
