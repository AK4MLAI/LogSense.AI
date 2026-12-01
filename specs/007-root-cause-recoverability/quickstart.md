# Windows Quickstart: Root-Cause and Recoverability Analysis

Run **after implementation**, from the repository root in PowerShell with Python 3.13 x64. Use synthetic input only. Preview needs no broker; live tests need a dedicated local Kafka broker with disposable topics and groups. No production topics, logs, or credentials are required.

## 1. Preview and validate the event contract (SC-001 through SC-004)

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e '.[test]'
& .\.venv\Scripts\logsense-root-cause.exe preview --config .\tests\fixtures\root_cause\analysis.yaml --input .\tests\fixtures\root_cause\samples.ndjson
& .\.venv\Scripts\python.exe -m pytest -q .\tests\unit\test_root_cause_config.py .\tests\unit\test_root_cause_analysis.py .\tests\unit\test_root_cause_runtime.py
```

The sample uses the [example pack](./contracts/analysis-config.md#example-pack) and supported Epic 6 group membership. Expected sequence:

1. A dependency timeout opens the first group. The finding is a candidate cause with its rule and source event; recovery is `unknown/no_indicator`.
2. The first retry starting in the same operation yields `ongoing`. It is not yet a repeated-retry finding.
3. A second distinct retry in that operation adds a contributing condition without reclassifying the timeout.
4. An unrelated group reports successful completion. It does not contribute to any later result for the first group.
5. A terminal failure in the first operation with the configured dependency link supports a symptom and yields `failed`.
6. A qualifying successful retry appears later in application time. Recovery is `recovered/superseding_success`, with evidence for both outcomes. Previously published snapshots are unchanged.
7. An ambiguous event points toward the first group. It is still forwarded with insufficient evidence and cannot borrow the group's recovery result.

The tests validate each addition against the [result schema](./contracts/root-cause-analysis.v1.schema.json) and compare precise decoded originals, including unknown fields, optional malformed enrichments and private markers. Run the synthetic ordered fixture from empty state three times: snapshots must match. Also exercise the following labeled variants:

| Case | Expected outcome |
|---|---|
| A supporting clause and an independent rule with distinct support; explicit contradiction is later added | Both hypotheses may remain; the affected one cites both sides and is qualified or weakened as configured |
| Same timestamps, different groups or operations; ordering without a configured relationship; probable-only reference | No borrowed support or cause based on time alone |
| Generic terminal success and failure with no supersession, and a configured success at the same application instant as failure | `unknown/terminal_conflict` with both sides; a tie does not prove a later retry |
| Silence, missing operation, recovery disabled, and only positive in-progress evidence | Distinct `unknown` reasons, `not_assessed/disabled`, and `ongoing` respectively; no remediation |
| Count jump, duplicate event ID, then a distinct missing member within allowed lateness | Explicit gap, no duplicate witness, clear the reorder gap only when retained distinct count positions account for it |
| Prior progress 10:05, allowance 60 s; test 10:04:00 and 10:03:59 | First eligible, second `late` with no state update or inherited decision |
| Five-minute expiry, two active scopes, tied recency, then restart | Exact-boundary expiry before capacity eviction; stable group-ref tie-break; fresh partial history for a mid-group event after restart |
| Event, fact, work and output evidence caps; inject rule and state failures | Caps never exceeded; no partial proof or mutation masquerades as success; unrelated scopes remain usable |

## 2. Verify live output, replay, and prior behavior (SC-001, SC-004, SC-005)

Start a dedicated broker from the [Epic 1 pilot guide](../001-agent-log-ingestion/quickstart.md#1-start-the-pilot), or substitute a fresh local equivalent. The integration suite provisions isolated topics; the endpoint must be reachable and allow the suite to create them. Enable broker tests only against that broker:

```powershell
$previousBootstrap = $env:LOGSENSE_TEST_BOOTSTRAP
try {
    $env:LOGSENSE_TEST_BOOTSTRAP = '127.0.0.1:9092'
    & .\.venv\Scripts\python.exe -m pytest -q .\tests\integration\test_root_cause_kafka.py
    if ($LASTEXITCODE -ne 0) { throw 'Epic 7 Kafka checks failed' }
    & .\.venv\Scripts\python.exe -m pytest -q .\tests\unit .\tests\integration
    if ($LASTEXITCODE -ne 0) { throw 'LogSense regression checks failed' }
} finally {
    $env:LOGSENSE_TEST_BOOTSTRAP = $previousBootstrap
}
```

Require at least 1,000 supported events in the live acceptance fixture, all delivered with unchanged original decoded values and exactly one addition. Include disabled, late, unassigned, and unavailable-evidence cases. Verify key preservation including empty keys, preview/live parity on one ordered partition, and both invalid-input policies. Force rejected or unconfirmed output and quarantine delivery; no progress may pass it. After recovery the unresolved valid input can replay with its original identity and key. Inject invalid settings before input and scan captured diagnostics for synthetic private markers. Skipped live checks are not a pass.

For manual live operation, add `kafka.bootstrap_servers` and fresh topic/group names to a local copy of the test YAML, provision those topics, and run:

```powershell
& .\.venv\Scripts\logsense-root-cause.exe run --config .\.logsense-pilot\root-cause.yaml
```

Publish only synthetic correlated events to that input and inspect the configured output with a local Kafka consumer. Follow the [CLI and delivery contract](./contracts/cli-delivery.md) for shutdown and replay expectations. Clean up only the disposable resources created for this exercise.

**Automated validation (SC-001 through SC-005)**: 341 broker-free tests, all 37 earlier-stage Kafka regression checks, and all 7 Epic 7 Kafka checks passed on Windows with Kafka 4.4. No checks were skipped. Three ordered previews matched live output. The live acceptance exercise preserved all 1,000 supported events and their keys, with exactly one addition per event. Replay passed after rejected delivery and a withheld acknowledgement. The installed wheel's console command also produced all seven expected preview results.

## 3. Operator handoff (SC-006)

Give two first-time operators the operating instructions and prepared outputs for a candidate cause, contributor, symptom, and unknown recovery. In independent 15-minute sessions, each must identify the source evidence for the candidate, distinguish the contributor from the symptom, and explain the unknown assessment without assistance. Record both outcomes; automated checks do not substitute for this exercise.

**Handoff status**: SC-006 is unverified. No first-time operators were available for the two timed sessions.
