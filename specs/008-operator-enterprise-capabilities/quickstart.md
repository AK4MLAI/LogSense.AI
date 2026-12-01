# Windows Quickstart: Operator and Enterprise Capabilities

Run from the repository root in PowerShell, with synthetic records only. Use Windows x64, at least four logical cores, 8 GiB RAM, a local SSD, Python 3.13 or later with the [required patched SQLite build](./contracts/result-intake.md#progress-expiry-and-failure), and a dedicated local Kafka broker for live checks. Do not use production topics, databases, identities, or secrets.

## 1. Prepare and run broker-free checks

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -c "import sqlite3; print(sqlite3.sqlite_version)"
& .\.venv\Scripts\python.exe -m pip install -e '.[operator,test]'
& .\.venv\Scripts\python.exe -m pytest -q .\tests\unit\test_operator_projection.py .\tests\unit\test_operator_store.py .\tests\unit\test_operator_api.py .\tests\unit\test_operator_control.py .\tests\unit\test_operator_status.py
```

Verify the SQLite version **before** proceeding; a Python 3.13 version alone is not sufficient. The fixtures use temporary real database files, a controlled clock, locally signed test tokens, and a controlled broker or supervisor adapter where needed. There is no live IdP or connector dependency.

| Scenario | Expected validation |
|---|---|
| SC-001: project a repeatable 1,000-finding set containing pattern, correlation, candidate and recovery rows across two environments; replay transport coordinates and equivalent deliveries | Every authorized matching occurrence appears exactly once over unchanged pages; later distinct snapshots remain distinct. The suite compares retrieved details, original qualifiers and all retained authorized evidence links with the source fixture. |
| SC-004: submit malformed settings, an unauthorized change, a stale revision, an approved valid revision, and a failed cooperative stop/restart | No unauthorized or invalid activation, no secret disclosure. Valid activation occurs only after supervised startup checks and committed audit. When audit is unavailable, no newly requested effect occurs; unclear terminal outcomes are not success. Audit includes actor, action, timestamp, target, and outcome. |
| SC-005: expire evidence, findings, audit, and operational records at separate instants; replay a source occurrence after expiry | Exact-boundary invisibility even if cleanup has not run, no resurrection, and the expected expiry indication for retained and authorized finding links. Restricted targets are indistinguishable from unavailable targets. With no approved integration, zero outbound notifications are attempted. |

## 2. Run live acceptance and the reference benchmark

Provision a dedicated broker as in the [Epic 1 pilot guide](../001-agent-log-ingestion/quickstart.md#1-start-the-pilot), with permission to create disposable test topics and groups. Use the existing test-only broker environment variable:

```powershell
$previousBootstrap = $env:LOGSENSE_TEST_BOOTSTRAP
try {
    $env:LOGSENSE_TEST_BOOTSTRAP = '127.0.0.1:9092'
    & .\.venv\Scripts\python.exe -m pytest -q .\tests\integration\test_operator_kafka.py .\tests\integration\test_operator_acceptance.py
    if ($LASTEXITCODE -ne 0) { throw 'Operator acceptance checks failed' }
} finally {
    $env:LOGSENSE_TEST_BOOTSTRAP = $previousBootstrap
}
```

- **Isolation and replay (SC-001, SC-003)**: Use disposable final topics and separate analysis and operator groups. Inject operator store and query outages while upstream analyzes 1,000 test events; verify all upstream expected outputs without operator acknowledgements. Restore the operator, check continued or replayed intake without duplicate visible occurrences, and deliberately make one unprocessed range unavailable to check the gap indication. Include failed delivery/checkpoint acknowledgement, invalid-result disposition, and a deferred stop. Live checks that are skipped do not count as passing.
- **Status (SC-003)**: Exercise starting, healthy idle, application failure, lag, required dependency loss, and recovery. Each must be distinguishable within 15 seconds at the prescribed sampling rate. Inject a stale stage report; stale and absent measurements must not read as zero. Live but not ready is not the same as a dead host. There is no connector outage scenario until one is approved.
- **Benchmark (SC-002)**: Retain 10,000 synthetic findings within the permitted query range. After readiness, time 100 sequential authorized loopback HTTPS requests using a reused connection: 40 initial finding-list requests with varied supported filters, 20 continuations, and 40 detail requests. At least 95 must return the correct result within two seconds. Report exact passes, failures, tail latency, and host/Python/SQLite/broker versions; do not treat a fast error as a successful response.

**Recorded benchmark**: 99 of 100 correct responses completed within two seconds (p95 0.004 s) on Windows 11 with 16 logical processors, about 64 GiB RAM, Python 3.13.13, SQLite 3.54.1, and a dedicated Kafka 4.4.0 validation broker. This is a local acceptance measurement, not a production throughput guarantee.

**Automated validation**: The combined unit and live Kafka run passed 457 checks; the HTTPS benchmark ran separately. The Windows junction fallback subsequently passed all 410 unit tests without skips. The live operator exercises verified replay, 1,000 unaffected upstream outputs during store and query outages, a broker retention gap, and audited activation through an actual HTTPS host. Wheel smoke tests verified both the base install and the test/operator extras.

## 3. Run the operator workflow manually

Copy the [example bootstrap](../../tests/fixtures/operator/bootstrap.example.yaml) into an approved local directory such as `.logsense-pilot`. As the deployment owner, restrict this directory, SQLite files/sidecars, TLS key and certificate, and reporter files to the service identities that need them. Add a certificate trusted by the local client with a matching hostname, the test issuer's public keys, and separate probe, read, and admin grants. Keep the bootstrap and private material outside version control. Configure a disposable final topic/group, a local disk budget, and approved finite retention for all four data classes. Leave external delivery disabled. See the [deployment contract](./contracts/deployment-control.md#host-and-trust-bootstrap).

Start the host in one terminal. Publish the [synthetic final-stream fixture](../../tests/fixtures/operator/final-stream.ndjson) using an approved broker client and query its documented dates explicitly. The manual fixture uses fixed source times; for a live demonstration, create a fresh synthetic fixture with one consistent time shift before publishing rather than widening retention on a live deployment.

```powershell
& .\.venv\Scripts\logsense-operator.exe supervise --bootstrap .\.logsense-pilot\operator-bootstrap.yaml
```

In another terminal, with an issuer-provisioned short-lived read-only credential held in `LOGSENSE_OPERATOR_READ_TOKEN`, inspect status, a paginated finding list, and a finding's displayed evidence link:

```powershell
$base = 'https://localhost:8443/v1'
$headers = @{ Authorization = "Bearer $env:LOGSENSE_OPERATOR_READ_TOKEN" }
Invoke-RestMethod "$base/status" -Headers $headers
$page = Invoke-RestMethod "$base/findings?limit=5" -Headers $headers
$page.items
$detail = Invoke-RestMethod "$base/findings/$($page.items[0].id)" -Headers $headers
$detail.evidence_links
```

Use the supplied link handle with the [evidence route](./contracts/operator-api.md#routes). Expect a candidate to retain its warning or qualification and its contrary observations, and recovery to appear independently. For a configuration exercise, use an appropriately granted administrator to stage and validate a second revision, check that it is not yet active, then request the supervised restart. Compare the persisted operation outcome, active revision, and audit records. Select the last-known-good revision for a rollback exercise. Use the control contract's finite shutdown and revision workflow, not a forced stop, to validate clean completion. Review the [health contract](./contracts/result-intake.md#health-and-reporting) and [upgrade safeguards](./contracts/deployment-control.md#audit-and-restart-ordering) before operator handoff.

### Operating and recovering the deployment

- Read `/v1/status` to distinguish a live but unready operator from a running pipeline. A fresh initialized offset backlog of zero with no work means idle; stale or unavailable observations do not mean zero. When configured, an upstream stage can write counters via `logsense-root-cause run --operator-report <local-path>` and the operator can read them through `stage_reports` in its bootstrap. Report files stay in a trusted local directory. Check safe startup, intake, diagnostics, and storage categories in the service logs and look up administrative outcomes in `/v1/audit` with the separate grant.
- Stop the operator host with Ctrl+C in the reference foreground deployment. A managed Epic 7 worker outlives the host; stop it via the authorized `root-cause` lifecycle operation before stopping the host if that is the intended action. If an operation is `indeterminate`, inspect the audit and have deployment supervision verify the process and active revision before resuming; do not remove a worker lease or replay the request to guess its outcome.
- Upgrade by stopping operator intake and taking consistent SQLite backups of both databases, paired with the broker group/checkpoint and source generation. Reinstall the package with the optional extra, verify the SQLite floor and supported schema before starting, then compare readiness and one evidence lookup. If the upgrade fails, stop intake and restore the known-good version and compatible database/checkpoint pairing. If the group is ahead of local position, reconcile and verify an isolated replay before moving or replacing the group; unavailable source history must remain visible as a coverage gap. Do not copy just the main file of a live WAL database.

## 4. Operator handoff (SC-006)

Prepare one exercise with an operator intake backlog and a separate application finding. Keep the candidate's supporting and contradicting records available to the review grant. Give five representative operators the same exercise, an approved read grant, and only the operating instructions. Start each timer when the operator receives the exercise. Do not coach or reveal the expected answers.

| Participant | Elapsed | Distinguished pipeline issue from application finding | Located relevant evidence | Correctly described uncertainty and recovery | Result |
|---|---|---|---|---|---|
| 1 | - | - | - | - | Not run |
| 2 | - | - | - | - | Not run |
| 3 | - | - | - | - | Not run |
| 4 | - | - | - | - | Not run |
| 5 | - | - | - | - | Not run |

Count a pass only when the operator completes all three actions unaided within five minutes. SC-006 passes if at least four of the five operators pass. Record elapsed times and outcomes without participant names. Automated checks are not a substitute.

**Handoff status**: SC-006 is unverified. No participants were available; no exercise was run.
