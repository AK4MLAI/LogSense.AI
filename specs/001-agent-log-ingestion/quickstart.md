# Windows Quickstart and Acceptance Guide

Run this guide **after implementation**, from the repository root in PowerShell. Use CPython 3.13 x64 and a reachable local Kafka broker. Docker Desktop in Linux container mode is optional if you already have a broker and equivalent Kafka topic and consumer commands. Use only synthetic log content and fresh pilot topics.

## 1. Start the pilot

Install the agent into a local environment:

```powershell
py -3.13 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e .
```

In a second terminal, start a dedicated local broker. Skip the container commands if using an existing broker; create the same topic and update `bootstrap_servers` accordingly.

```powershell
docker run --name logsense-kafka-pilot -p 127.0.0.1:9092:9092 -d apache/kafka:4.4.0
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Repeat the list command after startup until it succeeds. Create a fresh topic; do not reuse one with prior messages for the record-count check.

```powershell
docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic logsense-pilot --partitions 1 --replication-factor 1
```

Create local fixtures and configuration. Do not commit the scratch directory. See the [CLI and configuration contract](./contracts/cli-config.md) for all settings and error codes.

```powershell
New-Item -ItemType Directory -Path .\.logsense-pilot
$fixtures = (Resolve-Path .\.logsense-pilot).Path
$utf8 = [System.Text.UTF8Encoding]::new($false)
[IO.File]::WriteAllText((Join-Path $fixtures 'a.log'), "old-a`r`n", $utf8)
[IO.File]::WriteAllText((Join-Path $fixtures 'b.log'), "old-b`n", $utf8)
@'
kafka:
  bootstrap_servers: ['localhost:9092']
  topic: logsense-pilot
sources:
  - source_id: app-a
    source_type: file
    path: a.log
    parser: java
  - source_id: app-b
    source_type: file
    path: b.log
'@ | Set-Content -LiteralPath .\.logsense-pilot\agent.yaml -Encoding ascii
```

From the first terminal, start the agent and wait for both sources to report readiness:

```powershell
& .\.venv\Scripts\logsense-agent.exe --config .\.logsense-pilot\agent.yaml
```

## 2. Verify normal delivery (SC-001)

In the terminal used to create the fixtures, append 50 records per source. Only run this once per fresh topic.

```powershell
$expected = @{}
foreach ($i in 1..50) {
    $a = "a-$i`r`n"
    $b = "b-$i`n"
    $expected[$a] = 'app-a'
    $expected[$b] = 'app-b'
    [IO.File]::AppendAllText((Join-Path $fixtures 'a.log'), $a, $utf8)
    [IO.File]::AppendAllText((Join-Path $fixtures 'b.log'), $b, $utf8)
}
```

Wait for the agent to report the deliveries, then consume from the beginning until the topic is idle. The Kafka console consumer can report a timeout at the idle boundary; do not treat a timeout as a broker acknowledgement.

```powershell
function Read-PilotEvents {
    docker exec logsense-kafka-pilot /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic logsense-pilot --from-beginning --timeout-ms 6000 --property print.key=true |
        ForEach-Object {
            $key, $json = $_ -split "`t", 2
            [pscustomobject]@{ Key = $key; Event = ($json | ConvertFrom-Json -ErrorAction Stop) }
        }
}
$rows = @(Read-PilotEvents)
$ids = @($rows.Event.event_id | Sort-Object -Unique)
if ($rows.Count -ne 100 -or $ids.Count -ne 100) { throw 'Expected exactly 100 distinct events' }
foreach ($row in $rows) {
    $raw = $row.Event.raw.content
    if (-not $expected.ContainsKey($raw) -or $row.Event.source.source_id -cne $expected[$raw] -or $row.Key -cne $expected[$raw]) {
        throw 'Unexpected content, duplicate record, wrong source, or wrong default message key'
    }
    $expected.Remove($raw)
}
if ($expected.Count -ne 0) { throw 'Some expected events are missing' }
```

The check rejects repeated logical records even if a duplicate carries a new identifier. Neither pre-start line should appear. Verify the alternate startup and key options in a fresh run: create a different topic, set `read_from: beginning` for `app-a` and `key_strategy: event_id`, then confirm historical `app-a` content arrives once and the Kafka key equals each event identifier. `app-b` still defaults to the end of its file.

## 3. Verify parsing and raw fidelity (SC-002)

While running with the original pilot configuration and topic, append this mixed fixture:

```powershell
$exception = "2026-11-30T14:35:10.120Z ERROR 42 --- [pilot] [main] pilot.Service : pilot-exception`r`n" +
    "java.lang.IllegalStateException: test`r`n" +
    "`tat pilot.Service.run(Service.java:42)`r`n" +
    "Caused by: java.lang.IllegalArgumentException: input`r`n" +
    "`t... 1 more`r`n"
$timeOnly = "14:35:11.120 [main] WARN pilot.Service - pilot-time-only`n"
$unknown = "pilot-unknown  `t`r`n"
$idle = "14:35:12.120 [main] ERROR pilot.Service - pilot-idle`njava.lang.IllegalStateException: idle`n"
$disabled = "pilot-parser-disabled`r`n"
[IO.File]::AppendAllText((Join-Path $fixtures 'a.log'), ($exception + $timeOnly + $unknown + $idle), $utf8)
[IO.File]::AppendAllText((Join-Path $fixtures 'b.log'), $disabled, $utf8)
```

After the idle boundary, run `Read-PilotEvents` again. The fixture adds exactly five events. Compare `raw.content` after JSON decoding with the five strings above (including delimiters, indentation, and trailing whitespace); look for these specific outcomes:

| Fixture value | Expected status and fields |
|---|---|
| `$exception` | `successful`; one event including the entire stack trace and cause, with an application timestamp, thread, logger, level, and exception class/message. |
| `$timeOnly` | `partial`; no `event_timestamp`, but level, thread, logger, and message are present. |
| `$unknown` | `unsuccessful`; unchanged text; no invented parsed fields. |
| `$idle` | `partial`; arrives as one event without another log header. |
| `$disabled` | `not_attempted`; only `status` in `parsed`. |

Use the [event contract and schema](./contracts/event-envelope.md) to check version, source metadata, timestamps, and optional fields. A malformed record and a record whose parser unexpectedly fails must not block later valid records. Fault injection for unexpected parser and serializer exceptions belongs to the follow-up automated coverage.

## 4. Verify configuration and recovery (SC-003)

1. **Invalid input:** Run the command with a nonexistent configuration, then with a copy of the YAML containing a duplicate `source_id`. Each run exits `2` with a clear error and starts no source. Check `$LASTEXITCODE` immediately after each command.
2. **Missing source:** Stop the current agent, change `app-b`'s `path` to a new file under the scratch directory that does not exist, and restart. Wait for `app-a` to become ready and `app-b` to report the missing file. Append a new marker to `a.log`, then create and write a marker to the missing file. Verify delivery from both sources without restarting the agent, including the first record written to the newly created file.
3. **Broker outage:** Leave the agent running. Run `docker stop logsense-kafka-pilot`, append a new marker with a line ending to `a.log`, and wait for a delivery failure (the client allows up to 10 seconds after enqueue). Logs must identify the stage, source, event, and disposition without printing the raw marker or claiming delivery. Run `docker start logsense-kafka-pilot` and wait for the topic list command to succeed. Append a different marker, then verify the new event arrives using `Read-PilotEvents`, with no agent restart. Do not assert that every unconfirmed in-flight event is absent from Kafka.

## 5. Verify shutdown and operator handoff (SC-004, SC-005)

- Run two fresh agent sessions with the original configuration. For the available-broker check, append a small batch and press `Ctrl+C` while work is pending; verify confirmed receipt or an explicit unfinished disposition, a shutdown summary, and exit within 10 seconds. For the unavailable-broker check, stop the pilot broker, append a marker, and press `Ctrl+C` after the agent has queued it but before the delivery timeout; verify that no success is claimed, unconfirmed work is reported, and exit `1` occurs within 10 seconds. Set `agent.log_level: DEBUG` when needed to observe local enqueue events. Measure from `Ctrl+C` until return to the PowerShell prompt. Read `$LASTEXITCODE` immediately in the agent terminal; a clean run without abandonment exits `0`.
- For the operator handoff, ask three first-time developers with prerequisites running to start with the setup instructions, configure a file, confirm an appended record, and stop. Record elapsed time and any assistance. Each should complete the workflow within 10 minutes without help or changes to the source application.
- After testing, stop the agent and remove only the dedicated broker if you created it (`docker rm -f logsense-kafka-pilot`). Remove the local scratch fixtures when no longer needed. Do not use the test topic as a persistent record store.
