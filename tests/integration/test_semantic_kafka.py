import base64
import os
import secrets
import shutil
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import pytest
import test_identity_kafka as helpers
import yaml
from confluent_kafka import OFFSET_INVALID
from jsonschema import Draft202012Validator

pytestmark = pytest.mark.integration
ROOT = helpers.ROOT
FIXTURES = ROOT / "tests" / "fixtures" / "semantic"
SCHEMA = ROOT / "specs" / "003-semantic-understanding" / "contracts" / "semantic.v1.schema.json"
CLI = "logsense_agent.semantic.cli"
SHUTDOWN_SECONDS = 10
VALIDATOR = Draft202012Validator(
    helpers._decode(SCHEMA.read_bytes()), format_checker=Draft202012Validator.FORMAT_CHECKER,
)


class _SemanticKafka(helpers._Kafka):
    @contextmanager
    def run(self, *, rules=None, hold_delivery=False, **settings):
        config = {
            **(rules or {}),
            "kafka": {
                "bootstrap_servers": self.servers,
                "input_topic": self.input,
                "output_topic": self.output,
                "consumer_group": self.group,
                **settings,
            },
        }
        name = uuid4().hex
        config_path = self.directory / f"{name}.yaml"
        config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
        command = ["-m", CLI]
        if hold_delivery:
            command = [
                "-c",
                (
                    "import runpy, sys; from pathlib import Path; "
                    "path = Path(sys.argv.pop(1)); sys.path.insert(0, str(path.parent)); "
                    "runpy.run_path(str(path))['_hold_delivery'](Path(sys.argv.pop(1))); "
                    "runpy.run_module(sys.argv.pop(1), run_name='__main__', alter_sys=True)"
                ),
                str(Path(__file__).resolve()), str(self.directory), CLI,
            ]
        stdout_path = self.directory / f"{name}.stdout"
        stderr_path = self.directory / f"{name}.stderr"
        options = {}
        if os.name == "nt":
            startupinfo = subprocess.STARTUPINFO()
            startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            startupinfo.wShowWindow = subprocess.SW_HIDE
            options.update(creationflags=subprocess.CREATE_NEW_CONSOLE, startupinfo=startupinfo)
        with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
            process = subprocess.Popen(
                [sys.executable, "-B", *command, "run", "--config", str(config_path)],
                cwd=ROOT, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr, **options,
            )
        try:
            yield helpers._Stage(process, stdout_path, stderr_path)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=helpers.WAIT)


@pytest.fixture
def kafka():
    bootstrap = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    directory = ROOT / ".logsense-pilot" / f"semantic-test-{uuid4().hex}"
    directory.mkdir(parents=True)
    broker = _SemanticKafka([part.strip() for part in bootstrap.split(",")], directory)
    try:
        yield broker
    finally:
        try:
            if broker.topics:
                futures = broker.admin.delete_topics(broker.topics, operation_timeout=8, request_timeout=10)
                for future in futures.values():
                    future.result(timeout=11)
        finally:
            shutil.rmtree(directory)


def _hold_delivery(directory):
    import confluent_kafka

    helpers._install_fault("hold-delivery", str(directory))

    class SlowCloseConsumer(confluent_kafka.Consumer):
        def __init__(self, config):
            super().__init__({**config, "session.timeout.ms": 6000, "heartbeat.interval.ms": 1000})

        def close(self):
            # A delivery timeout alone could stop within 10 seconds even if Ctrl+C was ignored.
            (directory / "consumer-closing").touch()
            time.sleep(2 * SHUTDOWN_SECONDS)
            super().close()

    confluent_kafka.Consumer = SlowCloseConsumer


def _event(token=None):
    event = helpers._event()
    event["source"]["source_id"] = "semantic-integration"
    if token is not None:
        event["parsed"] = {"event": token}
    return event


def _semantic(body, event):
    result = body.pop("semantic")
    assert body == event
    VALIDATOR.validate(result)
    return result


def _expect_event(message, event, key):
    assert message.key() == (event["event_id"].encode("utf-8") if key is None else key)
    return _semantic(helpers._decode(message.value()), event)


def _labels(result):
    return tuple(result[field] for field in ("status", "category", "action", "outcome"))


def _expect_error(message, kafka, offset, key, value, reason):
    assert message.key() == key
    assert helpers._decode(message.value()) == {
        "error_version": "1.0", "reason": reason, "input_topic": kafka.input,
        "partition": 0, "offset": offset,
        "value_base64": None if value is None else base64.b64encode(value).decode("ascii"),
    }


def test_default_rules_preserve_events_keys_and_group_progress(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    startup = _event("lifecycle.started")
    startup["parsed"]["service"] = " Synthetic Billing "
    startup["identity"] = {
        "identity_version": "1.0",
        "resolver_version": "0.2.0",
        "resolved_at": "2026-11-30T14:35:12Z",
        "identity_status": "partial",
        "dimensions": {
            **{name: {"status": "unknown", "value": None, "evidence": []}
               for name in ("application", "component", "host", "instance", "environment")},
            "service": {
                "status": "resolved", "value": "Synthetic Billing", "rule_id": "default:service",
                "evidence": [{
                    "kind": "parsed_identity_field", "field_path": "parsed.service",
                    "rule_id": "default:service", "original_value": " Synthetic Billing ",
                    "normalized_value": "Synthetic Billing", "normalization": ["trim"],
                    "disposition": "supporting",
                }],
            },
        },
    }
    timeout = _event("dependency.call.timed_out")
    timeout["identity"] = {}
    absent = _event()
    nulls = {**_event(), "parsed": None, "identity": None}
    records = [(b"\x00\xff-source", startup), (b"", timeout), (None, absent), (b"null-sections", nulls)]
    offsets = kafka.send([(key, helpers._encode(event)) for key, event in records])
    assert kafka.offset() == OFFSET_INVALID

    with kafka.run() as stage:
        output = kafka.read(kafka.output, len(records), stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()

    results = [_expect_event(message, event, key) for (key, event), message in zip(records, output, strict=True)]
    assert [_labels(result) for result in results] == [
        ("classified", "lifecycle", "started", "success"),
        ("classified", "dependency", "timed_out", "failure"),
        ("unknown", "unknown", "unknown", "unknown"),
        ("unknown", "unknown", "unknown", "unknown"),
    ]
    assert kafka.end_offset(kafka.output) == len(records)
    assert kafka.offset() == offsets[-1] + 1


def test_rejected_first_output_keeps_durable_end_baseline_for_restart(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {"max.message.bytes": "1024"}})
    [history] = kafka.send([(b"history", helpers._encode(_event("lifecycle.started")))])
    event, key = _event("dependency.call.timed_out"), b"\x00\xff-replay"
    event["raw"]["content"] = secrets.token_hex(8192)
    assert kafka.offset() == OFFSET_INVALID

    with kafka.run(start_from="end") as stage:
        kafka.await_offset(history + 1, stage)
        [unpublished] = kafka.send([(key, helpers._encode(event))])
        assert unpublished == history + 1
        stage.expect_exit(1)

    assert kafka.offset() == unpublished
    assert kafka.end_offset(kafka.output) == 0
    kafka.allow_large_messages(kafka.output)
    with kafka.run(start_from="end") as stage:
        [output] = kafka.read(kafka.output, 1, stage=stage)
        _expect_event(output, event, key)
        kafka.await_offset(unpublished + 1, stage)
        stage.stop()
    assert kafka.end_offset(kafka.output) == 1
    assert kafka.offset() == unpublished + 1


@pytest.mark.parametrize("policy", ["skip", "quarantine"])
def test_invalid_dispositions_allow_following_unknown_and_ambiguous_events(kafka, policy):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {}})
    token = "synthetic.request.finished"
    rules = {
        "semantic": {"rules": [
            {
                "id": f"fixture-{outcome}", "priority": 100,
                "match": {"all": [{"id": "token", "path": "parsed.event", "operator": "equals", "value": token}]},
                "claims": {"category": "request", "action": "completed", "outcome": outcome},
            }
            for outcome in ("success", "failure")
        ]},
    }
    invalid = [
        (b"\x00synthetic-private-key", b"\xffsynthetic-private-payload", "invalid_encoding"),
        (None, None, "missing_value"),
        (b"", helpers._encode({**_event(), "semantic": None}), "semantic_collision"),
    ]
    valid = [(None, _event()), (b"ambiguous", _event(token))]
    offsets = kafka.send(
        [(key, value) for key, value, _ in invalid] + [(key, helpers._encode(event)) for key, event in valid],
    )
    settings = {}
    if policy == "quarantine":
        settings["invalid_input"] = {"policy": policy, "error_topic": kafka.error}

    with kafka.run(rules=rules, **settings) as stage:
        output = kafka.read(kafka.output, len(valid), stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()

    results = [_expect_event(message, event, key) for (key, event), message in zip(valid, output, strict=True)]
    assert [_labels(result) for result in results] == [
        ("unknown", "unknown", "unknown", "unknown"),
        ("ambiguous", "request", "completed", "unknown"),
    ]
    assert kafka.end_offset(kafka.output) == len(valid)
    assert kafka.offset() == offsets[-1] + 1
    diagnostics = stage.diagnostics()
    assert "synthetic-private-" not in diagnostics
    if policy == "skip":
        for offset, (_, _, reason) in zip(offsets[:len(invalid)], invalid, strict=True):
            assert any(
                all(field in line.split() for field in (
                    "invalid_input", f"topic={kafka.input}", "partition=0", f"offset={offset}",
                    f"reason={reason}",
                ))
                for line in diagnostics.splitlines()
            ), diagnostics
        assert kafka.end_offset(kafka.error) == 0
    else:
        errors = kafka.read(kafka.error, len(invalid))
        for message, offset, (key, value, reason) in zip(errors, offsets[:len(invalid)], invalid, strict=True):
            _expect_error(message, kafka, offset, key, value, reason)
        assert kafka.end_offset(kafka.error) == len(invalid)


def test_rejected_quarantine_preserves_first_offset_and_replays(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {"max.message.bytes": "1024"}})
    malformed, bad_key = b"\xff" + secrets.token_hex(8192).encode("ascii"), b"invalid"
    event, key = _event("lifecycle.started"), b"following"
    disposition = {"policy": "quarantine", "error_topic": kafka.error}
    with kafka.run(invalid_input=disposition) as stage:
        kafka.await_offset(0, stage)
        first, last = kafka.send([(bad_key, malformed), (key, helpers._encode(event))])
        assert first == 0
        stage.expect_exit(1)

    assert kafka.offset() == first
    assert kafka.end_offset(kafka.error) == kafka.end_offset(kafka.output) == 0
    kafka.allow_large_messages(kafka.error)
    with kafka.run(invalid_input=disposition) as stage:
        [error] = kafka.read(kafka.error, 1, stage=stage)
        [output] = kafka.read(kafka.output, 1, stage=stage)
        kafka.await_offset(last + 1, stage)
        stage.stop()
    _expect_error(error, kafka, first, bad_key, malformed, "invalid_encoding")
    _expect_event(output, event, key)
    assert kafka.end_offset(kafka.error) == kafka.end_offset(kafka.output) == 1
    assert kafka.offset() == last + 1


def test_ctrl_c_keeps_unconfirmed_delivery_replayable_within_default_deadline(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    event, key = _event("lifecycle.started"), b"synthetic-private-stop-key"
    event["raw"]["content"] = "synthetic-private-stop-raw"
    event["parsed"]["service"] = "synthetic-private-stop-evidence"
    [offset] = kafka.send([(key, helpers._encode(event))])
    with kafka.run(hold_delivery=True, delivery_timeout_ms=10000, retry_attempts=0) as stage:
        helpers._until("broker ACK withheld from the live CLI",
                       (kafka.directory / "broker-acknowledged").exists, stage=stage)
        sent_at = stage.interrupt()
        deadline = sent_at + SHUTDOWN_SECONDS + 0.5  # Process exit and scheduler allowance.
        stage.expect_exit(1, timeout=max(0, deadline - time.monotonic()))
        assert time.monotonic() <= deadline, stage.diagnostics()

    assert (kafka.directory / "consumer-closing").exists()
    assert "unconfirmed" in stage.diagnostics()
    assert "synthetic-private-stop" not in stage.diagnostics()
    assert kafka.offset() == offset
    [written] = kafka.read(kafka.output, 1)
    with kafka.run() as stage:
        [replayed] = kafka.read(kafka.output, 1, start=1, stage=stage)
        kafka.await_offset(offset + 1, stage)
        stage.stop()
    assert helpers._decision(_expect_event(written, event, key)) == helpers._decision(
        _expect_event(replayed, event, key),
    )
    assert kafka.end_offset(kafka.output) == 2
    assert kafka.offset() == offset + 1


def test_sixteen_shared_fixtures_match_preview_decisions(kafka):
    expected = [
        ("classified", "lifecycle", "started", "success"),
        ("classified", "request", "received", "not_applicable"),
        ("classified", "request", "completed", "success"),
        ("classified", "request", "failed", "failure"),
        ("classified", "dependency", "called", "success"),
        ("classified", "dependency", "timed_out", "failure"),
        ("classified", "validation", "rejected", "failure"),
        ("classified", "operation", "created", "success"),
        ("classified", "operation", "updated", "success"),
        ("classified", "operation", "deleted", "success"),
        ("classified", "operation", "retried", "not_applicable"),
        ("classified", "exception", "failed", "failure"),
        ("unknown", "unknown", "unknown", "unknown"),
        ("ambiguous", "request", "completed", "unknown"),
        ("classified", "request", "completed", "success"),
        ("partial", "unknown", "unknown", "success"),
    ]
    rules_path, input_path = FIXTURES / "rules.yaml", FIXTURES / "samples.ndjson"
    preview = subprocess.run(
        [sys.executable, "-B", "-m", CLI, "preview", "--config", str(rules_path), "--input", str(input_path)],
        cwd=ROOT, timeout=helpers.WAIT, capture_output=True, check=False,
    )
    assert preview.returncode == 0, preview.stderr.decode("utf-8", errors="replace")
    previews = [helpers._decode(line) for line in preview.stdout.splitlines()]
    samples = input_path.read_bytes().splitlines()
    assert len(samples) == len(previews) == len(expected)

    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    offsets = kafka.send([(None, line) for line in samples])
    with kafka.run(rules=yaml.safe_load(rules_path.read_text(encoding="utf-8"))) as stage:
        messages = kafka.read(kafka.output, len(samples), stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()

    for source, live, offline, labels in zip(samples, messages, previews, expected, strict=True):
        event = helpers._decode(source)
        semantic = _expect_event(live, event, None)
        assert _labels(semantic) == labels
        assert helpers._decision(semantic) == helpers._decision(_semantic(offline, event))
    assert kafka.end_offset(kafka.output) == len(samples)
    assert kafka.offset() == offsets[-1] + 1
