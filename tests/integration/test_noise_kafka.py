import base64
import os
import secrets
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import pytest
import test_identity_kafka as helpers
import test_semantic_kafka as semantic_helpers
import yaml
from jsonschema import Draft202012Validator

pytestmark = pytest.mark.integration
ROOT = helpers.ROOT
FIXTURES = ROOT / "tests" / "fixtures" / "noise"
CLI = "logsense_agent.noise.cli"
SCHEMA = ROOT / "specs" / "004-noise-repetition-analysis" / "contracts" / "noise-analysis.v1.schema.json"
VALIDATOR = Draft202012Validator(helpers._decode(SCHEMA.read_bytes()),
                                 format_checker=Draft202012Validator.FORMAT_CHECKER)


class _NoiseKafka(helpers._Kafka):
    cli_module = CLI
    settings_name = "noise"

    @contextmanager
    def run(self, *, noise=None, defaults=False, hold_delivery=False, **settings):
        server = {"bootstrap_servers": self.servers, **settings}
        if not defaults:
            server.update(input_topic=self.input, output_topic=self.output, consumer_group=self.group)
        name = uuid4().hex
        config_path = self.directory / f"{name}.yaml"
        config_path.write_text(yaml.safe_dump({"kafka": server, self.settings_name: noise or {}}), encoding="utf-8")
        command = ["-m", self.cli_module]
        if hold_delivery:
            command = [
                "-c",
                (
                    "import runpy, sys; from pathlib import Path; "
                    "path = Path(sys.argv.pop(1)); sys.path.insert(0, str(path.parent)); "
                    "runpy.run_path(str(path))['_hold_delivery'](Path(sys.argv.pop(1))); "
                    "runpy.run_module(sys.argv.pop(1), run_name='__main__', alter_sys=True)"
                ),
                str(Path(semantic_helpers.__file__).resolve()), str(self.directory), self.cli_module,
            ]
        stdout_path, stderr_path = (self.directory / f"{name}.{suffix}" for suffix in ("stdout", "stderr"))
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
def kafka(tmp_path):
    bootstrap = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    directory = tmp_path / f"noise-test-{uuid4().hex}"
    directory.mkdir()
    broker = _NoiseKafka([part.strip() for part in bootstrap.split(",")], directory)
    try:
        yield broker
    finally:
        if broker.topics:
            futures = broker.admin.delete_topics(broker.topics, operation_timeout=8, request_timeout=10)
            for future in futures.values():
                future.result(timeout=11)


def _fixture_settings():
    return yaml.safe_load((FIXTURES / "analysis.yaml").read_text(encoding="utf-8"))["noise"]


def _output(message, event, key):
    body = helpers._decode(message.value())
    result = body.pop("noise_analysis")
    assert body == event
    assert message.key() == (event["event_id"].encode() if key is None else key)
    VALIDATOR.validate(result)
    return result


def _health():
    event = helpers._event()
    event["raw"]["content"] = "Health check passed"
    event["semantic"] = {"semantic_version": "1.0", "event_type": "health.check.completed", "outcome": "success"}
    return event


def test_default_topics_publish_all_100_health_observations_and_save_progress(kafka):
    kafka.input, kafka.output, kafka.group = "logs-semantic", "logs-noise-analyzed", "logsense-noise"
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    events = [_health() for _ in range(100)]
    keys = [None, b"", b"\xffkey"] + [None] * 97
    offsets = kafka.send([(key, helpers._encode(event)) for key, event in zip(keys, events, strict=True)])
    with kafka.run(noise=_fixture_settings(), defaults=True) as stage:
        output = kafka.read(kafka.output, 100, stage=stage, timeout=150)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()
    kafka.admin.delete_consumer_groups([kafka.group], request_timeout=10)[kafka.group].result(timeout=11)
    results = [_output(msg, event, key) for msg, event, key in zip(output, events, keys, strict=True)]
    assert [result["repetition"]["count"] for result in results] == list(range(1, 101))
    assert [result["noise"]["classification"] for result in results] == ["not_noise"] * 99 + ["noise"]
    assert results[-1]["noise"]["policy_id"] == "health-checks"
    assert kafka.end_offset(kafka.output) == 100


def test_failed_normal_delivery_replays_with_saved_position_and_fresh_state(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {"max.message.bytes": "1024"}})
    [history] = kafka.send([(None, helpers._encode(_health()))])
    event = _health()
    event["raw"]["content"] = secrets.token_hex(8192)
    key = b"\x00\xff-replay"
    with kafka.run(start_from="end") as stage:
        kafka.await_offset(history + 1, stage)
        [unpublished] = kafka.send([(key, helpers._encode(event))])
        stage.expect_exit(1)
    assert kafka.offset() == unpublished and kafka.end_offset(kafka.output) == 0
    kafka.allow_large_messages(kafka.output)
    with kafka.run(start_from="end") as stage:
        [message] = kafka.read(kafka.output, 1, stage=stage)
        kafka.await_offset(unpublished + 1, stage)
        stage.stop()
    assert _output(message, event, key)["repetition"]["count"] == 1
    assert kafka.end_offset(kafka.output) == 1


@pytest.mark.parametrize("quarantine", [False, True])
def test_invalid_dispositions_allow_following_disabled_valid_input(kafka, quarantine):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {}})
    private = b"synthetic-private-marker"
    event = _health()
    bad = [(private, b"\xff" + private), (b"", helpers._encode({**event, "noise_analysis": None}))]
    offsets = kafka.send([*bad, (None, helpers._encode(event))])
    options = {"invalid_input": {"policy": "quarantine", "error_topic": kafka.error}} if quarantine else {}
    with kafka.run(noise={"enabled": False}, **options) as stage:
        [published] = kafka.read(kafka.output, 1, stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()
    assert _output(published, event, None)["status"] == "not_evaluated"
    assert kafka.end_offset(kafka.output) == 1
    assert private.decode() not in stage.diagnostics()
    assert "reason=noise_analysis_collision" in stage.diagnostics()
    if quarantine:
        errors = kafka.read(kafka.error, 2)
        for error, (key, value), offset in zip(errors, bad, offsets[:2], strict=True):
            disposition = helpers._decode(error.value())
            assert error.key() == key and disposition["offset"] == offset
            assert base64.b64decode(disposition["value_base64"]) == value
    else:
        assert kafka.end_offset(kafka.error) == 0


def test_rejected_quarantine_blocks_progress_until_acknowledged(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {"max.message.bytes": "1024"}})
    malformed = b"\xff" + secrets.token_hex(8192).encode()
    event = _health()
    options = {"invalid_input": {"policy": "quarantine", "error_topic": kafka.error}}
    with kafka.run(**options) as stage:
        kafka.await_offset(0, stage)
        first, last = kafka.send([(None, malformed), (None, helpers._encode(event))])
        stage.expect_exit(1)
    assert kafka.offset() == first
    assert kafka.end_offset(kafka.error) == kafka.end_offset(kafka.output) == 0
    kafka.allow_large_messages(kafka.error)
    with kafka.run(**options) as stage:
        [error] = kafka.read(kafka.error, 1, stage=stage)
        [message] = kafka.read(kafka.output, 1, stage=stage)
        kafka.await_offset(last + 1, stage)
        stage.stop()
    assert base64.b64decode(helpers._decode(error.value())["value_base64"]) == malformed
    assert _output(message, event, None)["repetition"]["count"] == 1


def test_capacity_partial_unknown_and_state_reset_across_controlled_stop(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    event, other, ungroupable = _health(), _health(), _health()
    other["raw"]["content"] = "Different check"
    ungroupable["raw"]["content"] = " "
    noise = {"state": {"max_groups": 1}, "policies": [{
        "id": "review", "version": "1.0", "priority": 1, "action": "potential_noise",
        "reason": "Look at repeated empty-message events", "match": {"message": {"eq": "Different check"}},
    }]}
    key = b"synthetic-private-stop-key"
    events = [event, other, ungroupable]
    offsets = kafka.send([(key, helpers._encode(item)) for item in events])
    with kafka.run(noise=noise) as stage:
        outputs = kafka.read(kafka.output, 3, stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()
    first, capacity, unknown = [_output(msg, item, key) for msg, item in zip(outputs, events, strict=True)]
    assert first["repetition"]["count"] == 1
    assert capacity["status"] == "partial" and capacity["repetition"]["reason"] == "capacity_limit"
    assert unknown["status"] == "unknown"
    [pending] = kafka.send([(key, helpers._encode(event))])
    with kafka.run(noise=noise, hold_delivery=True, delivery_timeout_ms=10000, retry_attempts=0) as stage:
        helpers._until("broker ACK withheld", (kafka.directory / "broker-acknowledged").exists, stage=stage)
        deadline = stage.interrupt() + 10.5
        stage.expect_exit(1, timeout=max(0, deadline - time.monotonic()))
        assert time.monotonic() <= deadline
    assert "synthetic-private-" not in stage.diagnostics()
    assert kafka.offset() == pending
    with kafka.run(noise=noise) as stage:
        [replayed] = kafka.read(kafka.output, 1, start=4, stage=stage)
        kafka.await_offset(pending + 1, stage)
        stage.stop()
    assert _output(replayed, event, key)["repetition"]["count"] == 1


def test_ordered_fixture_matches_three_offline_previews(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    path = FIXTURES / "samples.ndjson"
    wires = path.read_bytes().splitlines()
    events = [helpers._decode(wire) for wire in wires]

    def decisions(rows):
        results = []
        for event, body in zip(events, rows, strict=True):
            result = body.pop("noise_analysis")
            assert body == event
            VALIDATOR.validate(result)
            del result["analyzed_at"]
            results.append(result)
        return results

    previews = []
    for _ in range(3):
        rendered = subprocess.run(
            [sys.executable, "-m", CLI, "preview", "--config", str(FIXTURES / "analysis.yaml"), "--input", str(path)],
            cwd=ROOT, capture_output=True, timeout=helpers.WAIT, check=True,
        )
        assert not rendered.stderr
        previews.append(decisions([helpers._decode(line) for line in rendered.stdout.splitlines()]))
    assert previews[0] == previews[1] == previews[2]
    assert kafka.end_offset(kafka.output) == 0
    offsets = kafka.send([(None, wire) for wire in wires])
    with kafka.run(noise=_fixture_settings()) as stage:
        output = kafka.read(kafka.output, len(wires), stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()
    assert decisions([helpers._decode(message.value()) for message in output]) == previews[0]
    assert kafka.end_offset(kafka.output) == len(wires)
