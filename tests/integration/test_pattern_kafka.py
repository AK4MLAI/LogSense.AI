import base64
import os
import secrets
import subprocess
import sys
import time
from uuid import uuid4

import pytest
import test_identity_kafka as helpers
import yaml
from jsonschema import Draft202012Validator
from test_noise_kafka import _NoiseKafka

pytestmark = pytest.mark.integration
ROOT = helpers.ROOT
FIXTURES = ROOT / "tests" / "fixtures" / "pattern"
SAMPLES = (FIXTURES / "samples.ndjson").read_bytes().splitlines()
CLI = "logsense_agent.pattern.cli"
SCHEMA = ROOT / "specs" / "005-pattern-anomaly-novelty" / "contracts" / "pattern-analysis.v1.schema.json"
VALIDATOR = Draft202012Validator(helpers._decode(SCHEMA.read_bytes()),
                                 format_checker=Draft202012Validator.FORMAT_CHECKER)


class _PatternKafka(_NoiseKafka):
    cli_module = CLI
    settings_name = "pattern"


@pytest.fixture
def kafka(tmp_path):
    bootstrap = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    directory = tmp_path / f"pattern-test-{uuid4().hex}"
    directory.mkdir()
    broker = _PatternKafka([part.strip() for part in bootstrap.split(",")], directory)
    try:
        yield broker
    finally:
        if broker.topics:
            futures = broker.admin.delete_topics(broker.topics, operation_timeout=8, request_timeout=10)
            for future in futures.values():
                future.result(timeout=11)


def _settings():
    return yaml.safe_load((FIXTURES / "analysis.yaml").read_text(encoding="utf-8"))["pattern"]


def _result(encoded, wire):
    body = helpers._decode(encoded)
    result = body.pop("pattern_analysis")
    assert body == helpers._decode(wire)
    VALIDATOR.validate(result)
    return result


def _output(message, wire, key):
    assert message.key() == (helpers._decode(wire)["event_id"].encode() if key is None else key)
    return _result(message.value(), wire)


def _preview():
    result = subprocess.run(
        [sys.executable, "-m", CLI, "preview", "--config", str(FIXTURES / "analysis.yaml"),
         "--input", str(FIXTURES / "samples.ndjson")],
        cwd=ROOT, capture_output=True, timeout=helpers.WAIT, check=True,
    )
    assert not result.stderr
    return [_result(line, wire) for line, wire in zip(result.stdout.splitlines(), SAMPLES, strict=True)]


def _decisions(results):
    return [{key: value for key, value in item.items() if key != "analyzed_at"} for item in results]


def test_default_topics_and_ordered_preview_parity(kafka):
    kafka.input, kafka.output, kafka.group = "logs-noise-analyzed", "logs-pattern-analyzed", "logsense-pattern"
    kafka.create_topics({kafka.input: {}})
    kafka.create_topics({kafka.output: {}})
    runs = [_decisions(_preview()) for _ in range(3)]
    assert runs[0] == runs[1] == runs[2] and kafka.end_offset(kafka.output) == 0
    keys = [None, b"", b"\xffkey", None, b"id", None]
    offsets = kafka.send(list(zip(keys, SAMPLES, strict=True)))
    with kafka.run(noise=_settings(), defaults=True) as stage:
        output = kafka.read(kafka.output, len(SAMPLES), stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()
    kafka.admin.delete_consumer_groups([kafka.group], request_timeout=10)[kafka.group].result(timeout=11)
    results = [_output(msg, wire, key) for msg, wire, key in zip(output, SAMPLES, keys, strict=True)]
    assert _decisions(results) == runs[0]
    assert {"analyzed", "partial", "unknown"} <= {item["status"] for item in results}
    assert "frequency_increase" in {finding["finding_type"] for finding in results[3]["findings"]}
    assert kafka.end_offset(kafka.output) == len(SAMPLES)


@pytest.mark.parametrize("quarantine", [False, True])
def test_custom_topics_report_invalid_and_preserve_disabled_events(kafka, quarantine):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {}})
    raw = b"\xffsynthetic-private-log"
    key = b"synthetic-private-key"
    collision = helpers._encode({**helpers._decode(SAMPLES[0]), "pattern_analysis": None})
    offsets = kafka.send([(key, raw), (b"", collision), (None, SAMPLES[0])])
    opts = {"invalid_input": {"policy": "quarantine", "error_topic": kafka.error}} if quarantine else {}
    with kafka.run(noise={"enabled": False}, **opts) as stage:
        [output] = kafka.read(kafka.output, 1, stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()
    assert _output(output, SAMPLES[0], None)["status"] == "not_evaluated"
    assert "pattern_analysis_collision" in stage.diagnostics() and "synthetic-private-" not in stage.diagnostics()
    if quarantine:
        first, second = kafka.read(kafka.error, 2)
        assert [(item.key(), base64.b64decode(helpers._decode(item.value())["value_base64"]))
                for item in (first, second)] == [(key, raw), (b"", collision)]
    else:
        assert kafka.end_offset(kafka.error) == 0


@pytest.mark.parametrize("quarantine", [False, True])
def test_rejected_normal_or_quarantine_publication_keeps_offset_replayable(kafka, quarantine):
    target = kafka.error if quarantine else kafka.output
    kafka.create_topics({name: {"max.message.bytes": "1024"} if name == target else {}
                         for name in (kafka.input, kafka.output, kafka.error)})
    event = helpers._decode(SAMPLES[0])
    secret = secrets.token_hex(8192)
    event["raw"]["content"] = secret
    oversized = b"\xff" + secret.encode() if quarantine else helpers._encode(event)
    key = b"synthetic-private-key"
    opts = {"invalid_input": {"policy": "quarantine", "error_topic": kafka.error}} if quarantine else {}
    with kafka.run(**opts) as stage:
        kafka.await_offset(0, stage)
        first, second = kafka.send([(key, oversized), (None, SAMPLES[0])])
        stage.expect_exit(1)
    assert kafka.offset() == first
    assert kafka.end_offset(kafka.output) == kafka.end_offset(target) == 0
    assert secret not in stage.diagnostics() and "delivery_failed=1" in stage.diagnostics()
    kafka.allow_large_messages(target)
    with kafka.run(**opts) as stage:
        output = kafka.read(kafka.output, 1 if quarantine else 2, stage=stage)
        kafka.await_offset(second + 1, stage)
        stage.stop()
    if quarantine:
        [error] = kafka.read(kafka.error, 1)
        assert error.key() == key and base64.b64decode(helpers._decode(error.value())["value_base64"]) == oversized
    else:
        assert _output(output[0], oversized, key)["findings"][0]["finding_type"] == "first_seen"
    _output(output[-1], SAMPLES[0], None)


def test_controlled_stop_leaves_unconfirmed_output_replayable_with_fresh_history(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    key = b"synthetic-private-key"
    [offset] = kafka.send([(key, SAMPLES[0])])
    with kafka.run(hold_delivery=True, delivery_timeout_ms=10000, retry_attempts=0) as stage:
        helpers._until("broker ACK withheld", (kafka.directory / "broker-acknowledged").exists, stage=stage)
        deadline = stage.interrupt() + 10.5
        stage.expect_exit(1, timeout=max(0, deadline - time.monotonic()))
        assert time.monotonic() <= deadline
    assert kafka.offset() == offset
    assert "synthetic-private-" not in stage.diagnostics()
    [initial] = kafka.read(kafka.output, 1)
    with kafka.run() as stage:
        [replayed] = kafka.read(kafka.output, 1, start=1, stage=stage)
        kafka.await_offset(offset + 1, stage)
        stage.stop()
    assert _decisions([_output(initial, SAMPLES[0], key)]) == _decisions([_output(replayed, SAMPLES[0], key)])
