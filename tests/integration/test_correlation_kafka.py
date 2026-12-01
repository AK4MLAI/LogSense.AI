import base64
import os
import secrets
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
import test_identity_kafka as helpers
import yaml
from jsonschema import Draft202012Validator
from test_noise_kafka import _NoiseKafka

pytestmark = pytest.mark.integration
ROOT = helpers.ROOT
FIXTURES = ROOT / "tests" / "fixtures" / "correlation"
SAMPLES = (FIXTURES / "samples.ndjson").read_bytes().splitlines()
CLI = "logsense_agent.correlation.cli"
SCHEMA = ROOT / "specs" / "006-transaction-request-correlation" / "contracts" / "correlation.v1.schema.json"
VALIDATOR = Draft202012Validator(helpers._decode(SCHEMA.read_bytes()),
                                 format_checker=Draft202012Validator.FORMAT_CHECKER)


class _CorrelationKafka(_NoiseKafka):
    cli_module = CLI
    settings_name = "correlation"


@pytest.fixture
def kafka(tmp_path):
    bootstrap = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    directory = tmp_path / f"correlation-test-{uuid4().hex}"
    directory.mkdir()
    broker = _CorrelationKafka([part.strip() for part in bootstrap.split(",")], directory)
    try:
        yield broker
    finally:
        if broker.topics:
            for future in broker.admin.delete_topics(broker.topics, operation_timeout=8,
                                                     request_timeout=10).values():
                future.result(timeout=11)


def _settings():
    return yaml.safe_load((FIXTURES / "correlation.yaml").read_text(encoding="utf-8"))["correlation"]


def _result(encoded, wire):
    event = helpers._decode(encoded)
    result = event.pop("correlation")
    assert event == helpers._decode(wire)
    VALIDATOR.validate(result)
    return result


def _output(message, wire, key):
    assert message.key() == (helpers._decode(wire)["event_id"].encode() if key is None else key)
    return _result(message.value(), wire)


def test_default_topics_and_three_previews_match_live(kafka):
    kafka.input, kafka.output, kafka.group = "logs-pattern-analyzed", "logs-correlated", "logsense-correlate"
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    preview = [sys.executable, "-m", CLI, "preview", "--config", str(FIXTURES / "correlation.yaml"),
               "--input", str(FIXTURES / "samples.ndjson")]
    runs = []
    for _ in range(3):
        completed = subprocess.run(preview, check=True, capture_output=True, timeout=helpers.WAIT, cwd=ROOT)
        assert not completed.stderr
        runs.append([_result(wire, original) for wire, original in
                     zip(completed.stdout.splitlines(), SAMPLES, strict=True)])
    assert runs[0] == runs[1] == runs[2]
    keys = [None, b"", b"\xffkey", None, b"id", None, None]
    offsets = kafka.send(list(zip(keys, SAMPLES, strict=True)))
    with kafka.run(noise=_settings(), defaults=True) as stage:
        received = kafka.read(kafka.output, len(SAMPLES), stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()
    kafka.admin.delete_consumer_groups([kafka.group], request_timeout=10)[kafka.group].result(timeout=11)
    results = [_output(msg, wire, key) for msg, wire, key in zip(received, SAMPLES, keys, strict=True)]
    assert results == runs[0]
    assert [item["status"] for item in results] == [
        "incomplete", "confirmed", "incomplete", "incomplete", "probable", "ambiguous", "uncorrelated",
    ]


def test_acceptance_preserves_at_least_one_thousand_valid_events(kafka):
    # Independent scopes can run concurrently without changing the order within a scope.
    shards = []
    for index in range(12):
        directory = kafka.directory / f"{kafka.directory.name}-{index}"
        directory.mkdir()
        shards.append(_CorrelationKafka(kafka.servers, directory))
    kafka.create_topics({topic: {} for shard in shards for topic in (shard.input, shard.output)})
    late = helpers._decode(SAMPLES[0])
    late["event_id"] = str(uuid4())
    wires = [*SAMPLES, helpers._encode(late)]
    template = helpers._decode(SAMPLES[-1])
    template["attributes"]["precise"] = helpers._event()["attributes"]["precision"]
    template["future_extension"] = {"array": [True, None]}
    def run_shard(index):
        shard = shards[index]
        start = index * 84
        batch = list(wires) if index == 0 else []
        size = min(84, 1000 - start)
        attributes = {**template["attributes"], "deployment": "prod" if index == 0 else f"scope-{index}"}
        batch.extend(helpers._encode({**template, "event_id": str(uuid4()), "attributes": attributes})
                     for _ in range(size - len(batch)))
        offsets = shard.send([(None, wire) for wire in batch])
        config = _settings() if index < len(shards) - 1 else {"enabled": False}
        with shard.run(noise=config) as stage:
            output = shard.read(shard.output, len(batch), stage=stage, timeout=180)
            shard.await_offset(offsets[-1] + 1, stage)
            stage.stop()
        assert shard.end_offset(shard.output) == len(batch)
        return [_output(msg, wire, None) for msg, wire in zip(output, batch, strict=True)]

    with ThreadPoolExecutor(max_workers=len(shards)) as workers:
        decisions = [result for batch in workers.map(run_shard, range(len(shards))) for result in batch]
    assert len(decisions) == 1000
    assert decisions[7]["reason"] == "late"
    assert {"ambiguous", "uncorrelated", "not_analyzed"} <= {item["status"] for item in decisions}


@pytest.mark.parametrize("quarantine", [False, True])
def test_invalid_dispositions_allow_disabled_input_to_advance(kafka, quarantine):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {}})
    invalid, key = b"\xffsynthetic-private-value", b"synthetic-private-key"
    offsets = kafka.send([(key, invalid), (None, SAMPLES[0])])
    opts = {"invalid_input": {"policy": "quarantine", "error_topic": kafka.error}} if quarantine else {}
    with kafka.run(noise={"enabled": False}, **opts) as stage:
        [message] = kafka.read(kafka.output, 1, stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()
    assert _output(message, SAMPLES[0], None)["reason"] == "disabled"
    assert "invalid_encoding" in stage.diagnostics() and "synthetic-private-" not in stage.diagnostics()
    if quarantine:
        [rejected] = kafka.read(kafka.error, 1)
        assert rejected.key() == key and base64.b64decode(helpers._decode(rejected.value())["value_base64"]) == invalid
    else:
        assert kafka.end_offset(kafka.error) == 0


@pytest.mark.parametrize("quarantine", [False, True])
def test_rejected_publication_can_replay_and_restart_drops_context(kafka, quarantine):
    target = kafka.error if quarantine else kafka.output
    kafka.create_topics({name: {"max.message.bytes": "1024"} if name == target else {}
                         for name in (kafka.input, kafka.output, kafka.error)})
    secret = secrets.token_hex(8192)
    event = helpers._decode(SAMPLES[0])
    event["raw"]["content"] = secret
    wire = b"\xff" + secret.encode() if quarantine else helpers._encode(event)
    key = b"synthetic-private-key"
    opts = {"invalid_input": {"policy": "quarantine", "error_topic": kafka.error}} if quarantine else {}
    with kafka.run(noise=_settings(), **opts) as stage:
        kafka.await_offset(0, stage)
        [offset] = kafka.send([(key, wire)])
        stage.expect_exit(1)
    assert kafka.offset() == offset and kafka.end_offset(target) == 0
    assert "delivery_failed=1" in stage.diagnostics() and secret not in stage.diagnostics()
    kafka.allow_large_messages(target)
    with kafka.run(noise=_settings(), **opts) as stage:
        [expected] = kafka.send([(None, SAMPLES[0])])
        outputs = kafka.read(kafka.output, 1 if quarantine else 2, stage=stage)
        kafka.await_offset(expected + 1, stage)
        stage.stop()
    if quarantine:
        [error] = kafka.read(kafka.error, 1)
        assert error.key() == key and base64.b64decode(helpers._decode(error.value())["value_base64"]) == wire
    else:
        assert _output(outputs[0], wire, key)["reason"] == "awaiting_peer"
    with kafka.run(noise=_settings(), **opts) as stage:
        [expected] = kafka.send([(None, SAMPLES[1])])
        [message] = kafka.read(kafka.output, 1, start=len(outputs), stage=stage)
        kafka.await_offset(expected + 1, stage)
        stage.stop()
    assert _output(message, SAMPLES[1], None)["reason"] == "awaiting_peer"


def test_controlled_stop_leaves_unconfirmed_input_replayable(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    key = b"synthetic-private-key"
    [offset] = kafka.send([(key, SAMPLES[0])])
    with kafka.run(noise=_settings(), hold_delivery=True, delivery_timeout_ms=10000, retry_attempts=0) as stage:
        helpers._until("broker ACK withheld", (kafka.directory / "broker-acknowledged").exists, stage=stage)
        deadline = stage.interrupt() + 10.5
        stage.expect_exit(1, timeout=max(0, deadline - time.monotonic()))
        assert time.monotonic() <= deadline
    assert kafka.offset() == offset and "synthetic-private-" not in stage.diagnostics()
    [first] = kafka.read(kafka.output, 1)
    with kafka.run(noise=_settings()) as stage:
        [replayed] = kafka.read(kafka.output, 1, start=1, stage=stage)
        kafka.await_offset(offset + 1, stage)
        stage.stop()
    assert _output(first, SAMPLES[0], key) == _output(replayed, SAMPLES[0], key)
