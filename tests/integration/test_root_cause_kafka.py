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
FIXTURES = ROOT / "tests" / "fixtures" / "root_cause"
SAMPLES = (FIXTURES / "samples.ndjson").read_bytes().splitlines()
SCHEMA = ROOT / "specs" / "007-root-cause-recoverability" / "contracts" / "root-cause-analysis.v1.schema.json"
VALIDATOR = Draft202012Validator(helpers._decode(SCHEMA.read_bytes()),
                                 format_checker=Draft202012Validator.FORMAT_CHECKER)
ADDITION = "root_cause_analysis"


class _RootCauseKafka(_NoiseKafka):
    cli_module = "logsense_agent.root_cause.cli"
    settings_name = ADDITION


@pytest.fixture
def kafka(tmp_path):
    bootstrap = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    directory = tmp_path / f"root-cause-test-{uuid4().hex}"
    directory.mkdir()
    broker = _RootCauseKafka([part.strip() for part in bootstrap.split(",")], directory)
    try:
        yield broker
    finally:
        if broker.topics:
            for future in broker.admin.delete_topics(broker.topics, operation_timeout=8,
                                                     request_timeout=10).values():
                future.result(timeout=11)


def _settings():
    return yaml.safe_load((FIXTURES / "analysis.yaml").read_text(encoding="utf-8"))[ADDITION]


def _result(encoded, wire):
    body = helpers._decode(encoded)
    result = body.pop(ADDITION)
    assert body == helpers._decode(wire)
    VALIDATOR.validate(result)
    return result


def _output(message, wire, key):
    assert message.key() == (helpers._decode(wire)["event_id"].encode() if key is None else key)
    return _result(message.value(), wire)


def test_default_topics_and_three_previews_match_live(kafka):
    kafka.input, kafka.output, kafka.group = "logs-correlated", "logs-root-cause-analyzed", "logsense-root-cause"
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    ordered_input = kafka.directory / "preview.ndjson"
    ordered_input.write_bytes(b"\n".join(SAMPLES) + b"\n")
    preview = [sys.executable, "-m", kafka.cli_module, "preview", "--config", str(FIXTURES / "analysis.yaml"),
               "--input", str(ordered_input)]
    runs = []
    for _ in range(3):
        complete = subprocess.run(preview, check=True, capture_output=True, timeout=helpers.WAIT, cwd=ROOT)
        assert not complete.stderr
        runs.append([_result(wire, original) for wire, original in
                     zip(complete.stdout.splitlines(), SAMPLES, strict=True)])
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
    assert [row["recovery"]["status"] for row in results] == [
        "unknown", "ongoing", "ongoing", "recovered", "failed", "recovered", "unknown",
    ]


def test_acceptance_preserves_one_thousand_supported_events(kafka):
    shards = []
    for index in range(8):
        directory = kafka.directory / f"{kafka.directory.name}-{index}"
        directory.mkdir()
        shards.append(_RootCauseKafka(kafka.servers, directory))
    kafka.create_topics({topic: {} for shard in shards for topic in (shard.input, shard.output)})
    late = helpers._decode(SAMPLES[0])
    late.update(event_id=str(uuid4()), ingested_at="2026-12-01T09:58:00Z")
    template = helpers._decode(SAMPLES[-1])
    template.pop("correlation")
    template["identity"] = ["unsupported", True]
    template["attributes"]["precise"] = helpers._event()["attributes"]["precision"]
    template["future_extension"] = {"array": [True, None]}

    def run_shard(index):
        shard = shards[index]
        batch = [*SAMPLES, helpers._encode(late)] if index == 0 else []
        batch.extend(helpers._encode({**template, "event_id": str(uuid4())}) for _ in range(125 - len(batch)))
        keys = [None if i % 3 == 0 else b"" if i % 3 == 1 else b"\xffprivate-key" for i in range(len(batch))]
        offsets = shard.send(list(zip(keys, batch, strict=True)))
        config = _settings() if index < len(shards) - 1 else {"enabled": False}
        with shard.run(noise=config) as stage:
            output = shard.read(shard.output, len(batch), stage=stage, timeout=180)
            shard.await_offset(offsets[-1] + 1, stage)
            stage.stop()
        assert shard.end_offset(shard.output) == len(batch)
        return [_output(msg, wire, key) for msg, wire, key in zip(output, batch, keys, strict=True)]

    with ThreadPoolExecutor(max_workers=len(shards)) as workers:
        results = [row for batch in workers.map(run_shard, range(len(shards))) for row in batch]
    assert len(results) == 1_000
    assert results[7]["reason"] == "late"
    assert {"analyzed", "no_findings", "insufficient_evidence", "not_analyzed"} <= {r["status"] for r in results}
    assert "correlation_unassigned" in results[6]["limitations"]
    assert "correlation_missing" in results[8]["limitations"]


@pytest.mark.parametrize("quarantine", [False, True])
def test_invalid_dispositions_allow_following_valid_input(kafka, quarantine):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {}})
    invalid, key = b"\xffsynthetic-private-log", b"synthetic-private-key"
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
def test_rejected_disposition_can_replay_and_restart_drops_history(kafka, quarantine):
    target = kafka.error if quarantine else kafka.output
    kafka.create_topics({name: {"max.message.bytes": "1024"} if name == target else {}
                         for name in (kafka.input, kafka.output, kafka.error)})
    private = secrets.token_hex(8192)
    event = helpers._decode(SAMPLES[0])
    event["raw"]["content"] = private
    wire = b"\xff" + private.encode() if quarantine else helpers._encode(event)
    key = b"synthetic-private-key"
    opts = {"invalid_input": {"policy": "quarantine", "error_topic": kafka.error}} if quarantine else {}
    with kafka.run(noise=_settings(), **opts) as stage:
        kafka.await_offset(0, stage)
        [offset] = kafka.send([(key, wire)])
        stage.expect_exit(1)
    assert kafka.offset() == offset and kafka.end_offset(target) == 0
    assert "delivery_failed=1" in stage.diagnostics() and private not in stage.diagnostics()
    kafka.allow_large_messages(target)
    with kafka.run(noise=_settings(), **opts) as stage:
        [next_offset] = kafka.send([(None, SAMPLES[1])])
        outputs = kafka.read(kafka.output, 1 if quarantine else 2, stage=stage)
        kafka.await_offset(next_offset + 1, stage)
        stage.stop()
    if quarantine:
        [rejected] = kafka.read(kafka.error, 1)
        assert rejected.key() == key and base64.b64decode(helpers._decode(rejected.value())["value_base64"]) == wire
    else:
        assert _output(outputs[0], wire, key)["status"] == "analyzed"
    with kafka.run(noise=_settings(), **opts) as stage:
        [next_offset] = kafka.send([(None, SAMPLES[2])])
        [message] = kafka.read(kafka.output, 1, start=len(outputs), stage=stage)
        kafka.await_offset(next_offset + 1, stage)
        stage.stop()
    result = _output(message, SAMPLES[2], None)
    assert result["history_partial"] and result["recovery"]["reason"] == "history_gap"


def test_unconfirmed_stop_is_bounded_and_preserves_input_for_replay(kafka):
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
