import base64
import json
import logging
from pathlib import Path
from time import monotonic

import pytest

from logsense_agent.identity.transport import Incoming, TransportError
from logsense_agent.noise.cli import build_stage, main
from logsense_agent.noise.config import load_noise_config

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "noise"
SAMPLES = (FIXTURES / "samples.ndjson").read_bytes().splitlines()
KEY = b"synthetic-private-key"


class FixtureTransport:
    def __init__(self, values=(SAMPLES[0],), failures=()):
        self.pending = iter(Incoming("in", 1, index, KEY, value, 1) for index, value in enumerate(values))
        self.attempts = []
        self.commits = []
        self.failures = iter(failures)
        self.stage = None

    def receive(self, deadline):
        if incoming := next(self.pending, None):
            return incoming
        self.stage.request_stop()
        return None

    def publish(self, incoming, topic, key, payload, deadline, limit):
        assert incoming.offset + 1 not in self.commits
        self.attempts.append((incoming.offset, topic, key, payload))
        if error := next(self.failures, None):
            raise error

    def checkpoint(self, incoming, deadline, limit):
        self.commits.append(incoming.offset + 1)

    def ensure_owned(self, incoming):
        assert incoming.generation == 1

    def service(self, timeout):
        pass

    def stop_fetching(self):
        pass

    def close(self, deadline):
        assert 0 < deadline - monotonic() <= 10
        return True


def _stage(tmp_path, transport, *, quarantine=False, noise=None):
    path = tmp_path / "noise.yaml"
    disposition = ", invalid_input: {policy: quarantine, error_topic: err}" if quarantine else ""
    text = ("kafka: {bootstrap_servers: ['localhost:9092'], input_topic: in, output_topic: out, "
            f"retry_backoff_ms: 0{disposition}}}\n")
    if noise is not None:
        text += noise
    path.write_text(text, encoding="utf-8")
    transport.stage = build_stage(load_noise_config(path), transport)
    return transport.stage


def test_retry_reuses_one_analysis_but_a_new_observation_of_same_id_counts_again(tmp_path):
    transport = FixtureTransport(
        values=(SAMPLES[0], SAMPLES[0]),
        failures=(TransportError("delivery", "transient", retryable=True),),
    )
    assert _stage(tmp_path, transport).run() == 0
    first, retry, replay = transport.attempts
    assert first == retry
    assert [json.loads(item[3])["noise_analysis"]["repetition"]["count"] for item in (first, replay)] == [1, 2]
    assert transport.commits == [1, 2]


@pytest.mark.parametrize("quarantine", [False, True])
def test_unconfirmed_delivery_keeps_input_replayable(tmp_path, caplog, quarantine):
    value = b"\xffsynthetic-private-payload" if quarantine else SAMPLES[0]
    transport = FixtureTransport(values=(value,), failures=(TransportError("delivery", "denied"),))
    assert _stage(tmp_path, transport, quarantine=quarantine).run() == 1
    assert not transport.commits and "disposition=unconfirmed" in caplog.text
    if quarantine:
        assert transport.attempts[0][1:3] == ("err", KEY)
        assert base64.b64decode(json.loads(transport.attempts[0][3])["value_base64"]) == value
    assert "synthetic-private-" not in caplog.text


def test_invalid_live_config_is_reported_without_opening_input(tmp_path, capsys, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("invalid configuration must not initialize Kafka")

    monkeypatch.setattr("logsense_agent.noise.cli.KafkaTransport", unexpected)
    path = tmp_path / "invalid.yaml"
    path.write_text("noise: {window_seconds: false}", encoding="utf-8")
    assert main(["run", "--config", str(path)]) == 2
    assert "noise.window_seconds" in capsys.readouterr().err


def test_preview_is_offline_and_reports_only_line_numbers(tmp_path, capsys, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("preview must not initialize Kafka")

    monkeypatch.setattr("logsense_agent.noise.cli.KafkaTransport", unexpected)
    sample = tmp_path / "input.ndjson"
    sample.write_bytes(b"\n".join((SAMPLES[0], b"\xffsynthetic-private-payload", SAMPLES[0])) + b"\n")
    args = ["preview", "--config", str(FIXTURES / "analysis.yaml"), "--input", str(sample)]
    assert main(args) == 1
    captured = capsys.readouterr()
    events = [json.loads(line) for line in captured.out.splitlines()]
    assert [event["noise_analysis"]["repetition"]["count"] for event in events] == [1, 2]
    assert captured.err.strip() == "invalid_input line=2 reason=invalid_encoding"
    sample.unlink()
    config = tmp_path / "invalid.yaml"
    config.write_text("noise: {state: {expiry_seconds: 1}}", encoding="utf-8")
    args[2] = str(config)
    assert main(args) == 2
    assert "noise.state.expiry_seconds" in capsys.readouterr().err


def test_periodic_report_separates_noise_state_and_delivery_failures(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    values = [json.loads(SAMPLES[i]) for i in (0, 0, 3, 5)]
    values[-1]["ingested_at"] = "2026-11-30T10:01:06Z"
    limit = {**values[-1], "raw": {"content": "synthetic-private-payload" * 1000}}
    values.append(limit)
    transport = FixtureTransport(
        values=(b"\xffsynthetic-private-payload", *(json.dumps(event).encode() for event in values)),
        failures=(None,) * 4 + (TransportError("delivery", "denied"),),
    )
    rules = """
noise:
  state: {max_groups: 1, expiry_seconds: 60}
  policies:
    - id: expected
      version: "1.0"
      action: noise
      priority: 1
      reason: synthetic-private-policy-reason
      match:
        message: {eq: 'Request 1001 failed after 250 ms'}
        semantic.outcome: {eq: failure}
        count: {gte: 2}
"""
    assert _stage(tmp_path, transport, noise=rules).run() == 1
    fields = caplog.text.split()
    for metric in ("received=6", "invalid=1", "published=4", "new_group=2", "matched=1", "noise=1",
                   "capacity_limit=1", "expired_groups=1", "normalization_limit=1", "active_groups=1",
                   "delivery_failed=1", "checkpoint_failed=0", "analysis_failed=0"):
        assert metric in fields, caplog.text
    assert "synthetic-private-" not in caplog.text
