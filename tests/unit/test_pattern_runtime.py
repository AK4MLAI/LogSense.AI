import base64
import logging
from pathlib import Path
from time import monotonic

import pytest
import simplejson

from logsense_agent.identity.transport import Incoming, TransportError
from logsense_agent.pattern.cli import build_stage, main
from logsense_agent.pattern.config import load_pattern_config

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "pattern"
SAMPLES = (FIXTURES / "samples.ndjson").read_bytes().splitlines()
KEY = b"synthetic-private-key"


class FixtureTransport:
    def __init__(self, values, failures=()):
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


def _stage(tmp_path, transport, *, quarantine=False):
    settings = tmp_path / "live.yaml"
    invalid = ", invalid_input: {policy: quarantine, error_topic: err}" if quarantine else ""
    settings.write_text("kafka: {bootstrap_servers: ['localhost:9092'], input_topic: in, output_topic: out, "
                        f"retry_backoff_ms: 0{invalid}}}\n" +
                        (FIXTURES / "analysis.yaml").read_text(encoding="utf-8"), encoding="utf-8")
    transport.stage = build_stage(load_pattern_config(settings), transport)
    return transport.stage


def test_preview_preserves_valid_inputs_and_never_opens_broker_or_flushes(tmp_path, capsys, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("preview must not initialize Kafka")

    monkeypatch.setattr("logsense_agent.pattern.cli.KafkaTransport", unexpected)
    sample = tmp_path / "sample.ndjson"
    sample.write_bytes(b"\n".join((SAMPLES[0], b"\xffsynthetic-private-input", *SAMPLES[1:])) + b"\n")
    args = ["preview", "--config", str(FIXTURES / "analysis.yaml"), "--input", str(sample)]
    assert main(args) == 1
    captured = capsys.readouterr()
    parsed = [simplejson.loads(line, use_decimal=True) for line in captured.out.splitlines()]
    for event, wire in zip(parsed, SAMPLES, strict=True):
        result = event.pop("pattern_analysis")
        assert event == simplejson.loads(wire, use_decimal=True)
    assert not result["findings"]
    assert captured.err.strip() == "invalid_input line=2 reason=invalid_encoding"
    sample.unlink()
    bad = tmp_path / "invalid.yaml"
    bad.write_text("pattern: {time: {window_seconds: false}}", encoding="utf-8")
    assert main(["preview", "--config", str(bad), "--input", str(sample)]) == 2
    assert "pattern.time.window_seconds" in capsys.readouterr().err


def test_retry_reuses_bytes_without_counting_twice_and_reports_safe_metrics(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    transport = FixtureTransport(SAMPLES, failures=(TransportError("delivery", "transient", retryable=True),))
    assert _stage(tmp_path, transport).run() == 0
    assert transport.attempts[0] == transport.attempts[1]
    assert transport.commits == list(range(1, len(SAMPLES)+1))
    carrier = simplejson.loads(transport.attempts[4][3])["pattern_analysis"]
    [frequency] = [finding for finding in carrier["findings"] if finding["detector"] == "frequency"]
    assert frequency["detail"]["count"] == 2
    fields = caplog.text.split()
    for metric in ("received=6", "published=6", "frequency_attempts=6", "findings_frequency_increase=1",
                   "delivery_failed=0", "frequency_groups=2", "novelty_signatures=3"):
        assert metric in fields, caplog.text
    assert "synthetic-private-" not in caplog.text and "invoice" not in caplog.text


@pytest.mark.parametrize("quarantine", [False, True])
def test_failed_disposition_is_not_checkpointed(tmp_path, caplog, quarantine):
    value = b"\xffsynthetic-private-payload" if quarantine else SAMPLES[0]
    transport = FixtureTransport((value,), failures=(TransportError("delivery", "denied"),))
    assert _stage(tmp_path, transport, quarantine=quarantine).run() == 1
    assert not transport.commits and "disposition=unconfirmed" in caplog.text
    if quarantine:
        assert transport.attempts[0][1:3] == ("err", KEY)
        assert base64.b64decode(simplejson.loads(transport.attempts[0][3])["value_base64"]) == value
    assert "synthetic-private-" not in caplog.text
