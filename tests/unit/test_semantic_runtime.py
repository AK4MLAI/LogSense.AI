import base64
import json
import logging
from pathlib import Path
from time import monotonic

import pytest

from logsense_agent.config import SecurityConfig
from logsense_agent.identity.transport import Incoming, TransportError
from logsense_agent.semantic.cli import build_stage
from logsense_agent.semantic.config import load_semantic_config
from logsense_agent.stream_config import LiveConfig

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "semantic"
SAMPLES = (FIXTURES / "samples.ndjson").read_bytes().splitlines()


class FixtureTransport:
    def __init__(self, value=SAMPLES[0], failures=()):
        self.message = Incoming("in", 1, 23, b"private-key-marker", value, 1)
        self.attempts = []
        self.commits = []
        self.failures = iter(failures)
        self.stage = None
        self.received = False

    def receive(self, deadline):
        if not self.received:
            self.received = True
            return self.message
        self.stage.request_stop()
        return None

    def publish(self, incoming, topic, key, payload, deadline, limit):
        self.attempts.append((incoming, topic, key, payload))
        assert not self.commits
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


def _stage(transport, **settings):
    live = LiveConfig(("localhost:9092",), "in", "out", "group", SecurityConfig(), retry_backoff_ms=0, **settings)
    rules = load_semantic_config(FIXTURES / "rules.yaml", preview=True).rules
    transport.stage = build_stage(live, rules, transport)
    return transport.stage


def test_retry_retains_same_payload_and_checkpoint_follows_ack():
    transport = FixtureTransport(failures=(TransportError("delivery", "transient", retryable=True),))
    assert _stage(transport).run() == 0
    assert transport.attempts[0] == transport.attempts[1] and len(transport.attempts) == 2
    assert transport.commits == [24]


@pytest.mark.parametrize(("stage", "reason"), [
    ("delivery", "confirmation_timeout"), ("assignment", "ownership_lost"),
])
def test_unconfirmed_or_stale_delivery_cannot_checkpoint(stage, reason):
    transport = FixtureTransport(failures=(TransportError(stage, reason),))
    assert _stage(transport).run() == 1
    assert not transport.commits


def test_skip_and_quarantine_preserve_disposition_and_omit_private_output(caplog, monkeypatch):
    caplog.set_level(logging.WARNING)
    monkeypatch.setattr(logging.getLogger("logsense_agent.semantic.cli"), "level", logging.CRITICAL)
    value = b"invalid private-payload-marker"
    skip = FixtureTransport(value)
    assert _stage(skip).run() == 0
    assert not skip.attempts and skip.commits == [24]
    assert "disposition=skipped" in caplog.text
    quarantine = FixtureTransport(value)
    assert _stage(quarantine, error_topic="error").run() == 0
    _, dest, key, wire = quarantine.attempts[0]
    assert (dest, key) == ("error", b"private-key-marker")
    assert base64.b64decode(json.loads(wire)["value_base64"]) == value
    assert quarantine.commits == [24]
    failed = FixtureTransport(value, failures=(TransportError("delivery", "denied"),))
    assert _stage(failed, error_topic="error").run() == 1 and not failed.commits
    assert "private-payload-marker" not in caplog.text and "private-key-marker" not in caplog.text


def test_status_counts_are_separate_from_extraction_and_failed_delivery(caplog):
    caplog.set_level(logging.INFO)
    value = json.loads(SAMPLES[5])
    value["parsed"]["duration_ms"] = "private-evidence-marker"
    transport = FixtureTransport(json.dumps(value).encode(), failures=(TransportError("delivery", "denied"),))
    assert _stage(transport).run() == 1
    assert all(f"{key}={count}" in caplog.text for key, count in (
        ("classified", 1), ("extraction_issues", 1), ("failed", 1), ("published", 0), ("invalid", 0)))
    assert "private-evidence-marker" not in caplog.text and "private-key-marker" not in caplog.text
