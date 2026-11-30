import logging
from pathlib import Path
from threading import Event
from time import monotonic

import pytest
from confluent_kafka import KafkaError, TopicPartition

from logsense_agent.config import SecurityConfig
from logsense_agent.identity.config import LiveConfig, RuleConfig
from logsense_agent.identity.runtime import IdentityStage
from logsense_agent.identity.transport import Incoming, KafkaTransport, TransportError
from logsense_agent.identity import transport as transport_module

SAMPLE = (Path(__file__).resolve().parents[1] / "fixtures" / "identity" /
          "samples.ndjson").read_bytes().splitlines()[0]


class FixtureTransport:
    def __init__(self, value=SAMPLE, failures=()):
        self.message = Incoming("in", 1, 23, b"private-key-marker", value, 1)
        self.attempts = []
        self.checkpointed = []
        self.failures = iter(failures)
        self.stage = None
        self.received = False

    def receive(self, deadline):
        if not self.received:
            self.received = True
            return self.message
        self.stage.request_stop()
        return None

    def publish(self, message, topic, key, value, deadline, limit):
        self.attempts.append((message, topic, key, value))
        if error := next(self.failures, None):
            raise error

    def checkpoint(self, message, deadline, limit):
        self.checkpointed.append(message.offset + 1)

    def service(self, timeout):
        pass

    def ensure_owned(self, incoming):
        assert incoming.generation == 1

    def stop_fetching(self):
        pass

    def close(self, deadline):
        assert 0 < deadline - monotonic() <= 10
        return True


def build_stage(transport, **settings):
    config = LiveConfig(("localhost:9092",), "in", "out", "group", SecurityConfig(),
                        retry_backoff_ms=0, **settings)
    transport.stage = IdentityStage(config, RuleConfig(), transport)
    return transport.stage


def test_retry_retains_payload_and_saves_progress_only_on_ack():
    transport = FixtureTransport(failures=(TransportError("delivery", "transient", retryable=True),))
    stage = build_stage(transport, retry_attempts=1)
    assert stage.run() == 0
    assert len(transport.attempts) == 2 and transport.attempts[0] == transport.attempts[1]
    assert transport.checkpointed == [24]


@pytest.mark.parametrize(("stage", "reason"), [
    ("delivery", "message_too_large"), ("delivery", "confirmation_timeout"), ("assignment", "ownership_lost"),
])
def test_unconfirmed_or_stale_work_cannot_checkpoint(stage, reason):
    transport = FixtureTransport(failures=(TransportError(stage, reason),))
    assert build_stage(transport).run() == 1
    assert len(transport.attempts) == 1 and not transport.checkpointed


def test_invalid_skip_and_quarantine_account_for_original_bytes(caplog):
    fixture = FixtureTransport(value=b"invalid private-value-marker")
    assert build_stage(fixture).run() == 0
    assert not fixture.attempts and fixture.checkpointed == [24]
    quarantine = FixtureTransport(value=b"\xff", failures=(TransportError("delivery", "denied"),))
    assert build_stage(quarantine, error_topic="error").run() == 1
    assert not quarantine.checkpointed and quarantine.attempts[0][1:] == (
        "error", b"private-key-marker",
        b'{"error_version":"1.0","reason":"invalid_encoding","input_topic":"in","partition":1,"offset":23,"value_base64":"/w=="}',
    )
    assert "private-value-marker" not in caplog.text and "private-key-marker" not in caplog.text


def test_summary_distinguishes_resolution_from_delivery(caplog):
    caplog.set_level(logging.INFO)
    transport = FixtureTransport(failures=(TransportError("delivery", "denied"),))
    stage = build_stage(transport)
    assert stage.run() == 1
    assert "resolved=1" in caplog.text and "failed=1" in caplog.text and "published=0" in caplog.text
    assert "private-key-marker" not in caplog.text and "invoices" not in caplog.text


def test_native_cleanup_cannot_extend_the_caller_deadline(monkeypatch):
    closing = Event()
    release = Event()
    closed = Event()

    class BlockingConsumer:
        def __init__(self, _settings):
            pass

        def subscribe(self, *_args, **_kwargs):
            pass

        def close(self):
            closing.set()
            release.wait(5)
            closed.set()

    class EmptyProducer:
        def __init__(self, _settings):
            pass

        def __len__(self):
            return 0

        def close(self):
            pass

    monkeypatch.setattr(transport_module, "Consumer", BlockingConsumer)
    monkeypatch.setattr(transport_module, "Producer", EmptyProducer)
    transport = KafkaTransport(LiveConfig(("localhost:9092",), "in", "out", "group", SecurityConfig()))
    start = monotonic()
    try:
        assert not transport.close(start + 0.1)
        assert closing.is_set() and monotonic() - start < 0.5
    finally:
        release.set()
    assert closed.wait(1)


@pytest.mark.parametrize("partial", [False, True])
def test_assignment_checkpoint_rejects_failed_or_partial_confirmation(monkeypatch, partial):
    class CheckpointConsumer:
        def __init__(self, settings):
            self.on_commit = settings["on_commit"]
            self.assigned = False
            self.submitted = False
            self.resumed = False

        def subscribe(self, _topics, *, on_assign, **_callbacks):
            self.on_assign = on_assign

        def poll(self, _timeout):
            if not self.assigned:
                self.assigned = True
                self.on_assign(self, [TopicPartition("in", 1), TopicPartition("in", 2)])
            elif self.submitted:
                if partial:
                    self.on_commit(None, [TopicPartition("in", 1, 0)])
                else:
                    self.on_commit(KafkaError(KafkaError._TIMED_OUT), [])

        def committed(self, partitions, *, timeout):
            return partitions

        def get_watermark_offsets(self, _partition, *, timeout, cached):
            return 0, 10

        def assign(self, _partitions):
            pass

        def pause(self, _partitions):
            pass

        def resume(self, _partitions):
            self.resumed = True

        def commit(self, *, offsets, asynchronous):
            assert [(part.partition, part.offset) for part in offsets] == [(1, 0), (2, 0)]
            assert asynchronous
            self.submitted = True

    consumer = None

    def create_consumer(settings):
        nonlocal consumer
        consumer = CheckpointConsumer(settings)
        return consumer

    class IdleProducer:
        def __init__(self, _settings):
            pass

        def poll(self, _timeout):
            pass

    monkeypatch.setattr(transport_module, "Consumer", create_consumer)
    monkeypatch.setattr(transport_module, "Producer", IdleProducer)
    transport = KafkaTransport(LiveConfig(("localhost:9092",), "in", "out", "group", SecurityConfig()))
    with pytest.raises(TransportError, match="incomplete_checkpoint" if partial else "_TIMED_OUT"):
        transport.receive(monotonic() + 1)
    assert consumer is not None and consumer.submitted and not consumer.resumed
