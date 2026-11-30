import base64
import os
import secrets
import shutil
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
import simplejson as json
import yaml
from confluent_kafka import OFFSET_INVALID, Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, NewTopic
from jsonschema import Draft202012Validator

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "identity"
SCHEMA = ROOT / "specs" / "002-identity-sensing" / "contracts" / "identity.v1.schema.json"
WAIT = 20
STOP_BUDGET = 3


def _event():
    return {
        "event_id": str(uuid4()),
        "schema_version": "1.0",
        "collected_at": "2026-11-30T14:35:10.350Z",
        "ingested_at": "2026-11-30T14:35:10.351Z",
        "source": {
            "source_id": "identity-integration",
            "source_type": "file",
            "source_location": r"C:\synthetic\app.log",
            "position": {"start": 80, "end": 138},
        },
        "raw": {"content": " synthetic\traw\r\n  second line é\r\n"},
        "attributes": {"precision": Decimal("0.123456789012345678901234567890123456789")},
        "future_extension": {"preserve": [None, True, 17]},
    }


def _encode(value):
    return json.dumps(value, use_decimal=True, ensure_ascii=False).encode("utf-8")


def _decode(value):
    return json.loads(value, use_decimal=True)


def _until(description, probe, *, timeout=WAIT, stage=None):
    deadline = time.monotonic() + timeout
    while True:
        if stage is not None:
            stage.require_running()
        if result := probe():
            return result
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            details = f"\n{stage.diagnostics()}" if stage is not None else ""
            pytest.fail(f"Timed out waiting for {description}{details}")
        time.sleep(min(0.05, remaining))


_WINDOWS_CTRL_C = r"""
import ctypes
import sys
import time
from ctypes import wintypes

kernel = ctypes.WinDLL("kernel32", use_last_error=True)
kernel.AttachConsole.argtypes = [wintypes.DWORD]
kernel.SetConsoleCtrlHandler.argtypes = [ctypes.c_void_p, wintypes.BOOL]
kernel.GenerateConsoleCtrlEvent.argtypes = [wintypes.DWORD, wintypes.DWORD]
kernel.FreeConsole()
if not kernel.AttachConsole(int(sys.argv[1])):
    raise ctypes.WinError(ctypes.get_last_error())
if not kernel.SetConsoleCtrlHandler(None, True):
    raise ctypes.WinError(ctypes.get_last_error())
if not kernel.GenerateConsoleCtrlEvent(0, 0):
    raise ctypes.WinError(ctypes.get_last_error())
print(time.monotonic(), flush=True)
"""


class _Stage:
    def __init__(self, process, stdout_path, stderr_path):
        self.process = process
        self.stdout_path = stdout_path
        self.stderr_path = stderr_path

    def diagnostics(self):
        return (
            f"CLI exit={self.process.poll()}\n"
            f"stderr:\n{self.stderr_path.read_text(encoding='utf-8', errors='replace')}"
        )

    def require_running(self):
        assert self.process.poll() is None, self.diagnostics()

    def expect_exit(self, code, timeout=WAIT):
        try:
            actual = self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            pytest.fail(f"CLI did not exit within {timeout}s\n{self.diagnostics()}")
        assert actual == code, self.diagnostics()
        assert not self.stdout_path.read_bytes(), "live CLI wrote to stdout"

    def interrupt(self):
        self.require_running()
        if os.name == "nt":
            # Ctrl+C broadcasts to a console, not to an arbitrary Windows process group.
            sent = subprocess.run(
                [sys.executable, "-c", _WINDOWS_CTRL_C, str(self.process.pid)],
                capture_output=True,
                text=True,
                timeout=WAIT,
                check=True,
            )
            return float(sent.stdout.strip())
        self.process.send_signal(signal.SIGINT)
        return time.monotonic()

    def stop(self):
        self.interrupt()
        self.expect_exit(0)


class _Kafka:
    def __init__(self, servers, directory):
        self.servers = servers
        self.directory = directory
        self.client_config = {"bootstrap.servers": ",".join(servers)}
        self.admin = AdminClient(self.client_config)
        self.input, self.output, self.error = (f"{directory.name}-{role}" for role in ("in", "out", "err"))
        self.group = f"{directory.name}-group"
        self.topics = []

    def create_topics(self, topic_configs):
        futures = self.admin.create_topics(
            [NewTopic(name, 1, 1, config=config) for name, config in topic_configs.items()],
            operation_timeout=10,
            request_timeout=12,
        )
        for name, future in futures.items():
            future.result(timeout=13)
            self.topics.append(name)

    def allow_large_messages(self, topic):
        resource = ConfigResource(
            "TOPIC", topic, incremental_configs=[
                ConfigEntry("max.message.bytes", None, incremental_operation=AlterConfigOpType.DELETE)
            ]
        )
        self.admin.incremental_alter_configs([resource], request_timeout=10)[resource].result(timeout=11)

    @contextmanager
    def consumer(self, group=None):
        consumer = Consumer({
            **self.client_config,
            "group.id": group if group is not None else f"{self.group}-observer",
            "group.protocol": "classic",
            "allow.auto.create.topics": False,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        })
        try:
            yield consumer
        finally:
            consumer.close()

    def send(self, records, *, topic=None):
        producer = Producer({**self.client_config, "acks": "all", "message.timeout.ms": 10000})
        results = []
        for key, value in records:
            producer.produce(
                topic or self.input,
                key=key,
                value=value,
                partition=0,
                on_delivery=lambda error, message: results.append((error, message.offset())),
            )
        assert producer.flush(12) == 0, "test inputs did not finish producing"
        assert len(results) == len(records)
        assert all(error is None for error, _ in results), results
        return [offset for _, offset in results]

    def offset(self):
        with self.consumer(self.group) as consumer:
            def fetch():
                try:
                    [position] = consumer.committed([TopicPartition(self.input, 0)], timeout=2)
                    if position.error is not None:
                        raise KafkaException(position.error)
                except KafkaException as error:
                    if error.args[0].code() not in {
                        KafkaError.NOT_COORDINATOR, KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
                        KafkaError.COORDINATOR_NOT_AVAILABLE,
                    }:
                        raise
                    return None
                return position

            return _until("reachable group coordinator", fetch, timeout=5).offset

    def await_offset(self, expected, stage):
        def reached():
            actual = self.offset()
            assert actual == OFFSET_INVALID or actual <= expected, (actual, expected)
            return actual == expected

        _until(f"saved input offset {expected}", reached, stage=stage)

    def end_offset(self, topic):
        with self.consumer() as consumer:
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=4)
        return high

    def read(self, topic, count, *, start=0, stage=None, timeout=WAIT):
        with self.consumer() as consumer:
            consumer.assign([TopicPartition(topic, 0, start)])
            records = []

            def receive():
                message = consumer.poll(0.15)
                if message is not None:
                    assert not message.error(), message.error()
                    records.append(message)
                return len(records) == count

            _until(f"{count} record(s) on {topic} from offset {start}", receive, stage=stage, timeout=timeout)
        return records

    @contextmanager
    def run(self, *, rules=None, fault=None, **settings):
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
        args = ["-m", "logsense_agent.identity.cli"]
        if fault is not None:
            args = [
                "-c",
                "import runpy, sys; "
                "runpy.run_path(sys.argv.pop(1))['_install_fault'](sys.argv.pop(1), sys.argv.pop(1)); "
                "runpy.run_module('logsense_agent.identity.cli', run_name='__main__', alter_sys=True)",
                str(Path(__file__).resolve()), fault, str(self.directory),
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
                [sys.executable, "-B", *args, "run", "--config", str(config_path)],
                cwd=ROOT, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr, **options,
            )
        stage = _Stage(process, stdout_path, stderr_path)
        try:
            yield stage
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=WAIT)


@pytest.fixture
def kafka():
    bootstrap = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    servers = [part.strip() for part in bootstrap.split(",")]
    directory = ROOT / ".logsense-pilot" / f"identity-test-{uuid4().hex}"
    directory.mkdir(parents=True)
    broker = _Kafka(servers, directory)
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


def _expect_event(message, event, key):
    body = _decode(message.value())
    identity = body.pop("identity")
    assert body == event
    assert message.key() == (event["event_id"].encode("utf-8") if key is None else key)
    return identity


def _decision(identity):
    return {key: value for key, value in identity.items() if key != "resolved_at"}


def _install_fault(fault, path):
    """Interpose on the CLI child's native client calls, not on processing decisions."""
    import confluent_kafka

    directory = Path(path)
    acknowledged = directory / "broker-acknowledged"
    revoked = directory / "broker-revoked"
    held = []

    class FaultProducer(Producer):
        def produce(self, topic, *args, on_delivery=None, callback=None, **kwargs):
            notify = on_delivery or callback
            assert notify is not None, "test requires native delivery callbacks"

            def reported(error, message):
                if error is not None:
                    notify(error, message)
                    return
                acknowledged.touch()
                if fault == "crash-before-checkpoint":
                    notify(error, message)
                elif fault == "rebalance":
                    held.append((notify, message))

            return super().produce(topic, *args, on_delivery=reported, **kwargs)

        def poll(self, timeout=0):
            served = super().poll(timeout)
            if held and revoked.exists():
                callback, message = held.pop(0)
                callback(None, message)
            return served

    class FaultConsumer(Consumer):
        def __init__(self, config):
            if fault == "crash-before-checkpoint":
                # The replacement need not wait the native 45-second session timeout.
                config = {**config, "session.timeout.ms": 6000, "heartbeat.interval.ms": 1000}
            super().__init__(config)

        def commit(self, *args, **kwargs):
            if fault == "crash-before-checkpoint" and acknowledged.exists():
                # Exit at the first post-delivery commit call, before submitting it to Kafka.
                os._exit(73)
            if fault == "rebalance" and revoked.exists():
                (directory / "checkpoint-after-revocation").touch()
            return super().commit(*args, **kwargs)

        def subscribe(self, topics, *, on_assign, on_revoke, on_lost):
            def observe(callback):
                def changed(consumer, partitions):
                    if fault == "rebalance" and acknowledged.exists():
                        revoked.touch()
                    callback(consumer, partitions)
                return changed

            return super().subscribe(
                topics, on_assign=on_assign, on_revoke=observe(on_revoke), on_lost=observe(on_lost),
            )

    confluent_kafka.Producer = FaultProducer
    confluent_kafka.Consumer = FaultConsumer


def test_healthy_default_rules_use_configured_topics_and_checkpoint(kafka):
    decoy = f"{kafka.input}-decoy"
    kafka.create_topics({kafka.input: {}, kafka.output: {}, decoy: {}})
    explicit, logger_only, absent = _event(), _event(), _event()
    explicit["parsed"] = {
        "application": "Billing",
        "service": "invoices",
        "component": "handler",
        "host": "synthetic-host",
        "instance": "synthetic-1",
        "environment": "test",
    }
    logger_only["parsed"] = {"logger": " synthetic.Handler "}
    records = [(b"\x00\xff-source", explicit), (b"", logger_only), (None, absent)]
    kafka.send([(b"not-configured", _encode(_event()))], topic=decoy)
    offsets = kafka.send([(key, _encode(event)) for key, event in records])
    assert kafka.offset() == OFFSET_INVALID

    with kafka.run() as stage:
        output = kafka.read(kafka.output, len(records), stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()

    validator = Draft202012Validator(
        _decode(SCHEMA.read_bytes()), format_checker=Draft202012Validator.FORMAT_CHECKER
    )
    for (key, event), message, status in zip(records, output, ("resolved", "partial", "unknown"), strict=True):
        identity = _expect_event(message, event, key)
        validator.validate(identity)
        assert identity["identity_status"] == status
    assert kafka.end_offset(kafka.output) == len(records)
    assert kafka.offset() == offsets[-1] + 1


def test_saved_position_overrides_end_fallback(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    first, second = _event(), _event()
    [first_offset] = kafka.send([(b"first", _encode(first))])

    with kafka.run(start_from="beginning") as stage:
        [output] = kafka.read(kafka.output, 1, stage=stage)
        _expect_event(output, first, b"first")
        kafka.await_offset(first_offset + 1, stage)
        stage.stop()

    [second_offset] = kafka.send([(b"second", _encode(second))])
    assert kafka.offset() == second_offset
    with kafka.run(start_from="end") as stage:
        [output] = kafka.read(kafka.output, 1, start=1, stage=stage)
        _expect_event(output, second, b"second")
        kafka.await_offset(second_offset + 1, stage)
        stage.stop()
    assert kafka.end_offset(kafka.output) == 2


def test_failed_first_publication_keeps_end_baseline_for_restart(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {"max.message.bytes": "1024"}})
    [history_offset] = kafka.send([(b"history", _encode(_event()))])
    event, key = _event(), b"\x00\xff-replay"
    event["raw"]["content"] = secrets.token_hex(8192)
    with kafka.run(start_from="end") as stage:
        kafka.await_offset(history_offset + 1, stage)
        [failed_offset] = kafka.send([(key, _encode(event))])
        assert failed_offset == history_offset + 1
        stage.expect_exit(1)

    assert kafka.offset() == failed_offset
    assert kafka.end_offset(kafka.output) == 0
    kafka.allow_large_messages(kafka.output)
    with kafka.run(start_from="end") as stage:
        [output] = kafka.read(kafka.output, 1, stage=stage)
        _expect_event(output, event, key)
        kafka.await_offset(failed_offset + 1, stage)
        stage.stop()
    assert kafka.end_offset(kafka.output) == 1


@pytest.mark.parametrize("policy", ["skip", "quarantine"])
def test_invalid_disposition_allows_following_valid_input(kafka, policy):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {}})
    invalid = b"\xffsynthetic-private-invalid"
    invalid_key = b"\x00synthetic-private-key"
    valid = _event()
    first, tombstone, last = kafka.send([(invalid_key, invalid), (None, None), (None, _encode(valid))])
    disposition = {"policy": policy}
    if policy == "quarantine":
        disposition["error_topic"] = kafka.error

    with kafka.run(invalid_input=disposition) as stage:
        [output] = kafka.read(kafka.output, 1, stage=stage)
        _expect_event(output, valid, None)
        kafka.await_offset(last + 1, stage)
        stage.stop()

    assert kafka.end_offset(kafka.output) == 1
    assert invalid[1:].decode() not in stage.diagnostics()
    assert invalid_key[1:].decode() not in stage.diagnostics()
    if policy == "skip":
        assert "invalid_input" in stage.diagnostics()
        assert kafka.end_offset(kafka.error) == 0
    else:
        errors = kafka.read(kafka.error, 2)
        assert kafka.end_offset(kafka.error) == 2
        assert [message.key() for message in errors] == [invalid_key, None]
        assert [_decode(message.value()) for message in errors] == [
            {
                "error_version": "1.0", "reason": "invalid_encoding", "input_topic": kafka.input,
                "partition": 0, "offset": first, "value_base64": base64.b64encode(invalid).decode("ascii"),
            },
            {
                "error_version": "1.0", "reason": "missing_value", "input_topic": kafka.input,
                "partition": 0, "offset": tombstone, "value_base64": None,
            },
        ]


def test_quarantine_rejection_never_skips_or_processes_next_input(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}, kafka.error: {"max.message.bytes": "1024"}})
    malformed = b"\xff" + secrets.token_hex(8192).encode("ascii")
    event, key = _event(), b"following"
    first, last = kafka.send([(b"invalid", malformed), (key, _encode(event))])
    disposition = {"policy": "quarantine", "error_topic": kafka.error}
    with kafka.run(invalid_input=disposition) as stage:
        stage.expect_exit(1)

    assert kafka.offset() == first
    assert kafka.end_offset(kafka.error) == kafka.end_offset(kafka.output) == 0
    kafka.allow_large_messages(kafka.error)
    with kafka.run(invalid_input=disposition) as stage:
        [error] = kafka.read(kafka.error, 1, stage=stage)
        [output] = kafka.read(kafka.output, 1, stage=stage)
        kafka.await_offset(last + 1, stage)
        stage.stop()
    assert error.key() == b"invalid"
    body = _decode(error.value())
    assert body["offset"] == first
    assert base64.b64decode(body["value_base64"], validate=True) == malformed
    _expect_event(output, event, key)


def test_acknowledged_output_before_checkpoint_can_be_replayed(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    event, key = _event(), b"\x00\xff-duplicate"
    [offset] = kafka.send([(key, _encode(event))])
    with kafka.run(fault="crash-before-checkpoint") as stage:
        stage.expect_exit(73)

    [written] = kafka.read(kafka.output, 1)
    assert kafka.offset() == offset
    with kafka.run() as stage:
        [replayed] = kafka.read(kafka.output, 1, start=1, stage=stage)
        kafka.await_offset(offset + 1, stage)
        stage.stop()
    before = _expect_event(written, event, key)
    after = _expect_event(replayed, event, key)
    assert _decision(before) == _decision(after)
    assert kafka.end_offset(kafka.output) == 2


def test_rebalance_fences_a_delivery_from_the_previous_assignment(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    event, key = _event(), b"old-generation"
    [offset] = kafka.send([(key, _encode(event))])
    with kafka.run(fault="rebalance", delivery_timeout_ms=10000, retry_attempts=0) as stage:
        _until("broker acknowledgement held from the old owner",
               (kafka.directory / "broker-acknowledged").exists, stage=stage)
        with kafka.consumer(kafka.group) as replacement:
            assigned = []
            replacement.subscribe([kafka.input], on_assign=lambda _, partitions: assigned.extend(partitions))

            def poll_replacement():
                replacement.poll(0.1)
                return assigned

            def was_revoked():
                poll_replacement()
                return (kafka.directory / "broker-revoked").exists()

            # The contender must trigger a real group rebalance before the delivery could expire.
            _until("broker revocation of the in-flight assignment", was_revoked, timeout=7)
            stage.expect_exit(1)
            _until("replacement to own the input", poll_replacement)
            assert [(part.topic, part.partition) for part in assigned] == [(kafka.input, 0)]
            assert kafka.offset() == offset
    assert not (kafka.directory / "checkpoint-after-revocation").exists()

    [written] = kafka.read(kafka.output, 1)
    with kafka.run() as stage:
        [replayed] = kafka.read(kafka.output, 1, start=1, stage=stage)
        kafka.await_offset(offset + 1, stage)
        stage.stop()
    assert _decision(_expect_event(written, event, key)) == _decision(_expect_event(replayed, event, key))
    assert kafka.end_offset(kafka.output) == 2


def test_ctrl_c_leaves_unconfirmed_input_replayable_within_stop_budget(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    event, key = _event(), b"synthetic-private-stop-key"
    event["raw"]["content"] = "synthetic-private-stop-raw"
    event["parsed"] = {"service": "synthetic-private-stop-evidence"}
    [offset] = kafka.send([(key, _encode(event))])
    with kafka.run(
        fault="hold-delivery", delivery_timeout_ms=10000,
        retry_attempts=0, shutdown_timeout_ms=STOP_BUDGET * 1000,
    ) as stage:
        _until("unconfirmed delivery in progress", (kafka.directory / "broker-acknowledged").exists, stage=stage)
        sent_at = stage.interrupt()
        # Allow a small allowance for the process wait and test runner scheduling, not broker work.
        bound = sent_at + STOP_BUDGET + 0.25
        stage.expect_exit(1, timeout=max(0, bound - time.monotonic()))
        assert time.monotonic() <= bound, stage.diagnostics()

    diagnostics = stage.diagnostics()
    assert "unconfirmed" in diagnostics
    assert "synthetic-private-stop" not in diagnostics
    assert kafka.offset() == offset
    [written] = kafka.read(kafka.output, 1)
    with kafka.run() as stage:
        [replayed] = kafka.read(kafka.output, 1, start=1, stage=stage)
        kafka.await_offset(offset + 1, stage)
        stage.stop()
    assert _decision(_expect_event(written, event, key)) == _decision(_expect_event(replayed, event, key))
    assert kafka.end_offset(kafka.output) == 2


def test_seven_shared_fixtures_match_preview_decisions(kafka):
    kafka.create_topics({kafka.input: {}, kafka.output: {}})
    rules_path, input_path = FIXTURES / "rules.yaml", FIXTURES / "samples.ndjson"
    samples = input_path.read_bytes().splitlines()
    assert len(samples) == 7
    preview = subprocess.run(
        [
            sys.executable, "-B", "-m", "logsense_agent.identity.cli", "preview",
            "--config", str(rules_path), "--input", str(input_path),
        ],
        cwd=ROOT, timeout=WAIT, capture_output=True,
    )
    assert preview.returncode == 0, preview.stderr.decode("utf-8", errors="replace")
    previews = [_decode(line) for line in preview.stdout.splitlines()]
    offsets = kafka.send([(None, line) for line in samples])

    with kafka.run(rules=yaml.safe_load(rules_path.read_text(encoding="utf-8"))) as stage:
        messages = kafka.read(kafka.output, len(samples), stage=stage)
        kafka.await_offset(offsets[-1] + 1, stage)
        stage.stop()

    statuses = set()
    for source, live, offline in zip(samples, messages, previews, strict=True):
        identity = _expect_event(live, _decode(source), None)
        statuses.add(identity["identity_status"])
        assert _decision(identity) == _decision(offline.pop("identity"))
        assert offline == _decode(source)
    assert statuses == {"resolved", "partial", "conflict", "unknown"}
    assert kafka.end_offset(kafka.output) == len(samples)
