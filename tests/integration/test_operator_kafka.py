import os
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Thread
from time import monotonic, sleep
from uuid import uuid4

import pytest
import yaml
from confluent_kafka import KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi.testclient import TestClient

from logsense_agent.config import SecurityConfig
from logsense_agent.operator.access import Access, Grant, Principal
from logsense_agent.operator.api import add_findings_routes, make_app
from logsense_agent.operator.control import ManagedRootCause
from logsense_agent.operator.intake import Intake
from logsense_agent.operator.projection import utc_micros
from logsense_agent.operator.store import Database, PROJECTION_SCHEMA, ResultStore
from logsense_agent.operator.store import StorageError
from logsense_agent.stream_config import LiveConfig

pytestmark = pytest.mark.integration
_FIXTURE = Path(__file__).parents[1] / "fixtures" / "operator" / "final-stream.ndjson"
_NOW = utc_micros("2026-12-01T10:01:00Z")
_RETENTION = dict.fromkeys(("findings", "evidence", "audit", "operational"), 3600)


def _wait_for(check, worker):
    deadline = monotonic() + 30
    while monotonic() < deadline:
        if check():
            return
        assert worker.is_alive(), "intake stopped before confirming progress"
        sleep(0.05)
    pytest.fail("intake did not confirm progress")


def test_replay_preserves_occurrences_and_quarantine_precedes_progress(tmp_path):
    endpoint = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not endpoint:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    suffix = uuid4().hex
    topic, quarantine = f"op-{suffix}", f"op-error-{suffix}"
    admin = AdminClient({"bootstrap.servers": endpoint, "log_level": 0})
    for future in admin.create_topics([NewTopic(name, 1, 1) for name in (topic, quarantine)]).values():
        future.result(timeout=10)
    rows = _FIXTURE.read_bytes().splitlines()
    publisher = Producer({"bootstrap.servers": endpoint, "log_level": 0})
    try:
        for value in (rows[0], b"\xffinvalid", *rows[1:]):
            publisher.produce(topic, value)
        assert publisher.flush(10) == 0
        config = LiveConfig(tuple(endpoint.split(",")), topic, "unused", f"op-{suffix}", SecurityConfig(),
                            error_topic=quarantine)
        db = Database(tmp_path / "findings.sqlite3", live=False, migrations=PROJECTION_SCHEMA)
        try:
            store = ResultStore(db)
            for settings in (config, replace(config, group=config.group + "-replay")):
                intake = Intake(settings, store, "main", _RETENTION, clock=lambda: _NOW)
                worker = Thread(target=intake.run)
                worker.start()
                try:
                    _wait_for(lambda: intake.confirmed.get(0) == len(rows) + 1, worker)
                finally:
                    intake.request_stop()
                    worker.join(12)
                    assert not worker.is_alive()
                assert intake.failure is None
                assert store.position("main", 0) == len(rows) + 1
                with db.read() as read:
                    assert read.execute("SELECT COUNT(*) FROM findings WHERE kind='cause'").fetchone() == (1,)
        finally:
            db.close()
    finally:
        for future in admin.delete_topics([topic, quarantine]).values():
            future.result(timeout=10)


def test_upstream_root_cause_publishes_while_operator_store_is_unavailable(tmp_path, monkeypatch):
    from test_root_cause_kafka import _RootCauseKafka, _settings, SAMPLES

    endpoint = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not endpoint:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    stages = []
    for index in range(8):
        directory = tmp_path / f"operator-outage-{uuid4().hex}-{index}"
        directory.mkdir()
        stages.append(_RootCauseKafka(endpoint.split(","), directory))
    owner = stages[0]
    owner.create_topics({topic: {} for stage in stages for topic in (stage.input, stage.output)})
    deadline = monotonic() + 10
    while True:
        try:
            assert owner.end_offset(owner.output) == 0
            break
        except KafkaException as error:
            if monotonic() >= deadline or error.args[0].code() != KafkaError.NOT_LEADER_FOR_PARTITION:
                raise
            sleep(0.05)
    config = LiveConfig(tuple(endpoint.split(",")), owner.output, "unused", f"operator-{uuid4().hex}", SecurityConfig(),
                        checkpoint_timeout_ms=5000)
    db = Database(tmp_path / "findings.sqlite3", live=False, migrations=PROJECTION_SCHEMA)
    try:
        store = ResultStore(db)
        intake = Intake(config, store, "main", _RETENTION, clock=lambda: _NOW)
        sample = json.loads(SAMPLES[0])
        def fail_write(*args, **kwargs):
            raise StorageError("storage_unavailable")
        monkeypatch.setattr(store, "finalize", fail_write)
        monkeypatch.setattr(store, "search", fail_write)
        worker = Thread(target=intake.run)
        worker.start()

        def finish(stage):
            batch = [(None, json.dumps({**sample, "event_id": str(uuid4())}).encode()) for _ in range(125)]
            offsets = stage.send(batch)
            with stage.run(noise=_settings()) as running:
                output = stage.read(stage.output, len(batch), stage=running, timeout=160)
                stage.await_offset(offsets[-1] + 1, running)
                running.stop()
            return {json.loads(row.value())["event_id"] for row in output}

        try:
            _wait_for(lambda: intake.confirmed.get(0) == 0, worker)
            with ThreadPoolExecutor(max_workers=8) as threads:
                production = [threads.submit(finish, stage) for stage in stages]
                grant = Grant(frozenset({"findings.read"}), frozenset({("main", "east")}), frozenset())
                monkeypatch.setattr(Access, "authenticate", lambda self, header: Principal("operator", "test", grant))
                app = make_app(Access("test", "test", {}, {}, "test"))
                add_findings_routes(app, store, clock=lambda: _NOW)
                with TestClient(app) as client:
                    failure = client.get("/v1/findings")
                    assert failure.status_code == 503
                    assert failure.json()["error"]["code"] == "storage_unavailable"
                output = set().union(*(future.result() for future in production))
            worker.join(20)
            assert not worker.is_alive()
            assert intake.failure == ("storage", "storage_unavailable")
            assert store.position("main", 0) == 0
            assert len(output) == 1_000
        finally:
            intake.request_stop()
            worker.join(12)
        cut = TopicPartition(owner.output, 0, 120)
        results = owner.admin.delete_records([cut], request_timeout=10)
        for result in results.values():
            result.result(timeout=12)
        monkeypatch.undo()
        recovered = Intake(config, store, "main", _RETENTION, clock=lambda: _NOW)
        recovery_worker = Thread(target=recovered.run)
        recovery_worker.start()
        try:
            _wait_for(lambda: recovered.confirmed.get(0) == 125, recovery_worker)
            assert store.coverage(_NOW) == [{"source": "main", "partition": 0, "start": 0, "end": 120,
                                             "reason": "source_history_expired"}]
        finally:
            recovered.request_stop()
            recovery_worker.join(12)
            assert not recovery_worker.is_alive()
    finally:
        db.close()
        for future in owner.admin.delete_topics(owner.topics).values():
            future.result(timeout=10)


def test_managed_root_cause_continues_after_supervisor_process_exits(tmp_path):
    from test_root_cause_kafka import _RootCauseKafka, SAMPLES

    endpoint = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not endpoint:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    work = tmp_path / uuid4().hex
    work.mkdir()
    stage = _RootCauseKafka(endpoint.split(","), work)
    stage.create_topics({stage.input: {}, stage.output: {}})
    managed = ManagedRootCause(work)
    config = work / "config.yaml"
    config.write_text(yaml.safe_dump({"kafka": {"bootstrap_servers": endpoint.split(","), "input_topic": stage.input,
                                               "output_topic": stage.output, "consumer_group": stage.group},
                                     "root_cause_analysis": {"enabled": False}}), encoding="utf-8")
    script = (
        "import sys; from pathlib import Path; from logsense_agent.operator.control import ManagedRootCause; "
        "p=Path(sys.argv[1]); worker=ManagedRootCause(p.parent); worker.prepare('a'*64,p.read_text())()"
    )
    try:
        subprocess.run([sys.executable, "-c", script, str(config)], check=True, timeout=20)
        assert (managed.gate / "lease").is_file()
        stage.send([(None, SAMPLES[0])])
        [result] = stage.read(stage.output, 1, timeout=25)
        assert json.loads(result.value())["root_cause_analysis"]["status"] == "not_analyzed"
        assert managed.stop()
    finally:
        if (managed.gate / "lease").is_file():
            managed.stop()
        for future in stage.admin.delete_topics(stage.topics).values():
            future.result(timeout=10)
