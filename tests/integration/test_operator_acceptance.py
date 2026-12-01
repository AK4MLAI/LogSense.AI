import os
import platform
import socket
import sqlite3
import ssl
from contextlib import closing
from datetime import UTC, datetime, timedelta
from threading import Thread
from time import monotonic, perf_counter, sleep, time

import httpx
import jwt
import pytest
import uvicorn
import yaml
from confluent_kafka.admin import AdminClient, NewTopic
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from uuid import uuid4

from logsense_agent.config import ConfigError
from logsense_agent.operator.access import Access, Grant
from logsense_agent.operator.api import add_findings_routes, make_app
from logsense_agent.operator.cli import _supervise, load_bootstrap, parse_settings, parse_yaml
from logsense_agent.operator.control import CONTROL_SCHEMA, Control
from logsense_agent.operator.projection import format_utc
from logsense_agent.operator.store import Database, PROJECTION_SCHEMA, ResultStore

pytestmark = pytest.mark.integration


def test_prepared_worker_is_released_only_after_durable_audit_and_can_be_rolled_back(tmp_path):
    with closing(Database(tmp_path / "control.sqlite3", live=False, migrations=CONTROL_SCHEMA)) as db:
        control = Control(db, {"operator": lambda settings, *, live: {"setting": settings}}, clock=lambda: 1_000_000)
        first = control.seed("operator", "first")
        second = control.stage("operator", "second", "admin")
        control.validate("operator", second, "admin")
        operation = control.request("operator", "restart", "admin", "restart", first, second)
        assert control.operation("operator", operation)["state"] == "requested"
        assert control.effective("operator")["active_revision"] == first
        effects = []

        def stop(component):
            effects.append(("stop", component))
            return True

        def prepare(component, revision, settings):
            effects.append(("prepare", revision))
            assert control.effective(component)["active_revision"] != revision
            def release():
                assert control.effective(component)["active_revision"] == revision
                with db.read() as read:
                    assert read.execute("SELECT outcome FROM audit ORDER BY id DESC").fetchone() == ("release_authorized",)
                effects.append(("release", revision))
            return release

        assert control.dispatch(stop, prepare)
        assert control.operation("operator", operation)["state"] == "applied"
        assert effects == [("stop", "operator"), ("prepare", second), ("release", second)]
        rollback = control.request("operator", "restart", "admin", "rollback", second, first)
        assert control.dispatch(stop, prepare)
        assert control.operation("operator", rollback)["state"] == "applied"
        assert control.effective("operator")["active_revision"] == first


def test_audit_expiry_is_independent_and_no_destination_can_be_configured(tmp_path):
    clock = [1_000_000]
    with closing(Database(tmp_path / "control.sqlite3", live=False, migrations=CONTROL_SCHEMA)) as db:
        retention = {"findings": 120, "evidence": 60, "audit": 2, "operational": 10}
        control = Control(db, {"operator": lambda settings, *, live: {"retention_seconds": retention}},
                          clock=lambda: clock[0])
        control.seed("operator", "first")
        assert len(control.audit(0, 10_000_000, 10)) == 1
        clock[0] += 2_000_000
        assert control.audit(0, 10_000_000, 10) == []
        control.cleanup()
        with db.read() as read:
            assert read.execute("SELECT COUNT(*) FROM audit").fetchone() == (0,)
    for settings in ("external_delivery: true", "external_delivery: {destination: invalid}"):
        with pytest.raises(ConfigError, match="external_delivery"):
            parse_settings(parse_yaml(settings), tmp_path, resolve=False)


def _tls_fixture(tmp_path, key):
    now = datetime.now(UTC)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
            .serial_number(x509.random_serial_number()).not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(hours=1))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
            .sign(key, hashes.SHA256()))
    cert_path = tmp_path / "cert.pem"
    key_path = tmp_path / "key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                          serialization.NoEncryption()))
    return cert_path, key_path


def test_real_https_host_activates_valid_revision_only_after_restart(tmp_path, monkeypatch):
    endpoint = os.environ.get("LOGSENSE_TEST_BOOTSTRAP")
    if not endpoint:
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to a dedicated local Kafka broker")
    topic = f"op-control-{uuid4().hex}"
    broker = AdminClient({"bootstrap.servers": endpoint, "log_level": 0})
    broker.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=10)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    cert, keyfile = _tls_fixture(tmp_path, key)
    (tmp_path / "issuer.pem").write_bytes(
        key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo))
    with closing(socket.create_server(("127.0.0.1", 0))) as sock:
        port = sock.getsockname()[1]
    settings = {
        "kafka": {"bootstrap_servers": endpoint.split(","), "input_topic": topic, "consumer_group": topic},
        "source_generation": "pilot", "disk_budget_bytes": 64 * 1024**2, "external_delivery": False,
        "retention_seconds": {"findings": 3600, "evidence": 120, "audit": 300, "operational": 240},
    }
    boot = tmp_path / "bootstrap.yaml"
    boot.write_text(yaml.safe_dump({
        "listen": {"host": "127.0.0.1", "port": port, "certificate": cert.name, "private_key": keyfile.name},
        "storage": {"projection_db": "findings.sqlite3", "control_db": "audit.sqlite3"},
        "identity": {"issuer": "https://issuer.example.test", "audience": "logsense", "policy_revision": "pilot",
                     "keys": {"pilot": "issuer.pem"},
                     "grants": [{"subject": "admin", "capabilities": ["probe.read", "status.read", "config.read",
                                                                      "config.write", "lifecycle.manage", "audit.read"]}]},
        "settings": settings,
    }), encoding="utf-8")
    seconds = int(time())
    token = jwt.encode({"iss": "https://issuer.example.test", "aud": "logsense", "sub": "admin",
                        "iat": seconds, "nbf": seconds, "exp": seconds + 600}, key, algorithm="RS256",
                       headers={"typ": "at+jwt", "kid": "pilot"})
    servers = []
    exits = []
    real_server = uvicorn.Server

    def capture(config):
        server = real_server(config)
        servers.append(server)
        return server

    def wait_for(check, seconds=15):
        end = monotonic() + seconds
        while monotonic() < end:
            if check():
                return
            assert thread.is_alive()
            sleep(0.1)
        pytest.fail("operator host did not reach the expected state")

    monkeypatch.setattr(uvicorn, "Server", capture)
    thread = Thread(target=lambda: exits.append(_supervise(load_bootstrap(boot))), daemon=True)
    thread.start()
    try:
        wait_for(lambda: servers and servers[0].started)
        with httpx.Client(base_url=f"https://localhost:{port}/v1", verify=ssl.create_default_context(cafile=str(cert)),
                          trust_env=False, headers={"Authorization": f"Bearer {token}"}, timeout=4) as client:
            wait_for(lambda: client.get("/health/ready").status_code == 200)
            first = client.get("/config/operator").json()["active_revision"]
            unapproved = {**settings, "kafka": {**settings["kafka"], "security": {"password": "omit-private-value"}}}
            response = client.post("/config/operator/revisions", json={"settings_yaml": yaml.safe_dump(unapproved)})
            assert response.status_code == 422 and "omit-private-value" not in response.text
            assert client.get("/config/operator").json()["active_revision"] == first
            settings["retention_seconds"]["evidence"] = 60
            response = client.post("/config/operator/revisions", json={"settings_yaml": yaml.safe_dump(settings)})
            assert response.status_code == 201
            second = response.json()["revision_id"]
            assert client.post(f"/config/operator/revisions/{second}/validate").status_code == 200
            assert client.get("/config/operator").json()["active_revision"] == first
            response = client.post("/lifecycle/operator/operations", headers={"Idempotency-Key": "change-retention"},
                                   json={"action": "restart", "expected_revision": first, "revision_id": second})
            assert response.status_code == 202
            operation = response.json()["operation_id"]
            wait_for(lambda: client.get(f"/lifecycle/operator/operations/{operation}").json()["state"] == "applied")
            wait_for(lambda: client.get("/health/ready").status_code == 200)
            effective = client.get("/config/operator").json()
            assert effective["active_revision"] == second
            assert effective["last_known_good_revision"] == first
            assert effective["settings"]["retention_seconds"]["evidence"] == 60
            outcomes = {r["outcome"] for r in client.get("/audit").json()["items"] if r["operation_id"] == operation}
            assert {"requested", "preparing", "release_authorized", "applied"} <= outcomes
    finally:
        if servers:
            servers[0].should_exit = True
        thread.join(12)
        broker.delete_topics([topic])[topic].result(timeout=10)
    assert exits == [0]


def test_reference_https_query_budget(tmp_path):
    if not os.environ.get("LOGSENSE_TEST_BOOTSTRAP"):
        pytest.skip("set LOGSENSE_TEST_BOOTSTRAP to run the reference acceptance suite")
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    cert, keyfile = _tls_fixture(tmp_path, key)
    issuer, audience = "https://issuer.example.test", "logsense"
    public = key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    grant = Grant(frozenset({"findings.read"}), frozenset({("main", "east")}), frozenset())
    access = Access(issuer, audience, {"benchmark": public}, {"reader": grant}, "benchmark")
    seconds = int(time())
    token = jwt.encode({"iss": issuer, "aud": audience, "sub": "reader", "iat": seconds, "nbf": seconds,
                        "exp": seconds + 600}, key, algorithm="RS256", headers={"typ": "at+jwt", "kid": "benchmark"})
    app = make_app(access)
    now = seconds * 1_000_000
    with closing(Database(tmp_path / "benchmark.sqlite3", migrations=PROJECTION_SCHEMA)) as db:
        with db.write() as write:
            write.executemany("INSERT INTO findings VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                (ident := f"{index:064x}", "main", ident, "cause", now - 60_000_000 + index, now,
                 now + 86_400_000_000, "east", "app", f"service-{index % 10}", None, "candidate_cause", "high",
                 "analyzed", None, "analyzed", "unknown",
                 '{"id":"%s","kind":"cause","type":"candidate_cause","status":"analyzed","time":"%s",'
                 '"scope":{"environment":"east"}}' % (ident, format_utc(now - 60_000_000 + index)))
                for index in range(10_000)
            ))
        add_findings_routes(app, ResultStore(db), clock=lambda: now)
        with closing(socket.create_server(("127.0.0.1", 0))) as sock:
            port = sock.getsockname()[1]
            config = uvicorn.Config(app, access_log=False, proxy_headers=False, ssl_certfile=str(cert), ssl_keyfile=str(keyfile))
            server = uvicorn.Server(config)
            worker = Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
            worker.start()
            timings = []
            try:
                timeout = monotonic() + 10
                while not server.started and worker.is_alive() and monotonic() < timeout:
                    sleep(0.03)
                assert server.started
                trust = ssl.create_default_context(cafile=str(cert))
                with httpx.Client(base_url=f"https://localhost:{port}/v1", verify=trust, trust_env=False,
                                  headers={"Authorization": f"Bearer {token}"}, timeout=4) as client:
                    cursors = []
                    details = []
                    for index in range(40):
                        start = perf_counter()
                        response = client.get("/findings", params={"environment": "east", "service": f"service-{index % 10}",
                                                                   "severity": "high", "limit": 50})
                        elapsed = perf_counter() - start
                        assert response.status_code == 200 and len((page := response.json())["items"]) == 50
                        assert int(page["items"][0]["id"], 16) % 10 == index % 10
                        timings.append(elapsed)
                        details.append(page["items"][0]["id"])
                        if index < 20:
                            cursors.append((page["next_cursor"], page["items"][-1]["id"]))
                    for cursor, last in cursors:
                        start = perf_counter()
                        response = client.get("/findings", params={"cursor": cursor})
                        elapsed = perf_counter() - start
                        assert response.status_code == 200 and len((page := response.json())["items"]) == 50
                        assert page["items"][0]["id"] < last
                        timings.append(elapsed)
                    for ident in details:
                        start = perf_counter()
                        response = client.get(f"/findings/{ident}")
                        elapsed = perf_counter() - start
                        assert response.status_code == 200 and response.json()["id"] == ident
                        timings.append(elapsed)
            finally:
                server.should_exit = True
                worker.join(10)
                assert not worker.is_alive()
    passed = sum(elapsed <= 2.0 for elapsed in timings)
    print(f"Reference: {platform.platform()} / {os.cpu_count()} logical CPUs / Python {platform.python_version()} "
          f"/ SQLite {sqlite3.sqlite_version}: {passed}/100 <=2s; p95={sorted(timings)[94]:.3f}s")
    assert passed >= 95
