import asyncio
import re
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from time import time
from uuid import NAMESPACE_URL, uuid5

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException, Request
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict

from logsense_agent.operator.access import Access, AccessError, Grant
from logsense_agent.operator.api import make_app, operator_route


ISSUER = "https://issuer.example.test"
AUDIENCE = "logsense-operator"
LIMIT = 256 * 1024
NO_GRANT = Grant(frozenset(), frozenset(), frozenset())
STATUS_GRANT = Grant(
    frozenset({"status.read"}),
    frozenset({("source-one", "production")}),
    frozenset(),
)


class SampleBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    value: int


@pytest.fixture(scope="module")
def signing_keys():
    return {
        kid: rsa.generate_private_key(public_exponent=65537, key_size=2048)
        for kid in ("current", "previous", "unpinned")
    }


@pytest.fixture
def access(signing_keys):
    return Access(
        issuer=ISSUER,
        audience=AUDIENCE,
        keys={
            kid: signing_keys[kid].public_key().public_bytes(
                serialization.Encoding.PEM,
                serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            for kid in ("current", "previous")
        },
        grants={
            "status": STATUS_GRANT,
            "writer": Grant(frozenset({"config.write"}), frozenset(), frozenset()),
            "unclassified": Grant(
                frozenset({"findings.read"}),
                frozenset({("source-one", None)}),
                frozenset({"approved_fact"}),
            ),
            "blocked": NO_GRANT,
        },
        policy_revision="test-policy",
    )


@pytest.fixture
def sign(signing_keys):
    def sign_token(*, claims=None, headers=None, signed_by="current", omit=None):
        now = int(time())
        payload = {
            "iss": ISSUER,
            "aud": AUDIENCE,
            "sub": "status",
            "iat": now,
            "nbf": now,
            "exp": now + 600,
        }
        payload.update(claims or {})
        if omit is not None:
            del payload[omit]
        return "Bearer " + jwt.encode(
            payload,
            signing_keys[signed_by],
            algorithm="RS256",
            headers={"typ": "at+jwt", "kid": signed_by, **(headers or {})},
        )

    return sign_token


def assert_error(response, status, code):
    assert response.status_code == status
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    assert body["error"]["code"] == code
    assert body["error"]["message"]
    assert re.fullmatch(r"[a-f0-9]{32}", body["request_id"])
    assert response.headers["x-request-id"] == body["request_id"]
    return body["request_id"]


def test_findings_routes_bind_cursor_scope_filters_and_show_safe_evidence(access, sign, tmp_path):
    from logsense_agent.operator.api import add_findings_routes
    from logsense_agent.operator.projection import project, utc_micros
    from logsense_agent.operator.store import Database, PROJECTION_SCHEMA, ResultStore

    access = Access(access.issuer, access.audience, access.keys,
                    {"status": Grant(frozenset({"findings.read"}), frozenset({("main", "east")}),
                                     frozenset({"semantic.event_type"}))}, access.policy_revision)
    fixture = Path(__file__).parents[1] / "fixtures" / "operator" / "final-stream.ndjson"
    now = utc_micros("2026-12-01T10:01:00Z")
    auth = {"Authorization": sign()}
    with closing(Database(tmp_path / "projection.db", live=False, migrations=PROJECTION_SCHEMA)) as db:
        store = ResultStore(db)
        store.baseline("main", 0, 0)
        retention = dict.fromkeys(("findings", "evidence", "audit", "operational"), 3600)
        for offset, line in enumerate(fixture.read_bytes().splitlines()):
            store.finalize("main", 0, offset, project(line, "main", now), now, retention)
        app = make_app(access)
        add_findings_routes(app, store, clock=lambda: now)
        with TestClient(app) as client:
            page = client.get("/v1/findings?limit=1&environment=east", headers=auth).json()
            assert len(page["items"]) == 1
            cursor = page["next_cursor"]
            second = client.get("/v1/findings", params={"cursor": cursor}, headers=auth).json()
            assert second["items"][0]["id"] != page["items"][0]["id"]
            assert client.get("/v1/findings", params={"cursor": cursor, "environment": "west"},
                              headers=auth).status_code == 400
            assert client.get("/v1/findings?limit=201", headers=auth).status_code == 400
            assert client.get("/v1/findings?query=raw", headers=auth).status_code == 400
            record = client.get("/v1/findings?type=candidate_cause&environment=east", headers=auth).json()["items"][0]
            detail = client.get(f"/v1/findings/{record['id']}", headers=auth).json()
            assert detail["qualified"] is True
            link = detail["evidence_links"][0]["link"]
            evidence = client.get(f"/v1/findings/{record['id']}/evidence/{link}", headers=auth).json()
            assert evidence["availability"] == "available"
            assert "omit-this-" not in str(evidence)


def test_paged_review_of_one_thousand_authorized_occurrences(access, sign, tmp_path):
    from logsense_agent.operator.api import add_findings_routes
    from logsense_agent.operator.projection import project, utc_micros
    from logsense_agent.operator.store import Database, PROJECTION_SCHEMA, ResultStore

    fixture = Path(__file__).parents[1] / "fixtures" / "operator" / "final-stream.ndjson"
    records = fixture.read_bytes().splitlines()
    now = utc_micros("2026-12-01T10:01:00Z")
    grant = Grant(frozenset({"findings.read"}), frozenset({("main", "east")}), frozenset({"semantic.event_type"}))
    access = Access(access.issuer, access.audience, access.keys, {"status": grant}, access.policy_revision)
    auth = {"Authorization": sign()}
    with closing(Database(tmp_path / "volume.db", live=False, migrations=PROJECTION_SCHEMA)) as db:
        store = ResultStore(db)
        store.baseline("main", 0, 0)
        retention = dict.fromkeys(("findings", "evidence", "audit", "operational"), 3600)
        offset = 0
        for group in range(143):
            batch = records if group < 142 else records[:2]
            for record in batch:
                body = re.sub(rb"19402b65-0e61-46af-b4aa-3d3cc0a0000[1-5]",
                              lambda match: str(uuid5(NAMESPACE_URL, f"{group}:{match[0]!r}")).encode(), record)
                body = re.sub(rb"pf-[ab]{64}", lambda match: b"pf-" + sha256(
                    f"{group}:{match[0]!r}".encode()).hexdigest().encode(), body)
                store.finalize("main", 0, offset, project(body, "main", now), now, retention)
                offset += 1
        app = make_app(access)
        add_findings_routes(app, store, clock=lambda: now)
        all_ids = set()
        observed_types = set()
        with TestClient(app) as client:
            params = {"limit": 73}
            while True:
                response = client.get("/v1/findings", params=params, headers=auth)
                assert response.status_code == 200
                page = response.json()
                for item in page["items"]:
                    assert item["scope"]["environment"] == "east"
                    assert item["id"] not in all_ids
                    all_ids.add(item["id"])
                    observed_types.add(item["type"])
                if page["next_cursor"] is None:
                    break
                params = {"cursor": page["next_cursor"]}
        assert len(all_ids) == 1_000
        assert observed_types == {"candidate_cause", "correlation", "first_seen", "frequency_increase",
                                  "recovery_assessment"}


def test_operator_status_and_probe_require_distinct_grants(access, sign):
    from logsense_agent.operator.api import add_status_routes

    grants = {**access.grants, "probe": Grant(frozenset({"probe.read"}), frozenset(), frozenset())}
    app = make_app(Access(access.issuer, access.audience, access.keys, grants, access.policy_revision))
    snapshot = {"live": True, "ready": False, "activity": "starting"}
    add_status_routes(app, lambda: snapshot)
    probe = {"Authorization": sign(claims={"sub": "probe"})}
    status = {"Authorization": sign()}
    with TestClient(app) as client:
        assert client.get("/v1/health/live", headers=probe).json() == {"live": True}
        assert_error(client.get("/v1/health/ready", headers=probe), 503, "not_ready")
        assert_error(client.get("/v1/status", headers=probe), 403, "forbidden")
        assert_error(client.get("/v1/health/ready", headers=status), 403, "forbidden")
        assert client.get("/v1/status", headers=status).json()["activity"] == "starting"
        snapshot["ready"] = True
        assert client.get("/v1/health/ready", headers=probe).json() == {"ready": True}


def test_admin_routes_separate_grants_and_audit_direct_denials(access, sign, tmp_path):
    from logsense_agent.operator.api import add_control_routes
    from logsense_agent.operator.control import CONTROL_SCHEMA, Control
    from logsense_agent.operator.store import Database

    capabilities = frozenset({"lifecycle.manage", "config.read", "config.write", "audit.read"})
    grants = {**access.grants, "admin": Grant(capabilities, frozenset(), frozenset())}
    app = make_app(Access(access.issuer, access.audience, access.keys, grants, access.policy_revision))
    with closing(Database(tmp_path / "audit.db", live=False, migrations=CONTROL_SCHEMA)) as db:
        control = Control(db, {"operator": lambda candidate, *, live: {"setting": "safe"}})
        first = control.seed("operator", "approved")
        add_control_routes(app, control)
        admin = {"Authorization": sign(claims={"sub": "admin"})}
        with TestClient(app) as client:
            url = "/v1/config/operator/revisions"
            assert_error(client.post(url, json={"settings_yaml": "approved"}), 401, "unauthorized")
            assert_error(client.post(url, json={"settings_yaml": "approved"}, headers={"Authorization": sign()}),
                         403, "forbidden")
            response = client.post(url, json={"settings_yaml": "new approved"}, headers=admin)
            assert response.status_code == 201
            revision = response.json()["revision_id"]
            assert client.post(f"{url}/{revision}/validate", headers=admin).json()["valid"] is True
            result = client.post("/v1/lifecycle/operator/operations",
                                 json={"action": "restart", "revision_id": revision, "expected_revision": first},
                                 headers={**admin, "Idempotency-Key": "change-1"})
            assert result.status_code == 202
            assert client.get("/v1/config/operator", headers=admin).json()["active_revision"] == first
            assert_error(client.get("/v1/audit", headers={"Authorization": sign()}), 403, "forbidden")
            audit = client.get("/v1/audit", headers=admin).json()["items"]
            assert any(row["actor"] == "unknown" and row["outcome"] == "rejected" for row in audit)
            assert any(row["actor"].endswith("|status") and row["outcome"] == "rejected" for row in audit)
            assert "new approved" not in repr(audit)


def test_pinned_rotation_and_exact_local_grants(access, sign):
    principal = access.authenticate(
        sign(signed_by="previous", claims={"roles": ["lifecycle.manage"], "aud": [AUDIENCE]})
    )
    assert (principal.issuer, principal.subject, principal.grant) == (ISSUER, "status", STATUS_GRANT)
    assert principal.grant.allows_scope("source-one", "production")
    assert not principal.grant.allows_scope("source-one", None)
    assert not principal.grant.evidence_fields
    unclassified = access.authenticate(sign(claims={"sub": "unclassified"})).grant
    assert unclassified.allows_scope("source-one", None)
    assert not unclassified.allows_scope("source-one", "production")
    assert not unclassified.allows_scope("source-two", None)
    assert unclassified.evidence_fields == frozenset({"approved_fact"})


@pytest.mark.parametrize(
    "options",
    [
        {"headers": {"typ": "JWT"}},
        {"headers": {"kid": "not-configured"}},
        {"signed_by": "unpinned", "headers": {"kid": "current"}},
        {"headers": {"jku": "https://keys.example.test/jwks"}},
        {"headers": {"jwk": {"kty": "RSA"}}},
        {"headers": {"x5c": ["untrusted-certificate"]}},
        {"claims": {"iss": "https://untrusted.example.test"}},
        {"claims": {"aud": "other-service"}},
        {"claims": {"sub": " "}},
        {"claims": {"iat": [], "exp": {}}},
        {"claims": {"iat": True}},
        *({"omit": claim} for claim in ("iss", "aud", "sub", "iat", "nbf", "exp")),
    ],
)
def test_bad_token_fails_with_one_safe_authentication_error(access, sign, options):
    with pytest.raises(AccessError) as error:
        access.authenticate(sign(**options))
    assert (error.value.status_code, error.value.code) == (401, "unauthorized")
    assert ISSUER not in str(error.value)


def test_only_rs256_is_accepted(access, sign):
    token = jwt.encode(
        {"iss": ISSUER, "aud": AUDIENCE, "sub": "status"},
        key="",
        algorithm="none",
        headers={"typ": "at+jwt", "kid": "current"},
    )
    with pytest.raises(AccessError) as error:
        access.authenticate("Bearer " + token)
    assert error.value.status_code == 401
    with pytest.raises(AccessError):
        access.authenticate(sign().replace("Bearer ", "Basic ", 1))


def test_time_limits_enforce_lifetime_and_clock_skew(access, sign, monkeypatch):
    now = int(time())
    monkeypatch.setattr("logsense_agent.operator.access.time", lambda: now)

    def authorization(iat, nbf, exp):
        return sign(claims={"iat": now + iat, "nbf": now + nbf, "exp": now + exp})

    for times in ((30, 30, 930), (-929, -929, -29)):
        assert access.authenticate(authorization(*times)).subject == "status"
    for times in ((31, 0, 100), (0, 31, 100), (-930, -930, -30), (0, 0, 901), (0, 0, 0)):
        with pytest.raises(AccessError) as error:
            access.authenticate(authorization(*times))
        assert error.value.status_code == 401


@pytest.fixture
def application(access):
    app = make_app(access)

    @operator_route(app, "/sample-status", methods=("GET",), capability="status.read")
    async def sample_status(request: Request, count: int = 1):
        return {
            "subject": request.state.principal.subject,
            "count": count,
            "credentials_forwarded": any(
                name in request.headers
                for name in ("authorization", "x-forwarded-user", "x-forwarded-authorization")
            ),
        }

    @operator_route(app, "/sample-write", methods=("POST",), capability="config.write")
    async def sample_write(request: Request):
        return {"bytes": len(await request.body())}

    @operator_route(app, "/sample-validate", methods=("POST",), capability="config.write")
    async def sample_validate(body: SampleBody):
        return {"value": body.value}

    @operator_route(app, "/sample-lifecycle", methods=("POST",), capability="lifecycle.manage")
    async def sample_lifecycle():
        return {"should_not_run": True}

    @operator_route(app, "/sample-failure", methods=("GET",), capability="status.read")
    async def sample_failure():
        raise HTTPException(409, detail="private-exception-detail", headers={"X-Secret": "private"})

    @operator_route(app, "/sample-crash", methods=("GET",), capability="status.read")
    async def sample_crash():
        raise RuntimeError("private-crash-detail")

    @app.get("/v1/forgot-capability")
    async def accidentally_unprotected():
        return {"should_not_run": True}

    return app


def test_http_requires_one_bearer_and_never_uses_forwarded_identity(application, sign, caplog):
    client = TestClient(application)
    auth = sign()
    token = auth.split()[1]
    headers = {
        "X-Forwarded-User": "status",
        "X-Forwarded-Authorization": auth,
        "X-Request-ID": "caller-correlation",
    }
    response = client.get("/v1/sample-status", headers=headers, params={"access_token": token})
    first_id = assert_error(response, 401, "unauthorized")
    assert response.headers["www-authenticate"] == "Bearer"
    assert token not in response.text and token not in caplog.text
    assert "caller-correlation" not in response.text

    response = client.post("/v1/sample-write", json={"authorization": auth})
    second_id = assert_error(response, 401, "unauthorized")
    assert second_id != first_id
    assert_error(
        client.get("/v1/sample-status", headers=[("Authorization", auth), ("Authorization", auth)]),
        401,
        "unauthorized",
    )
    response = client.get("/v1/sample-status", headers={"Authorization": auth, **headers})
    assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
    assert response.json() == {"subject": "status", "count": 1, "credentials_forwarded": False}


def test_http_checks_route_capabilities_not_role_claims(application, sign):
    client = TestClient(application)
    writer = {"Authorization": sign(claims={"sub": "writer", "roles": ["lifecycle.manage"]})}
    assert_error(client.post("/v1/sample-lifecycle", headers=writer), 403, "forbidden")
    assert_error(client.get("/v1/sample-status", headers=writer), 403, "forbidden")
    for subject in ("blocked", "unprovisioned"):
        headers = {"Authorization": sign(claims={"sub": subject, "capabilities": ["status.read"]})}
        response = client.get("/v1/sample-status", headers=headers)
        assert_error(response, 403, "forbidden")
        assert "www-authenticate" not in response.headers


def test_http_sanitizes_errors_and_disables_framework_metadata(application, sign, access, caplog):
    client = TestClient(application)
    headers = {"Authorization": sign()}
    for path in ("/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect", "/v1/forgot-capability"):
        assert_error(client.get(path), 404, "not_found")
    assert_error(TestClient(make_app(access)).get("/v1/health/live"), 404, "not_found")
    assert_error(client.post("/v1/sample-status"), 405, "method_not_allowed")
    assert_error(client.get("/v1/sample-status/", params={"private": "query"}), 404, "not_found")

    invalid = client.get("/v1/sample-status", params={"count": "private-query"}, headers=headers)
    assert_error(invalid, 400, "invalid_request")
    writer = {"Authorization": sign(claims={"sub": "writer"})}
    invalid_body = client.post(
        "/v1/sample-validate", json={"private-field": "private-body"}, headers=writer
    )
    assert_error(invalid_body, 422, "validation_error")
    conflict = client.get("/v1/sample-failure", headers=headers)
    assert_error(conflict, 409, "conflict")
    assert "x-secret" not in conflict.headers
    crash = client.get("/v1/sample-crash", headers=headers)
    assert_error(crash, 500, "internal_error")
    for response in (invalid, invalid_body, conflict, crash):
        assert "private" not in response.text
    assert "private" not in caplog.text


def test_http_enforces_json_and_body_limit_even_when_streamed(application, sign):
    client = TestClient(application)
    headers = {"Authorization": sign(claims={"sub": "writer"}), "Content-Type": "application/json"}
    boundary = b'"' + b"x" * (LIMIT - 2) + b'"'
    assert client.post("/v1/sample-write", headers=headers, content=boundary).json() == {"bytes": LIMIT}
    assert_error(
        client.post("/v1/sample-write", headers=headers, content=boundary + b" "),
        413,
        "body_too_large",
    )

    async def streamed():
        yield boundary[: LIMIT // 2]
        yield boundary[LIMIT // 2 :]
        yield b" "

    async def send_streamed():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application), base_url="http://operator.test"
        ) as async_client:
            response = await async_client.post("/v1/sample-write", headers=headers, content=streamed())
            assert "content-length" not in response.request.headers
            assert_error(response, 413, "body_too_large")

    asyncio.run(send_streamed())
    assert_error(
        client.post("/v1/sample-write", headers={**headers, "Content-Type": "text/plain"}, content=b"x"),
        415,
        "unsupported_media_type",
    )
    assert_error(
        client.post("/v1/sample-write", headers=headers, content='"ü"'.encode("utf-16")),
        400,
        "invalid_request",
    )
    del headers["Content-Type"]
    assert_error(
        client.post("/v1/sample-write", headers=headers, content=b"{}"),
        415,
        "unsupported_media_type",
    )
    assert client.post("/v1/sample-write", headers=headers).json() == {"bytes": 0}


def test_concurrency_rejects_without_waiting_and_releases_admission(access, sign):
    async def exercise():
        entered = asyncio.Event()
        release = asyncio.Event()
        app = make_app(access, max_concurrent=1)

        @operator_route(app, "/sample-hold", methods=("GET",), capability="status.read")
        async def hold():
            entered.set()
            await release.wait()
            return {"done": True}

        headers = {"Authorization": sign()}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://operator.test"
        ) as client:
            first = asyncio.create_task(client.get("/v1/sample-hold", headers=headers))
            try:
                await asyncio.wait_for(entered.wait(), timeout=1)
                response = await asyncio.wait_for(client.get("/v1/sample-hold", headers=headers), timeout=1)
                assert_error(response, 429, "too_many_requests")
                assert not first.done()
            finally:
                release.set()
                await first
            assert first.result().json() == {"done": True}
            assert (await client.get("/v1/sample-hold", headers=headers)).status_code == 200

    asyncio.run(exercise())
