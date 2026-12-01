from contextlib import closing

import pytest

from logsense_agent.config import ConfigError
from logsense_agent.operator.control import CONTROL_SCHEMA, Control, ControlError
from logsense_agent.operator.store import Database, StorageError


def _validate(settings, *, live):
    if settings not in {"approved first", "approved second", "startup error"}:
        raise ConfigError("setting: unsupported value")
    if settings == "startup error" and live:
        raise ConfigError("settings: dependency unavailable")
    return {"safe": True}


@pytest.fixture
def control(tmp_path):
    with closing(Database(tmp_path / "control.sqlite3", live=False, migrations=CONTROL_SCHEMA)) as db:
        yield Control(db, {"operator": _validate}, clock=lambda: 1_000_000)


def test_invalid_candidate_does_not_store_raw_value_or_replace_active_revision(control):
    first = control.seed("operator", "approved first")
    with pytest.raises(ControlError) as failure:
        control.stage("operator", "sensitive fixture text", "config-admin")
    assert failure.value.status == 422
    assert control.effective("operator")["active_revision"] == first
    with control.database.read() as read:
        assert read.execute("SELECT COUNT(*) FROM revisions").fetchone() == (1,)
        operation = read.execute("SELECT actor,action,target,outcome FROM audit ORDER BY id DESC").fetchone()
    assert operation == ("config-admin", "stage", "operator", "rejected")


def test_idempotency_stale_revision_and_audit_before_effect(control, monkeypatch):
    first = control.seed("operator", "approved first")
    second = control.stage("operator", "approved second", "config-admin")
    control.validate("operator", second, "config-admin")
    with pytest.raises(ControlError) as wrong:
        control.request("operator", "restart", "admin", "doc-key", "stale", second)
    assert wrong.value.status == 409
    operation = control.request("operator", "restart", "admin", "key", first, second)
    assert control.request("operator", "restart", "admin", "key", first, second) == operation
    applied = []

    def fail_audit(*args, **kwargs):
        raise StorageError("storage_unavailable")

    monkeypatch.setattr(control, "_audit", fail_audit)
    with pytest.raises(StorageError):
        control.dispatch(lambda component: applied.append("stop"),
                         lambda component, revision, settings: lambda: applied.append("release"))
    assert applied == []
    assert control.effective("operator")["active_revision"] == first


def test_unconfirmed_stop_and_failed_preflight_do_not_change_active_revision(control):
    first = control.seed("operator", "approved first")
    invalid = control.stage("operator", "startup error", "config-admin")
    control.validate("operator", invalid, "config-admin")
    candidate = control.request("operator", "restart", "admin", "preflight", first, invalid)
    def unexpected_stop(component):
        pytest.fail("failed preflight must not stop")
    def unexpected_prepare(component, revision, settings):
        pytest.fail("unconfirmed stop must not prepare")
    assert control.dispatch(unexpected_stop, unexpected_prepare)
    assert control.operation("operator", candidate)["state"] == "failed"
    assert control.effective("operator")["active_revision"] == first
    stopped = control.request("operator", "stop", "admin", "stop", first)
    assert control.dispatch(lambda component: False, unexpected_prepare)
    assert control.operation("operator", stopped)["reason"] == "stop_unconfirmed"
    assert control.operation("operator", stopped)["state"] == "failed"
