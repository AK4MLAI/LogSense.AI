import logging
import os
import re
import subprocess
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
from typing import Protocol
from uuid import uuid4

import simplejson

from ..config import ConfigError
from .intake import wall_clock
from .projection import format_utc
from .store import Database, StorageError, Transaction

CONTROL_SCHEMA = (
    "CREATE TABLE revisions (component TEXT NOT NULL, id TEXT NOT NULL, settings TEXT NOT NULL,"
    " validated INTEGER NOT NULL, safe TEXT NOT NULL, PRIMARY KEY(component,id))",
    "CREATE TABLE components (component TEXT PRIMARY KEY NOT NULL, current TEXT NOT NULL, previous TEXT,"
    " desired_running INTEGER NOT NULL DEFAULT 1)",
    "CREATE TABLE operations (id TEXT PRIMARY KEY NOT NULL, component TEXT NOT NULL, action TEXT NOT NULL,"
    " actor TEXT NOT NULL, expected TEXT, revision TEXT, state TEXT NOT NULL, reason TEXT, created INTEGER NOT NULL,"
    " finished INTEGER)",
    "CREATE INDEX operations_pending ON operations(state,created)",
    "CREATE TABLE idempotency (component TEXT NOT NULL, actor TEXT NOT NULL, key TEXT NOT NULL,"
    " signature TEXT NOT NULL, operation TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE,"
    " PRIMARY KEY(component,actor,key))",
    "CREATE TABLE audit (id INTEGER PRIMARY KEY, actor TEXT NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL,"
    " outcome TEXT NOT NULL, reason TEXT, observed INTEGER NOT NULL, request_id TEXT, operation TEXT, expires INTEGER NOT NULL)",
    "CREATE INDEX audit_order ON audit(observed DESC,id DESC)",
    "CREATE INDEX audit_expiry ON audit(expires)",
    "CREATE TABLE retention_epochs (effective INTEGER PRIMARY KEY, revision TEXT NOT NULL, policy TEXT NOT NULL)",
)
_KEY = re.compile(r"[A-Za-z0-9._-]{1,128}\Z")
_MAX_SETTINGS = 256 * 1024
_CONFLICT = "The operation conflicts with the current revision or lifecycle state."
_MISSING = "The requested managed component or revision was not found."
_SECOND = 1_000_000
_DAY = 86400 * _SECOND
_MIN_TIME = -62135596800 * _SECOND
_LOG = logging.getLogger(__name__)


class Validator(Protocol):
    def __call__(self, settings: str, *, live: bool) -> dict[str, object]: ...


class ControlError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        self.status = status
        self.code = code
        super().__init__(message)


@dataclass(frozen=True)
class Operation:
    id: str
    component: str
    action: str
    actor: str
    expected: str | None
    revision: str | None


def _wire(value: object) -> str:
    return simplejson.dumps(value, sort_keys=True, ensure_ascii=False, use_decimal=True, separators=(",", ":"))


class Control:
    def __init__(self, database: Database, validators: Mapping[str, Validator], *,
                 clock: Callable[[], int] = wall_clock) -> None:
        self.database = database
        self.validators = dict(validators)
        self.clock = clock

    def _audit(self, write: Transaction, actor: str | None, action: str, target: str, outcome: str, *,
               reason: str | None = None, request_id: str | None = None, operation: str | None = None) -> None:
        now = self.clock()
        policy = self._policy(write, now)
        write.execute("INSERT INTO audit (actor,action,target,outcome,reason,observed,request_id,operation,expires)"
                      " VALUES(?,?,?,?,?,?,?,?,?)", (actor or "unknown", action, target, outcome, reason, now,
                                                    request_id, operation, now + policy.get("audit", 86400) * _SECOND))

    @staticmethod
    def _policy(read: Transaction, at: int) -> dict[str, int]:
        row = read.execute("SELECT policy FROM retention_epochs WHERE effective<=? ORDER BY effective DESC LIMIT 1",
                           (at,)).fetchone()
        return simplejson.loads(row[0]) if row is not None else {}

    def retention(self, at: int) -> dict[str, int]:
        with self.database.read() as read:
            policy = self._policy(read, at)
        if not policy:
            if at >= self.clock() - 366 * _DAY:
                raise StorageError("incompatible_schema")
            _LOG.info("operator_retention_skip category=historical_policy_expired")
            return dict.fromkeys(("findings", "evidence", "audit", "operational"), 0)
        return policy

    @staticmethod
    def _epoch(write: Transaction, revision: str, settings: Mapping[str, object], when: int) -> None:
        policy = settings.get("retention_seconds")
        if isinstance(policy, dict):
            latest = write.execute("SELECT effective,policy FROM retention_epochs ORDER BY effective DESC LIMIT 1").fetchone()
            payload = _wire(policy)
            if latest is None or latest[1] != payload:
                effective = max(when, latest[0] + 1) if latest is not None else when
                write.execute("INSERT INTO retention_epochs VALUES(?,?,?)", (effective, revision, payload))

    def record(self, actor: str | None, action: str, component: str, outcome: str, *,
               reason: str | None = None, request_id: str | None = None) -> None:
        target = component if component in self.validators else "unmanaged"
        with self.database.write() as write:
            self._audit(write, actor, action, target, outcome, reason=reason, request_id=request_id)

    def _checked(self, component: str, settings: str, *, live: bool = False) -> dict[str, object]:
        if component not in self.validators:
            raise ControlError(404, "not_found", _MISSING)
        try:
            if not settings or len(settings.encode("utf-8")) > _MAX_SETTINGS:
                raise ConfigError("settings: size limit exceeded")
            return self.validators[component](settings, live=live)
        except ConfigError as error:
            raise ControlError(422, "invalid_configuration", str(error)) from None
        except UnicodeError:
            raise ControlError(422, "invalid_configuration", "Settings must be valid UTF-8.") from None

    @staticmethod
    def _revision(read: Transaction, component: str, revision: str) -> tuple[str, bool, str] | None:
        row = read.execute("SELECT settings,validated,safe FROM revisions WHERE component=? AND id=?",
                           (component, revision)).fetchone()
        return (row[0], bool(row[1]), row[2]) if row is not None else None

    @staticmethod
    def _current(read: Transaction, component: str) -> tuple[str | None, str | None]:
        row = read.execute("SELECT current,previous FROM components WHERE component=?", (component,)).fetchone()
        return (row[0], row[1]) if row is not None else (None, None)

    def seed(self, component: str, settings: str) -> str:
        safe = self._checked(component, settings)
        revision = sha256(settings.encode()).hexdigest()
        with self.database.write() as write:
            current, _ = self._current(write, component)
            if current is not None:
                return current
            write.execute("INSERT OR REPLACE INTO revisions VALUES(?,?,?,1,?)", (component, revision, settings, _wire(safe)))
            write.execute("INSERT INTO components(component,current,previous) VALUES(?,?,NULL)", (component, revision))
            if component == "operator":
                self._epoch(write, revision, safe, _MIN_TIME)
            self._audit(write, "deployment-service", "bootstrap", component, "applied")
            return revision

    def effective(self, component: str) -> dict[str, object]:
        if component not in self.validators:
            raise ControlError(404, "not_found", _MISSING)
        with self.database.read() as read:
            current, previous = self._current(read, component)
            revision = self._revision(read, component, current) if current else None
            pending = read.execute("SELECT id,state FROM operations WHERE component=?"
                                   " AND state IN ('requested','preparing','indeterminate') ORDER BY created DESC LIMIT 1",
                                   (component,)).fetchone()
        return {"active_revision": current, "last_known_good_revision": previous or current,
                "settings": simplejson.loads(revision[2]) if revision is not None else None,
                "pending": {"operation_id": pending[0], "state": pending[1]} if pending else None}

    def selected_settings(self, component: str) -> tuple[str, str] | None:
        with self.database.read() as read:
            current, _ = self._current(read, component)
            revision = self._revision(read, component, current) if current else None
            return (current, revision[0]) if current is not None and revision is not None else None

    def stage(self, component: str, settings: str, actor: str, *, request_id: str | None = None) -> str:
        try:
            safe = self._checked(component, settings)
        except ControlError as error:
            self.record(actor, "stage", component, "rejected", reason=error.code, request_id=request_id)
            raise
        revision = sha256(settings.encode()).hexdigest()
        with self.database.write() as write:
            write.execute("INSERT OR IGNORE INTO revisions VALUES(?,?,?,0,?)", (component, revision, settings, _wire(safe)))
            self._audit(write, actor, "stage", component, "accepted", request_id=request_id)
        return revision

    def validate(self, component: str, revision: str, actor: str, *, request_id: str | None = None) -> dict[str, object]:
        try:
            with self.database.read() as read:
                candidate = self._revision(read, component, revision)
            if candidate is None:
                raise ControlError(404, "not_found", _MISSING)
            safe = self._checked(component, candidate[0])
        except ControlError as error:
            self.record(actor, "validate", component, "rejected", reason=error.code, request_id=request_id)
            raise
        with self.database.write() as write:
            write.execute("UPDATE revisions SET validated=1,safe=? WHERE component=? AND id=?",
                          (_wire(safe), component, revision))
            self._audit(write, actor, "validate", component, "accepted", request_id=request_id)
        return {"revision_id": revision, "valid": True}

    def request(self, component: str, action: str, actor: str, key: str, expected: str | None,
                revision: str | None = None, *, request_id: str | None = None) -> str:
        try:
            if component not in self.validators:
                raise ControlError(404, "not_found", _MISSING)
            if not _KEY.fullmatch(key) or action not in ("start", "restart", "stop") or (action == "stop" and revision is not None):
                raise ControlError(400, "invalid_operation", "The requested lifecycle operation is invalid.")
            signature = _wire([action, expected, revision])
            with self.database.write() as write:
                saved = write.execute("SELECT signature,operation,finished FROM idempotency JOIN operations ON operations.id=operation"
                                      " WHERE idempotency.component=? AND idempotency.actor=? AND key=?",
                                      (component, actor, key)).fetchone()
                if saved is not None and saved[2] is not None:
                    policy = self._policy(write, saved[2])
                    threshold = saved[2] + min(86400, policy.get("operational", 86400)) * _SECOND
                    if threshold <= self.clock():
                        write.execute("DELETE FROM idempotency WHERE component=? AND actor=? AND key=?", (component, actor, key))
                        saved = None
                if saved is not None:
                    if saved[0] != signature:
                        raise ControlError(409, "conflict", _CONFLICT)
                    return saved[1]
                current, _ = self._current(write, component)
                pending = write.execute("SELECT 1 FROM operations WHERE component=? AND state IN ('requested','preparing','indeterminate')",
                                        (component,)).fetchone()
                if expected != current or pending is not None:
                    raise ControlError(409, "conflict", _CONFLICT)
                selected = (revision or current) if action != "stop" else None
                if action != "stop":
                    candidate = self._revision(write, component, selected) if selected else None
                    if candidate is None or not candidate[1]:
                        raise ControlError(409, "invalid_revision", "Select a validated revision before starting.")
                operation = uuid4().hex
                write.execute("INSERT INTO operations VALUES(?,?,?,?,?,?,'requested',NULL,?,NULL)",
                              (operation, component, action, actor, expected, selected, self.clock()))
                write.execute("INSERT INTO idempotency VALUES(?,?,?,?,?)", (component, actor, key, signature, operation))
                self._audit(write, actor, action, component, "requested", request_id=request_id, operation=operation)
                return operation
        except ControlError as error:
            self.record(actor, "lifecycle", component, "rejected", reason=error.code, request_id=request_id)
            raise

    def operation(self, component: str, operation: str) -> dict[str, object] | None:
        with self.database.read() as read:
            row = read.execute("SELECT action,state,reason,revision,created,finished FROM operations WHERE component=? AND id=?",
                               (component, operation)).fetchone()
        if row is None:
            return None
        action, state, reason, revision, at, finished = row
        return {"operation_id": operation, "action": action, "state": state, "reason": reason, "revision_id": revision,
                "requested_at": format_utc(at), "finished_at": format_utc(finished) if finished is not None else None}

    def _claim(self) -> Operation | None:
        with self.database.write() as write:
            row = write.execute("SELECT id,component,action,actor,expected,revision FROM operations WHERE state='requested'"
                                " ORDER BY created,id LIMIT 1").fetchone()
            if row is None:
                return None
            operation = Operation(*row)
            self._audit(write, operation.actor, operation.action, operation.component, "preparing", operation=operation.id)
            write.execute("UPDATE operations SET state='preparing' WHERE id=?", (operation.id,))
            return operation

    def _finish(self, op: Operation, state: str, reason: str | None = None) -> None:
        with self.database.write() as write:
            if state == "release_authorized" and op.revision is not None:
                current, previous = self._current(write, op.component)
                if current != op.expected:
                    raise ControlError(409, "conflict", _CONFLICT)
                write.execute("UPDATE components SET current=?,previous=? WHERE component=?",
                              (op.revision, current if current != op.revision else previous, op.component))
                if op.component == "operator":
                    candidate = self._revision(write, op.component, op.revision)
                    if candidate is not None:
                        self._epoch(write, op.revision, simplejson.loads(candidate[2]), self.clock())
            self._audit(write, op.actor, op.action, op.component, state, reason=reason, operation=op.id)
            if state != "release_authorized":
                write.execute("UPDATE operations SET state=?,reason=?,finished=? WHERE id=?",
                              (state, reason, self.clock(), op.id))
            if state == "applied":
                write.execute("UPDATE components SET desired_running=? WHERE component=?",
                              (int(op.action != "stop"), op.component))

    def dispatch(self, stop: Callable[[str], bool],
                 prepare: Callable[[str, str, str], Callable[[], None]]) -> bool:
        op = self._claim()
        if op is None:
            return False
        release = None
        try:
            if op.revision is not None:
                with self.database.read() as read:
                    revision = self._revision(read, op.component, op.revision)
                if revision is None or not revision[1] or sha256(revision[0].encode()).hexdigest() != op.revision:
                    raise ControlError(409, "invalid_revision", "The selected revision is not valid.")
                self._checked(op.component, revision[0], live=True)
            if op.action in ("stop", "restart") and not stop(op.component):
                raise ControlError(503, "stop_unconfirmed", "The prior worker did not confirm a controlled stop.")
            if op.revision is not None and revision is not None:
                release = prepare(op.component, op.revision, revision[0])
        except ControlError as error:
            self._finish(op, "failed", error.code)
            return True
        if release is not None:
            self._finish(op, "release_authorized")
            try:
                release()
            except ControlError as error:
                self._finish(op, "indeterminate", error.code)
                return True
        self._finish(op, "applied")
        return True

    def reconcile_startup(self) -> None:
        with self.database.write() as write:
            rows = write.execute("SELECT id,component,action,actor FROM operations WHERE state IN ('requested','preparing')")
            for operation, component, action, actor in rows:
                self._audit(write, actor, action, component, "indeterminate", reason="host_restarted", operation=operation)
                write.execute("UPDATE operations SET state='indeterminate',reason='host_restarted',finished=? WHERE id=?",
                              (self.clock(), operation))

    def has_indeterminate(self, component: str) -> bool:
        with self.database.read() as read:
            return read.execute("SELECT 1 FROM operations WHERE component=? AND state='indeterminate' LIMIT 1",
                                (component,)).fetchone() is not None

    def may_start(self, component: str) -> bool:
        if self.has_indeterminate(component):
            return False
        with self.database.read() as read:
            row = read.execute("SELECT desired_running FROM components WHERE component=?", (component,)).fetchone()
            return row is None or bool(row[0])

    def audit(self, start: int, end: int, limit: int,
              after: tuple[int, int] | None = None) -> list[tuple[tuple[int, int], dict[str, object]]]:
        where = "observed>=? AND observed<? AND expires>?"
        params = [start, end, self.clock()]
        if after is not None:
            where += " AND (observed,id)<(?,?)"
            params.extend(after)
        with self.database.read() as read:
            rows = read.execute("SELECT id,actor,action,target,outcome,reason,observed,request_id,operation FROM audit WHERE "
                                + where + " ORDER BY observed DESC,id DESC LIMIT ?", (*params, limit))
            return [((at, ident), {"actor": actor, "action": action, "target": target, "outcome": outcome,
                                   "reason": reason, "timestamp": format_utc(at), "request_id": request, "operation_id": op})
                    for ident, actor, action, target, outcome, reason, at, request, op in rows]

    def cleanup(self) -> None:
        now = self.clock()
        with self.database.write() as write:
            write.execute("DELETE FROM audit WHERE id IN (SELECT id FROM audit WHERE expires<=? ORDER BY expires LIMIT 50)", (now,))
            rows = write.execute("SELECT id,finished FROM operations WHERE state IN ('applied','failed')"
                                 " AND finished IS NOT NULL AND finished<=? ORDER BY finished LIMIT 75", (now,)).fetchall()
            for operation, finished in rows:
                retention = self._policy(write, finished).get("operational", 86400)
                if finished + retention * _SECOND <= now:
                    write.execute("DELETE FROM operations WHERE id=?", (operation,))
                elif finished + min(86400, retention) * _SECOND <= now:
                    write.execute("DELETE FROM idempotency WHERE operation=?", (operation,))
            floor = now - 366 * _DAY
            write.execute("DELETE FROM retention_epochs WHERE effective IN (SELECT effective FROM retention_epochs"
                          " WHERE effective<(SELECT MAX(effective) FROM retention_epochs WHERE effective<=?)"
                          " ORDER BY effective LIMIT 25)", (floor,))


class ManagedRootCause:
    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.gate = directory / "managed-root-cause"
        self.report = self.gate / "report.json"

    def prepare(self, revision: str, settings: str) -> Callable[[], None]:
        lease = self.gate / "lease"
        try:
            self.gate.mkdir(exist_ok=True)
            lease.touch(exist_ok=False)
        except OSError:
            raise ControlError(503, "supervisor_unavailable", "The managed worker lease is unavailable.") from None
        try:
            for name in ("ready", "release", "stop", "stopped"):
                (self.gate / name).unlink(missing_ok=True)
            stage_settings = self.directory / ".managed-root-cause.yaml"
            stage_settings.write_text(settings, encoding="utf-8")
            options = {"creationflags": subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {
                "start_new_session": True,
            }
            child = subprocess.Popen(
                [sys.executable, "-m", "logsense_agent.root_cause.cli", "run", "--config", str(stage_settings),
                 "--operator-gate", str(self.gate), "--operator-report", str(self.report), "--operator-revision", revision],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, **options,
            )
        except OSError:
            try:
                lease.unlink(missing_ok=True)
            except OSError:
                raise ControlError(503, "supervisor_unavailable", "The managed worker lease requires reconciliation.") from None
            raise ControlError(503, "managed_launch_failed", "The managed worker could not start.") from None

        until = monotonic() + 8
        while monotonic() < until and child.poll() is None:
            if (self.gate / "ready").is_file() and lease.is_file():
                break
            sleep(0.05)
        else:
            raise ControlError(503, "prepare_unconfirmed", "The managed worker did not confirm preparation.")

        def release() -> None:
            try:
                if child.poll() is not None or not lease.is_file():
                    raise OSError
                (self.gate / "release").touch(exist_ok=False)
            except OSError:
                raise ControlError(503, "release_unconfirmed", "The managed worker release was not confirmed.") from None

        return release

    def stop(self) -> bool:
        lease = self.gate / "lease"
        if not lease.is_file():
            return True
        try:
            (self.gate / "stop").touch()
            deadline = monotonic() + 10
            while lease.is_file() and monotonic() < deadline:
                sleep(0.05)
            return not lease.is_file() and (self.gate / "stopped").read_text(encoding="ascii").strip() == "0"
        except OSError:
            return False
