"""Local SQLite transaction primitives shared by the projection and control journals."""

from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from hashlib import sha256
import logging
import os
from pathlib import Path
import sqlite3
import stat
import sys
from threading import BoundedSemaphore, Lock, get_ident
from time import monotonic
from weakref import WeakSet

import simplejson

from .access import Grant
from .projection import Projection, format_utc, pattern_key


_ERRORS = {
    "incompatible_journal": "The storage journal mode is not supported.",
    "incompatible_schema": "The storage schema version is not supported.",
    "invalid_storage_path": "Storage requires an approved local database file.",
    "query_deadline": "The storage work deadline expired.",
    "storage_busy": "Storage is busy.",
    "storage_closed": "Storage is closed.",
    "storage_configuration": "The storage configuration is invalid.",
    "storage_read_only": "The storage transaction is read-only.",
    "storage_unavailable": "Storage is unavailable.",
    "unsupported_sqlite": "Live storage requires a patched SQLite runtime.",
    "disk_budget_exceeded": "The storage disk budget was reached.",
}
_OWNERS: set[str] = set()
_OWNERS_LOCK = Lock()
_SIDECARS = ("-journal", "-wal", "-shm")
_READ_PRAGMAS = {
    "foreign_keys", "journal_mode", "query_only", "schema_version",
    "synchronous", "user_version", "wal_autocheckpoint",
}
_INSPECTION_PRAGMAS = {"foreign_key_list", "index_info", "index_list", "table_info", "table_xinfo"}
_LOCAL_LINUX_FILESYSTEMS = {"btrfs", "ext2", "ext3", "ext4", "f2fs", "ntfs3", "tmpfs", "xfs", "zfs"}
_Parameters = Sequence[object] | dict[str, object]
_LOG = logging.getLogger(__name__)

FILTERS = frozenset({"application", "service", "component", "environment", "type", "severity",
                     "status", "correlation_group", "root_cause_status", "recovery_status"})
_SUMMARY = frozenset({"id", "kind", "type", "time", "window", "scope", "status", "severity",
                      "root_cause_status", "recovery_status"})
PROJECTION_SCHEMA = (
    "CREATE TABLE position (source TEXT NOT NULL, partition INTEGER NOT NULL, next INTEGER NOT NULL,"
    " disposition TEXT NOT NULL, PRIMARY KEY (source, partition))",
    "CREATE TABLE gaps (source TEXT NOT NULL, partition INTEGER NOT NULL, first INTEGER NOT NULL,"
    " last INTEGER NOT NULL, reason TEXT NOT NULL, observed INTEGER NOT NULL, expires INTEGER NOT NULL,"
    " PRIMARY KEY(source,partition,first,last))",
    "CREATE TABLE events (source TEXT NOT NULL, event TEXT NOT NULL, environment TEXT NOT NULL,"
    " anchor INTEGER NOT NULL, expires INTEGER NOT NULL, fields TEXT, PRIMARY KEY(source,event))",
    "CREATE TABLE findings (id TEXT PRIMARY KEY NOT NULL, source TEXT NOT NULL, carrier TEXT NOT NULL,"
    " kind TEXT NOT NULL, time INTEGER NOT NULL, anchor INTEGER NOT NULL, expires INTEGER NOT NULL,"
    " environment TEXT NOT NULL, application TEXT, service TEXT, component TEXT, type TEXT NOT NULL,"
    " severity TEXT, status TEXT, correlation_group TEXT, root_cause_status TEXT, recovery_status TEXT,"
    " detail TEXT NOT NULL)",
    "CREATE INDEX findings_order ON findings(source, environment, time DESC, id DESC)",
    "CREATE INDEX findings_types ON findings(source, environment, type, time DESC, id DESC)",
    "CREATE INDEX findings_expiry ON findings(expires)",
    "CREATE INDEX events_expiry ON events(expires)",
    "CREATE INDEX gaps_expiry ON gaps(expires)",
    "CREATE TABLE operational (id INTEGER PRIMARY KEY, operation TEXT NOT NULL, category TEXT NOT NULL,"
    " observed INTEGER NOT NULL, expires INTEGER NOT NULL)",
    "CREATE INDEX operational_expiry ON operational(expires)",
    "CREATE TABLE evidence_links (id TEXT NOT NULL, finding TEXT NOT NULL REFERENCES findings(id) ON DELETE CASCADE,"
    " ordinal INTEGER NOT NULL, event TEXT NOT NULL, field TEXT, role TEXT NOT NULL, pattern_ref TEXT,"
    " PRIMARY KEY(finding,id))",
    "CREATE INDEX evidence_links_order ON evidence_links(finding,ordinal)",
    "CREATE INDEX evidence_links_event ON evidence_links(event)",
    "CREATE TABLE pattern_carriers(finding TEXT NOT NULL REFERENCES findings(id) ON DELETE CASCADE,"
    " carrier TEXT NOT NULL, PRIMARY KEY(finding,carrier))",
)


class StorageError(RuntimeError):
    """A fixed diagnostic safe to report without SQL, paths, or native error text."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(_ERRORS[code])


def _sqlite_error(error: sqlite3.Error, *, readonly: bool = False) -> StorageError:
    code = getattr(error, "sqlite_errorcode", 0) & 0xFF
    if code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
        return StorageError("storage_busy")
    if code == sqlite3.SQLITE_INTERRUPT:
        return StorageError("query_deadline")
    if code == sqlite3.SQLITE_READONLY or (readonly and code == sqlite3.SQLITE_AUTH):
        return StorageError("storage_read_only")
    return StorageError("storage_unavailable")


def _supports_live_wal(version: tuple[int, ...]) -> bool:
    return (3, 50, 7) <= version < (3, 51) or version >= (3, 51, 3)


def _local_volume(directory: Path, *, live: bool) -> bool:
    if os.name == "nt":
        from ctypes import windll

        return windll.kernel32.GetDriveTypeW(directory.anchor) == 3  # DRIVE_FIXED
    if sys.platform == "linux":
        # Match the containing mount, not the root filesystem; bind mounts can be remote.
        device = directory.stat().st_dev
        dev_id = f"{os.major(device)}:{os.minor(device)}"
        best_depth, filesystem = -1, ""
        with Path("/proc/self/mountinfo").open("rb") as mounts:
            for record in mounts:
                details, kind = record.split(b" - ", 1)
                fields = details.split()
                if fields[2].decode("ascii") != dev_id:
                    continue
                mount = fields[4]
                for escape, literal in ((b"040", b" "), (b"011", b"\t"), (b"012", b"\n"), (b"134", b"\\")):
                    mount = mount.replace(b"\\" + escape, literal)
                point = Path(os.fsdecode(mount))
                if directory.is_relative_to(point) and len(point.parts) >= best_depth:
                    best_depth, filesystem = len(point.parts), kind.split()[0].decode("ascii")
        # Overlay backing is not verified for live use, but is common in test containers.
        return filesystem in _LOCAL_LINUX_FILESYSTEMS or (not live and filesystem == "overlay")
    return not live  # Fail closed for live hosts without a filesystem check.


def _local_path(path: Path, *, live: bool) -> Path:
    try:
        supplied = os.fspath(path)
        if supplied.startswith(("\\\\", "//", "file:")) or supplied == ":memory:":
            raise StorageError("invalid_storage_path")
        path = Path(os.path.abspath(path))
        if not path.name:
            raise StorageError("invalid_storage_path")
        if os.name == "nt" and (
            path.drive.startswith("\\") or os.path.isreserved(path)
            or not _local_volume(path.parent, live=live)
        ):
            raise StorageError("invalid_storage_path")
        for directory in reversed(path.parents):
            info = directory.lstat()
            if not stat.S_ISDIR(info.st_mode) or _is_reparse_point(info):
                raise StorageError("invalid_storage_path")
        _check_file(path)
        path = path.resolve()
        if not _local_volume(path.parent, live=live):
            raise StorageError("invalid_storage_path")
        for suffix in _SIDECARS:
            _check_file(path.with_name(path.name + suffix))
        return path
    except (OSError, ValueError):
        raise StorageError("invalid_storage_path") from None


def _is_reparse_point(info: os.stat_result) -> bool:
    return bool(getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)


def _check_file(path: Path) -> None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(info.st_mode) or _is_reparse_point(info) or info.st_nlink != 1:
        raise StorageError("invalid_storage_path")


def _test_journal_guard(path: Path) -> None:
    # Do not let an unpatched test runtime open, recover, or convert an existing WAL DB.
    if any(path.with_name(path.name + suffix).exists() for suffix in ("-wal", "-shm")):
        raise StorageError("incompatible_journal")
    try:
        with path.open("rb") as file:
            header = file.read(20)
    except FileNotFoundError:
        return
    if header.startswith(b"SQLite format 3\x00") and 2 in header[18:20]:
        raise StorageError("incompatible_journal")


class _Deadline:
    def __init__(self, seconds: float) -> None:
        self.end = monotonic() + seconds

    def remaining(self) -> float:
        return max(0.0, self.end - monotonic())

    def check(self) -> float:
        remaining = self.remaining()
        if not remaining:
            raise StorageError("query_deadline")
        return remaining

    def expired(self) -> int:
        return int(not self.remaining())

    def prepare(self, connection: sqlite3.Connection) -> None:
        milliseconds = min(int(self.check() * 1000), 2**31 - 1)
        connection.execute(f"PRAGMA busy_timeout={milliseconds}")


def _authorize(action: int, name: str | None, arg: str | None, *_: object) -> int:
    if action in {sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH, sqlite3.SQLITE_TRANSACTION}:
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_PRAGMA:
        name = name.casefold() if name else ""
        if name not in _INSPECTION_PRAGMAS and not (name in _READ_PRAGMAS and arg is None):
            return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


class Transaction:
    """Run trusted, parameterized SQL; consume returned cursors within the context."""

    def __init__(self, connection: sqlite3.Connection, deadline: _Deadline, *, readonly: bool) -> None:
        self._connection = connection
        self._deadline = deadline
        self._readonly = readonly
        self._active = True
        self._thread = get_ident()
        self._cursors: WeakSet[sqlite3.Cursor] = WeakSet()

    def _run(self, command: Callable[[], sqlite3.Cursor]) -> sqlite3.Cursor:
        if not self._active or self._thread != get_ident():
            raise StorageError("storage_closed")
        try:
            self._connection.set_authorizer(None)
            try:
                self._deadline.prepare(self._connection)
            finally:
                self._connection.set_authorizer(_authorize)
            cursor = command()
            self._cursors.add(cursor)
            return cursor
        except sqlite3.Error as error:
            raise _sqlite_error(error, readonly=self._readonly) from None

    def execute(self, sql: str, parameters: _Parameters = ()) -> sqlite3.Cursor:
        return self._run(lambda: self._connection.execute(sql, parameters))

    def executemany(self, sql: str, parameters: Iterable[_Parameters]) -> sqlite3.Cursor:
        return self._run(lambda: self._connection.executemany(sql, parameters))

    def _finish(self) -> None:
        self._active = False
        for cursor in self._cursors:
            cursor.close()


@contextmanager
def _transaction(
    connection: sqlite3.Connection, deadline: _Deadline, *, readonly: bool
) -> Iterator[Transaction]:
    transaction = Transaction(connection, deadline, readonly=readonly)
    connection.set_progress_handler(deadline.expired, 1000)
    try:
        deadline.prepare(connection)
        connection.execute("BEGIN" if readonly else "BEGIN IMMEDIATE")
        try:
            yield transaction
        finally:
            try:
                transaction._finish()
            finally:
                connection.set_authorizer(None)
        if readonly:
            deadline.check()
        else:
            deadline.prepare(connection)
            connection.execute("COMMIT")
    finally:
        connection.set_progress_handler(None, 0)
        if connection.in_transaction:
            connection.execute("ROLLBACK")


@contextmanager
def _acquire(slot: Lock | BoundedSemaphore, deadline: _Deadline) -> Iterator[None]:
    if not slot.acquire(timeout=deadline.remaining()):
        raise StorageError("storage_busy")
    try:
        deadline.check()
        yield
    finally:
        slot.release()


class Database:
    """One local writer/checkpoint owner per path in the operator process.

    Use distinct paths for projection and control, in deployment-owned directories
    that other users cannot modify. Only `live=False` selects the test rollback journal.
    `migrations` initializes a new database; upgrades are not performed on startup.
    """

    def __init__(
        self,
        path: Path,
        *,
        schema_version: int = 1,
        live: bool = True,
        work_seconds: float = 2,
        max_readers: int = 8,
        migrations: Iterable[str] = (),
    ) -> None:
        if (
            type(live) is not bool
            or type(schema_version) is not int or not 1 <= schema_version < 2**31
            or type(max_readers) is not int or max_readers < 1
            or type(work_seconds) not in (int, float)
            or not 0 < work_seconds <= 2**21
        ):
            raise StorageError("storage_configuration")
        self.sqlite_version = sqlite3.sqlite_version
        if live and not _supports_live_wal(sqlite3.sqlite_version_info):
            raise StorageError("unsupported_sqlite")
        self._path = _local_path(path, live=live)
        self._uri = self._path.as_uri()
        self._owner_key = os.path.normcase(str(self._path))
        self._work_seconds = work_seconds
        self._writer_slot = Lock()
        self._reader_slots = BoundedSemaphore(max_readers)
        self._max_readers = max_readers
        self._writer: sqlite3.Connection | None = None
        with _OWNERS_LOCK:
            if self._owner_key in _OWNERS:
                raise StorageError("storage_busy")
            _OWNERS.add(self._owner_key)
        connection = None
        try:
            deadline = _Deadline(work_seconds)
            if not live:
                _test_journal_guard(self._path)
            connection = self._connect(deadline, readonly=False)
            deadline.prepare(connection)
            self._check_schema(connection, schema_version)
            mode = "wal" if live else "delete"
            deadline.prepare(connection)
            if connection.execute(f"PRAGMA journal_mode={mode}").fetchone() != (mode,):
                raise StorageError("incompatible_journal")
            if connection.execute("PRAGMA synchronous").fetchone() != (2,):
                raise StorageError("storage_configuration")
            if live and connection.execute("PRAGMA wal_autocheckpoint=0").fetchone() != (0,):
                raise StorageError("storage_configuration")
            with _transaction(connection, deadline, readonly=False) as transaction:
                if self._check_schema(connection, schema_version):
                    for statement in migrations:
                        transaction.execute(statement)
                    connection.set_authorizer(None)
                    connection.execute(f"PRAGMA user_version={schema_version}")
            self._writer = connection
        except BaseException as error:
            try:
                if connection is not None:
                    connection.close()
            finally:
                self._release_owner()
            if isinstance(error, sqlite3.Error):
                raise _sqlite_error(error) from None
            if isinstance(error, OSError):
                raise StorageError("storage_unavailable") from None
            raise

    @staticmethod
    def _check_schema(connection: sqlite3.Connection, expected: int) -> bool:
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        if version == expected:
            return False
        if version != 0 or connection.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone():
            raise StorageError("incompatible_schema")
        return True

    def _connect(self, deadline: _Deadline, *, readonly: bool) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self._uri + ("?mode=ro" if readonly else "?mode=rwc"),
            uri=True, isolation_level=None, check_same_thread=readonly, timeout=0,
            cached_statements=0,
        )
        try:
            deadline.prepare(connection)
            connection.execute("PRAGMA synchronous=FULL")
            if connection.execute("PRAGMA synchronous").fetchone() != (2,):
                raise StorageError("storage_configuration")
            connection.execute("PRAGMA foreign_keys=ON")
            if readonly:
                connection.execute("PRAGMA query_only=ON")
            return connection
        except BaseException:
            connection.close()
            raise

    def _open_writer(self) -> sqlite3.Connection:
        if self._writer is None:
            raise StorageError("storage_closed")
        return self._writer

    def _release_owner(self) -> None:
        with _OWNERS_LOCK:
            _OWNERS.remove(self._owner_key)

    @contextmanager
    def read(self) -> Iterator[Transaction]:
        """Open an independent read-only transaction within the shared reader limit."""
        deadline = _Deadline(self._work_seconds)
        with _acquire(self._reader_slots, deadline):
            self._open_writer()
            try:
                connection = self._connect(deadline, readonly=True)
                try:
                    with _transaction(connection, deadline, readonly=True) as transaction:
                        yield transaction
                finally:
                    connection.close()
            except sqlite3.Error as error:
                raise _sqlite_error(error, readonly=True) from None

    @contextmanager
    def write(self) -> Iterator[Transaction]:
        """Commit on success; roll back an exception or an expired transaction."""
        deadline = _Deadline(self._work_seconds)
        with _acquire(self._writer_slot, deadline):
            try:
                with _transaction(self._open_writer(), deadline, readonly=False) as transaction:
                    yield transaction
            except sqlite3.Error as error:
                raise _sqlite_error(error) from None

    def checkpoint(self) -> tuple[int, int, int]:
        """Passively checkpoint under the write lock; return SQLite's three counters."""
        deadline = _Deadline(self._work_seconds)
        with _acquire(self._writer_slot, deadline):
            connection = self._open_writer()
            try:
                deadline.prepare(connection)
                busy, pages, checkpointed = connection.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                deadline.check()
                return busy, pages, checkpointed
            except sqlite3.Error as error:
                raise _sqlite_error(error) from None

    def close(self) -> None:
        """Release connections and ownership once active transactions have drained."""
        deadline = _Deadline(self._work_seconds)
        with _acquire(self._writer_slot, deadline):
            if self._writer is None:
                return
            acquired = 0
            try:
                for _ in range(self._max_readers):
                    if not self._reader_slots.acquire(timeout=deadline.remaining()):
                        raise StorageError("storage_busy")
                    acquired += 1
                    deadline.check()
                self._writer.close()
                self._writer = None
                self._release_owner()
            except sqlite3.Error as error:
                raise _sqlite_error(error) from None
            finally:
                if acquired:
                    self._reader_slots.release(acquired)


def _encoded(value: object) -> str:
    return simplejson.dumps(value, use_decimal=True, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _scope(grant: Grant) -> tuple[str, list[str]]:
    conditions = []
    values = []
    for source, environment in sorted(grant.scopes, key=lambda pair: (pair[0], pair[1] or "")):
        conditions.append("(source=? AND environment=?)")
        values.extend((source, environment or ""))
    return "(" + " OR ".join(conditions) + ")" if conditions else "0", values


class ResultStore:
    def __init__(self, database: Database) -> None:
        self.database = database

    def position(self, source: str, partition: int) -> int | None:
        with self.database.read() as read:
            row = read.execute("SELECT next FROM position WHERE source=? AND partition=?", (source, partition)).fetchone()
            return None if row is None else row[0]

    def baseline(self, source: str, partition: int, offset: int, *,
                 gap: tuple[int, int, str] | None = None, now: int = 0, retention_seconds: int = 0) -> None:
        with self.database.write() as write:
            if gap and gap[0] < gap[1]:
                first, last, reason = gap
                write.execute("INSERT OR IGNORE INTO gaps VALUES(?,?,?,?,?,?,?)",
                              (source, partition, first, last, reason, now, now + retention_seconds * 1_000_000))
            write.execute("INSERT INTO position VALUES(?,?,?,'baseline') ON CONFLICT(source,partition) "
                          "DO UPDATE SET next=excluded.next, disposition=excluded.disposition WHERE excluded.next>position.next",
                          (source, partition, offset))

    def finalize(self, source: str, partition: int, offset: int, event: Projection | None, now: int,
                 retention: dict[str, int] | Callable[[int], dict[str, int]], *, disposition: str = "projected") -> bool:
        if event is not None and event.generation != source:
            raise StorageError("storage_configuration")
        def duration(kind: str, anchor: int) -> int:
            policy = retention(anchor) if callable(retention) else retention
            return policy[kind] * 1_000_000
        evidence_expiry = event.anchor + duration("evidence", event.anchor) if event is not None else 0
        findings_expiry = {item.id: item.anchor + duration("findings", item.anchor)
                           for item in event.findings} if event is not None else {}
        with self.database.write() as write:
            prior = write.execute("SELECT next FROM position WHERE source=? AND partition=?", (source, partition)).fetchone()
            if prior is None:
                raise StorageError("storage_configuration")
            if offset < prior[0]:
                return False
            if event is not None:
                self._persist(write, event, now, evidence_expiry, findings_expiry)
            write.execute("UPDATE position SET next=?, disposition=? WHERE source=? AND partition=?",
                          (offset + 1, disposition, source, partition))
            return True

    @staticmethod
    def _persist(write: Transaction, event: Projection, now: int, evidence_expiry: int,
                 findings_expiry: dict[str, int]) -> None:
        if evidence_expiry > now:
            fields = _encoded(event.fields)
            environment = event.environment or ""
            write.execute(
                "INSERT INTO events VALUES(?,?,?,?,?,?) ON CONFLICT(source,event) DO UPDATE SET fields=NULL "
                "WHERE events.fields!=excluded.fields OR events.environment!=excluded.environment OR events.anchor!=excluded.anchor",
                (event.generation, event.event_id, environment, event.anchor, evidence_expiry, fields),
            )
        for finding in event.findings:
            expires = findings_expiry[finding.id]
            if expires <= now:
                continue
            values = finding.filters
            columns = ("application", "service", "component", "type", "severity", "status", "correlation_group",
                       "root_cause_status", "recovery_status")
            detail = _encoded(finding.detail)
            changed = write.execute("INSERT OR IGNORE INTO findings VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                    (finding.id, event.generation, event.event_id, finding.kind, finding.time,
                                     finding.anchor, expires, finding.environment or "",
                                     *(values.get(name) for name in columns), detail)).rowcount
            if not changed:
                existing = write.execute("SELECT detail FROM findings WHERE id=?", (finding.id,)).fetchone()
                if existing and existing[0] != detail:
                    _LOG.warning("operator_failure stage=projection category=occurrence_conflict")
                elif finding.kind == "pattern":
                    write.execute("INSERT OR IGNORE INTO pattern_carriers VALUES(?,?)", (finding.id, event.event_id))
                continue
            if finding.kind == "pattern":
                write.execute("INSERT INTO pattern_carriers VALUES(?,?)", (finding.id, event.event_id))
            write.executemany("INSERT INTO evidence_links VALUES(?,?,?,?,?,?,?)", (
                (sha256(f"{finding.id}:{ordinal}".encode()).hexdigest(), finding.id, ordinal,
                 link.event_id, link.field, link.role, link.finding_ref)
                for ordinal, link in enumerate(finding.links)
            ))

    def search(self, grant: Grant, filters: dict[str, str], start: int, end: int, now: int, limit: int,
               after: tuple[int, str] | None = None) -> list[tuple[tuple[int, str], dict[str, object]]]:
        if filters.keys() - FILTERS or not 1 <= limit <= 201:
            raise ValueError("Invalid finding query.")
        scope, values = _scope(grant)
        conditions = [scope, "time>=?", "time<?", "expires>?"]
        params: list[object] = [*values, start, end, now]
        for field in sorted(filters):
            conditions.append(f"{field}=?")
            params.append(filters[field])
        if after is not None:
            conditions.append("(time,id)<(?,?)")
            params.extend(after)
        params.append(limit)
        with self.database.read() as read:
            rows = read.execute("SELECT time,id,detail FROM findings WHERE " + " AND ".join(conditions)
                                + " ORDER BY time DESC,id DESC LIMIT ?", params)
            return [((time, ident), {k: v for k, v in simplejson.loads(detail).items() if k in _SUMMARY})
                    for time, ident, detail in rows]

    def detail(self, grant: Grant, ident: str, now: int) -> dict[str, object] | None:
        scope, values = _scope(grant)
        with self.database.read() as read:
            row = read.execute("SELECT detail FROM findings WHERE id=? AND expires>? AND " + scope,
                               (ident, now, *values)).fetchone()
            if row is None:
                return None
            links = read.execute("SELECT id,role FROM evidence_links WHERE finding=? ORDER BY ordinal", (ident,))
            return {**simplejson.loads(row[0]), "evidence_links": [{"link": link, "role": role} for link, role in links]}

    def evidence(self, grant: Grant, finding: str, link: str, now: int) -> dict[str, object] | None:
        scope, values = _scope(grant)
        unavailable = {"availability": "unavailable"}
        with self.database.read() as read:
            source = read.execute("SELECT source FROM findings WHERE id=? AND expires>? AND " + scope,
                                  (finding, now, *values)).fetchone()
            if source is None:
                return None
            target = read.execute("SELECT event,field,pattern_ref FROM evidence_links WHERE finding=? AND id=?",
                                  (finding, link)).fetchone()
            if target is None:
                return None
            event, field, pattern_ref = target
            if field not in grant.evidence_fields:
                return unavailable
            row = read.execute("SELECT environment,fields,expires FROM events WHERE source=? AND event=?",
                               (source[0], event)).fetchone()
            if row is None or not grant.allows_scope(source[0], row[0] or None):
                return unavailable
            if row[1] is None:
                return unavailable
            if pattern_ref is not None:
                key = pattern_key(source[0], pattern_ref)
                pattern = read.execute("SELECT environment,detail,expires FROM findings JOIN pattern_carriers "
                                       "ON findings.id=pattern_carriers.finding WHERE id=? AND pattern_carriers.carrier=?",
                                       (key, event)).fetchone()
                if pattern is None or not grant.allows_scope(source[0], pattern[0] or None):
                    return unavailable
                if row[2] <= now or pattern[2] <= now:
                    return {"availability": "expired"}
                safe = {k: v for k, v in simplejson.loads(pattern[1]).items() if k in _SUMMARY}
                return {"availability": "available", "fields": {"pattern.finding": safe}}
            if row[2] <= now:
                return {"availability": "expired"}
            fields = simplejson.loads(row[1])
            if field not in fields:
                return {"availability": "missing"}
            return {"availability": "available", "fields": {field: fields[field]}}

    def coverage(self, now: int) -> list[dict[str, object]]:
        with self.database.read() as read:
            return [{"source": source, "partition": partition, "start": first, "end": last, "reason": reason}
                    for source, partition, first, last, reason in read.execute(
                        "SELECT source,partition,first,last,reason FROM gaps WHERE expires>?"
                        " ORDER BY observed DESC LIMIT 200", (now,))]

    def record_failure(self, operation: str, category: str, now: int, seconds: int) -> None:
        with self.database.write() as write:
            write.execute("INSERT INTO operational(operation,category,observed,expires) VALUES(?,?,?,?)",
                          (operation, category, now, now + seconds * 1_000_000))

    def operations(self, now: int) -> list[dict[str, object]]:
        with self.database.read() as read:
            return [{"operation": operation, "category": category, "timestamp": format_utc(at)}
                    for operation, category, at in read.execute(
                        "SELECT operation,category,observed FROM operational WHERE expires>?"
                        " ORDER BY observed DESC,id DESC LIMIT 50", (now,))]

    def footprint(self) -> int:
        total = 0
        path = self.database._path
        for candidate in (path, *(path.with_name(path.name + suffix) for suffix in _SIDECARS)):
            try:
                total += candidate.stat().st_size
            except FileNotFoundError:
                continue
            except OSError:
                raise StorageError("storage_unavailable") from None
        return total

    def cleanup(self, now: int) -> None:
        with self.database.write() as write:
            for table in ("evidence_links", "pattern_carriers"):
                write.execute(f"DELETE FROM {table} WHERE rowid IN (SELECT child.rowid FROM findings parent "
                              f"JOIN {table} child ON child.finding=parent.id WHERE parent.expires<=? "
                              "ORDER BY parent.expires LIMIT 25)", (now,))
            write.execute("DELETE FROM findings WHERE rowid IN (SELECT f.rowid FROM findings f WHERE f.expires<=? "
                          "AND NOT EXISTS(SELECT 1 FROM evidence_links l WHERE l.finding=f.id) "
                          "AND NOT EXISTS(SELECT 1 FROM pattern_carriers p WHERE p.finding=f.id) "
                          "ORDER BY f.expires LIMIT 25)", (now,))
            for table in ("gaps", "operational"):
                write.execute(f"DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} "
                              "WHERE expires<=? ORDER BY expires LIMIT 25)", (now,))
            write.execute("DELETE FROM events WHERE rowid IN (SELECT e.rowid FROM events e WHERE e.expires<=? "
                          "AND NOT EXISTS(SELECT 1 FROM evidence_links l JOIN findings f ON f.id=l.finding "
                          "WHERE l.event=e.event AND f.source=e.source AND f.expires>?) ORDER BY e.expires LIMIT 25)",
                          (now, now))
            write.execute("UPDATE events SET fields='{}' WHERE rowid IN (SELECT rowid FROM events "
                          "WHERE expires<=? AND fields IS NOT NULL AND fields!='{}' ORDER BY expires LIMIT 25)",
                          (now,))
