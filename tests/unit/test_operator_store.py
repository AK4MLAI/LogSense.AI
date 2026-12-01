from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from threading import Event
from time import monotonic, sleep

import pytest

import logsense_agent.operator.store as store
from logsense_agent.operator.store import Database, StorageError


_CREATE = "CREATE TABLE example (value INTEGER UNIQUE)"


def test_result_store_replays_scope_and_expires_evidence_without_erasing_finding(tmp_path):
    from logsense_agent.operator.access import Grant
    from logsense_agent.operator.projection import project, utc_micros

    fixture = Path(__file__).parents[1] / "fixtures" / "operator" / "final-stream.ndjson"
    now = utc_micros("2026-12-01T10:01:00Z")
    first, second, third, fourth, duplicate = [project(line, "main", now) for line in fixture.read_bytes().splitlines()]
    grant = Grant(frozenset({"findings.read"}), frozenset({("main", "east")}), frozenset({"semantic.event_type"}))
    retention = {"findings": 3600, "evidence": 120, "audit": 300, "operational": 300}
    with closing(Database(tmp_path / "projection.db", live=False, migrations=store.PROJECTION_SCHEMA)) as db:
        results = store.ResultStore(db)
        results.baseline("main", 0, 0)
        for offset, row in enumerate((second, first, third, fourth, duplicate)):
            results.finalize("main", 0, offset, row, now, retention)
        assert results.position("main", 0) == 5
        begin, end = now - 60_000_000, now + 60_000_000
        items = results.search(grant, {}, begin, end, now, 20)
        assert len({item[1]["id"] for item in items}) == len(items) == 7
        assert [row[0] for row in items] == sorted((row[0] for row in items), reverse=True)
        assert results.search(grant, {"environment": "west"}, begin, end, now, 20) == []
        cause = next(f for f in second.findings if f.kind == "cause")
        detail = results.detail(grant, cause.id, now)
        link = detail["evidence_links"][0]["link"]
        assert results.evidence(grant, cause.id, link, now)["availability"] == "available"
        assert results.evidence(grant, cause.id, link, now + 60_000_000)["availability"] == "expired"
        assert results.detail(grant, cause.id, now + 60_000_000) is not None
        restricted = Grant(grant.capabilities, grant.scopes, frozenset())
        assert results.evidence(restricted, cause.id, link, now) == {"availability": "unavailable"}


def test_pattern_evidence_requires_the_exact_carrier_and_a_visible_pattern(tmp_path):
    from logsense_agent.operator.access import Grant
    from logsense_agent.operator.projection import project, utc_micros

    fixture = Path(__file__).parents[1] / "fixtures" / "operator" / "final-stream.ndjson"
    first, second, *_ = [json.loads(line) for line in fixture.read_bytes().splitlines()]
    pattern = first["pattern_analysis"]["findings"][0]
    reference = second["root_cause_analysis"]["findings"][0]["supporting_evidence"][0]
    reference.update(source="pattern_analysis", reference=pattern["finding_id"])
    now = utc_micros("2026-12-01T10:01:00Z")
    grant = Grant(frozenset({"findings.read"}), frozenset({("main", "east")}), frozenset({"pattern.finding"}))
    retention = dict.fromkeys(("findings", "evidence", "audit", "operational"), 3600)
    with closing(Database(tmp_path / "projection.db", live=False, migrations=store.PROJECTION_SCHEMA)) as db:
        results = store.ResultStore(db)
        results.baseline("main", 0, 0)
        cause = project(json.dumps(second).encode(), "main", now)
        results.finalize("main", 0, 0, cause, now, retention)
        cause_id = next(row.id for row in cause.findings if row.kind == "cause")
        link = results.detail(grant, cause_id, now)["evidence_links"][0]["link"]
        assert results.evidence(grant, cause_id, link, now) == {"availability": "unavailable"}
        results.finalize("main", 0, 1, project(json.dumps(first).encode(), "main", now), now, retention)
        evidence = results.evidence(grant, cause_id, link, now)
        assert evidence["availability"] == "available"
        assert evidence["fields"]["pattern.finding"]["type"] == "frequency_increase"


def test_cleanup_removes_payload_only_and_does_not_resurrect_on_replay(tmp_path):
    from logsense_agent.operator.access import Grant
    from logsense_agent.operator.projection import project, utc_micros

    fixture = Path(__file__).parents[1] / "fixtures" / "operator" / "final-stream.ndjson"
    now = utc_micros("2026-12-01T10:01:00Z")
    first, second, *_ = [project(line, "main", now) for line in fixture.read_bytes().splitlines()]
    grant = Grant(frozenset({"findings.read"}), frozenset({("main", "east")}), frozenset({"semantic.event_type"}))
    retention = {"evidence": 120, "findings": 3600, "audit": 300, "operational": 120}
    with closing(Database(tmp_path / "projection.db", live=False, migrations=store.PROJECTION_SCHEMA)) as db:
        results = store.ResultStore(db)
        results.baseline("main", 0, 0)
        results.finalize("main", 0, 0, first, now, retention)
        results.finalize("main", 0, 1, second, now, retention)
        cause_id = next(item.id for item in second.findings if item.kind == "cause")
        link = results.detail(grant, cause_id, now)["evidence_links"][0]["link"]
        end = now + 60_000_000
        results.cleanup(end)
        results.finalize("main", 0, 2, first, end, retention)
        assert results.evidence(grant, cause_id, link, end) == {"availability": "expired"}
        with db.read() as read:
            assert read.execute("SELECT fields FROM events WHERE event=?", (first.event_id,)).fetchone() == ("{}",)
        results.record_failure("intake", "storage_unavailable", now, 120)
        assert len(results.operations(now + 119_999_999)) == 1
        assert results.operations(now + 120_000_000) == []
        assert results.detail(grant, cause_id, second.anchor + 3_600_000_000) is None


@pytest.mark.parametrize(
    ("version", "supported"),
    [
        ((3, 49, 99), False),
        ((3, 50, 6), False),
        ((3, 50, 7), True),
        ((3, 51, 0), False),
        ((3, 51, 2), False),
        ((3, 51, 3), True),
        ((3, 52, 0), True),
    ],
)
def test_patched_sqlite_floor(version, supported):
    assert store._supports_live_wal(version) is supported


@pytest.mark.parametrize("version", [(3, 50, 6), (3, 51, 2)])
def test_live_rejects_unpatched_runtime_before_open(tmp_path, monkeypatch, version):
    monkeypatch.setattr(sqlite3, "sqlite_version_info", version)
    path = tmp_path / "not-created.db"
    with pytest.raises(StorageError) as error:
        Database(path)
    assert error.value.code == "unsupported_sqlite"
    assert not path.exists()


@pytest.mark.skipif(
    not (
        (3, 50, 7) <= sqlite3.sqlite_version_info < (3, 51)
        or sqlite3.sqlite_version_info >= (3, 51, 3)
    ),
    reason="real live WAL requires the patched SQLite runtime",
)
def test_live_wal_full_and_checkpoint(tmp_path):
    with closing(Database(tmp_path / "live.db", migrations=(_CREATE,))) as database:
        with database.write() as writer:
            assert writer.execute("PRAGMA journal_mode").fetchone() == ("wal",)
            assert writer.execute("PRAGMA synchronous").fetchone() == (2,)
            assert writer.execute("PRAGMA wal_autocheckpoint").fetchone() == (0,)
        with database.read() as reader:
            assert reader.execute("PRAGMA journal_mode").fetchone() == ("wal",)
            assert reader.execute("SELECT value FROM example").fetchone() is None
            with database.write() as writer:
                writer.execute("INSERT INTO example VALUES (1)")
            assert reader.execute("SELECT value FROM example").fetchone() is None
        with database.read() as reader:
            assert reader.execute("SELECT value FROM example").fetchone() == (1,)
        busy, pages, checkpointed = database.checkpoint()
        assert busy == 0
        assert pages == checkpointed > 0


@pytest.mark.parametrize("path", [r"\\server\share\operator.db", ":memory:"])
def test_non_local_paths_are_rejected_without_path_disclosure(path):
    with pytest.raises(StorageError) as error:
        Database(Path(path), live=False)
    assert error.value.code == "invalid_storage_path"
    assert path not in str(error.value)


def test_linked_path_or_sidecar_is_rejected(tmp_path):
    local = tmp_path / "local"
    local.mkdir()
    link = tmp_path / "link"
    try:
        link.symlink_to(local, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            pytest.skip("directory symlinks are not available")
        from _winapi import CreateJunction

        CreateJunction(str(local), str(link))
    with pytest.raises(StorageError) as error:
        Database(link / "operator.db", live=False)
    assert error.value.code == "invalid_storage_path"
    assert not (local / "operator.db").exists()
    target = tmp_path / "other-file"
    target.touch()
    (local / "operator.db-journal").hardlink_to(target)
    with pytest.raises(StorageError) as error:
        Database(local / "operator.db", live=False)
    assert error.value.code == "invalid_storage_path"


def test_test_mode_does_not_open_an_existing_wal_database(tmp_path):
    path = tmp_path / "live.db"
    # A SQLite header marked for WAL is enough to reject it without using SQLite.
    path.write_bytes(b"SQLite format 3\x00\x10\x00\x02\x02")
    with pytest.raises(StorageError) as error:
        Database(path, live=False)
    assert error.value.code == "incompatible_journal"
    assert set(tmp_path.iterdir()) == {path}


def test_schema_version_has_no_builtin_story_tables_and_rejects_mismatch(tmp_path):
    path = tmp_path / "operator.db"
    with closing(Database(path, live=False)) as database, database.read() as reader:
        assert reader.execute("PRAGMA user_version").fetchone() == (1,)
        assert reader.execute("SELECT name FROM sqlite_schema").fetchall() == []
    with pytest.raises(StorageError) as error:
        Database(path, schema_version=2, live=False)
    assert error.value.code == "incompatible_schema"
    with closing(Database(path, live=False)):
        pass


def test_existing_unversioned_tables_are_not_adopted(tmp_path):
    path = tmp_path / "foreign.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute(_CREATE)
    with pytest.raises(StorageError) as error:
        Database(path, live=False)
    assert error.value.code == "incompatible_schema"


def test_migration_rollback_and_safe_error(tmp_path):
    path = tmp_path / "operator.db"
    with pytest.raises(StorageError) as error:
        Database(
            path,
            live=False,
            migrations=(_CREATE, "INSERT INTO private_marker VALUES (0)"),
        )
    assert error.value.code == "storage_unavailable"
    assert "private_marker" not in str(error.value)
    assert error.value.__cause__ is None
    with closing(Database(path, live=False, migrations=(_CREATE,))) as database:
        with database.read() as reader:
            assert reader.execute("SELECT value FROM example").fetchall() == []


def test_read_only_and_rollback(tmp_path):
    path = tmp_path / "operator #é.db"
    with closing(Database(path, live=False, migrations=(_CREATE,))) as database:
        with database.write() as writer:
            assert writer.execute("PRAGMA journal_mode").fetchone() == ("delete",)
            assert writer.execute("PRAGMA synchronous").fetchone() == (2,)
            writer.execute("INSERT INTO example VALUES (1)")
        for statement in (
            "INSERT INTO example VALUES (2)",
            "PRAGMA query_only=OFF",
            "ATTACH DATABASE ':memory:' AS other",
        ):
            with pytest.raises(StorageError) as error, database.read() as reader:
                reader.execute(statement)
            assert error.value.code == "storage_read_only"
        with pytest.raises(RuntimeError, match="abort"), database.write() as writer:
            writer.execute("INSERT INTO example VALUES (3)")
            raise RuntimeError("abort")
        with pytest.raises(StorageError) as error, database.write() as writer:
            writer.execute("INSERT INTO example VALUES (4)")
            writer.execute("COMMIT")
        assert error.value.code == "storage_unavailable"
        with database.read() as reader:
            assert reader.execute("PRAGMA query_only").fetchone() == (1,)
            assert reader.execute("SELECT value FROM example").fetchall() == [(1,)]


def test_ownership_serializes_write_and_checkpoint_per_file(tmp_path):
    path = tmp_path / "projection.db"
    with (
        closing(Database(path, live=False, work_seconds=0.1)) as projection,
        closing(Database(tmp_path / "control.db", live=False)) as control,
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        with pytest.raises(StorageError) as duplicate:
            Database(path, live=False)
        assert duplicate.value.code == "storage_busy"
        def acquire_writer():
            with projection.write():
                pass

        with pytest.raises(StorageError) as expired, projection.write():
            pending = [pool.submit(action) for action in (projection.checkpoint, acquire_writer)]
            with control.write():
                pass
            for operation in pending:
                with pytest.raises(StorageError) as busy:
                    operation.result(timeout=2)
                assert busy.value.code == "storage_busy"
        assert expired.value.code == "query_deadline"
    with closing(Database(path, live=False)):
        pass


def test_read_admission_is_bounded_and_close_is_explicit(tmp_path):
    database = Database(tmp_path / "operator.db", live=False, max_readers=1, work_seconds=0.1)
    with closing(database), pytest.raises(StorageError) as expired, database.read():
        with pytest.raises(StorageError) as busy, database.read():
            pass
        assert busy.value.code == "storage_busy"
    assert expired.value.code == "query_deadline"
    database.close()
    with pytest.raises(StorageError) as closed, database.read():
        pass
    assert closed.value.code == "storage_closed"


def test_external_sqlite_lock_is_bounded(tmp_path):
    path = tmp_path / "operator.db"
    with (
        closing(Database(path, live=False, work_seconds=0.1)) as database,
        closing(sqlite3.connect(path, isolation_level=None)) as other,
    ):
        other.execute("BEGIN IMMEDIATE")
        start = monotonic()
        with pytest.raises(StorageError) as error, database.write():
            pass
        assert error.value.code == "storage_busy"
        assert monotonic() - start < 1
        other.rollback()
        with database.write():
            pass


def test_reader_sql_deadline_and_writer_late_commit_roll_back(tmp_path):
    path = tmp_path / "operator.db"
    with closing(Database(path, live=False, work_seconds=0.15, migrations=(_CREATE,))) as database:
        start = monotonic()
        with pytest.raises(StorageError) as deadline, database.read() as reader:
            reader.execute(
                "WITH RECURSIVE seq(n) AS (VALUES(0) UNION ALL "
                "SELECT n+1 FROM seq WHERE n<1000000000) SELECT sum(n) FROM seq"
            ).fetchone()
        assert deadline.value.code == "query_deadline"
        assert monotonic() - start < 1
        with pytest.raises(StorageError) as deadline, database.write() as writer:
            writer.execute("INSERT INTO example VALUES (1)")
            sleep(0.2)
        assert deadline.value.code == "query_deadline"
        with database.read() as reader:
            assert reader.execute("SELECT value FROM example").fetchall() == []


def test_readers_have_independent_connections(tmp_path):
    held, release = Event(), Event()
    with (
        closing(Database(tmp_path / "operator.db", live=False)) as database,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        def hold_reader():
            with database.read() as reader:
                held.set()
                assert release.wait(2)
                return reader.execute("SELECT 1").fetchone()

        pending = pool.submit(hold_reader)
        try:
            assert held.wait(2)
            with database.read() as reader:
                assert reader.execute("SELECT 2").fetchone() == (2,)
        finally:
            release.set()
        assert pending.result(timeout=2) == (1,)
