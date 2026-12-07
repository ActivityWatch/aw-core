import glob
import os
import sqlite3
import stat
import subprocess
from datetime import datetime, timedelta, timezone

import pytest
from aw_core.models import Event
from aw_datastore.storages.peewee import PeeweeStorage, _db
from aw_datastore.storages.sqlite_recover import (
    AUTO_RECOVER_ENV,
    SqliteRecoverError,
    _assert_recovered_schema,
    _copy_aside,
    _counts,
    _prepare_recovery_file,
    _reconstruct_missing_buckets,
    is_sqlite_healthy,
    maybe_recover_malformed_sqlite,
    sanitize_dump_sql,
)


def _checkpoint_and_close(path: str) -> None:
    if not _db.is_closed():
        _db.close()
    con = sqlite3.connect(path)
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    con.close()
    for suffix in ("-wal", "-shm"):
        extra = path + suffix
        if os.path.exists(extra) and os.path.getsize(extra) == 0:
            os.remove(extra)


def _corrupt_sidecars(path: str):
    """Sidecar DB copies only — WAL/SHM use the same prefix on Windows."""
    skip = ("-wal", "-shm", "-journal")
    return [p for p in glob.glob(path + ".corrupt-*") if not p.endswith(skip)]


def _xor_corrupt(path: str, offset: int = 4096, length: int = 200) -> None:
    data = bytearray(open(path, "rb").read())
    end = min(offset + length, len(data))
    assert end > offset, "fixture too small to corrupt at offset"
    for i in range(offset, end):
        data[i] ^= 0xFF
    open(path, "wb").write(data)


def _seed_peewee_db(path: str, n_events: int = 30) -> None:
    if not _db.is_closed():
        _db.close()
    store = PeeweeStorage(testing=True, filepath=path)
    store.create_bucket(
        "aw-watcher-window",
        "currentwindow",
        "aw-watcher-window",
        "host",
        datetime.now(timezone.utc).isoformat(),
        name="window",
    )
    now = datetime.now(timezone.utc)
    events = [
        Event(
            timestamp=now + timedelta(seconds=i),
            duration=timedelta(seconds=1),
            data={"app": f"t{i}", "title": "x"},
        )
        for i in range(n_events)
    ]
    store.insert_many("aw-watcher-window", events)
    assert store.get_eventcount("aw-watcher-window") == n_events
    _checkpoint_and_close(path)


def test_copy_aside_does_not_overwrite_a_previous_sidecar(tmp_path, monkeypatch):
    """Same-second recovery must keep the first original, not clobber it."""
    import aw_datastore.storages.sqlite_recover as recover

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    monkeypatch.setattr(recover, "datetime", FrozenDateTime)
    path = str(tmp_path / "peewee-sqlite.v2.db")
    with open(path, "wb") as fh:
        fh.write(b"v1")
    first = _copy_aside(path)
    with open(path, "wb") as fh:
        fh.write(b"v2")
    second = _copy_aside(path)
    assert first != second
    with open(first, "rb") as fh:
        assert fh.read() == b"v1"
    with open(second, "rb") as fh:
        assert fh.read() == b"v2"


def test_counts_oserror_does_not_raise(tmp_path, monkeypatch):
    path = str(tmp_path / "x.db")
    with open(path, "wb") as fh:
        fh.write(b"x")

    def boom(*_args, **_kwargs):
        raise OSError("locked")

    monkeypatch.setattr("aw_datastore.storages.sqlite_recover.sqlite3.connect", boom)
    assert _counts(path) == ("n/a", "n/a")


def test_sanitize_dump_sql_rewrites_rollback_and_drops_corruption_markers():
    sql = (
        "PRAGMA foreign_keys=OFF;\n"
        "BEGIN TRANSACTION;\n"
        "CREATE TABLE t(a);\n"
        "/****** CORRUPTION ERROR *******/\n"
        "INSERT INTO t VALUES(1);\n"
        "INSERT INTO t VALUES('title with CORRUPTION ERROR in data');\n"
        "ROLLBACK; -- due to errors\n"
    )
    out = sanitize_dump_sql(sql)
    assert "/****** CORRUPTION ERROR *******/" not in out
    assert "ROLLBACK;" not in out
    assert "COMMIT;" in out
    assert "INSERT INTO t VALUES(1);" in out
    assert "INSERT INTO t VALUES('title with CORRUPTION ERROR in data');" in out


def test_is_sqlite_healthy_missing_and_ok(tmp_path):
    missing = str(tmp_path / "nope.db")
    assert is_sqlite_healthy(missing)
    path = str(tmp_path / "ok.db")
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE t(a)")
    con.commit()
    con.close()
    assert is_sqlite_healthy(path)


def test_maybe_recover_noop_on_healthy_db(tmp_path):
    path = str(tmp_path / "ok.db")
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE t(a)")
    con.commit()
    con.close()
    assert maybe_recover_malformed_sqlite(path) is None
    assert _corrupt_sidecars(path) == []


def test_peewee_startup_recovers_xor_corrupt_db(tmp_path):
    path = str(tmp_path / "peewee-sqlite.v2.db")
    _seed_peewee_db(path, n_events=30)
    assert is_sqlite_healthy(path)
    _xor_corrupt(path)
    assert not is_sqlite_healthy(path)

    if not _db.is_closed():
        _db.close()
    store = PeeweeStorage(testing=True, filepath=path)
    try:
        sidecars = _corrupt_sidecars(path)
        assert len(sidecars) == 1
        assert os.path.exists(sidecars[0])
        assert is_sqlite_healthy(path)
        buckets = store.buckets()
        assert buckets, "recovered DB should expose at least one bucket"
        # Original string id survives when the bucket row is intact; otherwise
        # sqlite_recover reconstructs recovered-<key>.
        bucket_id = (
            "aw-watcher-window"
            if "aw-watcher-window" in buckets
            else next(iter(buckets))
        )
        assert store.get_eventcount(bucket_id) == 30
        events = store.get_events(bucket_id, limit=100)
        apps = {e.data["app"] for e in events}
        assert apps == {f"t{i}" for i in range(30)}
    finally:
        if not _db.is_closed():
            _db.close()


def test_python_fallback_without_sqlite_cli(tmp_path, monkeypatch):
    path = str(tmp_path / "peewee-sqlite.v2.db")
    _seed_peewee_db(path, n_events=30)
    _xor_corrupt(path)
    monkeypatch.setattr(
        "aw_datastore.storages.sqlite_recover._sqlite_bin", lambda: None
    )
    sidecar = maybe_recover_malformed_sqlite(path)
    assert sidecar
    assert os.path.exists(sidecar)
    assert is_sqlite_healthy(path)
    if not _db.is_closed():
        _db.close()
    store = PeeweeStorage(testing=True, filepath=path)
    try:
        buckets = store.buckets()
        assert buckets
        bucket_id = (
            "aw-watcher-window"
            if "aw-watcher-window" in buckets
            else next(iter(buckets))
        )
        assert store.get_eventcount(bucket_id) == 30
    finally:
        if not _db.is_closed():
            _db.close()


def test_auto_recover_disabled_raises(tmp_path, monkeypatch):
    path = str(tmp_path / "peewee-sqlite.v2.db")
    _seed_peewee_db(path, n_events=5)
    _xor_corrupt(path)
    monkeypatch.setenv(AUTO_RECOVER_ENV, "0")
    with pytest.raises(SqliteRecoverError, match="Auto-recovery disabled"):
        maybe_recover_malformed_sqlite(path)
    assert _corrupt_sidecars(path) == []


def _eventmodel_only_db(path: str, bucket_key: int = 7, n_events: int = 2) -> None:
    con = sqlite3.connect(path)
    con.execute(
        'CREATE TABLE "eventmodel" ('
        '"id" INTEGER NOT NULL PRIMARY KEY, '
        '"bucket_id" INTEGER NOT NULL, '
        '"timestamp" DATETIME NOT NULL, '
        '"duration" DECIMAL(10, 5) NOT NULL, '
        '"datastr" VARCHAR(255) NOT NULL)'
    )
    for i in range(n_events):
        con.execute(
            "INSERT INTO eventmodel (id, bucket_id, timestamp, duration, datastr) "
            "VALUES (?, ?, ?, ?, ?)",
            (i + 1, bucket_key, f"2020-01-01 00:00:0{i}+00:00", 1, "{}"),
        )
    con.commit()
    con.close()


def test_reconstruct_creates_bucketmodel_when_missing(tmp_path):
    path = str(tmp_path / "partial.db")
    _eventmodel_only_db(path, bucket_key=7, n_events=2)
    assert _reconstruct_missing_buckets(path) == 1
    con = sqlite3.connect(path)
    try:
        tables = {
            row[0]
            for row in con.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert "bucketmodel" in tables
        row = con.execute('SELECT "key", id, type, client FROM bucketmodel').fetchone()
        assert row[0] == 7
        assert row[1] == "recovered-7"
        assert row[2] == "unknown"
        assert row[3] == "sqlite-recover"
        assert con.execute("SELECT count(*) FROM eventmodel").fetchone()[0] == 2
        missing = con.execute(
            """
            SELECT count(*) FROM eventmodel e
            LEFT JOIN bucketmodel b ON b."key" = e.bucket_id
            WHERE b."key" IS NULL
            """
        ).fetchone()[0]
        assert missing == 0
    finally:
        con.close()
    _assert_recovered_schema(path)


def test_assert_recovered_schema_rejects_events_without_buckets(tmp_path):
    path = str(tmp_path / "partial.db")
    _eventmodel_only_db(path)
    with pytest.raises(SqliteRecoverError, match="no bucketmodel"):
        _assert_recovered_schema(path)


@pytest.mark.skipif(
    os.name == "nt", reason="POSIX permission bits are not preserved on Windows"
)
def test_prepare_recovery_file_is_restrictive_before_data_is_written(tmp_path):
    source = str(tmp_path / "source.db")
    recovered = str(tmp_path / "recovered.db")
    open(source, "wb").close()
    os.chmod(source, 0o600)
    old_umask = os.umask(0)
    try:
        _prepare_recovery_file(source, recovered)
    finally:
        os.umask(old_umask)
    assert os.path.getsize(recovered) == 0
    assert stat.S_IMODE(os.stat(recovered).st_mode) == 0o600


@pytest.mark.skipif(
    os.name == "nt", reason="POSIX permission bits are not preserved on Windows"
)
def test_prepare_recovery_file_fails_closed_on_fchmod_error(tmp_path, monkeypatch):
    source = str(tmp_path / "source.db")
    recovered = str(tmp_path / "recovered.db")
    open(source, "wb").close()
    os.chmod(source, 0o600)

    def fail_fchmod(_fd, _mode):
        raise PermissionError("denied")

    monkeypatch.setattr(os, "fchmod", fail_fchmod)
    with pytest.raises(PermissionError, match="denied"):
        _prepare_recovery_file(source, recovered)
    assert os.path.getsize(recovered) == 0


@pytest.mark.skipif(
    os.name == "nt", reason="POSIX permission bits are not preserved on Windows"
)
def test_recovery_preserves_restrictive_mode(tmp_path):
    path = str(tmp_path / "peewee-sqlite.v2.db")
    _seed_peewee_db(path, n_events=5)
    os.chmod(path, 0o600)
    _xor_corrupt(path)
    sidecar = maybe_recover_malformed_sqlite(path)
    assert sidecar
    assert is_sqlite_healthy(path)
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600


def test_recover_with_python_skips_uncreatable_tables(tmp_path):
    """A table whose DDL fails on the destination must not abort the recovery."""
    from aw_datastore.storages import sqlite_recover

    src = str(tmp_path / "src.db")
    dest = str(tmp_path / "dest.db")
    con = sqlite3.connect(src)
    con.create_collation("weird", lambda a, b: (a > b) - (a < b))
    con.execute("CREATE TABLE good (id INTEGER PRIMARY KEY, v TEXT)")
    con.execute("INSERT INTO good VALUES (1, 'a')")
    # DDL text persists into sqlite_master with COLLATE weird, which no
    # destination connection can create without the collation registered.
    con.execute("CREATE TABLE bad (v TEXT COLLATE weird)")
    con.commit()
    con.close()
    assert sqlite_recover._recover_with_python(src, dest)
    dcon = sqlite3.connect(dest)
    assert dcon.execute("SELECT count(*) FROM good").fetchone()[0] == 1
    dcon.close()


def test_reconstruct_missing_buckets_tolerates_unreadable_bucketmodel(tmp_path):
    """An unreadable bucketmodel must not discard the recovered events file."""
    from aw_datastore.storages import sqlite_recover

    db = str(tmp_path / "rec.db")
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE eventmodel (bucket_id INTEGER)")
    # bucketmodel exists but lacks the "key" column the LEFT JOIN needs.
    con.execute("CREATE TABLE bucketmodel (id TEXT)")
    con.execute("INSERT INTO eventmodel VALUES (1)")
    con.commit()
    con.close()
    assert sqlite_recover._reconstruct_missing_buckets(db) == 0


class _TimeoutThenReap:
    """First communicate() times out; later ones must be given a timeout."""

    def __init__(self):
        self.stdout = type("S", (), {"close": lambda self: None})()
        self.returncode = -9
        self.calls = 0

    def communicate(self, timeout=None):
        self.calls += 1
        if self.calls == 1:
            raise subprocess.TimeoutExpired(cmd="sqlite3", timeout=timeout)
        if timeout is None:
            raise AssertionError("post-kill communicate() must be bounded")
        return ("", "")

    def kill(self):
        pass


def test_recover_with_dbpage_timeout_does_not_hang(monkeypatch):
    """A .recover timeout must not call unbounded communicate() after kill()."""
    from aw_datastore.storages import sqlite_recover

    dump = _TimeoutThenReap()
    load = _TimeoutThenReap()
    n = {"i": 0}

    def fake_popen(*_args, **_kwargs):
        n["i"] += 1
        return dump if n["i"] == 1 else load

    monkeypatch.setattr(sqlite_recover.subprocess, "Popen", fake_popen)
    assert sqlite_recover._recover_with_dbpage("sqlite3", "src", "dest") is False
    assert dump.calls >= 1
    assert load.calls >= 1


def _locked_db(tmp_path):
    """A healthy database held by another connection with an exclusive lock."""
    path = str(tmp_path / "locked.db")
    con = sqlite3.connect(path, isolation_level=None)
    con.execute("CREATE TABLE t (x INTEGER)")
    con.execute("INSERT INTO t VALUES (1)")
    con.execute("PRAGMA locking_mode=EXCLUSIVE")
    con.execute("BEGIN IMMEDIATE")
    con.execute("UPDATE t SET x = 2")
    con.execute("COMMIT")
    return path, con


def test_locked_database_is_not_treated_as_corrupt(tmp_path):
    """#218: a database another process holds locked is not malformed."""
    path, con = _locked_db(tmp_path)
    inode = os.stat(path).st_ino
    try:
        with pytest.raises(SqliteRecoverError, match="locked"):
            maybe_recover_malformed_sqlite(path)
    finally:
        con.close()
    assert os.stat(path).st_ino == inode
    assert _corrupt_sidecars(path) == []
    assert not os.path.exists(path + ".recovered-tmp")
    assert is_sqlite_healthy(path)


def test_is_sqlite_healthy_raises_when_locked(tmp_path):
    path, con = _locked_db(tmp_path)
    try:
        with pytest.raises(SqliteRecoverError, match="locked"):
            is_sqlite_healthy(path)
    finally:
        con.close()
