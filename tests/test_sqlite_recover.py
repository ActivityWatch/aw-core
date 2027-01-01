import glob
import os
import shutil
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
    sanitize_dump_lines,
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


def test_sanitize_dump_lines_rewrites_rollback_and_drops_corruption_markers():
    sql = (
        "PRAGMA foreign_keys=OFF;\n"
        "BEGIN TRANSACTION;\n"
        "CREATE TABLE t(a);\n"
        "/****** CORRUPTION ERROR *******/\n"
        "INSERT INTO t VALUES(1);\n"
        "INSERT INTO t VALUES('title with CORRUPTION ERROR in data');\n"
        "ROLLBACK; -- due to errors\n"
    )
    lines = sql.encode().splitlines(keepends=True)
    out = b"".join(sanitize_dump_lines(lines)).decode()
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


_PAGE = 4096


def _pages(path: str, kind: int, needle: bytes):
    """Numbers of the b-tree pages of ``kind`` (13 table leaf, 10 index leaf)."""
    with open(path, "rb") as fh:
        data = fh.read()
    return [
        p
        for p in range(1, len(data) // _PAGE)
        if data[p * _PAGE] == kind and needle in data[p * _PAGE : (p + 1) * _PAGE]
    ]


def _damage(path: str, offset: int, data: bytes) -> None:
    with open(path, "r+b") as fh:
        fh.seek(offset)
        fh.write(data)


def _event_leaves(path: str):
    return _pages(path, 13, b'"app": "t')


def _recovered_events(path: str) -> int:
    assert maybe_recover_malformed_sqlite(path)
    assert is_sqlite_healthy(path)
    return int(_counts(path)[0])


_needs_cli = pytest.mark.skipif(
    shutil.which("sqlite3") is None, reason="needs the sqlite3 CLI"
)


@_needs_cli
def test_dump_fallback_keeps_rows_between_damaged_pages(tmp_path, monkeypatch):
    """.dump drops everything between the first and last bad page (#215)."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_has_dbpage", lambda _: False)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=20000)
    leaves = _event_leaves(path)
    for i in (len(leaves) // 20, len(leaves) * 19 // 20):
        _damage(path, leaves[i] * _PAGE, b"\xff" * 64)
    assert _recovered_events(path) > 19700
    assert not glob.glob(path + ".recovered-tmp*")


@_needs_cli
def test_invalid_utf8_does_not_abort_recovery(tmp_path, monkeypatch):
    """Undecodable event text must not stop the server from starting (#216)."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_has_dbpage", lambda _: False)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    leaves = _event_leaves(path)
    _damage(path, leaves[5] * _PAGE, b"\xff" * 64)
    _damage(path, leaves[8] * _PAGE + _PAGE - 30, b"\xff\xfe\x80\x80")
    assert _recovered_events(path) > 1800
    con = sqlite3.connect(path)
    try:
        # Every installed row has to be readable by the server.
        con.execute("SELECT datastr FROM eventmodel").fetchall()
    finally:
        con.close()


def test_python_fallback_survives_damaged_last_leaf_and_index(tmp_path, monkeypatch):
    """Neither an index scan nor max(id) is available to list the ids (#217)."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=20000)
    _damage(path, _event_leaves(path)[-1] * _PAGE, bytes(_PAGE))
    for index_leaf in _pages(path, 10, b"")[2:]:
        _damage(path, index_leaf * _PAGE, bytes(_PAGE))
    assert _recovered_events(path) > 19700


def test_python_fallback_crosses_wide_id_gaps(tmp_path, monkeypatch):
    """Ids are sparse after a bucket is deleted; a bad page must not end the walk."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    con = sqlite3.connect(path)
    con.execute("UPDATE eventmodel SET id = id + 5000000 WHERE id > 1000")
    con.commit()
    con.close()
    con = sqlite3.connect(path)
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    con.execute("VACUUM")
    con.close()
    con = sqlite3.connect(path)
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    con.close()
    leaves = _event_leaves(path)
    # Last page before the gap and first page after it.
    for leaf in (leaves[len(leaves) // 2 - 1], leaves[len(leaves) // 2]):
        _damage(path, leaf * _PAGE, b"\xff" * 64)
    for index_leaf in _pages(path, 10, b"")[2:]:
        _damage(path, index_leaf * _PAGE, bytes(_PAGE))
    assert _recovered_events(path) > 1800


def test_python_fallback_loses_only_the_damaged_page(tmp_path, monkeypatch):
    """No healthy neighbour of a bad page is skipped."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    leaf = _event_leaves(path)[10]
    with open(path, "rb") as fh:
        fh.seek(leaf * _PAGE + 3)
        rows_on_leaf = int.from_bytes(fh.read(2), "big")
    _damage(path, leaf * _PAGE, b"\xff" * 64)
    assert _recovered_events(path) == 2000 - rows_on_leaf


def test_python_fallback_keeps_nonpositive_rowids(tmp_path):
    """Damage must not discard readable zero/negative ids or signed boundaries."""
    from aw_datastore.storages import sqlite_recover

    source = str(tmp_path / "source.db")
    dest = str(tmp_path / "recovered.db")
    ids = [-(2**63), *range(-1000, 1000), 2**63 - 1]
    con = sqlite3.connect(source)
    con.execute("CREATE TABLE readable (id INTEGER PRIMARY KEY, payload TEXT)")
    con.executemany(
        "INSERT INTO readable VALUES (?, ?)",
        ((key, "readable-row" * 10) for key in ids),
    )
    con.commit()
    con.close()
    leaves = _pages(source, 13, b"readable-row")
    leaf = leaves[len(leaves) // 4]
    with open(source, "rb") as fh:
        fh.seek(leaf * _PAGE + 3)
        lost = int.from_bytes(fh.read(2), "big")
    _damage(source, leaf * _PAGE, b"\xff" * 64)
    assert not is_sqlite_healthy(source)

    assert sqlite_recover._recover_with_python(source, dest)
    assert is_sqlite_healthy(dest)
    con = sqlite3.connect(dest)
    try:
        recovered = {row[0] for row in con.execute("SELECT id FROM readable")}
    finally:
        con.close()
    assert {-(2**63), -1, 0, 1, 2**63 - 1} <= recovered
    assert len(recovered) == len(ids) - lost


def test_python_fallback_keeps_sparse_rows_after_damaged_overflow(tmp_path):
    """An unreadable payload must not hide later sparse ids on the same leaf."""
    from aw_datastore.storages import sqlite_recover

    source = str(tmp_path / "source.db")
    dest = str(tmp_path / "recovered.db")
    con = sqlite3.connect(source)
    con.execute("CREATE TABLE readable (id INTEGER PRIMARY KEY, payload TEXT)")
    con.executemany(
        "INSERT INTO readable VALUES (?, ?)",
        [(1000, "first"), (2000, "x" * 20000), (3000, "last")],
    )
    con.commit()
    con.close()
    with open(source, "rb") as fh:
        data = fh.read()
    overflow = next(
        p
        for p in range(1, len(data) // _PAGE)
        if data[p * _PAGE + 4 : (p + 1) * _PAGE] == b"x" * (_PAGE - 4)
        and int.from_bytes(data[p * _PAGE : p * _PAGE + 4], "big") != 0
    )
    _damage(source, overflow * _PAGE, bytes(4))
    con = sqlite3.connect(source)
    try:
        assert con.execute("SELECT payload FROM readable WHERE id=3000").fetchone()
        with pytest.raises(sqlite3.DatabaseError):
            con.execute("SELECT payload FROM readable WHERE id=2000").fetchone()
    finally:
        con.close()

    assert sqlite_recover._recover_with_python(source, dest)
    con = sqlite3.connect(dest)
    try:
        assert con.execute("SELECT * FROM readable ORDER BY id").fetchall() == [
            (1000, "first"),
            (3000, "last"),
        ]
    finally:
        con.close()


def test_python_fallback_finds_every_page_between_damaged_ones(tmp_path, monkeypatch):
    """Widely spaced ids: each healthy page must be found, not probed for."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    con = sqlite3.connect(path)
    con.execute("UPDATE eventmodel SET id = -id")
    con.execute("UPDATE eventmodel SET id = -id * 1000")
    con.commit()
    con.execute("VACUUM")
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    con.close()
    leaves = _event_leaves(path)
    lost = 0
    with open(path, "rb") as fh:
        data = fh.read()
    # Isolated healthy pages inside a long damaged range.
    for i in set(range(1, 21)) - {4, 7, 12}:
        leaf = leaves[i]
        lost += int.from_bytes(data[leaf * _PAGE + 3 : leaf * _PAGE + 5], "big")
        _damage(path, leaf * _PAGE, b"\xff" * 64)
    for index_leaf in _pages(path, 10, b"")[2:]:
        _damage(path, index_leaf * _PAGE, bytes(_PAGE))
    assert _recovered_events(path) == 2000 - lost


def test_python_fallback_is_not_led_astray_by_a_garbage_rowid(tmp_path, monkeypatch):
    """A damaged row that claims a huge rowid must not hide the pages after it."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    _checkpoint_and_close(path)
    leaves = _event_leaves(path)
    with open(path, "rb") as fh:
        data = fh.read()
    page = data[leaves[5] * _PAGE : (leaves[5] + 1) * _PAGE]
    rows = int.from_bytes(page[3:5], "big")
    last = int.from_bytes(page[8 + 2 * (rows - 1) : 10 + 2 * (rows - 1)], "big")
    # Payload size, a rowid near 2**63, and a record of five NULLs.
    cell = bytes([6]) + b"\xbf" + b"\xff" * 7 + b"\x7f" + bytes([6, 0, 0, 0, 0, 0])
    _damage(path, leaves[5] * _PAGE + last, cell)
    lost = int.from_bytes(data[leaves[6] * _PAGE + 3 : leaves[6] * _PAGE + 5], "big")
    _damage(path, leaves[6] * _PAGE, bytes(_PAGE))
    assert _recovered_events(path) == 2000 - lost - 1


def test_python_fallback_ends_on_a_half_written_page(tmp_path, monkeypatch):
    """Rows of a half-written page can come back with rowid 0, which is no way back."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    opened = 0
    open_ro = sqlite_recover._open_ro

    def counting_open_ro(path):
        nonlocal opened
        opened += 1
        assert opened < 5000, "recovery reads the same rows again and again"
        return open_ro(path)

    monkeypatch.setattr(sqlite_recover, "_open_ro", counting_open_ro)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    _checkpoint_and_close(path)
    leaves = _event_leaves(path)
    with open(path, "rb") as fh:
        data = fh.read()
    lost = sum(
        int.from_bytes(data[leaf * _PAGE + 3 : leaf * _PAGE + 5], "big")
        for leaf in leaves[20:22]
    )
    _damage(path, leaves[20] * _PAGE + 100, bytes(_PAGE - 100))
    _damage(path, leaves[21] * _PAGE, bytes(_PAGE))
    assert _recovered_events(path) == 2000 - lost


def test_python_fallback_does_not_try_every_rowid_of_a_dead_table(
    tmp_path, monkeypatch
):
    """With a damaged root page nothing is readable: one read per page is enough."""
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=5000)
    con = sqlite3.connect(path)
    (root,) = con.execute(
        "SELECT rootpage FROM sqlite_master WHERE name = 'eventmodel'"
    ).fetchone()
    con.close()
    # In a large file the level below the root still lists the pages.
    starts = sqlite_recover._page_start_rowids(path)
    monkeypatch.setattr(sqlite_recover, "_page_start_rowids", lambda _: starts)
    _damage(path, (root - 1) * _PAGE, bytes(_PAGE))

    opened = 0
    open_ro = sqlite_recover._open_ro

    def counting_open_ro(path):
        nonlocal opened
        opened += 1
        return open_ro(path)

    monkeypatch.setattr(sqlite_recover, "_open_ro", counting_open_ro)
    monkeypatch.setattr(sqlite_recover, "_MAX_FAILED_PROBES", 100)
    sqlite_recover._recover_with_python(path, str(tmp_path / "out.db"))
    assert opened < 100 + 5 * len(starts) + 1100  # 1,024 for the two open-ended ranges


def test_python_fallback_resumes_after_a_long_dead_stretch(tmp_path, monkeypatch):
    """Giving up on single rowids must not cost the healthy pages that follow."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    monkeypatch.setattr(sqlite_recover, "_MAX_FAILED_PROBES", 50)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    leaves = _event_leaves(path)
    with open(path, "rb") as fh:
        data = fh.read()
    lost = 0
    for leaf in leaves[5:15]:
        lost += int.from_bytes(data[leaf * _PAGE + 3 : leaf * _PAGE + 5], "big")
        _damage(path, leaf * _PAGE, bytes(_PAGE))
    assert _recovered_events(path) == 2000 - lost


def test_python_fallback_keeps_good_rows_of_a_page_after_a_long_dead_stretch(
    tmp_path, monkeypatch
):
    """Once the failed-probe budget is spent, the page right after the damage
    must still give up its readable rows when one payload on it is bad."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    monkeypatch.setattr(sqlite_recover, "_MAX_FAILED_PROBES", 50)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    leaves = _event_leaves(path)
    with open(path, "rb") as fh:
        data = fh.read()
    counts = [
        int.from_bytes(data[leaf * _PAGE + 3 : leaf * _PAGE + 5], "big")
        for leaf in leaves
    ]
    # The second event of the page that follows the dead stretch.
    big_id = sum(counts[:15]) + 2
    con = sqlite3.connect(path)
    con.execute(
        "UPDATE eventmodel SET datastr = ? WHERE id = ?",
        ('{"app": "t", "title": "' + "x" * 20000 + '"}', big_id),
    )
    con.commit()
    con.close()
    _checkpoint_and_close(path)
    with open(path, "rb") as fh:
        data = fh.read()
    overflow = next(
        p
        for p in range(1, len(data) // _PAGE)
        if data[p * _PAGE + 4 : (p + 1) * _PAGE] == b"x" * (_PAGE - 4)
        and int.from_bytes(data[p * _PAGE : p * _PAGE + 4], "big") != 0
    )
    _damage(path, overflow * _PAGE, bytes(4))
    leaves = _event_leaves(path)
    lost = 0
    for leaf in leaves[5:15]:
        lost += int.from_bytes(data[leaf * _PAGE + 3 : leaf * _PAGE + 5], "big")
        _damage(path, leaf * _PAGE, bytes(_PAGE))
    assert _recovered_events(path) == 2000 - lost - 1


def test_events_with_invalid_utf8_are_repaired_not_fatal(tmp_path):
    """.recover copies damaged text as it is; the server has to be able to read it."""
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=30)
    con = sqlite3.connect(path)
    # {"app": "\\xff"} and {\\xff
    con.execute(
        "UPDATE eventmodel SET datastr = CAST(x'7b22617070223a2022ff227d' AS TEXT)"
        " WHERE id = 7"
    )
    con.execute("UPDATE eventmodel SET datastr = CAST(x'7bff' AS TEXT) WHERE id = 8")
    con.commit()
    con.close()
    sqlite_recover._drop_unreadable_events(path)
    con = sqlite3.connect(path)
    try:
        rows = dict(con.execute("SELECT id, datastr FROM eventmodel").fetchall())
    finally:
        con.close()
    assert len(rows) == 29
    assert rows[7] == '{"app": "\ufffd"}'


def test_events_with_durations_the_server_cannot_read_are_dropped(tmp_path):
    """Damaged bytes in the duration column read back as NaN, inf or 1e300."""
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=30)
    con = sqlite3.connect(path)
    con.execute("UPDATE eventmodel SET duration = 'nan' WHERE id = 3")
    con.execute("UPDATE eventmodel SET duration = 9e999 WHERE id = 4")
    con.execute("UPDATE eventmodel SET duration = 1e300 WHERE id = 5")
    con.execute("UPDATE eventmodel SET duration = -1e300 WHERE id = 6")
    con.commit()
    con.close()
    sqlite_recover._drop_unreadable_events(path)
    con = sqlite3.connect(path)
    try:
        ids = {r[0] for r in con.execute("SELECT id FROM eventmodel")}
    finally:
        con.close()
    assert ids.isdisjoint({3, 4, 5, 6})
    assert len(ids) == 26


def test_dump_is_kept_when_the_row_copy_only_adds_garbage(tmp_path, monkeypatch):
    """Events that are dropped later must not decide which copy is better."""
    from aw_datastore.storages import sqlite_recover

    dump = str(tmp_path / "dump.db")
    copy = str(tmp_path / "copy.db")
    _seed_peewee_db(dump, n_events=20)
    _seed_peewee_db(copy, n_events=25)
    con = sqlite3.connect(copy)
    con.execute("UPDATE eventmodel SET datastr = '{' WHERE id <= 10")
    con.commit()
    con.close()

    def fake_row_copy(_src, dest):
        shutil.copy(copy, dest)
        return True

    monkeypatch.setattr(sqlite_recover, "_recover_with_python", fake_row_copy)
    sqlite_recover._keep_python_copy_if_better("unused", dump)
    assert _counts(dump)[0] == "20"


def test_python_fallback_survives_a_separator_at_the_largest_rowid(tmp_path):
    """A damaged separator key must not produce a rowid SQLite cannot bind."""
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    page = bytearray(_PAGE)
    page[0] = 5  # interior table page with one cell at offset 100
    page[3:5] = (1).to_bytes(2, "big")
    page[12:14] = (100).to_bytes(2, "big")
    page[104:113] = b"\xbf" + b"\xff" * 8  # 2**63 - 1
    with open(path, "ab") as fh:
        fh.write(page)
    _damage(path, _event_leaves(path)[5] * _PAGE, bytes(_PAGE))
    dest = str(tmp_path / "out.db")
    assert sqlite_recover._recover_with_python(path, dest)
    assert int(_counts(dest)[0]) > 1900


def test_recovery_leaves_out_events_the_server_cannot_read(tmp_path):
    """One event with broken JSON makes every query on its bucket fail."""
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    con = sqlite3.connect(path)
    con.execute("UPDATE eventmodel SET datastr = '{\"app\": ' WHERE id = 7")
    con.execute("UPDATE eventmodel SET timestamp = 'x' WHERE id = 8")
    con.commit()
    con.close()
    _checkpoint_and_close(path)
    leaf = _event_leaves(path)[20]
    with open(path, "rb") as fh:
        fh.seek(leaf * _PAGE + 3)
        lost = int.from_bytes(fh.read(2), "big")
    _damage(path, leaf * _PAGE, bytes(_PAGE))
    store = PeeweeStorage(testing=True, filepath=path)
    assert len(store.get_events("aw-watcher-window", limit=-1)) == 2000 - lost - 2
    _db.close()


@pytest.mark.parametrize("left_over", [0, 100])
def test_recovers_a_file_whose_end_is_missing(tmp_path, monkeypatch, left_over):
    """SQLite reads nothing at all from a file shorter than its header says."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    _checkpoint_and_close(path)
    with open(path, "rb") as fh:
        data = fh.read()
    keep = len(data) // _PAGE - 5
    lost = sum(
        int.from_bytes(data[leaf * _PAGE + 3 : leaf * _PAGE + 5], "big")
        for leaf in _event_leaves(path)
        if leaf >= keep
    )
    assert 0 < lost < 1000
    os.truncate(path, keep * _PAGE + left_over)
    assert not is_sqlite_healthy(path)
    assert _recovered_events(path) == 2000 - lost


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


def _break_beyond_repair(path: str) -> None:
    """Damage the schema page, so that no recovery can read anything."""
    _damage(path, 100, b"\xff" * (_PAGE - 100))


@pytest.mark.parametrize("wal", [b"", b"unreadable log"])
def test_failed_starts_share_one_copy_of_the_damaged_file(tmp_path, monkeypatch, wal):
    """Each start that could not recover used to add another full copy (#216)."""
    from aw_datastore.storages import sqlite_recover

    # .recover finds something in any file.
    monkeypatch.setattr(sqlite_recover, "_has_dbpage", lambda _: False)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path)
    _break_beyond_repair(path)
    if wal:
        with open(path + "-wal", "wb") as fh:
            fh.write(wal)
    for _ in range(3):
        with pytest.raises(SqliteRecoverError):
            maybe_recover_malformed_sqlite(path)
    (copy,) = _corrupt_sidecars(path)

    # Something else in the file: that has to be kept too.
    _damage(path, _PAGE + 10, b"changed")
    with pytest.raises(SqliteRecoverError):
        maybe_recover_malformed_sqlite(path)
    assert len(_corrupt_sidecars(path)) == 2
    assert copy in _corrupt_sidecars(path)


def test_row_copy_replaces_a_recover_result_with_fewer_events(tmp_path, monkeypatch):
    from aw_datastore.storages import sqlite_recover

    poor = str(tmp_path / "poor.db")
    _seed_peewee_db(poor, n_events=5)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    _damage(path, _event_leaves(path)[3] * _PAGE, b"\xff" * 64)

    def fake_recover(_bin, _src, dest):
        shutil.copy(poor, dest)
        return True

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: "sqlite3")
    monkeypatch.setattr(sqlite_recover, "_has_dbpage", lambda _: True)
    monkeypatch.setattr(sqlite_recover, "_recover_with_dbpage", fake_recover)
    assert _recovered_events(path) > 1900


def test_says_so_when_no_event_could_be_read(tmp_path, monkeypatch, caplog):
    """The server has to start, but must not call that a success only (#217)."""
    from aw_datastore.storages import sqlite_recover

    monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=200)
    for leaf in _event_leaves(path):
        _damage(path, leaf * _PAGE, b"\xff" * _PAGE)
    assert _recovered_events(path) == 0
    (copy,) = _corrupt_sidecars(path)
    errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert len(errors) == 1
    assert copy in errors[0]


def test_damaged_bucket_rows_do_not_break_the_bucket_list(tmp_path):
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=5)
    con = sqlite3.connect(path)
    con.execute(
        "INSERT INTO bucketmodel SELECT 2, CAST(x'61ff' AS TEXT), 'no date', "
        "CAST(x'62ff' AS TEXT), type, client, hostname, '{' FROM bucketmodel"
    )
    # Its id is the same as the one above once that is repaired.
    con.execute(
        "INSERT INTO bucketmodel SELECT 3, 'a\ufffd', created, "
        "name, type, client, hostname, NULL FROM bucketmodel WHERE key = 1"
    )
    before = con.execute("SELECT * FROM bucketmodel WHERE key IN (1, 3)").fetchall()
    con.commit()
    con.close()
    sqlite_recover._repair_buckets(path)
    con = sqlite3.connect(path)
    assert (
        before
        == con.execute("SELECT * FROM bucketmodel WHERE key IN (1, 3)").fetchall()
    )
    con.close()
    store = PeeweeStorage(testing=True, filepath=path)
    try:
        buckets = store.buckets()
    finally:
        _db.close()
    assert set(buckets) == {"aw-watcher-window", "a\ufffd", "recovered-2"}
    assert buckets["recovered-2"]["name"] == "b\ufffd"
    assert buckets["recovered-2"]["data"] == {}


@_needs_cli
def test_dump_that_takes_too_long_is_stopped(tmp_path, monkeypatch):
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=5)
    monkeypatch.setattr(sqlite_recover, "RECOVER_TIMEOUT_SEC", 0)
    # The dump never gets to its end by itself.
    monkeypatch.setattr(
        sqlite_recover, "sanitize_dump_lines", lambda lines: iter(lambda: b";\n", b"")
    )
    with pytest.raises(SqliteRecoverError, match="timed out"):
        sqlite_recover._recover_with_dump("sqlite3", path, str(tmp_path / "out.db"))


@_needs_cli
@pytest.mark.parametrize("damaged", [False, True])
def test_dump_finishing_at_timeout_keeps_completed_result(
    tmp_path, monkeypatch, damaged
):
    """The deadline callback can run after both real sqlite3 processes exit."""
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    if damaged:
        _damage(path, _event_leaves(path)[3] * _PAGE, b"\xff" * 64)

    class DeadlineAfterWait:
        def __init__(self, _seconds, callback):
            self.callback = callback

        def start(self):
            pass

        def cancel(self):
            # _recover_with_dump calls this just after waiting for both children.
            self.callback()

    monkeypatch.setattr(sqlite_recover.threading, "Timer", DeadlineAfterWait)
    dest = str(tmp_path / "out.db")
    assert sqlite_recover._recover_with_dump(shutil.which("sqlite3"), path, dest)
    store = PeeweeStorage(testing=True, filepath=dest)
    try:
        events = store.get_events("aw-watcher-window", limit=-1)
        assert len(events) > 0 if damaged else len(events) == 2000
    finally:
        _db.close()


@_needs_cli
@pytest.mark.parametrize("method", ["_recover_with_dump", "_recover_with_dbpage"])
def test_cli_does_not_change_the_copy_of_the_original(tmp_path, method):
    """The sqlite3 CLI merges a WAL into the file it reads, unless told not to."""
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    con = sqlite3.connect(path)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("CREATE TABLE t(a)")
    con.execute("INSERT INTO t VALUES (1)")
    con.commit()
    copy = _copy_aside(path)
    con.close()

    def content():
        with open(copy, "rb") as db, open(copy + "-wal", "rb") as wal:
            return db.read(), wal.read()

    before = content()
    out = str(tmp_path / "out.db")
    done = getattr(sqlite_recover, method)(shutil.which("sqlite3"), copy, out)
    assert content() == before
    if done:  # .recover is missing from many builds
        con = sqlite3.connect(out)
        assert con.execute("SELECT a FROM t").fetchall() == [(1,)]
        con.close()


@_needs_cli
def test_recover_with_invalid_utf8_gives_a_database_the_server_can_read(tmp_path):
    """Runs the real .recover where the sqlite3 CLI has it, otherwise .dump."""
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=2000)
    with open(path, "rb") as fh:
        name_at = fh.read().index(b"currentwindow")
    _damage(path, name_at, b"\xff\xfe")
    leaves = _event_leaves(path)
    _damage(path, leaves[5] * _PAGE, b"\xff" * 64)
    _damage(path, leaves[8] * _PAGE + _PAGE - 30, b"\xff\xfe\x80\x80")
    assert _recovered_events(path) > 1800
    store = PeeweeStorage(testing=True, filepath=path)
    try:
        assert store.buckets()["aw-watcher-window"]["type"].endswith("rrentwindow")
        assert len(store.get_events("aw-watcher-window", limit=-1)) > 1800
    finally:
        _db.close()


@pytest.mark.parametrize("cli", [False, True])
@pytest.mark.parametrize("scratch_full", [False, True])
def test_hot_journal_recovery_preserves_original_and_reuses_it(
    tmp_path, monkeypatch, cli, scratch_full
):
    """A crashed transaction must be rolled back only on a disposable copy."""
    import sys
    from pathlib import Path

    from aw_datastore.storages import sqlite_recover

    if cli and shutil.which("sqlite3") is None:
        pytest.skip("needs the sqlite3 CLI")
    if not cli:
        monkeypatch.setattr(sqlite_recover, "_sqlite_bin", lambda: None)
    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=200)
    # Spill an uncommitted transaction to disk, then crash without close/rollback.
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import os, sqlite3, sys; "
            "c = sqlite3.connect(sys.argv[1]); "
            "c.execute('PRAGMA journal_mode=DELETE'); "
            "c.execute('PRAGMA cache_size=1'); "
            "c.execute('BEGIN IMMEDIATE'); "
            "c.execute(\"UPDATE eventmodel SET datastr = ?\", ('x' * 20000,)); "
            "os._exit(0)",
            path,
        ],
        check=True,
    )
    before = [Path(path + suffix).read_bytes() for suffix in ("", "-journal")]
    assert before[1][:8] == bytes.fromhex("d9d505f920a163d7")
    copy = _copy_aside(path)
    if scratch_full:
        import errno

        copy2 = shutil.copy2

        def no_space_for_scratch(src, dest, *args, **kwargs):
            if Path(dest).name == "source.db":
                raise OSError(errno.ENOSPC, "No space left on device")
            return copy2(src, dest, *args, **kwargs)

        monkeypatch.setattr(shutil, "copy2", no_space_for_scratch)
        for _ in range(2):
            with pytest.raises(SqliteRecoverError, match="No space left on device"):
                maybe_recover_malformed_sqlite(path)
            assert [Path(path + s).read_bytes() for s in ("", "-journal")] == before
            assert [Path(copy + s).read_bytes() for s in ("", "-journal")] == before
            assert _copy_aside(path) == copy
            assert _corrupt_sidecars(path) == [copy]
            assert not Path(path + ".recovered-tmp").exists()
        return
    for attempt in range(2):
        dest = str(tmp_path / f"out-{attempt}.db")
        assert sqlite_recover._try_recover(copy, dest)
        assert [Path(copy + s).read_bytes() for s in ("", "-journal")] == before
        assert _copy_aside(path) == copy
        store = PeeweeStorage(testing=True, filepath=dest)
        try:
            assert store.get_eventcount("aw-watcher-window") == 200
            assert len(store.get_events("aw-watcher-window", limit=-1)) == 200
        finally:
            _db.close()
    assert len(_corrupt_sidecars(path)) == 1


def test_bucket_repair_chooses_unused_fallback_id(tmp_path):
    """Both the decoded ID and recovered-<key> can already belong to a bucket."""
    from aw_datastore.storages import sqlite_recover

    path = str(tmp_path / "a.db")
    _seed_peewee_db(path, n_events=5)
    con = sqlite3.connect(path)
    # An unrelated repair before the collision must survive too.
    con.execute("UPDATE bucketmodel SET datastr = '{' WHERE key = 1")
    con.execute(
        "INSERT INTO bucketmodel SELECT 2, CAST(x'61ff' AS TEXT), 'bad date', "
        "CAST(x'62ff' AS TEXT), type, client, hostname, '{' "
        "FROM bucketmodel WHERE key = 1"
    )
    for key, bucket_id in [(3, "a\ufffd"), (4, "recovered-2"), (5, "recovered-2-1")]:
        con.execute(
            "INSERT INTO bucketmodel SELECT ?, ?, created, name, type, client, "
            "hostname, '{}' FROM bucketmodel WHERE key = 1",
            (key, bucket_id),
        )
    con.commit()
    con.close()
    sqlite_recover._repair_buckets(path)
    store = PeeweeStorage(testing=True, filepath=path)
    try:
        buckets = store.buckets()
        assert len(buckets) == 5
        assert buckets["recovered-2-2"]["name"] == "b\ufffd"
        assert buckets["aw-watcher-window"]["data"] == {}
        assert store.get_eventcount("aw-watcher-window") == 5
    finally:
        _db.close()
