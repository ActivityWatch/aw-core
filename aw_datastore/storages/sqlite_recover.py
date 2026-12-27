"""Recover a malformed SQLite file so aw-server can start instead of restart-looping.

Ubuntu/Debian sqlite3 is often built without ``SQLITE_ENABLE_DBPAGE_VTAB``, so
the shell ``.recover`` command fails with ``no such table: sqlite_dbpage``.
macOS sqlite3 usually has dbpage and ``.recover`` is the better tool (it
restored 148k events on a real corrupt ``peewee-sqlite.v2.db``).

This module tries, in order:

1. ``sqlite3 .recover`` when dbpage is available
2. Otherwise both ``sqlite3 .bail off .dump`` (with ``ROLLBACK`` rewritten to
   ``COMMIT``) and a pure-Python schema + row copy, keeping whichever has more
   events. ``.dump`` drops everything between two damaged pages. Without the
   sqlite3 CLI (Windows) only the row copy runs.
3. Reconstruct any ``eventmodel.bucket_id`` rows missing from ``bucketmodel``

The original file is copied aside as ``<path>.corrupt-<UTC>`` before replacement.
Disable with ``AW_SQLITE_AUTO_RECOVER=0``.

Nothing is replaced while another server uses the database: each one holds
``<path>.lock`` for as long as it runs (see ``hold_in_use_lock``).
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import sqlite3
import stat
import subprocess
from datetime import datetime, timedelta, timezone

import iso8601

logger = logging.getLogger(__name__)

AUTO_RECOVER_ENV = "AW_SQLITE_AUTO_RECOVER"
RECOVER_TIMEOUT_SEC = 300
# How long a starting server waits for another one that is ending a repair.
IN_USE_TIMEOUT_SEC = 30


class SqliteRecoverError(RuntimeError):
    """Raised when the database is malformed and recovery did not succeed."""


def auto_recover_enabled() -> bool:
    val = os.environ.get(AUTO_RECOVER_ENV, "1").strip().lower()
    return val not in {"0", "false", "no", "off"}


def _is_lock_error(exc: sqlite3.Error) -> bool:
    """True for SQLITE_BUSY / SQLITE_LOCKED: the file is in use, not damaged."""
    code = getattr(exc, "sqlite_errorcode", None)  # Python 3.11+
    if code is not None:
        return code & 0xFF in (5, 6)  # SQLITE_BUSY, SQLITE_LOCKED (+ extended)
    msg = str(exc).lower()
    return "database is locked" in msg or "database table is locked" in msg


def _open_in_use_lock(path: str, timeout: float) -> sqlite3.Connection:
    # An empty SQLite file, because SQLite's shared and exclusive locks work the
    # same on every platform and end with the process. The database's own locks
    # can't tell: aw-server closes its connections between requests.
    return sqlite3.connect(
        path + ".lock",
        timeout=timeout,
        isolation_level=None,
        check_same_thread=False,
    )


def hold_in_use_lock(path: str) -> sqlite3.Connection | None:
    """Mark ``path`` as in use until the returned connection is closed.

    Any number of processes can hold the mark. Raises if another server is still
    repairing the file. Returns None if the lock file could not be used (e.g. the
    disk is full), which must not keep the server from starting.
    """
    con = None
    try:
        con = _open_in_use_lock(path, timeout=IN_USE_TIMEOUT_SEC)
        con.execute("BEGIN")
        con.execute("SELECT * FROM sqlite_master").fetchall()  # takes the lock
        return con
    except sqlite3.Error as exc:
        if con is not None:
            con.close()
        if _is_lock_error(exc):
            raise SqliteRecoverError(
                f"Another ActivityWatch server is repairing {path}. "
                "Start this one again when it is done."
            ) from exc
        logger.warning("Could not mark %s as in use: %s", path, exc)
        return None


def _keep_others_off(path: str) -> sqlite3.Connection | None:
    """Reserve ``path`` until the returned connection is closed.

    Raises if another server is using it already.
    """
    con = None
    try:
        con = _open_in_use_lock(path, timeout=0)
        con.execute("BEGIN EXCLUSIVE")
        return con
    except sqlite3.Error as exc:
        if con is not None:
            con.close()
        if _is_lock_error(exc):
            raise SqliteRecoverError(
                f"{path} is damaged, but another ActivityWatch server is using or "
                "repairing it. It was left as it is. Stop the other server and "
                "start this one again to repair it."
            ) from exc
        logger.warning("Could not check whether %s is in use: %s", path, exc)
        return None


def is_sqlite_healthy(path: str) -> bool:
    """Return True if path is missing (will be created) or PRAGMA quick_check is ok.

    Raises SqliteRecoverError if another connection holds the file locked, since
    the check could not run and the file must not be treated as malformed.
    """
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return True
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            # mmap_size enables kernel readahead in both directions instead of the
            # backward-only pread that SQLite's checkTreePage uses, cutting cold-cache
            # quick_check from ~6 s to ~1.6 s on a 450 MB database. (#181)
            con.execute("PRAGMA mmap_size=2147483648")
            row = con.execute("PRAGMA quick_check").fetchone()
            return bool(row) and str(row[0]).lower() == "ok"
        finally:
            con.close()
    except sqlite3.Error as exc:
        if _is_lock_error(exc):
            raise SqliteRecoverError(
                f"Could not check {path}: the database is locked by another "
                f"process ({exc}). It was left as it is."
            ) from exc
        return False


def maybe_recover_malformed_sqlite(path: str) -> str | None:
    """If ``path`` is malformed, preserve it and replace with a recovered copy.

    Returns the sidecar path when recovery ran, otherwise None.
    """
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return None
    if is_sqlite_healthy(path):
        return None
    if not auto_recover_enabled():
        raise SqliteRecoverError(
            _manual_instructions(path)
            + f"\nAuto-recovery disabled via {AUTO_RECOVER_ENV}=0."
        )
    lock = _keep_others_off(path)
    try:
        # Another server may have repaired it since the check above.
        if is_sqlite_healthy(path):
            return None
        return _recover(path)
    finally:
        if lock is not None:
            lock.close()


def _recover(path: str) -> str:
    sidecar = _copy_aside(path)
    logger.warning(
        "SQLite database %s is malformed; original copied to %s. Attempting recovery.",
        path,
        sidecar,
    )
    tmp_dest = path + ".recovered-tmp"
    _remove_if_exists(tmp_dest)
    try:
        _prepare_recovery_file(path, tmp_dest)
        recovered = _try_recover(sidecar, tmp_dest)
        if (
            not recovered
            or not os.path.exists(tmp_dest)
            or os.path.getsize(tmp_dest) == 0
        ):
            raise SqliteRecoverError("recovery produced no database file")
        _drop_unreadable_events(tmp_dest)
        _reconstruct_missing_buckets(tmp_dest)
        if not is_sqlite_healthy(tmp_dest):
            raise SqliteRecoverError("recovered file still fails PRAGMA quick_check")
        _assert_recovered_schema(tmp_dest)
        _replace_live_db(path, tmp_dest)
    except Exception as exc:
        _remove_if_exists(tmp_dest)
        _restore_sidecars(path, sidecar)
        if isinstance(exc, SqliteRecoverError):
            raise SqliteRecoverError(
                f"Failed to recover {path} (original preserved at {sidecar}): {exc}\n"
                + _manual_instructions(sidecar)
            ) from exc
        raise SqliteRecoverError(
            f"Failed to recover {path} (original preserved at {sidecar}): {exc}\n"
            + _manual_instructions(sidecar)
        ) from exc
    event_count, bucket_count = _counts(path)
    logger.warning(
        "SQLite recovery succeeded for %s (%s events, %s buckets). Original at %s.",
        path,
        event_count,
        bucket_count,
        sidecar,
    )
    return sidecar


def sanitize_dump_sql(sql: str) -> str:
    """Turn a ``.dump`` of a corrupt DB into SQL that can be loaded."""
    lines: list[str] = []
    for line in sql.splitlines():
        stripped = line.lstrip()
        # sqlite3 .dump inserts `/****** CORRUPTION ERROR *******/` comments
        # on bad pages. Drop those comments only — a payload containing the
        # same words (window title, JSON) must still load.
        if stripped.startswith("/*") and "CORRUPTION ERROR" in line:
            continue
        if line.startswith("ROLLBACK;"):
            lines.append("COMMIT;")
            continue
        lines.append(line)
    return "\n".join(lines) + "\n"


def _sqlite_bin() -> str | None:
    return shutil.which("sqlite3")


def _has_dbpage(sqlite_bin: str) -> bool:
    try:
        proc = subprocess.run(
            [
                sqlite_bin,
                ":memory:",
                "CREATE VIRTUAL TABLE temp.t USING sqlite_dbpage;",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0


def _try_recover(src: str, dest: str) -> bool:
    sqlite_bin = _sqlite_bin()
    if sqlite_bin is not None:
        if _has_dbpage(sqlite_bin) and _recover_with_dbpage(sqlite_bin, src, dest):
            return True
        try:
            dumped = _recover_with_dump(sqlite_bin, src, dest)
        except (SqliteRecoverError, OSError, ValueError) as exc:
            logger.info("CLI dump recover failed, trying Python fallback: %s", exc)
            dumped = False
        if dumped:
            _keep_python_copy_if_better(src, dest)
            return True
        _truncate(dest)
    if _recover_with_python(src, dest):
        return True
    raise SqliteRecoverError(
        "sqlite3 CLI recover/dump failed or is missing, and the Python "
        "row-copy fallback produced no database"
    )


def _keep_python_copy_if_better(src: str, dest: str) -> None:
    """Replace the ``.dump`` result in ``dest`` if a row copy saves more events."""
    alt = dest + "-rows"
    _remove_if_exists(alt)
    try:
        _prepare_recovery_file(dest, alt)
        if _recover_with_python(src, alt):
            dumped, copied = _usable(dest), _usable(alt)
            if copied > dumped:
                logger.warning(
                    "sqlite3 .dump salvaged %s events, row copy %s; using row copy",
                    dumped[0],
                    copied[0],
                )
                os.replace(alt, dest)
    except OSError as exc:
        # For example no disk space for a second copy: the dump is still usable.
        logger.info("Python row copy not compared with the dump: %s", exc)
    finally:
        _remove_if_exists(alt)


def _usable(path: str) -> tuple[int, int]:
    """Like ``_salvaged``, after dropping the events that will not be kept anyway."""
    try:
        _drop_unreadable_events(path)
    except sqlite3.Error as exc:
        logger.info("Recovered copy %s is not readable: %s", path, exc)
        return -1, -1
    return _salvaged(path)


def _salvaged(path: str) -> tuple[int, int]:
    """(events, buckets) in a recovered file; -1 for a missing/unreadable table."""
    events, buckets = (int(n) if n.isdigit() else -1 for n in _counts(path))
    return events, buckets


def _recover_with_dbpage(sqlite_bin: str, src: str, dest: str) -> bool:
    dump = subprocess.Popen(
        [sqlite_bin, src, ".recover"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    load = subprocess.Popen(
        [sqlite_bin, dest],
        stdin=dump.stdout,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    if dump.stdout is not None:
        dump.stdout.close()
    try:
        _, load_err = load.communicate(timeout=RECOVER_TIMEOUT_SEC)
        _, dump_err = dump.communicate(timeout=30)
    except subprocess.TimeoutExpired:
        dump.kill()
        load.kill()
        # Bounded reaps only: unbounded communicate() here can hang
        # PeeweeStorage.__init__ if a child ignores SIGPIPE with a full pipe.
        for proc in (dump, load):
            try:
                proc.communicate(timeout=10)
            except (subprocess.TimeoutExpired, OSError):
                pass
        logger.warning("sqlite3 .recover timed out")
        return False
    if dump.returncode != 0:
        logger.info(
            "sqlite3 .recover unavailable or failed (rc=%s): %s",
            dump.returncode,
            (dump_err or "").strip()[:300],
        )
        _truncate(dest)
        return False
    if load.returncode != 0:
        logger.info("sqlite3 .recover load failed: %s", (load_err or "").strip()[:300])
        _truncate(dest)
        return False
    return os.path.exists(dest) and os.path.getsize(dest) > 0


def _recover_with_dump(sqlite_bin: str, src: str, dest: str) -> bool:
    try:
        dump = subprocess.run(
            [sqlite_bin, src, ".bail off", ".dump"],
            capture_output=True,
            # Damaged text need not be valid UTF-8, and the server could not
            # read such a row back, so replace the bad bytes here.
            encoding="utf-8",
            errors="replace",
            timeout=RECOVER_TIMEOUT_SEC,
        )
    except subprocess.TimeoutExpired as exc:
        raise SqliteRecoverError("sqlite3 .dump timed out") from exc
    sql = sanitize_dump_sql(dump.stdout or "")
    if "CREATE TABLE" not in sql:
        raise SqliteRecoverError(
            "sqlite3 .dump produced no schema: " + (dump.stderr or "").strip()[:300]
        )
    try:
        load = subprocess.run(
            [sqlite_bin, dest],
            input=sql,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=RECOVER_TIMEOUT_SEC,
        )
    except subprocess.TimeoutExpired as exc:
        raise SqliteRecoverError("sqlite3 dump load timed out") from exc
    if load.returncode != 0:
        raise SqliteRecoverError(
            f"sqlite3 dump load failed (rc={load.returncode}): "
            + (load.stderr or "").strip()[:300]
        )
    if dump.returncode not in (0, 1):
        # rc=1 is common on corrupt dumps; rc=0 also happens with .bail off.
        logger.info(
            "sqlite3 .dump rc=%s stderr=%s",
            dump.returncode,
            (dump.stderr or "").strip()[:200],
        )
    return os.path.exists(dest) and os.path.getsize(dest) > 0


def _drop_unreadable_events(path: str) -> None:
    """Drop events that the server cannot decode, and repair their text if possible.

    One of them in a bucket is enough for every query on that bucket to fail.
    """
    con = sqlite3.connect(path)
    bad = []
    garbled = []
    try:
        if "eventmodel" not in _table_names(con):
            return
        # .recover copies text that is not valid UTF-8 as it is. Reading it as
        # str would raise here, and later on every request to the server.
        con.text_factory = bytes
        for rowid, *raw in con.execute(
            "SELECT rowid, timestamp, duration, datastr FROM eventmodel"
        ):
            values = [
                v.decode("utf-8", errors="replace") if isinstance(v, bytes) else v
                for v in raw
            ]
            if not _is_readable_event(*values):
                bad.append((rowid,))
            elif values[2].encode() != raw[2]:
                garbled.append((values[2], rowid))
        con.executemany("UPDATE eventmodel SET datastr=? WHERE rowid=?", garbled)
        con.executemany("DELETE FROM eventmodel WHERE rowid=?", bad)
        con.commit()
    finally:
        con.close()
    if bad:
        logger.warning("Left out %s damaged event(s)", len(bad))


def _is_readable_event(timestamp, duration, datastr) -> bool:
    try:
        iso8601.parse_date(timestamp)
        # The server builds a timedelta from this: NaN, inf and huge doubles
        # (which damaged REAL bytes often decode to) fail there, not in float().
        timedelta(seconds=float(duration))
        return isinstance(json.loads(datastr), dict)
    except (iso8601.ParseError, TypeError, ValueError, OverflowError):
        return False


def _ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _open_ro(path: str) -> sqlite3.Connection:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    # SQLite refuses every read from a file that is shorter than its header says,
    # unless this is on. Nothing is written: the connection is read-only.
    con.execute("PRAGMA writable_schema=ON")
    # Keep rows with damaged text, in a form the server can read back.
    con.text_factory = lambda raw: raw.decode("utf-8", errors="replace")
    return con


def _recover_with_python(src: str, dest: str) -> bool:
    """Copy schema + surviving rows without the sqlite3 CLI.

    Used on Windows CI (no sqlite3.exe) and as a last resort when CLI recover
    fails. A poisoned connection is reopened after each DatabaseError.
    """
    _truncate(dest)
    src_con = _open_ro(src)
    dest_con = sqlite3.connect(dest)
    src_closed = False
    try:
        try:
            tables = src_con.execute(
                "SELECT name, sql FROM sqlite_master "
                "WHERE type='table' AND name NOT LIKE 'sqlite_%' AND sql IS NOT NULL"
            ).fetchall()
            indexes = src_con.execute(
                "SELECT sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
            ).fetchall()
        except sqlite3.Error as exc:
            logger.info("Python recover cannot read sqlite_master: %s", exc)
            _truncate(dest)
            return False
        if not tables:
            _truncate(dest)
            return False
        created: list[str] = []
        for _name, sql in tables:
            try:
                dest_con.execute(sql)
                created.append(_name)
            except sqlite3.Error as exc:
                logger.info(
                    "Python recover: skipping uncreatable table %s: %s", _name, exc
                )
        dest_con.commit()
        src_con.close()
        src_closed = True
        copied = 0
        for name in created:
            copied += _copy_table_rows(src, dest_con, name)
        for (sql,) in indexes:
            try:
                dest_con.execute(sql)
            except sqlite3.Error:
                continue
        dest_con.commit()
        logger.info("Python recover copied %s row(s) from %s", copied, src)
        return os.path.exists(dest) and os.path.getsize(dest) > 0
    except sqlite3.Error as exc:
        logger.info("Python recover failed: %s", exc)
        _truncate(dest)
        return False
    finally:
        if not src_closed:
            src_con.close()
        try:
            dest_con.close()
        except sqlite3.Error:
            pass


def _copy_table_rows(src: str, dest_con: sqlite3.Connection, table: str) -> int:
    ident = _ident(table)
    src_con = _open_ro(src)
    try:
        cols = [row[1] for row in src_con.execute(f"PRAGMA table_info({ident})")]
        if not cols:
            return 0
        col_list = ", ".join(_ident(c) for c in cols)
        placeholders = ", ".join("?" for _ in cols)
        insert_sql = (
            f"INSERT OR IGNORE INTO {ident} ({col_list}) VALUES ({placeholders})"
        )
        try:
            rows = src_con.execute(f"SELECT {col_list} FROM {ident}").fetchall()
            dest_con.executemany(insert_sql, rows)
            dest_con.commit()
            return len(rows)
        except sqlite3.Error:
            dest_con.rollback()
    finally:
        src_con.close()
    return _copy_rows_around_damage(src, dest_con, ident, col_list, insert_sql)


_MAX_ROWID = 2**63 - 1
# Unreadable rowids to step over one at a time before giving up on a page whose
# rowids are too far apart to try each one.
_LINEAR_SKIPS = 256
# A page holds far fewer rows than this. Pages spanning more rowids are sparse.
_MAX_PROBES = 4096
# Rowids that failed one after the other (about a second) before pages are only
# read whole. With a damaged root page no rowid can be read, and trying each of
# millions would hold up the start for minutes.
_MAX_FAILED_PROBES = 20000
# Once that is spent, each page still gets this many failed rowids in a row, so a
# page with a few bad payloads gives up its readable rows after a dead stretch.
_SPENT_PAGE_PROBES = 4


def _varint(buf: bytes) -> int:
    """Decode the 1-9 byte SQLite varint at the start of ``buf`` as a signed integer."""
    value = 0
    for i in range(9):
        byte = buf[i]
        if i == 8:
            value = (value << 8) | byte
        else:
            value = (value << 7) | (byte & 0x7F)
            if not byte & 0x80:
                break
    return value - 2**64 if value >= 2**63 else value


def _page_start_rowids(path: str) -> list[int]:
    """Rowids at which some table leaf page may start, sorted.

    Read from the separator keys in the interior table b-tree pages of the
    database and its WAL. Entries of other tables are included and harmless.
    """
    starts: set[int] = set()
    with open(path, "rb") as fh:
        size = int.from_bytes(fh.read(18)[16:18], "big")
    size = 65536 if size == 1 else size
    if size < 512:
        return []
    for name, offset, gap in ((path, 0, 0), (path + "-wal", 32, 24)):
        if not os.path.exists(name):
            continue
        with open(name, "rb") as fh:
            fh.seek(offset)
            while len(frame := fh.read(gap + size)) == gap + size:
                page = frame[gap:]
                if page[0] != 5:  # interior table b-tree page
                    continue
                cells = int.from_bytes(page[3:5], "big")
                for i in range(min(cells, (size - 12) // 2)):
                    at = int.from_bytes(page[12 + 2 * i : 14 + 2 * i], "big")
                    last = _varint(page[at + 4 : at + 13].ljust(9, b"\0"))
                    if last < _MAX_ROWID:  # a damaged cell can hold any value
                        starts.add(last + 1)
    return sorted(starts)


def _copy_rows_around_damage(
    src: str, dest_con: sqlite3.Connection, ident: str, col_list: str, insert_sql: str
) -> int:
    """Copy the rows of each leaf page on its own, so a bad page costs only its rows.

    Uses only the table b-tree: neither an index nor ``max(id)`` has to be
    readable. Rowids may be sparse. A damaged page can hold any rowid, so what is
    read from one page never decides where the next one starts.
    """
    select = f"SELECT rowid, {col_list} FROM {ident} NOT INDEXED WHERE rowid"
    only_id = f"SELECT rowid FROM {ident} NOT INDEXED WHERE rowid"
    con = _open_ro(src)

    def rows(sql: str, *args: int) -> list:
        nonlocal con
        try:
            return con.execute(sql, args).fetchall()
        except sqlite3.Error:
            # A connection that hit a bad page stays poisoned.
            con.close()
            con = _open_ro(src)
            raise

    def first_row(lo: int, hi: int):
        """The first readable row of the page from ``lo`` on, or None."""
        for key in range(lo, min(lo + _LINEAR_SKIPS, hi + 1)):
            for sql in (select, only_id):
                try:
                    found = rows(
                        f"{sql} BETWEEN ? AND ? ORDER BY rowid LIMIT 1", key, hi
                    )
                except sqlite3.Error:
                    continue
                if not found:
                    return None
                if found[0][0] >= key:
                    return found[0]
        return None

    copied = 0

    def save(row) -> None:
        nonlocal copied
        try:
            copied += dest_con.execute(insert_sql, row[1:]).rowcount
        except sqlite3.Error as exc:
            logger.info("Row %s of %s not saved: %s", row[0], ident, exc)

    starts = [-_MAX_ROWID - 1, *_page_start_rowids(src)]
    failed = 0
    try:
        for lo, after in zip(starts, [*starts[1:], _MAX_ROWID + 1]):
            hi = after - 1
            seen: set[int] = set()
            try:
                for row in rows(f"{select} BETWEEN ? AND ? ORDER BY rowid", lo, hi):
                    if lo <= row[0] <= hi:
                        save(row)
                        seen.add(row[0])
                failed = 0
                if len(seen) == after - lo:
                    continue
            except sqlite3.Error as exc:
                logger.debug("Page of %s from rowid %s: %s", ident, lo, exc)
            if after - lo <= _MAX_PROBES:
                # A bad cell can end the read above early, without an error.
                run = 0
                for key in range(lo, after):
                    if failed >= _MAX_FAILED_PROBES and run >= _SPENT_PAGE_PROBES:
                        break
                    if key in seen:
                        continue
                    try:
                        for row in rows(f"{select} = ?", key):
                            if row[0] == key:
                                save(row)
                        failed = run = 0
                    except sqlite3.Error:
                        failed += 1
                        run += 1
                continue
            key = lo
            while key <= hi:
                row = first_row(key, hi)
                if row is None:
                    break
                if len(row) > 1 and row[0] not in seen:
                    save(row)
                key = row[0] + 1
    finally:
        con.close()
    dest_con.commit()
    return copied


_BUCKETMODEL_DDL = (
    'CREATE TABLE "bucketmodel" ('
    '"key" INTEGER NOT NULL PRIMARY KEY, '
    '"id" VARCHAR(255) NOT NULL, '
    '"created" DATETIME NOT NULL, '
    '"name" VARCHAR(255), '
    '"type" VARCHAR(255) NOT NULL, '
    '"client" VARCHAR(255) NOT NULL, '
    '"hostname" VARCHAR(255) NOT NULL, '
    '"datastr" VARCHAR(255))'
)
_BUCKETMODEL_ID_INDEX_DDL = (
    'CREATE UNIQUE INDEX IF NOT EXISTS "bucketmodel_id" ON "bucketmodel" ("id")'
)


def _table_names(con: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in con.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }


def _ensure_bucketmodel(con: sqlite3.Connection) -> None:
    """Create the peewee bucket catalog if a dump salvaged events but not buckets."""
    con.execute(_BUCKETMODEL_DDL)
    con.execute(_BUCKETMODEL_ID_INDEX_DDL)


def _reconstruct_missing_buckets(path: str) -> int:
    con = sqlite3.connect(path)
    try:
        tables = _table_names(con)
        if "eventmodel" not in tables:
            return 0
        if "bucketmodel" not in tables:
            _ensure_bucketmodel(con)
            con.commit()
            logger.warning(
                "Recovered file %s had eventmodel but no bucketmodel; "
                "created an empty bucket catalog before reconstructing keys",
                path,
            )
        try:
            missing = con.execute(
                """
                SELECT DISTINCT e.bucket_id
                FROM eventmodel e
                LEFT JOIN bucketmodel b ON b."key" = e.bucket_id
                WHERE b."key" IS NULL AND e.bucket_id IS NOT NULL
                """
            ).fetchall()
        except sqlite3.Error as exc:
            logger.warning(
                "Could not reconstruct missing buckets in %s "
                "(unreadable bucketmodel/eventmodel); keeping recovered events: %s",
                path,
                exc,
            )
            return 0
        now = datetime.now(timezone.utc).isoformat()
        n = 0
        for (key,) in missing:
            con.execute(
                """
                INSERT INTO bucketmodel
                    ("key", id, created, name, type, client, hostname, datastr)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    f"recovered-{key}",
                    now,
                    "recovered",
                    "unknown",
                    "sqlite-recover",
                    "unknown",
                    "{}",
                ),
            )
            n += 1
        if n:
            con.commit()
            logger.warning(
                "Reconstructed %s missing bucket row(s) as recovered-<key> in %s",
                n,
                path,
            )
        return n
    finally:
        con.close()


def _assert_recovered_schema(path: str) -> None:
    """Refuse to install a recovered file whose salvaged events would be unreachable.

    ``PRAGMA quick_check`` only validates pages. A dump can keep ``eventmodel``
    and omit ``bucketmodel``; peewee would then create an empty catalog and
    hide the recovered events.
    """
    con = sqlite3.connect(path)
    try:
        tables = _table_names(con)
        if "eventmodel" not in tables:
            return
        if "bucketmodel" not in tables:
            raise SqliteRecoverError("recovered file has eventmodel but no bucketmodel")
        missing = con.execute(
            """
            SELECT DISTINCT e.bucket_id
            FROM eventmodel e
            LEFT JOIN bucketmodel b ON b."key" = e.bucket_id
            WHERE b."key" IS NULL AND e.bucket_id IS NOT NULL
            """
        ).fetchall()
        if missing:
            raise SqliteRecoverError(
                "recovered file has events whose buckets could not be reconstructed"
            )
    except sqlite3.Error as exc:
        raise SqliteRecoverError(f"recovered file schema check failed: {exc}") from exc
    finally:
        con.close()


def _counts(path: str) -> tuple[str, str]:
    try:
        con = sqlite3.connect(path)
        try:
            tables = {
                row[0]
                for row in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            events = (
                con.execute("SELECT count(*) FROM eventmodel").fetchone()[0]
                if "eventmodel" in tables
                else "n/a"
            )
            buckets = (
                con.execute("SELECT count(*) FROM bucketmodel").fetchone()[0]
                if "bucketmodel" in tables
                else "n/a"
            )
            return str(events), str(buckets)
        finally:
            con.close()
    except (OSError, sqlite3.Error):
        return "n/a", "n/a"


def _unique_path(prefix: str) -> str:
    """Return ``prefix`` or ``prefix-N`` that does not already exist.

    Uses ``O_EXCL`` so two recoveries in the same timestamp cannot clobber
    each other's sidecar (and the original corrupt file it holds).
    """
    n = 0
    while True:
        candidate = prefix if n == 0 else f"{prefix}-{n}"
        try:
            fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            n += 1
            continue
        os.close(fd)
        return candidate


def _copy_aside(path: str) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    sidecar = _unique_path(f"{path}.corrupt-{ts}")
    shutil.copy2(path, sidecar)
    for suffix in ("-wal", "-shm", "-journal"):
        extra = path + suffix
        if os.path.exists(extra) and os.path.getsize(extra) > 0:
            shutil.copy2(extra, sidecar + suffix)
    return sidecar


def _prepare_recovery_file(src: str, dest: str) -> None:
    """Create an empty recovery file with the live database's permissions."""
    mode = stat.S_IMODE(os.stat(src).st_mode)
    fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        # POSIX umask may have removed bits requested above. Applying the exact
        # original mode before recovery starts also makes permission failures
        # fail closed, before any activity data is written. Windows has no
        # fchmod and does not preserve POSIX permission bits.
        if os.name != "nt":
            os.fchmod(fd, mode)  # type: ignore[attr-defined]
    finally:
        os.close(fd)


def _replace_live_db(path: str, recovered: str) -> None:
    # Drop WAL/SHM first so SQLite cannot apply the old log to the new file.
    for suffix in ("-wal", "-shm", "-journal"):
        _remove_if_exists(path + suffix)
    os.replace(recovered, path)


def _restore_sidecars(path: str, sidecar: str) -> None:
    """Put WAL/SHM back if replacement failed after they were deleted."""
    for suffix in ("-wal", "-shm", "-journal"):
        src = sidecar + suffix
        dest = path + suffix
        if os.path.exists(src) and not os.path.exists(dest):
            shutil.copy2(src, dest)


def _truncate(path: str) -> None:
    with open(path, "wb"):
        pass


def _remove_if_exists(path: str) -> None:
    try:
        os.remove(path)
    except FileNotFoundError:
        return


def _manual_instructions(path: str) -> str:
    return (
        "SQLite database is malformed. Preserve the file and recover with:\n"
        f"  sqlite3 {path} '.recover' | sqlite3 recovered.db\n"
        "If .recover fails with 'no such table: sqlite_dbpage', use:\n"
        f"  sqlite3 {path} '.bail off' '.dump'"
        r" | sed '/^\/\*.*CORRUPTION ERROR/d; s/^ROLLBACK;/COMMIT;/'"
        " | sqlite3 recovered.db\n"
        "Then replace the original database with recovered.db."
    )
