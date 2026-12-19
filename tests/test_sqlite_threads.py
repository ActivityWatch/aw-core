"""SqliteStorage is usable from request threads, not only the one that opened it."""

import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from aw_core.models import Event
from aw_datastore.storages import SqliteStorage

START = datetime(2024, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def storage(tmp_path):
    storage = SqliteStorage(testing=True, filepath=str(tmp_path / "threads.db"))
    create(storage, "test")
    yield storage
    storage.conn.close()


def create(storage, bucket_id):
    return storage.create_bucket(
        bucket_id, "test-type", "test-client", "test-host", START.isoformat()
    )


def event(seconds=0, label="test"):
    return Event(
        timestamp=START + timedelta(seconds=seconds),
        duration=timedelta(seconds=1),
        data={"label": label},
    )


def in_new_thread(f, *args, **kwargs):
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(f, *args, **kwargs).result(timeout=30)


def test_every_operation_works_from_another_thread(storage):
    def use_storage():
        create(storage, "other")
        storage.update_bucket("other", name="renamed")
        assert storage.get_metadata("other")["name"] == "renamed"
        assert storage.has_bucket("other")
        assert set(storage.buckets()) == {"test", "other"}

        inserted = storage.insert_one("other", event(0))
        storage.insert_many("other", [event(1), event(2)])
        assert storage.replace("other", inserted.id, event(0, label="replaced"))
        assert storage.replace_last("other", event(3))
        assert storage.get_event("other", inserted.id).data == {"label": "replaced"}
        assert storage.get_eventcount("other") == 3
        assert len(storage.get_events("other", -1)) == 3
        assert len(list(storage.iter_events("other"))) == 3
        assert "last_updated" in storage.buckets_with_last_updated()["other"]
        deleted = storage.delete("other", inserted.id)
        assert deleted
        storage.delete_bucket("other")

    in_new_thread(use_storage)
    assert set(storage.buckets()) == {"test"}


def test_concurrent_writers_and_readers_lose_nothing(storage):
    workers, per_worker = 8, 100
    start = threading.Barrier(workers)

    def work(worker):
        start.wait(timeout=30)
        ids = []
        for i in range(per_worker):
            label = f"{worker}-{i}"
            inserted = storage.insert_one("test", event(i, label=label))
            # The id must belong to this thread's insert, not a concurrent one.
            assert storage.get_event("test", inserted.id).data == {"label": label}
            ids.append(inserted.id)
        return ids

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(work, n) for n in range(workers)]
        ids = [i for f in futures for i in f.result(timeout=60)]

    assert len(set(ids)) == workers * per_worker
    assert storage.get_eventcount("test") == workers * per_worker


def test_open_iterator_neither_blocks_nor_sees_other_threads_writes(storage):
    # A slow export must not hold up heartbeats, and must stay consistent.
    storage.insert_many("test", [event(i) for i in range(10)])
    iterator = storage.iter_events("test")
    try:
        seen = [next(iterator)]
        in_new_thread(storage.insert_one, "test", event(-10, label="late"))
        in_new_thread(storage.commit)
        seen.extend(iterator)
    finally:
        iterator.close()

    assert len(seen) == 10
    assert all(e.data == {"label": "test"} for e in seen)
    assert storage.get_eventcount("test") == 11


def test_iterator_can_be_closed_from_another_thread(storage):
    storage.insert_many("test", [event(i) for i in range(10)])
    iterator = storage.iter_events("test")
    next(iterator)
    in_new_thread(iterator.close)
    storage.insert_one("test", event(10))
    assert storage.get_eventcount("test") == 11


def test_iterator_works_without_wal():
    # In-memory databases can't use WAL, nor be opened by a second connection.
    storage = SqliteStorage(testing=True, filepath=":memory:")
    try:
        create(storage, "test")
        storage.insert_many("test", [event(i) for i in range(3)])
        expected = storage.get_events("test", -1)
        assert len(expected) == 3
        assert list(storage.iter_events("test")) == expected
    finally:
        storage.conn.close()


def test_delete_follows_the_commit_policy(storage, tmp_path):
    inserted = storage.insert_one("test", event())
    storage.commit()
    observer = sqlite3.connect(str(tmp_path / "threads.db"), isolation_level=None)
    try:
        deleted = storage.delete("test", inserted.id)
        assert deleted
        assert storage.num_uncommitted_statements == 1

        kept = storage.insert_one("test", event(1))
        storage.enable_lazy_commit = False
        deleted = storage.delete("test", kept.id)
        assert deleted
        assert observer.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0
    finally:
        observer.close()
