"""What a user deletes must not stay readable in the database file."""

from datetime import datetime, timedelta, timezone

import pytest
from aw_core.models import Event
from aw_datastore import Datastore
from aw_datastore.storages import PeeweeStorage, SqliteStorage

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _close(ds):
    storage = ds.storage_strategy
    if isinstance(storage, SqliteStorage):
        storage.commit()
        storage.conn.close()
    else:
        storage.db.close()


@pytest.mark.parametrize("storage", [PeeweeStorage, SqliteStorage])
@pytest.mark.parametrize("what", ["events", "many", "bucket"])
def test_deleted_titles_leave_the_file(tmp_path, storage, what):
    path = tmp_path / "events.db"
    ds = Datastore(storage, testing=True, filepath=str(path))
    try:
        for bucket_id, title in [("keep", "notes"), ("window", "SECRETCLIENT")]:
            ds.create_bucket(bucket_id, type="test", client="test", hostname="test")
            ds[bucket_id].insert(
                [
                    Event(
                        timestamp=NOW + timedelta(seconds=i),
                        duration=1,
                        data={"title": f"{title} {i}"},
                    )
                    for i in range(500)
                ]
            )
    finally:
        _close(ds)
    assert b"SECRETCLIENT" in path.read_bytes()

    ds = Datastore(storage, testing=True, filepath=str(path))
    try:
        if what == "bucket":
            ds.delete_bucket("window")
        elif what == "many":
            ds["window"].delete_many([e.id for e in ds["window"].get(limit=-1)])
            assert ds["window"].get(limit=-1) == []
        else:
            for event in ds["window"].get(limit=-1):
                ds["window"].delete(event.id)
            assert ds["window"].get(limit=-1) == []
        assert len(ds["keep"].get(limit=-1)) == 500
    finally:
        _close(ds)

    assert b"SECRETCLIENT" not in path.read_bytes()
    assert b"notes" in path.read_bytes()
