import json
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import (
    Any,
    Dict,
    List,
    Optional,
)

import iso8601
from aw_core.dirs import get_data_dir, legacy_testing_suffix
from aw_core.models import Event, _timestamp_parse
from playhouse.migrate import SqliteMigrator, migrate

try:
    from playhouse.sqlite_ext import SqliteExtDatabase
except ImportError:
    # peewee 4 is missing SqliteExtDatabase
    from peewee import SqliteDatabase as SqliteExtDatabase

import peewee
from peewee import (
    AutoField,
    CharField,
    DateTimeField,
    DecimalField,
    ForeignKeyField,
    IntegerField,
    Model,
)

from .abstract import AbstractStorage
from .sqlite_recover import maybe_recover_malformed_sqlite

logger = logging.getLogger(__name__)

# Prevent debug output from propagating
peewee_logger = logging.getLogger("peewee")
peewee_logger.setLevel(logging.INFO)

# Init'd later in the PeeweeStorage constructor.
#   See: http://docs.peewee-orm.com/en/latest/peewee/database.html#run-time-database-configuration
# Another option would be to use peewee's Proxy.
#   See: http://docs.peewee-orm.com/en/latest/peewee/database.html#dynamic-db
_db = SqliteExtDatabase(None)


LATEST_VERSION = 2


def auto_migrate(path: str) -> None:
    db = SqliteExtDatabase(path)
    migrator = SqliteMigrator(db)

    # check if bucketmodel has datastr field
    info = db.execute_sql("PRAGMA table_info(bucketmodel)")
    has_datastr = any(row[1] == "datastr" for row in info)

    if not has_datastr:
        datastr_field = CharField(default="{}")
        with db.atomic():
            migrate(migrator.add_column("bucketmodel", "datastr", datastr_field))

    # Replace the single-column event indexes with a composite index.
    # Every event query filters on bucket_id and orders by timestamp (or
    # narrows to a timestamp range), so the composite index serves the seek,
    # the range and the ORDER BY in one pass. With only single-column indexes
    # SQLite reads all of a bucket's rows and sorts them in a temp B-tree,
    # even for the LIMIT 1 last-event query issued on every heartbeat merge.
    # Dropping the old indexes also makes inserts cheaper.
    indexes = {row[1] for row in db.execute_sql("PRAGMA index_list(eventmodel)")}
    if "eventmodel_bucket_id_timestamp" not in indexes:
        logger.info(
            "Migrating event indexes, this can take a few minutes on large databases..."
        )
        # Drops run before the create so the pages they free are reused to
        # build the new index within the same transaction; creating first
        # would permanently grow the database file by the new index's size.
        with db.atomic():
            db.execute_sql("DROP INDEX IF EXISTS eventmodel_bucket_id")
            db.execute_sql("DROP INDEX IF EXISTS eventmodel_timestamp")
            db.execute_sql(
                "CREATE INDEX eventmodel_bucket_id_timestamp"
                " ON eventmodel (bucket_id, timestamp)"
            )

    db.close()


def chunks(ls, n):
    """Yield successive n-sized chunks from ls.
    From: https://stackoverflow.com/a/312464/965332"""
    for i in range(0, len(ls), n):
        yield ls[i : i + n]


def dt_plus_duration(dt, duration):
    # See peewee docs on datemath: https://docs.peewee-orm.com/en/latest/peewee/hacks.html#date-math
    return peewee.fn.strftime(
        "%Y-%m-%d %H:%M:%f+00:00",
        (peewee.fn.julianday(dt) - 2440587.5) * 86400.0 + duration,
        "unixepoch",
    )


class BaseModel(Model):
    class Meta:
        database = _db


class BucketModel(BaseModel):
    key = IntegerField(primary_key=True)
    id = CharField(unique=True)
    created = DateTimeField(default=lambda: datetime.now(timezone.utc))
    name = CharField(null=True)
    type = CharField()
    client = CharField()
    hostname = CharField()
    datastr = CharField(null=True)  # JSON-encoded object

    def json(self):
        created = self.created
        if isinstance(created, str):
            created = iso8601.parse_date(created)
        return {
            "id": self.id,
            "created": created.astimezone(timezone.utc).isoformat(),
            "name": self.name,
            "type": self.type,
            "client": self.client,
            "hostname": self.hostname,
            "data": json.loads(self.datastr) if self.datastr else {},
        }


class EventModel(BaseModel):
    # Events are covered by the composite (bucket_id, timestamp) index created
    # in auto_migrate(); it is kept out of the model so create_table doesn't
    # build it before auto_migrate has dropped the old single-column indexes.
    id = AutoField()
    bucket = ForeignKeyField(BucketModel, backref="events", index=False)
    timestamp = DateTimeField(default=lambda: datetime.now(timezone.utc))
    duration = DecimalField()
    datastr = CharField()

    @classmethod
    def from_event(cls, bucket_key, event: Event):
        return cls(
            bucket=bucket_key,
            id=event.id,
            timestamp=event.timestamp,
            duration=event.duration.total_seconds(),
            datastr=json.dumps(event.data),
        )

    def json(self):
        return {
            "id": self.id,
            "timestamp": self.timestamp,
            "duration": float(self.duration),
            "data": json.loads(self.datastr),
        }


_SCALAR_TYPES = (str, int, float, bool, type(None))


def _decode_event_data(
    datastr: str, flat_cache: Dict[str, Dict[str, Any]]
) -> Dict[str, Any]:
    """Decode event JSON with a per-call cache for flat scalar dicts.

    Flat dicts (e.g. ``{"app": ..., "title": ...}``) contain only immutable
    scalars so ``cached.copy()`` returns a fully independent dict without
    re-running ``json.loads`` on repeated heartbeat payloads. Any dict with
    nested containers is parsed fresh to avoid shared mutable state.
    """
    cached = flat_cache.get(datastr)
    if cached is not None:
        return cached.copy()
    parsed = json.loads(datastr)
    if (
        isinstance(parsed, dict)
        and len(flat_cache) < 8192
        and all(type(v) in _SCALAR_TYPES for v in parsed.values())
    ):
        flat_cache[datastr] = parsed
        return parsed.copy()
    return parsed


def _parse_db_timestamp(ts: Any) -> datetime:
    parsed = _timestamp_parse(ts)
    return parsed if parsed.tzinfo is timezone.utc else parsed.astimezone(timezone.utc)


class PeeweeStorage(AbstractStorage):
    sid = "peewee"

    def __init__(self, testing: bool = True, filepath: Optional[str] = None) -> None:
        data_dir = get_data_dir("aw-server")

        if not filepath:
            filename = (
                "peewee-sqlite"
                + legacy_testing_suffix(testing)
                + f".v{LATEST_VERSION}"
                + ".db"
            )
            filepath = os.path.join(data_dir, filename)
        maybe_recover_malformed_sqlite(filepath)
        self.db = _db
        self.db.init(
            filepath,
            pragmas={
                "journal_mode": "wal",
            },
        )
        logger.info(f"Using database file: {filepath}")
        self.db.connect()

        self.bucket_keys: Dict[str, int] = {}
        BucketModel.create_table(safe=True)
        EventModel.create_table(safe=True)

        # Migrate database if needed, requires closing the connection first
        self.db.close()
        auto_migrate(filepath)
        self.db.connect()

        # Update bucket keys
        self.update_bucket_keys()

    def update_bucket_keys(self) -> None:
        buckets = BucketModel.select()
        self.bucket_keys = {bucket.id: bucket.key for bucket in buckets}

    def buckets(self) -> Dict[str, Dict[str, Any]]:
        return {bucket.id: bucket.json() for bucket in BucketModel.select()}

    def has_bucket(self, bucket_id: str) -> bool:
        key = (
            BucketModel.select(BucketModel.key)
            .where(BucketModel.id == bucket_id)
            .scalar()
        )
        if key is None:
            self.bucket_keys.pop(bucket_id, None)
            return False
        # A cold lookup may discover a bucket created by another connection.
        # Update the key used by subsequent event reads as well as existence.
        self.bucket_keys[bucket_id] = key
        return True

    def buckets_with_last_updated(self) -> Dict[str, Dict[str, Any]]:
        # The correlated seek uses (bucket_id, timestamp), including empty buckets.
        latest = (
            EventModel.select(EventModel.id)
            .where(EventModel.bucket == BucketModel.key)
            .order_by(EventModel.timestamp.desc())
            .limit(1)
        )
        query = BucketModel.select(
            BucketModel,
            EventModel.timestamp.alias("last_timestamp"),
            EventModel.duration.alias("last_duration"),
        ).join(EventModel, peewee.JOIN.LEFT_OUTER, on=(EventModel.id == latest))
        buckets = {}
        for row in query.objects().iterator():
            metadata = row.json()
            if row.last_timestamp is not None:
                event = Event(
                    timestamp=row.last_timestamp, duration=float(row.last_duration)
                )
                metadata["last_updated"] = (
                    event.timestamp + event.duration
                ).isoformat()
            buckets[row.id] = metadata
        return buckets

    def iter_events(self, bucket_id):
        cursor = self.db.execute_sql(
            "SELECT id, timestamp, duration, datastr FROM eventmodel "
            # Same order as get_events (aw-core#163), so exports match queries
            "WHERE bucket_id = ? ORDER BY timestamp DESC, duration ASC, id ASC",
            (self.bucket_keys[bucket_id],),
        )
        flat_cache: Dict[str, Dict[str, Any]] = {}
        try:
            for event_id, timestamp, duration, datastr in cursor:
                yield Event._from_trusted(
                    event_id,
                    _parse_db_timestamp(timestamp),
                    timedelta(seconds=float(duration)),
                    _decode_event_data(datastr, flat_cache),
                )
        finally:
            cursor.close()

    def create_bucket(
        self,
        bucket_id: str,
        type_id: str,
        client: str,
        hostname: str,
        created: str,
        name: Optional[str] = None,
        data: Optional[Dict[str, Any]] = None,
    ):
        BucketModel.create(
            id=bucket_id,
            type=type_id,
            client=client,
            hostname=hostname,
            created=created,
            name=name,
            datastr=json.dumps(data or {}),
        )
        self.update_bucket_keys()

    def update_bucket(
        self,
        bucket_id: str,
        type_id: Optional[str] = None,
        client: Optional[str] = None,
        hostname: Optional[str] = None,
        name: Optional[str] = None,
        data: Optional[dict] = None,
    ) -> None:
        if bucket_id in self.bucket_keys:
            bucket = BucketModel.get(BucketModel.key == self.bucket_keys[bucket_id])

            if type_id is not None:
                bucket.type = type_id
            if client is not None:
                bucket.client = client
            if hostname is not None:
                bucket.hostname = hostname
            if name is not None:
                bucket.name = name
            if data is not None:
                bucket.datastr = json.dumps(data)  # Encoding data dictionary to JSON

            bucket.save()
        else:
            raise ValueError("Bucket did not exist, could not update")

    def delete_bucket(self, bucket_id: str) -> None:
        if bucket_id in self.bucket_keys:
            EventModel.delete().where(
                EventModel.bucket == self.bucket_keys[bucket_id]
            ).execute()
            BucketModel.delete().where(
                BucketModel.key == self.bucket_keys[bucket_id]
            ).execute()
            self.update_bucket_keys()
        else:
            raise ValueError("Bucket did not exist, could not delete")

    def get_metadata(self, bucket_id: str):
        if bucket_id in self.bucket_keys:
            bucket = BucketModel.get(
                BucketModel.key == self.bucket_keys[bucket_id]
            ).json()
            return bucket
        else:
            raise ValueError("Bucket did not exist, could not get metadata")

    def _check_event_bucket(self, bucket_id: str, event: Event) -> None:
        if event.id is not None:
            foreign = (
                EventModel.select()
                .where(EventModel.id == event.id)
                .where(EventModel.bucket != self.bucket_keys[bucket_id])
                .exists()
            )
            if foreign:
                raise ValueError(f"Event ID {event.id} belongs to another bucket")

    def insert_one(self, bucket_id: str, event: Event) -> Event:
        # Reserve the writer before reading ownership to avoid stale WAL snapshots.
        with self.db.atomic("IMMEDIATE"):
            self._check_event_bucket(bucket_id, event)
            e = EventModel.from_event(self.bucket_keys[bucket_id], event)
            # With an id set, save() is an UPDATE. It matches nothing if the event
            # was deleted or comes from another database, so insert it instead.
            # Keep nonnumeric string ids as no-ops, as before: they cannot be
            # inserted into SQLite's integer primary key. Use Peewee's conversion
            # so numeric string ids still work like they do for updates.
            if not e.save() and isinstance(EventModel.id.db_value(e.id), int):
                e.save(force_insert=True)
            event.id = e.id
        return event

    def insert_many(self, bucket_id, events: List[Event]) -> None:
        # NOTE: Events need to be handled differently depending on
        #       if they're upserts or inserts (have id's or not).
        with self.db.atomic("IMMEDIATE"):
            # Reject the entire batch before writing even its valid events.
            for event in events:
                self._check_event_bucket(bucket_id, event)

            # These events are updates which need to be applied one by one
            events_updates = [e for e in events if e.id is not None]
            for e in events_updates:
                self.insert_one(bucket_id, e)

            # These events can be inserted with insert_many
            events_dictlist = [
                {
                    "bucket": self.bucket_keys[bucket_id],
                    "timestamp": event.timestamp,
                    "duration": event.duration.total_seconds(),
                    "datastr": json.dumps(event.data),
                }
                for event in events
                if event.id is None
            ]

            # Chunking into lists of length 100 is needed here due to SQLITE_MAX_COMPOUND_SELECT
            # and SQLITE_LIMIT_VARIABLE_NUMBER under Windows.
            # See: https://github.com/coleifer/peewee/issues/948
            for chunk in chunks(events_dictlist, 100):
                EventModel.insert_many(chunk).execute()

    def _get_event(self, bucket_id, event_id) -> Optional[EventModel]:
        try:
            return (
                EventModel.select()
                .where(EventModel.id == event_id)
                .where(EventModel.bucket == self.bucket_keys[bucket_id])
                .get()
            )
        except peewee.DoesNotExist:
            return None

    def _get_last(self, bucket_id) -> EventModel:
        return (
            EventModel.select()
            .where(EventModel.bucket == self.bucket_keys[bucket_id])
            .order_by(EventModel.timestamp.desc())
            .get()
        )

    def replace_last(self, bucket_id, event):
        e = self._get_last(bucket_id)
        e.timestamp = event.timestamp
        e.duration = event.duration.total_seconds()
        e.datastr = json.dumps(event.data)
        e.save()
        event.id = e.id
        return event

    def delete(self, bucket_id, event_id):
        return (
            EventModel.delete()
            .where(EventModel.id == event_id)
            .where(EventModel.bucket == self.bucket_keys[bucket_id])
            .execute()
        )

    def replace(self, bucket_id, event_id, event):
        updated = (
            EventModel.update(
                timestamp=event.timestamp,
                duration=event.duration.total_seconds(),
                datastr=json.dumps(event.data),
            )
            .where(EventModel.id == event_id)
            .where(EventModel.bucket == self.bucket_keys[bucket_id])
            .execute()
        )
        if updated:
            event.id = event_id
        return bool(updated)

    def get_event(
        self,
        bucket_id: str,
        event_id: int,
    ) -> Optional[Event]:
        """
        Fetch a single event from a bucket.
        """
        res = self._get_event(bucket_id, event_id)
        return Event(**EventModel.json(res)) if res else None

    def get_events(
        self,
        bucket_id: str,
        limit: int,
        starttime: Optional[datetime] = None,
        endtime: Optional[datetime] = None,
    ):
        """
        Fetch events from a certain bucket, optionally from a given range of time.

        Streams rows directly from SQLite into a single list of Events (bypassing
        Peewee's ORM model hydration, Decimal conversion, and failed strptime
        fallbacks, and avoiding building 3x copies in RAM).
        """
        if limit == 0:
            return []

        if starttime is not None:
            starttime = starttime.astimezone(timezone.utc)
        if endtime is not None:
            endtime = endtime.astimezone(timezone.utc)

        # Build SQL directly to match _where_range and the deterministic order
        # (timestamp DESC, duration ASC, id ASC; aw-core#163).
        clauses = ["bucket_id = ?"]
        params: List[Any] = [self.bucket_keys[bucket_id]]

        if starttime is not None:
            # Index lower bound (assumes events aren't >24h), plus short-circuit
            # so rows with timestamp >= starttime AND duration >= 0 skip the
            # expensive per-row strftime(julianday(...)) calculation.
            clauses.append("timestamp >= ?")
            params.append(starttime - timedelta(hours=24))
            clauses.append(
                "((timestamp >= ? AND duration >= 0) OR "
                "strftime('%Y-%m-%d %H:%M:%f+00:00', "
                "(julianday(timestamp) - 2440587.5) * 86400.0 + duration, 'unixepoch') >= ?)"
            )
            params.append(starttime)
            params.append(starttime)

        if endtime is not None:
            clauses.append("timestamp <= ?")
            params.append(endtime)

        sql = (
            "SELECT id, timestamp, duration, datastr FROM eventmodel WHERE "
            + " AND ".join(clauses)
            + " ORDER BY timestamp DESC, duration ASC, id ASC"
        )
        if limit is not None and limit >= 0:
            sql += " LIMIT ?"
            params.append(limit)

        cursor = self.db.execute_sql(sql, params)
        events: List[Event] = []
        flat_cache: Dict[str, Dict[str, Any]] = {}
        try:
            # Normalize trim bounds once (matching Event._timestamp_parse ms truncation)
            trim_start = _parse_db_timestamp(starttime) if starttime is not None else None
            trim_end = _parse_db_timestamp(endtime) if endtime is not None else None
            append = events.append
            for event_id, raw_ts, raw_dur, datastr in cursor:
                ts = _parse_db_timestamp(raw_ts)
                dur = timedelta(seconds=float(raw_dur))
                if trim_start is not None and ts < trim_start:
                    dur = (ts + dur) - trim_start
                    ts = trim_start
                if trim_end is not None and ts + dur > trim_end:
                    dur = trim_end - ts
                append(
                    Event._from_trusted(
                        event_id,
                        ts,
                        dur,
                        _decode_event_data(datastr, flat_cache),
                    )
                )
        finally:
            cursor.close()

        return events

    def get_eventcount(
        self,
        bucket_id: str,
        starttime: Optional[datetime] = None,
        endtime: Optional[datetime] = None,
    ) -> int:
        q = EventModel.select().where(EventModel.bucket == self.bucket_keys[bucket_id])
        q = self._where_range(q, starttime, endtime)
        return q.count()

    def _where_range(
        self,
        q,
        starttime: Optional[datetime] = None,
        endtime: Optional[datetime] = None,
    ):
        # Important to normalize datetimes to UTC, otherwise any UTC offset will be ignored
        if starttime:
            starttime = starttime.astimezone(timezone.utc)
        if endtime:
            endtime = endtime.astimezone(timezone.utc)

        if starttime:
            # Faster WHERE to speed up slow query below, leads to ~2-3x speedup
            # We'll assume events aren't >24h
            q = q.where(starttime - timedelta(hours=24) <= EventModel.timestamp)

            # Short-circuit: rows starting at/after starttime with non-negative
            # duration always satisfy endtime >= starttime without running
            # strftime(julianday(...)) in SQLite.
            q = q.where(
                ((EventModel.timestamp >= starttime) & (EventModel.duration >= 0))
                | (starttime <= dt_plus_duration(EventModel.timestamp, EventModel.duration))
            )
        if endtime:
            q = q.where(EventModel.timestamp <= endtime)

        return q
