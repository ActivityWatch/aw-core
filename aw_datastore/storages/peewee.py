import json
import logging
import os
from datetime import datetime, timedelta, timezone
from threading import Lock
from typing import (
    Any,
    Dict,
    List,
    Optional,
    Set,
    Tuple,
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

# Range queries look back at least this far, whatever the longest event is.
MIN_LOOKBACK_SECONDS = 24 * 60 * 60.0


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


# What a damaged row raises: bad JSON or timestamp, wrong type, absurd duration
_UNREADABLE_ROW = (ValueError, TypeError, ArithmeticError)


def _as_stored(column: peewee.Node) -> peewee.Function:
    """The column without peewee's conversion to the type of the field"""
    return peewee.fn.IFNULL(column, None).python_value(lambda value: value)


def _parse_db_timestamp(ts: Any) -> datetime:
    if not isinstance(ts, (str, datetime)):
        raise TypeError(f"timestamp stored as {type(ts).__name__}")
    parsed = _timestamp_parse(ts)
    return parsed if parsed.tzinfo is timezone.utc else parsed.astimezone(timezone.utc)


def _event_row_id(event_id: Any) -> Optional[int]:
    """The row id that an event id refers to, or None if it cannot be one.

    Peewee converts ids with int(), which turns 1.5 and True into row 1. Only
    whole numbers and strings holding an integer refer to a row.
    """
    if isinstance(event_id, bool):
        return None
    try:
        row_id = int(event_id)
    except (TypeError, ValueError, OverflowError):
        return None
    if not isinstance(event_id, str) and row_id != event_id:
        return None
    return row_id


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
                # Overwrite deleted events. SQLite only marks their space as
                # free otherwise, and the text stays readable in the file.
                "secure_delete": "on",
            },
        )
        logger.info(f"Using database file: {filepath}")
        self.db.connect()

        self.bucket_keys: Dict[str, int] = {}
        # Longest event duration per bucket (seconds), which decides how far
        # range queries look back: the database maximum (read on first use),
        # and a floor that is raised *before* each write. A read needs no lock:
        # an event written after it chose its lookback may be missed, as if the
        # read had come first. The lock only keeps two writers from lowering
        # each other's floor. A failed write or a delete may leave the value
        # too high, which only widens the scan.
        self._duration_floor_lock = Lock()
        self._max_duration: Dict[str, float] = {}
        self._duration_floor: Dict[str, float] = {}
        # Rows named in the log already: a damaged one is met on every read
        self._logged_unreadable: Set[int] = set()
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

    def _log_unreadable_event(
        self, bucket_id: str, event_id: int, error: Exception
    ) -> None:
        if event_id in self._logged_unreadable:
            return
        self._logged_unreadable.add(event_id)
        logger.warning(
            f"Leaving out unreadable event {event_id} of bucket '{bucket_id}': {error}"
        )

    def _forget_max_duration(self, bucket_id: str) -> None:
        with self._duration_floor_lock:
            self._max_duration.pop(bucket_id, None)
            self._duration_floor.pop(bucket_id, None)

    def _raise_max_duration(self, bucket_id: str, seconds: float) -> None:
        """Call before the write that it covers."""
        with self._duration_floor_lock:
            if seconds > self._duration_floor.get(bucket_id, 0.0):
                self._duration_floor[bucket_id] = seconds

    def _earliest_overlapping(
        self, bucket_id: str, starttime: datetime
    ) -> Optional[datetime]:
        """The earliest start an event that reaches ``starttime`` can have."""
        max_duration = self._max_duration.get(bucket_id)
        if max_duration is None:
            value = (
                EventModel.select(_as_stored(peewee.fn.MAX(EventModel.duration)))
                .where(EventModel.bucket == self.bucket_keys[bucket_id])
                .scalar()
            )
            try:
                max_duration = float(value or 0)
            except ValueError:
                # Text in a damaged row, which SQLite sorts above every number
                max_duration = float("inf")
            self._max_duration[bucket_id] = max_duration
        # Read the floor after the database: a write that the query above did
        # not see yet has raised it already.
        max_duration = max(
            max_duration,
            self._duration_floor.get(bucket_id, 0.0),
            MIN_LOOKBACK_SECONDS,
        )
        try:
            # The extra second absorbs rounding.
            return starttime - timedelta(seconds=max_duration + 1)
        except (OverflowError, ValueError):
            return None  # Before datetime.min, so it excludes nothing.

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
            # As stored: peewee's own conversion fails on a damaged value, and
            # with it the whole list
            _as_stored(EventModel.timestamp).alias("last_timestamp"),
            _as_stored(EventModel.duration).alias("last_duration"),
        ).join(EventModel, peewee.JOIN.LEFT_OUTER, on=(EventModel.id == latest))
        buckets = {}
        unreadable_last = []
        for row in query.objects().iterator():
            self.bucket_keys[row.id] = row.key
            metadata = row.json()
            if row.last_timestamp is not None:
                try:
                    metadata["last_updated"] = (
                        _parse_db_timestamp(row.last_timestamp)
                        + timedelta(seconds=float(row.last_duration))
                    ).isoformat()
                except _UNREADABLE_ROW:
                    unreadable_last.append(row.id)
            buckets[row.id] = metadata
        # A damaged row can sort above every real timestamp, so it stays the
        # latest for good. Use the newest event that can be read instead.
        for bucket_id in unreadable_last:
            readable = self.get_events(bucket_id, 1)
            if readable:
                try:
                    buckets[bucket_id]["last_updated"] = (
                        readable[0].timestamp + readable[0].duration
                    ).isoformat()
                except _UNREADABLE_ROW:
                    # Readable on its own, but its end is past datetime.max
                    logger.warning(f"No last_updated for bucket '{bucket_id}'")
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
                try:
                    event = Event._from_trusted(
                        event_id,
                        _parse_db_timestamp(timestamp),
                        timedelta(seconds=float(duration)),
                        _decode_event_data(datastr, flat_cache),
                    )
                except _UNREADABLE_ROW as e:
                    self._log_unreadable_event(bucket_id, event_id, e)
                    continue
                yield event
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
        self._forget_max_duration(bucket_id)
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
            self._forget_max_duration(bucket_id)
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
        row_id = _event_row_id(event.id)
        if row_id is not None:
            foreign = (
                EventModel.select()
                .where(EventModel.id == row_id)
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
            if event.id is not None:
                e.id = _event_row_id(event.id)
                if e.id is None:
                    # Not an id that a row can have: drop the event, as before for
                    # nonnumeric strings, so the rest of a batch is still stored.
                    return event
            self._raise_max_duration(bucket_id, event.duration.total_seconds())
            # With an id set, save() is an UPDATE. It matches nothing if the event
            # was deleted or comes from another database, so insert it instead.
            if not e.save() and event.id is not None:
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
            if events_dictlist:
                self._raise_max_duration(
                    bucket_id,
                    max(e.duration.total_seconds() for e in events if e.id is None),
                )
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

    def replace_last(self, bucket_id, event):
        # The event that a limit of 1 reads, not merely the newest row: a
        # heartbeat is merged into that one, and an unreadable row is left out.
        last = self.get_events(bucket_id, 1)
        if not last:
            raise EventModel.DoesNotExist(f"No event to replace in '{bucket_id}'")
        self.replace(bucket_id, last[0].id, event)
        return event

    def delete(self, bucket_id, event_id):
        return (
            EventModel.delete()
            .where(EventModel.id == event_id)
            .where(EventModel.bucket == self.bucket_keys[bucket_id])
            .execute()
        )

    def replace(self, bucket_id, event_id, event):
        self._raise_max_duration(bucket_id, event.duration.total_seconds())
        values = {
            "duration": event.duration.total_seconds(),
            "datastr": json.dumps(event.data),
        }
        row = (EventModel.id == event_id) & (
            EventModel.bucket == self.bucket_keys[bucket_id]
        )
        # A heartbeat that extends an event keeps its timestamp. Setting it anyway
        # makes SQLite write the index again, which doubles what goes to the disk.
        updated = (
            EventModel.update(**values)
            .where(row, EventModel.timestamp == event.timestamp)
            .execute()
            or EventModel.update(timestamp=event.timestamp, **values)
            .where(row)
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
            # Index lower bound from the bucket's longest event, plus short-circuit
            # so rows with timestamp >= starttime AND duration >= 0 skip the
            # expensive per-row strftime(julianday(...)) calculation.
            earliest = self._earliest_overlapping(bucket_id, starttime)
            if earliest is not None:
                clauses.append("timestamp >= ?")
                params.append(earliest)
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
        sql += " LIMIT ?"
        # -1 is SQLite's "no limit"
        wanted = limit if limit is not None and limit >= 0 else -1

        # Normalize trim bounds once (matching Event._timestamp_parse ms truncation)
        trim_start = _parse_db_timestamp(starttime) if starttime is not None else None
        trim_end = _parse_db_timestamp(endtime) if endtime is not None else None

        # An unreadable row must not use up one of the `limit` places. If one
        # did, read again without a LIMIT, until there are enough events.
        for rows in (wanted, -1):
            cursor = self.db.execute_sql(sql, params + [rows])
            try:
                events, unreadable = self._read_events(
                    cursor, bucket_id, wanted, trim_start, trim_end
                )
            finally:
                cursor.close()
            if not (unreadable and len(events) < wanted):
                break
        return events

    def _read_events(
        self,
        cursor,
        bucket_id: str,
        wanted: int,
        trim_start: Optional[datetime],
        trim_end: Optional[datetime],
    ) -> Tuple[List[Event], bool]:
        """Up to `wanted` (-1: all) events, and whether a row was left out"""
        events: List[Event] = []
        unreadable = False
        flat_cache: Dict[str, Dict[str, Any]] = {}
        append = events.append
        for event_id, raw_ts, raw_dur, datastr in cursor:
            if len(events) == wanted:
                break
            try:
                ts = _parse_db_timestamp(raw_ts)
                dur = timedelta(seconds=float(raw_dur))
                if trim_start is not None and ts < trim_start:
                    dur = (ts + dur) - trim_start
                    ts = trim_start
                if trim_end is not None and ts + dur > trim_end:
                    dur = trim_end - ts
                data = _decode_event_data(datastr, flat_cache)
            except _UNREADABLE_ROW as e:
                self._log_unreadable_event(bucket_id, event_id, e)
                unreadable = True
                continue
            append(Event._from_trusted(event_id, ts, dur, data))
        return events, unreadable

    def get_eventcount(
        self,
        bucket_id: str,
        starttime: Optional[datetime] = None,
        endtime: Optional[datetime] = None,
    ) -> int:
        q = EventModel.select().where(EventModel.bucket == self.bucket_keys[bucket_id])
        q = self._where_range(q, bucket_id, starttime, endtime)
        return q.count()

    def _where_range(
        self,
        q,
        bucket_id: str,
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
            # An event that reaches starttime starts at most the bucket's
            # longest duration before it.
            earliest = self._earliest_overlapping(bucket_id, starttime)
            if earliest is not None:
                q = q.where(earliest <= EventModel.timestamp)

            # Short-circuit: rows starting at/after starttime with non-negative
            # duration always satisfy endtime >= starttime without running
            # strftime(julianday(...)) in SQLite.
            q = q.where(
                ((EventModel.timestamp >= starttime) & (EventModel.duration >= 0))
                | (
                    starttime
                    <= dt_plus_duration(EventModel.timestamp, EventModel.duration)
                )
            )
        if endtime:
            q = q.where(EventModel.timestamp <= endtime)

        return q
