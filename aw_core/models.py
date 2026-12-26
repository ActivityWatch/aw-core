import json
import logging
import numbers
import typing
from datetime import datetime, timedelta, timezone
from typing import (
    Any,
    Dict,
    Optional,
    Union,
)

import iso8601

logger = logging.getLogger(__name__)


Number = Union[int, float]
Id = Optional[Union[int, str]]
ConvertibleTimestamp = Union[datetime, str]
Duration = Union[timedelta, Number]
Data = Dict[str, Any]


def _timestamp_parse(ts_in: ConvertibleTimestamp) -> datetime:
    """
    Takes something representing a timestamp and
    returns a timestamp in the representation we want.
    """
    if isinstance(ts_in, str):
        # Fast path: C-implemented datetime.fromisoformat (~50x faster than
        # pure-Python iso8601.parse_date). Handle trailing 'Z' for Python <3.11
        # and fall back to iso8601 for exotic ISO-8601 formats.
        try:
            ts = datetime.fromisoformat(
                ts_in[:-1] + "+00:00" if ts_in.endswith(("Z", "z")) else ts_in
            )
            # Match iso8601.parse_date(), which defaults naive ISO strings to UTC
            # without emitting the naive-datetime warning below.
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
        except ValueError:
            ts = iso8601.parse_date(ts_in)
    else:
        ts = ts_in
    # Set resolution to milliseconds instead of microseconds
    # (Fixes incompability with software based on unix time, for example mongodb)
    us = ts.microsecond
    rem = us % 1000
    if rem:
        ts = ts.replace(microsecond=us - rem)
    # Add timezone if not set
    if ts.tzinfo is None:
        # Needed? All timestamps should be iso8601 so ought to always contain timezone.
        # Yes, because it is optional in iso8601
        logger.warning(f"timestamp without timezone found, using UTC: {ts}")
        ts = ts.replace(tzinfo=timezone.utc)
    return ts


class Event(dict):
    """
    Used to represents an event.
    """

    def __init__(
        self,
        id: Optional[Id] = None,
        timestamp: Optional[ConvertibleTimestamp] = None,
        duration: Duration = 0,
        data: Optional[Data] = None,
    ) -> None:
        self["id"] = id
        if timestamp is None:
            logger.warning(
                "Event initializer did not receive a timestamp argument, "
                "using now as timestamp"
            )
            # FIXME: The typing.cast here was required for mypy to shut up, weird...
            self.timestamp = datetime.now(typing.cast(timezone, timezone.utc))
        else:
            # Parse once (previously called _timestamp_parse here AND again in setter)
            ts = _timestamp_parse(timestamp)
            self["timestamp"] = ts if ts.tzinfo is timezone.utc else ts.astimezone(timezone.utc)
        if isinstance(duration, timedelta):
            self["duration"] = duration
        elif isinstance(duration, (int, float)):
            self["duration"] = timedelta(seconds=duration)
        else:
            self.duration = duration  # type: ignore
        self["data"] = data or {}

    @classmethod
    def _from_trusted(
        cls,
        id: Optional[Id],
        timestamp: datetime,
        duration: timedelta,
        data: Data,
    ) -> "Event":
        """Fast internal constructor when timestamp (UTC, ms-precision),
        duration (timedelta), and data (dict) are already validated."""
        ev = dict.__new__(cls)
        ev["id"] = id
        ev["timestamp"] = timestamp
        ev["duration"] = duration
        ev["data"] = data
        return ev

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Event):
            return (
                self.timestamp == other.timestamp
                and self.duration == other.duration
                and self.data == other.data
            )
        else:
            raise TypeError(
                f"operator not supported between instances of '{type(self)}' and '{type(other)}'"
            )

    def __ne__(self, other: object) -> bool:
        # dict.__ne__ would compare every key including id, so define it from
        # __eq__ to keep == and != consistent
        return not self.__eq__(other)

    def __lt__(self, other: object) -> bool:
        if isinstance(other, Event):
            return self.timestamp < other.timestamp
        else:
            raise TypeError(
                f"operator not supported between instances of '{type(self)}' and '{type(other)}'"
            )

    def to_json_dict(self) -> dict:
        """Useful when sending data over the wire.
        Any mongodb interop should not use do this as it accepts datetimes."""
        json_data = self.copy()
        json_data["timestamp"] = self.timestamp.astimezone(timezone.utc).isoformat()
        json_data["duration"] = self.duration.total_seconds()
        return json_data

    def to_json_str(self) -> str:
        data = self.to_json_dict()
        return json.dumps(data)

    def _hasprop(self, propname: str) -> bool:
        """Badly named, but basically checks if the underlying
        dict has a prop, and if it is a non-empty list"""
        return propname in self and self[propname] is not None

    @property
    def id(self) -> Id:
        return self["id"] if self._hasprop("id") else None

    @id.setter
    def id(self, id: Id) -> None:
        self["id"] = id

    @property
    def data(self) -> dict:
        return self["data"] if self._hasprop("data") else {}

    @data.setter
    def data(self, data: dict) -> None:
        self["data"] = data

    @property
    def timestamp(self) -> datetime:
        return self["timestamp"]

    @timestamp.setter
    def timestamp(self, timestamp: ConvertibleTimestamp) -> None:
        ts = _timestamp_parse(timestamp)
        self["timestamp"] = ts if ts.tzinfo is timezone.utc else ts.astimezone(timezone.utc)

    @property
    def duration(self) -> timedelta:
        return self["duration"] if self._hasprop("duration") else timedelta(0)

    @duration.setter
    def duration(self, duration: Duration) -> None:
        if isinstance(duration, timedelta):
            self["duration"] = duration
        elif isinstance(duration, (int, float)):
            self["duration"] = timedelta(seconds=duration)
        elif isinstance(duration, numbers.Real):
            self["duration"] = timedelta(seconds=duration)  # type: ignore
        else:
            raise TypeError(f"Couldn't parse duration of invalid type {type(duration)}")
