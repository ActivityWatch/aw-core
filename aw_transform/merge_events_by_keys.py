import copy
import json
import logging
from typing import Any, Dict, List

from aw_core.models import Event

logger = logging.getLogger(__name__)


def _non_json_key(value: Any) -> Dict[str, str]:
    # Event data from the datastore is always JSON, like in aw-server-rust.
    # Other values (only possible through the Python API) are tagged with their
    # type, so e.g. a datetime can't merge with a string that looks the same.
    return {
        "$non-json": f"{type(value).__module__}.{type(value).__qualname__}:{value!r}"
    }


_SCALAR_TYPES = (str, int, float, bool, type(None))


def _fast_composite_key(values: List[Any]) -> Any:
    """Build a hashable key matching ``json.dumps(values, sort_keys=True)`` for
    common JSON scalar / list-of-str values (including ``$category``), falling
    back to ``json.dumps`` for nested dicts or non-JSON objects.

    Tagging each element with its exact ``type`` keeps ``1``, ``1.0``, and
    ``True`` distinct (matching JSON serialization).
    """
    parts: List[Any] = []
    for v in values:
        t = type(v)
        if t is str:
            parts.append((str, v))
        elif t is float:
            if v != v:  # NaN: delegate to json.dumps so NaN keys group like json.dumps
                return json.dumps(values, sort_keys=True, default=_non_json_key)
            parts.append((float, v))
        elif t in (int, bool, type(None)):
            parts.append((t, v))
        elif t is list and all(type(x) is str for x in v):
            parts.append((list, tuple(v)))
        else:
            return json.dumps(values, sort_keys=True, default=_non_json_key)
    return tuple(parts)


def _fast_copy_data(data: Dict[str, Any]) -> Dict[str, Any]:
    """Deep-copy event data quickly when values are scalars or flat scalar lists."""
    out: Dict[str, Any] = {}
    for k, v in data.items():
        t = type(v)
        if t in _SCALAR_TYPES:
            out[k] = v
        elif t is list and all(type(x) in _SCALAR_TYPES for x in v):
            out[k] = v.copy()
        else:
            return copy.deepcopy(data)
    return out


def merge_events_by_keys(events: List[Event], keys: List[str]) -> List[Event]:
    """
    Merges all events that share the same values for all of ``keys``, whether
    they are adjacent or not, summing their durations.

    Each merged event keeps the timestamp and the whole ``data`` of the first
    event in its group (not only the merge keys), so fields that are the same
    across the group, like ``$category`` for ``["app", "title"]``, stay
    available. Events missing any of the keys are dropped, and an empty key list
    returns no events. This matches aw-server-rust (ActivityWatch/activitywatch#1466).
    """
    if not keys:
        return []
    merged_events: Dict[Any, Event] = {}
    for event in events:
        data = event["data"]
        try:
            values = [data[key] for key in keys]
        except KeyError:
            continue
        # Group by the JSON values, like aw-server-rust (so 1 and 1.0 differ,
        # and list values such as categories work).
        composite_key = _fast_composite_key(values)
        merged = merged_events.get(composite_key)
        if merged is None:
            merged_events[composite_key] = Event._from_trusted(
                None,
                event["timestamp"],
                event["duration"],
                _fast_copy_data(data),
            )
        else:
            merged["duration"] += event["duration"]
    return list(merged_events.values())
