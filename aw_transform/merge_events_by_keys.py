import copy
import json
import logging
import math
from typing import Any, Dict, List, Optional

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


def _canonical_scalar_key(v: Any) -> Optional[Any]:
    """Return a canonical hashable key for JSON scalar values (including stdlib
    subclasses like IntEnum / StrEnum), or None if `v` needs general handling.

    Preserves JSON serialization semantics:
    - ``1``, ``1.0``, and ``True`` stay distinct (tagged by JSON scalar kind).
    - ``-0.0`` and ``0.0`` stay distinct (``json.dumps`` emits ``"-0.0"`` vs ``"0.0"``).
    - ``IntEnum`` / ``StrEnum`` / numeric subclasses normalize to their JSON primitive.
    - Non-finite floats (``NaN``, ``Inf``) return ``None`` to delegate to ``json.dumps``.
    """
    t = type(v)
    if t is str:
        return (1, v)
    if t is int:
        return (2, v)
    if t is float:
        if not math.isfinite(v):
            return None
        if v == 0.0:
            return (3, 0.0, math.copysign(1.0, v) < 0.0)
        return (3, v)
    if t is bool:
        return (4, v)
    if v is None:
        return (0, None)
    # Handle subclasses (e.g. StrEnum, IntEnum, float subclasses). Check bool
    # before int because bool subclasses int.
    if isinstance(v, bool):
        return (4, bool(v))
    if isinstance(v, int):
        return (2, int(v))
    if isinstance(v, float):
        fv = float(v)
        if not math.isfinite(fv):
            return None
        if fv == 0.0:
            return (3, 0.0, math.copysign(1.0, fv) < 0.0)
        return (3, fv)
    if isinstance(v, str):
        return (1, str(v))
    return None


def _fast_composite_key(values: List[Any]) -> Any:
    """Build a hashable key matching ``json.dumps(values, sort_keys=True)`` for
    common JSON scalars and flat lists/tuples of scalars (including ``$category``),
    falling back to ``json.dumps`` for nested dicts/lists or non-JSON objects.

    Lists and tuples of flat scalars use the exact same key format (matching
    JSON arrays), so ``["Work"]`` and ``("Work",)`` never split into separate
    groups, and fast-path keys can never collide with nested fallback keys.
    """
    parts: List[Any] = []
    for v in values:
        sk = _canonical_scalar_key(v)
        if sk is not None:
            parts.append(sk)
        elif isinstance(v, (list, tuple)):
            seq_parts: List[Any] = []
            for item in v:
                item_key = _canonical_scalar_key(item)
                if item_key is None:
                    return json.dumps(values, sort_keys=True, default=_non_json_key)
                seq_parts.append(item_key)
            parts.append((5, tuple(seq_parts)))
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
