import logging
from functools import lru_cache
from typing import List

from aw_core.models import Event

from .timed_regex import TimedPattern, composed

logger = logging.getLogger(__name__)


# Shared across queries, so that a slow pattern is remembered as slow.
_compile = lru_cache(maxsize=128)(TimedPattern)


def filter_keyvals(
    events: List[Event], key: str, vals: List[str], exclude=False
) -> List[Event]:
    def predicate(event):
        return key in event.data and event.data[key] in vals

    if exclude:
        return [e for e in events if not predicate(e)]
    else:
        return [e for e in events if predicate(e)]


def filter_keyvals_regex(events: List[Event], key: str, regex: str) -> List[Event]:
    r = _compile(regex)

    def predicate(event):
        value = event.data.get(key)
        # Non-string values (null, numbers, lists) never match, as in aw-server-rust.
        return isinstance(value, str) and bool(r.search(composed(value)))

    return [e for e in events if predicate(e)]
