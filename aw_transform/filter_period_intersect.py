import logging
from datetime import datetime, timedelta
from typing import List, Iterable, Tuple

from aw_core import Event
from timeslot import Timeslot

logger = logging.getLogger(__name__)


def _get_event_period(event: Event) -> Timeslot:
    start = event.timestamp
    end = start + event.duration
    return Timeslot(start, end)


def _replace_event_period(event: Event, period: Timeslot) -> Event:
    # A new Event with a one-level copy of data, like aw_query's _copy_events:
    # transforms only set top-level keys. deepcopy here was the largest single
    # cost of a year-long Activity query (ActivityWatch/activitywatch#1545).
    return Event(
        id=event.id,
        timestamp=period.start,
        duration=period.duration,
        data=dict(event.data),
    )


def _intersecting_bounds(
    events1: List[Event], events2: List[Event]
) -> Iterable[Tuple[Event, Event, "datetime", "datetime"]]:
    """Yield `(e1, e2, start, end)` for each overlapping pair without allocating Timeslots."""
    events1.sort(key=lambda e: e["timestamp"])
    events2.sort(key=lambda e: e["timestamp"])
    e1_i = 0
    e2_i = 0
    n1 = len(events1)
    n2 = len(events2)
    # Precompute (start, end) tuples once for events2 to avoid repeated timedelta additions
    e2_bounds = [(e["timestamp"], e["timestamp"] + e["duration"]) for e in events2]
    # First event in events2 that can still intersect events1[e1_i] or a later
    # event. events1 may overlap itself, so a later event can start inside an
    # events2 period that an earlier, longer event was walked past: each event
    # scans events2 from here instead of continuing from e2_i.
    window_start = 0
    # Start of the part of events1[e1_i] that has not been yielded yet, so that
    # overlapping events in events2 don't yield the same time twice.
    yielded_until = None
    while e1_i < n1 and window_start < n2:
        if e2_i == n2:
            # No events2 left for this event, but the next one can start earlier
            e1_i += 1
            e2_i = window_start
            yielded_until = None
            continue
        e1 = events1[e1_i]
        e1_orig_start = e1["timestamp"]
        e1_end = e1_orig_start + e1["duration"]
        e1_start = (
            yielded_until
            if yielded_until is not None and yielded_until > e1_orig_start
            else e1_orig_start
        )
        e2_start, e2_end = e2_bounds[e2_i]

        # Equivalent to Timeslot(e1_start, e1_end).intersection(Timeslot(e2_start, e2_end))
        inter_start = e1_start if e1_start >= e2_start else e2_start
        inter_end = e1_end if e1_end <= e2_end else e2_end
        if inter_start < inter_end or (
            inter_start == inter_end and (e1_start == e1_end or e2_start == e2_end)
        ):
            yield (e1, events2[e2_i], inter_start, inter_end)
            if e1_end <= e2_end:
                e1_i += 1
                e2_i = window_start
                yielded_until = None
            else:
                e2_i += 1
                yielded_until = inter_end
        else:
            # No intersection, check if event is before/after filterevent
            if e1_end <= e2_start:
                # Event ended before filter event started
                e1_i += 1
                e2_i = window_start
                yielded_until = None
            elif e2_end <= e1_start:
                # Event started after filter event ended. events1 is sorted by
                # start, so an events2 period ending before this event starts
                # can't intersect any later event either.
                if e2_i == window_start and e2_end < e1_orig_start:
                    window_start += 1
                e2_i += 1
            else:
                logger.error("Should be unreachable, skipping period")
                e1_i += 1
                e2_i = window_start
                yielded_until = None


def _intersecting_eventpairs(
    events1: List[Event], events2: List[Event]
) -> Iterable[Tuple[Event, Event, Timeslot]]:
    """A generator that yields each overlapping pair of events from two eventlists along with a Timeslot of the intersection"""
    for e1, e2, start, end in _intersecting_bounds(events1, events2):
        yield (e1, e2, Timeslot(start, end))


def filter_period_intersect(
    events: List[Event], filterevents: List[Event]
) -> List[Event]:
    """
    Filters away all events or time periods of events in which a
    filterevent does not have an intersecting time period.

    Useful for example when you want to filter away events or
    part of events during which a user was AFK.

    Usage:
      windowevents_notafk = filter_period_intersect(windowevents, notafkevents)

    Example:
      .. code-block:: none

        events1   |   =======        ======== |
        events2   | ------  ---  ---   ----   |
        result    |   ====  =          ====   |

    A JavaScript version used to exist in aw-webui but was removed in `this PR <https://github.com/ActivityWatch/aw-webui/pull/48>`_.
    """

    # A negative-duration event covers no time; passed through, it would
    # subtract time from any sum over the result. Drop it, as flood does.
    zero = timedelta(0)
    events = sorted((e for e in events if e.duration >= zero), key=lambda e: e["timestamp"])
    filterevents = sorted(
        (e for e in filterevents if e.duration >= zero), key=lambda e: e["timestamp"]
    )

    # A filter contained in an earlier one adds no coverage. Drop it once, rather
    # than rescanning it for every overlapping source event.
    # Keep a point filter at the end of an earlier one: it can yield a
    # zero-duration slice there.
    irredundant_filters = []
    covered_until = None
    for event in filterevents:
        dur = event["duration"]
        end = event["timestamp"] + dur
        if dur == zero:
            if covered_until is None or end >= covered_until:
                irredundant_filters.append(event)
        elif covered_until is None or end > covered_until:
            irredundant_filters.append(event)
            covered_until = end
    filterevents = irredundant_filters

    # Parts of overlapping events are yielded per event; put them back in time order
    result = [
        Event._from_trusted(
            e1.id,
            start,
            end - start,
            dict(e1.data),
        )
        for (e1, _, start, end) in _intersecting_bounds(events, filterevents)
    ]
    result.sort(key=lambda e: e["timestamp"])
    return result


def period_union(events1: List[Event], events2: List[Event]) -> List[Event]:
    """
    Takes a list of two events and returns a new list of events covering the union
    of the timeperiods contained in the eventlists with no overlapping events.

    .. warning:: This function strips all data from events as it cannot keep it consistent.

    Example:
      .. code-block:: none

        events1   |   -------       --------- |
        events2   | ------  ---  --    ----   |
        result    | -----------  -- --------- |
    """
    events = sorted(events1 + events2)
    merged_events = []
    if events:
        merged_events.append(events.pop(0))
    for e in events:
        last_event = merged_events[-1]

        e_p = _get_event_period(e)
        le_p = _get_event_period(last_event)

        if not e_p.gap(le_p):
            new_period = e_p.union(le_p)
            merged_events[-1] = _replace_event_period(last_event, new_period)
        else:
            merged_events.append(e)
    # Return new events without data. Clearing .data in place would also wipe
    # the data of the input events it kept as-is, which the caller may still
    # use (e.g. filter_keyvals_regex(events, ...) returns the same objects).
    return [
        Event(id=e.id, timestamp=e.timestamp, duration=e.duration, data={})
        for e in merged_events
    ]


def union(events1: List[Event], events2: List[Event]) -> List[Event]:
    """
    Concatenates and sorts union of 2 event lists and removes duplicates.

    Example:
      Merges events from a backup-bucket with events from a "living" bucket.

      .. code-block:: python

        events = union(events_backup, events_living)
    """

    events1 = sorted(events1, key=lambda e: (e.timestamp, e.duration))
    events2 = sorted(events2, key=lambda e: (e.timestamp, e.duration))
    events_union = []

    e1_i = 0
    e2_i = 0
    while e1_i < len(events1) and e2_i < len(events2):
        e1 = events1[e1_i]
        e2 = events2[e2_i]

        if e1 == e2:
            events_union.append(e1)
            e1_i += 1
            e2_i += 1
        else:
            if e1.timestamp < e2.timestamp:
                events_union.append(e1)
                e1_i += 1
            elif e1.timestamp > e2.timestamp:
                events_union.append(e2)
                e2_i += 1
            elif e1.duration < e2.duration:
                events_union.append(e1)
                e1_i += 1
            else:
                events_union.append(e2)
                e2_i += 1

    if e1_i < len(events1):
        events_union.extend(events1[e1_i:])

    if e2_i < len(events2):
        events_union.extend(events2[e2_i:])

    return events_union
