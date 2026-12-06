import logging
from datetime import timedelta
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


def _intersecting_eventpairs(
    events1: List[Event], events2: List[Event]
) -> Iterable[Tuple[Event, Event, Timeslot]]:
    """A generator that yields each overlapping pair of events from two eventlists along with a Timeslot of the intersection"""
    events1.sort(key=lambda e: e.timestamp)
    events2.sort(key=lambda e: e.timestamp)
    e1_i = 0
    e2_i = 0
    # First event in events2 that can still intersect events1[e1_i] or a later
    # event. events1 may overlap itself, so a later event can start inside an
    # events2 period that an earlier, longer event was walked past: each event
    # scans events2 from here instead of continuing from e2_i.
    window_start = 0
    # Start of the part of events1[e1_i] that has not been yielded yet, so that
    # overlapping events in events2 don't yield the same time twice.
    yielded_until = None
    while e1_i < len(events1) and window_start < len(events2):
        if e2_i == len(events2):
            # No events2 left for this event, but the next one can start earlier
            e1_i += 1
            e2_i = window_start
            yielded_until = None
            continue
        e1 = events1[e1_i]
        e2 = events2[e2_i]
        e1_p = _get_event_period(e1)
        if yielded_until is not None and yielded_until > e1_p.start:
            e1_p = Timeslot(yielded_until, e1_p.end)
        e2_p = _get_event_period(e2)

        ip = e1_p.intersection(e2_p)
        if ip:
            # If events intersected, yield events
            yield (e1, e2, ip)
            if e1_p.end <= e2_p.end:
                e1_i += 1
                e2_i = window_start
                yielded_until = None
            else:
                e2_i += 1
                yielded_until = ip.end
        else:
            # No intersection, check if event is before/after filterevent
            if e1_p.end <= e2_p.start:
                # Event ended before filter event started
                e1_i += 1
                e2_i = window_start
                yielded_until = None
            elif e2_p.end <= e1_p.start:
                # Event started after filter event ended. events1 is sorted by
                # start, so an events2 period ending before this event starts
                # can't intersect any later event either.
                if e2_i == window_start and e2_p.end < e1.timestamp:
                    window_start += 1
                e2_i += 1
            else:
                logger.error("Should be unreachable, skipping period")
                e1_i += 1
                e2_i = window_start
                yielded_until = None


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
    events = sorted(e for e in events if e.duration >= zero)
    filterevents = sorted(e for e in filterevents if e.duration >= zero)

    # A positive-duration filter contained in an earlier one adds no coverage.
    # Drop it once, rather than rescanning it for every overlapping source event.
    # Keep point filters: they can yield zero-duration slices at boundaries.
    irredundant_filters = []
    covered_until = None
    for event in filterevents:
        end = event.timestamp + event.duration
        if event.duration == zero:
            irredundant_filters.append(event)
        elif covered_until is None or end > covered_until:
            irredundant_filters.append(event)
            covered_until = end
    filterevents = irredundant_filters

    # Parts of overlapping events are yielded per event; put them back in time order
    return sorted(
        (
            _replace_event_period(e1, ip)
            for (e1, _, ip) in _intersecting_eventpairs(events, filterevents)
        ),
        key=lambda e: e.timestamp,
    )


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
