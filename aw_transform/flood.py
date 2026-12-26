import heapq
import logging
from datetime import datetime, timedelta
from typing import List, Optional, Tuple

from aw_core.models import Event

logger = logging.getLogger(__name__)


def flood(events: List[Event], pulsetime: float = 5) -> List[Event]:
    """Fill short gaps between events and merge nearby equal-data events.

    Events are ordered by timestamp and duration. Gaps no larger than
    ``pulsetime`` are filled. Equal-data neighbours merge across the gap; when
    their data differs, both events extend to the midpoint. Splitting an
    uncertain interval evenly is independent of the surrounding event lengths
    and matches the Rust implementation.

    Overlapping equal-data events merge. For overlapping differing-data events,
    final normalization gives the later event precedence so the result never
    double-counts time, and keeps what is left of the earlier one after it.
    Zero-duration markers inside an earlier event's half-open span are skipped
    before the pairwise pass so they cannot take its time or block a short gap.
    Standalone and endpoint markers remain eligible to bridge nearby events.

    See https://github.com/ActivityWatch/activitywatch/issues/124 for the data
    collection uncertainty that flooding is intended to handle.
    """
    flooded, split = _flood_pass(events, pulsetime)
    if split:
        # The rest of an outer event was never compared with its new neighbours,
        # so there may be gaps left to fill. Nothing overlaps any more, so one
        # more pass is enough.
        flooded, _ = _flood_pass(flooded, pulsetime)
    return flooded


def _flood_pass(events: List[Event], pulsetime: float) -> Tuple[List[Event], bool]:
    """Fill the gaps between neighbours, then resolve overlaps.

    Also returns whether an event had to be split around a nested one.
    """
    # Originally written in aw-research: https://github.com/ActivityWatch/aw-analysis/blob/7da1f2cd8552f866f643501de633d74cdecab168/aw_analysis/flood.py
    # NOTE: This algorithm has a lot of smaller details that need to be
    #       carefully considered by anyone wishing to edit it, see:
    #        - https://github.com/ActivityWatch/aw-core/pull/73

    # flood only reassigns timestamp/duration (never mutates data in place), so
    # copy one level deep instead of deep-copying the whole list; deepcopy was a
    # measurable share of the year-long Activity query
    # (ActivityWatch/activitywatch#1545).
    events = [
        Event._from_trusted(e.id, e.timestamp, e.duration, dict(e.data)) for e in events
    ]
    # Sort by (timestamp, duration) so shorter same-timestamp events come first.
    # This matches aw-server-rust's sort_by_timestamp behavior and ensures
    # a well-defined processing order when events share the same timestamp.
    events = sorted(events, key=lambda e: (e.timestamp, e.duration))
    # Skip zero markers inside time that an earlier event covers. An outer event
    # comes back once a nested one has ended, so its whole span counts.
    # Standalone and endpoint markers can bridge short gaps.
    visible_events: List[Event] = []
    covered_until: Optional[datetime] = None
    for event in events:
        # Negative durations are invalid (they can still be inserted, since
        # Event's duration setter has no sign check). Rust drops them before
        # the pairwise pass (aw-transform/src/flood.rs); do the same here, or
        # the midpoint rule below would rewrite them into positive coverage.
        if event.duration < timedelta(0):
            continue
        event_end = event.timestamp + event.duration
        if covered_until is not None:
            if event.duration == timedelta(0) and event.timestamp < covered_until:
                continue
            event_end = max(covered_until, event_end)
        covered_until = event_end
        visible_events.append(event)
    events = visible_events

    # If negative gaps are smaller than this, prune them to become zero
    negative_gap_trim_thres = timedelta(seconds=0.1)

    # Overlaps are logged at debug level: they are resolved here, and a stored one
    # comes back in every query that covers it, so a warning floods the log.
    logged_negative_gap_safe = False
    logged_negative_gap_unsafe = False

    for e1, e2 in zip(events[:-1], events[1:]):
        gap = e2.timestamp - (e1.timestamp + e1.duration)

        # Sanity check in case events overlap
        if gap < timedelta(0) and e1.data == e2.data:
            # Events with negative gap but same data can safely be merged
            start = min(e1.timestamp, e2.timestamp)
            end = max(e1.timestamp + e1.duration, e2.timestamp + e2.duration)
            e1.timestamp, e1.duration = start, (end - start)
            e2.timestamp, e2.duration = end, timedelta(0)
            if not logged_negative_gap_safe:
                logger.debug(
                    f"Gap was of negative duration but could be safely merged ({gap.total_seconds()}s). This message will only show once per batch."
                )
                logged_negative_gap_safe = True
        elif gap < -negative_gap_trim_thres and not logged_negative_gap_unsafe:
            # Events with negative gap but differing data cannot be merged safely,
            # the normalization below resolves them.
            logger.debug(
                f"Gap was of negative duration and could NOT be safely merged ({gap.total_seconds()}s). This message will only show once per batch."
            )
            logged_negative_gap_unsafe = True
            # logger.warning("Event 1 (id {}): {} {}".format(e1.id, e1.timestamp, e1.duration))
            # logger.warning("Event 2 (id {}): {} {}".format(e2.id, e2.timestamp, e2.duration))
        elif -negative_gap_trim_thres < gap <= timedelta(seconds=pulsetime):
            e2_end = e2.timestamp + e2.duration

            if e1.data == e2.data:
                # Preserve the longer neighbour's extent while merging across
                # the gap, matching the existing semantics for equal data.
                if e1.duration >= e2.duration:
                    e1.duration = e2_end - e1.timestamp
                    e2.timestamp = e2_end
                    e2.duration = timedelta(0)
                else:
                    e2.timestamp = e1.timestamp
                    e2.duration = e2_end - e2.timestamp
                    e1.duration = timedelta(0)
            else:
                # The gap is an interval of uncertainty: without evidence that
                # either neighbour owns more of it, split it at the midpoint.
                midpoint = e1.timestamp + e1.duration + gap / 2
                e1.duration = midpoint - e1.timestamp
                e2.timestamp = midpoint
                e2.duration = e2_end - midpoint

    events = [e for e in events if e.duration > timedelta(0)]
    if _has_nested_event(events):
        return _split_around_nested(events), True

    # Pairwise flooding can mutate an event after its previous pair has already
    # been processed. Normalize the final stream so downstream consumers never
    # double-count overlapping time, and adjacent equal-data events are merged.
    # For differing data, the later event wins.
    #
    # Touching (not only overlapping) equal-data events are merged since the
    # pairwise pass leaves a merged-away event as a zero-duration placeholder at
    # the end of the merged event, so a chain of equal-data events can come out
    # as adjacent pieces.
    def _needs_merge(previous: Event, event: Event) -> bool:
        previous_end = previous.timestamp + previous.duration
        return previous_end > event.timestamp or (
            previous_end == event.timestamp and previous.data == event.data
        )

    normalized: List[Event] = []
    for event in events:
        while normalized and _needs_merge(normalized[-1], event):
            previous = normalized[-1]

            if previous.data == event.data:
                end = max(
                    previous.timestamp + previous.duration,
                    event.timestamp + event.duration,
                )
                previous.duration = end - previous.timestamp
                break

            previous.duration = event.timestamp - previous.timestamp
            if previous.duration <= timedelta(0):
                normalized.pop()
                continue

            normalized.append(event)
            break
        else:
            normalized.append(event)

    return normalized, False


def _has_nested_event(events: List[Event]) -> bool:
    """Whether an event with differing data ends before an earlier one does.

    A difference below a millisecond doesn't count: timestamps are truncated to
    milliseconds and durations are not, so filled gaps leave such overlaps.
    """
    tolerance = timedelta(milliseconds=1)
    outer: Optional[Event] = None
    outer_end: Optional[datetime] = None
    for event in events:
        end = event.timestamp + event.duration
        if outer is None or outer_end is None or end >= outer_end:
            outer, outer_end = event, end
        elif outer_end - end >= tolerance and outer.data != event.data:
            return True
    return False


def _split_around_nested(events: List[Event]) -> List[Event]:
    """Resolve overlaps so that an outer event resumes after a nested one.

    At each point in time, the last event in the list that covers it wins.
    Touching pieces with equal data are joined.
    """
    spans = sorted(
        ((e.timestamp, e.timestamp + e.duration, i) for i, e in enumerate(events)),
        key=lambda span: (span[0], span[2]),
    )
    boundaries = sorted({t for start, end, _ in spans for t in (start, end)})

    # (start, end, index of the event that wins)
    pieces: List[Tuple[datetime, datetime, int]] = []
    # Started events, the last in the list on top. One that has ended is removed
    # when it comes to the top.
    active: List[Tuple[int, datetime]] = []
    upcoming = 0
    for start, end in zip(boundaries, boundaries[1:]):
        while upcoming < len(spans) and spans[upcoming][0] <= start:
            _, event_end, i = spans[upcoming]
            heapq.heappush(active, (-i, event_end))
            upcoming += 1
        while active and active[0][1] <= start:
            heapq.heappop(active)
        if not active:
            continue
        winner = -active[0][0]
        if pieces and pieces[-1][1] == start:
            last_start, _, last = pieces[-1]
            if last == winner or events[last].data == events[winner].data:
                pieces[-1] = (last_start, end, last)
                continue
        pieces.append((start, end, winner))

    # Event truncates timestamps to milliseconds, but not durations. Truncate a
    # boundary that two pieces share for both, so that they still touch.
    result: List[Event] = []
    for n, (start, end, i) in enumerate(pieces):
        start = _truncate_ms(start)
        if n + 1 < len(pieces) and pieces[n + 1][0] == end:
            end = _truncate_ms(end)
        if end <= start:
            continue
        event = events[i]
        if (
            result
            and result[-1].timestamp + result[-1].duration == start
            and result[-1].data == event.data
        ):
            result[-1].duration = end - result[-1].timestamp
        else:
            result.append(
                Event._from_trusted(event.id, start, end - start, dict(event.data))
            )
    return result


def _truncate_ms(t: datetime) -> datetime:
    return t.replace(microsecond=t.microsecond // 1000 * 1000)
