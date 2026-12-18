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
    double-counts time. Zero-duration markers inside the preceding retained
    event's half-open span (extended by overlapping equal-data events that merge
    into it) are skipped before the pairwise pass so they
    cannot block a short gap. Standalone and endpoint markers remain eligible to
    bridge nearby events, even inside an older event superseded by a later one.

    See https://github.com/ActivityWatch/activitywatch/issues/124 for the data
    collection uncertainty that flooding is intended to handle.
    """
    # Originally written in aw-research (see _flood_pass for the algorithm notes).
    flooded, overlapped = _flood_pass(events, pulsetime)
    # Bounded: each extra pass only fills gaps in already-disjoint output.
    for _ in range(8):
        if not overlapped:
            break
        again, _ = _flood_pass(flooded, pulsetime)
        if again == flooded:
            break
        flooded = again
    return flooded


def _flood_pass(events: List[Event], pulsetime: float) -> Tuple[List[Event], bool]:
    """One pairwise gap-filling pass plus normalization.

    Returns the normalized events and whether any of them still overlapped
    after the pairwise pass (so an outer tail may have been resumed, which the
    pairwise pass never saw).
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
        Event(id=e.id, timestamp=e.timestamp, duration=e.duration, data=dict(e.data))
        for e in events
    ]
    # Sort by (timestamp, duration) so shorter same-timestamp events come first.
    # This matches aw-server-rust's sort_by_timestamp behavior and ensures
    # a well-defined processing order when events share the same timestamp.
    events = sorted(events, key=lambda e: (e.timestamp, e.duration))
    # Only skip zero markers inside the preceding retained event. Standalone
    # and endpoint markers can bridge short gaps. An older event's maximum end
    # is not the boundary: normalization gives the later event precedence.
    visible_events: List[Event] = []
    # Span of the retained event the next marker is checked against. An
    # overlapping equal-data event merges into it later in the pairwise pass, so
    # it extends the span instead of replacing it: a marker inside the merged
    # span is contained even when an intervening same-data event precedes it.
    span_data: Optional[dict] = None
    span_start: Optional[datetime] = None
    span_end: Optional[datetime] = None
    for event in events:
        # Negative durations are invalid (they can still be inserted, since
        # Event's duration setter has no sign check). Rust drops them before
        # the pairwise pass (aw-transform/src/flood.rs); do the same here, or
        # the midpoint rule below would rewrite them into positive coverage.
        if event.duration < timedelta(0):
            continue
        event_end = event.timestamp + event.duration
        if visible_events and event.duration == timedelta(0):
            if (
                span_start is not None
                and span_end is not None
                and span_start <= event.timestamp < span_end
            ):
                continue
        elif (
            span_data is not None
            and event.data == span_data
            and span_end is not None
            and event.timestamp <= span_end
        ):
            span_end = max(span_end, event_end)
        else:
            span_data, span_start, span_end = event.data, event.timestamp, event_end
        visible_events.append(event)
    events = visible_events

    # If negative gaps are smaller than this, prune them to become zero
    negative_gap_trim_thres = timedelta(seconds=0.1)

    warned_about_negative_gap_safe = False
    warned_about_negative_gap_unsafe = False

    for e1, e2 in zip(events[:-1], events[1:]):
        gap = e2.timestamp - (e1.timestamp + e1.duration)

        # Sanity check in case events overlap
        if gap < timedelta(0) and e1.data == e2.data:
            # Events with negative gap but same data can safely be merged
            start = min(e1.timestamp, e2.timestamp)
            end = max(e1.timestamp + e1.duration, e2.timestamp + e2.duration)
            e1.timestamp, e1.duration = start, (end - start)
            e2.timestamp, e2.duration = end, timedelta(0)
            if not warned_about_negative_gap_safe:
                logger.warning(
                    f"Gap was of negative duration but could be safely merged ({gap.total_seconds()}s). This message will only show once per batch."
                )
                warned_about_negative_gap_safe = True
        elif gap < -negative_gap_trim_thres and not warned_about_negative_gap_unsafe:
            # Events with negative gap but differing data cannot be merged safely
            logger.warning(
                f"Gap was of negative duration and could NOT be safely merged ({gap.total_seconds()}s). This warning will only show once per batch."
            )
            warned_about_negative_gap_unsafe = True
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

    # Pairwise flooding can mutate an event after its previous pair has already
    # been processed, and a shorter nested event with differing data leaves the
    # outer event's tail after it. Normalize with a sweep-line pass so
    # downstream consumers never double-count overlapping time, outer tails
    # resume once an inner event ends, and adjacent equal-data pieces merge.
    # For differing data, the later event in the ordered stream wins.
    positive_events = [
        (idx, e.timestamp, e.timestamp + e.duration, e)
        for idx, e in enumerate(events)
        if e.duration > timedelta(0)
    ]
    if not positive_events:
        return [], False

    boundaries = sorted(
        {t for _idx, start, end, _e in positive_events for t in (start, end)}
    )
    by_start = sorted(positive_events, key=lambda item: (item[1], item[0]))
    active: List[Tuple[int, datetime, Event]] = []
    pos = 0
    n = len(by_start)

    # (start, end, winner) per elementary interval, adjacent equal-data
    # intervals already joined.
    pieces: List[Tuple[datetime, datetime, Event]] = []
    # An overlap exists iff an event starts before an earlier-starting one ends.
    # (len(active) can't tell: expired entries stay buried in the lazy heap.)
    overlapped = False
    max_end: Optional[datetime] = None
    for _idx, start, end, _e in by_start:
        if max_end is not None and start < max_end:
            overlapped = True
            break
        max_end = end if max_end is None else max(max_end, end)
    for t_start, t_end in zip(boundaries, boundaries[1:]):
        while pos < n and by_start[pos][1] <= t_start:
            idx, _start, end, event = by_start[pos]
            heapq.heappush(active, (-idx, end, event))
            pos += 1
        while active and active[0][1] <= t_start:
            heapq.heappop(active)
        if not active:
            continue
        winner = active[0][2]
        if pieces and pieces[-1][1] == t_start and pieces[-1][2].data == winner.data:
            pieces[-1] = (pieces[-1][0], t_end, pieces[-1][2])
        else:
            pieces.append((t_start, t_end, winner))

    # Emit. Event timestamps are truncated to milliseconds while durations keep
    # microseconds, so a boundary shared by two pieces is truncated for both:
    # the tail then starts exactly where the nested event ends instead of
    # overlapping it. Only the end of a run keeps its exact end.
    normalized: List[Event] = []
    reused = set()
    for i, (p_start, p_end, winner) in enumerate(pieces):
        start = _truncate_ms(p_start)
        contiguous = i + 1 < len(pieces) and pieces[i + 1][0] == p_end
        end = _truncate_ms(p_end) if contiguous else p_end
        if end <= start:
            continue
        if (
            normalized
            and normalized[-1].timestamp + normalized[-1].duration == start
            and normalized[-1].data == winner.data
        ):
            normalized[-1].duration = end - normalized[-1].timestamp
            continue
        if id(winner) in reused:
            event = Event(id=winner.id, timestamp=start, data=dict(winner.data))
            event.duration = end - start
        else:
            # The first piece of an event reuses the copy made above.
            reused.add(id(winner))
            event = winner
            event.timestamp = start
            event.duration = end - start
        normalized.append(event)

    return normalized, overlapped


def _truncate_ms(t: datetime) -> datetime:
    return t.replace(microsecond=t.microsecond // 1000 * 1000)
