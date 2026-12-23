import logging
from datetime import datetime, timedelta
from typing import List, Optional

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
    for event in (e for e in events if e.duration > timedelta(0)):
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

    return normalized
