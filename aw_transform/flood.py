import logging
from datetime import datetime, timedelta
from typing import List, Optional

from aw_core.models import Event

logger = logging.getLogger(__name__)


def _floor_ms(ts: datetime) -> datetime:
    """Round down to milliseconds, as Event does with every timestamp.

    It has to happen before overlaps are removed: rounding a start afterwards
    moves it back into the event before it.
    """
    return ts.replace(microsecond=ts.microsecond // 1000 * 1000)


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

    if not events:
        return []

    zero = timedelta(0)
    pulsetime_td = timedelta(seconds=pulsetime)
    # If negative gaps are smaller than this, prune them to become zero
    negative_gap_trim_thres = timedelta(seconds=0.1)
    neg_trim = -negative_gap_trim_thres

    # Unpack Event properties once into plain [ts, dur, data, id] records so the
    # sort, visibility filter, pairwise pass, and normalization pass avoid
    # millions of Event._hasprop / property getter+setter calls.
    # Transforms that skip the constructor can hand over finer starts than Event
    # keeps, so round those here.
    raw: List[list] = [
        [_floor_ms(e.timestamp), e.duration, e.data, e.id] for e in events
    ]
    # Sort by (timestamp, duration) so shorter same-timestamp events come first.
    # This matches aw-server-rust's sort_by_timestamp behavior and ensures
    # a well-defined processing order when events share the same timestamp.
    raw.sort(key=lambda r: (r[0], r[1]))

    # Only skip zero markers inside the preceding retained event. Standalone
    # and endpoint markers can bridge short gaps. An older event's maximum end
    # is not the boundary: normalization gives the later event precedence.
    visible: List[list] = []
    # Span of the retained event the next marker is checked against. An
    # overlapping equal-data event merges into it later in the pairwise pass, so
    # it extends the span instead of replacing it: a marker inside the merged
    # span is contained even when an intervening same-data event precedes it.
    span_data: Optional[dict] = None
    span_start: Optional[datetime] = None
    span_end: Optional[datetime] = None
    for rec in raw:
        ts, dur, data = rec[0], rec[1], rec[2]
        # Negative durations are invalid (they can still be inserted, since
        # Event's duration setter has no sign check). Rust drops them before
        # the pairwise pass (aw-transform/src/flood.rs); do the same here, or
        # the midpoint rule below would rewrite them into positive coverage.
        if dur < zero:
            continue
        event_end = ts + dur
        if visible and dur == zero:
            if (
                span_start is not None
                and span_end is not None
                and span_start <= ts < span_end
            ):
                continue
        elif (
            span_data is not None
            and data == span_data
            and span_end is not None
            and ts <= span_end
        ):
            if event_end > span_end:
                span_end = event_end
        else:
            span_data, span_start, span_end = data, ts, event_end
        visible.append(rec)

    warned_about_negative_gap_safe = False
    warned_about_negative_gap_unsafe = False

    n_vis = len(visible)
    for i in range(n_vis - 1):
        e1 = visible[i]
        e2 = visible[i + 1]
        e1_ts, e1_dur, e1_data = e1[0], e1[1], e1[2]
        e2_ts, e2_dur, e2_data = e2[0], e2[1], e2[2]
        e1_end = e1_ts + e1_dur
        gap = e2_ts - e1_end

        # Sanity check in case events overlap
        if gap < zero and e1_data == e2_data:
            # Events with negative gap but same data can safely be merged
            start = e1_ts if e1_ts <= e2_ts else e2_ts
            e2_end = e2_ts + e2_dur
            end = e1_end if e1_end >= e2_end else e2_end
            e1[0] = start
            e1[1] = end - start
            e2[0] = _floor_ms(end)
            e2[1] = zero
            if not warned_about_negative_gap_safe:
                logger.warning(
                    f"Gap was of negative duration but could be safely merged ({gap.total_seconds()}s). This message will only show once per batch."
                )
                warned_about_negative_gap_safe = True
        elif gap < neg_trim and not warned_about_negative_gap_unsafe:
            # Events with negative gap but differing data cannot be merged safely
            logger.warning(
                f"Gap was of negative duration and could NOT be safely merged ({gap.total_seconds()}s). This warning will only show once per batch."
            )
            warned_about_negative_gap_unsafe = True
        elif neg_trim < gap <= pulsetime_td:
            e2_end = e2_ts + e2_dur

            if e1_data == e2_data:
                # Preserve the longer neighbour's extent while merging across
                # the gap, matching the existing semantics for equal data.
                if e1_dur >= e2_dur:
                    e1[1] = e2_end - e1_ts
                    e2[0] = _floor_ms(e2_end)
                    e2[1] = zero
                else:
                    e2[0] = e1_ts
                    e2[1] = e2_end - e1_ts
                    e1[1] = zero
            else:
                # The gap is an interval of uncertainty: without evidence that
                # either neighbour owns more of it, split it at the midpoint.
                midpoint = e1_end + gap / 2
                e1[1] = midpoint - e1_ts
                e2[0] = _floor_ms(midpoint)
                e2[1] = e2_end - midpoint

    # Pairwise flooding can mutate an event after its previous pair has already
    # been processed. Normalize the final stream so downstream consumers never
    # double-count overlapping time, and adjacent equal-data events are merged.
    # For differing data, the later event wins.
    normalized: List[list] = []
    for rec in visible:
        dur = rec[1]
        if dur <= zero:
            continue
        ts, data = rec[0], rec[2]
        while normalized:
            prev = normalized[-1]
            prev_ts, prev_dur, prev_data = prev[0], prev[1], prev[2]
            prev_end = prev_ts + prev_dur
            if not (prev_end > ts or (prev_end == ts and prev_data == data)):
                normalized.append(rec)
                break

            if prev_data == data:
                ev_end = ts + dur
                end = prev_end if prev_end >= ev_end else ev_end
                prev[1] = end - prev_ts
                break

            new_prev_dur = ts - prev_ts
            prev[1] = new_prev_dur
            if new_prev_dur <= zero:
                normalized.pop()
                continue

            normalized.append(rec)
            break
        else:
            normalized.append(rec)

    # flood only reassigns timestamp/duration (never mutates data in place), so
    # copy one level deep instead of deep-copying the whole list; deepcopy was a
    # measurable share of the year-long Activity query
    # (ActivityWatch/activitywatch#1545).
    return [
        Event(id=rec[3], timestamp=rec[0], duration=rec[1], data=dict(rec[2]))
        for rec in normalized
    ]
