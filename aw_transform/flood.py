import heapq
import logging
from datetime import datetime, timedelta
from typing import List, Optional, Tuple

from aw_core.models import Event

logger = logging.getLogger(__name__)

# What a pass works on: [timestamp, duration, data, id]. Plain lists, because
# reading and setting an Event's properties a few million times is slow.
_Record = list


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
    double-counts time, and keeps what is left of the earlier one after it. Time
    that any event covers is never treated as a gap.
    Zero-duration markers inside an earlier event's half-open span are skipped
    before the pairwise pass so they cannot take its time or block a short gap.
    Standalone and endpoint markers remain eligible to bridge nearby events.

    See https://github.com/ActivityWatch/activitywatch/issues/124 for the data
    collection uncertainty that flooding is intended to handle.
    """
    # Unpack Event properties once. Transforms that skip the constructor can hand
    # over finer starts than Event keeps, so round those here.
    records: List[_Record] = [
        [_floor_ms(e.timestamp), e.duration, e.data, e.id] for e in events
    ]
    records = _flood_pass(records, pulsetime)

    # flood only reassigns timestamp/duration (never mutates data in place), so
    # copy one level deep instead of deep-copying the whole list; deepcopy was a
    # measurable share of the year-long Activity query
    # (ActivityWatch/activitywatch#1545).
    return [
        Event._from_trusted(rec[3], rec[0], rec[1], dict(rec[2])) for rec in records
    ]


def _flood_pass(raw: List[_Record], pulsetime: float) -> List[_Record]:
    """Resolve nested coverage before filling gaps, changing the given records."""
    # Originally written in aw-research: https://github.com/ActivityWatch/aw-analysis/blob/7da1f2cd8552f866f643501de633d74cdecab168/aw_analysis/flood.py
    # NOTE: This algorithm has a lot of smaller details that need to be
    #       carefully considered by anyone wishing to edit it, see:
    #        - https://github.com/ActivityWatch/aw-core/pull/73

    zero = timedelta(0)
    pulsetime_td = timedelta(seconds=pulsetime)
    # If negative gaps are smaller than this, prune them to become zero
    negative_gap_trim_thres = timedelta(seconds=0.1)
    neg_trim = -negative_gap_trim_thres

    # Sort by (timestamp, duration) so shorter same-timestamp events come first.
    # This matches aw-server-rust's sort_by_timestamp behavior and ensures
    # a well-defined processing order when events share the same timestamp.
    raw.sort(key=lambda r: (r[0], r[1]))

    # Skip zero markers inside time that an earlier event covers. An outer event
    # comes back once a nested one has ended, so its whole span counts.
    # Standalone and endpoint markers can bridge short gaps.
    #
    # Events that overlap directly or through others form a cluster. Split outer
    # events around nested ones here, before any gap is filled: time that an outer
    # event covers is not a gap, even if it lies between two nested events.
    visible: List[_Record] = []
    cluster: List[_Record] = []
    covered_until: Optional[datetime] = None
    for rec in raw:
        ts, dur = rec[0], rec[1]
        # Negative durations are invalid (they can still be inserted, since
        # Event's duration setter has no sign check). Rust drops them before
        # the pairwise pass (aw-transform/src/flood.rs); do the same here, or
        # the midpoint rule below would rewrite them into positive coverage.
        if dur < zero:
            continue
        event_end = ts + dur
        if covered_until is not None:
            if dur == zero and ts < covered_until:
                continue
            if ts >= covered_until:
                visible.extend(_resolve_nested(cluster))
                cluster = []
            if covered_until > event_end:
                event_end = covered_until
        covered_until = event_end
        cluster.append(rec)
    visible.extend(_resolve_nested(cluster))

    # Overlaps are logged at debug level: they are resolved here, and a stored one
    # comes back in every query that covers it, so a warning floods the log.
    logged_negative_gap_safe = False
    logged_negative_gap_unsafe = False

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
            if not logged_negative_gap_safe:
                logger.debug(
                    f"Gap was of negative duration but could be safely merged ({gap.total_seconds()}s). This message will only show once per batch."
                )
                logged_negative_gap_safe = True
        elif gap < neg_trim and not logged_negative_gap_unsafe:
            # Events with negative gap but differing data cannot be merged safely
            logger.debug(
                f"Gap was of negative duration and could NOT be safely merged ({gap.total_seconds()}s). This message will only show once per batch."
            )
            logged_negative_gap_unsafe = True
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
    normalized: List[_Record] = []
    for rec in visible:
        ts, dur, data = rec[0], rec[1], rec[2]
        if dur <= zero:
            continue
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

    return normalized


def _resolve_nested(cluster: List[_Record]) -> List[_Record]:
    """Split the outer events of a cluster, if it has any."""
    if len(cluster) > 1 and _has_nested_event(cluster):
        return _split_around_nested(cluster)
    return cluster


def _has_nested_event(records: List[_Record]) -> bool:
    """Whether an event with differing data ends before an earlier one does.

    A difference below a millisecond doesn't count: timestamps are truncated to
    milliseconds and durations are not, so that much can be rounding.
    """
    tolerance = timedelta(milliseconds=1)
    outer_data: Optional[dict] = None
    outer_end: Optional[datetime] = None
    for ts, dur, data, _ in records:
        end = ts + dur
        if outer_end is None or end >= outer_end:
            outer_data, outer_end = data, end
        elif outer_end - end >= tolerance and outer_data != data:
            return True
    return False


def _split_around_nested(records: List[_Record]) -> List[_Record]:
    """Resolve overlaps so that an outer event resumes after a nested one.

    At each point in time, the last event in the list that covers it wins.
    Touching pieces with equal data are joined.
    """
    spans = sorted(
        ((rec[0], rec[0] + rec[1], i) for i, rec in enumerate(records)),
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
            if last == winner or records[last][2] == records[winner][2]:
                pieces[-1] = (last_start, end, last)
                continue
        pieces.append((start, end, winner))

    # Event truncates timestamps to milliseconds, but not durations. Truncate a
    # boundary that two pieces share for both, so that they still touch.
    result: List[_Record] = []
    for n, (start, end, i) in enumerate(pieces):
        start = _floor_ms(start)
        if n + 1 < len(pieces) and pieces[n + 1][0] == end:
            end = _floor_ms(end)
        if end <= start:
            continue
        data = records[i][2]
        if result and result[-1][0] + result[-1][1] == start and result[-1][2] == data:
            result[-1][1] = end - result[-1][0]
        else:
            result.append([start, end - start, data, records[i][3]])
    return result
