import random
from datetime import datetime, timedelta, timezone

from aw_core.models import Event
from aw_transform import flood


now = datetime.now(tz=timezone.utc)
td1s = timedelta(seconds=1)


def test_flood_differing_data_meet_at_gap_midpoint():
    events = [
        Event(timestamp=now, duration=10, data={"a": 0}),
        Event(timestamp=now + 14 * td1s, duration=5, data={"b": 1}),
    ]

    flooded = flood(events)

    assert flooded == [
        Event(timestamp=now, duration=12, data={"a": 0}),
        Event(timestamp=now + 12 * td1s, duration=7, data={"b": 1}),
    ]


def test_flood_forward_merge():
    events = [
        Event(timestamp=now, duration=10),
        Event(timestamp=now + 15 * td1s, duration=5),
    ]
    flooded = flood(events)
    assert len(flooded) == 1
    assert flooded[0].duration == timedelta(seconds=20)


def test_flood_adjacent_same_data_merge():
    """Adjacent events (gap of zero) with the same data are merged, like in aw-server-rust."""
    events = [
        Event(timestamp=now, duration=10, data={"a": 0}),
        Event(timestamp=now + 10 * td1s, duration=10, data={"a": 0}),
    ]
    assert flood(events) == [Event(timestamp=now, duration=20, data={"a": 0})]


def test_flood_merges_chains():
    """Chains of equal-data events merge into one event in a single pass."""
    adjacent = [
        Event(timestamp=now + i * 10 * td1s, duration=10, data={"a": 0})
        for i in range(3)
    ]
    assert flood(adjacent) == [Event(timestamp=now, duration=30, data={"a": 0})]

    gaps = [
        Event(timestamp=now, duration=10, data={"a": 0}),
        Event(timestamp=now + 12 * td1s, duration=1, data={"a": 0}),
        Event(timestamp=now + 14 * td1s, duration=1, data={"a": 0}),
    ]
    flooded = flood(gaps)
    assert flooded == [Event(timestamp=now, duration=15, data={"a": 0})]
    assert flood(flooded) == flooded


def test_flood_touching_chains():
    """Touching chains merge only neighbours with equal data."""

    def chain(*datas):
        return [
            Event(timestamp=now + i * 10 * td1s, duration=10, data=data)
            for i, data in enumerate(datas)
        ]

    a, b, c = {"a": 0}, {"b": 0}, {"c": 0}
    # Differing neighbours are kept as they are
    assert flood(chain(a, b, a)) == chain(a, b, a)
    assert flood(chain(a, b, c)) == chain(a, b, c)
    # Equal neighbours merge into one event
    assert flood(chain(a, a, a)) == [Event(timestamp=now, duration=30, data=a)]
    # Mixed: only the equal run merges
    assert flood(chain(a, a, b, a)) == [
        Event(timestamp=now, duration=20, data=a),
        Event(timestamp=now + 20 * td1s, duration=10, data=b),
        Event(timestamp=now + 30 * td1s, duration=10, data=a),
    ]


def test_flood_adjacent_differing_data_unchanged():
    events = [
        Event(timestamp=now, duration=10, data={"a": 0}),
        Event(timestamp=now + 10 * td1s, duration=10, data={"b": 0}),
    ]
    assert flood(events) == events


def test_flood_backward_merge():
    events = [
        Event(timestamp=now, duration=5),
        Event(timestamp=now + 10 * td1s, duration=10),
    ]
    flooded = flood(events)
    assert len(flooded) == 1
    assert flooded[0].duration == timedelta(seconds=20)


def test_flood_negative_gap_same_data():
    events = [
        Event(timestamp=now, duration=100, data={"a": 0}),
        Event(timestamp=now, duration=5, data={"a": 0}),
    ]
    flooded = flood(events)
    total_duration = sum((e.duration for e in flooded), timedelta(0))
    assert len(flooded) == 1
    assert total_duration == timedelta(seconds=100)


def test_flood_negative_gap_differing_data():
    events = [
        Event(timestamp=now, duration=5, data={"a": 0}),
        Event(timestamp=now, duration=100, data={"b": 1}),
    ]
    flooded = flood(events)
    assert flooded == [events[1]]


def test_flood_overlap_does_not_warn(caplog):
    """Overlaps are resolved, and a stored one is met again by every query."""
    events = [
        Event(timestamp=now, duration=5, data={"a": 0}),
        Event(timestamp=now, duration=100, data={"a": 0}),
        Event(timestamp=now + 50 * td1s, duration=100, data={"b": 1}),
    ]
    with caplog.at_level("DEBUG", logger="aw_transform.flood"):
        flooded = flood(events)
    assert [e.duration for e in flooded] == [50 * td1s, 100 * td1s]
    assert [r.levelname for r in caplog.records] == ["DEBUG", "DEBUG"]


def test_flood_zero_duration_chain_does_not_leave_overlaps():
    events = [
        Event(timestamp=now, duration=0, data={"title": "first"}),
        Event(timestamp=now, duration=1, data={"title": "first"}),
        Event(timestamp=now, duration=1, data={"title": "second"}),
    ]

    flooded = flood(events)

    assert flooded == [events[2]]
    assert all(
        previous.timestamp + previous.duration <= current.timestamp
        for previous, current in zip(flooded, flooded[1:])
    )


def test_flood_normalization_preserves_non_overlapping_tail():
    events = [
        Event(timestamp=now, duration=10, data={"title": "first"}),
        Event(timestamp=now + 5 * td1s, duration=2, data={"title": "second"}),
        Event(timestamp=now + 12 * td1s, duration=1, data={"title": "third"}),
    ]

    flooded = flood(events)

    assert flooded == [
        Event(timestamp=now, duration=5, data={"title": "first"}),
        Event(timestamp=now + 5 * td1s, duration=2, data={"title": "second"}),
        Event(timestamp=now + 7 * td1s, duration=4, data={"title": "first"}),
        Event(timestamp=now + 11 * td1s, duration=2, data={"title": "third"}),
    ]


def test_flood_normalization_merges_same_data_after_zero_duration_event():
    events = [
        Event(timestamp=now, duration=0, data={"title": "zero"}),
        Event(timestamp=now, duration=10, data={"title": "same"}),
        Event(timestamp=now + 5 * td1s, duration=10, data={"title": "same"}),
    ]

    flooded = flood(events)

    assert flooded == [Event(timestamp=now, duration=15, data={"title": "same"})]


def test_flood_negative_small_gap_differing_data():
    events = [
        Event(timestamp=now, duration=100, data={"b": 1}),
        Event(timestamp=now + 99.99 * td1s, duration=100, data={"a": 0}),
    ]
    flooded = flood(events)
    duration = sum((e.duration for e in flooded), timedelta(0))
    assert duration == timedelta(seconds=100 + 99.99)


def test_flood_with_custom_pulsetime():
    # Events with a 30s gap between them (simulating 30s poll_time)
    events = [
        Event(timestamp=now, duration=5, data={"a": 0}),
        Event(timestamp=now + 35 * td1s, duration=5, data={"b": 1}),
    ]

    # Default pulsetime=5: gap (30s) > pulsetime, so no flooding
    flooded_default = flood(events)
    assert len(flooded_default) == 2
    total_duration_default = sum((e.duration for e in flooded_default), timedelta(0))
    assert total_duration_default == timedelta(seconds=10)

    # pulsetime=31: gap (30s) <= pulsetime, so both events extend to midpoint
    flooded_custom = flood(events, pulsetime=31)
    assert flooded_custom == [
        Event(timestamp=now, duration=20, data={"a": 0}),
        Event(timestamp=now + 20 * td1s, duration=20, data={"b": 1}),
    ]


def test_flood_zero_duration_does_not_block_neighbour_gap():
    """A dropped zero-duration event must not eat the pairwise slot of a gap.

    Reporter fixture from ActivityWatch/aw-core#201, default pulsetime=5.
    The 2s gap (16 -> 18) is filled at the midpoint unless a duration-0
    marker between the neighbours occupies the adjacent zip() pair.
    """
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def ev(off, dur, tag):
        return Event(
            timestamp=t0 + timedelta(seconds=off),
            duration=timedelta(seconds=dur),
            data={"t": tag},
        )

    without_marker = flood([ev(9, 1, "b"), ev(9, 7, "c"), ev(18, 1, "a")])
    with_marker = flood(
        [ev(9, 1, "b"), ev(9, 7, "c"), ev(12, 0, "marker"), ev(18, 1, "a")]
    )
    expected = [
        Event(
            timestamp=t0 + timedelta(seconds=9),
            duration=timedelta(seconds=8),
            data={"t": "c"},
        ),
        Event(
            timestamp=t0 + timedelta(seconds=17),
            duration=timedelta(seconds=2),
            data={"t": "a"},
        ),
    ]
    assert without_marker == expected
    assert with_marker == expected
    assert flood(with_marker) == with_marker


def test_flood_idempotent():
    """flood() applied repeatedly should produce the same result."""
    events = [
        # slight overlap, same data
        Event(timestamp=now, duration=10, data={"a": 0}),
        Event(timestamp=now + 9 * td1s, duration=5, data={"a": 0}),
        # different data, no overlap
        Event(timestamp=now + 15 * td1s, duration=5, data={"b": 0}),
    ]
    flood_first = flood(events, pulsetime=0)
    flooded = flood_first
    for _ in range(2):
        flooded = flood(flooded, pulsetime=0)
        assert flood_first == flooded

    assert sum((e.duration for e in flooded), timedelta(0)) == 19 * td1s


def test_flood_unsafe_gap():
    """Overlapping events with differing data must not double-count time."""
    events = [
        Event(timestamp=now, duration=10, data={"a": 0}),
        Event(timestamp=now + 9 * td1s, duration=5, data={"b": 0}),
    ]
    flooded = flood(events, pulsetime=0)

    # Total duration must not exceed the span covered by the two events
    assert sum((e.duration for e in flooded), timedelta(0)) == 14 * td1s


def test_flood_does_not_mutate_input():
    """flood() copies events one level deep: inputs (and their data) stay untouched."""
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    events = [
        Event(
            id=1,
            timestamp=t0,
            duration=timedelta(seconds=10),
            data={"app": "a", "nested": {"k": 1}},
        ),
        Event(
            id=2,
            timestamp=t0 + timedelta(seconds=12),
            duration=timedelta(seconds=10),
            data={"app": "a", "nested": {"k": 1}},
        ),
    ]
    snapshot = [(e.id, e.timestamp, e.duration, dict(e.data)) for e in events]

    result = flood(events, pulsetime=5)

    assert [(e.id, e.timestamp, e.duration, dict(e.data)) for e in events] == snapshot
    assert len(result) == 1
    assert all(r is not e for r in result for e in events)
    assert all(r.data is not e.data for r in result for e in events)
    result[0].data["app"] = "changed"
    assert events[0].data["app"] == "a"


def test_flood_negative_duration_events_are_dropped():
    """Ported from aw-server-rust's test_flood_negative_duration_does_not_bridge_gap."""
    events = [
        Event(timestamp=now, duration=1, data={"app": "a"}),
        Event(timestamp=now + 3 * td1s, duration=-1, data={"app": "invalid"}),
        Event(timestamp=now + 7 * td1s, duration=1, data={"app": "b"}),
    ]
    flooded = flood(events, pulsetime=5)

    assert flooded == [
        Event(timestamp=now, duration=1, data={"app": "a"}),
        Event(timestamp=now + 7 * td1s, duration=1, data={"app": "b"}),
    ]

    # A lone negative-duration event must not survive either.
    assert (
        flood(
            [Event(timestamp=now + 3 * td1s, duration=-1, data={"app": "invalid"})],
            pulsetime=5,
        )
        == []
    )


def test_flood_preserves_standalone_zero_duration_bridge():
    events = [
        Event(timestamp=now, duration=1, data={"app": "a"}),
        Event(timestamp=now + 5 * td1s, duration=0, data={"app": "marker"}),
        Event(timestamp=now + 10 * td1s, duration=1, data={"app": "b"}),
    ]
    assert flood(events) == [
        Event(timestamp=now, duration=3, data={"app": "a"}),
        Event(timestamp=now + 3 * td1s, duration=4.5, data={"app": "marker"}),
        Event(timestamp=now + 7.5 * td1s, duration=3.5, data={"app": "b"}),
    ]
    assert sum((e.duration for e in flood(events)), timedelta()) == 11 * td1s


def test_flood_zero_marker_in_the_rest_of_an_outer_event_is_skipped():
    events = [
        Event(timestamp=now, duration=10, data={"app": "a"}),
        Event(timestamp=now + 5 * td1s, duration=1, data={"app": "nested"}),
        Event(timestamp=now + 8 * td1s, duration=0, data={"app": "marker"}),
        Event(timestamp=now + 12 * td1s, duration=1, data={"app": "b"}),
    ]
    assert flood(events) == [
        Event(timestamp=now, duration=5, data={"app": "a"}),
        Event(timestamp=now + 5 * td1s, duration=1, data={"app": "nested"}),
        Event(timestamp=now + 6 * td1s, duration=5, data={"app": "a"}),
        Event(timestamp=now + 11 * td1s, duration=2, data={"app": "b"}),
    ]


def test_flood_zero_marker_at_endpoint_still_bridges():
    events = [
        Event(timestamp=now, duration=1, data={"app": "a"}),
        Event(timestamp=now + td1s, duration=0, data={"app": "marker"}),
        Event(timestamp=now + 6 * td1s, duration=1, data={"app": "b"}),
    ]
    assert flood(events) == [
        Event(timestamp=now, duration=1, data={"app": "a"}),
        Event(timestamp=now + td1s, duration=2.5, data={"app": "marker"}),
        Event(timestamp=now + 3.5 * td1s, duration=3.5, data={"app": "b"}),
    ]


def test_flood_zero_marker_inside_merged_equal_data_span_is_skipped():
    # B merges into A, so a marker inside A's span must not survive just because
    # B (a same-data event) sits between A and the marker.
    events = [
        Event(timestamp=now, duration=10, data={"app": "a"}),
        Event(timestamp=now + 2 * td1s, duration=1, data={"app": "a"}),
        Event(timestamp=now + 4 * td1s, duration=0, data={"app": "marker"}),
        Event(timestamp=now + 12 * td1s, duration=1, data={"app": "b"}),
    ]
    without_marker = flood([events[0], events[1], events[3]])
    assert flood(events) == without_marker
    assert sum((e.duration for e in flood(events)), timedelta()) == 13 * td1s


def test_flood_preserves_outer_tail_after_nested_differing_event():
    # Regression test for ActivityWatch/aw-core#230
    events = [
        Event(timestamp=now, duration=600, data={"url": "a"}),
        Event(timestamp=now + 100 * td1s, duration=100, data={"url": "b"}),
    ]
    flooded = flood(events)
    assert flooded == [
        Event(timestamp=now, duration=100, data={"url": "a"}),
        Event(timestamp=now + 100 * td1s, duration=100, data={"url": "b"}),
        Event(timestamp=now + 200 * td1s, duration=400, data={"url": "a"}),
    ]
    assert sum((e.duration for e in flooded), timedelta()) == 600 * td1s
    assert flood(flooded) == flooded


def test_flood_preserves_outer_tail_across_multiple_and_doubly_nested_events():
    events = [
        Event(timestamp=now, duration=600, data={"url": "a"}),
        Event(timestamp=now + 100 * td1s, duration=300, data={"url": "b"}),
        Event(timestamp=now + 200 * td1s, duration=50, data={"url": "c"}),
    ]
    flooded = flood(events)
    assert flooded == [
        Event(timestamp=now, duration=100, data={"url": "a"}),
        Event(timestamp=now + 100 * td1s, duration=100, data={"url": "b"}),
        Event(timestamp=now + 200 * td1s, duration=50, data={"url": "c"}),
        Event(timestamp=now + 250 * td1s, duration=150, data={"url": "b"}),
        Event(timestamp=now + 400 * td1s, duration=200, data={"url": "a"}),
    ]
    assert sum((e.duration for e in flooded), timedelta()) == 600 * td1s


def test_flood_fills_gap_after_resumed_outer_tail_and_is_idempotent():
    # a's tail resumes at 200 and must bridge the 3s gap to d (pulsetime=5);
    # the (b, d) neighbour pair alone is 403s apart and never fills it.
    events = [
        Event(timestamp=now, duration=600, data={"a": 0}),
        Event(timestamp=now + 100 * td1s, duration=100, data={"b": 1}),
        Event(timestamp=now + 603 * td1s, duration=1, data={"d": 2}),
    ]

    flooded = flood(events, pulsetime=5)

    assert flooded == [
        Event(timestamp=now, duration=100, data={"a": 0}),
        Event(timestamp=now + 100 * td1s, duration=100, data={"b": 1}),
        Event(timestamp=now + 200 * td1s, duration=401.5, data={"a": 0}),
        Event(timestamp=now + 601.5 * td1s, duration=2.5, data={"d": 2}),
    ]
    assert flood(flooded, pulsetime=5) == flooded


def test_flood_nested_event_with_fractional_millisecond_boundary():
    start = now.replace(microsecond=0)
    events = [
        Event(timestamp=start, duration=10, data={"a": 0}),
        Event(timestamp=start + td1s, duration=1.0005, data={"b": 1}),
    ]

    flooded = flood(events)

    # No overlap between emitted pieces and the outer end is preserved.
    assert len(flooded) == 3
    for prev, nxt in zip(flooded, flooded[1:]):
        assert prev.timestamp + prev.duration == nxt.timestamp
    assert flooded[-1].timestamp + flooded[-1].duration == start + 10 * td1s
    assert flood(flooded) == flooded


def test_flood_nested_event_keeps_input_events_unmodified_and_ids():
    outer = Event(id=7, timestamp=now, duration=10, data={"a": 0})
    inner = Event(id=8, timestamp=now + 2 * td1s, duration=2, data={"b": 1})
    outer_ts = outer.timestamp

    flooded = flood([outer, inner])

    assert [e.id for e in flooded] == [7, 8, 7]
    assert outer.duration == timedelta(seconds=10)
    assert outer.timestamp == outer_ts


def test_flood_without_nested_events_skips_the_split(monkeypatch):
    # Events that only touch or partly overlap must not take the slow path.
    import sys

    # aw_transform.flood is the function; the module lives in sys.modules.
    flood_module = sys.modules[flood.__module__]

    def unexpected(events):
        raise AssertionError("nothing is nested")

    monkeypatch.setattr(flood_module, "_split_around_nested", unexpected)
    events = [
        Event(timestamp=now + i * 10 * td1s, duration=8.999, data={"a": i})
        for i in range(4)
    ]
    # A partial overlap has no tail to keep either.
    events.append(Event(timestamp=now + 35 * td1s, duration=10, data={"b": 1}))

    assert len(flood_module.flood(events)) == 5


def test_flood_mixed_stream_preserves_ids_and_isolates_data():
    # Covers sorting, negative-duration drop, equal-data chain merge,
    # differing-data midpoint split, overlap normalization, and shallow-copy
    # isolation of output Event.data dicts.
    d_a = {"app": "a"}
    d_b = {"app": "b"}
    events = [
        Event(id=3, timestamp=now + 10 * td1s, duration=2, data=d_b),
        Event(id=1, timestamp=now, duration=4, data=d_a),
        Event(id=2, timestamp=now + 6 * td1s, duration=2, data=d_a),
        Event(id=9, timestamp=now + 3 * td1s, duration=-1, data=d_b),
    ]
    result = flood(events)
    assert result == [
        Event(id=1, timestamp=now, duration=9, data={"app": "a"}),
        Event(id=3, timestamp=now + 9 * td1s, duration=3, data={"app": "b"}),
    ]
    assert result[0].id == 1
    assert result[1].id == 3
    result[0].data["app"] = "mutated"
    assert d_a["app"] == "a"


def test_flood_odd_millisecond_gap_leaves_no_overlap():
    # The midpoint of a 1 ms gap is half a millisecond, and Event timestamps
    # only hold whole ones.
    result = flood(
        [
            Event(timestamp=now, duration=1, data={"app": "a"}),
            Event(
                timestamp=now + timedelta(seconds=1.001), duration=1, data={"app": "b"}
            ),
        ]
    )
    assert len(result) == 2
    assert result[0].timestamp + result[0].duration == result[1].timestamp


def test_flood_rounds_starts_finer_than_a_millisecond():
    # Event's constructor rounds, but a transform that skips it may not
    start = Event(timestamp=now).timestamp
    events = [Event(timestamp=start, duration=0, data={"app": "a"}) for _ in range(2)]
    events[1]["timestamp"] = start + timedelta(microseconds=75)
    assert flood(events) == []


def test_flood_time_covered_by_an_outer_event_is_not_a_gap():
    # ActivityWatch/aw-core#241: a covers 200-204, so b and c must not share it
    events = [
        Event(timestamp=now, duration=600, data={"app": "a"}),
        Event(timestamp=now + 100 * td1s, duration=100, data={"app": "b"}),
        Event(timestamp=now + 204 * td1s, duration=96, data={"app": "c"}),
    ]
    flooded = flood(events, pulsetime=5)
    assert flooded == [
        Event(timestamp=now, duration=100, data={"app": "a"}),
        Event(timestamp=now + 100 * td1s, duration=100, data={"app": "b"}),
        Event(timestamp=now + 200 * td1s, duration=4, data={"app": "a"}),
        Event(timestamp=now + 204 * td1s, duration=96, data={"app": "c"}),
        Event(timestamp=now + 300 * td1s, duration=300, data={"app": "a"}),
    ]
    assert flood(flooded, pulsetime=5) == flooded


def test_flood_equal_nested_events_do_not_erase_the_outer_event_between_them():
    # ActivityWatch/aw-core#241: b for 1 s every 5 s is 10 s of b, not 46 s
    events = [Event(timestamp=now, duration=60, data={"app": "a"})] + [
        Event(timestamp=now + i * 5 * td1s, duration=1, data={"app": "b"})
        for i in range(1, 11)
    ]
    flooded = flood(events, pulsetime=5)
    total = {"a": timedelta(), "b": timedelta()}
    for e in flooded:
        total[e.data["app"]] += e.duration
    assert total == {"a": 50 * td1s, "b": 10 * td1s}


def test_flood_covered_time_goes_to_the_last_event_that_covers_it():
    # Compare with a second-by-second model. Filling gaps may only add time that
    # no event covers.
    rng = random.Random(241)
    for _ in range(1000):
        spans = sorted(
            (rng.randrange(60), rng.randrange(20), rng.choice("abc"))
            for _ in range(rng.randrange(1, 10))
        )
        events = [
            Event(timestamp=now + start * td1s, duration=duration, data={"app": app})
            for start, duration, app in spans
        ]
        flooded = flood(events, pulsetime=5)

        for prev, nxt in zip(flooded, flooded[1:]):
            assert prev.timestamp + prev.duration <= nxt.timestamp, spans
        for second in range(80):
            covering = [app for s, d, app in spans if s <= second < s + d]
            if covering:
                t = events[0].timestamp + (second + 0.5 - spans[0][0]) * td1s
                got = [
                    e.data["app"]
                    for e in flooded
                    if e.timestamp <= t < e.timestamp + e.duration
                ]
                assert got == [covering[-1]], (second, spans)
