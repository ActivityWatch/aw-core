"""
Peewee-storage-specific tests, mainly for the schema/index migration in
auto_migrate() and for guarding against query-plan regressions.
"""

import logging

from aw_datastore.storages import PeeweeStorage
from aw_datastore.storages import peewee as peewee_storage

from . import context  # noqa: F401

logging.basicConfig(level=logging.DEBUG)


def _indexes(db) -> set:
    return {row[1] for row in db.execute_sql("PRAGMA index_list(eventmodel)")}


def test_index_migration():
    """auto_migrate() replaces the old single-column indexes with the composite one."""
    storage = PeeweeStorage(testing=True)
    db = storage.db
    path = db.database

    assert "eventmodel_bucket_id_timestamp" in _indexes(db)

    # Recreate the pre-migration state: single-column indexes, no composite
    db.execute_sql("DROP INDEX eventmodel_bucket_id_timestamp")
    db.execute_sql("CREATE INDEX eventmodel_bucket_id ON eventmodel (bucket_id)")
    db.execute_sql("CREATE INDEX eventmodel_timestamp ON eventmodel (timestamp)")

    peewee_storage.auto_migrate(path)

    indexes = _indexes(db)
    assert "eventmodel_bucket_id_timestamp" in indexes
    assert "eventmodel_bucket_id" not in indexes
    assert "eventmodel_timestamp" not in indexes


def test_query_plan_uses_composite_index():
    """
    The last-event query (issued by replace_last on every merged heartbeat) and
    range queries must be served by the composite index in a single pass.

    Without it, SQLite reads *all* of a bucket's rows and sorts them in a temp
    B-tree even for LIMIT 1, which on multi-million-event buckets meant seconds
    of CPU/IO per heartbeat (and terabytes read per day).
    """
    storage = PeeweeStorage(testing=True)
    db = storage.db

    queries = [
        # replace_last/_get_last
        "SELECT * FROM eventmodel WHERE bucket_id = 1"
        " ORDER BY timestamp DESC LIMIT 1",
        # get_events with a time range
        "SELECT * FROM eventmodel WHERE bucket_id = 1"
        " AND timestamp >= '2026-01-01' AND timestamp <= '2026-01-02'"
        " ORDER BY timestamp DESC, duration ASC, id ASC LIMIT 100",
    ]
    for query in queries:
        rows = db.execute_sql(f"EXPLAIN QUERY PLAN {query}").fetchall()
        plan = "\n".join(str(row) for row in rows)
        assert "eventmodel_bucket_id_timestamp" in plan, plan
        # The tie-breakers of get_events may be sorted within runs of equal
        # timestamps ("USE TEMP B-TREE FOR LAST 2 TERMS OF ORDER BY"), but the
        # whole result must never be sorted in a temp B-tree.
        assert "TEMP B-TREE FOR ORDER BY" not in plan, plan


def test_get_events_fast_path_preserves_trimming_straddlers_and_isolation(tmp_path):
    """Direct SQL get_events must isolate flat-cached dicts, trim range boundaries,
    include straddling events (timestamp < starttime <= end), and match get_eventcount."""
    from datetime import datetime, timedelta, timezone

    from aw_core.models import Event

    path = str(tmp_path / "peewee-fast.db")
    storage = PeeweeStorage(testing=True, filepath=path)
    try:
        t0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
        storage.create_bucket(
            "test-fast",
            "currentwindow",
            "test",
            "host",
            t0.isoformat(),
        )
        storage.insert_many(
            "test-fast",
            [
                # Straddles starttime (starts 30s before t0, ends 30s after t0)
                Event(
                    timestamp=t0 - timedelta(seconds=30),
                    duration=60,
                    data={"app": "Firefox", "title": "Docs"},
                ),
                # Inside range with identical flat datastr (exercises flat_cache)
                Event(
                    timestamp=t0 + timedelta(seconds=30),
                    duration=20,
                    data={"app": "Firefox", "title": "Docs"},
                ),
                # Nested payload (must NOT share mutable list across copies)
                Event(
                    timestamp=t0 + timedelta(seconds=50),
                    duration=10,
                    data={"app": "Code", "nested": [1, 2]},
                ),
                # Straddles endtime (ends 20s after t0+100s)
                Event(
                    timestamp=t0 + timedelta(seconds=90),
                    duration=30,
                    data={"app": "Code", "nested": [1, 2]},
                ),
            ],
        )

        start = t0
        end = t0 + timedelta(seconds=100)
        events = storage.get_events("test-fast", limit=-1, starttime=start, endtime=end)
        assert len(events) == 4
        assert storage.get_eventcount("test-fast", starttime=start, endtime=end) == 4

        # Events come back DESC by timestamp
        assert events[0].timestamp == t0 + timedelta(seconds=90)
        assert events[0].duration == timedelta(seconds=10)  # trimmed to end
        assert events[-1].timestamp == t0  # trimmed to start
        assert events[-1].duration == timedelta(seconds=30)

        # Flat-cached dicts must be independent objects
        events[-1].data["app"] = "MUTATED"
        assert events[-2].data["app"] == "Firefox"

        # Nested lists must also be independent objects
        events[0].data["nested"].append(99)
        assert events[1].data["nested"] == [1, 2]
    finally:
        storage.db.close()


def test_classify_prefilter_matches_rule_oracle():
    """Batched literal/regex prefilters in classify must agree with Rule.match
    on mixed case, select_keys, non-ASCII Unicode, regex metacharacters, and backrefs."""
    from datetime import datetime, timezone

    from aw_core.models import Event
    from aw_transform.classify import Rule, categorize, compile_rules, tag

    t = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
    classes = [
        (["Work", "Code", "A"], {"type": "regex", "regex": "alpha-1|beta-1", "ignore_case": True}),
        (["Work", "Code", "B"], {"type": "regex", "regex": "alpha-2|beta-2", "ignore_case": True}),
        (["Work", "Code", "C"], {"type": "regex", "regex": "alpha-3|beta-3", "ignore_case": True}),
        (["Work", "Code", "D"], {"type": "regex", "regex": "alpha-4|beta-4", "ignore_case": True}),
        (["Work", "Code", "E"], {"type": "regex", "regex": "Firefox|Chrome", "ignore_case": True}),
        (["Unicode"], {"type": "regex", "regex": "straße", "ignore_case": True}),
        (["Regex"], {"type": "regex", "regex": r"PR #[0-9]+", "ignore_case": True}),
        (["Backref"], {"type": "regex", "regex": r"(\w+)-\1", "ignore_case": False}),
        (
            ["AppOnly"],
            {"type": "regex", "regex": "Code", "ignore_case": False, "select_keys": ["app"]},
        ),
    ]
    events = [
        Event(timestamp=t, duration=1, data={"app": "firefox", "title": "hello"}),
        Event(timestamp=t, duration=1, data={"app": "Editor", "title": "STRASSE"}),
        Event(timestamp=t, duration=1, data={"app": "Editor", "title": "Straße"}),
        Event(timestamp=t, duration=1, data={"app": "Browser", "title": "PR #1234"}),
        Event(timestamp=t, duration=1, data={"app": "Browser", "title": "foo-foo"}),
        Event(timestamp=t, duration=1, data={"app": "Code", "title": "nothing"}),
        Event(timestamp=t, duration=1, data={"app": "Other", "title": "Code"}),
    ]

    rk, compiled = compile_rules(classes)
    cat_out = categorize(
        [Event(timestamp=e.timestamp, duration=e.duration, data=dict(e.data)) for e in events],
        compiled,
        rules_key=rk,
    )
    tag_classes = [(f"t{i}", rd) for i, (_, rd) in enumerate(classes)]
    trk, tcompiled = compile_rules(tag_classes)
    tag_out = tag(
        [Event(timestamp=e.timestamp, duration=e.duration, data=dict(e.data)) for e in events],
        tcompiled,
        rules_key=trk,
    )

    raw_rules = [(cat, Rule(rd)) for cat, rd in classes]
    for idx, e in enumerate(events):
        # Naive oracle for tags
        expected_tags = sorted(
            f"t{i}" for i, (_, r) in enumerate(raw_rules) if r.match(e)
        )
        assert tag_out[idx].data["$tags"] == expected_tags
        # Naive oracle for category (deepest, later on tie)
        best_cat = ["Uncategorized"]
        best_rank = -1
        for cat, r in raw_rules:
            if r.match(e) and len(cat) * 10 >= best_rank:
                best_cat = cat
                best_rank = len(cat) * 10
        assert cat_out[idx].data["$category"] == best_cat


def test_classify_prefilter_unicode_ignorecase_and_conditional_groups():
    """Prefilters preserve Unicode re.IGNORECASE folding and conditional groups."""
    from datetime import datetime, timezone

    from aw_core.models import Event
    from aw_transform.classify import Rule, categorize

    now = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)

    # 4+ consecutive case-insensitive ASCII literal rules trigger the literal prefilter.
    # 'ſ' (U+017F) matches 's' and 'Fırefox' (dotless 'ı') matches 'firefox' under
    # Python's re.IGNORECASE, even though .lower() leaves them unchanged.
    for select_keys in (None, ["title"]):
        extra = {"select_keys": select_keys} if select_keys else {}
        lit_rules = [
            (["Hit"], Rule({"type": "regex", "regex": "s", "ignore_case": True, **extra})),
            (["FF"], Rule({"type": "regex", "regex": "firefox", "ignore_case": True, **extra})),
            (["M3"], Rule({"type": "regex", "regex": "never3", "ignore_case": True, **extra})),
            (["M4"], Rule({"type": "regex", "regex": "never4", "ignore_case": True, **extra})),
        ]
        ev_long_s = Event(timestamp=now, duration=1, data={"title": "ſ"})
        ev_dotless = Event(timestamp=now, duration=1, data={"title": "Fırefox"})
        out = categorize([ev_long_s, ev_dotless], lit_rules)
        assert out[0].data["$category"] == ["Hit"]
        assert out[1].data["$category"] == ["FF"]

    # String subclasses (like StrEnum) must be included in memoization keys so
    # events with different string-subclass titles never share cached results.
    class _StrSub(str):
        pass

    sub_rules = [(["Match"], Rule({"type": "regex", "regex": "alpha"}))]
    sub_events = [
        Event(timestamp=now, duration=1, data={"title": _StrSub("alpha")}),
        Event(timestamp=now, duration=1, data={"title": _StrSub("beta")}),
    ]
    sub_out = categorize(sub_events, sub_rules)
    assert sub_out[0].data["$category"] == ["Match"]
    assert sub_out[1].data["$category"] == ["Uncategorized"]

    # 4+ consecutive regex rules with a numeric conditional group (?(1)...) must not
    # be combined into one alternation where earlier groups shift group indices.
    cond_rules = [
        (["R1"], Rule({"type": "regex", "regex": "(x)never"})),
        (["R2"], Rule({"type": "regex", "regex": "(a)?(?(1)b|c)"})),
        (["R3"], Rule({"type": "regex", "regex": "never2"})),
        (["R4"], Rule({"type": "regex", "regex": "never3"})),
    ]
    ev_cond = Event(timestamp=now, duration=1, data={"title": "ab"})
    out_cond = categorize([ev_cond], cond_rules)
    assert out_cond[0].data["$category"] == ["R2"]


def test_merge_events_by_keys_json_equivalence_edges():
    """Fast key builder preserves -0.0/0.0 distinction and list/tuple & IntEnum equivalence."""
    from datetime import datetime, timezone
    from enum import IntEnum

    from aw_core.models import Event
    from aw_transform.merge_events_by_keys import merge_events_by_keys

    class _Code(IntEnum):
        ONE = 1

    now = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)

    # -0.0 and 0.0 remain separate groups (matching json.dumps)
    zeros = [
        Event(timestamp=now, duration=1, data={"x": -0.0}),
        Event(timestamp=now, duration=2, data={"x": 0.0}),
    ]
    merged_zeros = merge_events_by_keys(zeros, ["x"])
    assert len(merged_zeros) == 2

    # list and tuple with identical elements merge into one group (matching json.dumps)
    seqs = [
        Event(timestamp=now, duration=3, data={"cat": ["Work"]}),
        Event(timestamp=now, duration=4, data={"cat": ("Work",)}),
    ]
    merged_seqs = merge_events_by_keys(seqs, ["cat"])
    assert len(merged_seqs) == 1
    assert merged_seqs[0].duration.total_seconds() == 7

    # IntEnum and plain int with same value merge into one group (matching json.dumps)
    enums = [
        Event(timestamp=now, duration=5, data={"code": _Code.ONE}),
        Event(timestamp=now, duration=6, data={"code": 1}),
    ]
    merged_enums = merge_events_by_keys(enums, ["code"])
    assert len(merged_enums) == 1
    assert merged_enums[0].duration.total_seconds() == 11


def test_naive_iso_string_timestamp_defaults_to_utc_without_warning(caplog):
    """Naive ISO strings match iso8601.parse_date(): default UTC with no warning."""
    import logging
    from datetime import timezone

    from aw_core.models import Event

    with caplog.at_level(logging.WARNING, logger="aw_core.models"):
        ev = Event(timestamp="2026-06-01T12:00:00", duration=1, data={})
    assert ev.timestamp.tzinfo == timezone.utc
    assert not any("timestamp without timezone" in r.message for r in caplog.records)


def test_classify_handles_mixed_non_string_dict_keys():
    """Mixed incomparable dict keys in event.data must not raise TypeError in _data_key."""
    from datetime import datetime, timezone

    from aw_core.models import Event
    from aw_transform.classify import Rule, categorize, tag

    now = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
    # Test both 2-entry fast path and >2-entry general path with mixed key types.
    events = [
        Event(timestamp=now, duration=1, data={1: "alpha", "b": "beta"}),
        Event(timestamp=now, duration=1, data={1: "alpha", "b": "beta", 2: "gamma"}),
    ]
    cat_rules = [(["Hit"], Rule({"type": "regex", "regex": "beta"}))]
    out = categorize(events, cat_rules)
    assert out[0].data["$category"] == ["Hit"]
    assert out[1].data["$category"] == ["Hit"]

    tag_rules = [("t1", Rule({"type": "regex", "regex": "gamma"}))]
    out_tags = tag(events, tag_rules)
    assert out_tags[0].data["$tags"] == []
    assert out_tags[1].data["$tags"] == ["t1"]



