"""A rule matches a title that looks the same, however its accents are stored.

macOS stores file names decomposed ("ガ" as "カ" and a mark), a keyboard types "ガ".
"""

import time
from datetime import datetime, timedelta, timezone
from unicodedata import normalize

import pytest

from aw_core.models import Event
from aw_transform import Rule, categorize, filter_keyvals_regex, tag

WORDS = ["データ", "résumé", "보고서", "báo cáo tiếng Việt"]
FORMS = [("NFC", "NFD"), ("NFD", "NFC"), ("NFC", "NFC"), ("NFD", "NFD")]


def _event(title: str) -> Event:
    return Event(
        timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
        duration=timedelta(seconds=1),
        data={"app": "Excel", "title": title},
    )


@pytest.mark.parametrize("word", WORDS)
@pytest.mark.parametrize("rule_form, title_form", FORMS)
@pytest.mark.parametrize(
    "as_rule",
    [
        lambda w: {"regex": w},
        lambda w: {"regex": w.upper(), "ignore_case": True},
        lambda w: {"regex": f"^({w}|x+)+ 2026"},  # searched with a time limit
        lambda w: {"regex": w, "select_keys": ["title"]},
        lambda w: {"fields": {"app": "Excel", "title": w}},
    ],
    ids=["regex", "ignore_case", "timed", "select_keys", "fields"],
)
def test_rule_matches_either_form(word, rule_form, title_form, as_rule):
    title = normalize(title_form, f"{word} 2026.xlsx")
    spec = as_rule(normalize(rule_form, word))
    rule = Rule(spec)
    assert rule.match(_event(title))
    # Four and more rules with the same options are searched together first.
    options = {k: v for k, v in spec.items() if k in ("ignore_case", "select_keys")}
    others = [
        ([f"other{i}"], Rule({"regex": f"other{i}", **options})) for i in range(4)
    ]
    event = categorize([_event(title)], [*others, (["Work"], rule)])[0]
    assert event.data["$category"] == ["Work"]
    assert event.data["title"] == title  # recorded data stays as it is
    assert tag([_event(title)], [("work", rule)])[0].data["$tags"] == ["work"]


@pytest.mark.parametrize("rule_form, title_form", FORMS)
def test_filter_keyvals_regex_matches_either_form(rule_form, title_form):
    event = _event(normalize(title_form, "データ.xlsx"))
    assert filter_keyvals_regex([event], "title", normalize(rule_form, "データ"))


@pytest.mark.parametrize("rule_form", ["NFC", "NFD"])
@pytest.mark.parametrize("title_form", ["NFC", "NFD"])
@pytest.mark.parametrize(
    "pattern, title",
    [("テ", "データ"), ("cafe", "café"), ("データ", "テータ"), ("café", "cafe")],
)
def test_a_letter_with_a_mark_is_another_letter(pattern, title, rule_form, title_form):
    rules = [(["Work"], Rule({"regex": normalize(rule_form, pattern)}))]
    event = categorize([_event(normalize(title_form, title))], rules)[0]
    assert event.data["$category"] == ["Uncategorized"]


# Often part of a rule for "any kanji"; composed, its second range is no valid range
KANJI = "^[\u4e00-\u9fa0\uf900-\ufa6d]+$"


@pytest.mark.parametrize("ignore_case", [False, True])
def test_rule_that_composing_would_break_is_used_as_written(ignore_case):
    rule = Rule({"regex": KANJI, "ignore_case": ignore_case})
    others = [
        ([f"other{i}"], Rule({"regex": f"other{i}", "ignore_case": ignore_case}))
        for i in range(4)
    ]
    for title, category in [("報告書", "Work"), ("report", "Uncategorized")]:
        assert rule.match(_event(title)) == (category == "Work")
        event = categorize([_event(title)], [*others, (["Work"], rule)])[0]
        assert event.data["$category"] == [category]
    assert len(filter_keyvals_regex([_event("報告書")], "title", KANJI)) == 1


# (what the title has, a rule that somebody types): the same on the screen
LOOKALIKES = [
    ("Tarjeta (105\u00a0x\u00a0148\u00a0mm)", r"Tarjeta \(105 x 148 mm\)"),
    ("Prix : 1\u202f000 €", "1 000 €"),
    ("Docs - Work - Microsoft\u200b Edge", "Microsoft Edge"),
    ("\u200eWhatsApp", "^WhatsApp$"),
    ("cafe\u200b\u0301", "^café$"),
]


@pytest.mark.parametrize("title, pattern", LOOKALIKES)
@pytest.mark.parametrize(
    "as_rule",
    [
        lambda p: {"regex": p},
        lambda p: {"regex": p, "select_keys": ["title"]},
        lambda p: {"regex": p, "ignore_case": True},
        lambda p: {"fields": {"app": "Excel", "title": p}},
    ],
    ids=["regex", "select_keys", "ignore_case", "fields"],
)
def test_rule_matches_a_title_with_other_spaces_or_invisible_characters(
    title, pattern, as_rule
):
    spec = as_rule(pattern)
    rule = Rule(spec)
    assert rule.match(_event(title))
    # Four and more rules with the same options are searched together first.
    options = {k: v for k, v in spec.items() if k in ("ignore_case", "select_keys")}
    others = [
        ([f"other{i}"], Rule({"regex": f"other{i}", **options})) for i in range(4)
    ]
    event = categorize([_event(title)], [*others, (["Work"], rule)])[0]
    assert event.data["$category"] == ["Work"]
    assert event.data["title"] == title  # recorded data stays as it is
    assert filter_keyvals_regex([_event(title)], "title", pattern)


@pytest.mark.parametrize(
    "title, pattern",
    [
        ("105\u00a0x", r"105\xa0x"),
        ("105\u00a0x", "105\u00a0x"),  # copied from the title
        ("Microsoft\u200b Edge", "Microsoft. Edge"),
        ("Microsoft\u200b Edge", "Microsoft\u200b Edge"),
        ("\u200eWhatsApp", "^.WhatsApp$"),
    ],
)
def test_rule_that_names_such_a_character_keeps_matching(title, pattern):
    assert Rule({"regex": pattern}).match(_event(title))
    assert Rule({"fields": {"title": pattern}}).match(_event(title))
    assert filter_keyvals_regex([_event(title)], "title", pattern)


def test_a_fields_rule_stops_at_the_first_form_that_matches():
    # In the form without U+00A0 this pattern runs into the time limit
    rule = Rule({"fields": {"title": r"^(?=.*\xa0)|^(?:a|a)+$"}})
    started = time.monotonic()
    assert rule.match(_event("a" * 40 + "!\u00a0"))
    assert time.monotonic() - started < 0.5


def test_a_space_is_still_needed_where_the_rule_has_one():
    assert not Rule({"regex": "Microsoft Edge"}).match(_event("Microsoft\u200bEdge"))
    # Joiners change how the letters around them look
    assert not Rule({"regex": "میخواهم"}).match(_event("می\u200cخواهم"))
