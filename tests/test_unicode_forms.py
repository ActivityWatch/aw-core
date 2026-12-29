"""A rule matches a title that looks the same, however its accents are stored.

macOS stores file names decomposed ("ガ" as "カ" and a mark), a keyboard types "ガ".
"""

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
