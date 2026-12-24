"""A slow user-written regex must not take the server down (ActivityWatch/activitywatch#1125)."""

import re
import threading
import time
from datetime import datetime, timezone

import pytest
from aw_core.models import Event
from aw_transform import categorize, filter_keyvals_regex, tag, timed_regex
from aw_transform.classify import Rule, compile_rules
from aw_transform.filter_keyvals import _compile
from aw_transform.timed_regex import MAX_TIMEOUTS, TimedPattern

# With ``re``, SLOW doesn't finish within a lifetime on SLOW_VALUE.
SLOW = "(a|aa)+$"
SLOW_VALUE = "a" * 100 + "!"


@pytest.fixture
def short_timeout(monkeypatch):
    monkeypatch.setattr(timed_regex, "TIMEOUT_SECONDS", 0.05)
    _compile.cache_clear()


def _events(*titles):
    now = datetime.now(timezone.utc)
    return [Event(timestamp=now, duration=1, data={"title": t}) for t in titles]


def test_categorize_with_slow_rule(short_timeout, caplog):
    classes = [
        (["Slow", "Rule"], Rule({"regex": SLOW})),
        (["Work"], Rule({"regex": "!"})),
    ]
    events = categorize(_events(SLOW_VALUE, "aaa", "other"), classes)
    assert [e.data["$category"] for e in events] == [
        ["Work"],
        ["Slow", "Rule"],
        ["Uncategorized"],
    ]
    assert SLOW in caplog.text


def test_filter_keyvals_regex_with_slow_regex(short_timeout):
    events = filter_keyvals_regex(_events(SLOW_VALUE, "aaa"), "title", SLOW)
    assert [e.data["title"] for e in events] == ["aaa"]


def test_slow_filter_is_remembered_across_queries(short_timeout, caplog):
    for _ in range(MAX_TIMEOUTS + 2):
        filter_keyvals_regex(_events(SLOW_VALUE), "title", SLOW)
    assert len(caplog.records) == MAX_TIMEOUTS


@pytest.mark.parametrize("transform", [categorize, tag])
def test_timeout_is_not_remembered_as_no_match(short_timeout, monkeypatch, transform):
    name = ["Slow"] if transform is categorize else "slow"
    key = "$category" if transform is categorize else "$tags"
    rules_key, classes = compile_rules([(name, {"regex": SLOW + "|!$"})])
    pattern = classes[0][1].regex
    real = pattern._regex

    class Busy:
        def search(self, value, timeout):
            raise TimeoutError

    monkeypatch.setattr(pattern, "_regex", Busy())
    (event,) = transform(_events("aaa"), classes, rules_key)
    assert event.data[key] == (["Uncategorized"] if transform is categorize else [])
    monkeypatch.setattr(pattern, "_regex", real)
    (event,) = transform(_events("aaa"), classes, rules_key)
    assert event.data[key] == (name if transform is categorize else [name])


@pytest.mark.parametrize("transform", [categorize, tag])
def test_rule_that_matches_another_value_is_remembered(
    short_timeout, monkeypatch, transform
):
    name = ["Slow"] if transform is categorize else "slow"
    key = "$category" if transform is categorize else "$tags"
    rules_key, classes = compile_rules([(name, {"regex": SLOW})])
    pattern = classes[0][1].regex
    searched = []
    real = pattern.search
    monkeypatch.setattr(
        pattern, "search", lambda value: searched.append(value) or real(value)
    )
    for _ in range(2):
        (event,) = _events(SLOW_VALUE)
        event.data["app"] = "aaa"
        transform([event], classes, rules_key)
        assert event.data[key] == (name if transform is categorize else [name])
    # The second query takes the result from the memo.
    assert searched == [SLOW_VALUE, "aaa"]


def test_slow_pattern_still_matches_other_values(short_timeout, caplog):
    pattern = TimedPattern(SLOW)
    for i in range(MAX_TIMEOUTS + 5):
        assert not pattern.search(SLOW_VALUE + "!" * i)
    assert len(caplog.records) == MAX_TIMEOUTS
    assert "From now on" in caplog.records[-1].getMessage()
    assert pattern.search("aaa")


def test_other_threads_run_during_a_slow_match():
    pattern = TimedPattern(SLOW)
    thread = threading.Thread(target=pattern.search, args=(SLOW_VALUE,))
    thread.start()
    time.sleep(0.05)
    # Had the match blocked this thread, it would be over by now.
    assert thread.is_alive()
    thread.join()


def test_ignore_case():
    assert TimedPattern("code", ignore_case=True).search("VS Code")
    assert not TimedPattern("code").search("VS Code")


def test_invalid_pattern_raises_re_error():
    with pytest.raises(re.error, match="position 0"):
        TimedPattern("[")
