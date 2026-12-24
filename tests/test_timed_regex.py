"""A slow user-written regex must not take the server down (ActivityWatch/activitywatch#1125)."""

import re
import threading
import time
from datetime import datetime, timezone

import pytest
from aw_core.models import Event
from aw_transform import categorize, filter_keyvals_regex, timed_regex
from aw_transform.classify import Rule
from aw_transform.timed_regex import MAX_TIMEOUTS, TimedPattern

# With ``re``, SLOW doesn't finish within a lifetime on SLOW_VALUE.
SLOW = "(a|aa)+$"
SLOW_VALUE = "a" * 100 + "!"


@pytest.fixture
def short_timeout(monkeypatch):
    monkeypatch.setattr(timed_regex, "TIMEOUT_SECONDS", 0.05)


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


def test_slow_pattern_is_given_up(short_timeout, caplog):
    pattern = TimedPattern(SLOW)
    for i in range(MAX_TIMEOUTS + 5):
        assert not pattern.search(SLOW_VALUE + "!" * i)
    assert len(caplog.records) == MAX_TIMEOUTS
    assert "will not be tried" in caplog.records[-1].getMessage()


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
