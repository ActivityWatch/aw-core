"""Regular expressions that give up instead of running forever.

Category rules are written by users, and a harmless-looking one such as
``^(\\w+\\s?)+- Notes$`` can take practically forever on a single long title.
``re`` can't be interrupted and blocks every other thread while it matches, so
one such rule froze the whole server (ActivityWatch/activitywatch#1125).
"""

import logging
import re
from typing import Any, Callable, List

import regex

logger = logging.getLogger(__name__)

# An ordinary match takes microseconds.
TIMEOUT_SECONDS = 1.0
# After this many timeouts a pattern only gets the short timeout, which bounds what
# it costs when many different titles trigger it. It is still tried, because the
# values it does match quickly have to keep matching.
MAX_TIMEOUTS = 3
SHORT_TIMEOUT_SECONDS = 0.01


def _cant_run_away(pattern: str) -> bool:
    """Without a group and with at most one repeat there is only one way to split a text.

    Most rules are like that. They stay with ``re``: watching the time costs more than
    such a match itself.
    """
    return "(" not in pattern and sum(pattern.count(c) for c in "*+?{") <= 1


class TimedPattern:
    """A compiled pattern whose search counts as "no match" when it takes too long.

    ``search`` returns a match, None for no match, or False if it took too long.
    Raises ``re.error`` for an invalid pattern, like ``re.compile``.
    """

    search: Callable[[str], Any]

    def __init__(self, pattern: str, ignore_case: bool = False) -> None:
        # re decides what is valid, so rules and their error messages stay the same.
        compiled = re.compile(pattern, re.IGNORECASE if ignore_case else 0)
        self.pattern = pattern
        if _cant_run_away(pattern):
            self.search = compiled.search
            return
        self._regex = _compile_regex(pattern, ignore_case)
        self._timeouts = 0
        self.search = self._timed_search

    def _timed_search(self, value: str) -> Any:
        known_slow = self._timeouts >= MAX_TIMEOUTS
        timeout = SHORT_TIMEOUT_SECONDS if known_slow else TIMEOUT_SECONDS
        try:
            return self._regex.search(value, timeout=timeout)
        except TimeoutError:
            if known_slow:
                return False
            self._timeouts += 1
            logger.warning(
                "The regex %r took more than %g s on one value, which now counts as "
                "not matching.%s Please simplify the regex: a repeat inside a repeat, "
                "like (a+)+, is the usual cause.",
                self.pattern,
                TIMEOUT_SECONDS,
                (
                    f" From now on it gets only {SHORT_TIMEOUT_SECONDS:g} s per value, "
                    "without another warning."
                    if self._timeouts >= MAX_TIMEOUTS
                    else ""
                ),
            )
            return False


def any_may_match(patterns: List[str], ignore_case: bool) -> Callable[[str], Any]:
    """One quick search for many patterns: falsy only if none of them matches.

    One slow pattern makes the whole combination slow, so it gets only the short timeout,
    and then the answer is "maybe". It doesn't warn: the caller goes on with the patterns
    one by one, and the slow one among them says so.
    """
    combined = "|".join(f"(?:{p})" for p in patterns)
    compiled = re.compile(combined, re.IGNORECASE if ignore_case else 0)
    if all(_cant_run_away(p) for p in patterns):
        return compiled.search
    timed = _compile_regex(combined, ignore_case)

    def search(value: str) -> Any:
        try:
            return timed.search(value, timeout=SHORT_TIMEOUT_SECONDS)
        except TimeoutError:
            return True

    return search


def _compile_regex(pattern: str, ignore_case: bool) -> Any:
    try:
        return regex.compile(pattern, regex.IGNORECASE if ignore_case else 0)
    except regex.error as e:
        raise re.error(str(e), pattern) from e
