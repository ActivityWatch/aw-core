"""Regular expressions that give up instead of running forever.

Category rules are written by users, and a harmless-looking one such as
``^(\\w+\\s?)+- Notes$`` can take practically forever on a single long title.
``re`` can't be interrupted and blocks every other thread while it matches, so
one such rule froze the whole server (ActivityWatch/activitywatch#1125).
"""

import logging
import re
import unicodedata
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


def composed(text: str) -> str:
    """The text with each accented letter as one character (Unicode NFC).

    macOS stores "é" or "ガ" in file names, and so in window titles, as a letter and a
    separate mark, while a keyboard types one character. They look the same, so a rule has
    to match both: patterns and the values they are searched in are both composed.
    """
    return unicodedata.normalize("NFC", text)


# Spaces that look like the one on the keyboard: "105\u00a0x\u00a0148\u00a0mm"
_SPACES = "\u00a0\u1680\u202f\u205f\u3000" + "".join(map(chr, range(0x2000, 0x200B)))
# Characters nobody sees: "Microsoft\u200b Edge", "\u200eWhatsApp" on a Mac. The joiners
# U+200C and U+200D are not among them, they change how the letters around them look.
_INVISIBLE = "\u00ad\u061c\u200b\u200e\u200f\u2060\ufeff" + "".join(
    map(chr, [*range(0x202A, 0x202F), *range(0x2066, 0x206A)])
)
_AS_TYPED = str.maketrans(_SPACES, " " * len(_SPACES), _INVISIBLE)


def forms(text: str) -> List[str]:
    """The forms of a value in which a rule may match it.

    The first is the composed text. If it has other spaces than the one on the keyboard,
    or invisible characters, the second is the text as somebody would type it. The first
    stays, so that a rule that names such a character (``\\xa0``, or "." for an invisible
    one) keeps matching.
    """
    if text.isascii():
        return [text]
    text = composed(text)
    typed = composed(text.translate(_AS_TYPED))
    return [text] if typed == text else [text, typed]


def _cant_run_away(pattern: str) -> bool:
    """Without a group and with at most one repeat there is only one way to split a text.

    Most rules are like that. They stay with ``re``: watching the time costs more than
    such a match itself.
    """
    return "(" not in pattern and sum(pattern.count(c) for c in "*+?{") <= 1


class TimedPattern:
    """A compiled pattern whose search counts as "no match" when it takes too long.

    ``search`` returns a match, None for no match, or False if it took too long.
    The pattern is composed, so the value to search in has to be, too: see :func:`forms`.
    Raises ``re.error`` for an invalid pattern, like ``re.compile``.
    """

    search: Callable[[str], Any]

    def __init__(self, pattern: str, ignore_case: bool = False) -> None:
        # re decides what is valid, so rules and their error messages stay the same.
        flags = re.IGNORECASE if ignore_case else 0
        try:
            compiled = re.compile(composed(pattern), flags)
            pattern = composed(pattern)
        except re.error:
            # Composing can break a pattern: the ends of the range [\uf900-\ufa6d] trade
            # places. Then it is used as written.
            compiled = re.compile(pattern, flags)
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

    The patterns that TimedPattern leaves to ``re`` are searched with ``re`` here, too:
    ``regex`` reads a few characters differently (``\\w`` doesn't match "²"), and a rule
    must not depend on which other rules it is combined with.

    One slow pattern makes the whole combination slow, so it gets only the short timeout,
    and then the answer is "maybe". It doesn't warn: the caller goes on with the patterns
    one by one, and the slow one among them says so.
    """
    flags = re.IGNORECASE if ignore_case else 0
    everything = re.compile(_any_of(patterns), flags)
    timed_patterns = [p for p in patterns if not _cant_run_away(p)]
    if not timed_patterns:
        return everything.search
    timed = _compile_regex(_any_of(timed_patterns), ignore_case)
    others = [p for p in patterns if _cant_run_away(p)]
    search_others = re.compile(_any_of(others), flags).search if others else None

    def search(value: str) -> Any:
        if search_others and search_others(value):
            return True
        try:
            return timed.search(value, timeout=SHORT_TIMEOUT_SECONDS)
        except TimeoutError:
            return True

    return search


def _any_of(patterns: List[str]) -> str:
    return "|".join(f"(?:{p})" for p in patterns)


def _compile_regex(pattern: str, ignore_case: bool) -> Any:
    try:
        return regex.compile(pattern, regex.IGNORECASE if ignore_case else 0)
    except regex.error as e:
        raise re.error(str(e), pattern) from e
