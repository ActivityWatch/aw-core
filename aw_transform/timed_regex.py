"""Regular expressions that give up instead of running forever.

Category rules are written by users, and a harmless-looking one such as
``^(\\w+\\s?)+- Notes$`` can take practically forever on a single long title.
``re`` can't be interrupted and blocks every other thread while it matches, so
one such rule froze the whole server (ActivityWatch/activitywatch#1125).
"""

import logging
import re
from typing import Optional

import regex

logger = logging.getLogger(__name__)

# An ordinary match takes microseconds.
TIMEOUT_SECONDS = 1.0
# After this many timeouts a pattern only gets the short timeout, which bounds what
# it costs when many different titles trigger it. It is still tried, because the
# values it does match quickly have to keep matching.
MAX_TIMEOUTS = 3
SHORT_TIMEOUT_SECONDS = 0.01


class TimedPattern:
    """A compiled pattern whose search counts as "no match" when it takes too long.

    Raises ``re.error`` for an invalid pattern, like ``re.compile``.
    """

    def __init__(self, pattern: str, ignore_case: bool = False) -> None:
        # re decides what is valid, so rules and their error messages stay the same.
        re.compile(pattern, re.IGNORECASE if ignore_case else 0)
        try:
            self._regex = regex.compile(pattern, regex.IGNORECASE if ignore_case else 0)
        except regex.error as e:
            raise re.error(str(e), pattern) from e
        self.pattern = pattern
        self._timeouts = 0

    def search(self, value: str) -> Optional[bool]:
        """Whether the pattern matches, or None (also falsy) if it took too long."""
        known_slow = self._timeouts >= MAX_TIMEOUTS
        timeout = SHORT_TIMEOUT_SECONDS if known_slow else TIMEOUT_SECONDS
        try:
            return self._regex.search(value, timeout=timeout) is not None
        except TimeoutError:
            if known_slow:
                return None
            self._timeouts += 1
            logger.warning(
                "The regex %r took more than %g s on one value, which now counts as "
                "not matching.%s Please simplify the regex: a repeat inside a repeat, "
                "like (a+)+, is the usual cause.",
                self.pattern,
                TIMEOUT_SECONDS,
                f" From now on it gets only {SHORT_TIMEOUT_SECONDS:g} s per value, "
                "without another warning."
                if self._timeouts >= MAX_TIMEOUTS
                else "",
            )
            return None
