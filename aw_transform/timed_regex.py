"""Regular expressions that give up instead of running forever.

Category rules are written by users, and a harmless-looking one such as
``^(\\w+\\s?)+- Notes$`` can take practically forever on a single long title.
``re`` can't be interrupted and blocks every other thread while it matches, so
one such rule froze the whole server (ActivityWatch/activitywatch#1125).
"""

import logging
import re

import regex

logger = logging.getLogger(__name__)

# An ordinary match takes microseconds.
TIMEOUT_SECONDS = 1.0
# Bounds what a slow pattern costs when many different titles trigger it.
MAX_TIMEOUTS = 3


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

    def search(self, value: str) -> bool:
        if self._timeouts >= MAX_TIMEOUTS:
            return False
        try:
            return self._regex.search(value, timeout=TIMEOUT_SECONDS) is not None
        except TimeoutError:
            self._timeouts += 1
            logger.warning(
                "The regex %r took more than %g s on one value, which now counts as "
                "not matching.%s Please simplify the regex: a repeat inside a repeat, "
                "like (a+)+, is the usual cause.",
                self.pattern,
                TIMEOUT_SECONDS,
                " It is too slow and will not be tried on further values."
                if self._timeouts >= MAX_TIMEOUTS
                else "",
            )
            return False
