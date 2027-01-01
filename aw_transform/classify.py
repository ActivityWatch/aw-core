import hashlib
import json
import logging
from functools import partial
from typing import Callable, List, Iterable, Tuple, Dict, Optional, Any
import re

from aw_core import Event
from aw_core.cache import LRUCache

from .timed_regex import TimedPattern, any_may_match, forms


logger = logging.getLogger(__name__)

Tag = str
Category = List[str]

# Process-level caches shared across queries. Long-range views issue one query
# per day with the same (often large) rule set, so both the compiled rules and
# the per-event results are reused across requests instead of rebuilt each time.
# Results are keyed by a hash of the rule set, so editing categories never
# returns stale results; old rule sets just age out of the LRU.
_compiled_rules_cache = LRUCache(maxsize=16)
_plan_cache = LRUCache(maxsize=16)
# A year-long view over a high-cardinality history (many distinct window and
# tab titles) has more distinct event data than a small memo holds. The memo
# is LRU and each query walks the events in the same order, so an undersized
# memo evicts every entry before it is used again and never hits. The size is
# bounded in bytes rather than entries, since keys carrying urls and long
# titles are several times larger than plain app/title keys: an entry weighs
# its text length plus ~200 bytes of overhead, and each memo is capped at 48 MB
# of that weight. It is an estimate: the real memory use can be about twice that.
_MEMO_ENTRY_OVERHEAD = 200
_category_memo = LRUCache(maxsize=200_000, max_weight=48_000_000)
_tag_memo = LRUCache(maxsize=200_000, max_weight=48_000_000)


def _memo_weight(key: Tuple[Tuple[Any, str], ...]) -> int:
    return _MEMO_ENTRY_OVERHEAD + sum(len(str(k)) + len(v) for k, v in key)


def _parse_optional_priority(rules: Dict[str, Any]) -> Optional[int]:
    if "priority" in rules:
        val = rules["priority"]
    elif "weight" in rules:
        val = rules["weight"]
    else:
        return None
    # bool is a subclass of int
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError("priority/weight must be an integer")
    return val


class Rule:
    regex: Optional[TimedPattern]
    select_keys: Optional[List[str]]
    # Per-field patterns, all of which must match (``{"app": "...", "title": "..."}``).
    # Each pattern uses the same unanchored ``search`` as ``regex``.
    fields: Optional[Dict[str, TimedPattern]]
    ignore_case: bool
    priority: Optional[int]

    def __init__(self, rules: Dict[str, Any]) -> None:
        self.select_keys = rules.get("select_keys", None)
        self.ignore_case = rules.get("ignore_case", False)
        self.priority = _parse_optional_priority(rules)
        self.fields = None
        if "fields" in rules:
            # A fields rule carries no ``regex``, so servers that predate it
            # match nothing for it instead of misclassifying events.
            self.regex = None
            self.fields = self._compile_fields(rules)
            return

        # NOTE: Also checks that the regex isn't an empty string (which would erroneously match everything)
        regex_str = rules.get("regex", None)
        if regex_str:
            try:
                self.regex = TimedPattern(regex_str, ignore_case=self.ignore_case)
            except (re.error, TypeError) as e:
                # An invalid user-supplied pattern — a malformed regex *or* a
                # non-string value (e.g. {"regex": 123}) — should not crash
                # categorization for the entire query. Log it and disable this
                # rule (match nothing).
                logger.warning(
                    "Invalid regex pattern %r in category/tag rule (%s); "
                    "this rule will match nothing.",
                    regex_str,
                    e,
                )
                self.regex = None
        else:
            self.regex = None

    def _compile_fields(
        self, rules: Dict[str, Any]
    ) -> Optional[Dict[str, TimedPattern]]:
        fields = rules["fields"]
        problem = None
        if rules.get("regex") or rules.get("select_keys"):
            problem = "'fields' cannot be combined with 'regex' or 'select_keys'"
        elif not isinstance(fields, dict) or not fields:
            problem = "'fields' must be a non-empty mapping of field to pattern"
        elif not all(
            isinstance(k, str) and k and isinstance(v, str) and v
            for k, v in fields.items()
        ):
            problem = "'fields' keys and patterns must be non-empty strings"
        if problem is None:
            try:
                return {
                    k: TimedPattern(v, ignore_case=self.ignore_case)
                    for k, v in fields.items()
                }
            except re.error as e:
                problem = f"invalid pattern ({e})"
        logger.warning(
            "Invalid 'fields' in category/tag rule %r: %s; this rule will match nothing.",
            fields,
            problem,
        )
        return None

    def match(self, e: Event) -> bool:
        if self.fields is not None:
            return bool(_fields_match(self.fields, e.data))
        if self.select_keys:
            values = [e.data.get(key, None) for key in self.select_keys]
        else:
            values = list(e.data.values())
        if self.regex:
            for val in values:
                if isinstance(val, str) and any(map(self.regex.search, forms(val))):
                    return True
        return False


def _fields_match(
    fields: Dict[str, TimedPattern], data: Dict[str, Any]
) -> Optional[bool]:
    """Whether every field matches its own pattern.

    Like :meth:`TimedPattern.search`: None if it doesn't match, and False if a
    pattern ran out of time, so that the answer isn't known.
    """
    result: Optional[bool] = True
    for key, pattern in fields.items():
        val = data.get(key)
        matched = None
        for form in forms(val) if isinstance(val, str) else ():
            found = pattern.search(form)
            if found:
                matched = True
                break
            if found is False:
                matched = False
        if matched is False:
            result = False
        elif not matched:
            return None
    return result


def compile_rules(
    classes: List[Tuple[Any, Dict[str, Any]]],
) -> Tuple[Optional[str], List[Tuple[Any, Rule]]]:
    """Build Rule objects for a class list, reusing them across queries.

    Returns ``(rules_key, compiled)``; ``rules_key`` is None if the class list
    isn't JSON-serializable (then nothing is cached). ``rules_key`` identifies the rule set and
    scopes the cross-query result memos in :func:`categorize` and :func:`tag`.
    The compiled list is shared between callers and must not be mutated.
    Invalid rules raise ValueError and are never cached.
    """
    try:
        rules_key = hashlib.sha1(
            json.dumps(classes, sort_keys=True).encode("utf-8")
        ).hexdigest()
    except TypeError:
        # Not a plain JSON rule list: compile uncached so Rule() reports the
        # real problem, and skip the cross-query memos.
        return None, [(_cls, Rule(rule_dict)) for _cls, rule_dict in classes]
    compiled = _compiled_rules_cache.get(rules_key)
    if compiled is None:
        compiled = [(_cls, Rule(rule_dict)) for _cls, rule_dict in classes]
        _compiled_rules_cache.put(rules_key, compiled)
    return rules_key, compiled


def _data_key(e: Event) -> Tuple[Any, bool]:
    """Key identifying an event's string data; the bool says if it is stable across queries.

    Only string values can match regex rules, so keying on a sorted tuple of
    ``(key, str_value)`` pairs is exact, collision-free, directly hashable in C,
    and avoids running ``json.dumps(e.data, sort_keys=True)`` on every event.
    """
    data = e["data"] if "data" in e and e["data"] is not None else {}
    # Fast path for the common 1-2 string-field dicts without allocating a list
    n = len(data)
    if n == 2:
        it = iter(data.items())
        k1, v1 = next(it)
        k2, v2 = next(it)
        if type(k1) is str and type(k2) is str and type(v1) is str and type(v2) is str:
            return (((k1, v1), (k2, v2)) if k1 <= k2 else ((k2, v2), (k1, v1))), True
    elif n == 1:
        k1, v1 = next(iter(data.items()))
        if type(v1) is str:
            return ((k1, v1),), True
    elif n == 0:
        return (), True

    items = []
    stable = True
    for k, v in data.items():
        t = type(v)
        if t is str:
            items.append((k, v))
        elif isinstance(v, str):
            # Preserve string subclasses (e.g. StrEnum) identically to Rule.match,
            # which checks `isinstance(v, str)`.
            items.append((k, str(v)))
        elif t not in (int, float, bool, type(None)):
            # Non-scalar values (lists/dicts/arbitrary objects): verify JSON
            # serializability so non-JSON objects are never memoized globally.
            try:
                json.dumps(v)
            except TypeError:
                return str(id(data)), False
    if len(items) > 1:
        try:
            items.sort()
        except TypeError:
            # Mixed non-comparable dict key types (e.g. int and str): match
            # the old json.dumps(sort_keys=True) TypeError fallback.
            return str(id(data)), False
    return tuple(items), stable


_Search = Callable[[Any], Any]
_Step = Tuple[Any, _Search, Optional[Tuple[str, ...]]]
# A batch groups consecutive rules sharing (select_keys, ignore_case) with a fast
# prefilter: either a tuple of pure-ASCII literal substrings (checked via C `in`
# against a NUL-joined haystack) or a combined regex compiled with the batch's
# uniform flags (preserving CPython sre's INFO prefix optimization, unless a rule in
# it needs a time limit).
_PlanBatch = Tuple[
    Optional[Tuple[str, ...]],  # literal prefilter substrings (all ASCII, no NUL)
    bool,  # ignore_case for literal prefilter
    Optional[_Search],  # combined regex prefilter (used when literal prefilter is None)
    Optional[Tuple[str, ...]],  # select_keys
    bool,  # a ``fields`` rule: its search takes the event's data, not one value
    List[_Step],
]
_PREFILTER_BATCH_SIZE = 64

# Patterns containing backreferences (\1..\9, (?P=...)), global inline flags
# (?i)/(?m)/(?s)/(?x)/(?a)/(?u), or conditional groups cannot be safely embedded
# inside a combined alternation `(?:p1)|(?:p2)`.
_UNSAFE_COMBINED_RE = re.compile(
    r"\\(?:[1-9]|g<)|\([?][P=(]|(?<!\\)\(\?[aiLmsux]+(?:-[imsx]+)?\)"
)
_REGEX_META_RE = re.compile(r"[.^$*+?{}\[\]\\()]")


def _extract_ascii_literals(
    pattern: str, ignore_case: bool
) -> Optional[Tuple[str, ...]]:
    """Return literal alternation substrings if `pattern` is pure literal(s), else None."""
    if not pattern or "\x00" in pattern or _REGEX_META_RE.search(pattern):
        return None
    parts = pattern.split("|")
    if any(not p for p in parts):
        return None
    if ignore_case:
        # Restrict case-insensitive literal matching to ASCII so Unicode case-folding
        # edge cases (e.g. ß/İ/ſ) always go through Python's re engine.
        if not pattern.isascii():
            return None
        return tuple(p.lower() for p in parts)
    return tuple(parts)


def _build_batches(steps: List[Tuple[Any, Rule]]) -> List[_PlanBatch]:
    """Group consecutive same-(select_keys, ignore_case) steps into prefiltered batches."""
    batches: List[_PlanBatch] = []
    i = 0
    n = len(steps)
    while i < n:
        first_cls, first_rule = steps[i]
        if first_rule.fields is not None:
            search = partial(_fields_match, first_rule.fields)
            batches.append((None, False, None, None, True, [(first_cls, search, None)]))
            i += 1
            continue
        keys: Optional[Tuple[str, ...]] = (
            tuple(first_rule.select_keys) if first_rule.select_keys else None
        )
        ignore_case = first_rule.ignore_case
        run: List[Tuple[Any, Rule]] = []
        while i < n and len(run) < _PREFILTER_BATCH_SIZE:
            cls, rule = steps[i]
            r_keys = tuple(rule.select_keys) if rule.select_keys else None
            if rule.fields is not None:
                break
            if r_keys != keys or rule.ignore_case != ignore_case:
                break
            run.append((cls, rule))
            i += 1

        step_items: List[_Step] = [
            (cls, rule.regex.search, keys)  # type: ignore[union-attr]
            for cls, rule in run
        ]
        lit_prefilter: Optional[Tuple[str, ...]] = None
        rx_prefilter: Optional[_Search] = None
        if len(run) >= 4:
            all_lits: List[str] = []
            all_literal = True
            for _, rule in run:
                lits = _extract_ascii_literals(rule.regex.pattern, ignore_case)  # type: ignore[union-attr]
                if lits is None:
                    all_literal = False
                    break
                all_lits.extend(lits)
            if all_literal:
                lit_prefilter = tuple(all_lits)
            else:
                patterns = [rule.regex.pattern for _, rule in run]  # type: ignore[union-attr]
                if not any(_UNSAFE_COMBINED_RE.search(p) for p in patterns):
                    try:
                        rx_prefilter = any_may_match(patterns, ignore_case)
                    except re.error:
                        rx_prefilter = None
        batches.append(
            (lit_prefilter, ignore_case, rx_prefilter, keys, False, step_items)
        )
    return batches


def _plan(classes: List[Tuple[Any, Rule]], for_category: bool) -> List[_PlanBatch]:
    """Precompute batched prefilters and steps for matching.

    For categories the steps are ordered by (rank, position) descending, so the
    first match is exactly what :func:`_pick_category` would pick from all
    matches (highest rank, later rule on ties) and matching can stop early.
    Rules without a pattern never match and are dropped, as are empty categories.
    """
    steps = [
        (i, cls, rule)
        for i, (cls, rule) in enumerate(classes)
        if (rule.regex is not None or rule.fields is not None)
        and (cls or not for_category)
    ]
    if for_category:
        steps.sort(key=lambda s: (_effective_rank(s[1], s[2]), s[0]), reverse=True)
    return _build_batches([(cls, rule) for _, cls, rule in steps])


def _cached_plan(
    classes: List[Tuple[Any, Rule]], rules_key: Optional[str], for_category: bool
) -> List[_PlanBatch]:
    if rules_key is None:
        return _plan(classes, for_category)
    plan_key = (rules_key, for_category)
    plan = _plan_cache.get(plan_key)
    if plan is None:
        plan = _plan(classes, for_category)
        _plan_cache.put(plan_key, plan)
    return plan


def _matching(
    data: Dict[str, Any], plan: List[_PlanBatch], first_only: bool
) -> Tuple[list, bool]:
    """Classes whose rule matches any (selected) string value, like Rule.match.

    The bool is False if a rule ran out of time, so that its class may be missing.

    String values are collected once per event instead of once per rule.
    Consecutive rules sharing ``(select_keys, ignore_case)`` share a fast
    prefilter (C substring scan for literal batches, or uniform-flag combined
    regex otherwise) so non-matching batches are skipped in one pass.
    """
    all_values = [f for v in data.values() if isinstance(v, str) for f in forms(v)]
    all_joined: Optional[str] = None
    all_joined_lower: Optional[str] = None
    selected: Dict[Tuple[str, ...], List[str]] = {}
    found = []
    complete = True
    for lit_prefilter, ignore_case, rx_prefilter, keys, by_field, batch_steps in plan:
        values: List[Any]
        if by_field:
            values = [data]
        elif keys is None:
            values = all_values
        else:
            values = selected.get(keys)  # type: ignore[assignment]
            if values is None:
                values = selected[keys] = [
                    f
                    for v in (data.get(k) for k in keys)
                    if isinstance(v, str)
                    for f in forms(v)
                ]
        if not values:
            continue
        if lit_prefilter is not None:
            if keys is None:
                if all_joined is None:
                    all_joined = "\x00".join(values)
                if ignore_case:
                    # Only apply ASCII lowercasing prefilter to pure-ASCII text so
                    # Unicode re.IGNORECASE equivalences (e.g. 'ſ' matching 's')
                    # still run through Python's regex engine.
                    if all_joined.isascii():
                        if all_joined_lower is None:
                            all_joined_lower = all_joined.lower()
                        if not any(lit in all_joined_lower for lit in lit_prefilter):
                            continue
                else:
                    if not any(lit in all_joined for lit in lit_prefilter):
                        continue
            else:
                hay = "\x00".join(values)
                if ignore_case:
                    if hay.isascii():
                        hay_lower = hay.lower()
                        if not any(lit in hay_lower for lit in lit_prefilter):
                            continue
                else:
                    if not any(lit in hay for lit in lit_prefilter):
                        continue
        elif rx_prefilter is not None:
            if not any(rx_prefilter(v) for v in values):
                continue
        for cls, search, _ in batch_steps:
            timed_out = False
            for v in values:
                matched = search(v)
                if matched:
                    found.append(cls)
                    if first_only:
                        return found, complete
                    break
                timed_out = timed_out or matched is False
            else:
                # Only a rule that matched none of the values can have missed one.
                complete = complete and not timed_out
    return found, complete


def categorize(
    events: List[Event],
    classes: List[Tuple[Category, Rule]],
    rules_key: Optional[str] = None,
) -> List[Event]:
    """Set ``$category`` on each event.

    Results are memoized per distinct event data within the call, and also
    across calls when ``rules_key`` (from :func:`compile_rules`) is given, unless
    a rule ran out of time.
    """
    plan = _cached_plan(classes, rules_key, for_category=True)
    cache: Dict[Any, Tuple[str, ...]] = {}
    for e in events:
        key, stable = _data_key(e)
        category = cache.get(key)
        if category is None:
            memo_key = (rules_key, key) if rules_key is not None and stable else None
            if memo_key is not None:
                category = _category_memo.get(memo_key)
            if category is None:
                match, complete = _matching(e.data, plan, first_only=True)
                category = tuple(match[0]) if match else ("Uncategorized",)
                if memo_key is not None and complete:
                    _category_memo.put(memo_key, category, _memo_weight(key))
            cache[key] = category
        e.data["$category"] = list(category)
    return events


def _categorize_one(e: Event, classes: List[Tuple[Category, Rule]]) -> Event:
    e.data["$category"] = _pick_category(
        [(_cls, rule) for _cls, rule in classes if rule.match(e)]
    )
    return e


def _sorted_tags(tags: List[Any]) -> List[Any]:
    """Sorted and deduplicated, like aw-server-rust (ActivityWatch/activitywatch#1466).

    Queries only allow string names, but Python callers may pass other names
    (such as category-style lists), which aren't hashable: dedupe by equality,
    and keep match order if the names can't be compared.
    """
    unique: List[Any] = []
    for t in tags:
        if t not in unique:
            unique.append(t)
    try:
        return sorted(unique)
    except TypeError:
        return unique


def tag(
    events: List[Event],
    classes: List[Tuple[Tag, Rule]],
    rules_key: Optional[str] = None,
) -> List[Event]:
    """Set ``$tags`` on each event, memoized like :func:`categorize`.

    ``$tags`` is sorted and deduplicated, like aw-server-rust
    (ActivityWatch/activitywatch#1466). Unlike categories, an event can have
    several tags.
    """
    plan = _cached_plan(classes, rules_key, for_category=False)
    cache: Dict[Any, Tuple[Tag, ...]] = {}
    for e in events:
        key, stable = _data_key(e)
        tags = cache.get(key)
        if tags is None:
            memo_key = (rules_key, key) if rules_key is not None and stable else None
            if memo_key is not None:
                tags = _tag_memo.get(memo_key)
            if tags is None:
                found, complete = _matching(e.data, plan, first_only=False)
                tags = tuple(_sorted_tags(found))
                if memo_key is not None and complete:
                    _tag_memo.put(memo_key, tags, _memo_weight(key))
            cache[key] = tags
        e.data["$tags"] = list(tags)
    return events


def _tag_one(e: Event, classes: List[Tuple[Tag, Rule]]) -> Event:
    e.data["$tags"] = _sorted_tags([_cls for _cls, rule in classes if rule.match(e)])
    return e


def _effective_rank(category: Category, rule: Rule) -> int:
    # Integer-only. Default is depth * 10 so explicit priorities can slot
    # between nesting levels (depth 1 → 10, depth 2 → 20). Relative order of
    # unprioritized rules is unchanged.
    if rule.priority is not None:
        return rule.priority
    return len(category) * 10


def _pick_category(matches: Iterable[Tuple[Category, Rule]]) -> Category:
    category: Category = ["Uncategorized"]
    rank: Optional[int] = None
    for cat, rule in matches:
        if not cat:
            continue
        item_rank = _effective_rank(cat, rule)
        # None means no match yet, so any non-empty category wins — including
        # an explicit priority below a signed 64-bit floor. Equal ranks keep
        # the later match (same contract as the old depth-only `>=`).
        if rank is None or item_rank >= rank:
            category = cat
            rank = item_rank
    return category
