from datetime import datetime, timedelta, timezone
from typing import Any, Dict

import iso8601
import pytest
from aw_core.models import Event
from aw_datastore.storages import MemoryStorage
from aw_query import query
from aw_query.exceptions import (
    QueryFunctionException,
    QueryInterpretException,
    QueryParseException,
)
from aw_query.query2 import (
    QDict,
    QFunction,
    QInteger,
    QList,
    QString,
    QVariable,
    _parse_token,
    _split_query_statements,
)

from .utils import TempTestBucket, param_datastore_objects


class MockDatastore(MemoryStorage):
    pass


mock_ds = MockDatastore(testing=True)


def test_query2_test_token_parsing():
    ns: Dict[str, Any] = {}
    (t, token), trash = _parse_token("123", ns)
    assert token == "123"
    assert t == QInteger
    (t, token), trash = _parse_token('"test"', ns)
    assert token == '"test"'
    assert t == QString
    (t, token), trash = _parse_token("'test'", ns)
    assert token == "'test'"
    assert t == QString
    (t, token), trash = _parse_token("'te\\'st'", ns)
    assert token == "'te\\'st'"
    assert t == QString
    (t, token), trash = _parse_token('"te\\"st"', ns)
    assert token == '"te\\"st"'
    assert t == QString
    (t, token), trash = _parse_token("test0xDEADBEEF", ns)
    assert token == "test0xDEADBEEF"
    assert t == QVariable
    (t, token), trash = _parse_token("test1337(')')", ns)
    assert token == "test1337(')')"
    assert t == QFunction
    (t, token), trash = _parse_token("test1337('test\\'test',\"test\\\"test\")", ns)
    assert token == "test1337('test\\'test',\"test\\\"test\")"
    assert t == QFunction
    (t, token), trash = _parse_token("[1, 'a', {}]", ns)
    assert token == "[1, 'a', {}]"
    assert t == QList
    (t, token), trash = _parse_token("{'a': 1, 'b}': 2}", ns)
    assert token == "{'a': 1, 'b}': 2}"
    assert t == QDict

    assert _parse_token("", ns) == ((None, ""), "")

    with pytest.raises(QueryParseException):
        _parse_token(None, ns)  # type: ignore

    with pytest.raises(QueryParseException):
        _parse_token('"', ns)

    with pytest.raises(QueryParseException):
        _parse_token("#", ns)


@pytest.mark.parametrize("value", [-100, -1, 0, 1, 100])
def test_query2_signed_integer_literals(value):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    result = query(
        "test",
        f'RETURN = [{value}, {{"priority": {value}}}];',
        start,
        start + timedelta(hours=1),
        mock_ds,
    )
    assert result == [value, {"priority": value}]


@pytest.mark.parametrize(
    "literal, message",
    [
        ("[1, 23", "Unclosed list"),
        ("[1, [2, 3]", "Unclosed list"),
        ('{"a": 12', "Unclosed dict"),
        ('{"a": {"b": 1}', "Unclosed dict"),
    ],
)
def test_query2_rejects_unclosed_collections(literal, message):
    # An unclosed list/dict used to parse with its last character dropped,
    # silently returning e.g. [1, 2] for "[1, 23".
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(QueryParseException, match=message):
        query("test", f"RETURN = {literal};", start, start, mock_ds)


@pytest.mark.parametrize("literal", ["-", "--1", "-x", "- 1"])
def test_query2_rejects_invalid_negative_integer_literals(literal):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(QueryParseException):
        query("test", f"RETURN = {literal};", start, start, mock_ds)


@pytest.mark.parametrize(
    "literal, expected", [("2.5", 2.5), ("-0.5", -0.5), ("2.", 2.0), ("2", 2)]
)
def test_query2_decimal_numbers(literal, expected):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    code = f'RETURN = [{literal}, {{"a": {literal}}}, flood([], {literal})];'
    if expected < 0:
        code = f'RETURN = [{literal}, {{"a": {literal}}}, []];'
    result = query("test", code, start, start, mock_ds)
    assert result == [expected, {"a": expected}, []]
    # limit_events and others need an int, so whole numbers stay one
    assert type(result[0]) is type(expected)


@pytest.mark.parametrize("literal", [".5", "1.2.3", "-.5", "1. 5"])
def test_query2_rejects_invalid_decimal_numbers(literal):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(QueryParseException):
        query("test", f"RETURN = {literal};", start, start, mock_ds)


def test_query2_categorize_negative_priority():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    datastore = param_datastore_objects()[0]
    with TempTestBucket(datastore) as bucket:
        bucket.insert(
            Event(
                data={"label": "test"}, timestamp=start, duration=timedelta(seconds=1)
            )
        )
        # Negative priorities still match, but lose to an unprioritized rule.
        for include_default, expected in [(False, ["Fallback"]), (True, ["Default"])]:
            default_rule = (
                ', [["Default"], {"regex": "test"}]' if include_default else ""
            )
            result = query(
                "test",
                f'events = query_bucket("{bucket.bucket_id}"); '
                "RETURN = categorize(events, "
                '[[["Fallback"], {"regex": "test", "priority": -100}]'
                f"{default_rule}]);",
                start,
                start + timedelta(hours=1),
                datastore,
            )
            assert len(result) == 1
            assert result[0].data["$category"] == expected


def test_dict():
    ds = mock_ds
    ns: Dict[str, Any] = {}
    d_str = "{'a': {'a': {'a': 1}}, 'b': {'b\\'\"': ':'}}"
    d = QDict.parse(d_str, ns)
    expected_res = {"a": {"a": {"a": 1}}, "b": {"b'\"": ":"}}
    assert expected_res == d.interpret(ds, ns)

    # Key in dict is not a string
    with pytest.raises(QueryParseException):
        d_str = "{b: 1}"
        d = QDict.parse(d_str, ns)

    # Key in dict without a value
    with pytest.raises(QueryParseException):
        d_str = "{'test': }"
        d = QDict.parse(d_str, ns)

    # Char following key string is not a :
    with pytest.raises(QueryParseException):
        d_str = "{'test'p 1}"
        d = QDict.parse(d_str, ns)

    with pytest.raises(QueryParseException):
        d_str = "{'test': #}"
        d = QDict.parse(d_str, ns)

    # Semicolon without key
    with pytest.raises(QueryParseException):
        d_str = "{:}"
        d = QDict.parse(d_str, ns)

    # Trailing comma
    with pytest.raises(QueryParseException):
        d_str = "{'test':1,}"
        d = QDict.parse(d_str, ns)


@pytest.mark.parametrize(
    "literal",
    ['{"a"}', '{"a"   }', '{"a"\t\n}', '{"a": 1, "b"}', '{"outer": {"a"}}'],
)
def test_dict_truncated_key(literal):
    with pytest.raises(QueryParseException, match="Key in dict is not followed by a :"):
        QDict.parse(literal, {})

    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(QueryParseException, match="Key in dict is not followed by a :"):
        query("test", f"RETURN = {literal};", start, start, mock_ds)


@pytest.mark.parametrize("literal", ['{"a":}', '{"a":   }', '{"a" 1}'])
def test_dict_missing_colon_or_value(literal):
    with pytest.raises(QueryParseException):
        QDict.parse(literal, {})


@pytest.mark.parametrize(
    "literal, expected",
    [
        ("{}", {}),
        ('{"a": 1}', {"a": 1}),
        ('{"a": 1, "b": 2}', {"a": 1, "b": 2}),
        ('{"outer": {"a": 1}, "empty": {}}', {"outer": {"a": 1}, "empty": {}}),
    ],
)
def test_dict_valid_controls(literal, expected):
    assert QDict.parse(literal, {}).interpret(mock_ds, {}) == expected


def test_list():
    ds = mock_ds
    ns: Dict[str, Any] = {}
    l_str = "[1,2,[[3],4],5]"
    ls = QList.parse(l_str, ns)
    expected_res = [1, 2, [[3], 4], 5]
    assert expected_res == ls.interpret(ds, ns)

    l_str = "['\\'',\"\\\"\"]"
    ls = QList.parse(l_str, ns)
    expected_res = ["'", '"']
    assert expected_res == ls.interpret(ds, ns)

    l_str = "[]"
    ls = QList.parse(l_str, ns)
    expected_res = []
    assert expected_res == ls.interpret(ds, ns)

    # Comma without pre/post value
    with pytest.raises(QueryParseException):
        l_str = "[,]"
        ls = QList.parse(l_str, ns)

    # Comma without post value
    with pytest.raises(QueryParseException):
        l_str = "[1,]"
        ls = QList.parse(l_str, ns)

    # Comma without pre value
    with pytest.raises(QueryParseException):
        l_str = "[,2]"
        ls = QList.parse(l_str, ns)


@pytest.mark.parametrize("whitespace", ["", " ", "\t", "\n", " \t\r\n "])
@pytest.mark.parametrize(
    "token_type, brackets, expected", [(QList, "[]", []), (QDict, "{}", {})]
)
def test_empty_collection_whitespace(whitespace, token_type, brackets, expected):
    literal = brackets[0] + whitespace + brackets[1]
    assert token_type.parse(literal, {}).interpret(mock_ds, {}) == expected


@pytest.mark.parametrize(
    "literal, expected",
    [
        ("[]", []),
        ("{}", {}),
        ("[ \t\n ]", []),
        ("{ \t\n }", {}),
        ('[ [ ], { }, {"items": [\n]} ]', [[], {}, {"items": []}]),
        (
            '{ "list": [ ], "dict": {\n}, "nested": [{ }] }',
            {"list": [], "dict": {}, "nested": [{}]},
        ),
        ('[ 1, { "items": [ 2, 3 ] }, " " ]', [1, {"items": [2, 3]}, " "]),
    ],
)
def test_query2_collection_whitespace(literal, expected):
    starttime = datetime(2026, 1, 1, tzinfo=timezone.utc)
    result = query(
        "collections", "RETURN = " + literal + ";", starttime, starttime, mock_ds
    )
    assert result == expected


@pytest.mark.parametrize(
    "literal",
    [
        "[1, ]",
        "[ [ ], ]",
        '{"a":1, }',
        '{"a":{ }, }',
        "[ , ]",
        "[ , 1 ]",
        "{ : }",
        '{"a": }',
    ],
)
def test_query2_collection_whitespace_rejects_missing_items(literal):
    starttime = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(QueryParseException):
        query("collections", "RETURN = " + literal + ";", starttime, starttime, mock_ds)


def test_query2_bogus_query():
    ds = mock_ds
    qname = "test"
    qstartdate = datetime.now(tz=timezone.utc)
    qenddate = qstartdate

    # Nothing to assign
    with pytest.raises(QueryParseException):
        example_query = "a="
        query(qname, example_query, qstartdate, qenddate, ds)

    # Assign to non-variable
    with pytest.raises(QueryParseException):
        example_query = "1 = 2"
        query(qname, example_query, qstartdate, qenddate, ds)

    # Unclosed function
    with pytest.raises(QueryParseException):
        example_query = "a = unclosed_function(var1"
        query(qname, example_query, qstartdate, qenddate, ds)

    # Two tokens in assignment
    with pytest.raises(QueryParseException):
        example_query = "asd nop() = 2"
        query(qname, example_query, qstartdate, qenddate, ds)

    # Unclosed string
    with pytest.raises(QueryParseException):
        example_query = 'asd = "something is wrong with me'
        query(qname, example_query, qstartdate, qenddate, ds)

    # Two tokens in value
    with pytest.raises(QueryParseException):
        example_query = "asd = asd1 asd2"
        query(qname, example_query, qstartdate, qenddate, ds)


def test_query2_query_function_calling():
    ds = mock_ds
    qname = "asd"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")

    # Function which doesn't exist
    with pytest.raises(QueryInterpretException):
        example_query = "RETURN = asd();"
        query(qname, example_query, starttime, endtime, ds)

    # Function which does exist with invalid arguments
    with pytest.raises(QueryInterpretException):
        example_query = "RETURN = nop(badarg);"
        query(qname, example_query, starttime, endtime, ds)

    # Function which does exist with valid arguments
    example_query = "RETURN = nop();"
    query(qname, example_query, starttime, endtime, ds)


def test_query2_return_value():
    ds = mock_ds
    qname = "asd"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    example_query = "RETURN = 1;"
    result = query(qname, example_query, starttime, endtime, ds)
    assert result == 1

    example_query = "RETURN = 'testing 123'"
    result = query(qname, example_query, starttime, endtime, ds)
    assert result == "testing 123"

    example_query = "RETURN = {'a': 1}"
    result = query(qname, example_query, starttime, endtime, ds)
    assert result == {"a": 1}

    # Nothing to return
    with pytest.raises(QueryParseException):
        example_query = "a=1"
        result = query(qname, example_query, starttime, endtime, ds)


def test_query2_semicolon_in_string():
    """Test that semicolons inside string literals don't break query parsing (issue #145)."""
    ds = mock_ds
    qname = "asd"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")

    # Semicolon in double-quoted string
    example_query = 'RETURN = "hello;world"'
    result = query(qname, example_query, starttime, endtime, ds)
    assert result == "hello;world"

    # Semicolon in single-quoted string
    example_query = "RETURN = 'hello;world'"
    result = query(qname, example_query, starttime, endtime, ds)
    assert result == "hello;world"

    # Multiple statements where one value contains a semicolon in a string
    example_query = 'a = "foo;bar"; RETURN = a'
    result = query(qname, example_query, starttime, endtime, ds)
    assert result == "foo;bar"


def test_split_query_statements():
    """Unit test for _split_query_statements."""
    # Basic split
    assert _split_query_statements("a=1;b=2") == ["a=1", "b=2"]
    # Semicolon inside double quotes should NOT split
    assert _split_query_statements('a="x;y";b=2') == ['a="x;y"', "b=2"]
    # Semicolon inside single quotes should NOT split
    assert _split_query_statements("a='x;y';b=2") == ["a='x;y'", "b=2"]
    # Trailing semicolon — empty trailing part is omitted
    assert _split_query_statements("a=1;") == ["a=1"]


def test_query2_multiline():
    ds = mock_ds
    qname = "asd"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    example_query = """
my_multiline_string = "a
b";
RETURN = my_multiline_string;
    """
    result = query(qname, example_query, starttime, endtime, ds)
    assert result == "a\nb"


def test_query2_function_invalid_types():
    """Tests the q2_typecheck decorator"""
    ds = mock_ds
    qname = "asd"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")

    # int instead of str
    example_query = """
        events = [];
        RETURN = filter_keyvals(events, 666, ["invalid_val"]);
    """
    with pytest.raises(QueryFunctionException):
        query(qname, example_query, starttime, endtime, ds)

    # str instead of list
    example_query = """
        events = [];
        RETURN = filter_keyvals(events, "2", "invalid_val");
    """
    with pytest.raises(QueryFunctionException):
        query(qname, example_query, starttime, endtime, ds)

    # FIXME: For unknown reasons, query2 drops the second argument
    #        when the first argument is a bare []
    """
    example_query = '''
        RETURN = filter_keyvals([], "2", "invalid_val");
    '''
    with pytest.raises(QueryFunctionException) as e:
        result = query(qname, example_query, starttime, endtime, None)
    """


def test_query2_function_invalid_argument_count():
    ds = mock_ds
    qname = "asd"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    example_query = "RETURN=nop(nop())"
    with pytest.raises(QueryInterpretException):
        query(qname, example_query, starttime, endtime, ds)


def test_query2_merge_subwatcher_fields_invalid_conflict():
    ds = mock_ds
    qname = "asd"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    example_query = """
        base = [];
        sub = [];
        RETURN = merge_subwatcher_fields(base, sub, ["project"], "invalid");
    """

    with pytest.raises(QueryFunctionException, match="conflict must be"):
        query(qname, example_query, starttime, endtime, ds)


def test_query2_categorize_invalid_priority():
    ds = mock_ds
    qname = "asd"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    example_query = """
        events = [];
        RETURN = categorize(events, [[["test"], {"regex": "test", "priority": "high"}]]);
    """
    with pytest.raises(QueryFunctionException, match="integer"):
        query(qname, example_query, starttime, endtime, ds)


def test_query2_tag_requires_string_names():
    """Category-style list names are rejected, like in aw-server-rust (#1466)"""
    ds = mock_ds
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    example_query = """
        events = [];
        RETURN = tag(events, [[["Work"], {"type": "regex", "regex": "Code"}]]);
    """
    with pytest.raises(QueryFunctionException, match="string"):
        query("asd", example_query, starttime, endtime, ds)
    ok_query = """
        events = [];
        RETURN = tag(events, [["Work", {"type": "regex", "regex": "Code"}]]);
    """
    assert query("asd", ok_query, starttime, endtime, ds) == []


@pytest.mark.parametrize(
    "name",
    ['"Programming"', '[["Work"]]', '["Work", 1]'],
)
def test_query2_categorize_requires_list_of_string_names(name):
    """A category name that isn't a list of strings is a query error, like in
    aw-server-rust, instead of a string being split into characters (#232)"""
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    example_query = f"""
        events = [];
        RETURN = categorize(events, [[{name}, {{"type": "regex", "regex": "Code"}}]]);
    """
    with pytest.raises(QueryFunctionException, match="list of strings"):
        query("asd", example_query, starttime, endtime, mock_ds)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_categorize_invalid_regex_does_not_crash(datastore):
    # The reported failure (#1340) is at the query entrypoint: a malformed
    # user-supplied regex must not make categorize() raise. A non-string regex
    # ({"regex": 123}) must be handled too. See aw-core#176.
    bid = "test_bucket_invalid_regex"
    qname = "test"
    starttime = iso8601.parse_date("1970")
    endtime = starttime + timedelta(hours=1)
    example_query = rf"""
    events = query_bucket("{bid}");
    events = sort_by_timestamp(events);
    events = categorize(events, [
                [["Bad"], {{"regex": "*invalid("}}],
                [["Bad2"], {{"regex": 123}}],
                [["Test"], {{"regex": "^just"}}]
            ]);
    RETURN = events;
    """
    try:
        bucket = datastore.create_bucket(
            bucket_id=bid, type="test", client="test", hostname="test", name="asd"
        )
        events = [
            Event(
                data={"label": "just a test"},
                timestamp=starttime,
                duration=timedelta(seconds=1),
            ),
            Event(
                data={"label": "unrelated"},
                timestamp=starttime + timedelta(seconds=1),
                duration=timedelta(seconds=1),
            ),
        ]
        bucket.insert(events)
        result = query(qname, example_query, starttime, endtime, datastore)
        assert len(result) == 2
        assert result[0].data["$category"] == ["Test"]
        assert result[1].data["$category"] == ["Uncategorized"]
    finally:
        datastore.delete_bucket(bid)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_tag_invalid_regex_does_not_crash(datastore):
    bid = "test_bucket_invalid_regex_tag"
    qname = "test"
    starttime = iso8601.parse_date("1970")
    endtime = starttime + timedelta(hours=1)
    example_query = rf"""
    events = query_bucket("{bid}");
    events = sort_by_timestamp(events);
    events = tag(events, [
                ["Bad", {{"regex": "*invalid("}}],
                ["Good", {{"regex": "just"}}]
            ]);
    RETURN = events;
    """
    try:
        bucket = datastore.create_bucket(
            bucket_id=bid, type="test", client="test", hostname="test", name="asd"
        )
        events = [
            Event(
                data={"label": "just a test"},
                timestamp=starttime,
                duration=timedelta(seconds=1),
            ),
            Event(
                data={"label": "unrelated"},
                timestamp=starttime + timedelta(seconds=1),
                duration=timedelta(seconds=1),
            ),
        ]
        bucket.insert(events)
        result = query(qname, example_query, starttime, endtime, datastore)
        assert len(result) == 2
        assert result[0].data["$tags"] == ["Good"]
        assert result[1].data["$tags"] == []
    finally:
        datastore.delete_bucket(bid)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_transforms_dont_modify_other_variables(datastore):
    """Query variables have value semantics, like in aw-server-rust"""
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    with TempTestBucket(datastore) as bucket:
        bucket.insert(
            Event(
                data={"app": "Slack", "url": "https://x.org/a"},
                timestamp=starttime,
                duration=timedelta(seconds=10),
            )
        )
        bid = bucket.bucket_id
        rule = '{"type": "regex", "regex": "Slack"}'
        for transform in [
            f'categorize(events, [[["Comms"], {rule}]])',
            f'tag(events, [["Comms", {rule}]])',
            "split_url_events(events)",
        ]:
            q = f"""
                events = query_bucket("{bid}");
                other = events;
                events = {transform};
                RETURN = other;
            """
            result = query("test", q, starttime, endtime, datastore)
            assert result[0]["data"] == {"app": "Slack", "url": "https://x.org/a"}

        # aw-client's always_active_pattern: period_union must not clear the
        # data of the window events it was given
        q = f"""
            events = query_bucket("{bid}");
            slack = filter_keyvals_regex(events, "app", "Slack");
            not_afk = period_union([], slack);
            RETURN = filter_period_intersect(events, not_afk);
        """
        result = query("test", q, starttime, endtime, datastore)
        assert result[0]["data"]["app"] == "Slack"


@pytest.mark.parametrize(
    "q",
    [
        'RETURN = tag([], [["Work", "not a rule"]]);',
        'RETURN = tag([], [["Work", 5]]);',
        'RETURN = tag([], [["Work"]]);',
        'RETURN = categorize([], [[["Work"], "not a rule"]]);',
    ],
)
def test_query2_malformed_rules_are_query_errors(q):
    """A malformed rule is a query error (like aw-server-rust), not a crash"""
    with pytest.raises(QueryFunctionException):
        query(
            "asd",
            q,
            iso8601.parse_date("1970-01-01"),
            iso8601.parse_date("1970-01-02"),
            mock_ds,
        )


@pytest.mark.parametrize("datastore", param_datastore_objects())
@pytest.mark.parametrize(
    "offsets,expected_sizes", [((0, 13, 26), [3]), ((0, 3600, 7200), [1, 1, 1])]
)
def test_query2_chunk_events_by_key_bucket_gaps(datastore, offsets, expected_sizes):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with TempTestBucket(datastore) as bucket:
        for offset in offsets:
            bucket.insert(
                Event(
                    timestamp=start + timedelta(seconds=offset),
                    duration=10,
                    data={"app": "A"},
                )
            )
        # Exercise the real newest-first datastore -> query wrapper path.
        raw = query(
            "test",
            f'RETURN = query_bucket("{bucket.bucket_id}");',
            start,
            start + timedelta(hours=3),
            datastore,
        )
        assert [e.timestamp for e in raw] == [
            start + timedelta(seconds=s) for s in reversed(offsets)
        ]
        result = query(
            "test",
            f'RETURN = chunk_events_by_key(query_bucket("{bucket.bucket_id}"), "app");',
            start,
            start + timedelta(hours=3),
            datastore,
        )
        assert [len(e.data["subevents"]) for e in result] == expected_sizes
        assert [e.duration for e in result] == [
            timedelta(seconds=10 * size) for size in expected_sizes
        ]
        assert result[0].timestamp == start


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_chunk_events_by_key_skips_missing_keys(datastore):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with TempTestBucket(datastore) as bucket:
        events = [
            Event(timestamp=start, duration=10, data={}),
            Event(
                timestamp=start + timedelta(seconds=10), duration=10, data={"app": "A"}
            ),
            Event(timestamp=start + timedelta(seconds=20), duration=1, data={}),
            Event(
                timestamp=start + timedelta(seconds=23), duration=10, data={"app": "A"}
            ),
        ]
        for event in events:
            bucket.insert(event)
        raw = query(
            "test",
            f'RETURN = query_bucket("{bucket.bucket_id}");',
            start,
            start + timedelta(hours=1),
            datastore,
        )
        assert [event.timestamp for event in raw] == [
            event.timestamp for event in reversed(events)
        ]
        chunks = query(
            "test",
            f'RETURN = chunk_events_by_key(query_bucket("{bucket.bucket_id}"), "app");',
            start,
            start + timedelta(hours=1),
            datastore,
        )
        assert len(chunks) == 1
        assert chunks[0].timestamp == events[1].timestamp
        assert chunks[0].duration == timedelta(seconds=20)
        assert [event.timestamp for event in chunks[0].data["subevents"]] == [
            events[1].timestamp,
            events[3].timestamp,
        ]


def test_query2_chunk_deprecation_logged_once(caplog):
    """The deprecation warning is logged once per process, not on every query"""
    import aw_query.functions as functions

    functions._chunk_deprecation_logged = False
    q = 'RETURN = chunk_events_by_key([], "app");'
    start, end = iso8601.parse_date("1970-01-01"), iso8601.parse_date("1970-01-02")
    with caplog.at_level("WARNING", logger="aw_query.functions"):
        for _ in range(3):
            query("asd", q, start, end, mock_ds)
    messages = [
        r.getMessage()
        for r in caplog.records
        if "chunk_events_by_key" in r.getMessage()
    ]
    assert len(messages) == 1
    assert "no drop-in replacement" in messages[0]


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_function_in_function(datastore):
    qname = "asd"
    bid = "test_bucket"
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    example_query = f"""
    RETURN=limit_events(query_bucket("{bid}"), 1);
    """
    try:
        # Setup buckets
        bucket1 = datastore.create_bucket(
            bucket_id=bid, type="test", client="test", hostname="test", name="test"
        )
        # Prepare buckets
        e1 = Event(data={}, timestamp=starttime, duration=timedelta(seconds=1))
        bucket1.insert(e1)
        result = query(qname, example_query, starttime, endtime, datastore)
        assert 1 == len(result)
    finally:
        datastore.delete_bucket(bid)


def test_query2_function_args_after_nested_call():
    """Arguments after a nested call must not be dropped or mis-split (aw-core#164)"""
    ns: Dict[str, Any] = {}

    def parse_args(q: str):
        (t, token), rest = _parse_token(q, ns)
        assert t == QFunction
        assert rest == ""
        return QFunction.parse(token, ns).args

    args = parse_args('filter_keyvals(query_bucket("a"), "app", ["Code"])')
    assert [type(a) for a in args] == [QFunction, QString, QList]
    assert args[0].args[0].value == "a"
    assert args[1].value == "app"
    assert [v.value for v in args[2].value] == ["Code"]

    args = parse_args('merge_events_by_keys(query_bucket("a"), ["app", "title"])')
    assert [type(a) for a in args] == [QFunction, QList]
    assert [v.value for v in args[1].value] == ["app", "title"]

    # Same bug for lists and dicts followed by more than one argument
    args = parse_args('f([1], "x", "y")')
    assert [type(a) for a in args] == [QList, QString, QString]
    args = parse_args('f({"a": g("b")}, "x", "y")')
    assert [type(a) for a in args] == [QDict, QString, QString]
    args = parse_args("f(g(h(1)) , 2,3)")
    assert [type(a) for a in args] == [QFunction, QInteger, QInteger]

    # A missing separator is a syntax error, not silently dropped
    with pytest.raises(QueryParseException):
        parse_args('f(g("a") "x")')


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_nested_call_with_more_args(datastore):
    """The exact repro from aw-core#164"""
    starttime = iso8601.parse_date("1970-01-01")
    endtime = iso8601.parse_date("1970-01-02")
    with TempTestBucket(datastore) as bucket:
        bucket.insert(
            Event(
                data={"app": "Code", "title": "t"},
                timestamp=starttime,
                duration=timedelta(seconds=1),
            )
        )
        bucket.insert(
            Event(
                data={"app": "Other", "title": "t"},
                timestamp=starttime + timedelta(seconds=1),
                duration=timedelta(seconds=1),
            )
        )
        bid = bucket.bucket_id

        q = f'RETURN = filter_keyvals(query_bucket("{bid}"), "app", ["Code"]);'
        result = query("test", q, starttime, endtime, datastore)
        assert [e["data"]["app"] for e in result] == ["Code"]

        q = f'RETURN = merge_events_by_keys(query_bucket("{bid}"), ["app", "title"]);'
        result = query("test", q, starttime, endtime, datastore)
        assert sorted(e["data"]["app"] for e in result) == ["Code", "Other"]


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_query_functions(datastore):
    """
    Just test calling all functions just to see something isn't completely broken
    In many cases the functions doesn't change the result at all, so it's not a test
    for testing the validity of the data the functions transform
    """
    bid = "test_'bucket"
    qname = "test"
    starttime = iso8601.parse_date("1970")
    endtime = starttime + timedelta(hours=1)

    example_query = """
    bid = "{bid}";
    events = query_bucket("{bid}");
    events2 = query_bucket('{bid_escaped}');
    events2 = filter_keyvals(events2, "label", ["test1"]);
    events2 = exclude_keyvals(events2, "label", ["test2"]);
    events = filter_period_intersect(events, events2);
    events = filter_keyvals_regex(events, "label", ".*");
    events = limit_events(events, 1);
    events = merge_events_by_keys(events, ["label"]);
    events = chunk_events_by_key(events, "label");
    events = split_url_events(events);
    events = sort_by_timestamp(events);
    events = sort_by_duration(events);
    events = categorize(events, [[["test", "subtest"], {{"regex": "test1"}}]]);
    duration = sum_durations(events);
    eventcount = query_bucket_eventcount(bid);
    asd = nop();
    RETURN = {{"events": events, "eventcount": eventcount}};
    """.format(bid=bid, bid_escaped=bid.replace("'", "\\'"))
    try:
        bucket = datastore.create_bucket(
            bucket_id=bid, type="test", client="test", hostname="test", name="asd"
        )
        bucket.insert(
            Event(
                data={"label": "test1"},
                timestamp=starttime,
                duration=timedelta(seconds=1),
            )
        )
        result = query(qname, example_query, starttime, endtime, datastore)
        assert result["eventcount"] == 1
        assert len(result["events"]) == 1
        assert result["events"][0].data["label"] == "test1"
        assert result["events"][0].data["$category"] == ["test", "subtest"]
    finally:
        datastore.delete_bucket(bid)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_basic_query(datastore):
    name = "A label/name for a test bucket"
    bid1 = "bucket1"
    bid2 = "bucket2"
    qname = "test_query_basic"
    starttime = iso8601.parse_date("1970")
    endtime = starttime + timedelta(hours=1)

    example_query = f"""
    bid1 = "{bid1}";
    bid2 = "{bid2}";
    events = query_bucket(bid1);
    intersect_events = query_bucket(bid2);
    RETURN = filter_period_intersect(events, intersect_events);
    """

    try:
        # Setup buckets
        bucket1 = datastore.create_bucket(
            bucket_id=bid1, type="test", client="test", hostname="test", name=name
        )
        bucket2 = datastore.create_bucket(
            bucket_id=bid2, type="test", client="test", hostname="test", name=name
        )
        # Prepare buckets
        e1 = Event(
            data={"label": "test1"}, timestamp=starttime, duration=timedelta(seconds=1)
        )
        e2 = Event(
            data={"label": "test2"},
            timestamp=starttime + timedelta(seconds=2),
            duration=timedelta(seconds=1),
        )
        et = Event(
            data={"label": "intersect-label"},
            timestamp=starttime,
            duration=timedelta(seconds=1),
        )
        bucket1.insert(e1)
        bucket1.insert(e2)
        bucket2.insert(et)
        # Query
        result = query(qname, example_query, starttime, endtime, datastore)
        # Assert
        assert len(result) == 1
        assert result[0]["data"]["label"] == "test1"
    finally:
        datastore.delete_bucket(bid1)
        datastore.delete_bucket(bid2)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_test_merged_keys(datastore):
    name = "A label/name for a test bucket"
    bid = "bucket1"
    qname = "test_query_merged_keys"
    starttime = iso8601.parse_date("2080")
    endtime = starttime + timedelta(hours=1)

    example_query = f"""
    bid1 = "{bid}";
    events = query_bucket(bid1);
    events = merge_events_by_keys(events, ["label1", "label2"]);
    events = sort_by_duration(events);
    eventcount = query_bucket_eventcount(bid1);
    RETURN = {{"events": events, "eventcount": eventcount}};
    """
    try:
        # Setup buckets
        bucket1 = datastore.create_bucket(
            bucket_id=bid, type="test", client="test", hostname="test", name=name
        )
        # Prepare buckets
        e1 = Event(
            data={"label1": "test1", "label2": "test1"},
            timestamp=starttime,
            duration=timedelta(seconds=1),
        )
        e2 = Event(
            data={"label1": "test1", "label2": "test1"},
            timestamp=starttime + timedelta(seconds=1),
            duration=timedelta(seconds=1),
        )
        e3 = Event(
            data={"label1": "test1", "label2": "test2"},
            timestamp=starttime + timedelta(seconds=2),
            duration=timedelta(seconds=1),
        )
        bucket1.insert(e3)
        bucket1.insert(e1)
        bucket1.insert(e2)
        # Query
        result = query(qname, example_query, starttime, endtime, datastore)
        # Assert
        print(result)
        assert len(result["events"]) == 2
        assert result["eventcount"] == 3
        assert result["events"][0]["data"]["label1"] == "test1"
        assert result["events"][0]["data"]["label2"] == "test1"
        assert result["events"][0]["duration"] == timedelta(seconds=2)
        assert result["events"][1]["data"]["label1"] == "test1"
        assert result["events"][1]["data"]["label2"] == "test2"
        assert result["events"][1]["duration"] == timedelta(seconds=1)
    finally:
        datastore.delete_bucket(bid)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_fancy_query(datastore):
    """
    Tests:
     - find_bucket
     - simplify_window_titles
    """
    name = "A label/name for a test bucket"
    bid1 = "bucket-the-one"
    qname = "test_query_basic_fancy"
    starttime = iso8601.parse_date("1970")
    endtime = starttime + timedelta(hours=1)

    example_query = f"""
    bid = find_bucket("{bid1[:10]}");
    events = query_bucket(bid);
    RETURN = simplify_window_titles(events, "title");
    """

    try:
        # Setup buckets
        bucket_main = datastore.create_bucket(
            bucket_id=bid1, type="test", client="test", hostname="test", name=name
        )
        # Prepare buckets
        e1 = Event(
            data={"title": "(2) YouTube"},
            timestamp=starttime,
            duration=timedelta(seconds=1),
        )
        bucket_main.insert(e1)
        # Query
        result = query(qname, example_query, starttime, endtime, datastore)
        # Assert
        assert result[0]["data"]["title"] == "YouTube"
    finally:
        datastore.delete_bucket(bid1)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_find_bucket_prefers_exact_name(datastore):
    """A Mac's name can change between "mac" and "mac.local" with the network"""
    now = datetime.now(timezone.utc)
    hosts = {"watch_mac.local": "mac.local", "watch_mac": "mac", "watch_pc": "mac"}

    def find(args):
        return query("test", f"RETURN = find_bucket({args});", now, now, datastore)

    try:
        for bid, hostname in hosts.items():
            datastore.create_bucket(
                bucket_id=bid, type="test", client="test", hostname=hostname
            )
        assert find('"watch_mac"') == "watch_mac"
        # Without an exact match, the first one that contains the text
        assert find('"watch_"') == "watch_mac.local"
        assert find('"mac.loc"') == "watch_mac.local"
        # The hostname still decides, also against an exact name
        assert find('"watch_mac", "mac.local"') == "watch_mac.local"
        assert find('"watch_", "mac"') == "watch_mac"
        with pytest.raises(QueryFunctionException):
            find('"watch_mac", "other"')
    finally:
        for bid in hosts:
            if bid in datastore.buckets():
                datastore.delete_bucket(bid)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_query_categorize(datastore):
    bid = "test_bucket"
    qname = "test"
    starttime = iso8601.parse_date("1970")
    endtime = starttime + timedelta(hours=1)

    example_query = rf"""
    events = query_bucket("{bid}");
    events = sort_by_timestamp(events);
    events = categorize(events, [
                [["test"], {{"regex": "test"}}],
                [["test", "subtest"], {{"regex": "test\w"}}]
            ]);
    events_by_cat = merge_events_by_keys(events, ["$category"]);
    RETURN = {{"events": events, "events_by_cat": events_by_cat}};
    """
    try:
        bucket = datastore.create_bucket(
            bucket_id=bid, type="test", client="test", hostname="test", name="asd"
        )
        events = [
            Event(
                data={"label": "test"},
                timestamp=starttime,
                duration=timedelta(seconds=1),
            ),
            Event(
                data={"label": "testwithmoredetail"},
                timestamp=starttime + timedelta(seconds=1),
                duration=timedelta(seconds=1),
            ),
            Event(
                data={"label": "testwithmoredetail"},
                timestamp=starttime + timedelta(seconds=2),
                duration=timedelta(seconds=1),
            ),
        ]
        bucket.insert(events)
        result = query(qname, example_query, starttime, endtime, datastore)
        print(result)
        assert len(result["events"]) == 3
        assert result["events"][0].data["label"] == "test"
        assert result["events"][0].data["$category"] == ["test"]
        assert result["events"][1].data["$category"] == ["test", "subtest"]

        assert len(result["events_by_cat"]) == 2
        assert result["events_by_cat"][0].data["$category"] == ["test"]
        assert result["events_by_cat"][1].data["$category"] == ["test", "subtest"]
        assert result["events_by_cat"][1].duration == timedelta(seconds=2)
    finally:
        datastore.delete_bucket(bid)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_query_categorize_priority(datastore):
    bid = "test_bucket_priority"
    qname = "test"
    starttime = iso8601.parse_date("1970")
    endtime = starttime + timedelta(hours=1)

    example_query = rf"""
    events = query_bucket("{bid}");
    events = categorize(events, [
                [["A"], {{"regex": "test", "priority": 25}}],
                [["B", "B1"], {{"regex": "test"}}]
            ]);
    RETURN = events;
    """
    try:
        bucket = datastore.create_bucket(
            bucket_id=bid, type="test", client="test", hostname="test", name="asd"
        )
        bucket.insert(
            Event(
                data={"label": "test"},
                timestamp=starttime,
                duration=timedelta(seconds=1),
            )
        )
        result = query(qname, example_query, starttime, endtime, datastore)
        assert len(result) == 1
        assert result[0].data["$category"] == ["A"]
    finally:
        datastore.delete_bucket(bid)


@pytest.mark.parametrize("datastore", param_datastore_objects())
def test_query2_flood_with_pulsetime(datastore):
    """Test that flood() accepts an optional pulsetime argument (fixes WorkReport query bug)."""
    bid = "test_flood_bucket"
    qname = "test_flood"
    starttime = iso8601.parse_date("1970")
    endtime = starttime + timedelta(hours=1)

    try:
        bucket = datastore.create_bucket(
            bucket_id=bid,
            type="test",
            client="test",
            hostname="test",
            name="flood_test",
        )
        # Two events with a 60-second gap — flood with pulsetime=300 should merge them
        bucket.insert(
            Event(
                data={"app": "Firefox"},
                timestamp=starttime,
                duration=timedelta(seconds=10),
            )
        )
        bucket.insert(
            Event(
                data={"app": "Firefox"},
                timestamp=starttime + timedelta(seconds=70),
                duration=timedelta(seconds=10),
            )
        )

        # flood with default pulsetime (5s) — gap is 60s, events should NOT merge
        result_default = query(
            qname,
            f'events = query_bucket("{bid}"); events = flood(events); RETURN = events;',
            starttime,
            endtime,
            datastore,
        )
        assert len(result_default) == 2

        # flood with pulsetime=300 — gap is 60s < 300s, events SHOULD merge
        result_pulsetime = query(
            qname,
            f'events = query_bucket("{bid}"); events = flood(events, 300); RETURN = events;',
            starttime,
            endtime,
            datastore,
        )
        assert len(result_pulsetime) == 1
    finally:
        datastore.delete_bucket(bid)
