"""
ClickHouseMetadataClient unit tests.

Pure logic tests for ColumnDetail and ColumnMetadata without external services.
"""

import pytest
from clickhouse_driver.errors import NetworkError, ServerException, SocketTimeoutError

from unified_query.connectors.clickhouse_metadata import (
    _LEGACY_COLUMNS_SQL,
    ClickHouseMetadataClient,
    ColumnDetail,
    ColumnMetadata,
    _boolean_value,
    _distributed_capability,
    _extract_table_comment,
    _is_internal_table,
    _is_not_found_failure,
    _is_unsupported_check_grant,
    _is_unsupported_show_columns,
    _key_tokens,
    _normalize_row,
    _order_column_rows,
    _required_check_grant_result,
)


def test_unsupported_check_grant_only_matches_legacy_syntax():
    assert _is_unsupported_check_grant(RuntimeError("Code: 62. Syntax error: failed at GRANT. Expected TABLE"))
    assert _is_unsupported_check_grant(ServerException(
        "Syntax error: failed at position 7 ('GRANT'): GRANT SELECT ON default.*. "
        "Expected one of: ALL TABLES, TABLE", code=62,
    ))
    for message in (
        "Code: 62. Syntax error: invalid expression", "Code: 497. Not enough privileges", "timeout",
        "Code: 62. Syntax error: failed at position 7 ('SELECT'): SELECT 1. Expected one of: ALL TABLES, TABLE",
        "Code: 497. Syntax error: failed at position 7 ('GRANT'): GRANT SELECT. Expected one of: ALL TABLES, TABLE",
        "Code: 62. Syntax error: failed at position 15 ('SELECT'): "
        "SELECT `syntax error: failed at position 7 ('GRANT'): expected one of: ALL TABLES, TABLE`. Expected IDENTIFIER",
        "Code: 62. Syntax error: failed at position 7 ('GRANT'): "
        "GRANT `expected one of: ALL TABLES, TABLE`. Expected one of: SELECT, USE",
    ):
        assert not _is_unsupported_check_grant(RuntimeError(message))


def test_legacy_fallback_does_not_hide_transport_or_permission_errors():
    from unified_query.metadata import ErrorClass, MetadataProviderError

    message = "Code: 62. Syntax error: COLUMNS. Expected TABLE; expected one of: DATABASES"
    for error in (TimeoutError(message), ConnectionError(message), MetadataProviderError(ErrorClass.PERMISSION, message)):
        assert not _is_unsupported_check_grant(error)
        assert not _is_unsupported_show_columns(error)
    nested = MetadataProviderError(ErrorClass.UNKNOWN, message)
    nested.__cause__ = ConnectionError("connection refused")
    assert not _is_unsupported_check_grant(nested)
    assert not _is_unsupported_show_columns(nested)


@pytest.mark.parametrize("name", ["timeout_events", "authentication_events"])
def test_structured_legacy_syntax_ignores_keywords_in_identifiers(name):
    from unified_query.metadata import ErrorClass, MetadataProviderError

    columns = ServerException(
        f"Syntax error: COLUMNS FROM `analytics`.`{name}`. Expected one of: DATABASES", code=62
    )
    grants = ServerException(f"Syntax error: GRANT SELECT ON `{name}`.*. Expected TABLE", code=62)
    assert _is_unsupported_show_columns(columns)
    assert _is_unsupported_check_grant(grants)
    newer_grants = ServerException(
        f"Syntax error: failed at position 7 ('GRANT'): GRANT SELECT ON `{name}`.*. "
        "Expected one of: ALL TABLES, TABLE", code=62,
    )
    assert _is_unsupported_check_grant(newer_grants)
    for outer in (TimeoutError("timeout"), ConnectionError("disconnected"), NetworkError("network"),
                  MetadataProviderError(ErrorClass.PERMISSION, "denied")):
        outer.__cause__ = newer_grants
        assert not _is_unsupported_check_grant(outer)


def test_structured_legacy_syntax_does_not_hide_outer_failures():
    from unified_query.metadata import ErrorClass, MetadataProviderError

    syntax = ServerException("Syntax error: COLUMNS FROM timeout_events. Expected one of: DATABASES", code=62)
    for outer in (TimeoutError("timeout"), ConnectionError("disconnected"), NetworkError("network"),
                  SocketTimeoutError("timeout"), MetadataProviderError(ErrorClass.PERMISSION, "denied")):
        outer.__cause__ = syntax
        assert not _is_unsupported_show_columns(outer)
    unrelated = ServerException("Syntax error: malformed expression in timeout_events", code=62)
    assert not _is_unsupported_show_columns(unrelated)


@pytest.mark.parametrize("version", ["23.3", "24.8"])
def test_legacy_check_grant_returns_unknown_privileges(monkeypatch, version):
    client = object.__new__(ClickHouseMetadataClient)

    def execute(sql, params=None):
        if sql == "SHOW DATABASES":
            return [{"name": "analytics"}]
        if sql == "SHOW CLUSTERS":
            return []
        if sql.startswith("CHECK GRANT"):
            if version == "24.8":
                raise ServerException(
                    "Syntax error: failed at position 7 ('GRANT'): GRANT SELECT. "
                    "Expected one of: ALL TABLES, TABLE", code=62,
                )
            raise RuntimeError("Code: 62. Syntax error: failed at GRANT. Expected TABLE")
        raise AssertionError(sql)

    monkeypatch.setattr(client, "_execute_query", execute)
    values = client._list_database_privileges()
    assert values == [{
        "name": "analytics",
        "can_select": None,
        "can_insert": None,
        "can_update": None,
        "can_delete": None,
        "can_create_table": None,
        "can_create_distributed_table": None,
    }]


def test_legacy_columns_use_server_key_flags(monkeypatch):
    client = object.__new__(ClickHouseMetadataClient)
    calls = []

    def execute(sql, params=None):
        calls.append((sql, params))
        if sql.startswith("SHOW FULL COLUMNS"):
            raise RuntimeError("Code: 62. Syntax error: COLUMNS. Expected one of: DATABASES, TABLES")
        if sql == _LEGACY_COLUMNS_SQL:
            return [{"field": "ts", "type": "DateTime", "null": 0, "key": "PRI SOR", "default": None,
                     "comment": "timestamp"}]
        if sql.startswith("DESCRIBE TABLE"):
            return [{"name": "ts"}]
        raise AssertionError(sql)

    monkeypatch.setattr(client, "_execute_query", execute)
    detail = client._list_column_details("analytics", "events")
    assert detail[0].name == "ts" and detail[0].is_primary_key and detail[0].comment == "timestamp"
    assert client.list_table_key_info("analytics", "events") == (["ts"], ["ts"])
    assert (_LEGACY_COLUMNS_SQL, ("analytics", "events")) in calls


def test_legacy_columns_reject_incomplete_response(monkeypatch):
    from unified_query.metadata.models import ErrorClass
    from unified_query.metadata.provider import MetadataProviderError

    client = object.__new__(ClickHouseMetadataClient)
    def execute(sql, params=None):
        if sql.startswith("SHOW FULL COLUMNS"):
            raise RuntimeError("Code: 62. Syntax error: COLUMNS. Expected one of: DATABASES")
        return [{"field": "ts"}]
    monkeypatch.setattr(client, "_execute_query", execute)
    with pytest.raises(MetadataProviderError) as captured:
        client.list_columns("analytics", "events")
    assert captured.value.error_class == ErrorClass.MAPPING


class TestColumnMetadata:
    """ColumnMetadata data class tests"""

    def test_basic(self):
        m = ColumnMetadata(name="id", data_type="UInt32", nullable=False, comment="\u4e3b\u952e")
        assert m.name == "id"
        assert m.data_type == "UInt32"
        assert m.nullable is False
        assert m.comment == "\u4e3b\u952e"

    def test_to_dict(self):
        m = ColumnMetadata(name="name", data_type="String", nullable=True)
        d = m.to_dict()
        assert d["name"] == "name"
        assert d["dataType"] == "String"
        assert d["nullable"] is True
        assert d["comment"] == ""

    def test_repr(self):
        m = ColumnMetadata(name="age", data_type="Int32")
        assert "age" in repr(m)
        assert "Int32" in repr(m)


class TestColumnDetail:
    """ColumnDetail data class tests matching the Scala case class"""

    def test_basic(self):
        d = ColumnDetail(
            name="id",
            column_type="UInt32",
            nullable=False,
            is_primary_key=True,
            default_value="",
            comment="\u4e3b\u952eID",
        )
        assert d.name == "id"
        assert d.column_type == "UInt32"
        assert d.nullable is False
        assert d.is_primary_key is True
        assert d.default_value == ""
        assert d.comment == "\u4e3b\u952eID"
        assert d.index_tags == []
        assert d.date_format is None

    def test_defaults(self):
        d = ColumnDetail(name="x", column_type="String")
        assert d.nullable is False
        assert d.is_primary_key is False
        assert d.default_value == ""
        assert d.comment == ""
        assert d.index_tags == []

    def test_index_tags_default_is_empty_list(self):
        d = ColumnDetail(name="x", column_type="UInt32")
        assert d.index_tags == []

    def test_index_tags_explicit(self):
        d = ColumnDetail(name="pk_col", column_type="UInt64", index_tags=["PK", "SK"])
        assert d.index_tags == ["PK", "SK"]

    def test_index_tags_none_becomes_empty(self):
        d = ColumnDetail(name="x", column_type="String", index_tags=None)
        assert d.index_tags == []

    def test_to_dict_basic(self):
        d = ColumnDetail(name="id", column_type="UInt32", is_primary_key=True)
        result = d.to_dict()
        assert result["name"] == "id"
        assert result["type"] == "UInt32"
        assert result["isPrimaryKey"] is True
        assert result["defaultValue"] == ""
        assert result["indexTags"] == []
        assert result["dateFormat"] is None

    def test_to_dict_with_tags(self):
        d = ColumnDetail(
            name="event_date",
            column_type="Date",
            index_tags=["PK"],
            date_format="yyyy-MM-dd",
        )
        result = d.to_dict()
        assert result["indexTags"] == ["PK"]
        assert result["dateFormat"] == "yyyy-MM-dd"

    def test_to_dict_json_key_is_type_not_column_type(self):
        """Serialize the type field as JSON key "type" for compatibility"""
        d = ColumnDetail(name="x", column_type="Nullable(String)")
        assert d.to_dict()["type"] == "Nullable(String)"

    def test_type_builtin_not_shadowed(self):
        """ColumnDetail does not shadow Python's built-in type()"""
        d = ColumnDetail(name="x", column_type="Int32")
        assert type(d) is ColumnDetail  # type() still works

    def test_repr(self):
        d = ColumnDetail(name="pk", column_type="UInt64", is_primary_key=True)
        r = repr(d)
        assert "pk" in r
        assert "UInt64" in r
        assert "True" in r


@pytest.mark.parametrize(
    ("ddl", "expected"),
    [
        ("CREATE TABLE t (x String COMMENT 'column') ENGINE=MergeTree ORDER BY x", None),
        ("CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENT 'table'", "table"),
        ("CREATE TABLE t (x String) ENGINE=URL('https://host/COMMENT/value') COMMENT 'real'", "real"),
        ("CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x TTL x + INTERVAL 1 DAY COMMENT 'ttl'", "ttl"),
        ("CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x /* COMMENT 'fake' */ COMMENT 'real'", "real"),
        ("CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x -- COMMENT 'fake'\nCOMMENT 'real'", "real"),
        ("CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENT 'it''s real' SETTINGS x=1", "it's real"),
        ("CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENT 'a\\'b'", "a'b"),
        ("CREATE TABLE t (x String) ENGINE=OLAP DUPLICATE KEY(x) COMMENT '\u4e1a\u52a1 '\u8868' \u6ce8\u91ca' PROPERTIES ('replication_num'='1')", "\u4e1a\u52a1 '\u8868' \u6ce8\u91ca"),
        (
            "CREATE TABLE t (x String) ENGINE=OLAP DUPLICATE KEY(x) COMMENT 'Daily events'\n"
            "AUTO PARTITION BY RANGE (date_trunc(x, 'day'))\n(\n)\n"
            "DISTRIBUTED BY HASH(x) BUCKETS 1",
            "Daily events",
        ),
        ("CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENTED 'not a token'", None),
    ],
)
def test_table_comment_lexer_only_returns_the_last_top_level_comment(ddl, expected):
    assert _extract_table_comment(ddl) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("", set()),
        ("PRI SOR", {"PRI", "SOR"}),
        ("PRI, SOR", {"PRI", "SOR"}),
        ("  pri,unknown  ", {"PRI", "UNKNOWN"}),
    ],
)
def test_show_column_key_tokens_are_exact(value, expected):
    assert _key_tokens(value) == expected


def test_show_result_column_names_are_normalized_only_at_metadata_boundary():
    assert _normalize_row({"Field": "id", "TYPE": "UInt64", "Null": "NO"}) == {
        "field": "id",
        "type": "UInt64",
        "null": "NO",
    }


def test_show_internal_tables_are_excluded_and_describe_restores_column_order():
    assert _is_internal_table(".inner.events_mv")
    assert _is_internal_table(".inner_id.3b199389-b21f-4e72-ad7b-dc473e99fcbe")
    assert not _is_internal_table("events_mv")
    rows = [{"field": name} for name in ("id", "payload", "status", "tags")]
    assert [row["field"] for row in _order_column_rows(rows, ("id", "status", "tags", "payload"))] == [
        "id",
        "status",
        "tags",
        "payload",
    ]


@pytest.mark.parametrize("message", ["Database analytics does not exist", "Database analytics doesn't exist"])
def test_clickhouse_not_found_message_variants_are_recognized(message):
    assert _is_not_found_failure(RuntimeError(message))


@pytest.mark.parametrize(("value", "expected"), [("YES", True), ("1", True), ("NO", False), (None, False)])
def test_show_nullable_values_are_normalized(value, expected):
    assert _boolean_value(value) is expected


@pytest.mark.parametrize(
    ("can_create", "clusters", "engine_grant", "remote_grant", "expected"),
    [
        (False, None, None, None, False),
        (True, False, True, True, False),
        (True, True, True, False, False),
        (True, True, True, True, True),
        (True, True, False, True, None),
        (True, None, True, True, None),
    ],
)
def test_distributed_capability_preserves_false_true_and_unknown(
    can_create, clusters, engine_grant, remote_grant, expected
):
    assert _distributed_capability(can_create, clusters, engine_grant, remote_grant) is expected


def test_show_permission_errors_are_not_downgraded_to_empty_metadata(monkeypatch):
    client = object.__new__(ClickHouseMetadataClient)

    def denied(*_args, **_kwargs):
        raise RuntimeError("ACCESS_DENIED: not enough privileges")

    monkeypatch.setattr(client, "_execute_query", denied)
    with pytest.raises(RuntimeError, match="ACCESS_DENIED"):
        client.list_columns("analytics", "events")
    with pytest.raises(RuntimeError, match="ACCESS_DENIED"):
        client.list_tables("analytics")


def test_clickhouse_metadata_uses_show_statements_and_maps_columns(monkeypatch):
    client = object.__new__(ClickHouseMetadataClient)
    calls = []

    def execute(sql, params=None):
        calls.append((sql, params))
        if sql == "SHOW DATABASES":
            return [{"name": "system"}, {"name": "analytics"}]
        if sql == "SHOW TABLES FROM `analytics`":
            return [{"name": ".inner_id.hidden"}, {"name": "events"}]
        if sql == "SHOW CREATE TABLE `analytics`.`events`":
            return [{"statement": "CREATE TABLE events (id UInt64) ENGINE=MergeTree ORDER BY id COMMENT 'stream'"}]
        if sql == "SHOW FULL COLUMNS FROM `analytics`.`events`":
            return [
                {
                    "field": "id",
                    "type": "UInt64",
                    "null": "NO",
                    "key": "PRI, SOR",
                    "default": None,
                    "comment": "identifier",
                }
            ]
        if sql == "DESCRIBE TABLE `analytics`.`events`":
            return [{"name": "id"}]
        raise AssertionError(sql)

    monkeypatch.setattr(client, "_execute_query", execute)

    assert client.list_databases() == ["analytics"]
    assert client.list_tables("analytics") == ["events"]
    assert client.list_table_comments("analytics") == {"events": "stream"}
    assert client.list_columns("analytics", "events")[0].nullable is False
    assert client.list_table_key_info("analytics", "events") == (["id"], ["id"])
    detail = client._list_column_details("analytics", "events")[0]
    assert detail.is_primary_key is True
    assert detail.index_tags == ["PK", "SK"]
    assert all("system." not in sql.lower() for sql, _ in calls)


def test_clickhouse_database_privileges_are_database_wide_and_three_state(monkeypatch):
    client = object.__new__(ClickHouseMetadataClient)
    calls = []
    monkeypatch.setattr(client, "list_databases", lambda: ["analytics"])

    def execute(sql, params=None):
        calls.append(sql)
        if sql == "SHOW CLUSTERS":
            return [{"cluster": "test"}]
        if sql == "CHECK GRANT TABLE ENGINE ON Distributed":
            return [{"result": 0}]
        if sql == "CHECK GRANT REMOTE ON *.*":
            return [{"result": 1}]
        return [{"result": 1 if "SELECT" in sql or "CREATE TABLE" in sql else 0}]

    monkeypatch.setattr(client, "_execute_query", execute)
    result = client._list_database_privileges()[0]

    assert result == {
        "name": "analytics",
        "can_select": True,
        "can_insert": False,
        "can_update": False,
        "can_delete": False,
        "can_create_table": True,
        "can_create_distributed_table": None,
    }
    assert len(calls) == 8
    assert calls[2] == "CHECK GRANT REMOTE ON *.*"
    assert all("`analytics`.*" in sql for sql in calls[3:])


@pytest.mark.parametrize("rows", [[], [{}], [{"result": None}]])
def test_empty_check_grant_result_is_not_interpreted_as_denied(monkeypatch, rows):
    client = object.__new__(ClickHouseMetadataClient)
    monkeypatch.setattr(client, "_execute_query", lambda _sql: rows)

    with pytest.raises(RuntimeError, match="CHECK GRANT returned no result row"):
        client._check_grant("CHECK GRANT SELECT ON `analytics`.*")
    with pytest.raises(RuntimeError, match="CHECK GRANT returned no result row"):
        client._optional_boolean("CHECK GRANT TABLE ENGINE ON Distributed", _required_check_grant_result)


def test_invalid_check_grant_result_is_not_interpreted_as_denied(monkeypatch):
    client = object.__new__(ClickHouseMetadataClient)
    monkeypatch.setattr(client, "_execute_query", lambda _sql: [{"result": 2}])

    with pytest.raises(RuntimeError, match="CHECK GRANT returned an invalid result value"):
        client._check_grant("CHECK GRANT SELECT ON `analytics`.*")


def test_show_identifiers_reject_injection_before_execution(monkeypatch):
    client = object.__new__(ClickHouseMetadataClient)
    monkeypatch.setattr(client, "_execute_query", lambda *_args, **_kwargs: pytest.fail("query executed"))

    with pytest.raises(ValueError):
        client.list_tables("analytics; DROP TABLE users")
