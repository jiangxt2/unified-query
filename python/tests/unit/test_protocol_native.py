"""
Native TCP protocol unit tests.

Covers ProtocolHandler native queries, updates, and batch insertion; pool selection;
unknown protocol errors; and QueryIterator native streaming.
"""

from unittest.mock import MagicMock, patch

import pytest

from unified_query.connectors.protocol_handler import ProtocolHandler
from unified_query.core.config import ClickHouseConfig
from unified_query.core.connection_pools import ConnectionPools

# ------------------------------------------------------------------
#  ProtocolHandler native branch
# ------------------------------------------------------------------


class _FakeNativeClient:
    """Simulate clickhouse_driver.Client query/insert behavior, including session USE."""

    def __init__(self, rows=None, columns=None, execute_return=None):
        self.connection = MagicMock()
        self.connection.database = "default"
        self.rows = rows or [("a", 1), ("b", 2)]
        self.columns = columns or [("name", "String"), ("value", "Int32")]
        self.executed = []
        self.database = "default"
        self.execute_return = execute_return

    def execute(self, sql, params=None, with_column_types=False):
        self.executed.append((sql, params))
        if sql.startswith("USE "):
            self.database = sql[4:].strip()
            self.connection.database = self.database
            return []
        if with_column_types:
            return self.rows, self.columns
        # Simulate the driver: INSERT data returns a row count, queries return rows.
        return self.execute_return if self.execute_return is not None else self.rows


class TestNativeQuery:
    """Native query branch."""

    def test_execute_query_native(self):
        """Return rows and columns, switching databases with USE."""
        client = _FakeNativeClient()
        rows, columns, _ = ProtocolHandler.execute_query(client, "SELECT * FROM t", database="db1", is_native=True)
        assert columns == ["name", "value"]
        assert rows == [{"name": "a", "value": 1}, {"name": "b", "value": 2}]
        # Execute USE and restore the original database after the operation.
        assert client.executed[0] == ("USE db1", None)
        assert client.executed[-1] == ("USE default", None)
        assert client.database == "default"

    def test_execute_query_rejects_insert(self):
        """execute_query must not treat INSERT data as a row query."""
        client = _FakeNativeClient(execute_return=1)
        with pytest.raises(ValueError, match="execute_query.*INSERT"):
            ProtocolHandler.execute_query(client, "INSERT INTO t VALUES", params=[[1]], is_native=True)
        assert client.executed == []

    def test_execute_query_native_without_database(self):
        """Do not issue USE when database is unspecified."""
        client = _FakeNativeClient()
        ProtocolHandler.execute_query(client, "SELECT 1", is_native=True)
        assert client.executed[0] == ("SELECT 1", None)
        assert client.database == "default"

    def test_execute_update_native(self):
        """DML/DDL returns zero affected rows without an integer result."""
        client = _FakeNativeClient(rows=[])
        affected, _ = ProtocolHandler.execute_update(
            client, "ALTER TABLE t ADD COLUMN c Int32", database="db1", is_native=True
        )
        assert affected == 0
        assert client.executed[0][0] == "USE db1"
        assert client.executed[1][0] == "ALTER TABLE t ADD COLUMN c Int32"

    def test_execute_update_native_insert_returns_count(self):
        """Use the driver row count for INSERT data."""
        client = _FakeNativeClient(execute_return=5)
        affected, _ = ProtocolHandler.execute_update(
            client, "INSERT INTO t VALUES", params=[[1], [2], [3]], is_native=True
        )
        assert affected == 5

    def test_insert_batch_native(self):
        """Batch insertion uses USE once and one native execute per batch."""
        client = _FakeNativeClient()
        data = iter([[1, "a"], [2, "b"], [3, "c"], [4, "d"], [5, "e"]])
        inserted, _ = ProtocolHandler.insert_batch(
            client, "db1", "t1", ["id", "name"], data, batch_size=2, is_native=True
        )
        assert inserted == 5
        # USE plus 5 rows at batch size 2 yields 3 insert calls.
        use_calls = [c for c in client.executed if c[0].startswith("USE ")]
        insert_calls = [c for c in client.executed if not c[0].startswith("USE ")]
        assert len(use_calls) == 2
        assert use_calls[-1][0] == "USE default"
        assert len(insert_calls) == 3
        for sql, batch in insert_calls:
            assert "INSERT INTO db1.t1 (id, name) VALUES" in sql
            assert len(batch) <= 2
        # All rows were sent.
        all_rows = [row for _, batch in insert_calls for row in batch]
        assert len(all_rows) == 5

    def test_native_takes_precedence_over_http(self):
        """is_native takes precedence over is_http."""
        client = _FakeNativeClient()
        ProtocolHandler.execute_query(client, "SELECT 1", is_http=True, is_native=True)
        assert client.executed[0][0] == "SELECT 1"


# ------------------------------------------------------------------
#  ConnectionPools protocol-to-pool selection
# ------------------------------------------------------------------


class TestPoolSelection:
    """ConnectionPools creates a pool for the selected protocol."""

    def _pools(self, protocol: str, host: str = "10.0.0.1", port: int = 9000):
        pools = ConnectionPools()
        config = ClickHouseConfig(host=host, port=port, database="db1", protocol=protocol)
        return pools, config

    def test_http_protocol_creates_http_pool(self):
        pools, config = self._pools("http", port=8123)
        with patch("unified_query.core.connection_pools.ClickHouseHttpPool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()

    def test_clickhouse_alias_creates_http_pool(self):
        pools, config = self._pools("clickhouse", port=8123)
        with patch("unified_query.core.connection_pools.ClickHouseHttpPool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()

    def test_mysql_protocol_creates_mysql_pool(self):
        pools, config = self._pools("mysql", port=9004)
        with patch("unified_query.core.connection_pools.MySQLProtocolPool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()
            assert mock_pool.call_args.kwargs["restore_database_on_return"] is True

    def test_native_protocol_creates_native_pool(self):
        pools, config = self._pools("native", port=9000)
        with patch("unified_query.core.connection_pools.ClickHouseNativePool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()

    def test_tcp_alias_creates_native_pool(self):
        pools, config = self._pools("tcp", port=9000)
        with patch("unified_query.core.connection_pools.ClickHouseNativePool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()

    def test_unknown_protocol_raises_value_error(self):
        pools, config = self._pools("https", port=8443)
        with pytest.raises(ValueError, match="Unsupported ClickHouse protocol"):
            pools._create_clickhouse_pool(config)

    def test_unknown_protocol_fails_fast_at_config(self):
        """Unknown protocols fail when is_http_protocol is accessed."""
        config = ClickHouseConfig(host="h", port=1, protocol="grpc")
        with pytest.raises(ValueError, match="Unsupported ClickHouse protocol"):
            _ = config.is_http_protocol


# ------------------------------------------------------------------
#  QueryIterator native streaming
# ------------------------------------------------------------------


class TestNativeQueryIterator:
    """QueryIterator native streaming branch."""

    def _make_iterator(self):
        from unified_query.connectors.base import _QueryIterator

        connector = MagicMock()
        connector._is_http = False
        connector._is_native = True
        connector._build_event_base = MagicMock(return_value=MagicMock())
        connector._fire_event = MagicMock()

        client = _FakeNativeClient()
        client.execute_iter = MagicMock(
            return_value=iter(
                [
                    [("name", "String"), ("value", "Int32")],  # First with_column_types element
                    ("a", 1),
                    ("b", 2),
                ]
            )
        )

        it = _QueryIterator(connector, "SELECT * FROM t", database=None, params=None, fetch_size=100)
        it.conn = client
        # Provide native _start() output and test __next__ directly.
        it._stream = client.execute_iter.return_value
        next(it._stream)  # Simulate _start consuming the column metadata.
        it._columns = ["name", "value"]
        it._started = True
        return it, connector

    def test_start_initializes_native_stream(self):
        """Extract column names from the first execute_iter item in native _start()."""
        from unified_query.connectors.base import _QueryIterator

        connector = MagicMock()
        connector._is_http = False
        connector._is_native = True
        connector._build_event_base = MagicMock(return_value=MagicMock())
        connector._fire_event = MagicMock()

        client = _FakeNativeClient()
        client.execute_iter = MagicMock(
            return_value=iter(
                [
                    [("name", "String"), ("value", "Int32")],  # First with_column_types element
                    ("a", 1),
                    ("b", 2),
                ]
            )
        )
        connector.get_connection.return_value = client

        it = _QueryIterator(connector, "SELECT * FROM t", database="db1", params=None, fetch_size=100)
        rows = list(it)
        assert rows == [{"name": "a", "value": 1}, {"name": "b", "value": 2}]
        client.execute_iter.assert_called_once_with("SELECT * FROM t", params=None, with_column_types=True)
        connector.return_connection.assert_called_once()

    def test_stream_rows_with_columns(self):
        """Convert native streaming rows to dicts after the first metadata item."""
        it, _ = self._make_iterator()
        rows = list(it)
        assert rows == [{"name": "a", "value": 1}, {"name": "b", "value": 2}]

    def test_connection_returned_on_close(self):
        """Return the connection when iteration ends."""
        it, connector = self._make_iterator()
        list(it)
        connector.return_connection.assert_called_once()


# ------------------------------------------------------------------
#  _native_bind_params adaptation
# ------------------------------------------------------------------


class TestNativeBindParams:
    """Pass dicts and row lists through; convert scalar list/tuple to named parameters."""

    def test_dict_params_unchanged(self):
        """Pass named dict parameters through."""
        sql, params = ProtocolHandler._native_bind_params("SELECT * FROM t WHERE id = %(id)s", {"id": 1})
        assert sql == "SELECT * FROM t WHERE id = %(id)s"
        assert params == {"id": 1}

    def test_dict_named_params_reject_literal_percent(self):
        """Reject literal percent signs on the dict path when the driver would corrupt them."""
        with pytest.raises(ValueError, match="literal"):
            ProtocolHandler._native_bind_params("SELECT '100%' AS literal, id = %(id)s", {"id": 1})

    def test_escaped_percent_is_supported(self):
        """Python %-formatting %% escapes can coexist with bound parameters."""
        sql, params = ProtocolHandler._native_bind_params("SELECT '%%abc%%' AS pattern, id = %s", (1,))
        assert sql == "SELECT '%%abc%%' AS pattern, id = %(p0)s"
        assert params == {"p0": 1}

    def test_dict_params_reject_positional_placeholder(self):
        """Dict parameters must not use positional %s placeholders."""
        with pytest.raises(ValueError, match="named placeholders"):
            ProtocolHandler._native_bind_params("SELECT id = %s", {"id": 1})

    def test_none_params_unchanged(self):
        sql, params = ProtocolHandler._native_bind_params("SELECT 1", None)
        assert sql == "SELECT 1" and params is None

    def test_insert_rows_unchanged(self):
        """Pass INSERT row lists through to the driver batch path."""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t VALUES", [[1, "a"], [2, "b"]])
        assert sql == "INSERT INTO t VALUES"
        assert params == [[1, "a"], [2, "b"]]

    def test_scalar_tuple_converted(self):
        """Convert scalar tuple positional parameters to named parameters."""
        sql, params = ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s AND b = %s", ("x", 5))
        assert sql == "SELECT * FROM t WHERE a = %(p0)s AND b = %(p1)s"
        assert params == {"p0": "x", "p1": 5}

    def test_scalar_list_converted(self):
        sql, params = ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s", ["x"])
        assert sql == "SELECT * FROM t WHERE a = %(p0)s"
        assert params == {"p0": "x"}

    def test_empty_rows_list_unchanged(self):
        """Treat an empty list as INSERT data, matching driver semantics."""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t VALUES", [])
        assert sql == "INSERT INTO t VALUES"
        assert params == []

    def test_execute_query_scalar_tuple(self):
        """execute_query accepts positional tuple parameters over native TCP."""
        client = _FakeNativeClient()
        ProtocolHandler.execute_query(client, "SELECT * FROM t WHERE a = %s", params=("x",), is_native=True)
        sql, params = client.executed[-1]
        assert "= %(p0)s" in sql
        assert params == {"p0": "x"}


# ------------------------------------------------------------------
#  _native_bind_params boundaries: literals, comments, counts, and dispatch
# ------------------------------------------------------------------


class TestNativeBindParamsEdge:
    """Reject literal/comment percent signs, validate counts, and dispatch INSERT semantics."""

    def test_string_literal_percent_raises(self):
        """Reject %s inside string literals to avoid driver substitution with dict repr."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT '%s' AS literal, id = %s", ("x",))

    def test_double_quoted_percent_raises(self):
        """Reject percent signs inside double quotes."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params('SELECT "%s" AS id FROM t WHERE a = %s', (1,))

    def test_backtick_percent_raises(self):
        """Reject percent signs inside backtick identifiers."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT `%s` FROM t WHERE a = %s", (1,))

    def test_line_comment_percent_raises(self):
        """Reject percent signs inside -- line comments."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT * FROM t -- filter %s\nWHERE a = %s", (1,))

    def test_block_comment_percent_raises(self):
        """Reject percent signs inside /* */ block comments."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT * FROM t /* keep %s */ WHERE a = %s", (1,))

    def test_escaped_quote_literal_percent_raises(self):
        """Reject percent signs inside escaped quote literals."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT 'it\\'s %s ok', a = %s", (1,))
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT 'a''%s''b', a = %s", (1,))

    def test_like_wildcard_raises(self):
        """Reject LIKE wildcard percent signs with parameters because driver formatting cannot handle them."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT * FROM t WHERE name LIKE 'a%' AND id = %s", (1,))

    def test_modulo_operator_raises(self):
        """Reject modulo percent signs with query parameters."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT 100 % 3, a = %s", (1,))

    def test_placeholder_count_mismatch_raises(self):
        """Raise ValueError for placeholder and parameter count mismatches."""
        with pytest.raises(ValueError, match="parameter count mismatch"):
            ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s AND b = %s", (1,))
        with pytest.raises(ValueError, match="parameter count mismatch"):
            ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s", (1, 2))
        with pytest.raises(ValueError, match="parameter count mismatch"):
            ProtocolHandler._native_bind_params("SELECT * FROM t", (1,))

    def test_nested_list_query_param_converted(self):
        """Convert nested list/tuple query parameters to named parameters, not INSERT data."""
        sql, params = ProtocolHandler._native_bind_params("SELECT * FROM t WHERE x IN (%s)", ([1, 2],))
        assert sql == "SELECT * FROM t WHERE x IN (%(p0)s)"
        assert params == {"p0": [1, 2]}

    def test_insert_dict_rows_unchanged(self):
        """Pass INSERT dict rows through to the driver data path."""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES", [{"a": 1}, {"a": 2}])
        assert sql == "INSERT INTO t (a) VALUES"
        assert params == [{"a": 1}, {"a": 2}]

    @pytest.mark.parametrize(
        "sql",
        [
            "insert into t (a, b) values",
            "-- leading comment\nINSERT INTO t (a, b) VALUES",
            "/* leading comment */ INSERT INTO t (a, b) VALUES",
        ],
    )
    def test_insert_detection_is_case_insensitive_and_comment_aware(self, sql):
        """Preserve INSERT dispatch across case changes and leading comments."""
        bound_sql, bound_params = ProtocolHandler._native_bind_params(sql, [[1, "a"]])
        assert bound_sql == sql
        assert bound_params == [[1, "a"]]

    def test_insert_scalar_tuple_is_wrapped_as_one_row(self):
        """Wrap a scalar tuple as one row, matching MySQL semantics."""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a, b) VALUES", (1, "a"))
        assert sql == "INSERT INTO t (a, b) VALUES"
        assert params == [(1, "a")]

    def test_insert_scalar_tuple_converted(self):
        """INSERT with VALUES (%s) and a scalar tuple uses single-row binding
        matching MySQL cursor.execute; the driver data path cannot parse %s."""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES (%s)", (1,))
        assert sql == "INSERT INTO t (a) VALUES (%(p0)s)"
        assert params == {"p0": 1}

    def test_insert_data_with_literal_percent_unchanged(self):
        """Pass comment percent signs through on the INSERT data path without placeholders
        because the driver does not format SQL on that path."""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES -- 100% off\n", [[1]])
        assert sql == "INSERT INTO t (a) VALUES -- 100% off\n"
        assert params == [[1]]

    def test_insert_placeholder_with_literal_percent_raises(self):
        """Reject INSERT parameters mixed with literal percent signs that driver formatting would corrupt."""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES ('100%', %s)", (1,))

    def test_insert_generator_unchanged(self):
        """Pass INSERT generator data through."""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES", (r for r in [(1,), (2,)]))
        assert sql == "INSERT INTO t (a) VALUES"
        assert params is not None

    def test_select_generator_raises(self):
        """Reject generators for non-INSERT queries with TypeError."""
        with pytest.raises(TypeError, match="generator"):
            ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s", (r for r in [1]))

    def test_replace_prefix_unchanged(self):
        """Treat REPLACE as a data statement."""
        sql, params = ProtocolHandler._native_bind_params("REPLACE INTO t (a) VALUES", [[1], [2]])
        assert sql == "REPLACE INTO t (a) VALUES"
        assert params == [[1], [2]]

    def test_insert_leading_whitespace_matched(self):
        """Leading whitespace does not affect INSERT detection."""
        sql, params = ProtocolHandler._native_bind_params("\n  INSERT INTO t (a) VALUES", [[1]])
        assert sql == "\n  INSERT INTO t (a) VALUES"
        assert params == [[1]]

    def test_insert_word_boundary(self):
        """Do not mistake words such as INSERTABLE for INSERT."""
        sql, params = ProtocolHandler._native_bind_params("INSERTABLE %s", ("x",))
        assert sql == "INSERTABLE %(p0)s"
        assert params == {"p0": "x"}


# ------------------------------------------------------------------
#  ClickHouseMetadataClient native parameter interpolation
# ------------------------------------------------------------------


class TestMetadataNative:
    """Convert native metadata query tuple parameters to named parameters."""

    def _make_client(self):
        from unified_query.connectors.clickhouse_metadata import ClickHouseMetadataClient

        client = ClickHouseMetadataClient.__new__(ClickHouseMetadataClient)
        client._is_http = False
        client._is_native = True
        client._pool = MagicMock()
        fake = _FakeNativeClient()
        client._get_connection = lambda: fake
        return client, fake

    def test_list_tables_sql_uses_named_params(self):
        """Convert %s to driver-supported named parameters without Python interpolation."""
        client, fake = self._make_client()
        rows = client._execute_query(
            "SELECT name FROM system.tables WHERE database = %s AND is_temporary = 0", ("test",)
        )
        assert rows == [{"name": "a", "value": 1}, {"name": "b", "value": 2}]
        sql, params = fake.executed[0]
        assert params == {"p0": "test"}
        assert "database = %(p0)s" in sql

    def test_multi_param_binding(self):
        """Convert every %s placeholder."""
        client, fake = self._make_client()
        client._execute_query("SELECT name FROM system.columns WHERE database = %s AND table = %s", ("db1", "t1"))
        sql, params = fake.executed[0]
        assert "database = %(p0)s" in sql and "table = %(p1)s" in sql
        assert params == {"p0": "db1", "p1": "t1"}

    def test_invalid_param_rejected(self):
        """Reject invalid parameters containing SQL metacharacters."""
        client, _ = self._make_client()
        with pytest.raises(ValueError, match="Invalid metadata parameter"):
            client._execute_query("SELECT name FROM system.tables WHERE database = %s", ("test'; DROP TABLE x; --",))


# ------------------------------------------------------------------
#  Config protocol recognition
# ------------------------------------------------------------------


class TestProtocolRecognition:
    """ClickHouseConfig protocol allowlist."""

    @pytest.mark.parametrize(
        "protocol,is_http,is_mysql,is_native",
        [
            ("http", True, False, False),
            ("clickhouse", True, False, False),
            ("HTTP", True, False, False),  # Case-insensitive
            ("mysql", False, True, False),
            ("native", False, False, True),
            ("tcp", False, False, True),
        ],
    )
    def test_protocol_flags(self, protocol, is_http, is_mysql, is_native):
        config = ClickHouseConfig(host="h", port=1, protocol=protocol)
        assert config.is_http_protocol is is_http
        assert config.is_mysql_protocol is is_mysql
        assert config.is_native_protocol is is_native
