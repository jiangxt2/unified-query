"""
Query observability unit tests.

Mocked tests for event models, SQL redaction, and listener registration and dispatch.
"""
import json
import logging
from unittest.mock import MagicMock, patch

import pytest

from tests.unit.test_utils import CaptureListener, FailingListener
from unified_query.connectors.base import BaseConnector
from unified_query.core.connection_pools import ConnectionPools, EngineType
from unified_query.core.events import (
    LoggingListener,
    QueryEvent,
    QueryEventListener,
    _compute_sql_hash,
    _event_to_dict,
    _gen_query_id,
    sanitize_sql_preview,
)

# ==================== QueryEvent ====================

class TestQueryEvent:
    """QueryEvent fields and defaults."""

    def test_create_before_event(self):
        e = QueryEvent(
            type="before", query_id="abc12345", engine="clickhouse",
            host="10.0.0.1", port=8123, database="test",
            sql_hash="a1b2c3d4e5f6a7b8", sql_preview="SELECT 1",
        )
        assert e.type == "before"
        assert e.query_id == "abc12345"
        assert e.engine == "clickhouse"
        assert e.host == "10.0.0.1"
        assert e.port == 8123
        assert e.database == "test"
        assert e.sql_hash == "a1b2c3d4e5f6a7b8"
        assert e.sql_preview == "SELECT 1"
        assert e.timestamp > 0
        assert e.duration_ms is None
        assert e.wait_ms is None
        assert e.success is None
        assert e.row_count is None
        assert e.error_type is None
        assert e.retry_count == 0

    def test_create_after_event_success(self):
        e = QueryEvent(
            type="after", query_id="abc12345", engine="doris",
            host="10.0.0.2", port=9030, database="mydb",
            sql_hash="bbbb", sql_preview="INSERT ...",
            duration_ms=45.6, wait_ms=1.2, success=True, row_count=100,
        )
        assert e.type == "after"
        assert e.duration_ms == 45.6
        assert e.wait_ms == 1.2
        assert e.success is True
        assert e.row_count == 100
        assert e.error_type is None

    def test_create_after_event_failure(self):
        e = QueryEvent(
            type="after", query_id="xyz", engine="clickhouse",
            host="10.0.0.1", port=8123, database="db",
            sql_hash="cc", sql_preview="bad SQL",
            duration_ms=0, wait_ms=5, success=False, error_type="DBException",
        )
        assert e.success is False
        assert e.error_type == "DBException"
        assert e.row_count is None

    def test_retry_count_default_zero(self):
        e = QueryEvent(
            type="after", query_id="q", engine="c", host="h", port=1,
            database="d", sql_hash="h", sql_preview="s",
        )
        assert e.retry_count == 0

    def test_retry_count_custom(self):
        e = QueryEvent(
            type="after", query_id="q", engine="c", host="h", port=1,
            database="d", sql_hash="h", sql_preview="s",
            retry_count=3,
        )
        assert e.retry_count == 3


# ==================== SQL redaction ====================

class TestSanitizeSqlPreview:
    """SQL string/number redaction and truncation."""

    def test_replace_string_literals(self):
        result = sanitize_sql_preview("SELECT * FROM t WHERE name='Alice'")
        assert "'Alice'" not in result
        assert "?" in result
        assert "name=" in result

    def test_replace_numbers(self):
        result = sanitize_sql_preview("SELECT * FROM t WHERE age > 25")
        assert "25" not in result
        assert "?" in result

    def test_replace_both(self):
        result = sanitize_sql_preview("SELECT * FROM t WHERE name='Alice' AND age=25")
        assert "'Alice'" not in result
        assert "25" not in result
        assert result.count("?") == 2

    def test_identifier_digits_preserved(self):
        """Do not replace digits inside identifiers such as utf8mb4 and col_1."""
        result = sanitize_sql_preview("SELECT col_1 FROM t WHERE charset=utf8mb4")
        assert "col_1" in result
        assert "utf8mb4" in result

    def test_truncation_long_sql(self):
        long_sql = "SELECT " + ", ".join(f"col{i}" for i in range(50)) + " FROM big_table"
        result = sanitize_sql_preview(long_sql, max_length=50)
        assert len(result) == 53  # 50 chars + "..."
        assert result.endswith("...")

    def test_no_truncation_short_sql(self):
        short = "SELECT * FROM t"
        result = sanitize_sql_preview(short, max_length=200)
        assert result == short

    def test_edge_case_empty_sql(self):
        result = sanitize_sql_preview("", max_length=200)
        assert result == ""

    def test_edge_case_only_numbers(self):
        result = sanitize_sql_preview("123 456")
        assert "?" in result
        assert result == "? ?"

    def test_edge_case_sql_with_newlines(self):
        result = sanitize_sql_preview("SELECT *\nFROM t\nWHERE x = 'hello'\nAND y = 99")
        assert "'hello'" not in result
        assert "99" not in result
        assert "\n" in result  # Preserve newlines.


# ==================== SQL Hash ====================

class TestSqlHash:
    """SQL hash uses the first 16 SHA-256 hex digits."""

    def test_same_sql_same_hash(self):
        h1 = _compute_sql_hash("SELECT 1")
        h2 = _compute_sql_hash("SELECT 1")
        assert h1 == h2

    def test_different_sql_different_hash(self):
        h1 = _compute_sql_hash("SELECT 1")
        h2 = _compute_sql_hash("SELECT 2")
        assert h1 != h2

    def test_hash_length(self):
        h = _compute_sql_hash("SELECT * FROM t")
        assert len(h) == 16

    def test_hash_is_hex(self):
        h = _compute_sql_hash("test")
        assert all(c in "0123456789abcdef" for c in h)

    def test_hash_case_sensitive(self):
        """SQL case changes produce different hashes."""
        h1 = _compute_sql_hash("SELECT 1")
        h2 = _compute_sql_hash("select 1")
        assert h1 != h2

    def test_hash_empty_string(self):
        h = _compute_sql_hash("")
        assert len(h) == 16


# ==================== Query ID ====================

class TestQueryId:
    """Query ID uses the first eight UUID4 digits."""

    def test_length(self):
        qid = _gen_query_id()
        assert len(qid) == 8

    def test_hex_format(self):
        qid = _gen_query_id()
        assert all(c in "0123456789abcdef" for c in qid)

    def test_uniqueness(self):
        """Repeated calls produce distinct IDs."""
        ids = {_gen_query_id() for _ in range(100)}
        assert len(ids) == 100


# ==================== Event To Dict ====================

class TestEventToDict:
    """_event_to_dict omits None optional fields."""

    def test_before_event(self):
        e = QueryEvent(
            type="before", query_id="q1", engine="clickhouse",
            host="h", port=1, database="d",
            sql_hash="h", sql_preview="s",
        )
        d = _event_to_dict(e)
        assert d["type"] == "before"
        assert d["query_id"] == "q1"
        assert d["retry_count"] == 0
        assert "duration_ms" not in d
        assert "wait_ms" not in d
        assert "success" not in d
        assert "row_count" not in d
        assert "error_type" not in d

    def test_after_success(self):
        e = QueryEvent(
            type="after", query_id="q1", engine="clickhouse",
            host="h", port=1, database="d",
            sql_hash="h", sql_preview="s",
            duration_ms=100, wait_ms=5, success=True, row_count=42,
        )
        d = _event_to_dict(e)
        assert d["duration_ms"] == 100
        assert d["wait_ms"] == 5
        assert d["success"] is True
        assert d["row_count"] == 42
        assert "error_type" not in d

    def test_after_failure(self):
        e = QueryEvent(
            type="after", query_id="q1", engine="clickhouse",
            host="h", port=1, database="d",
            sql_hash="h", sql_preview="s",
            duration_ms=10, wait_ms=3, success=False, error_type="ValueError",
        )
        d = _event_to_dict(e)
        assert d["success"] is False
        assert d["error_type"] == "ValueError"
        assert "row_count" not in d

    def test_json_serializable(self):
        e = QueryEvent(
            type="after", query_id="q1", engine="clickhouse",
            host="h", port=1, database="d",
            sql_hash="h", sql_preview="s",
            duration_ms=1.5,
        )
        json_str = json.dumps(_event_to_dict(e))
        parsed = json.loads(json_str)
        assert parsed["duration_ms"] == 1.5


# ==================== QueryEventListener ====================

class TestQueryEventListener:
    """QueryEventListener ABC"""

    def test_cannot_instantiate(self):
        with pytest.raises(TypeError):
            QueryEventListener()

    def test_subclass_must_implement(self):
        class BadListener(QueryEventListener):
            pass
        with pytest.raises(TypeError):
            BadListener()

    def test_valid_subclass(self):
        class GoodListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                pass
        instance = GoodListener()
        assert isinstance(instance, QueryEventListener)

    def test_on_query_event_signature(self):
        """The method signature accepts QueryEvent."""
        called = []

        class MyListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                called.append(event)

        listener = MyListener()
        e = QueryEvent(
            type="after", query_id="q", engine="c", host="h", port=1,
            database="d", sql_hash="h", sql_preview="s",
        )
        listener.on_query_event(e)
        assert len(called) == 1
        assert called[0] is e


# ==================== LoggingListener ====================

class TestLoggingListener:
    """LoggingListener records after events only."""

    def test_ignores_before_event(self, caplog):
        listener = LoggingListener()
        e = QueryEvent(
            type="before", query_id="q1", engine="clickhouse",
            host="h", port=1, database="d",
            sql_hash="h", sql_preview="s",
        )
        with caplog.at_level(logging.INFO, logger="unified_query.events"):
            listener.on_query_event(e)
        assert len(caplog.records) == 0

    def test_records_after_event(self, caplog):
        listener = LoggingListener()
        e = QueryEvent(
            type="after", query_id="a1b2c3d4", engine="clickhouse",
            host="10.0.0.1", port=8123, database="test",
            sql_hash="a1b2c3d4e5f6a7b8", sql_preview="SELECT count(*) FROM t",
            duration_ms=123, wait_ms=2, success=True, row_count=456,
        )
        with caplog.at_level(logging.INFO, logger="unified_query.events"):
            listener.on_query_event(e)

        assert len(caplog.records) == 1
        record = caplog.records[0]
        parsed = json.loads(record.message)
        assert parsed["type"] == "after"
        assert parsed["query_id"] == "a1b2c3d4"
        assert parsed["duration_ms"] == 123
        assert parsed["wait_ms"] == 2
        assert parsed["success"] is True
        assert parsed["row_count"] == 456
        assert "error_type" not in parsed

    def test_custom_logger(self, caplog):
        custom_logger = logging.getLogger("test.custom.events")
        listener = LoggingListener(logger_=custom_logger)
        e = QueryEvent(
            type="after", query_id="q", engine="c", host="h", port=1,
            database="d", sql_hash="h", sql_preview="s",
        )
        with caplog.at_level(logging.INFO, logger="test.custom.events"):
            listener.on_query_event(e)
        assert len(caplog.records) == 1


# ==================== Listener Registration ====================

class TestListenerRegistration:
    """Listener registration and removal."""

    def test_add_remove_connector_listener(self):
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)

        listener = CaptureListener()
        connector.add_listener(listener)
        assert listener in connector._listeners

        connector.remove_listener(listener)
        assert listener not in connector._listeners

    def test_remove_nonexistent_listener_does_not_raise(self):
        from unified_query.core.config import ClickHouseConfig

        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.remove_listener(CaptureListener())  # Should not raise.

    def test_connector_listener_independent(self):
        """Listeners on different connectors are isolated."""
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)

        c1 = BaseConnector(config, EngineType.CLICKHOUSE)
        c2 = BaseConnector(config, EngineType.CLICKHOUSE)

        l1 = CaptureListener()
        l2 = CaptureListener()

        c1.add_listener(l1)
        c2.add_listener(l2)

        assert l1 in c1._listeners
        assert l1 not in c2._listeners
        assert l2 in c2._listeners
        assert l2 not in c1._listeners

    def test_pool_add_remove_listener(self):
        pools = ConnectionPools()
        listener = CaptureListener()

        pools.add_listener(listener)
        assert listener in pools._listeners

        pools.remove_listener(listener)
        assert listener not in pools._listeners


# ==================== _fire_event combined dispatch ====================

class TestFireEventMerge:
    """_fire_event dispatches connector then global listeners and isolates failures."""

    def test_connector_before_global(self):
        order = []

        class OrderedListener(QueryEventListener):
            def __init__(self, name):
                self.name = name

            def on_query_event(self, event: QueryEvent) -> None:
                order.append(self.name)

        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)

        conn_listener = OrderedListener("connector")
        global_listener = OrderedListener("global")

        connector.add_listener(conn_listener)
        connector.pool_manager.add_listener(global_listener)

        e = QueryEvent(
            type="before", query_id="q", engine="c",
            host="h", port=1, database="d",
            sql_hash="h", sql_preview="s",
        )
        connector._fire_event(e)

        assert order == ["connector", "global"]

    def test_listener_exception_isolated(self):
        class GoodListener(QueryEventListener):
            def __init__(self):
                self.called = False

            def on_query_event(self, event: QueryEvent) -> None:
                self.called = True

        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)

        good = GoodListener()
        connector.add_listener(FailingListener())
        connector.add_listener(good)

        e = QueryEvent(
            type="before", query_id="q", engine="c",
            host="h", port=1, database="d",
            sql_hash="h", sql_preview="s",
        )
        connector._fire_event(e)

        # A failing listener must not block later listeners.
        assert good.called is True

    def test_empty_listeners_does_not_raise(self):
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)

        e = QueryEvent(
            type="before", query_id="q", engine="c",
            host="h", port=1, database="d",
            sql_hash="h", sql_preview="s",
        )
        connector._fire_event(e)  # Should not raise.


# ==================== execute_query Hook ====================

class TestExecuteQueryHook:
    """execute_query emits before/after events with correct fields."""

    def test_before_and_after_events_fired(self):
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        listener = CaptureListener()
        connector.add_listener(listener)

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([{"id": 1}], ["id"], 5.0)):
                results, columns, duration = connector.execute_query(
                    "SELECT * FROM t WHERE id=1", database="test"
                )

        assert len(listener.events) == 2
        before, after = listener.events

        assert before.type == "before"
        assert before.engine == "clickhouse"
        assert before.host == "127.0.0.1"
        assert before.port == 8123
        assert before.database == "test"

        assert after.type == "after"
        assert after.query_id == before.query_id
        assert after.duration_ms == 5.0
        assert after.success is True
        assert after.row_count == 1
        assert results == [{"id": 1}]

    def test_after_event_on_error(self):
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        listener = CaptureListener()
        connector.add_listener(listener)

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       side_effect=RuntimeError("Connection lost")):
                with pytest.raises(RuntimeError, match="Connection lost"):
                    connector.execute_query("SELECT 1")

        assert len(listener.events) == 2
        before, after = listener.events
        assert before.type == "before"
        assert after.type == "after"
        assert after.success is False
        assert after.error_type == "RuntimeError"
        assert after.query_id == before.query_id

    def test_connection_always_returned(self):
        """Connections are returned after errors."""
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)

        mock_conn = MagicMock()
        # patch both get_connection AND return_connection
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch.object(connector, "return_connection") as mock_return:
                with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                           side_effect=RuntimeError("fail")):
                    try:
                        connector.execute_query("SELECT 1")
                    except RuntimeError:
                        pass

        mock_return.assert_called_once_with(mock_conn)


# ==================== execute_update Hook ====================

class TestExecuteUpdateHook:
    """execute_update reports affected rows."""

    def test_row_count_is_affected_rows(self):
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        listener = CaptureListener()
        connector.add_listener(listener)

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_update",
                       return_value=(3, 10.0)):
                affected, duration = connector.execute_update("DELETE FROM t WHERE x=1")

        assert len(listener.events) == 2
        after = listener.events[1]
        assert after.type == "after"
        assert after.success is True
        assert after.row_count == 3  # affected rows, not result rows
        assert affected == 3


# ==================== insert_batch Hook ====================

class TestInsertBatchHook:
    """Single-threaded insert_batch reports cumulative inserted rows."""

    def test_row_count_is_cumulative(self):
        """Single-threaded row_count is the cumulative inserted count."""
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        listener = CaptureListener()
        connector.add_listener(listener)

        mock_conn = MagicMock()
        data = iter([[1], [2], [3], [4], [5]])

        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.insert_batch",
                       return_value=(5, 25.0)):
                total, duration = connector.insert_batch(
                    "test", "users", ["id"], data, batch_size=2
                )

        assert len(listener.events) == 2
        after = listener.events[1]
        assert after.type == "after"
        assert after.success is True
        assert after.row_count == 5
        assert total == 5


# ==================== query_iterator Hook ====================

class TestQueryIteratorHook:
    """QueryIterator emits before after _start and after on close."""

    def test_before_after_events(self):
        from unified_query.core.config import ClickHouseConfig
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector._is_http = False  # Use the MySQL path for cursor mocking.
        listener = CaptureListener()
        connector.add_listener(listener)

        mock_conn = MagicMock()
        mock_conn.database = "test"
        mock_cursor = MagicMock()
        mock_cursor.description = [("id",)]
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchone.side_effect = [
            {"id": 1},
            {"id": 2},
            {"id": 3},
            None,
        ]

        with patch.object(connector, "get_connection", return_value=mock_conn):
            iterator = connector.query_iterator("SELECT id FROM users", database="test")
            rows = list(iterator)

        assert len(rows) == 3
        assert len(listener.events) == 2
        before, after = listener.events

        assert before.type == "before"
        assert before.engine == "clickhouse"

        assert after.type == "after"
        assert after.query_id == before.query_id
        assert after.success is True
        assert after.row_count == 3
        assert after.duration_ms is not None and after.duration_ms >= 0


# ==================== Sanitize Edge Cases ====================

class TestSanitizeEdgeCases:
    """SQL redaction edge cases."""

    def test_float_numbers(self):
        result = sanitize_sql_preview("SELECT * FROM t WHERE price > 19.99")
        assert "19.99" not in result
        assert "?.?" not in result  # The entire float becomes one ?, not ?.?
        assert "price > ?" in result

    def test_negative_numbers(self):
        result = sanitize_sql_preview("SELECT * FROM t WHERE balance < -100")
        assert "-?" in result

    def test_mixed_string_and_number(self):
        result = sanitize_sql_preview("INSERT INTO t VALUES ('hello', 42, 'world')")
        assert result.count("?") == 3  # 'hello', 42, 'world' → ???
        assert "hello" not in result
        assert "42" not in result
        assert "world" not in result

    def test_empty_string_literal(self):
        result = sanitize_sql_preview("SELECT * FROM t WHERE name=''")
        assert "''" not in result
        assert "?" in result

    def test_multiple_string_literals_single_line(self):
        result = sanitize_sql_preview("SELECT CONCAT('a', 'b', 'c')")
        assert result.count("?") == 3
