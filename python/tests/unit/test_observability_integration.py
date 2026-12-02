"""
Query observability integration tests.

Exercise complete operations with mocked connections and ProtocolHandler,
and assert listener event sequences.
"""
from unittest.mock import MagicMock, patch

import pytest

from unified_query.connectors.base import BaseConnector
from unified_query.core.config import ClickHouseConfig, DorisConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType
from unified_query.core.events import (
    QueryEvent,
    QueryEventListener,
)

# ==================== End-to-end: execute_query ====================

class TestEndToEndExecuteQuery:
    """Verify before/after events through a query flow."""

    def test_successful_query_events(self):
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append((event.type, event.success, event.row_count, event.duration_ms))

        config = ClickHouseConfig(host="10.0.0.1", port=8123, database="analytics")
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([{"col": 1}, {"col": 2}], ["col"], 12.5)):
                results, columns, duration = connector.execute_query(
                    "SELECT col FROM t", database="analytics"
                )

        assert len(events) == 2
        assert events[0] == ("before", None, None, None)
        assert events[1] == ("after", True, 2, 12.5)
        assert results == [{"col": 1}, {"col": 2}]

    def test_failed_query_events(self):
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append((event.type, event.success, event.error_type))

        config = DorisConfig(host="10.0.1.1", port=9030, database="prod")
        connector = BaseConnector(config, EngineType.DORIS)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       side_effect=ValueError("Table not found")):
                with pytest.raises(ValueError, match="Table not found"):
                    connector.execute_query("SELECT * FROM nonexistent")

        assert len(events) == 2
        assert events[0] == ("before", None, None)
        assert events[1] == ("after", False, "ValueError")

    def test_before_after_same_query_id(self):
        """Before and after events share a query_id."""
        query_ids = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                query_ids.append(event.query_id)

        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([{"id": 1}], ["id"], 5.0)):
                connector.execute_query("SELECT * FROM t WHERE id=1")

        assert len(query_ids) == 2
        assert query_ids[0] == query_ids[1]
        assert len(query_ids[0]) == 8

    def test_engine_doris_fields(self):
        """Doris event fields are correct."""
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append(event)

        config = DorisConfig(host="doris-prod", port=9030, database="ads")
        connector = BaseConnector(config, EngineType.DORIS)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([], [], 3.0)):
                connector.execute_query("SELECT 1", database="ads")

        assert events[0].engine == "doris"
        assert events[0].host == "doris-prod"
        assert events[0].port == 9030
        assert events[0].database == "ads"

    def test_sql_hash_consistent(self):
        """Identical SQL produces the same hash across queries."""
        hashes = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                if event.type == "before":
                    hashes.append(event.sql_hash)

        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([], [], 0)):
                connector.execute_query("SELECT id FROM users WHERE id > 100")
                connector.execute_query("SELECT id FROM users WHERE id > 100")

        assert len(hashes) == 2
        assert hashes[0] == hashes[1]
        assert len(hashes[0]) == 16

    def test_sql_preview_sanitized_in_event(self):
        """Event sql_preview is redacted."""
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append(event)

        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([], [], 0)):
                connector.execute_query(
                    "SELECT * FROM users WHERE name='Alice' AND age=25 AND city='Beijing'"
                )

        preview = events[0].sql_preview
        assert "Alice" not in preview
        assert "25" not in preview
        assert "Beijing" not in preview
        # At least three replacements are present for Alice, 25, and Beijing.
        assert preview.count("?") >= 3

    def test_wait_ms_and_duration_ms_separate(self):
        """wait_ms and duration_ms are independent fields."""
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                if event.type == "after":
                    events.append((event.wait_ms, event.duration_ms))

        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([], [], 10.0)):
                connector.execute_query("SELECT 1")

        assert len(events) == 1
        wait_ms, duration_ms = events[0]
        assert wait_ms is not None and wait_ms >= 0
        assert duration_ms == 10.0  # Exact elapsed time returned by ProtocolHandler.


# ==================== End-to-end: execute_update ====================

class TestEndToEndExecuteUpdate:
    """DDL/DML after events report affected rows."""

    def test_update_success_events(self):
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append((event.type, event.success, event.row_count))

        config = DorisConfig(host="127.0.0.1", port=9030, database="test")
        connector = BaseConnector(config, EngineType.DORIS)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_update",
                       return_value=(5, 25.0)):
                affected, duration = connector.execute_update(
                    "DELETE FROM t WHERE status='done'"
                )

        assert len(events) == 2
        assert events[0] == ("before", None, None)
        assert events[1] == ("after", True, 5)
        assert affected == 5

    def test_update_failure_events(self):
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append((event.type, event.success, event.error_type))

        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_update",
                       side_effect=RuntimeError("Read-only mode")):
                with pytest.raises(RuntimeError):
                    connector.execute_update("DROP TABLE important")

        before, after = events
        assert before == ("before", None, None)
        assert after == ("after", False, "RuntimeError")


# ==================== End-to-end: insert_batch ====================

class TestEndToEndInsertBatch:
    """Batch insertion after events report cumulative inserted rows."""

    def test_insert_success_events(self):
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append((event.type, event.success, event.row_count))

        config = ClickHouseConfig(host="127.0.0.1", port=8123, database="test")
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.add_listener(CaptureListener())

        data = iter([[1, "a"], [2, "b"], [3, "c"]])
        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.insert_batch",
                       return_value=(3, 15.0)):
                total, duration = connector.insert_batch(
                    "test", "users", ["id", "name"], data, batch_size=10
                )

        assert len(events) == 2
        assert events[0] == ("before", None, None)
        assert events[1] == ("after", True, 3)
        assert total == 3

    def test_insert_failure_events(self):
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append((event.type, event.success, event.error_type))

        config = DorisConfig(host="127.0.0.1", port=9030, database="test")
        connector = BaseConnector(config, EngineType.DORIS)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.insert_batch",
                       side_effect=RuntimeError("Duplicate key")):
                with pytest.raises(RuntimeError):
                    connector.insert_batch(
                        "test", "users", ["id"], iter([[1]]), batch_size=1000
                    )

        assert len(events) == 2
        assert events[1] == ("after", False, "RuntimeError")

    def test_insert_sql_preview_is_generic(self):
        """insert_batch previews the INSERT template, not actual data."""
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append(event)

        config = ClickHouseConfig(host="127.0.0.1", port=8123, database="test")
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.insert_batch",
                       return_value=(100, 50.0)):
                connector.insert_batch(
                    "test", "users", ["id", "name", "age"],
                    iter([[1, "Alice", 25]]), batch_size=1000
                )

        preview = events[0].sql_preview
        assert "INSERT INTO" in preview
        assert "test" in preview
        assert "users" in preview
        assert "id" in preview
        assert "name" in preview
        assert "Alice" not in preview  # Actual data must not appear in the preview.
        assert "25" not in preview


# ==================== End-to-end: query_iterator ====================

class TestEndToEndQueryIterator:
    """Verify before/after events during streaming iteration."""

    def test_iterator_events(self):
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append(event)

        config = ClickHouseConfig(host="127.0.0.1", port=8123, database="test")
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector._is_http = False  # Use the MySQL path for mocking.
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        mock_conn.database = "test"
        mock_cursor = MagicMock()
        mock_cursor.description = [("id",), ("name",)]
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchone.side_effect = [
            {"id": 1, "name": "Alice"},
            {"id": 2, "name": "Bob"},
            None,
        ]

        with patch.object(connector, "get_connection", return_value=mock_conn):
            iterator = connector.query_iterator(
                "SELECT id, name FROM users WHERE active=1", database="test"
            )
            rows = list(iterator)

        assert len(rows) == 2
        assert rows[0] == {"id": 1, "name": "Alice"}
        assert rows[1] == {"id": 2, "name": "Bob"}

        assert len(events) == 2
        before, after = events
        assert before.type == "before"
        assert before.engine == "clickhouse"
        assert before.database == "test"

        assert after.type == "after"
        assert after.query_id == before.query_id
        assert after.success is True
        assert after.row_count == 2
        assert after.duration_ms is not None and after.duration_ms >= 0

    def test_iterator_exception_closes_and_fires_after(self):
        """close() emits an after event when iteration fails."""
        events = []

        class CaptureListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                events.append(event)

        config = ClickHouseConfig(host="127.0.0.1", port=8123, database="test")
        connector = BaseConnector(config, EngineType.CLICKHOUSE)
        connector._is_http = False
        connector.add_listener(CaptureListener())

        mock_conn = MagicMock()
        mock_conn.database = "test"
        mock_cursor = MagicMock()
        mock_cursor.description = [("id",)]
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchone.side_effect = RuntimeError("Cursor closed unexpectedly")

        with patch.object(connector, "get_connection", return_value=mock_conn):
            # Use a context manager to ensure close() is called.
            with connector.query_iterator("SELECT id FROM t") as iterator:
                try:
                    list(iterator)
                except RuntimeError:
                    pass

        assert len(events) == 2
        assert events[0].type == "before"
        assert events[1].type == "after"
        assert events[0].query_id == events[1].query_id


# ==================== End-to-end: connection return ====================

class TestEndToEndConnScope:
    """Connections are returned across operation paths."""

    def test_query_connection_returned_on_success(self):
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch.object(connector, "return_connection") as mock_return:
                with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                           return_value=([], [], 0)):
                    connector.execute_query("SELECT 1")

        mock_return.assert_called_once_with(mock_conn)

    def test_update_connection_returned_on_error(self):
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch.object(connector, "return_connection") as mock_return:
                with patch("unified_query.connectors.base.ProtocolHandler.execute_update",
                           side_effect=RuntimeError("fail")):
                    try:
                        connector.execute_update("DROP TABLE t")
                    except RuntimeError:
                        pass

        mock_return.assert_called_once_with(mock_conn)

    def test_insert_connection_returned_on_error(self):
        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        connector = BaseConnector(config, EngineType.CLICKHOUSE)

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch.object(connector, "return_connection") as mock_return:
                with patch("unified_query.connectors.base.ProtocolHandler.insert_batch",
                           side_effect=RuntimeError("fail")):
                    try:
                        connector.insert_batch(
                            "test", "users", ["id"], iter([[1]]), batch_size=1000
                        )
                    except RuntimeError:
                        pass

        mock_return.assert_called_once_with(mock_conn)


# ==================== End-to-end: two-level listener dispatch ====================

class TestEndToEndTwoLevelListeners:
    """Connector and global listeners both receive events."""

    def test_both_levels_receive_events(self):
        conn_events = []
        global_events = []

        class ConnListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                conn_events.append(event)

        class GlobalListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                global_events.append(event)

        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        pools = ConnectionPools()
        connector = BaseConnector(config, EngineType.CLICKHOUSE, pool_manager=pools)

        connector.add_listener(ConnListener())
        pools.add_listener(GlobalListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([{"id": 1}], ["id"], 5.0)):
                connector.execute_query("SELECT id FROM t")

        assert len(conn_events) == 2
        assert len(global_events) == 2
        assert conn_events[0].type == "before"
        assert global_events[0].type == "before"
        # Both listeners see the same query_id.
        assert conn_events[0].query_id == global_events[0].query_id

    def test_connector_level_error_does_not_block_global(self):
        """A connector listener failure does not affect the global listener."""
        global_events = []

        class FailingListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                raise RuntimeError("connector listener boom")

        class GlobalListener(QueryEventListener):
            def on_query_event(self, event: QueryEvent) -> None:
                global_events.append(event)

        config = ClickHouseConfig(host="127.0.0.1", port=8123)
        pools = ConnectionPools()
        connector = BaseConnector(config, EngineType.CLICKHOUSE, pool_manager=pools)

        connector.add_listener(FailingListener())
        pools.add_listener(GlobalListener())

        mock_conn = MagicMock()
        with patch.object(connector, "get_connection", return_value=mock_conn):
            with patch("unified_query.connectors.base.ProtocolHandler.execute_query",
                       return_value=([], [], 0)):
                result = connector.execute_query("SELECT 1")

        assert result is not None  # The query returns normally.
        assert len(global_events) == 2  # The global listener still runs.
