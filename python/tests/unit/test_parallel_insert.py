"""
Parallel insert_batch tests.

Cover parallel integrity, concurrent execution, errors, and the serial path.
"""
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from unified_query.connectors.base import BaseConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import EngineType


def _make_connector():
    """Create a connector without a real pool."""
    config = DorisConfig(host="127.0.0.1", port=9030, database="test")
    connector = BaseConnector(config, EngineType.DORIS, pool_manager=MagicMock())
    connector.get_connection = lambda: f"conn-{threading.get_ident()}"
    connector.return_connection = lambda conn: None
    return connector


def _make_data(n: int, start: int = 0):
    return iter([[i] for i in range(start, start + n)])


class TestParallelInsert:
    """insert_batch parallel-path tests."""

    def test_parallel_insert_total_count(self):
        """Parallel insertion preserves all rows without duplicates."""
        connector = _make_connector()
        inserted_rows = []

        with patch("unified_query.connectors.base.ProtocolHandler.insert_batch") as mock:
            def _fake_insert(conn, database, table_name, columns, data, batch_size, is_http, supports_transactions, is_native):
                rows = list(data)
                inserted_rows.append(rows)
                return len(rows), 1.0

            mock.side_effect = _fake_insert

            total, _ = connector.insert_batch(
                "test", "t1", ["id"], _make_data(500), batch_size=100, parallelism=4
            )

        assert total == 500, f"Expected 500 inserted rows, got {total}"
        all_rows = [row for batch in inserted_rows for row in batch]
        assert len(all_rows) == 500, f"Expected 500 aggregated rows, got {len(all_rows)}"
        ids = {row[0] for row in all_rows}
        assert len(ids) == 500, f"Expected 500 unique IDs, got {len(ids)}"

    def test_parallel_insert_uses_multiple_threads(self):
        """parallelism>1 runs multiple workers concurrently."""
        connector = _make_connector()
        state = {"active": 0, "peak": 0}
        state_lock = threading.Lock()

        with patch("unified_query.connectors.base.ProtocolHandler.insert_batch") as mock:
            def _slow_insert(conn, database, table_name, columns, data, batch_size, is_http, supports_transactions, is_native):
                rows = list(data)
                with state_lock:
                    state["active"] += 1
                    state["peak"] = max(state["peak"], state["active"])
                time.sleep(0.05)  # Widen the concurrency window.
                with state_lock:
                    state["active"] -= 1
                return len(rows), 1.0

            mock.side_effect = _slow_insert

            connector.insert_batch(
                "test", "t1", ["id"], _make_data(400), batch_size=100, parallelism=4
            )

        # A peak of at least two demonstrates concurrent execution.
        assert state["peak"] >= 2, \
            f"Expected peak concurrency >= 2, got {state['peak']}"

    def test_parallel_insert_error_propagates(self):
        """A batch failure propagates RuntimeError."""
        connector = _make_connector()

        with patch("unified_query.connectors.base.ProtocolHandler.insert_batch") as mock:
            mock.side_effect = RuntimeError("insert failed")

            with pytest.raises(RuntimeError, match="insert failed"):
                connector.insert_batch(
                    "test", "t1", ["id"], _make_data(300), batch_size=100, parallelism=4
                )

    def test_parallel_insert_single_thread_path(self):
        """parallelism=1 uses the serial path without a thread pool."""
        connector = _make_connector()
        threads_seen = set()

        with patch("unified_query.connectors.base.ProtocolHandler.insert_batch") as mock:
            def _fake_insert(conn, database, table_name, columns, data, batch_size, is_http, supports_transactions, is_native):
                rows = list(data)
                threads_seen.add(threading.get_ident())
                return len(rows), 1.0

            mock.side_effect = _fake_insert

            total, _ = connector.insert_batch(
                "test", "t1", ["id"], _make_data(100), batch_size=100, parallelism=1
            )

        assert total == 100
        assert len(threads_seen) == 1, "The serial path must run only on the calling thread"

    def test_parallel_insert_returns_all_connections(self):
        """Parallel insertion returns all connections."""
        connector = _make_connector()
        returned = []

        connector.return_connection = lambda conn: returned.append(conn)

        with patch("unified_query.connectors.base.ProtocolHandler.insert_batch") as mock:
            mock.return_value = (100, 1.0)
            connector.insert_batch(
                "test", "t1", ["id"], _make_data(400), batch_size=100, parallelism=4
            )

        assert len(returned) == 4, f"Expected four connection returns, got {len(returned)}"
