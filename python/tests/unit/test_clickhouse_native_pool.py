"""
ClickHouseNativePool unit tests

Covers borrow counts, full-pool waits and timeouts, database restoration, closing, and concurrency.
"""
import threading
import time
from unittest.mock import patch

import pytest

from unified_query.core.clickhouse_native_pool import ClickHouseNativePool
from unified_query.core.config import ClickHouseConfig
from unified_query.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError


class _FakeConnection:
    """Mock clickhouse_driver.Connection."""

    def __init__(self):
        self.database = "default"


class _FakeClient:
    """Mock clickhouse_driver.Client."""

    def __init__(self, client_id: int = 0):
        self._mock_id = client_id
        self.connection = _FakeConnection()
        self.disconnected = False
        self.executed = []

    def disconnect(self):
        self.disconnected = True

    def execute(self, sql, params=None, with_column_types=False):
        self.executed.append((sql, params))
        return []


def _make_pool(max_size: int = 10, min_size: int = 0) -> ClickHouseNativePool:
    config = ClickHouseConfig(host="127.0.0.1", port=9000, database="default")
    with patch(
        "unified_query.core.clickhouse_native_pool.clickhouse_driver.Client",
        side_effect=lambda **_: _FakeClient(),
    ):
        pool = ClickHouseNativePool(config, min_size=min_size, max_size=max_size)
    pool._create_client = lambda: _FakeClient()
    return pool


class TestNativePool:
    """ClickHouseNativePool behavior tests."""

    def test_borrow_and_return(self):
        """Returning a connection restores the pool and clears the active count."""
        pool = _make_pool(max_size=3)
        conn = pool.get_connection(timeout=1.0)
        assert pool.active == 1
        pool.return_connection(conn)
        assert pool.active == 0
        assert pool.available == 1
        pool.close()

    def test_exhaustion_with_release(self):
        """Wait when full and borrow after a return."""
        pool = _make_pool(max_size=2)
        conns = [pool.get_connection(timeout=1.0) for _ in range(2)]

        def release_one():
            time.sleep(0.2)
            pool.return_connection(conns[0])

        t = threading.Thread(target=release_one)
        t.start()
        conn = pool.get_connection(timeout=5.0)
        assert conn is not None
        t.join()
        pool.return_connection(conn)
        pool.return_connection(conns[1])
        pool.close()

    def test_exhaustion_timeout(self):
        """A full pool raises ConnectionPoolExhaustedError on timeout."""
        pool = _make_pool(max_size=1)
        conn = pool.get_connection(timeout=1.0)
        with pytest.raises(ConnectionPoolExhaustedError):
            pool.get_connection(timeout=0.2)
        pool.return_connection(conn)
        pool.close()

    def test_database_restored_on_return(self):
        """Restore the default database with USE when returning a stateful native session."""
        pool = _make_pool(max_size=2)
        conn = pool.get_connection(timeout=1.0)
        pool.return_connection(conn)
        # Run USE <config.database> to restore the server session on return
        assert conn.executed == [("USE default", None)], f"got {conn.executed}"

        conn2 = pool.get_connection(timeout=1.0)
        pool.return_connection(conn2)
        pool.close()

    def test_close_disconnects_idle_clients(self):
        """close disconnects idle connections."""
        pool = _make_pool(max_size=3, min_size=2)
        assert pool.available == 2
        pool.close()
        assert pool.closed is True
        assert pool.size == 0

    def test_borrow_after_close_raises(self):
        """Borrowing after close raises PoolClosedError."""
        pool = _make_pool(max_size=2)
        pool.close()
        with pytest.raises(PoolClosedError):
            pool.get_connection(timeout=0.2)

    def test_return_after_close_closes_connection(self):
        """A connection returned after close is disconnected."""
        pool = _make_pool(max_size=2)
        conn = pool.get_connection(timeout=1.0)
        pool.close()
        pool.return_connection(conn)
        assert conn.disconnected is True
        assert pool.available == 0

    def test_close_during_use_restore_no_requeue(self):
        """If the pool closes during USE, disconnect the returned connection."""
        pool = _make_pool(max_size=2)
        conn = pool.get_connection(timeout=1.0)

        # Simulate close() completing during USE on return
        def _close_pool_during_use(sql, params=None, with_column_types=False):
            pool.close()
            return []

        conn.execute = _close_pool_during_use
        pool.return_connection(conn)

        assert conn.disconnected is True, "Connection should be disconnected"
        assert pool.available == 0, f"Closed pool should have no available connections, got {pool.available}"
        assert pool.size == 0

    def test_close_wakes_blocked_get_connection(self):
        """Closing the pool wakes blocked borrowers with PoolClosedError."""
        pool = _make_pool(max_size=1)
        held = pool.get_connection(timeout=1.0)
        started = threading.Event()
        result = []

        def waiter():
            started.set()
            try:
                pool.get_connection(timeout=30.0)
            except Exception as exc:
                result.append(exc)

        thread = threading.Thread(target=waiter)
        thread.start()
        assert started.wait(1.0)
        time.sleep(0.05)
        pool.close()
        thread.join(1.0)

        assert not thread.is_alive(), "Waiting thread should not remain blocked after close"
        assert len(result) == 1
        assert isinstance(result[0], PoolClosedError)

        # close() is best-effort for active connections; disconnect them on return.
        pool.return_connection(held)
        assert held.disconnected is True

    def test_stats(self):
        """get_stats returns all metrics."""
        pool = _make_pool(max_size=5)
        conn = pool.get_connection(timeout=1.0)
        stats = pool.get_stats()
        assert stats.max_size == 5
        assert stats.active_connections == 1
        assert "clickhouse-native" in stats.engine
        pool.return_connection(conn)
        pool.close()

    def test_concurrent_borrow_return(self):
        """Concurrent borrowing and returning preserves counts without leaks."""
        pool = _make_pool(max_size=20)
        num_threads = 10
        errors = []

        def worker():
            try:
                conn = pool.get_connection(timeout=5.0)
                time.sleep(0.01)
                pool.return_connection(conn)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"Concurrent borrow/return error: {errors}"
        stats = pool.get_stats()
        assert stats.active_connections == 0
        assert stats.total_connections == stats.idle_connections
        pool.close()

    def test_client_created_with_native_params(self):
        """_create_client constructs Client with host, port, user, password and database."""
        config = ClickHouseConfig(host="10.0.0.9", port=9000, username="u1", password="p1", database="db1")
        pool = ClickHouseNativePool(config, min_size=0, max_size=2)
        with patch("unified_query.core.clickhouse_native_pool.clickhouse_driver.Client") as mock_client:
            pool._create_client()
            mock_client.assert_called_once_with(
                host="10.0.0.9", port=9000, user="u1", password="p1", database="db1"
            )
        pool.close()

    @pytest.mark.parametrize(
        ("min_size", "max_size", "message"),
        [(-1, 2, "non-negative"), (0, 0, "positive"), (3, 2, "must not exceed")],
    )
    def test_rejects_invalid_pool_sizes(self, min_size, max_size, message):
        config = ClickHouseConfig(host="127.0.0.1", port=9000, database="default")
        with pytest.raises(ValueError, match=message):
            ClickHouseNativePool(config, min_size=min_size, max_size=max_size)
