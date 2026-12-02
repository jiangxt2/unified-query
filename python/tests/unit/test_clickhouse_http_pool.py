"""
ClickHouseHttpPool concurrency tests

Covers concurrent borrowing, exhaustion, database restoration, and close races.
"""
import threading
import time

import pytest

from unified_query.core.clickhouse_http_pool import ClickHouseHttpPool
from unified_query.core.config import ClickHouseConfig
from unified_query.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError


class _FakeClient:
    """Mock a clickhouse-connect HttpClient with a database property and close method."""

    def __init__(self, client_id: int = 0):
        self._mock_id = client_id
        self.database = "default"
        self.closed = False

    def close(self):
        self.closed = True


def _patch_get_client(pool, clients):
    """Replace _create_client with a precreated mock client."""
    _it = iter(clients)

    def _create():
        try:
            return next(_it)
        except StopIteration:
            return _FakeClient()

    pool._create_client = _create


def _make_pool(max_size: int = 10, min_size: int = 0, clients=None) -> ClickHouseHttpPool:
    config = ClickHouseConfig(host="127.0.0.1", port=8123, database="default")
    pool = ClickHouseHttpPool(config, min_size=min_size, max_size=max_size)
    # Inject a fake client to avoid connecting to 127.0.0.1:8123
    if clients is None:
        clients = []
    _patch_get_client(pool, clients)
    return pool


class TestConcurrency:
    """ClickHouseHttpPool concurrency tests."""

    def test_concurrent_borrow_return(self):
        """Concurrent borrowing and returning preserves counts without leaks."""
        pool = _make_pool(max_size=20)
        num_threads = 10
        errors = []
        results = []

        def worker():
            try:
                conn = pool.get_connection(timeout=5.0)
                results.append(conn)
                time.sleep(0.01)  # Simulate connection use
                pool.return_connection(conn)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"Concurrent borrow/return error: {errors}"
        assert len(results) == num_threads
        stats = pool.get_stats()
        assert stats.active_connections == 0, "No active connections should remain"
        assert stats.total_connections == stats.idle_connections, "All connections should return to the idle queue"

    def test_concurrent_exhaustion_with_release(self):
        """A thread waits when the pool is full and borrows after a return."""
        pool = _make_pool(max_size=3)

        # Borrow all three connections
        conns = [pool.get_connection(timeout=1.0) for _ in range(3)]
        assert pool.get_stats().active_connections == 3

        def release_one():
            time.sleep(0.2)
            pool.return_connection(conns[0])

        t = threading.Thread(target=release_one)
        t.start()
        # The pool is full; a return after 0.2s should unblock borrowing
        conn = pool.get_connection(timeout=5.0)
        assert conn is not None, "A connection should be available after return"
        t.join()
        pool.return_connection(conn)
        for c in conns[1:]:
            pool.return_connection(c)

    def test_concurrent_exhaustion_timeout(self):
        """A full pool raises ConnectionPoolExhaustedError on timeout."""
        pool = _make_pool(max_size=2)
        conns = [pool.get_connection(timeout=1.0) for _ in range(2)]

        with pytest.raises(ConnectionPoolExhaustedError):
            pool.get_connection(timeout=0.2)

        for c in conns:
            pool.return_connection(c)

    def test_concurrent_database_restore(self):
        """Restore the default database after concurrent borrowers change databases."""
        pool = _make_pool(max_size=8)
        num_threads = 8
        errors = []

        def worker(i):
            try:
                conn = pool.get_connection(timeout=5.0)
                conn.database = f"db_{i}"  # Change database during use
                pool.return_connection(conn)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"Concurrent database change/return error: {errors}"

        # After concurrent returns, the next connection should use the configured database
        conns = [pool.get_connection(timeout=1.0) for _ in range(num_threads)]
        for c in conns:
            assert c.database == "default", f"Returned database should be default, got {c.database}"
            pool.return_connection(c)

    def test_concurrent_close_during_borrow(self):
        """Concurrent close and borrowing exits cleanly and prevents new borrows."""
        pool = _make_pool(max_size=5)
        num_threads = 4
        errors = []

        def borrower():
            try:
                conn = pool.get_connection(timeout=5.0)
                time.sleep(0.1)  # Hold the connection to overlap close with an active borrow
                pool.return_connection(conn)
            except (PoolClosedError, ConnectionPoolExhaustedError):
                pass  # Borrowing after close is expected to fail
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=borrower) for _ in range(num_threads)]
        for t in threads:
            t.start()
        time.sleep(0.02)  # Wait for some threads to borrow
        pool.close()
        for t in threads:
            t.join(timeout=10)

        assert not errors, f"Concurrent close error: {errors}"
        assert all(not t.is_alive() for t in threads), "Borrowing threads should exit within the timeout"

        # Borrow after close raises PoolClosedError
        with pytest.raises(PoolClosedError):
            pool.get_connection(timeout=0.2)

    def test_close_wakes_blocked_borrower(self):
        """Closing the pool promptly wakes threads waiting for an HTTP client."""
        pool = _make_pool(max_size=1)
        pool.get_connection(timeout=1.0)
        started = threading.Event()
        result = []

        def wait_for_connection():
            started.set()
            try:
                pool.get_connection(timeout=30.0)
            except Exception as error:
                result.append(error)

        thread = threading.Thread(target=wait_for_connection)
        thread.start()
        assert started.wait(1.0)
        time.sleep(0.05)
        pool.close()
        thread.join(1.0)

        assert not thread.is_alive()
        assert len(result) == 1
        assert isinstance(result[0], PoolClosedError)

    def test_return_after_close_does_not_expose_client_close_failure(self):
        client = _FakeClient()
        close_calls = []

        def fail_close():
            close_calls.append(True)
            raise RuntimeError("close failed")

        client.close = fail_close
        pool = _make_pool(max_size=1, clients=[client])
        borrowed = pool.get_connection(timeout=1.0)
        pool.close()

        pool.return_connection(borrowed)

        assert close_calls == [True]
        assert pool.get_stats().total_connections == 0

    def test_close_continues_draining_after_client_close_failure(self):
        first = _FakeClient(1)
        second = _FakeClient(2)
        pool = _make_pool(max_size=2, clients=[first, second])
        borrowed = [pool.get_connection(timeout=1.0) for _ in range(2)]
        for client in borrowed:
            pool.return_connection(client)

        def fail_close():
            raise RuntimeError("close failed")

        first.close = fail_close

        pool.close()

        assert second.closed
        assert pool.get_stats().idle_connections == 0
        assert pool.get_stats().total_connections == 0
