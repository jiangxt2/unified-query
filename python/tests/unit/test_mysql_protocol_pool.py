"""
MySQLProtocolPool unit tests.

Test the queue-based MySQL pool:
- Basic borrow and return
- Blocking timeout
- Graceful shutdown
- Idle-ping policy
- Concurrency correctness
- PoolStats reporting
"""
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, PropertyMock, patch

import pytest

from unified_query.core.base_pool import PoolStats
from unified_query.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError
from unified_query.core.mysql_protocol_pool import IDLE_PING_THRESHOLD, MySQLProtocolPool

# ---------------------------------------------------------------------------
#  Mock helpers
# ---------------------------------------------------------------------------

def _mock_conn(conn_id: int = 0):
    """Create a mock MySQL connection."""
    conn = MagicMock()
    conn._mock_id = conn_id
    conn.ping.return_value = None
    conn.close.return_value = None
    return conn


def _patch_mysql_connector(pool, conns):
    """Replace _create_connection with pre-created mock connections.

    Args:
        pool: MySQLProtocolPool instance
        conns: Pre-created mock connections returned in order
    """
    _it = iter(conns)

    def _create():
        try:
            return next(_it)
        except StopIteration:
            return _mock_conn()

    pool._create_connection = _create


# ---------------------------------------------------------------------------
#  Tests: initialization
# ---------------------------------------------------------------------------

class TestInit:
    """Pool initialization tests."""

    def test_init_creates_min_connections(self):
        """Initialization creates min_size connections."""
        mock_conns = [_mock_conn(i) for i in range(2)]
        # Patch _create_connection before construction so initialization receives mocks.
        with patch.object(
            MySQLProtocolPool, '_create_connection',
            side_effect=mock_conns,
        ):
            pool = MySQLProtocolPool(
                host="127.0.0.1", port=3306, user="root", password="", database="test",
                min_size=2, max_size=5,
            )
            assert pool.size == 2
            pool.close()

    def test_init_respects_max_size(self):
        """max_size is set correctly."""
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=1, max_size=10,
        )
        assert pool._max_size == 10
        pool.close()


# ---------------------------------------------------------------------------
#  Tests: get_connection / return_connection
# ---------------------------------------------------------------------------

class TestBorrowReturn:
    """Connection borrow and return tests."""

    def test_borrow_and_return(self):
        """Borrow and return preserve the connection count."""
        conns = [_mock_conn(i) for i in range(3)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=3,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        assert c1 is not None
        stats = pool.get_stats()
        assert stats.active_connections == 1

        pool.return_connection(c1)
        stats = pool.get_stats()
        assert stats.active_connections == 0
        assert stats.idle_connections == 1

        pool.close()

    def test_reuse_idle_connection(self):
        """Borrowing after return reuses the same connection."""
        conns = [_mock_conn(0)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.return_connection(c1)
        c2 = pool.get_connection(timeout=1.0)

        assert c1 is c2  # Reuse the same connection.
        pool.close()

    @pytest.mark.parametrize(
        ("version", "reset_result", "reuse"),
        [
            ("3.0.6.2", True, False),
            ("4.0.6-release", True, False),
            ("4.0.7-rc01", True, False),
            ("4.0.7", True, True),
            ("4.1.1", True, False),
            ("4.1.2", True, True),
            ("4.1.5-release", True, True),
            ("4.1.5-release", False, False),
            ("4.2.0", True, False),
        ],
    )
    def test_doris_return_resets_only_supported_fe_sessions(self, version, reset_result, reuse):
        first, replacement = _mock_conn(0), _mock_conn(1)
        first.cursor.return_value.__enter__.return_value.fetchone.return_value = (
            f"doris version doris-{version}-abc123", "catalog", "test"
        )
        first.cmd_reset_connection.return_value = reset_result
        with patch("mysql.connector.connect", side_effect=[first, replacement]):
            pool = MySQLProtocolPool(
                host="127.0.0.1", port=9030, user="root", password="", database="catalog.test",
                min_size=1, max_size=1, _doris_endpoints=(("127.0.0.1", 9030),),
            )
            try:
                assert pool.get_connection() is first
                pool.return_connection(first)
                assert pool.get_connection(timeout=0.1) is (first if reuse else replacement)
                if reuse:
                    assert first.database == "catalog.test"
                    first.cmd_reset_connection.assert_called_once_with()
                    first.close.assert_not_called()
                else:
                    first.close.assert_called_once_with()
                    assert first.cmd_reset_connection.called is (not reset_result)
            finally:
                pool.close()

    @pytest.mark.parametrize("close_during_reset", [False, True])
    def test_doris_return_retires_connection_after_failed_restore_or_shutdown(self, close_during_reset):
        first, replacement = _mock_conn(0), _mock_conn(1)
        first.cursor.return_value.__enter__.return_value.fetchone.return_value = (
            "doris version doris-4.1.5-abc123", "internal", "test"
        )
        first.cmd_reset_connection.return_value = True
        with patch("mysql.connector.connect", side_effect=[first, replacement]):
            pool = MySQLProtocolPool(
                host="127.0.0.1", port=9030, user="root", password="", database="test",
                min_size=1, max_size=1, _doris_endpoints=(("127.0.0.1", 9030),),
            )
            try:
                assert pool.get_connection() is first
                if close_during_reset:
                    def reset():
                        pool.close()
                        return True
                    first.cmd_reset_connection.side_effect = reset
                    pool.return_connection(first)
                else:
                    with patch.object(type(first), "database", new_callable=PropertyMock, create=True) as database:
                        database.side_effect = RuntimeError("restore failed")
                        pool.return_connection(first)
                first.close.assert_called_once_with()
                stats = pool.get_stats()
                assert (stats.active_connections, stats.idle_connections, stats.total_connections) == (0, 0, 0)
                if close_during_reset:
                    with pytest.raises(PoolClosedError):
                        pool.get_connection(timeout=0.1)
                else:
                    assert pool.get_connection(timeout=0.1) is replacement
            finally:
                pool.close()

    def test_discard_releases_capacity_and_clears_borrow_record(self, caplog):
        first, replacement = _mock_conn(0), _mock_conn(1)
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, [first, replacement])
        assert pool.get_connection(timeout=0.1) is first

        pool.discard_connection(first)

        first.close.assert_called_once_with()
        stats = pool.get_stats()
        assert (stats.active_connections, stats.idle_connections, stats.total_connections) == (0, 0, 0)
        pool.check_for_leaks(max_lease_seconds=0)
        assert not caplog.records

        assert pool.get_connection(timeout=0.1) is replacement
        pool.discard_connection(first)
        first.close.assert_called_once_with()
        with pytest.raises(ConnectionPoolExhaustedError):
            pool.get_connection(timeout=0)
        pool.close()

    @pytest.mark.parametrize("close_pool", [
        pytest.param(False, id="pool-remains-open"),
        pytest.param(True, id="pool-closes-during-discard"),
    ])
    def test_discard_reconciles_capacity_after_driver_close(self, close_pool):
        first, replacement = _mock_conn(0), _mock_conn(1)
        close_started = threading.Event()
        finish_close = threading.Event()

        def slow_close():
            close_started.set()
            finish_close.wait()

        first.close.side_effect = slow_close
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, [first, replacement])
        assert pool.get_connection(timeout=0) is first

        try:
            with ThreadPoolExecutor(max_workers=2) as executor:
                discard = executor.submit(pool.discard_connection, first)
                try:
                    assert close_started.wait(timeout=5)
                    if close_pool:
                        executor.submit(pool.close).result(timeout=5)
                    else:
                        borrow = executor.submit(pool.get_connection, timeout=0)
                        with pytest.raises(ConnectionPoolExhaustedError):
                            borrow.result(timeout=5)
                finally:
                    finish_close.set()
                discard.result(timeout=5)

            first.close.assert_called_once_with()
            assert pool.size == 0
            if close_pool:
                with pytest.raises(PoolClosedError):
                    pool.get_connection(timeout=0)
            else:
                assert pool.get_connection(timeout=0) is replacement
        finally:
            pool.close()

    def test_borrow_creates_new_when_queue_empty(self):
        """Create a connection when the queue is empty and capacity remains."""
        conns = [_mock_conn(0), _mock_conn(1)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=3,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        c2 = pool.get_connection(timeout=1.0)

        assert c1 is not c2  # Different connections.
        assert pool.size == 2
        pool.close()


# ---------------------------------------------------------------------------
#  Tests: timeout
# ---------------------------------------------------------------------------

class TestTimeout:
    """Blocking timeout tests."""

    def test_timeout_raises_exhausted_error(self):
        """Raise ConnectionPoolExhaustedError when a full pool times out."""
        conns = [_mock_conn(0)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, conns)

        # Borrow the only connection.
        pool.get_connection(timeout=1.0)

        # The second request should time out.
        with pytest.raises(ConnectionPoolExhaustedError) as exc_info:
            pool.get_connection(timeout=0.1)

        assert "127.0.0.1" in str(exc_info.value)
        assert exc_info.value.max_size == 1

        pool.close()

    def test_timeout_on_closed_pool(self):
        """Borrowing from a closed pool raises PoolClosedError."""
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        pool.close()

        with pytest.raises(PoolClosedError):
            pool.get_connection(timeout=1.0)


# ---------------------------------------------------------------------------
#  Tests: shutdown
# ---------------------------------------------------------------------------

class TestClose:
    """Graceful shutdown tests."""

    def test_close_clears_all_connections(self):
        """Closing releases all connections and resets size."""
        conns = [_mock_conn(i) for i in range(2)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=5,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.return_connection(c1)
        assert pool.size == 1

        pool.close()
        assert pool.size == 0

    def test_return_after_close(self):
        """Returning after closure closes the connection and decrements size."""
        conns = [_mock_conn(0)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.close()
        pool.return_connection(c1)

        assert pool.size == 0  # The returned connection is closed.
        assert c1.close.called

    def test_close_wakes_blocked_borrower(self):
        """Closing the pool promptly wakes waiting threads."""
        conn = _mock_conn(0)
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, [conn])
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

    def test_close_during_return_does_not_requeue_connection(self):
        """A concurrent close must not leave a connection in a closed queue."""
        conn = _mock_conn(0)
        entered_health_check = threading.Event()
        continue_return = threading.Event()

        def is_connected():
            entered_health_check.set()
            assert continue_return.wait(1.0)
            return True

        conn.is_connected.side_effect = is_connected
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, [conn])
        borrowed = pool.get_connection(timeout=1.0)
        thread = threading.Thread(target=pool.return_connection, args=(borrowed,))
        thread.start()
        assert entered_health_check.wait(1.0)
        pool.close()
        continue_return.set()
        thread.join(1.0)

        assert not thread.is_alive()
        assert pool._pool.empty()
        assert conn.close.called


# ---------------------------------------------------------------------------
#  Tests: idle-ping
# ---------------------------------------------------------------------------

class TestIdlePing:
    """Idle-ping policy tests."""

    def test_ping_skipped_for_recent_connection(self):
        """A recently borrowed connection should not be pinged."""
        conns = [_mock_conn(0), _mock_conn(1)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=2,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.return_connection(c1)

        # Borrow again immediately; no ping is expected.
        c1.ping.reset_mock()
        c2 = pool.get_connection(timeout=1.0)
        assert c1 is c2
        assert not c1.ping.called  # The short idle interval should not trigger a ping.

        pool.close()

    def test_ping_triggered_for_idle_connection(self):
        """A connection idle past the threshold triggers a ping."""
        conns = [_mock_conn(0), _mock_conn(1)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=2,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.return_connection(c1)
        # Set idle_since in the past, overriding the return timestamp.
        with pool._lock:
            pool._idle_since[id(c1)] = time.time() - IDLE_PING_THRESHOLD - 10

        c1.ping.reset_mock()
        c2 = pool.get_connection(timeout=1.0)
        assert c1 is c2
        assert c1.ping.called  # The idle threshold was exceeded, so a ping is expected.

        pool.close()

    def test_ping_failure_discards_connection(self):
        """Discard a dead connection and create a new one after a failed ping."""
        dead_conn = _mock_conn(0)
        dead_conn.ping.side_effect = Exception("Connection lost")
        new_conn = _mock_conn(1)

        conns = [dead_conn, new_conn]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=2,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.return_connection(c1)
        # Set idle_since in the past to trigger a ping.
        with pool._lock:
            pool._idle_since[id(c1)] = time.time() - IDLE_PING_THRESHOLD - 10

        # The old connection fails its ping; the next borrow returns a new one.
        c2 = pool.get_connection(timeout=1.0)
        assert c2 is new_conn
        assert dead_conn.close.called

        pool.close()


# ---------------------------------------------------------------------------
#  Tests: PoolStats
# ---------------------------------------------------------------------------

class TestStats:
    """Statistics tests."""

    def test_stats_reflect_current_state(self):
        """PoolStats reflects the current pool state."""
        conns = [_mock_conn(0), _mock_conn(1)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=5,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        stats = pool.get_stats()

        assert isinstance(stats, PoolStats)
        assert stats.max_size == 5
        assert stats.active_connections == 1
        assert stats.idle_connections == 0
        assert stats.total_connections == 1

        pool.return_connection(c1)
        stats = pool.get_stats()
        assert stats.active_connections == 0
        assert stats.idle_connections == 1

        pool.close()


# ---------------------------------------------------------------------------
#  Tests: concurrency
# ---------------------------------------------------------------------------

class TestConcurrency:
    """Concurrency safety tests."""

    def test_concurrent_borrow_return(self):
        """Concurrent borrows and returns are counted correctly."""
        num_threads = 10
        conns = [_mock_conn(i) for i in range(num_threads)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=num_threads,
        )
        _patch_mysql_connector(pool, conns)

        errors = []
        results = []

        def worker():
            try:
                conn = pool.get_connection(timeout=5.0)
                results.append(conn)
                time.sleep(0.01)  # Simulate brief use.
                pool.return_connection(conn)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(errors) == 0, f"Errors occurred: {errors}"
        assert len(results) == num_threads

        stats = pool.get_stats()
        assert stats.active_connections == 0  # All connections returned.
        assert stats.total_connections <= num_threads

        pool.close()
