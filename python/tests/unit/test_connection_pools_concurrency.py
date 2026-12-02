"""
ConnectionPools concurrency tests.

Cover singleton pool creation, borrowing, shutdown races, and multiple pools.

Use _FakePool to test manager thread safety without database drivers.
"""
import threading
import time
from queue import Empty, Full, Queue

import pytest

from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType
from unified_query.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError


class _FakePool:
    """Minimal fake pool supporting concurrent borrows and returns.

    Borrow/return semantics match MySQLProtocolPool and ClickHouseHttpPool:
    - Returns use put_nowait and discard on full/closed pools without blocking.
    - Timeout raises ConnectionPoolExhaustedError rather than raw queue.Empty.
    """

    def __init__(self, tag: str, capacity: int = 5):
        self.tag = tag
        self.closed = False
        self._conns: Queue = Queue(maxsize=capacity)
        self._borrow_count = 0
        self._lock = threading.Lock()
        for i in range(capacity):
            self._conns.put(f"{tag}-conn-{i}")

    def get_connection(self, timeout: float = 30.0):
        if self.closed:
            raise PoolClosedError(self.tag)
        try:
            conn = self._conns.get_nowait()
        except Empty:
            try:
                conn = self._conns.get(timeout=timeout)
            except Empty:
                raise ConnectionPoolExhaustedError(self.tag, 0, timeout)
        with self._lock:
            self._borrow_count += 1
        return conn

    def return_connection(self, conn) -> None:
        if self.closed:
            return  # Discard after closure, matching production close-on-full behavior.
        try:
            self._conns.put_nowait(conn)
        except Full:
            pass  # Discard on a full queue without blocking.

    def close(self) -> None:
        self.closed = True

    def get_stats(self):
        return None

    def check_for_leaks(self, **kwargs) -> None:
        pass


def _install_fake_pool_factory(monkeypatch, pool_class=_FakePool):
    """Replace ConnectionPools._create_pool with a _FakePool factory."""
    counter = {"n": 0}
    created: dict = {}

    def _create_pool(self, engine, config):
        counter["n"] += 1
        tag = f"{engine.value}:{config.host}:{config.port}:{config.database}"
        pool = pool_class(tag)
        created[tag] = pool
        return pool

    monkeypatch.setattr(ConnectionPools, "_create_pool", _create_pool)
    return counter, created


def _make_config(host: str, port: int = 9030, database: str = "test"):
    return DorisConfig(host=host, port=port, database=database)


class TestConcurrentPoolCreation:
    """Concurrent singleton pool creation tests."""

    def test_concurrent_get_or_create_same_pool_is_singleton(self, monkeypatch):
        """Twenty threads requesting one key create one pool."""
        counter, created = _install_fake_pool_factory(monkeypatch)
        pools = ConnectionPools(min_size=0, max_size=20)
        config = _make_config("10.0.0.1")

        errors = []

        def worker():
            try:
                pool = pools.get_or_create_pool(EngineType.DORIS, config)
                assert pool is not None
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"Concurrent pool creation errors: {errors}"
        assert counter["n"] == 1, f"Expected one pool; actual count: {counter['n']}"
        assert len(created) == 1

    def test_concurrent_create_different_pools_isolated(self, monkeypatch):
        """Concurrent creation for different keys produces independent pools."""
        _, created = _install_fake_pool_factory(monkeypatch)
        pools = ConnectionPools(min_size=0, max_size=16)

        configs = [_make_config(f"10.0.0.{i}", database=f"db{i}") for i in range(8)]

        def worker(cfg):
            pools.get_or_create_pool(EngineType.DORIS, cfg)

        threads = [threading.Thread(target=worker, args=(cfg,)) for cfg in configs]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(created) == 8, f"Expected 8 independent pools; actual count: {len(created)}"
        # Pools can be looked up and are distinct.
        for cfg in configs:
            pool = pools.get_or_create_pool(EngineType.DORIS, cfg)
            assert pool is not None


class TestConcurrentBorrowReturn:
    """Concurrent borrow/return count tests."""

    def test_concurrent_get_return_counts_consistent(self, monkeypatch):
        """Concurrent borrows and returns leave no active connections."""
        _, created = _install_fake_pool_factory(monkeypatch)
        pools = ConnectionPools(min_size=0, max_size=20)
        config = _make_config("10.0.0.1")

        num_threads = 16
        errors = []

        def worker():
            try:
                for _ in range(5):
                    conn = pools.get_connection(EngineType.DORIS, config)
                    time.sleep(0.001)
                    pools.return_connection(EngineType.DORIS, conn)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"Concurrent borrow/return errors: {errors}"
        pool = created["doris:10.0.0.1:9030:test"]
        # All five connections return to the same pool.
        assert pool._conns.qsize() == 5, f"Expected all connections returned; idle count: {pool._conns.qsize()}"


class TestConcurrentCloseRace:
    """Concurrent shutdown race tests."""

    def test_concurrent_close_and_get_no_crash(self, monkeypatch):
        """Concurrent close_pool and active borrows do not crash or hang.

        close_pool removes a pool without closing the manager; later borrows recreate it.
        All threads exit without unexpected exceptions during close/borrow/return races.
        """
        _install_fake_pool_factory(monkeypatch)
        pools = ConnectionPools(min_size=0, max_size=16, pool_timeout=2.0)
        config = _make_config("10.0.0.1")
        pools.get_or_create_pool(EngineType.DORIS, config)

        # The main thread borrows all connections so workers wait on a full pool,
        # ensuring close overlaps active borrows and blocked waiters.
        held = [pools.get_connection(EngineType.DORIS, config) for _ in range(5)]

        errors = []

        def worker():
            try:
                for _ in range(20):
                    conn = pools.get_connection(EngineType.DORIS, config)
                    pools.return_connection(EngineType.DORIS, conn)
            except (PoolClosedError, ConnectionPoolExhaustedError):
                pass  # Borrow failures from pool closure/exhaustion are expected.
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()

        # Five connections remain borrowed while workers wait during close.
        pools.close_pool(EngineType.DORIS, "10.0.0.1", 9030, "test")

        for t in threads:
            t.join(timeout=30)
        # Return main-thread connections after close; they are discarded without blocking.
        for conn in held:
            pools.return_connection(EngineType.DORIS, conn)

        assert not errors, f"Concurrent close race errors: {errors}"
        assert all(not t.is_alive() for t in threads), "All worker threads must exit before timeout"

    def test_concurrent_close_all_pools_idempotent(self, monkeypatch):
        """Concurrent close_all_pools calls are idempotent."""
        _install_fake_pool_factory(monkeypatch)
        pools = ConnectionPools(min_size=0, max_size=16)
        for i in range(4):
            pools.get_or_create_pool(EngineType.DORIS, _make_config(f"10.0.0.{i}"))

        errors = []

        def closer():
            try:
                pools.close_all_pools()
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=closer) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"Concurrent close errors: {errors}"
        with pytest.raises(PoolClosedError):
            pools.get_or_create_pool(EngineType.DORIS, _make_config("10.0.0.9"))
