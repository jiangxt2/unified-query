"""
ConnectionPools 管理器并发测试

覆盖：并发建池单例、并发借还、并发关闭竞争、并发多池创建。

使用假池（_FakePool）避免依赖真实数据库驱动，聚焦管理器自身的线程安全。
"""
import threading
import time
from queue import Empty, Full, Queue

import pytest

from unified_query_api.core.config import DorisConfig
from unified_query_api.core.connection_pools import ConnectionPools, EngineType
from unified_query_api.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError


class _FakePool:
    """最小可用的假连接池，支持并发借还。

    借还语义对齐生产实现（MySQLProtocolPool/ClickHouseHttpPool）：
    - 归还使用 put_nowait，队列满或池已关闭则直接丢弃（不阻塞）
    - 等待超时抛 ConnectionPoolExhaustedError（不抛裸 queue.Empty）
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
            return  # 池已关闭，连接直接丢弃（对齐生产 close-on-Full 语义）
        try:
            self._conns.put_nowait(conn)
        except Full:
            pass  # 队列满则丢弃，不阻塞（对齐生产行为）

    def close(self) -> None:
        self.closed = True

    def get_stats(self):
        return None

    def check_for_leaks(self, **kwargs) -> None:
        pass


def _install_fake_pool_factory(monkeypatch, pool_class=_FakePool):
    """将 ConnectionPools._create_pool 替换为返回 _FakePool 的工厂。"""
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
    """并发建池单例测试。"""

    def test_concurrent_get_or_create_same_pool_is_singleton(self, monkeypatch):
        """20 线程并发获取同一 key 的池 → 只创建一个池实例。"""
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

        assert not errors, f"并发建池异常: {errors}"
        assert counter["n"] == 1, f"应只创建一个池, 实际创建 {counter['n']}"
        assert len(created) == 1

    def test_concurrent_create_different_pools_isolated(self, monkeypatch):
        """并发创建不同 key 的池 → 各自独立，互不干扰。"""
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

        assert len(created) == 8, f"应创建 8 个独立池, 实际 {len(created)}"
        # 池可被反查且各不相同
        for cfg in configs:
            pool = pools.get_or_create_pool(EngineType.DORIS, cfg)
            assert pool is not None


class TestConcurrentBorrowReturn:
    """并发借还计数测试。"""

    def test_concurrent_get_return_counts_consistent(self, monkeypatch):
        """多线程并发借还后：无活跃连接、连接全部回池。"""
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

        assert not errors, f"并发借还异常: {errors}"
        pool = created["doris:10.0.0.1:9030:test"]
        # 5 个连接全部归还（FakePool 容量=5，借用同一连接池）
        assert pool._conns.qsize() == 5, f"连接应全部归还, 实际空闲 {pool._conns.qsize()}"


class TestConcurrentCloseRace:
    """并发关闭竞争测试。"""

    def test_concurrent_close_and_get_no_crash(self, monkeypatch):
        """并发 close_pool 与活跃借出重叠：不崩溃、不挂死。

        生产语义：close_pool 只移除池不置 manager._closed，关闭后借出会重建池。
        测试验证：close 与借出/归还竞争时，所有线程都能退出且无未预期异常。
        """
        _install_fake_pool_factory(monkeypatch)
        pools = ConnectionPools(min_size=0, max_size=16, pool_timeout=2.0)
        config = _make_config("10.0.0.1")
        pools.get_or_create_pool(EngineType.DORIS, config)

        # 主线程先借满全部连接，保证 worker 借出时在池满路径上阻塞，
        # 从而使 close 必然与活跃借出 + 阻塞等待重叠
        held = [pools.get_connection(EngineType.DORIS, config) for _ in range(5)]

        errors = []

        def worker():
            try:
                for _ in range(20):
                    conn = pools.get_connection(EngineType.DORIS, config)
                    pools.return_connection(EngineType.DORIS, conn)
            except (PoolClosedError, ConnectionPoolExhaustedError):
                pass  # 池关闭/耗尽导致借出失败是生产预期行为
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()

        # close 时 5 个连接仍在主线程持有（活跃借出），另有 worker 在池满路径等待
        pools.close_pool(EngineType.DORIS, "10.0.0.1", 9030, "test")

        for t in threads:
            t.join(timeout=30)
        # 归还主线程持有的连接（close 后映射已清，连接被丢弃，不阻塞）
        for conn in held:
            pools.return_connection(EngineType.DORIS, conn)

        assert not errors, f"并发关闭竞争异常: {errors}"
        assert all(not t.is_alive() for t in threads), "worker 线程应在超时内全部退出"

    def test_concurrent_close_all_pools_idempotent(self, monkeypatch):
        """并发 close_all_pools 幂等，多次调用安全。"""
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

        assert not errors, f"并发关闭异常: {errors}"
        with pytest.raises(PoolClosedError):
            pools.get_or_create_pool(EngineType.DORIS, _make_config("10.0.0.9"))
