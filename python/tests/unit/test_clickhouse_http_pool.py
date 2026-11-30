"""
ClickHouseHttpPool 并发测试

覆盖：并发借还正确性、并发耗尽与阻塞、归还时 database 恢复、并发关闭竞争。
"""
import threading
import time

import pytest

from unified_query_api.core.clickhouse_http_pool import ClickHouseHttpPool
from unified_query_api.core.config import ClickHouseConfig
from unified_query_api.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError


class _FakeClient:
    """模拟 clickhouse-connect HttpClient，带 database 属性与 close 方法。"""

    def __init__(self, client_id: int = 0):
        self._mock_id = client_id
        self.database = "default"
        self.closed = False

    def close(self):
        self.closed = True


def _patch_get_client(pool, clients):
    """将池的 _create_client 替换为返回预创建 mock 客户端。"""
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
    # 默认注入 fake 客户端，避免测试真实连接 127.0.0.1:8123
    if clients is None:
        clients = []
    _patch_get_client(pool, clients)
    return pool


class TestConcurrency:
    """ClickHouseHttpPool 并发安全性测试。"""

    def test_concurrent_borrow_return(self):
        """多线程并发借还应正确计数，无连接泄漏。"""
        pool = _make_pool(max_size=20)
        num_threads = 10
        errors = []
        results = []

        def worker():
            try:
                conn = pool.get_connection(timeout=5.0)
                results.append(conn)
                time.sleep(0.01)  # 模拟使用连接
                pool.return_connection(conn)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"并发借还异常: {errors}"
        assert len(results) == num_threads
        stats = pool.get_stats()
        assert stats.active_connections == 0, "借还后不应有活跃连接"
        assert stats.total_connections == stats.idle_connections, "所有连接应回到空闲队列"

    def test_concurrent_exhaustion_with_release(self):
        """池满时新线程阻塞等待，归还后能继续借出。"""
        pool = _make_pool(max_size=3)

        # 借出全部 3 个连接
        conns = [pool.get_connection(timeout=1.0) for _ in range(3)]
        assert pool.get_stats().active_connections == 3

        def release_one():
            time.sleep(0.2)
            pool.return_connection(conns[0])

        t = threading.Thread(target=release_one)
        t.start()
        # 池满，等待 0.2s 后归还发生，应能借出
        conn = pool.get_connection(timeout=5.0)
        assert conn is not None, "归还后应能借出连接"
        t.join()
        pool.return_connection(conn)
        for c in conns[1:]:
            pool.return_connection(c)

    def test_concurrent_exhaustion_timeout(self):
        """池满且超时 → ConnectionPoolExhaustedError。"""
        pool = _make_pool(max_size=2)
        conns = [pool.get_connection(timeout=1.0) for _ in range(2)]

        with pytest.raises(ConnectionPoolExhaustedError):
            pool.get_connection(timeout=0.2)

        for c in conns:
            pool.return_connection(c)

    def test_concurrent_database_restore(self):
        """多线程借出时切换 database，归还后恢复默认库，不污染池内其他连接。"""
        pool = _make_pool(max_size=8)
        num_threads = 8
        errors = []

        def worker(i):
            try:
                conn = pool.get_connection(timeout=5.0)
                conn.database = f"db_{i}"  # 使用中切换默认库
                pool.return_connection(conn)
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"并发改库+归还异常: {errors}"

        # 并发归还后，再借出的连接 database 应已恢复为配置的默认库
        conns = [pool.get_connection(timeout=1.0) for _ in range(num_threads)]
        for c in conns:
            assert c.database == "default", f"归还后 database 应为 default, got {c.database}"
            pool.return_connection(c)

    def test_concurrent_close_during_borrow(self):
        """close 与活跃借出并发：不崩溃、线程全部退出，关闭后不再借出新连接。"""
        pool = _make_pool(max_size=5)
        num_threads = 4
        errors = []

        def borrower():
            try:
                conn = pool.get_connection(timeout=5.0)
                time.sleep(0.1)  # 持有连接，制造 close 与活跃借出的重叠窗口
                pool.return_connection(conn)
            except (PoolClosedError, ConnectionPoolExhaustedError):
                pass  # 关闭后借出被拒是预期行为
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=borrower) for _ in range(num_threads)]
        for t in threads:
            t.start()
        time.sleep(0.02)  # 等待部分线程完成借出
        pool.close()
        for t in threads:
            t.join(timeout=10)

        assert not errors, f"并发关闭异常: {errors}"
        assert all(not t.is_alive() for t in threads), "借出线程应在超时内全部退出"

        # 关闭后借出 → PoolClosedError
        with pytest.raises(PoolClosedError):
            pool.get_connection(timeout=0.2)

    def test_close_wakes_blocked_borrower(self):
        """关闭池应及时唤醒正在等待 HTTP 客户端的线程。"""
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
