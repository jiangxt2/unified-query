"""
连接泄漏检测 — 单元测试
"""
import logging
import time
from unittest.mock import MagicMock, patch

import pytest

from unified_query_api.core.base_pool import BasePool
from unified_query_api.core.clickhouse_http_pool import ClickHouseHttpPool
from unified_query_api.core.config import ClickHouseConfig
from unified_query_api.core.connection_pools import ConnectionPools

# ==================== BasePool 默认实现 ====================

class TestBasePoolLeakDetection:
    """默认 check_for_leaks 是空操作，子类未覆盖时不应抛异常。"""

    def test_default_noop_does_not_raise(self):
        class MinimalPool(BasePool):
            def get_connection(self, timeout=30): return MagicMock()
            def return_connection(self, conn): pass
            def close(self): pass
            def get_stats(self): return MagicMock()
            def size(self): return 0
        pool = MinimalPool()
        pool.check_for_leaks()  # no-op, no exception


# ==================== MySQLProtocolPool ====================

class TestMySQLProtocolPoolLeakDetection:
    """MySQLProtocolPool 泄漏检测——借还追踪 + check_for_leaks。"""

    @pytest.fixture
    def pool(self):
        """创建最小化的连接池用于测试（min_size=0，避免实际连接创建）。"""
        with patch(
            "unified_query_api.core.mysql_protocol_pool.mysql.connector"
        ):
            from unified_query_api.core.mysql_protocol_pool import MySQLProtocolPool
            p = MySQLProtocolPool(
                host="127.0.0.1", port=3306, user="test",
                password="", database="test", min_size=0, max_size=5,
            )
            # 注入 mock _create_connection
            p._create_connection = MagicMock(return_value=MagicMock())
            yield p
            p.close()

    def test_borrow_return_no_leak(self, pool):
        conn = pool.get_connection()
        assert id(conn) in pool._borrowed_at
        pool.return_connection(conn)
        assert id(conn) not in pool._borrowed_at
        assert id(conn) not in pool._borrowed_stack

    def test_borrow_no_return_triggers_leak_warning(self, pool, caplog):
        caplog.set_level(logging.WARNING)
        conn = pool.get_connection()
        # 操纵时间戳使其"看起来"借出了 500 秒
        pool._borrowed_at[id(conn)] = time.monotonic() - 500
        with caplog.at_level(logging.WARNING):
            pool.check_for_leaks(max_lease_seconds=300)
        assert "Potential connection leak detected" in caplog.text
        assert "MySQLProtocolPool" in caplog.text

    def test_under_threshold_no_warning(self, pool, caplog):
        caplog.set_level(logging.WARNING)
        conn = pool.get_connection()
        pool.check_for_leaks(max_lease_seconds=300)
        assert "Potential connection leak detected" not in caplog.text
        pool.return_connection(conn)

    def test_multiple_connections_partial_leak(self, pool, caplog):
        caplog.set_level(logging.WARNING)
        leaked = pool.get_connection()
        ok = pool.get_connection()
        # 只有 leaked 超阈值
        pool._borrowed_at[id(leaked)] = time.monotonic() - 600
        pool.check_for_leaks(max_lease_seconds=300)
        assert "Potential connection leak detected" in caplog.text
        pool.return_connection(leaked)
        pool.return_connection(ok)

    def test_close_clears_borrow_tracking(self, pool):
        _conn = pool.get_connection()
        _conn2 = pool.get_connection()
        pool.close()
        assert len(pool._borrowed_at) == 0
        assert len(pool._borrowed_stack) == 0

    def test_return_connection_on_closed_pool_clears_tracking(self, pool):
        conn = pool.get_connection()
        pool.close()
        # 关闭后归还仍应清理追踪（会被 _close_conn 处理）
        assert id(conn) not in pool._borrowed_at

    def test_check_for_leaks_empty_pool(self, pool, caplog):
        caplog.set_level(logging.WARNING)
        pool.check_for_leaks(max_lease_seconds=300)
        assert "Potential connection leak detected" not in caplog.text


# ==================== ClickHouseHttpPool ====================

class TestClickHouseHttpPoolLeakDetection:
    """ClickHouseHttpPool 泄漏检测。"""

    @pytest.fixture
    def pool(self):
        config = ClickHouseConfig(host="127.0.0.1", port=8123, database="test")
        with patch.object(
            ClickHouseHttpPool, "_create_client",
            return_value=MagicMock(spec=["close", "database"]),
        ):
            p = ClickHouseHttpPool(config, min_size=0, max_size=5)
            yield p
            p.close()

    def test_borrow_return_no_leak(self, pool):
        client = pool.get_connection()
        assert id(client) in pool._borrowed_at
        pool.return_connection(client)
        assert id(client) not in pool._borrowed_at

    def test_borrow_no_return_triggers_leak_warning(self, pool, caplog):
        caplog.set_level(logging.WARNING)
        client = pool.get_connection()
        pool._borrowed_at[id(client)] = time.monotonic() - 500
        pool.check_for_leaks(max_lease_seconds=300)
        assert "Potential connection leak detected" in caplog.text
        assert "ClickHouseHttpPool" in caplog.text

    def test_under_threshold_no_warning(self, pool, caplog):
        caplog.set_level(logging.WARNING)
        client = pool.get_connection()
        pool.check_for_leaks(max_lease_seconds=300)
        assert "Potential connection leak detected" not in caplog.text
        pool.return_connection(client)

    def test_close_clears_borrow_tracking(self, pool):
        _client = pool.get_connection()
        pool.close()
        assert len(pool._borrowed_at) == 0

    def test_return_connection_to_closed_pool(self, pool):
        client = pool.get_connection()
        pool.close()
        # 归还到已关闭的池不应抛异常
        pool.return_connection(client)
        assert id(client) not in pool._borrowed_at


# ==================== ConnectionPools 后台扫描 ====================

class TestConnectionPoolsLeakDetection:
    """ConnectionPools 后台泄漏检测线程。"""

    def test_start_stop_leak_detection(self):
        pools = ConnectionPools(min_size=0, max_size=5)
        pools.start_leak_detection(interval=1, threshold=300)
        assert pools._leak_thread is not None
        assert pools._leak_thread.is_alive()
        pools.stop_leak_detection()
        assert pools._leak_thread is None

    def test_double_start_noop(self):
        pools = ConnectionPools(min_size=0, max_size=5)
        pools.start_leak_detection(interval=1, threshold=300)
        thread1 = pools._leak_thread
        pools.start_leak_detection(interval=1, threshold=300)  # should be no-op
        assert pools._leak_thread is thread1
        pools.stop_leak_detection()

    def test_scan_invokes_pool_check_for_leaks(self):
        """验证后台线程确实调用了池的 check_for_leaks。"""
        pools = ConnectionPools(min_size=0, max_size=5)
        # 不创建真实池，直接在 _pools 中注入 mock
        mock_pool = MagicMock(spec=BasePool)
        with pools._lock:
            pools._pools[("clickhouse", "h", 8123, "db")] = mock_pool

        pools.start_leak_detection(interval=0.1, threshold=300)
        # 轮询等待，避免 CI 慢环境 sleep 不够
        deadline = time.monotonic() + 3.0
        while mock_pool.check_for_leaks.call_count < 2 and time.monotonic() < deadline:
            time.sleep(0.05)
        pools.stop_leak_detection()
        assert mock_pool.check_for_leaks.call_count >= 2

        # 恢复：从 _pools 中移除 mock，防止 stop 时副作用
        with pools._lock:
            pools._pools.clear()
