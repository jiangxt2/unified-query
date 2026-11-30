"""
MySQLProtocolPool 单元测试

测试 Queue-based MySQL 连接池的：
- 基本借还
- 阻塞超时
- 优雅关闭
- idle-ping 策略
- 并发正确性
- PoolStats 统计
"""
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from unified_query_api.core.base_pool import PoolStats
from unified_query_api.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError
from unified_query_api.core.mysql_protocol_pool import IDLE_PING_THRESHOLD, MySQLProtocolPool

# ---------------------------------------------------------------------------
#  Mock helpers
# ---------------------------------------------------------------------------

def _mock_conn(conn_id: int = 0):
    """创建一个模拟 MySQL 连接。"""
    conn = MagicMock()
    conn._mock_id = conn_id
    conn.ping.return_value = None
    conn.close.return_value = None
    return conn


def _patch_mysql_connector(pool, conns):
    """将池的 _create_connection 替换为返回预创建 mock 连接。

    Args:
        pool: MySQLProtocolPool 实例
        conns: 预先创建的 mock 连接列表，按顺序返回
    """
    _it = iter(conns)

    def _create():
        try:
            return next(_it)
        except StopIteration:
            return _mock_conn()

    pool._create_connection = _create


# ---------------------------------------------------------------------------
#  Tests: 初始化
# ---------------------------------------------------------------------------

class TestInit:
    """池初始化测试。"""

    def test_init_creates_min_connections(self):
        """初始化时应创建 min_size 个连接。"""
        mock_conns = [_mock_conn(i) for i in range(2)]
        # 在构造前 patch _create_connection，使 init 循环拿到 mock 连接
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
        """max_size 应正确设置。"""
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
    """连接借还测试。"""

    def test_borrow_and_return(self):
        """借出再归还，连接数一致。"""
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
        """归还后重新借出应当复用同一连接。"""
        conns = [_mock_conn(0)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.return_connection(c1)
        c2 = pool.get_connection(timeout=1.0)

        assert c1 is c2  # 复用同一连接
        pool.close()

    def test_borrow_creates_new_when_queue_empty(self):
        """队列空且未达上限时应创建新连接。"""
        conns = [_mock_conn(0), _mock_conn(1)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=3,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        c2 = pool.get_connection(timeout=1.0)

        assert c1 is not c2  # 不同连接
        assert pool.size == 2
        pool.close()


# ---------------------------------------------------------------------------
#  Tests: 超时
# ---------------------------------------------------------------------------

class TestTimeout:
    """阻塞超时测试。"""

    def test_timeout_raises_exhausted_error(self):
        """池满且超时后应抛 ConnectionPoolExhaustedError。"""
        conns = [_mock_conn(0)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, conns)

        # 借出唯一连接
        pool.get_connection(timeout=1.0)

        # 第二个请求应超时
        with pytest.raises(ConnectionPoolExhaustedError) as exc_info:
            pool.get_connection(timeout=0.1)

        assert "127.0.0.1" in str(exc_info.value)
        assert exc_info.value.max_size == 1

        pool.close()

    def test_timeout_on_closed_pool(self):
        """已关闭池上获取连接应抛 PoolClosedError。"""
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        pool.close()

        with pytest.raises(PoolClosedError):
            pool.get_connection(timeout=1.0)


# ---------------------------------------------------------------------------
#  Tests: 关闭
# ---------------------------------------------------------------------------

class TestClose:
    """优雅关闭测试。"""

    def test_close_clears_all_connections(self):
        """关闭后所有连接被释放，size 归零。"""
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
        """关闭后归还连接应关闭该连接并减 size。"""
        conns = [_mock_conn(0)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=1,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.close()
        pool.return_connection(c1)

        assert pool.size == 0  # 归还后连接被关闭
        assert c1.close.called

    def test_close_wakes_blocked_borrower(self):
        """关闭池应及时唤醒正在等待连接的线程。"""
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
        """关闭发生在归还检查期间时，连接不能滞留在已关闭队列。"""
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
    """idle-ping 策略测试。"""

    def test_ping_skipped_for_recent_connection(self):
        """刚借出的连接不应 ping。"""
        conns = [_mock_conn(0), _mock_conn(1)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=2,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.return_connection(c1)

        # 立即重新借出，不应 ping
        c1.ping.reset_mock()
        c2 = pool.get_connection(timeout=1.0)
        assert c1 is c2
        assert not c1.ping.called  # 空闲时间很短，不应 ping

        pool.close()

    def test_ping_triggered_for_idle_connection(self):
        """空闲超过阈值的连接应触发 ping。"""
        conns = [_mock_conn(0), _mock_conn(1)]
        pool = MySQLProtocolPool(
            host="127.0.0.1", port=3306, user="root", password="", database="test",
            min_size=0, max_size=2,
        )
        _patch_mysql_connector(pool, conns)

        c1 = pool.get_connection(timeout=1.0)
        pool.return_connection(c1)
        # 伪造 idle_since 为很久以前（return 记录的是当前时间，需要覆盖）
        with pool._lock:
            pool._idle_since[id(c1)] = time.time() - IDLE_PING_THRESHOLD - 10

        c1.ping.reset_mock()
        c2 = pool.get_connection(timeout=1.0)
        assert c1 is c2
        assert c1.ping.called  # 空闲超时，应 ping

        pool.close()

    def test_ping_failure_discards_connection(self):
        """ping 失败时应丢弃死连接并创建新连接。"""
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
        # 伪造 idle_since 为很久以前，触发 ping
        with pool._lock:
            pool._idle_since[id(c1)] = time.time() - IDLE_PING_THRESHOLD - 10

        # 重新借出，旧连接 ping 失败，应拿到新连接
        c2 = pool.get_connection(timeout=1.0)
        assert c2 is new_conn
        assert dead_conn.close.called

        pool.close()


# ---------------------------------------------------------------------------
#  Tests: PoolStats
# ---------------------------------------------------------------------------

class TestStats:
    """统计信息测试。"""

    def test_stats_reflect_current_state(self):
        """PoolStats 应反映当前池状态。"""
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
#  Tests: 并发
# ---------------------------------------------------------------------------

class TestConcurrency:
    """并发安全性测试。"""

    def test_concurrent_borrow_return(self):
        """多线程并发借还应正确计数。"""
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
                time.sleep(0.01)  # 模拟短暂使用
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
        assert stats.active_connections == 0  # 全部归还
        assert stats.total_connections <= num_threads

        pool.close()
