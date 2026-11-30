"""
insert_batch 多线程并行插入测试

覆盖：并行路径数据完整性、确实使用多线程、异常传播、单线程回退路径。
"""
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from unified_query_api.connectors.base import BaseConnector
from unified_query_api.core.config import DorisConfig
from unified_query_api.core.connection_pools import EngineType


def _make_connector():
    """构造不依赖真实连接池的 connector。"""
    config = DorisConfig(host="127.0.0.1", port=9030, database="test")
    connector = BaseConnector(config, EngineType.DORIS, pool_manager=MagicMock())
    connector.get_connection = lambda: f"conn-{threading.get_ident()}"
    connector.return_connection = lambda conn: None
    return connector


def _make_data(n: int, start: int = 0):
    return iter([[i] for i in range(start, start + n)])


class TestParallelInsert:
    """insert_batch 并行路径测试。"""

    def test_parallel_insert_total_count(self):
        """并行插入数据总数正确，无丢失无重复。"""
        connector = _make_connector()
        inserted_rows = []

        with patch("unified_query_api.connectors.base.ProtocolHandler.insert_batch") as mock:
            def _fake_insert(conn, database, table_name, columns, data, batch_size, is_http, supports_transactions, is_native):
                rows = list(data)
                inserted_rows.append(rows)
                return len(rows), 1.0

            mock.side_effect = _fake_insert

            total, _ = connector.insert_batch(
                "test", "t1", ["id"], _make_data(500), batch_size=100, parallelism=4
            )

        assert total == 500, f"应插入 500 行, 实际 {total}"
        all_rows = [row for batch in inserted_rows for row in batch]
        assert len(all_rows) == 500, f"批次聚合应为 500 行, 实际 {len(all_rows)}"
        ids = {row[0] for row in all_rows}
        assert len(ids) == 500, f"应无重复 ID, 实际 {len(ids)}"

    def test_parallel_insert_uses_multiple_threads(self):
        """parallelism>1 时确实有多个工作线程并发执行（峰值并发 >= 2）。"""
        connector = _make_connector()
        state = {"active": 0, "peak": 0}
        state_lock = threading.Lock()

        with patch("unified_query_api.connectors.base.ProtocolHandler.insert_batch") as mock:
            def _slow_insert(conn, database, table_name, columns, data, batch_size, is_http, supports_transactions, is_native):
                rows = list(data)
                with state_lock:
                    state["active"] += 1
                    state["peak"] = max(state["peak"], state["active"])
                time.sleep(0.05)  # 放大并发窗口
                with state_lock:
                    state["active"] -= 1
                return len(rows), 1.0

            mock.side_effect = _slow_insert

            connector.insert_batch(
                "test", "t1", ["id"], _make_data(400), batch_size=100, parallelism=4
            )

        # 峰值并发 >= 2 才能证明批次确实并行执行（串行执行峰值恒为 1）
        assert state["peak"] >= 2, \
            f"并行插入峰值并发应 >= 2, 实际 {state['peak']}"

    def test_parallel_insert_error_propagates(self):
        """批次插入失败 → RuntimeError 传播。"""
        connector = _make_connector()

        with patch("unified_query_api.connectors.base.ProtocolHandler.insert_batch") as mock:
            mock.side_effect = RuntimeError("insert failed")

            with pytest.raises(RuntimeError, match="insert failed"):
                connector.insert_batch(
                    "test", "t1", ["id"], _make_data(300), batch_size=100, parallelism=4
                )

    def test_parallel_insert_single_thread_path(self):
        """parallelism=1 走单线程路径：不创建线程池。"""
        connector = _make_connector()
        threads_seen = set()

        with patch("unified_query_api.connectors.base.ProtocolHandler.insert_batch") as mock:
            def _fake_insert(conn, database, table_name, columns, data, batch_size, is_http, supports_transactions, is_native):
                rows = list(data)
                threads_seen.add(threading.get_ident())
                return len(rows), 1.0

            mock.side_effect = _fake_insert

            total, _ = connector.insert_batch(
                "test", "t1", ["id"], _make_data(100), batch_size=100, parallelism=1
            )

        assert total == 100
        assert len(threads_seen) == 1, "单线程路径应只在调用线程执行"

    def test_parallel_insert_returns_all_connections(self):
        """并行插入完成后所有连接归还（无泄漏）。"""
        connector = _make_connector()
        returned = []

        connector.return_connection = lambda conn: returned.append(conn)

        with patch("unified_query_api.connectors.base.ProtocolHandler.insert_batch") as mock:
            mock.return_value = (100, 1.0)
            connector.insert_batch(
                "test", "t1", ["id"], _make_data(400), batch_size=100, parallelism=4
            )

        assert len(returned) == 4, f"4 个批次应归还 4 次连接, 实际 {len(returned)}"
