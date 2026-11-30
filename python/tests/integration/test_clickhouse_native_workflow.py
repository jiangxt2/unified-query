"""
ClickHouse native TCP 协议集成测试

通过版本清单指定的独立 ClickHouse 容器验证 native 协议完整工作流：
建表 → 批量插入 → 全量查询 → 分页查询 → 首行查询 → 流式迭代 → 删表
"""
import logging
import time
from contextlib import contextmanager
from typing import Iterator

import pytest

logger = logging.getLogger(__name__)


@contextmanager
def _cleanup_after(conn, drop_sql: str, database: str) -> Iterator[None]:
    """Clean test data without masking the assertion or query failure."""
    try:
        yield
    except BaseException:
        try:
            conn.execute_update(drop_sql, database)
        except Exception:
            logger.exception("Native IT cleanup failed after the primary test failure")
        raise
    else:
        conn.execute_update(drop_sql, database)


@pytest.mark.integration
class TestClickHouseNativeWorkflow:
    """ClickHouse native TCP 协议工作流测试。"""

    def test_complete_workflow(self, native_conn):
        """建表 → 批量插入 → 查询 → 分页 → 首行 → 流式 → 删表"""
        table_name = f"it_native_wf_{int(time.time() * 1000)}"
        with _cleanup_after(
            native_conn,
            f"DROP TABLE IF EXISTS default.{table_name}",
            "default",
        ):
            native_conn.create_table("default", table_name, [
                {"name": "id", "type": "UInt32"}
            ], order_by="id")

            ids = list(range(1, 101))
            count, _ = native_conn.insert_ids_batch("default", table_name, ids)
            assert count == 100, f"expected 100 rows, got {count}"

            rows, _, _ = native_conn.execute_query(f"SELECT * FROM default.{table_name}")
            assert len(rows) == 100, f"全量查询应返回 100 行, got {len(rows)}"

            page, _, _ = native_conn.query_page(
                f"SELECT * FROM default.{table_name} ORDER BY id", 0, 10)
            assert len(page) == 10, f"分页应返回 10 行, got {len(page)}"

            first = native_conn.query_first(
                f"SELECT * FROM default.{table_name} ORDER BY id")
            assert first is not None
            assert first["id"] == 1, f"首行 id 应为 1, got {first}"

            # 流式迭代：逐行消费不一次性加载
            consumed = 0
            for row in native_conn.query_iterator(
                    f"SELECT * FROM default.{table_name} ORDER BY id"):
                consumed += 1
                assert "id" in row
            assert consumed == 100, f"流式应消费 100 行, got {consumed}"

    def test_database_switch_unqualified_table(self, native_conn):
        """database 参数真实切换会话：非限定表名在新库执行。"""
        db_name = f"it_native_db_{int(time.time() * 1000)}"
        table_name = f"it_native_unq_{int(time.time() * 1000)}"
        with _cleanup_after(
            native_conn,
            f"DROP DATABASE IF EXISTS {db_name}",
            "default",
        ):
            native_conn.execute_update(f"CREATE DATABASE IF NOT EXISTS {db_name}", "default")

            # 在 db_name 库建表（非限定表名，依赖 USE 切换生效）
            native_conn.create_table(db_name, table_name, [
                {"name": "id", "type": "UInt32"}
            ], order_by="id")

            # 非限定表名 + database 参数 → 必须真实命中 db_name 库
            rows, _, _ = native_conn.execute_query(
                f"SELECT * FROM {table_name}", database=db_name)
            assert rows == [], f"非限定表名查询应在新库执行, got {rows}"

            # 插入后同样经 database 参数可见
            count, _ = native_conn.insert_ids_batch(db_name, table_name, [1, 2, 3])
            assert count == 3
            rows, _, _ = native_conn.execute_query(
                f"SELECT COUNT(*) AS cnt FROM {table_name}", database=db_name)
            assert rows[0]["cnt"] == 3, f"新库应含 3 行, got {rows}"

    def test_insert_batch_multi_column(self, native_conn):
        """native 多列批量插入：数据完整性 + 无重复。"""
        table_name = f"it_native_batch_{int(time.time() * 1000)}"
        with _cleanup_after(
            native_conn,
            f"DROP TABLE IF EXISTS default.{table_name}",
            "default",
        ):
            native_conn.create_table("default", table_name, [
                {"name": "id", "type": "UInt32"},
                {"name": "name", "type": "String"},
                {"name": "age", "type": "UInt32"},
            ], order_by="id")

            data = [[i, f"user_{i}", 20 + (i % 50)] for i in range(1, 501)]
            count, _ = native_conn.insert_batch(
                "default", table_name, ["id", "name", "age"], iter(data))
            assert count == 500, f"应插入 500 行, got {count}"

            rows, _, _ = native_conn.execute_query(
                f"SELECT COUNT(*) AS cnt FROM default.{table_name}")
            assert rows[0]["cnt"] == 500, f"COUNT 应为 500, got {rows}"

            distinct, _, _ = native_conn.execute_query(
                f"SELECT COUNT(DISTINCT id) AS cnt FROM default.{table_name}")
            assert distinct[0]["cnt"] == 500, "批量插入不应产生重复 id"
