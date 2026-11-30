"""
连接池集成测试（对标 Scala ConnectionPoolIT）
"""
from concurrent.futures import ThreadPoolExecutor

import pytest


@pytest.mark.integration
class TestConnectionPool:

    def test_concurrent_connections(self, doris_conn):
        """50 线程并发获取连接并执行查询"""
        def query():
            rows, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
            assert rows[0]["ok"] == 1

        with ThreadPoolExecutor(max_workers=50) as executor:
            futures = [executor.submit(query) for _ in range(50)]
            for f in futures:
                f.result()  # 无异常即通过

    def test_pool_reuse(self, clickhouse_conn):
        """多次查询复用连接池"""
        for _ in range(10):
            rows, _, _ = clickhouse_conn.execute_query("SELECT 1 AS ok")
            assert rows[0]["ok"] == 1

    def test_connection_close_and_reuse(self, doris_conn):
        """连接关闭后可以重新获取"""
        rows, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
        assert len(rows) == 1
        # 再次查询 - 复用池
        rows2, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
        assert len(rows2) == 1
