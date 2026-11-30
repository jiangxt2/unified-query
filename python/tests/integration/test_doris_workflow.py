"""
Doris 完整工作流集成测试（对标 Scala WorkflowIT）
"""

import time

import pytest


@pytest.mark.integration
class TestDorisWorkflow:
    @pytest.fixture(autouse=True)
    def setup(self, doris_conn):
        self.conn = doris_conn

    def test_complete_workflow(self):
        """建表 → 插入 100 条 → 全量查询 → 分页查询 → 首行查询 → 删表"""
        table_name = f"it_wf_{int(time.time() * 1000)}"
        selected_table = f"{table_name}_selected"
        try:
            self.conn.create_table("test", table_name, [{"name": "id", "type": "Int"}], order_by="id")

            ids = list(range(1, 101))
            count, _ = self.conn.insert_ids_batch("test", table_name, ids)
            assert count == 100, f"expected 100 rows, got {count}"

            # 全量查询（execute_query 返回 (rows, columns, duration)）
            rows, _, _ = self.conn.execute_query(f"SELECT * FROM test.{table_name}")
            assert len(rows) == 100

            # 分页查询
            page, _, _ = self.conn.query_page(f"SELECT * FROM test.{table_name} ORDER BY id", 0, 10)
            assert len(page) == 10

            # 首行查询
            first = self.conn.query_first(f"SELECT * FROM test.{table_name} ORDER BY id")
            assert first is not None
            assert first["id"] == 1

            self.conn.create_table("test", selected_table, [{"name": "id", "type": "Int"}], order_by="id")
            self.conn.execute_update(
                f"INSERT INTO test.{selected_table} SELECT id FROM test.{table_name} WHERE id >= 99"
            )
            selected, _, _ = self.conn.execute_query(f"SELECT id FROM test.{selected_table} ORDER BY id")
            assert [row["id"] for row in selected] == [99, 100]

        finally:
            self.conn.execute_update(f"DROP TABLE IF EXISTS test.{selected_table}", "test")
            self.conn.execute_update(f"DROP TABLE IF EXISTS test.{table_name}", "test")
