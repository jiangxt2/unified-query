"""
ClickHouse 完整工作流集成测试（对标 Scala WorkflowIT）
"""

import time

import pytest


@pytest.mark.integration
class TestClickHouseWorkflow:
    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_conn):
        self.conn = clickhouse_conn

    def test_complete_workflow(self):
        """建表 → 插入 100 条 → 全量查询 → 分页查询 → 首行查询 → 删表"""
        table_name = f"it_wf_{int(time.time() * 1000)}"
        selected_table = f"{table_name}_selected"
        try:
            self.conn.create_table("default", table_name, [{"name": "id", "type": "UInt32"}], order_by="id")

            ids = list(range(1, 101))
            count, _ = self.conn.insert_ids_batch("default", table_name, ids)
            assert count == 100, f"expected 100 rows, got {count}"

            rows, _, _ = self.conn.execute_query(f"SELECT * FROM default.{table_name}")
            assert len(rows) == 100

            page, _, _ = self.conn.query_page(f"SELECT * FROM default.{table_name} ORDER BY id", 0, 10)
            assert len(page) == 10

            first = self.conn.query_first(f"SELECT * FROM default.{table_name} ORDER BY id")
            assert first is not None
            assert first["id"] == 1

            self.conn.create_table("default", selected_table, [{"name": "id", "type": "UInt32"}], order_by="id")
            self.conn.execute_update(
                f"INSERT INTO default.{selected_table} SELECT id FROM default.{table_name} WHERE id >= 99"
            )
            selected, _, _ = self.conn.execute_query(f"SELECT id FROM default.{selected_table} ORDER BY id")
            assert [row["id"] for row in selected] == [99, 100]

        finally:
            self.conn.execute_update(f"DROP TABLE IF EXISTS default.{selected_table}", "default")
            self.conn.execute_update(f"DROP TABLE IF EXISTS default.{table_name}", "default")
