"""
RoaringBitmap 集成测试（对标 Scala RoaringBitmapIT）
"""
import time

import pytest

try:
    from pyroaring import BitMap
    HAS_PYROARING = True
except ImportError:
    HAS_PYROARING = False


@pytest.mark.integration
class TestRoaringBitmap:

    @pytest.fixture(autouse=True)
    def setup(self, doris_conn, clickhouse_conn):
        self.doris = doris_conn
        self.clickhouse = clickhouse_conn

    @pytest.mark.skipif(not HAS_PYROARING, reason="pyroaring not installed")
    def test_small_dataset_doris(self):
        """小数据集（10 条）串行插入 Doris"""
        table_name = f"it_rb_{int(time.time() * 1000)}"
        bitmap = BitMap(range(1, 11))
        try:
            self.doris.create_table("test", table_name, [
                {"name": "id", "type": "Int"}
            ], order_by="id")

            count, _ = self.doris.insert_roaring_bitmap(
                "test", table_name, bitmap, batch_size=100, parallelism=1)
            assert count == 10, f"expected 10, got {count}"

            rows, _, _ = self.doris.execute_query(
                f"SELECT COUNT(*) AS cnt FROM test.{table_name}")
            assert rows[0]["cnt"] == 10
        finally:
            self.doris.execute_update(
                f"DROP TABLE IF EXISTS test.{table_name}", "test")

    @pytest.mark.skipif(not HAS_PYROARING, reason="pyroaring not installed")
    def test_large_dataset_clickhouse(self):
        """大数据集（1000 条）并行插入 ClickHouse（parallelism=2）"""
        table_name = f"it_rb_{int(time.time() * 1000)}"
        bitmap = BitMap(range(1, 1001))
        try:
            self.clickhouse.create_table("default", table_name, [
                {"name": "id", "type": "UInt32"}
            ], order_by="id")

            count, _ = self.clickhouse.insert_roaring_bitmap(
                "default", table_name, bitmap, batch_size=100, parallelism=2)
            assert count == 1000, f"expected 1000, got {count}"

            rows, _, _ = self.clickhouse.execute_query(
                f"SELECT COUNT(*) AS cnt FROM default.{table_name}")
            assert rows[0]["cnt"] == 1000
        finally:
            self.clickhouse.execute_update(
                f"DROP TABLE IF EXISTS default.{table_name}", "default")

    def test_pure_int_list_fallback(self, clickhouse_conn):
        """无 pyroaring 时使用 insert_ids_batch 回退"""
        table_name = f"it_rb_fb_{int(time.time() * 1000)}"
        try:
            clickhouse_conn.create_table("default", table_name, [
                {"name": "id", "type": "UInt32"}
            ], order_by="id")

            count, _ = clickhouse_conn.insert_ids_batch(
                "default", table_name, list(range(1, 11)))
            assert count == 10
        finally:
            clickhouse_conn.execute_update(
                f"DROP TABLE IF EXISTS default.{table_name}", "default")
