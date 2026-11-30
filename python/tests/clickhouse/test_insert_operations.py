"""
插入操作测试
"""
import pytest

from unified_query_api.connectors import ClickHouseConnector


@pytest.mark.integration
class TestInsertOperations:
    """插入操作测试"""

    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_test_config):
        """测试前置"""
        self.connector = ClickHouseConnector(clickhouse_test_config)
        yield

    def test_insert_batch(self):
        """测试 insert_batch - 批量插入多列数据"""
        print("Testing insert_batch")
        columns = ["id", "name", "age", "city"]
        data = [
            [1, "张三", 25, "北京"],
            [2, "李四", 30, "上海"],
            [3, "王五", 28, "广州"]
        ]
        inserted, duration = self.connector.insert_batch(
            "example_db", "test_table", columns, iter(data)
        )
        print(f"Inserted {inserted} rows in {duration:.2f}ms")
        assert inserted == 3

    def test_insert_batch_parallel(self):
        """测试 insert_batch - 多线程批量插入"""
        print("Testing insert_batch with parallelism")
        columns = ["id", "name", "age", "city"]
        data = [[i, f"user_{i}", 20 + (i % 50), f"city_{i % 10}"] for i in range(100, 200)]
        inserted, duration = self.connector.insert_batch(
            "example_db", "test_table", columns, iter(data),
            batch_size=50, parallelism=4
        )
        print(f"Multi-thread inserted {inserted} rows in {duration:.2f}ms")
        assert inserted == 100

    def test_insert_ids_batch(self):
        """测试 insert_ids_batch - 批量插入 ID"""
        print("Testing insert_ids_batch")

        # 先创建表
        id_columns = [{"name": "id", "type": "UInt32"}]
        self.connector.create_table("example_db", "test_id_table", id_columns, order_by="id")

        ids = [1, 2, 3, 4, 5]
        inserted, duration = self.connector.insert_ids_batch(
            "example_db", "test_id_table", ids
        )
        print(f"Inserted {inserted} ID rows in {duration:.2f}ms")
        assert inserted == 5
