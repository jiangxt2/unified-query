"""
表操作测试
"""
import pytest

from unified_query_api.connectors import ClickHouseConnector


@pytest.mark.integration
class TestTableOperations:
    """表操作测试"""

    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_test_config):
        """测试前置"""
        self.connector = ClickHouseConnector(clickhouse_test_config)
        yield

    def test_table_exists(self):
        """测试 table_exists - 检查表是否存在"""
        print("Testing table_exists")
        exists = self.connector.table_exists("example_db", "test_table")
        print(f"example_db.test_table exists: {exists}")
        assert exists

    def test_create_table(self):
        """测试 create_table - 创建自定义字段表"""
        print("Testing create_table with custom columns")
        columns = [
            {"name": "id", "type": "UInt32", "comment": "用户ID"},
            {"name": "name", "type": "String", "comment": "用户名"},
            {"name": "age", "type": "UInt32", "comment": "年龄"}
        ]
        self.connector.create_table("example_db", "test_python_table", columns, order_by="id")
        print("Table created")

        exists = self.connector.table_exists("example_db", "test_python_table")
        assert exists

    def test_describe_table(self):
        """测试 describe_table - 查看表结构"""
        print("Testing describe_table")
        schema = self.connector.describe_table("example_db", "test_table")
        print(f"Table schema: {schema}")
        assert len(schema) > 0
