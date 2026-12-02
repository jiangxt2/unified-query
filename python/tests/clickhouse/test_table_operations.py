"""
Table operation tests
"""
import pytest

from unified_query.connectors import ClickHouseConnector


@pytest.mark.integration
class TestTableOperations:
    """Table operation tests"""

    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_test_config):
        """Test setup"""
        self.connector = ClickHouseConnector(clickhouse_test_config)
        yield

    def test_table_exists(self):
        """Check whether a table exists"""
        print("Testing table_exists")
        exists = self.connector.table_exists("example_db", "test_table")
        print(f"example_db.test_table exists: {exists}")
        assert exists

    def test_create_table(self):
        """Create a table with custom columns"""
        print("Testing create_table with custom columns")
        columns = [
            {"name": "id", "type": "UInt32", "comment": "\u7528\u6237ID"},
            {"name": "name", "type": "String", "comment": "\u7528\u6237\u540d"},
            {"name": "age", "type": "UInt32", "comment": "\u5e74\u9f84"}
        ]
        self.connector.create_table("example_db", "test_python_table", columns, order_by="id")
        print("Table created")

        exists = self.connector.table_exists("example_db", "test_python_table")
        assert exists

    def test_describe_table(self):
        """Describe a table"""
        print("Testing describe_table")
        schema = self.connector.describe_table("example_db", "test_table")
        print(f"Table schema: {schema}")
        assert len(schema) > 0
