"""
Insert operation tests
"""
import pytest

from unified_query.connectors import ClickHouseConnector


@pytest.mark.integration
class TestInsertOperations:
    """Insert operation tests"""

    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_test_config):
        """Test setup"""
        self.connector = ClickHouseConnector(clickhouse_test_config)
        yield

    def test_insert_batch(self):
        """Insert batches of multi-column data"""
        print("Testing insert_batch")
        columns = ["id", "name", "age", "city"]
        data = [
            [1, "\u5f20\u4e09", 25, "\u5317\u4eac"],
            [2, "\u674e\u56db", 30, "\u4e0a\u6d77"],
            [3, "\u738b\u4e94", 28, "\u5e7f\u5dde"]
        ]
        inserted, duration = self.connector.insert_batch(
            "example_db", "test_table", columns, iter(data)
        )
        print(f"Inserted {inserted} rows in {duration:.2f}ms")
        assert inserted == 3

    def test_insert_batch_parallel(self):
        """Insert batches concurrently"""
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
        """Insert a batch of IDs"""
        print("Testing insert_ids_batch")

        # Create the table first.
        id_columns = [{"name": "id", "type": "UInt32"}]
        self.connector.create_table("example_db", "test_id_table", id_columns, order_by="id")

        ids = [1, 2, 3, 4, 5]
        inserted, duration = self.connector.insert_ids_batch(
            "example_db", "test_id_table", ids
        )
        print(f"Inserted {inserted} ID rows in {duration:.2f}ms")
        assert inserted == 5
