"""
Query operation tests
"""
import pytest

from unified_query.connectors import ClickHouseConnector


@pytest.mark.integration
class TestQueryOperations:
    """Query operation tests"""

    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_test_config):
        """Test setup"""
        self.connector = ClickHouseConnector(clickhouse_test_config)
        yield

    def test_execute_query(self):
        """Query all rows with execute_query"""
        print("Testing execute_query")
        results, columns, duration = self.connector.execute_query(
            "SELECT * FROM example_db.test_table LIMIT 5"
        )
        print(f"Query returned {len(results)} rows in {duration:.2f}ms")
        assert len(results) > 0

    def test_query_first(self):
        """Query the first row with query_first"""
        print("Testing query_first")
        result = self.connector.query_first(
            "SELECT * FROM example_db.test_table LIMIT 1"
        )
        print(f"query_first result: {result}")
        assert result is not None

    def test_query_page(self):
        """Query a page with query_page"""
        print("Testing query_page")
        results, columns, duration = self.connector.query_page(
            "SELECT * FROM example_db.test_table",
            offset=0, limit=5
        )
        print(f"Page query returned {len(results)} rows")
        assert len(results) <= 5

    def test_query_iterator(self):
        """Stream rows with query_iterator"""
        print("Testing query_iterator")
        rows = []
        with self.connector.query_iterator(
            "SELECT * FROM example_db.test_table LIMIT 5"
        ) as iterator:
            for row in iterator:
                rows.append(row)
        print(f"query_iterator returned {len(rows)} rows")
        assert len(rows) <= 5
        assert len(rows) > 0
        assert isinstance(rows[0], dict)

    def test_query_consume(self):
        """Stream rows through a query_consume callback"""
        print("Testing query_consume")
        rows = []

        def collect(row):
            rows.append(row)

        self.connector.query_consume(
            "SELECT * FROM example_db.test_table LIMIT 5",
            consume_row=collect
        )
        print(f"query_consume processed {len(rows)} rows")
        assert len(rows) <= 5
        assert len(rows) > 0
        assert isinstance(rows[0], dict)

    def test_execute_query_with_database_parameter(self):
        """Switch databases with execute_query over HTTP"""
        print("Testing execute_query with database parameter")
        results, columns, duration = self.connector.execute_query(
            "SELECT * FROM test_table LIMIT 5",
            database="example_db"
        )
        print(f"Query returned {len(results)} rows")
        assert len(results) > 0
        assert len(results) <= 5

    def test_query_iterator_with_database_parameter(self):
        """Switch databases with query_iterator over HTTP"""
        print("Testing query_iterator with database parameter")
        rows = []
        with self.connector.query_iterator(
            "SELECT * FROM test_table LIMIT 5",
            database="example_db"
        ) as iterator:
            for row in iterator:
                rows.append(row)
        print(f"query_iterator returned {len(rows)} rows")
        assert len(rows) > 0
        assert len(rows) <= 5
        assert isinstance(rows[0], dict)

    def test_database_state_not_pooled(self):
        """Database switching does not contaminate other pooled connections"""
        print("Testing database state not pooled")
        # Switch to example_db using the database argument.
        results1, _, _ = self.connector.execute_query(
            "SELECT currentDatabase() as db",
            database="example_db"
        )
        assert results1[0]["db"] == "example_db"

        # A later borrow without database should restore the configured default.
        results2, _, _ = self.connector.execute_query(
            "SELECT currentDatabase() as db"
        )
        assert results2[0]["db"] == "default"

    def test_explain_query(self):
        """Get an execution plan with explain_query"""
        print("Testing explain_query")
        plan = self.connector.explain_query(
            "SELECT * FROM example_db.test_table"
        )
        print(f"Execution plan: {plan[:100]}...")
        assert len(plan) > 0
