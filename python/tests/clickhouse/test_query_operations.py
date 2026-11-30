"""
查询操作测试
"""
import pytest

from unified_query_api.connectors import ClickHouseConnector


@pytest.mark.integration
class TestQueryOperations:
    """查询操作测试"""

    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_test_config):
        """测试前置"""
        self.connector = ClickHouseConnector(clickhouse_test_config)
        yield

    def test_execute_query(self):
        """测试 execute_query - 查询全部"""
        print("Testing execute_query")
        results, columns, duration = self.connector.execute_query(
            "SELECT * FROM example_db.test_table LIMIT 5"
        )
        print(f"Query returned {len(results)} rows in {duration:.2f}ms")
        assert len(results) > 0

    def test_query_first(self):
        """测试 query_first - 查询第一行"""
        print("Testing query_first")
        result = self.connector.query_first(
            "SELECT * FROM example_db.test_table LIMIT 1"
        )
        print(f"query_first result: {result}")
        assert result is not None

    def test_query_page(self):
        """测试 query_page - 分页查询"""
        print("Testing query_page")
        results, columns, duration = self.connector.query_page(
            "SELECT * FROM example_db.test_table",
            offset=0, limit=5
        )
        print(f"Page query returned {len(results)} rows")
        assert len(results) <= 5

    def test_query_iterator(self):
        """测试 query_iterator - 流式查询"""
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
        """测试 query_consume - 回调式流式查询"""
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
        """测试 execute_query 通过 database 参数切换库（HTTP 协议）"""
        print("Testing execute_query with database parameter")
        results, columns, duration = self.connector.execute_query(
            "SELECT * FROM test_table LIMIT 5",
            database="example_db"
        )
        print(f"Query returned {len(results)} rows")
        assert len(results) > 0
        assert len(results) <= 5

    def test_query_iterator_with_database_parameter(self):
        """测试 query_iterator 通过 database 参数切换库（HTTP 协议）"""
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
        """测试 database 切换不会污染连接池中的其他连接"""
        print("Testing database state not pooled")
        # 先使用 database 参数切换到 example_db
        results1, _, _ = self.connector.execute_query(
            "SELECT currentDatabase() as db",
            database="example_db"
        )
        assert results1[0]["db"] == "example_db"

        # 再取连接时不传 database，应恢复到配置默认库
        results2, _, _ = self.connector.execute_query(
            "SELECT currentDatabase() as db"
        )
        assert results2[0]["db"] == "default"

    def test_explain_query(self):
        """测试 explain_query - 获取执行计划"""
        print("Testing explain_query")
        plan = self.connector.explain_query(
            "SELECT * FROM example_db.test_table"
        )
        print(f"Execution plan: {plan[:100]}...")
        assert len(plan) > 0
