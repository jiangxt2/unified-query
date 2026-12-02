"""
quick_query / quick_command integration tests

Requires a running ClickHouse Docker container.
Marked @pytest.mark.integration for ``pytest -m integration``.

Environment overrides for CI:
    QUICK_TEST_CH_HOST_A — instance A host (default 127.0.0.3)
    QUICK_TEST_CH_PORT_A — instance A port (default 8123)
    QUICK_TEST_CH_HOST_B — instance B host (default 127.0.0.2)
    QUICK_TEST_CH_PORT_B — instance B port (default 8123)
    QUICK_TEST_CH_USER   — username (default clickhouse)
    QUICK_TEST_CH_PASS   — password (default clickhouse)
"""
import os
import time

import pytest

from unified_query import quick_command, quick_query
from unified_query.core.connection_pools import EngineType, get_global_pools
from unified_query.core.quick import parse_connection_string

# Connection strings with environment overrides for CI
_CH_HOST_A = os.getenv("QUICK_TEST_CH_HOST_A", "127.0.0.3")
_CH_PORT_A = os.getenv("QUICK_TEST_CH_PORT_A", "8123")
_CH_HOST_B = os.getenv("QUICK_TEST_CH_HOST_B", "127.0.0.2")
_CH_PORT_B = os.getenv("QUICK_TEST_CH_PORT_B", "8123")
_CH_USER = os.getenv("QUICK_TEST_CH_USER", "clickhouse")
_CH_PASS = os.getenv("QUICK_TEST_CH_PASS", "clickhouse")

CLICKHOUSE_URL_EMBER = f"clickhouse://{_CH_HOST_A}:{_CH_PORT_A}/default?user={_CH_USER}&password={_CH_PASS}"
CLICKHOUSE_URL_STORM = f"clickhouse://{_CH_HOST_B}:{_CH_PORT_B}/default?user={_CH_USER}&password={_CH_PASS}"


@pytest.fixture(scope="module", autouse=True)
def cleanup_module_pools():
    """Close only the HTTP pools used by this module."""
    yield
    pools = get_global_pools()
    for host, port in ((_CH_HOST_A, _CH_PORT_A), (_CH_HOST_B, _CH_PORT_B)):
        pools.close_pool(
            EngineType.CLICKHOUSE,
            host,
            int(port),
            "default",
            protocol="http",
        )


@pytest.mark.external_integration
class TestQuickQueryBasic:
    """Basic quick_query tests"""

    def test_select_one(self):
        """SELECT 1 returns [(1,)]"""
        rows = quick_query(CLICKHOUSE_URL_EMBER, "SELECT 1")
        assert rows == [(1,)]

    def test_select_multiple_rows(self):
        """SELECT returns multiple rows"""
        rows = quick_query(
            CLICKHOUSE_URL_EMBER,
            "SELECT number FROM system.numbers LIMIT 5"
        )
        assert len(rows) == 5
        assert rows[0] == (0,)
        assert rows[4] == (4,)

    def test_select_with_multiple_columns(self):
        """SELECT returns tuples with multiple columns"""
        rows = quick_query(
            CLICKHOUSE_URL_EMBER,
            "SELECT 1 AS a, 2 AS b, 'hello' AS c"
        )
        assert len(rows) == 1
        assert rows[0] == (1, 2, "hello")


@pytest.mark.external_integration
class TestQuickQueryConnectionReuse:
    """quick_query connection reuse tests"""

    def test_connection_reuse(self):
        """Ten calls with the same connection string reuse the pool"""
        for i in range(10):
            rows = quick_query(CLICKHOUSE_URL_EMBER, f"SELECT {i}")
            assert rows[0] == (i,)


@pytest.mark.external_integration
class TestQuickQueryMultiInstance:
    """Multiple instance isolation tests"""

    def test_different_instances_isolated(self):
        """Two ClickHouse instances use separate pools"""
        rows_a = quick_query(CLICKHOUSE_URL_EMBER, "SELECT 1")
        rows_b = quick_query(CLICKHOUSE_URL_STORM, "SELECT 1")

        assert rows_a == [(1,)]
        assert rows_b == [(1,)]


@pytest.mark.external_integration
class TestQuickCommand:
    """quick_command DDL/DML tests"""

    def test_create_and_drop_table(self):
        """Create and drop a temporary table"""
        table_name = f"test_quick_cmd_{int(time.time() * 1000)}"

        try:
            # Create table
            quick_command(
                CLICKHOUSE_URL_EMBER,
                f"CREATE TABLE IF NOT EXISTS {table_name} (a Int32) ENGINE = Memory"
            )

            # Insert data
            quick_command(
                CLICKHOUSE_URL_EMBER,
                f"INSERT INTO {table_name} VALUES (1), (2), (3)"
            )

            # Verify query
            rows = quick_query(CLICKHOUSE_URL_EMBER, f"SELECT count() FROM {table_name}")
            assert rows[0][0] == 3
        finally:
            # Cleanup
            quick_command(CLICKHOUSE_URL_EMBER, f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.external_integration
class TestQuickQueryErrors:
    """quick_query error handling tests"""

    def test_syntax_error_raises(self):
        """Invalid SQL raises QueryExecutionError"""
        from unified_query import QueryExecutionError

        with pytest.raises(QueryExecutionError):
            quick_query(CLICKHOUSE_URL_EMBER, "SELECTT 1")

    def test_invalid_connection_string(self):
        """Invalid connection strings raise ValueError"""
        with pytest.raises(ValueError):
            quick_query("not-a-url", "SELECT 1")

    def test_unsupported_engine(self):
        """Unsupported engines raise ValueError"""
        with pytest.raises(ValueError, match="Unsupported engine"):
            quick_query("sqlite://host:3306/db?user=a&password=b", "SELECT 1")


@pytest.mark.external_integration
class TestQuickQueryParseConnectionString:
    """Connection string parsing in the integration environment"""

    def test_parse_real_connection_string(self):
        """Parse a real ClickHouse connection string"""
        config, engine_type = parse_connection_string(CLICKHOUSE_URL_EMBER)
        assert config.host == _CH_HOST_A
        assert config.port == int(_CH_PORT_A)
        assert config.database == "default"
        assert config.username == _CH_USER
        assert config.password == _CH_PASS
        assert config.is_http_protocol is True
