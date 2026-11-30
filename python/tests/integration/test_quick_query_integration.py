"""
quick_query / quick_command 集成测试

需要运行中的 ClickHouse Docker 容器。
使用 @pytest.mark.integration 标记，仅在 ``pytest -m integration`` 时运行。

环境变量覆盖（CI 兼容）：
    QUICK_TEST_CH_HOST_A — 实例 A 的主机（默认 127.0.0.3）
    QUICK_TEST_CH_PORT_A — 实例 A 的端口（默认 8123）
    QUICK_TEST_CH_HOST_B — 实例 B 的主机（默认 127.0.0.2）
    QUICK_TEST_CH_PORT_B — 实例 B 的端口（默认 8123）
    QUICK_TEST_CH_USER   — 用户名（默认 clickhouse）
    QUICK_TEST_CH_PASS   — 密码（默认 clickhouse）
"""
import os
import time

import pytest

from unified_query_api import quick_command, quick_query
from unified_query_api.core.connection_pools import EngineType, get_global_pools
from unified_query_api.core.quick import parse_connection_string

# 连接字符串常量（通过环境变量覆盖，CI 兼容）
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
    """模块级别：只关闭本模块使用的 HTTP 池。"""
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
    """quick_query 基本功能测试"""

    def test_select_one(self):
        """SELECT 1 返回 [(1,)]"""
        rows = quick_query(CLICKHOUSE_URL_EMBER, "SELECT 1")
        assert rows == [(1,)]

    def test_select_multiple_rows(self):
        """SELECT 返回多行"""
        rows = quick_query(
            CLICKHOUSE_URL_EMBER,
            "SELECT number FROM system.numbers LIMIT 5"
        )
        assert len(rows) == 5
        assert rows[0] == (0,)
        assert rows[4] == (4,)

    def test_select_with_multiple_columns(self):
        """SELECT 多列返回多值 tuple"""
        rows = quick_query(
            CLICKHOUSE_URL_EMBER,
            "SELECT 1 AS a, 2 AS b, 'hello' AS c"
        )
        assert len(rows) == 1
        assert rows[0] == (1, 2, "hello")


@pytest.mark.external_integration
class TestQuickQueryConnectionReuse:
    """quick_query 连接复用测试"""

    def test_connection_reuse(self):
        """连续 10 次调用同一连接字符串复用连接池"""
        for i in range(10):
            rows = quick_query(CLICKHOUSE_URL_EMBER, f"SELECT {i}")
            assert rows[0] == (i,)


@pytest.mark.external_integration
class TestQuickQueryMultiInstance:
    """多实例隔离测试"""

    def test_different_instances_isolated(self):
        """两个 ClickHouse 实例创建不同的连接池"""
        rows_a = quick_query(CLICKHOUSE_URL_EMBER, "SELECT 1")
        rows_b = quick_query(CLICKHOUSE_URL_STORM, "SELECT 1")

        assert rows_a == [(1,)]
        assert rows_b == [(1,)]


@pytest.mark.external_integration
class TestQuickCommand:
    """quick_command DDL/DML 测试"""

    def test_create_and_drop_table(self):
        """创建临时表并删除"""
        table_name = f"test_quick_cmd_{int(time.time() * 1000)}"

        try:
            # 创建表
            quick_command(
                CLICKHOUSE_URL_EMBER,
                f"CREATE TABLE IF NOT EXISTS {table_name} (a Int32) ENGINE = Memory"
            )

            # 插入数据
            quick_command(
                CLICKHOUSE_URL_EMBER,
                f"INSERT INTO {table_name} VALUES (1), (2), (3)"
            )

            # 查询验证
            rows = quick_query(CLICKHOUSE_URL_EMBER, f"SELECT count() FROM {table_name}")
            assert rows[0][0] == 3
        finally:
            # 清理
            quick_command(CLICKHOUSE_URL_EMBER, f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.external_integration
class TestQuickQueryErrors:
    """quick_query 错误处理测试"""

    def test_syntax_error_raises(self):
        """SQL 语法错误抛出 QueryExecutionError"""
        from unified_query_api import QueryExecutionError

        with pytest.raises(QueryExecutionError):
            quick_query(CLICKHOUSE_URL_EMBER, "SELECTT 1")

    def test_invalid_connection_string(self):
        """无效连接字符串抛出 ValueError"""
        with pytest.raises(ValueError):
            quick_query("not-a-url", "SELECT 1")

    def test_unsupported_engine(self):
        """不支持的引擎抛出 ValueError"""
        with pytest.raises(ValueError, match="Unsupported engine"):
            quick_query("sqlite://host:3306/db?user=a&password=b", "SELECT 1")


@pytest.mark.external_integration
class TestQuickQueryParseConnectionString:
    """集成环境中的连接字符串解析验证"""

    def test_parse_real_connection_string(self):
        """解析真实的 ClickHouse 连接字符串"""
        config, engine_type = parse_connection_string(CLICKHOUSE_URL_EMBER)
        assert config.host == _CH_HOST_A
        assert config.port == int(_CH_PORT_A)
        assert config.database == "default"
        assert config.username == _CH_USER
        assert config.password == _CH_PASS
        assert config.is_http_protocol is True
