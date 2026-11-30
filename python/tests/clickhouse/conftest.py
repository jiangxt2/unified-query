"""Self-contained ClickHouse HTTP fixtures for the legacy integration tests."""

from __future__ import annotations

import pytest

from tests.integration.native_container import NativeClickHouseEnvironment
from unified_query_api.connectors import ClickHouseConnector
from unified_query_api.core.config import ClickHouseConfig
from unified_query_api.core.connection_pools import close_global_pools


@pytest.fixture(scope="session")
def clickhouse_test_config():
    """Start one dynamic-port ClickHouse instance for all legacy tests."""
    environment = NativeClickHouseEnvironment()
    endpoint = environment.start()
    config = ClickHouseConfig(
        host=endpoint.host,
        port=endpoint.http_port,
        username=endpoint.username,
        password=endpoint.password,
        database=endpoint.database,
        protocol="http",
    )
    connector = ClickHouseConnector(config)

    try:
        connector.execute_update("CREATE DATABASE IF NOT EXISTS example_db")

        columns = [
            {"name": "id", "type": "UInt32"},
            {"name": "name", "type": "String"},
            {"name": "age", "type": "UInt32"},
            {"name": "city", "type": "String"},
        ]
        connector.create_table("example_db", "test_table", columns, order_by="id")

        seed_data = [
            [1, "张三", 25, "北京"],
            [2, "李四", 30, "上海"],
            [3, "王五", 28, "广州"],
            [4, "赵六", 35, "深圳"],
            [5, "钱七", 22, "杭州"],
            [6, "孙八", 40, "成都"],
        ]
        connector.insert_batch("example_db", "test_table", ["id", "name", "age", "city"], seed_data)

        yield config
    finally:
        try:
            connector.execute_update("DROP DATABASE IF EXISTS example_db")
        finally:
            close_global_pools()
            environment.stop()
