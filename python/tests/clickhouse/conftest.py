"""Self-contained ClickHouse HTTP fixtures for the legacy integration tests."""

from __future__ import annotations

import pytest

from tests.integration.native_container import NativeClickHouseEnvironment
from unified_query.connectors import ClickHouseConnector
from unified_query.core.config import ClickHouseConfig
from unified_query.core.connection_pools import close_global_pools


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
            [1, "\u5f20\u4e09", 25, "\u5317\u4eac"],
            [2, "\u674e\u56db", 30, "\u4e0a\u6d77"],
            [3, "\u738b\u4e94", 28, "\u5e7f\u5dde"],
            [4, "\u8d75\u516d", 35, "\u6df1\u5733"],
            [5, "\u94b1\u4e03", 22, "\u676d\u5dde"],
            [6, "\u5b59\u516b", 40, "\u6210\u90fd"],
        ]
        connector.insert_batch("example_db", "test_table", ["id", "name", "age", "city"], seed_data)

        yield config
    finally:
        try:
            connector.execute_update("DROP DATABASE IF EXISTS example_db")
        finally:
            close_global_pools()
            environment.stop()
