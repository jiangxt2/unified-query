"""
Shared integration test fixtures.
Session-scoped fixtures manage connector lifecycles across integration tests.
Python tests manage pinned ClickHouse, Doris, MySQL, PostgreSQL, Hive, and
Gravitino containers without external Compose projects or JVM test processes.
"""

import os
import uuid

import pytest

from unified_query_api.connectors.clickhouse import ClickHouseConnector
from unified_query_api.connectors.doris import DorisConnector
from unified_query_api.connectors.mysql import MysqlConnector
from unified_query_api.connectors.postgresql import PostgresConnector
from unified_query_api.core.config import ClickHouseConfig, DorisConfig, MySQLConfig, PostgreSQLConfig
from unified_query_api.core.connection_pools import ConnectionPools, EngineType

from .doris_container import DorisEnvironment
from .hive_container import HiveEnvironment
from .native_container import (
    DockerException,
    NativeClickHouseEnvironment,
    external_native_endpoint_from_env,
    native_it_required,
    wait_for_native_endpoint,
)
from .relational_containers import (
    DockerException as RelationalDockerException,
)
from .relational_containers import (
    RelationalEnvironment,
    relational_it_required,
)


def _close_connector_pool(conn, config, engine: EngineType) -> None:
    """Close only the pool owned by one fixture connector."""
    protocol = getattr(config, "_normalized_protocol", None)
    conn.pool_manager.close_pool(
        engine,
        config.host,
        config.port,
        config.database,
        protocol=protocol,
    )


@pytest.fixture(scope="session")
def doris_endpoint():
    environment = DorisEnvironment()
    try:
        endpoint = environment.start()
    except Exception:
        environment.stop()
        raise
    else:
        yield endpoint
    finally:
        environment.stop()


@pytest.fixture(scope="session")
def doris_conn(doris_endpoint):
    """Self-contained Doris connector shared by all Python integration tests."""
    config = DorisConfig(
        host=doris_endpoint.host,
        port=doris_endpoint.port,
        username=doris_endpoint.username,
        password=doris_endpoint.password,
        database=doris_endpoint.database,
    )
    conn = DorisConnector(config)
    try:
        yield conn
    finally:
        _close_connector_pool(conn, config, EngineType.DORIS)


@pytest.fixture(scope="session")
def doris_metadata_it_password():
    """Provide a per-run safe password for Doris metadata privilege fixtures."""
    return os.getenv("UQ_DORIS_METADATA_IT_PASSWORD") or f"UQ_DORIS_METADATA_{uuid.uuid4().hex}"


@pytest.fixture(scope="session")
def clickhouse_conn(native_clickhouse_endpoint):
    """Self-contained ClickHouse connector shared by all Python integration tests."""
    config = ClickHouseConfig(
        host=native_clickhouse_endpoint.host,
        port=native_clickhouse_endpoint.port,
        username=native_clickhouse_endpoint.username,
        password=native_clickhouse_endpoint.password,
        database=native_clickhouse_endpoint.database,
        protocol="native",
    )
    conn = ClickHouseConnector(config)
    try:
        yield conn
    finally:
        _close_connector_pool(conn, config, EngineType.CLICKHOUSE)


@pytest.fixture(scope="session")
def native_clickhouse_endpoint():
    """Provide a ready native endpoint with an explicit owner and cleanup path."""
    mode = os.getenv("UQ_NATIVE_IT_MODE", "container").strip().lower()
    if mode == "external":
        endpoint = external_native_endpoint_from_env()
        try:
            wait_for_native_endpoint(endpoint)
        except Exception as exc:
            if native_it_required():
                raise
            pytest.skip(f"Configured external native endpoint is unavailable: {exc}")
        yield endpoint
        return
    if mode != "container":
        pytest.fail("UQ_NATIVE_IT_MODE must be 'container' or 'external'")

    environment = NativeClickHouseEnvironment()
    try:
        endpoint = environment.start()
    except DockerException as exc:
        if native_it_required():
            raise
        pytest.skip(f"Docker is unavailable for native IT: {exc}. Start Docker or set UQ_NATIVE_IT_MODE=external.")
    else:
        yield endpoint
    finally:
        environment.stop()


@pytest.fixture(scope="session")
def native_conn(native_clickhouse_endpoint):
    """Native connector shared by the native workflow tests."""
    config = ClickHouseConfig(
        host=native_clickhouse_endpoint.host,
        port=native_clickhouse_endpoint.port,
        username=native_clickhouse_endpoint.username,
        password=native_clickhouse_endpoint.password,
        database=native_clickhouse_endpoint.database,
        protocol="native",
    )
    conn = ClickHouseConnector(config)
    try:
        yield conn
    finally:
        _close_connector_pool(conn, config, EngineType.CLICKHOUSE)


@pytest.fixture(scope="session")
def hive_runtime():
    """Start exact Hive 4.2.0 + MySQL 8.4.10 infrastructure for Python IT."""
    environment = HiveEnvironment()
    try:
        endpoint = environment.start()
    except Exception:
        environment.stop()
        raise
    else:
        yield environment, endpoint
    finally:
        environment.stop()


@pytest.fixture(scope="session")
def hive_endpoint(hive_runtime):
    return hive_runtime[1]


@pytest.fixture(scope="session")
def hive_gravitino_endpoint(hive_runtime):
    return hive_runtime[0].start_gravitino()


@pytest.fixture(scope="session")
def relational_endpoints():
    """Start isolated MySQL and PostgreSQL services for Python IT."""
    environment = RelationalEnvironment()
    try:
        endpoints = environment.start()
    except RelationalDockerException as exc:
        if relational_it_required():
            raise
        pytest.skip(f"Docker is unavailable for relational IT: {exc}")
    else:
        yield endpoints
    finally:
        environment.stop()


@pytest.fixture(scope="session")
def relational_connectors(relational_endpoints):
    """Share one existing ConnectionPools manager across both new connectors."""
    pools = ConnectionPools(min_size=1, max_size=2, pool_timeout=0.2)
    mysql_config = MySQLConfig(
        host=relational_endpoints.mysql.host,
        port=relational_endpoints.mysql.port,
        username=relational_endpoints.mysql.username,
        password=relational_endpoints.mysql.password,
        database=relational_endpoints.mysql.database,
        ssl_mode="PREFERRED",
    )
    postgresql_config = PostgreSQLConfig(
        host=relational_endpoints.postgresql.host,
        port=relational_endpoints.postgresql.port,
        username=relational_endpoints.postgresql.username,
        password=relational_endpoints.postgresql.password,
        database=relational_endpoints.postgresql.database,
        schema_name="public",
        ssl_mode="disable",
    )
    connectors = {
        "mysql": MysqlConnector(mysql_config, pools),
        "postgresql": PostgresConnector(postgresql_config, pools),
    }
    try:
        yield connectors
    finally:
        pools.close_all_pools()
