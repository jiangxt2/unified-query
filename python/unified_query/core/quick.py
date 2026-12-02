"""
quick_query / quick_command minimal query entry points.

Run a query using a connection string and SQL statement.
Reuses the global ConnectionPools singleton and ProtocolHandler.

Connection string format:
    <engine>://[<user>:<password>@]<host>:<port>/<database>?user=<user>&password=<password>&timeout=30

Credentials may use URL userinfo or query parameters; query parameters take precedence.

Protocol inference for ClickHouse (Doris always uses MySQL):
    8123 -> http (HTTP)
    9000 -> native (ClickHouse native TCP)
    9004 -> mysql (MySQL wire)
"""

import logging
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlparse

from .config import ClickHouseConfig, DorisConfig, HiveConfig, MySQLConfig, PostgreSQLConfig
from .connection_pools import EngineType, close_global_pools, get_global_pools
from .exceptions import (
    ConnectionPoolExhaustedError,
    PoolClosedError,
    QueryExecutionError,
)

# Re-export close_global_pools for explicit cleanup scenarios
__all__ = ["quick_query", "quick_command", "parse_connection_string", "close_global_pools"]

logger = logging.getLogger(__name__)

# ClickHouse port-to-protocol mapping.
_PORT_PROTOCOL_MAP = {
    8123: "http",
    9000: "native",
    9004: "mysql",
}


def _parse_bool_parameter(value: str, name: str) -> bool:
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean value for {name}: {value!r}")


def parse_connection_string(url: str) -> Tuple[Any, EngineType]:
    """
    Parse a connection string and return (config, engine_type).

    Format:<engine>://[<user>:<password>@]<host>:<port>/<database>?user=<user>&password=<password>&timeout=30

    Credentials may use URL userinfo or query parameters; query parameters take precedence.

    When ?protocol=... is omitted, infer ClickHouse protocol from the port:
        8123 -> http (HTTP), 9000 -> native (native TCP),
        9004 -> mysql (MySQL wire). Doris always uses MySQL.

    Args:
        url: Connection string

    Returns:
        (config, engine_type)

    Raises:
        ValueError: Invalid URL, port, timeout, or engine configuration
    """
    parsed = urlparse(url)

    if not parsed.scheme or "://" not in url:
        raise ValueError("Missing engine scheme in connection string (e.g. clickhouse://...)")
    if not parsed.hostname:
        raise ValueError("Missing host in connection string")
    if not parsed.port:
        raise ValueError("Missing port in connection string")

    engine_name = parsed.scheme.lower()
    if engine_name == "postgres":
        engine_name = "postgresql"
    if engine_name not in ("clickhouse", "doris", "mysql", "postgresql", "hive"):
        raise ValueError(f"Unsupported engine: '{engine_name}'. Supported: clickhouse, doris, mysql, postgresql, hive")

    engine_type = EngineType(engine_name)

    # Parse database from path (strip leading /, use "default" when empty)
    default_database = {
        EngineType.POSTGRESQL: "postgres",
        EngineType.MYSQL: "test",
        EngineType.HIVE: "default",
    }.get(engine_type, "default")
    database = parsed.path.lstrip("/") or default_database

    # Parse query parameters
    qs = parse_qs(parsed.query, keep_blank_values=True)
    # parse_qs returns {key: [value1, value2, ...]}, take first value for each
    params = {k: v[0] if v else "" for k, v in qs.items()}

    default_username = {
        EngineType.CLICKHOUSE: "clickhouse",
        EngineType.DORIS: "root",
        EngineType.MYSQL: "root",
        EngineType.POSTGRESQL: "postgres",
        EngineType.HIVE: "hive",
    }.get(engine_type, "")
    authority_user = unquote(parsed.username) if parsed.username is not None else default_username
    authority_password = unquote(parsed.password) if parsed.password is not None else ""
    user = params.get("user", params.get("username", authority_user))
    password = params.get("password", authority_password)

    # Protocol inference
    protocol = params.get("protocol", None)
    if protocol is None and engine_type == EngineType.CLICKHOUSE:
        protocol = _PORT_PROTOCOL_MAP.get(parsed.port, "http")

    # Build config
    if engine_type == EngineType.CLICKHOUSE:
        config = ClickHouseConfig(
            host=parsed.hostname,
            port=parsed.port,
            username=user,
            password=password,
            database=database,
            protocol=protocol or "http",
        )
    elif engine_type == EngineType.DORIS:
        config = DorisConfig(
            host=parsed.hostname,
            port=parsed.port,
            username=user,
            password=password,
            database=database,
        )
    elif engine_type == EngineType.MYSQL:
        config = MySQLConfig(
            host=parsed.hostname,
            port=parsed.port,
            username=user,
            password=password,
            database=database,
            ssl_mode=params.get("ssl_mode", params.get("sslmode", "PREFERRED")),
            connect_timeout=int(params.get("timeout", "10")),
        )
    elif engine_type == EngineType.POSTGRESQL:
        config = PostgreSQLConfig(
            host=parsed.hostname,
            port=parsed.port,
            username=user,
            password=password,
            database=database,
            schema_name=params.get("schema", params.get("schema_name", "public")),
            ssl_mode=params.get("ssl_mode", params.get("sslmode", "disable")),
            connect_timeout=int(params.get("timeout", "10")),
        )
    else:
        use_ssl = _parse_bool_parameter(params.get("use_ssl", params.get("ssl", "false")), "use_ssl")
        verify_cert = _parse_bool_parameter(params.get("verify_cert", "true"), "verify_cert")
        config = HiveConfig(
            host=parsed.hostname,
            port=parsed.port,
            username=user,
            password=password,
            database=database,
            auth_mechanism=params.get("auth_mechanism", params.get("auth", "NOSASL")),
            transport_mode=params.get("transport_mode", params.get("transport", "binary")),
            http_path=params.get("http_path", "cliservice"),
            use_ssl=use_ssl,
            ca_cert=params.get("ca_cert") or None,
            verify_cert=verify_cert,
            connect_timeout=int(params.get("timeout", "10")),
            query_timeout=int(params.get("query_timeout", "0")),
        )

    logger.debug(
        f"Parsed connection: engine={engine_name}, host={parsed.hostname}, "
        f"port={parsed.port}, database={database}, protocol={protocol}"
    )

    return config, engine_type


def _get_is_http(config: Any, engine_type: EngineType) -> bool:
    """Whether HTTP is used."""
    return engine_type == EngineType.CLICKHOUSE and isinstance(config, ClickHouseConfig) and config.is_http_protocol


def _get_is_native(config: Any, engine_type: EngineType) -> bool:
    """Whether native TCP is used."""
    return engine_type == EngineType.CLICKHOUSE and isinstance(config, ClickHouseConfig) and config.is_native_protocol


# ------------------------------------------------------------------
#  Internal connection lifecycle shared by quick_query and quick_command
# ------------------------------------------------------------------


def _execute_with_connection(
    connection_string: str,
    sql: str,
    action_fn: Callable[..., Any],
    *,
    params: Optional[Dict[str, Any]] = None,
) -> Any:
    """Borrow a connection, run action_fn, return it, and handle errors.

    Share connection lifecycle logic between quick_query and quick_command,
    avoiding divergent finally/except behavior.

    Args:
        connection_string: Connection string
        sql: SQL statement for error context
        action_fn: Function with signature fn(conn, config, engine_type, is_http, is_native) -> Any
        params: Query parameter dictionary (optional)

    Returns:
        Return value of action_fn

    Raises:
        QueryExecutionError: action_fn failed
        PoolClosedError: The connection pool is closed
        ConnectionPoolExhaustedError: The connection pool is exhausted
        ValueError: Invalid connection string, engine/pool configuration, or execution parameters
    """
    config, engine_type = parse_connection_string(connection_string)
    pools = get_global_pools()
    is_http = _get_is_http(config, engine_type)
    is_native = _get_is_native(config, engine_type)

    conn = None
    try:
        conn = pools.get_connection(engine_type, config)
        return action_fn(conn, config, engine_type, is_http, is_native)
    except (ValueError, PoolClosedError, ConnectionPoolExhaustedError):
        raise
    except Exception as e:
        raise QueryExecutionError(f"Execution failed: {e}", sql=sql, engine=engine_type.value) from e
    finally:
        if conn is not None:
            try:
                pools.return_connection(engine_type, conn)
            except Exception as e:
                logger.warning(
                    f"Failed to return connection for {engine_type.value}: {e}",
                    exc_info=True,
                )


def quick_query(
    connection_string: str,
    sql: str,
    *,
    params: Optional[Dict[str, Any]] = None,
    timeout: float = 30.0,
) -> List[Tuple[Any, ...]]:
    """
    Execute a SELECT query and return result rows.

    Query using one connection string and one SQL statement.
    Repeated calls reuse the global connection pool.

    The quick API returns List[Tuple] rather than List[Dict] for simplicity.
    For column-name mappings,
    use the full API (ClickHouseConnector.execute_query also returns column names).

    Args:
        connection_string: Connection string: <engine>://<host>:<port>/<db>?user=...&password=...
        sql: SELECT SQL with %(name)s named parameters,
            adapted to HTTP, MySQL, and native driver protocols.
            Example:``"SELECT * FROM t WHERE id = %(id)s"``
        params: Query parameter dictionary for parameterized queries.
            HTTP binds via clickhouse-connect query(parameters=...);
            MySQL binds via cursor.execute(sql, params); native uses
            clickhouse-driver named parameters.
        timeout: Query timeout in seconds
            The timeout argument is currently not propagated; the pool uses a 30-second hard timeout.
            The argument is reserved for future timeout propagation.

    Returns:
        List of result rows, each a tuple

    Raises:
        QueryExecutionError: Query execution failed (SQL error, timeout, or engine error)
        PoolClosedError: The connection pool is closed
        ConnectionPoolExhaustedError: The connection pool is exhausted
        ValueError: Invalid connection string, engine/pool configuration, or execution parameters
    """

    def _do_query(conn, config, engine_type, is_http, is_native):
        # Import lazily to avoid circular dependencies.
        from ..connectors.protocol_handler import ProtocolHandler

        database = config.schema_name if engine_type == EngineType.POSTGRESQL else config.database
        dbapi_dialect = {
            EngineType.POSTGRESQL: "postgresql",
            EngineType.HIVE: "hive",
        }.get(engine_type, "mysql")
        results, _columns, _duration = ProtocolHandler.execute_query(
            conn,
            sql,
            database,
            params,
            is_http,
            is_native,
            dbapi_dialect,
            getattr(config, "query_timeout", 0),
        )
        # Convert dict rows returned by ProtocolHandler to tuples.
        if results and isinstance(results[0], dict):
            return [tuple(row.values()) for row in results]  # type: ignore[return-value]
        return results

    return _execute_with_connection(connection_string, sql, _do_query, params=params)


def quick_command(
    connection_string: str,
    sql: str,
    *,
    params: Optional[Dict[str, Any]] = None,
    timeout: float = 30.0,
) -> None:
    """
    Execute a DDL/DML command (CREATE/ALTER/DROP/INSERT/TRUNCATE, etc.).

    Args:
        connection_string: Connection string: <engine>://<host>:<port>/<db>?user=...&password=...
        sql: DDL/DML SQL with %(name)s named parameters.
            Example:``"INSERT INTO t VALUES (%(val)s)"``
        params: Query parameter dictionary for parameterized queries.
        timeout: Query timeout in seconds

    Raises:
        QueryExecutionError: Command execution failed (DDL/DML error, connection timeout, etc.)
        PoolClosedError: The connection pool is closed
        ConnectionPoolExhaustedError: The connection pool is exhausted
        ValueError: Invalid connection string, engine/pool configuration, or execution parameters
    """

    def _do_command(conn, config, engine_type, is_http, is_native):
        # Import lazily to avoid circular dependencies.
        from ..connectors.protocol_handler import ProtocolHandler

        supports_transactions = engine_type not in (EngineType.CLICKHOUSE, EngineType.HIVE)
        database = config.schema_name if engine_type == EngineType.POSTGRESQL else config.database
        dbapi_dialect = {
            EngineType.POSTGRESQL: "postgresql",
            EngineType.HIVE: "hive",
        }.get(engine_type, "mysql")
        ProtocolHandler.execute_update(
            conn,
            sql,
            database,
            params,
            is_http,
            supports_transactions,
            is_native,
            dbapi_dialect,
            getattr(config, "query_timeout", 0),
        )

    _execute_with_connection(connection_string, sql, _do_command, params=params)
