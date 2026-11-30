"""
quick_query / quick_command — 极简查询入口

提供一条连接字符串 + 一条 SQL 即可完成查询的零配置 API。
内部复用 ConnectionPools 全局单例 + ProtocolHandler，不引入新依赖。

连接字符串格式：
    <engine>://[<user>:<password>@]<host>:<port>/<database>?user=<user>&password=<password>&timeout=30

用户名和密码既可放在 URL userinfo，也可放在查询参数中；两者同时出现时查询参数优先。

协议推断规则（仅 ClickHouse，Doris 固定走 MySQL 协议）：
    8123 → http（HTTP 协议）
    9000 → native（ClickHouse native TCP 协议）
    9004 → mysql（MySQL wire 协议）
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

# 端口 → 协议推断映射（ClickHouse 三协议端口）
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
    解析连接字符串，返回 (config, engine_type)

    格式：<engine>://[<user>:<password>@]<host>:<port>/<database>?user=<user>&password=<password>&timeout=30

    用户名和密码支持 URL userinfo 与查询参数两种写法；查询参数优先于 userinfo。

    协议推断：当未显式指定 ?protocol=... 时，ClickHouse 按端口推断：
        8123 → http（HTTP 协议）, 9000 → native（native TCP 协议）,
        9004 → mysql（MySQL wire 协议）。Doris 固定 MySQL 协议。

    Args:
        url: 连接字符串

    Returns:
        (config, engine_type)

    Raises:
        ValueError: URL、端口、超时或引擎配置无效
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
    """判断是否使用 HTTP 协议"""
    return engine_type == EngineType.CLICKHOUSE and isinstance(config, ClickHouseConfig) and config.is_http_protocol


def _get_is_native(config: Any, engine_type: EngineType) -> bool:
    """判断是否使用 native TCP 协议"""
    return engine_type == EngineType.CLICKHOUSE and isinstance(config, ClickHouseConfig) and config.is_native_protocol


# ------------------------------------------------------------------
#  内部：连接生命周期管理（消除 quick_query / quick_command 间的重复）
# ------------------------------------------------------------------


def _execute_with_connection(
    connection_string: str,
    sql: str,
    action_fn: Callable[..., Any],
    *,
    params: Optional[Dict[str, Any]] = None,
) -> Any:
    """获取连接、执行 action_fn、归还连接。统一异常处理。

    提取 quick_query 和 quick_command 共用的连接生命周期逻辑，
    避免 finally/except 模式重复导致发散行为。

    Args:
        connection_string: 连接字符串
        sql: SQL 语句（用于错误消息上下文）
        action_fn: 执行函数，签名为 fn(conn, config, engine_type, is_http, is_native) -> Any
        params: 查询参数字典（可选）

    Returns:
        action_fn 的返回值

    Raises:
        QueryExecutionError: action_fn 执行失败
        PoolClosedError: 连接池已关闭
        ConnectionPoolExhaustedError: 连接池耗尽
        ValueError: 连接字符串、引擎/连接池配置或执行参数无效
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
    执行 SELECT 查询并返回结果行列表。

    极简入口：一条连接字符串 + 一条 SQL 即可完成查询。
    内部复用全局连接池，多次调用自动复用连接。

    返回 List[Tuple] 而非 List[Dict] 是刻意选择——quick 层以极简为首要目标，
    大多数"查一下数据"场景直接用 tuple 下标取值即可。如需列名映射，
    请使用完整 API（ClickHouseConnector.execute_query 返回包含列名的三元组）。

    Args:
        connection_string: 连接字符串，格式 <engine>://<host>:<port>/<db>?user=...&password=...
        sql: SELECT 查询语句。参数化使用 %(name)s 风格（命名参数），
            HTTP、MySQL 和 native 协议下均由驱动层统一适配，调用方无需关心差异。
            示例：``"SELECT * FROM t WHERE id = %(id)s"``
        params: 查询参数字典（用于参数化查询，防止 SQL 注入）。
            HTTP 协议下由 clickhouse-connect 的 query(parameters=...) 绑定；
            MySQL 协议下由 cursor.execute(sql, params) 绑定；native 协议下转为
            clickhouse-driver 支持的命名参数。
        timeout: 查询超时秒数
            ⚠️ 当前版本 timeout 参数尚未生效——底层连接池使用 30s 硬超时。
            预留此参数供后续版本实现超时传递。

    Returns:
        结果行列表，每行为 tuple

    Raises:
        QueryExecutionError: 查询执行失败（SQL 错误、超时、引擎返回错误等）
        PoolClosedError: 连接池已关闭
        ConnectionPoolExhaustedError: 连接池耗尽
        ValueError: 连接字符串、引擎/连接池配置或执行参数无效
    """

    def _do_query(conn, config, engine_type, is_http, is_native):
        # 延迟导入避免循环依赖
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
        # 将 dict 结果转为 tuple 列表（如果 ProtocolHandler 返回的是 dict）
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
    执行 DDL/DML 命令（CREATE/ALTER/DROP/INSERT/TRUNCATE 等）。

    Args:
        connection_string: 连接字符串，格式 <engine>://<host>:<port>/<db>?user=...&password=...
        sql: DDL/DML 语句。参数化使用 %(name)s 风格（命名参数）。
            示例：``"INSERT INTO t VALUES (%(val)s)"``
        params: 查询参数字典（用于参数化查询，防止 SQL 注入）。
        timeout: 查询超时秒数

    Raises:
        QueryExecutionError: 命令执行失败（DDL/DML 错误、连接超时等）
        PoolClosedError: 连接池已关闭
        ConnectionPoolExhaustedError: 连接池耗尽
        ValueError: 连接字符串、引擎/连接池配置或执行参数无效
    """

    def _do_command(conn, config, engine_type, is_http, is_native):
        # 延迟导入避免循环依赖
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
