"""
基础连接器类

提供通用的数据库操作逻辑，根据引擎类型自动生成对应的 SQL
"""

import logging
import time
from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

from ..core.connection_pools import ConnectionPools, EngineType, get_global_pools
from ..core.events import (
    QueryEvent,
    QueryEventListener,
    _compute_sql_hash,
    _gen_query_id,
    sanitize_sql_preview,
)
from ..core.resource_estimate import (
    QueryResourceEstimate,
    estimate_clickhouse,
    parse_doris_plan,
)
from ..core.sql_safe import (
    escape_postgresql_string_literal,
    escape_sql_string_literal,
    validate_identifier,
    validate_sql_type,
)
from .protocol_handler import ProtocolHandler

logger = logging.getLogger(__name__)


# ==================== 内部类：查询迭代器 ====================


class _QueryIterator:
    """
    查询结果迭代器（内部类）

    实现迭代器协议和上下文管理器协议，用于流式处理查询结果。
    连接和游标会保持打开状态直到迭代完成或显式关闭。
    """

    def __init__(self, connector, sql: str, database: Optional[str], params: Optional[Sequence[Any]], fetch_size: int):
        self.connector = connector
        self.sql = sql
        self.database = database
        self.params = params
        self.fetch_size = fetch_size
        self._is_http = connector._is_http
        self._is_native = connector._is_native
        self._dbapi_dialect = connector._dbapi_dialect

        self.conn = None
        self.cursor = None
        self._stream = None
        self._stream_context = None
        self._columns = []
        self._started = False
        self._closed = False
        self._row_count = 0
        self._native_stream_exhausted = False
        self._hive_operation_exhausted = False
        self._start_time: Optional[float] = None
        self._error: Optional[str] = None  # 非空表示迭代过程中发生了异常

        # 事件追踪
        self._event_base = connector._build_event_base("before", sql, database)

        sql_preview = sql[:100] + "..." if len(sql) > 100 else sql
        logger.debug(
            f"QueryIterator created: sql='{sql_preview}', "
            f"database={database}, fetch_size={fetch_size}, is_http={self._is_http}"
        )

    def _start(self):
        """延迟初始化：获取连接并执行查询"""
        if self._started:
            return

        try:
            self.conn = self.connector.get_connection()

            if self.database:
                safe_database = validate_identifier(self.database, "database")
                if self._is_http:
                    # ClickHouse HTTP 协议无 session 状态，通过 client.database 设置默认库
                    self.conn.database = safe_database
                elif self._is_native:
                    # native 会话有状态：connection.database 仅客户端记账，必须 USE 真实切换
                    self.conn.execute(f"USE {safe_database}")
                elif self._dbapi_dialect in ("postgresql", "hive"):
                    # DB-API scope is set on the query cursor below.
                    pass
                else:
                    cursor_temp = self.conn.cursor()
                    cursor_temp.execute(f"USE {safe_database}")
                    cursor_temp.close()

            if self._is_http:
                self._stream = self.conn.query_rows_stream(self.sql, parameters=self.params)
                self._stream_context = self._stream.__enter__()
                self._columns = list(self._stream.source.column_names)
            elif self._is_native:
                # native 流式：with_column_types=True 时迭代首元素为列信息 [(name, type), ...]
                # 位置参数（%s）先转命名参数，避免被驱动当作 INSERT 数据
                self.sql, self.params = ProtocolHandler._native_bind_params(self.sql, self.params)
                self._stream = self.conn.execute_iter(self.sql, params=self.params, with_column_types=True)
                first = next(self._stream)
                self._columns = [c[0] for c in first]
            else:
                if self._dbapi_dialect in ("postgresql", "hive"):
                    self.cursor = self.conn.cursor()
                    if self.database:
                        safe_database = validate_identifier(self.database, "database")
                        if self._dbapi_dialect == "postgresql":
                            self.cursor.execute(f'SET LOCAL search_path TO "{safe_database}"')
                        else:
                            self.cursor.execute(f"USE `{safe_database}`")
                else:
                    self.cursor = self.conn.cursor(dictionary=True)
                self.cursor.arraysize = self.fetch_size

                if self._dbapi_dialect == "hive":
                    timeout = getattr(self.connector.config, "query_timeout", 0)
                    configuration = {"hive.query.timeout.seconds": str(timeout)} if timeout > 0 else None
                    ProtocolHandler._validate_hive_params(self.sql, self.params)
                    self.cursor.execute(self.sql, self.params, configuration=configuration)
                elif self.params is not None:
                    self.cursor.execute(self.sql, self.params)
                else:
                    self.cursor.execute(self.sql)
                if self._dbapi_dialect == "hive":
                    self._columns = [description[0].split(".")[-1] for description in (self.cursor.description or [])]

            self._started = True
            self._start_time = time.time()
            self.connector._fire_event(self._event_base)
            logger.debug("QueryIterator started: connection and cursor initialized")

        except Exception as e:
            self.close()
            raise RuntimeError(f"Failed to start query iterator: {e}")

    def __iter__(self):
        return self

    def __next__(self) -> Dict[str, Any]:
        if self._closed:
            raise StopIteration

        if not self._started:
            self._start()

        try:
            if self._is_http or self._is_native:
                try:
                    row_tuple = next(self._stream_context if self._is_http else self._stream)
                except StopIteration:
                    if self._is_native:
                        self._native_stream_exhausted = True
                    logger.debug(f"QueryIterator exhausted: processed {self._row_count} rows")
                    self.close()
                    raise StopIteration
                row = dict(zip(self._columns, row_tuple))
            else:
                row = self.cursor.fetchone()

                if row is None:
                    if self._dbapi_dialect == "hive":
                        self._hive_operation_exhausted = True
                    logger.debug(f"QueryIterator exhausted: processed {self._row_count} rows")
                    self.close()
                    raise StopIteration

                if self._dbapi_dialect == "hive" and not isinstance(row, dict):
                    row = dict(zip(self._columns, row))

            self._row_count += 1
            return row
        except StopIteration:
            raise
        except Exception as e:
            self._error = type(e).__name__
            self.close()
            raise

    def close(self):
        if self._closed:
            return

        if self._dbapi_dialect == "hive" and self.cursor is not None and not self._hive_operation_exhausted:
            try:
                self.cursor.cancel_operation()
            except Exception as e:
                logger.debug(f"Error cancelling abandoned Hive operation: {e}")

        # native 流式：若迭代未耗尽（借用者放弃/异常退出），驱动 socket 仍处于
        # 查询执行状态，必须断开连接（下次 execute 驱动自动重连），否则回池后
        # 下一借用者会遇 PartiallyConsumedQueryError 或读到残留数据
        if self._is_native and self._stream is not None and not self._native_stream_exhausted:
            try:
                self.conn.disconnect()
                self._native_stream_exhausted = True
                logger.debug("QueryIterator: abandoned native stream, connection disconnected")
            except Exception as e:
                logger.error(f"Error disconnecting abandoned native stream: {e}")

        # MySQL Connector/Python uses an unbuffered cursor here. Returning a
        # connection with unread rows poisons the next borrower with
        # ``Unread result found``. Discard the physical connection instead of
        # draining an arbitrarily large abandoned result set.
        if (
            not self._is_http
            and not self._is_native
            and self._dbapi_dialect == "mysql"
            and self.cursor is not None
            and self.conn is not None
            and getattr(self.conn, "unread_result", False)
        ):
            try:
                self.conn.close()
                self.cursor = None
                logger.debug("QueryIterator: abandoned MySQL result, connection closed")
            except Exception as e:
                logger.error(f"Error closing connection with unread MySQL result: {e}")

        try:
            if self._stream_context is not None:
                self._stream_context.__exit__(None, None, None)
                self._stream_context = None
                logger.debug("QueryIterator: HTTP stream closed")
        except Exception as e:
            logger.error(f"Error closing HTTP stream: {e}")

        try:
            if self._stream is not None:
                self._stream = None
        except Exception as e:
            logger.error(f"Error releasing HTTP stream: {e}")

        try:
            if self.cursor:
                self.cursor.close()
                self.cursor = None
                logger.debug("QueryIterator: cursor closed")
        except Exception as e:
            logger.error(f"Error closing cursor: {e}")

        try:
            if self.conn:
                self.connector.return_connection(self.conn)
                self.conn = None
                logger.debug("QueryIterator: connection returned")
        except Exception as e:
            # 归还失败时仍清除引用，避免 __del__ 重试或引用残留
            self.conn = None
            logger.error(f"Error returning connection: {e}")

        # 仅在 _start() 成功执行后才触发 after 事件（before 已被触发）
        if self._start_time is not None:
            duration_ms = (time.time() - self._start_time) * 1000
            self.connector._fire_event(
                QueryEvent(
                    type="after",
                    query_id=self._event_base.query_id,
                    engine=self._event_base.engine,
                    host=self._event_base.host,
                    port=self._event_base.port,
                    database=self._event_base.database,
                    sql_hash=self._event_base.sql_hash,
                    sql_preview=self._event_base.sql_preview,
                    duration_ms=duration_ms,
                    wait_ms=None,
                    success=self._error is None,
                    row_count=self._row_count,
                    error_type=self._error,
                )
            )

        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __del__(self):
        if not self._closed:
            logger.warning("QueryIterator was not properly closed, cleaning up in __del__")
            self.close()


# ==================== 基础连接器类 ====================


class BaseConnector:
    """
    基础连接器类

    提供通用的数据库操作方法，根据引擎类型自动生成对应的 SQL
    """

    def __init__(self, config, engine_type: EngineType, pool_manager: Optional[ConnectionPools] = None):
        """
        初始化连接器

        Args:
            config: 数据库配置对象
            engine_type: 引擎类型
            pool_manager: 连接池管理器（可选）
        """
        self.config = config
        self.engine_type = engine_type
        self.pool_manager = pool_manager or get_global_pools()
        self._listeners: List[QueryEventListener] = []

        # 根据引擎类型设置事务支持
        self.supports_transactions = engine_type not in (EngineType.CLICKHOUSE, EngineType.HIVE)

        # 检测是否使用 HTTP 协议（ClickHouse）
        self._is_http = (
            engine_type == EngineType.CLICKHOUSE and hasattr(config, "is_http_protocol") and config.is_http_protocol
        )
        # 检测是否使用 native TCP 协议（ClickHouse，优先级高于 _is_http）
        self._is_native = (
            engine_type == EngineType.CLICKHOUSE and hasattr(config, "is_native_protocol") and config.is_native_protocol
        )
        self._dbapi_dialect = {
            EngineType.POSTGRESQL: "postgresql",
            EngineType.HIVE: "hive",
        }.get(engine_type, "mysql")

    def get_connection(self):
        """从连接池获取连接"""
        return self.pool_manager.get_connection(self.engine_type, self.config)

    def return_connection(self, conn):
        """归还连接到连接池"""
        self.pool_manager.return_connection(self.engine_type, conn)

    @contextmanager
    def _metadata_connection(self):
        """Borrow one pooled connection for a sequence of metadata statements."""
        conn = self.get_connection()
        try:
            yield conn
        finally:
            self.return_connection(conn)

    def discard_connection(self, conn):
        """Discard a failed physical connection instead of returning it to the pool."""
        self.pool_manager.discard_connection(self.engine_type, conn)

    def _execute_query_on_connection(
        self,
        conn,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
    ) -> Tuple[List[Dict[str, Any]], List[str], float]:
        """Execute a query on an already leased connection for internal multi-statement use."""
        return ProtocolHandler.execute_query(
            conn,
            sql,
            database,
            params,
            self._is_http,
            self._is_native,
            **(
                {
                    "dbapi_dialect": self._dbapi_dialect,
                    **({"query_timeout": self.config.query_timeout} if self._dbapi_dialect == "hive" else {}),
                }
                if self._dbapi_dialect in ("postgresql", "hive")
                else {}
            ),
        )

    # ==================== Listener 管理 ====================

    def add_listener(self, listener: QueryEventListener) -> None:
        """
        注册连接器级查询事件监听器（仅对此 connector 生效）。

        Args:
            listener: QueryEventListener 实例
        """
        self._listeners.append(listener)

    def remove_listener(self, listener: QueryEventListener) -> None:
        """
        移除连接器级查询事件监听器。

        Args:
            listener: 之前注册的 QueryEventListener 实例
        """
        if listener in self._listeners:
            self._listeners.remove(listener)

    def _fire_event(self, event: QueryEvent) -> None:
        """
        触发事件到所有已注册的 listener。

        触发顺序：connector 级先触发 → 全局级后触发。
        每个 listener 调用包裹 try-except，异常不传播。
        """
        for listener in self._listeners:
            try:
                listener.on_query_event(event)
            except Exception:
                logger.exception("listener.on_query_event failed (connector-level)")

        self.pool_manager.fire_event(event)

    def _build_event_base(
        self,
        event_type: str,
        sql: str,
        database: Optional[str],
    ) -> QueryEvent:
        """构建 QueryEvent 的公共字段。"""
        return QueryEvent(
            type=event_type,
            query_id=_gen_query_id(),
            engine=self.engine_type.value,
            host=getattr(self.config, "host", ""),
            port=getattr(self.config, "port", 0),
            database=getattr(self.config, "database", "") if database is None else database,
            sql_hash=_compute_sql_hash(sql),
            sql_preview=sanitize_sql_preview(sql),
        )

    # ==================== 查询操作 ====================

    def execute_query(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
    ) -> Tuple[List[Dict[str, Any]], List[str], float]:
        """
        执行查询语句

        Args:
            sql: SQL 查询语句
            database: 数据库名称（可选）
            params: 查询参数（可选）

        Returns:
            (结果数据, 列名列表, 执行时间ms)
        """
        event_base = self._build_event_base("before", sql, database)
        self._fire_event(event_base)

        t_wait = time.time()
        conn = self.get_connection()
        wait_ms = (time.time() - t_wait) * 1000

        try:
            results, columns, duration_ms = ProtocolHandler.execute_query(
                conn,
                sql,
                database,
                params,
                self._is_http,
                self._is_native,
                **(
                    {
                        "dbapi_dialect": self._dbapi_dialect,
                        **({"query_timeout": self.config.query_timeout} if self._dbapi_dialect == "hive" else {}),
                    }
                    if self._dbapi_dialect in ("postgresql", "hive")
                    else {}
                ),
            )
            self._fire_event(
                QueryEvent(
                    type="after",
                    query_id=event_base.query_id,
                    engine=event_base.engine,
                    host=event_base.host,
                    port=event_base.port,
                    database=event_base.database,
                    sql_hash=event_base.sql_hash,
                    sql_preview=event_base.sql_preview,
                    duration_ms=duration_ms,
                    wait_ms=wait_ms,
                    success=True,
                    row_count=len(results),
                )
            )
            return results, columns, duration_ms
        except Exception as e:
            elapsed = (time.time() - t_wait) * 1000
            self._fire_event(
                QueryEvent(
                    type="after",
                    query_id=event_base.query_id,
                    engine=event_base.engine,
                    host=event_base.host,
                    port=event_base.port,
                    database=event_base.database,
                    sql_hash=event_base.sql_hash,
                    sql_preview=event_base.sql_preview,
                    duration_ms=max(0, elapsed - wait_ms),
                    wait_ms=wait_ms,
                    success=False,
                    error_type=type(e).__name__,
                )
            )
            raise
        finally:
            self.return_connection(conn)

    def query_first(
        self, sql: str, database: str = None, *, params: Optional[Sequence[Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        查询第一行

        Args:
            sql: SQL 查询语句
            database: 数据库名（可选）
            params: 查询参数（可选）

        Returns:
            第一行数据（如果存在），否则返回 None
        """
        results, _, _ = self.execute_query(sql, database, params=params)
        return results[0] if results else None

    def query_page(
        self, sql: str, offset: int, limit: int, database: str = None, *, params: Optional[Sequence[Any]] = None
    ) -> Tuple[List[Dict[str, Any]], List[str], float]:
        """
        分页查询

        Args:
            sql: SQL 查询语句（不包含 LIMIT/OFFSET）
            offset: 起始行偏移量（从 0 开始）
            limit: 返回的最大行数
            database: 数据库名（可选）
            params: 查询参数（可选）

        Returns:
            (结果数据, 列名列表, 执行时间ms)
        """
        if offset < 0:
            raise ValueError("Offset must be non-negative")
        if limit <= 0:
            raise ValueError("Limit must be positive")

        paginated_sql = f"{sql} LIMIT {limit} OFFSET {offset}"
        logger.debug(f"Paginated query: offset={offset}, limit={limit}")
        return self.execute_query(paginated_sql, database, params=params)

    def query_iterator(
        self, sql: str, database: str = None, *, params: Optional[Sequence[Any]] = None, fetch_size: int = 1000
    ) -> Iterator[Dict[str, Any]]:
        """
        返回一个迭代器用于逐行处理查询结果

        Args:
            sql: SQL 查询语句
            database: 数据库名（可选）
            params: 查询参数（可选）
            fetch_size: 每次从数据库获取的行数（默认 1000）

        Returns:
            Iterator[Dict[str, Any]]: 可迭代的查询结果
        """
        return _QueryIterator(self, sql, database, params, fetch_size)

    def query_consume(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
        consume_row: Callable[[Dict[str, Any]], None],
    ) -> None:
        """
        逐行处理查询结果（回调模式）

        Args:
            sql: SQL 查询语句
            database: 数据库名（可选）
            params: 查询参数（可选）
            consume_row: 处理每一行的回调函数
        """
        with self.query_iterator(sql, database, params=params) as iterator:
            for row in iterator:
                consume_row(row)

    def explain_query(self, sql: str, database: str = None, *, params: Optional[Sequence[Any]] = None) -> str:
        """
        查询执行计划分析

        Args:
            sql: SQL 查询语句
            database: 数据库名（可选）
            params: 查询参数（可选）

        Returns:
            执行计划（格式化字符串）
        """
        explain_sql = f"EXPLAIN {sql}"
        logger.info(f"Executing EXPLAIN on {self.engine_type.value}")
        logger.debug(f"EXPLAIN SQL: {explain_sql}")

        results, _, _ = self.execute_query(explain_sql, database, params=params)

        if not results:
            return "No execution plan returned"

        formatted = "\n".join([" | ".join(str(v) for v in row.values()) for row in results])

        logger.debug(f"Execution plan retrieved: {formatted[:200]}...")
        return formatted

    def estimate_query(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
    ) -> QueryResourceEstimate:
        """Return a structured, plan-level resource and pruning estimate."""
        if self.engine_type not in (EngineType.CLICKHOUSE, EngineType.DORIS):
            raise NotImplementedError(
                f"Engine '{self.engine_type.value}' does not support SQL resource estimates"
            )
        if not sql or not sql.strip():
            raise ValueError("sql must not be empty")

        event_base = self._build_event_base("before", sql, database)
        self._fire_event(event_base)
        wait_started = time.time()
        conn = None
        wait_ms = 0.0
        estimate_started = None
        try:
            conn = self.get_connection()
            wait_ms = (time.time() - wait_started) * 1000
            estimate_started = time.time()

            def run_explain(statement: str) -> List[Dict[str, Any]]:
                rows, _, _ = self._execute_query_on_connection(
                    conn, statement, database, params=params
                )
                return rows

            if self.engine_type == EngineType.CLICKHOUSE:
                result = estimate_clickhouse(sql, run_explain)
            else:
                result = parse_doris_plan(
                    "\n".join(
                        "\t".join("" if value is None else str(value) for value in row.values())
                        for row in run_explain(f"EXPLAIN VERBOSE {sql}")
                    )
                )
            duration_ms = (time.time() - estimate_started) * 1000
            self._fire_event(
                QueryEvent(
                    type="after",
                    query_id=event_base.query_id,
                    engine=event_base.engine,
                    host=event_base.host,
                    port=event_base.port,
                    database=event_base.database,
                    sql_hash=event_base.sql_hash,
                    sql_preview=event_base.sql_preview,
                    duration_ms=duration_ms,
                    wait_ms=wait_ms,
                    success=True,
                )
            )
            logger.info(
                "SQL resource estimate completed on %s in %.3fms",
                self.engine_type.value,
                duration_ms,
            )
            return result
        except Exception as error:
            if estimate_started is None:
                wait_ms = (time.time() - wait_started) * 1000
                duration_ms = 0.0
            else:
                duration_ms = (time.time() - estimate_started) * 1000
            self._fire_event(
                QueryEvent(
                    type="after",
                    query_id=event_base.query_id,
                    engine=event_base.engine,
                    host=event_base.host,
                    port=event_base.port,
                    database=event_base.database,
                    sql_hash=event_base.sql_hash,
                    sql_preview=event_base.sql_preview,
                    duration_ms=duration_ms,
                    wait_ms=wait_ms,
                    success=False,
                    error_type=type(error).__name__,
                )
            )
            logger.error(
                "SQL resource estimate failed on %s after %.3fms",
                self.engine_type.value,
                duration_ms,
            )
            raise
        finally:
            if conn is not None:
                self.return_connection(conn)

    # ==================== 表操作 ====================

    def execute_update(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
    ) -> Tuple[int, float]:
        """
        执行更新语句（DDL/DML）

        Args:
            sql: SQL 语句
            database: 数据库名称（可选）
            params: 查询参数（可选）

        Returns:
            (影响行数, 执行时间ms)
        """
        event_base = self._build_event_base("before", sql, database)
        self._fire_event(event_base)

        t_wait = time.time()
        conn = self.get_connection()
        wait_ms = (time.time() - t_wait) * 1000

        try:
            affected_rows, duration_ms = ProtocolHandler.execute_update(
                conn,
                sql,
                database,
                params,
                self._is_http,
                self.supports_transactions,
                self._is_native,
                **(
                    {
                        "dbapi_dialect": self._dbapi_dialect,
                        **({"query_timeout": self.config.query_timeout} if self._dbapi_dialect == "hive" else {}),
                    }
                    if self._dbapi_dialect in ("postgresql", "hive")
                    else {}
                ),
            )
            self._fire_event(
                QueryEvent(
                    type="after",
                    query_id=event_base.query_id,
                    engine=event_base.engine,
                    host=event_base.host,
                    port=event_base.port,
                    database=event_base.database,
                    sql_hash=event_base.sql_hash,
                    sql_preview=event_base.sql_preview,
                    duration_ms=duration_ms,
                    wait_ms=wait_ms,
                    success=True,
                    row_count=affected_rows,
                )
            )
            return affected_rows, duration_ms
        except Exception as e:
            elapsed = (time.time() - t_wait) * 1000
            self._fire_event(
                QueryEvent(
                    type="after",
                    query_id=event_base.query_id,
                    engine=event_base.engine,
                    host=event_base.host,
                    port=event_base.port,
                    database=event_base.database,
                    sql_hash=event_base.sql_hash,
                    sql_preview=event_base.sql_preview,
                    duration_ms=max(0, elapsed - wait_ms),
                    wait_ms=wait_ms,
                    success=False,
                    error_type=type(e).__name__,
                )
            )
            raise
        finally:
            self.return_connection(conn)

    def table_exists(self, database: str, table_name: str) -> bool:
        """
        检查表是否存在

        Args:
            database: 数据库名
            table_name: 表名

        Returns:
            表是否存在
        """
        safe_database = validate_identifier(database, "database")
        safe_table = validate_identifier(table_name, "table")
        logger.debug(f"Checking if table '{safe_database}.{safe_table}' exists")

        if self.engine_type == EngineType.POSTGRESQL:
            check_sql = "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s"
            results, _, _ = self.execute_query(check_sql, params=(safe_database, safe_table))
        elif self.engine_type == EngineType.HIVE:
            # Hive 2.3.9 treats '_' literally here. The real Hive IT locks
            # userXevents versus user_events so this must not use SQL LIKE escaping.
            check_sql = f"SHOW TABLES IN `{safe_database}` LIKE '{safe_table}'"
            results, _, _ = self.execute_query(check_sql)
        elif self._is_native:
            # ClickHouse SHOW TABLES LIKE treats '_' as a wildcard. Query the
            # system table with equality so valid underscore names stay exact.
            check_sql = f"SELECT 1 FROM system.tables WHERE database = '{safe_database}' AND name = '{safe_table}'"
            results, _, _ = self.execute_query(check_sql)
        else:
            check_sql = f"SHOW TABLES FROM {safe_database} LIKE %s"
            escaped_pattern = safe_table.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            results, _, _ = self.execute_query(check_sql, params=(escaped_pattern,))

        exists = len(results) > 0
        logger.debug(f"Table '{safe_database}.{safe_table}' exists: {exists}")
        return exists

    def describe_table(self, database: str, table_name: str) -> List[Dict[str, Any]]:
        """
        获取表结构信息

        Args:
            database: 数据库名
            table_name: 表名

        Returns:
            表结构信息列表
        """
        safe_database = validate_identifier(database, "database")
        safe_table = validate_identifier(table_name, "table")
        logger.info(f"Describing table '{safe_database}.{safe_table}' on {self.engine_type.value}")

        if self.engine_type == EngineType.DORIS:
            sql = f"DESCRIBE {safe_database}.{safe_table}"
        elif self.engine_type == EngineType.CLICKHOUSE:
            sql = f"DESCRIBE TABLE {safe_database}.{safe_table}"
        elif self.engine_type == EngineType.MYSQL:
            sql = f"DESCRIBE `{safe_database}`.`{safe_table}`"
        elif self.engine_type == EngineType.POSTGRESQL:
            sql = (
                "SELECT column_name, data_type, is_nullable, column_default "
                "FROM information_schema.columns WHERE table_schema = %s "
                "AND table_name = %s ORDER BY ordinal_position"
            )
            results, _, _ = self.execute_query(sql, params=(safe_database, safe_table))
            logger.info(f"Table '{safe_database}.{safe_table}' has {len(results)} columns")
            return results
        elif self.engine_type == EngineType.HIVE:
            sql = f"DESCRIBE `{safe_database}`.`{safe_table}`"
        else:
            raise ValueError(f"Unsupported engine type: {self.engine_type}")

        logger.debug(f"Executing DESCRIBE SQL: {sql}")
        results, _, _ = self.execute_query(sql)

        logger.info(f"Table '{safe_database}.{safe_table}' has {len(results)} columns")
        return results

    def create_table(self, database: str, table_name: str, columns: List[Dict[str, str]], order_by: str = "id") -> None:
        """
        创建表（支持自定义字段）

        Args:
            database: 数据库名
            table_name: 表名
            columns: 字段定义列表，格式: [{"name": "id", "type": "UInt32", "comment": ""}, ...]
            order_by: 排序字段，默认 "id"

        Example:
            columns = [
                {"name": "id", "type": "UInt32", "comment": "用户ID"},
                {"name": "name", "type": "String", "comment": "用户名"},
                {"name": "age", "type": "UInt32", "comment": "年龄"}
            ]
            connector.create_table("test", "users", columns, order_by="id")
        """
        safe_database = validate_identifier(database, "database")
        safe_table = validate_identifier(table_name, "table")
        safe_order_by = validate_identifier(order_by, "order_by")

        def quote_identifier(identifier: str) -> str:
            if self.engine_type == EngineType.MYSQL:
                return f"`{identifier}`"
            if self.engine_type == EngineType.POSTGRESQL:
                return f'"{identifier}"'
            return identifier

        # 构建列定义
        column_defs = []
        comments = []
        for col in columns:
            col_name = validate_identifier(col["name"], "column name")
            col_type = validate_sql_type(col["type"], "column type")
            col_comment = col.get("comment", "")
            quoted_name = quote_identifier(col_name)
            if col_comment and self.engine_type == EngineType.POSTGRESQL:
                safe_comment = escape_postgresql_string_literal(col_comment, "column comment")
                column_defs.append(f"{quoted_name} {col_type}")
                comments.append((col_name, safe_comment))
            elif col_comment:
                safe_comment = escape_sql_string_literal(col_comment, "column comment")
                column_defs.append(f"{quoted_name} {col_type} COMMENT '{safe_comment}'")
            else:
                column_defs.append(f"{quoted_name} {col_type}")

        # 根据引擎类型生成 SQL
        if self.engine_type == EngineType.CLICKHOUSE:
            sql = f"CREATE TABLE IF NOT EXISTS {safe_database}.{safe_table} ({', '.join(column_defs)}) ENGINE = MergeTree() ORDER BY {safe_order_by}"
        elif self.engine_type == EngineType.DORIS:
            sql = f"CREATE TABLE IF NOT EXISTS {safe_database}.{safe_table} ({', '.join(column_defs)}) ENGINE = OLAP DUPLICATE KEY({safe_order_by}) DISTRIBUTED BY HASH({safe_order_by}) BUCKETS 10 PROPERTIES ('replication_num' = '1')"
        elif self.engine_type == EngineType.MYSQL:
            sql = f"CREATE TABLE IF NOT EXISTS `{safe_database}`.`{safe_table}` ({', '.join(column_defs)})"
        elif self.engine_type == EngineType.POSTGRESQL:
            qualified = f'"{safe_database}"."{safe_table}"'
            sql = f"CREATE TABLE IF NOT EXISTS {qualified} ({', '.join(column_defs)})"
        elif self.engine_type == EngineType.HIVE:
            raise ValueError("Hive generic create_table is unsupported")
        else:
            raise ValueError(f"Unsupported engine type: {self.engine_type}")

        logger.info(f"Creating table '{safe_database}.{safe_table}' on {self.engine_type.value}")
        logger.debug(f"Create table SQL: {sql}")
        if self.engine_type == EngineType.POSTGRESQL and comments:
            statements = [sql] + [
                f'COMMENT ON COLUMN "{safe_database}"."{safe_table}"."{column}" IS \'{comment}\''
                for column, comment in comments
            ]
            self._execute_statements_atomically(statements, safe_database)
        else:
            self.execute_update(sql)
        logger.info(f"Table '{safe_database}.{safe_table}' created successfully")

    def _execute_statements_atomically(self, statements: Sequence[str], database: str) -> None:
        """Execute a related PostgreSQL DDL group without partial success."""
        event_base = self._build_event_base("before", statements[0], database)
        self._fire_event(event_base)
        t_wait = time.time()
        conn = self.get_connection()
        wait_ms = (time.time() - t_wait) * 1000
        try:
            duration_ms = ProtocolHandler.execute_statements_atomically(conn, statements, database, self._dbapi_dialect)
            self._fire_event(
                QueryEvent(
                    type="after",
                    query_id=event_base.query_id,
                    engine=event_base.engine,
                    host=event_base.host,
                    port=event_base.port,
                    database=event_base.database,
                    sql_hash=event_base.sql_hash,
                    sql_preview=event_base.sql_preview,
                    duration_ms=duration_ms,
                    wait_ms=wait_ms,
                    success=True,
                    row_count=0,
                )
            )
        except Exception as exc:
            elapsed = (time.time() - t_wait) * 1000
            self._fire_event(
                QueryEvent(
                    type="after",
                    query_id=event_base.query_id,
                    engine=event_base.engine,
                    host=event_base.host,
                    port=event_base.port,
                    database=event_base.database,
                    sql_hash=event_base.sql_hash,
                    sql_preview=event_base.sql_preview,
                    duration_ms=max(0, elapsed - wait_ms),
                    wait_ms=wait_ms,
                    success=False,
                    error_type=type(exc).__name__,
                )
            )
            raise
        finally:
            self.return_connection(conn)

    # ==================== 插入操作 ====================

    def insert_batch(
        self,
        database: str,
        table_name: str,
        columns: List[str],
        data,  # 支持 List 或 Iterator
        batch_size: int = 10000,
        parallelism: int = 1,
    ) -> Tuple[int, float]:
        """
        批量插入多列数据（支持大数据量）

        Args:
            database: 数据库名
            table_name: 表名
            columns: 列名列表，如 ["id", "name", "age"]
            data: 数据，支持两种格式：
                  - 列表：[[1, "张三", 25], [2, "李四", 30]]
                  - 迭代器：iter([[1, "张三", 25], [2, "李四", 30]])
            batch_size: 批次大小，默认 10000
            parallelism: 并行度（线程数），默认 1（单线程）

        Returns:
            (插入行数, 执行时间ms)
        """
        # 自动转换为迭代器
        if isinstance(data, list):
            data = iter(data)

        if parallelism <= 1:
            # 单线程模式
            safe_database = validate_identifier(database, "database")
            safe_table = validate_identifier(table_name, "table")
            sql = f"INSERT INTO {safe_database}.{safe_table} ({', '.join(columns)}) VALUES (...)"
            event_base = self._build_event_base("before", sql, database)
            self._fire_event(event_base)

            t_wait = time.time()
            conn = self.get_connection()
            wait_ms = (time.time() - t_wait) * 1000

            try:
                total_inserted, duration_ms = ProtocolHandler.insert_batch(
                    conn,
                    database,
                    table_name,
                    columns,
                    data,
                    batch_size,
                    self._is_http,
                    self.supports_transactions,
                    self._is_native,
                    **({"dbapi_dialect": self._dbapi_dialect} if self._dbapi_dialect == "postgresql" else {}),
                )
                self._fire_event(
                    QueryEvent(
                        type="after",
                        query_id=event_base.query_id,
                        engine=event_base.engine,
                        host=event_base.host,
                        port=event_base.port,
                        database=event_base.database,
                        sql_hash=event_base.sql_hash,
                        sql_preview=event_base.sql_preview,
                        duration_ms=duration_ms,
                        wait_ms=wait_ms,
                        success=True,
                        row_count=total_inserted,
                    )
                )
                return total_inserted, duration_ms
            except Exception as e:
                elapsed = (time.time() - t_wait) * 1000
                self._fire_event(
                    QueryEvent(
                        type="after",
                        query_id=event_base.query_id,
                        engine=event_base.engine,
                        host=event_base.host,
                        port=event_base.port,
                        database=event_base.database,
                        sql_hash=event_base.sql_hash,
                        sql_preview=event_base.sql_preview,
                        duration_ms=max(0, elapsed - wait_ms),
                        wait_ms=wait_ms,
                        success=False,
                        error_type=type(e).__name__,
                    )
                )
                raise
            finally:
                self.return_connection(conn)
        else:
            # 多线程模式——暂不在此方案中展开事件 hook
            return self._insert_batch_parallel(database, table_name, columns, data, batch_size, parallelism)

    def _insert_batch_parallel(self, database, table_name, columns, data, batch_size, parallelism):
        """多线程批量插入（流式分批次，避免全量数据物化到内存）"""
        import threading
        import time
        from concurrent.futures import ThreadPoolExecutor, as_completed

        start_time = time.time()
        total_inserted = 0
        # 限制同时在内存中的批次数量，避免把全量数据加载到内存
        max_in_flight = max(parallelism * 2, 1)
        semaphore = threading.Semaphore(max_in_flight)
        error_occurred = threading.Event()
        futures = []

        def batch_generator():
            batch = []
            for row in data:
                batch.append(row)
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
            if batch:
                yield batch

        def insert_one(batch):
            if error_occurred.is_set():
                return 0
            conn = self.get_connection()
            try:
                inserted, _ = ProtocolHandler.insert_batch(
                    conn,
                    database,
                    table_name,
                    columns,
                    iter(batch),
                    len(batch),
                    self._is_http,
                    self.supports_transactions,
                    self._is_native,
                    **({"dbapi_dialect": self._dbapi_dialect} if self._dbapi_dialect == "postgresql" else {}),
                )
                return inserted
            finally:
                self.return_connection(conn)

        def release_on_done(_future):
            semaphore.release()

        with ThreadPoolExecutor(max_workers=parallelism) as executor:
            for batch in batch_generator():
                if error_occurred.is_set():
                    break
                semaphore.acquire()
                future = executor.submit(insert_one, batch)
                future.add_done_callback(release_on_done)
                futures.append(future)

            for future in as_completed(futures):
                try:
                    total_inserted += future.result()
                except Exception as e:
                    error_occurred.set()
                    raise RuntimeError(f"Parallel batch insert failed: {e}")

        duration = (time.time() - start_time) * 1000
        throughput = int(total_inserted * 1000.0 / duration) if duration > 0 else 0
        logger.info(f"Inserted {total_inserted} records. Duration: {duration:.2f}ms, Throughput: {throughput} rows/sec")

        return total_inserted, duration

    def insert_ids_batch(
        self, database: str, table_name: str, ids: List[int], batch_size: int = 1000, parallelism: int = 1
    ) -> Tuple[int, float]:
        """
        批量插入整型 ID 数组

        Args:
            database: 数据库名
            table_name: 表名
            ids: 整型 ID 列表
            batch_size: 批次大小，默认 1000
            parallelism: 并行度（线程数），默认 1

        Returns:
            (插入行数, 执行时间ms)
        """
        data = iter([[id_val] for id_val in ids])
        return self.insert_batch(database, table_name, ["id"], data, batch_size, parallelism)

    def insert_roaring_bitmap(
        self, database: str, table_name: str, bitmap, batch_size: int = 10000, parallelism: int = 1
    ) -> Tuple[int, float]:
        """
        批量插入 RoaringBitmap 中的整型 ID（流式处理，适用于大规模数据）

        Args:
            database: 数据库名
            table_name: 表名
            bitmap: pyroaring.BitMap 对象
            batch_size: 批次大小，默认 10000
            parallelism: 并行度（线程数），默认 1

        Returns:
            (插入行数, 执行时间ms)
        """
        cardinality = len(bitmap)
        logger.info(
            f"Starting RoaringBitmap insert into '{database}.{table_name}'. "
            f"Cardinality: {cardinality}, Batch size: {batch_size}, Parallelism: {parallelism}"
        )

        if cardinality == 0:
            logger.warning("RoaringBitmap is empty, skipping insert")
            return 0, 0.0

        # 将 bitmap 转换为迭代器，复用 insert_batch
        data = ([int(value)] for value in bitmap)
        return self.insert_batch(database, table_name, ["id"], data, batch_size, parallelism)

    # ==================== 上下文管理器 ====================

    def __enter__(self):
        """进入上下文管理器"""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """退出上下文管理器"""
        pass
