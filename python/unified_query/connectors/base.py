"""
Base connector.

Provide database operations and generate SQL for each engine.
"""

import logging
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Literal, Optional, Protocol, Sequence, Tuple, TypeVar, overload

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


# ==================== Internal query iterator ====================


@dataclass(frozen=True)
class ColumnInfo:
    """A result column name and its driver-provided type (opaque; None if unavailable)."""

    name: str
    type: Any = None


_RowT = TypeVar("_RowT")


class QueryIterator(Protocol[_RowT]):
    """Typed streaming result exposing column metadata and cleanup over dict or tuple rows."""

    @property
    def columns(self) -> List[ColumnInfo]: ...

    def __iter__(self) -> "QueryIterator[_RowT]": ...

    def __next__(self) -> _RowT: ...

    def close(self) -> None: ...

    def __enter__(self) -> "QueryIterator[_RowT]": ...

    def __exit__(self, exc_type, exc_val, exc_tb) -> None: ...


def _column_infos(description) -> List[ColumnInfo]:
    infos: List[ColumnInfo] = []
    for column in description or []:
        name = getattr(column, "name", None)
        if name is None:
            name = column[0]
        type_code = getattr(column, "type_code", None)
        if type_code is None and len(column) > 1:
            type_code = column[1]
        infos.append(ColumnInfo(name, type_code))
    return infos


class _QueryIterator:
    """
    Internal query result iterator.

    Implements iterator and context-manager protocols for streaming results.
    The connection and cursor remain open until exhausted or explicitly closed.
    """

    def __init__(
        self,
        connector,
        sql: str,
        database: Optional[str],
        params: Optional[Sequence[Any]],
        fetch_size: int,
        row_mode: str = "dict",
    ):
        self.connector = connector
        self.sql = sql
        self.database = database
        self.params = params
        self.fetch_size = fetch_size
        self.row_mode = row_mode
        self._is_http = connector._is_http
        self._is_native = connector._is_native
        self._dbapi_dialect = connector._dbapi_dialect

        self.conn = None
        self.cursor = None
        self._stream = None
        self._stream_context = None
        self._columns = []
        self._column_info: List[ColumnInfo] = []
        self._started = False
        self._closed = False
        self._row_count = 0
        self._native_stream_exhausted = False
        self._hive_operation_exhausted = False
        self._start_time: Optional[float] = None
        self._error: Optional[str] = None  # Nonempty if iteration failed.

        # Event tracking
        self._event_base = connector._build_event_base("before", sql, database)

        sql_preview = sql[:100] + "..." if len(sql) > 100 else sql
        logger.debug(
            f"QueryIterator created: sql='{sql_preview}', "
            f"database={database}, fetch_size={fetch_size}, is_http={self._is_http}"
        )

    def _start(self):
        """Lazily acquire a connection and execute the query."""
        if self._started:
            return

        try:
            self.conn = self.connector.get_connection()

            if self.database:
                safe_database = validate_identifier(self.database, "database")
                if self._is_http:
                    # ClickHouse HTTP has no session state; set the default database via client.database.
                    self.conn.database = safe_database
                elif self._is_native:
                    # Native sessions are stateful; connection.database is client-side, so USE is required.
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
                source_types = getattr(self._stream.source, "column_types", None)
                self._column_info = [
                    ColumnInfo(
                        name,
                        source_types[i] if source_types is not None and i < len(source_types) else None,
                    )
                    for i, name in enumerate(self._columns)
                ]
            elif self._is_native:
                # Native streaming with with_column_types=True yields column metadata first.
                # Convert positional %s parameters to named parameters so the driver does not treat them as INSERT data.
                self.sql, self.params = ProtocolHandler._native_bind_params(self.sql, self.params)
                self._stream = self.conn.execute_iter(self.sql, params=self.params, with_column_types=True)
                first = next(self._stream)
                self._column_info = [ColumnInfo(column[0], column[1]) for column in first]
                self._columns = [column.name for column in self._column_info]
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
                    self.cursor = (
                        self.conn.cursor(dictionary=True) if self.row_mode == "dict" else self.conn.cursor()
                    )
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
                self._column_info = _column_infos(self.cursor.description)
                self._columns = [column.name for column in self._column_info]
                if self._dbapi_dialect == "hive":
                    # Keep the existing dict key behavior (strip a db.table. prefix) while the
                    # column metadata keeps the driver name so dots inside aliases are preserved.
                    self._columns = [name.split(".")[-1] for name in self._columns]

            self._started = True
            self._start_time = time.time()
            self.connector._fire_event(self._event_base)
            logger.debug("QueryIterator started: connection and cursor initialized")

        except Exception as e:
            self.close()
            raise RuntimeError(f"Failed to start query iterator: {e}")

    def __iter__(self):
        return self

    @property
    def columns(self) -> List[ColumnInfo]:
        """Column name/type metadata.

        Triggers execution for a fresh iterator so it is available before the first row and for
        zero-row results. A successfully executed iterator keeps its cached metadata readable after
        close. Reading columns on an iterator that was closed or failed before a successful
        execution raises ``RuntimeError`` instead of starting a new query.
        """
        if self._started:
            return list(self._column_info)
        if self._closed:
            raise RuntimeError(
                "Query iterator has no column metadata: it was closed or failed before execution"
            )
        self._start()
        return list(self._column_info)

    def __next__(self) -> Any:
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
                if self.row_mode == "tuple":
                    row = row_tuple
                else:
                    row = dict(zip(self._columns, row_tuple))
            else:
                row = self.cursor.fetchone()

                if row is None:
                    if self._dbapi_dialect == "hive":
                        self._hive_operation_exhausted = True
                    logger.debug(f"QueryIterator exhausted: processed {self._row_count} rows")
                    self.close()
                    raise StopIteration

                if self.row_mode != "tuple" and self._dbapi_dialect == "hive" and not isinstance(row, dict):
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

        # If native streaming is not exhausted, the socket remains in query execution state.
        # Disconnect it; the driver reconnects on the next execute. Otherwise the next borrower
        # may see PartiallyConsumedQueryError or leftover data.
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
            # Clear references even when return fails, preventing __del__ retries or retained references.
            self.conn = None
            logger.error(f"Error returning connection: {e}")

        # Emit the after event only after _start() succeeded (before was already emitted).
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


# ==================== Base connector. ====================


class BaseConnector:
    """
    Base connector.

    Provide common database operations and generate engine-specific SQL.
    """

    def __init__(self, config, engine_type: EngineType, pool_manager: Optional[ConnectionPools] = None):
        """
        Initialize the connector.

        Args:
            config: Database configuration object
            engine_type: Engine type
            pool_manager: Connection-pool manager (optional)
        """
        self.config = config
        self.engine_type = engine_type
        self.pool_manager = pool_manager or get_global_pools()
        self._listeners: List[QueryEventListener] = []

        # Select transaction support for the engine.
        self.supports_transactions = engine_type not in (EngineType.CLICKHOUSE, EngineType.HIVE)

        # Detect ClickHouse HTTP.
        self._is_http = (
            engine_type == EngineType.CLICKHOUSE and hasattr(config, "is_http_protocol") and config.is_http_protocol
        )
        # Detect ClickHouse native TCP, which takes precedence over _is_http.
        self._is_native = (
            engine_type == EngineType.CLICKHOUSE and hasattr(config, "is_native_protocol") and config.is_native_protocol
        )
        self._dbapi_dialect = {
            EngineType.POSTGRESQL: "postgresql",
            EngineType.HIVE: "hive",
        }.get(engine_type, "mysql")

    def get_connection(self):
        """Borrow a connection from the pool."""
        return self.pool_manager.get_connection(self.engine_type, self.config)

    def return_connection(self, conn):
        """Return a connection to the pool."""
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

    # ==================== Listener management ====================

    def add_listener(self, listener: QueryEventListener) -> None:
        """
        Register a query-event listener for this connector only.

        Args:
            listener: QueryEventListener instance
        """
        self._listeners.append(listener)

    def remove_listener(self, listener: QueryEventListener) -> None:
        """
        Remove a connector-level query-event listener.

        Args:
            listener: Previously registered QueryEventListener instance
        """
        if listener in self._listeners:
            self._listeners.remove(listener)

    def _fire_event(self, event: QueryEvent) -> None:
        """
        Dispatch an event to all registered listeners.

        Connector-level listeners run before global listeners.
        Listener exceptions are caught and do not propagate.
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
        """Build the common QueryEvent fields."""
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

    # ==================== Query operations ====================

    def execute_query(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
    ) -> Tuple[List[Dict[str, Any]], List[str], float]:
        """
        Execute a query.

        Args:
            sql: SQL query
            database: Database name (optional)
            params: Query parameters (optional)

        Returns:
            (rows, column names, elapsed time in milliseconds)
        """
        return self._run_query(
            sql,
            database,
            lambda conn: self._execute_query_on_connection(conn, sql, database, params=params),
            self.return_connection,
        )

    def _run_query(
        self,
        sql: str,
        database: Optional[str],
        execute: Callable[[Any], Tuple[List[Dict[str, Any]], List[str], float]],
        release: Callable[[Any], None],
    ) -> Tuple[List[Dict[str, Any]], List[str], float]:
        event_base = self._build_event_base("before", sql, database)
        self._fire_event(event_base)

        t_wait = time.time()
        conn = self.get_connection()
        wait_ms = (time.time() - t_wait) * 1000

        try:
            results, columns, duration_ms = execute(conn)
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
            release(conn)

    def query_first(
        self, sql: str, database: str = None, *, params: Optional[Sequence[Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Query the first row.

        Args:
            sql: SQL query
            database: Database name (optional)
            params: Query parameters (optional)

        Returns:
            The first row, or None if no row exists
        """
        results, _, _ = self.execute_query(sql, database, params=params)
        return results[0] if results else None

    def query_page(
        self, sql: str, offset: int, limit: int, database: str = None, *, params: Optional[Sequence[Any]] = None
    ) -> Tuple[List[Dict[str, Any]], List[str], float]:
        """
        Query a page.

        Args:
            sql: SQL query without LIMIT/OFFSET
            offset: Starting row offset (zero-based)
            limit: Maximum number of rows
            database: Database name (optional)
            params: Query parameters (optional)

        Returns:
            (rows, column names, elapsed time in milliseconds)
        """
        if offset < 0:
            raise ValueError("Offset must be non-negative")
        if limit <= 0:
            raise ValueError("Limit must be positive")

        paginated_sql = f"{sql} LIMIT {limit} OFFSET {offset}"
        logger.debug(f"Paginated query: offset={offset}, limit={limit}")
        return self.execute_query(paginated_sql, database, params=params)

    @overload
    def query_iterator(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
        fetch_size: int = 1000,
        row_mode: Literal["dict"] = "dict",
    ) -> "QueryIterator[Dict[str, Any]]": ...

    @overload
    def query_iterator(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
        fetch_size: int = 1000,
        row_mode: Literal["tuple"],
    ) -> "QueryIterator[Tuple[Any, ...]]": ...

    def query_iterator(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
        fetch_size: int = 1000,
        row_mode: str = "dict",
    ) -> "QueryIterator[Any]":
        """
        Return an iterator for row-by-row processing.

        Args:
            sql: SQL query
            database: Database name (optional)
            params: Query parameters (optional)
            fetch_size: Rows fetched from the database per batch (default 1000)
            row_mode: "dict" (default) yields dict rows; "tuple" yields positional tuple rows
                so duplicate column names and projection order are preserved. Read the returned
                iterator's ``columns`` for names/types (available before the first row, including
                zero-row results).

        Returns:
            QueryIterator: dict rows by default, tuple rows when row_mode="tuple"; the iterator
            also exposes ``columns`` and supports ``close()``/context-manager usage.
        """
        if row_mode not in ("dict", "tuple"):
            raise ValueError("row_mode must be 'dict' or 'tuple'")
        if row_mode == "tuple" and self._dbapi_dialect == "postgresql":
            raise ValueError("row_mode='tuple' is not supported for PostgreSQL")
        return _QueryIterator(self, sql, database, params, fetch_size, row_mode)

    def query_consume(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
        consume_row: Callable[[Dict[str, Any]], None],
    ) -> None:
        """
        Process query results row by row using a callback.

        Args:
            sql: SQL query
            database: Database name (optional)
            params: Query parameters (optional)
            consume_row: Callback for each row
        """
        with self.query_iterator(sql, database, params=params) as iterator:
            for row in iterator:
                consume_row(row)

    def explain_query(self, sql: str, database: str = None, *, params: Optional[Sequence[Any]] = None) -> str:
        """
        Explain the query plan.

        Args:
            sql: SQL query
            database: Database name (optional)
            params: Query parameters (optional)

        Returns:
            Formatted execution plan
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

    # ==================== Table operations ====================

    def execute_update(
        self,
        sql: str,
        database: str = None,
        *,
        params: Optional[Sequence[Any]] = None,
    ) -> Tuple[int, float]:
        """
        Execute a DDL/DML update.

        Args:
            sql: SQL statement
            database: Database name (optional)
            params: Query parameters (optional)

        Returns:
            (affected rows, elapsed time in milliseconds)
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
        Check whether a table exists.

        Args:
            database: Database name
            table_name: Table name

        Returns:
            Whether the table exists
        """
        safe_database = validate_identifier(database, "database")
        safe_table = validate_identifier(table_name, "table")
        logger.debug(f"Checking if table '{safe_database}.{safe_table}' exists")

        if self.engine_type == EngineType.POSTGRESQL:
            check_sql = "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s"
            results, _, _ = self.execute_query(check_sql, params=(safe_database, safe_table))
        elif self.engine_type == EngineType.HIVE:
            # Hive versions differ in LIKE pattern behavior; compare returned names.
            check_sql = f"SHOW TABLES IN `{safe_database}` LIKE '{safe_table}'"
            results, _, _ = self.execute_query(check_sql)
            return any(
                isinstance(name, str) and name.casefold() == safe_table.casefold()
                for row in results
                for name in row.values()
            )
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
        Get the table schema.

        Args:
            database: Database name
            table_name: Table name

        Returns:
            List of table schema fields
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
        Create a table with optional custom columns.

        Args:
            database: Database name
            table_name: Table name
            columns: Column definitions, formatted as: [{"name": "id", "type": "UInt32", "comment": ""}, ...]
            order_by: Order column, default "id"

        Example:
            columns = [
                {"name": "id", "type": "UInt32", "comment": "User ID"},
                {"name": "name", "type": "String", "comment": "Username"},
                {"name": "age", "type": "UInt32", "comment": "Age"}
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

        # Build column definitions.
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

        # Generate SQL for the engine.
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

    # ==================== Insert operations ====================

    def insert_batch(
        self,
        database: str,
        table_name: str,
        columns: List[str],
        data,  # Supports List or Iterator
        batch_size: int = 10000,
        parallelism: int = 1,
    ) -> Tuple[int, float]:
        """
        Insert multi-column data in batches, including large datasets.

        Args:
            database: Database name
            table_name: Table name
            columns: Column names, such as ["id", "name", "age"]
            data: Data in either format:
                  - List:[[1, "Alice", 25], [2, "Bob", 30]]
                  - Iterator:iter([[1, "Alice", 25], [2, "Bob", 30]])
            batch_size: Batch size, default 10000
            parallelism: Parallelism (threads), default 1

        Returns:
            (inserted rows, elapsed time in milliseconds)
        """
        # Convert to an iterator.
        if isinstance(data, list):
            data = iter(data)

        if parallelism <= 1:
            # Single-threaded mode.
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
            # Parallel mode does not emit event hooks here.
            return self._insert_batch_parallel(database, table_name, columns, data, batch_size, parallelism)

    def _insert_batch_parallel(self, database, table_name, columns, data, batch_size, parallelism):
        """Insert batches in parallel without materializing the entire input."""
        import threading
        import time
        from concurrent.futures import ThreadPoolExecutor, as_completed

        start_time = time.time()
        total_inserted = 0
        # Bound the number of batches held in memory.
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
        Insert integer IDs in batches.

        Args:
            database: Database name
            table_name: Table name
            ids: List of integer IDs
            batch_size: Batch size, default 1000
            parallelism: Parallelism (threads), default 1

        Returns:
            (inserted rows, elapsed time in milliseconds)
        """
        data = iter([[id_val] for id_val in ids])
        return self.insert_batch(database, table_name, ["id"], data, batch_size, parallelism)

    def insert_roaring_bitmap(
        self, database: str, table_name: str, bitmap, batch_size: int = 10000, parallelism: int = 1
    ) -> Tuple[int, float]:
        """
        Stream integer IDs from a RoaringBitmap into batches.

        Args:
            database: Database name
            table_name: Table name
            bitmap: pyroaring.BitMap object
            batch_size: Batch size, default 10000
            parallelism: Parallelism (threads), default 1

        Returns:
            (inserted rows, elapsed time in milliseconds)
        """
        cardinality = len(bitmap)
        logger.info(
            f"Starting RoaringBitmap insert into '{database}.{table_name}'. "
            f"Cardinality: {cardinality}, Batch size: {batch_size}, Parallelism: {parallelism}"
        )

        if cardinality == 0:
            logger.warning("RoaringBitmap is empty, skipping insert")
            return 0, 0.0

        # Convert the bitmap to an iterator and reuse insert_batch.
        data = ([int(value)] for value in bitmap)
        return self.insert_batch(database, table_name, ["id"], data, batch_size, parallelism)

    # ==================== Context manager ====================

    def __enter__(self):
        """Enter the context manager."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit the context manager."""
        pass
