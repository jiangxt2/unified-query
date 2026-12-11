"""
MySQL-protocol connection pool

Queue-based pool for mysql.connector connections.
Replaces DBUtils PooledDB for Doris and ClickHouse MySQL-protocol paths.

The design follows SQLAlchemy QueuePool and HikariCP connectionTestQuery.
"""

import logging
import threading
import time
from queue import Empty, Full, Queue
from typing import Any, Optional

import mysql.connector  # noqa: F401 — runtime dependency, not installed in dev venv

from .base_pool import BasePool, PoolStats
from .doris_session_reset import DorisSessionBaseline
from .exceptions import ConnectionPoolExhaustedError, PoolClosedError

logger = logging.getLogger(__name__)

# Ping only after this idle threshold in seconds.
IDLE_PING_THRESHOLD = 60.0


def _is_communication_error(error: mysql.connector.Error) -> bool:
    return error.errno in {2002, 2003, 2005, 2006, 2013, 2055} or (
        error.sqlstate is not None and error.sqlstate.startswith("08")
    )


class MySQLProtocolPool(BasePool):
    """MySQL-protocol connection pool.

    Use queue.Queue to manage mysql.connector borrows and returns.
    Idle-ping only when a connection exceeds IDLE_PING_THRESHOLD,
    avoiding an extra round trip on each short query.

    Thread-safe.
    """

    def __init__(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        database: str,
        min_size: int = 2,
        max_size: int = 20,
        autocommit: bool = False,
        connection_kwargs: Optional[dict[str, Any]] = None,
        reset_on_return: bool = False,
        restore_database_on_return: bool = False,
        _doris_endpoints: Optional[tuple[tuple[str, int], ...]] = None,
    ):
        """
        Args:
            host: MySQL host
            port: MySQL port
            user: Username
            password: Password
            database: Default database
            min_size: Minimum idle connections created at startup
            max_size: Maximum pool connections
            autocommit: Whether to autocommit (True for ClickHouse MySQL wire)
            connection_kwargs: Non-credential options passed to mysql.connector.connect
            reset_on_return: Roll back before return; disabled by default for Doris/ClickHouse compatibility
            restore_database_on_return: Restore the default database before return; enabled for MySQL
            _doris_endpoints: Internal ordered Doris FE addresses; other engines leave this unset
        """
        self._host = host
        self._port = port
        self._user = user
        self._password = password
        self._database = database
        self._max_size = max_size
        self._doris_endpoints = _doris_endpoints
        self._doris_failover = _doris_endpoints is not None and len(_doris_endpoints) > 1
        driver_kwargs = dict(connection_kwargs or {})
        self._require_tls = bool(driver_kwargs.pop("require_tls", False))
        self._connection_kwargs = {
            "charset": "utf8mb4",
            **driver_kwargs,
        }

        super().__init__()
        self._autocommit = autocommit
        self._reset_on_return = reset_on_return
        self._restore_database_on_return = restore_database_on_return
        self._pool: Queue = Queue(maxsize=max_size)
        self._lock = threading.Lock()
        self._size: int = 0
        self._closed: bool = False
        self._close_event = threading.Event()
        # Borrowed connections: id(conn) -> conn, retained for close().
        self._active_connections: dict[int, object] = {}
        # Idle return times: id(conn) -> timestamp for idle-ping.
        self._idle_since: dict[int, float] = {}

        # Baselines belong to physical connections. The separate lock also
        # covers connection creation while the pool lock is held.
        self._baseline_lock = threading.Lock()
        self._doris_baselines: dict[int, DorisSessionBaseline] = {}

        # Initialize the minimum connection count.
        for _ in range(min_size):
            try:
                conn = self._create_connection()
                self._pool.put_nowait(conn)
                self._size += 1
            except Exception as e:
                if self._doris_failover and (
                    not isinstance(e, mysql.connector.Error) or not _is_communication_error(e)
                ):
                    self.close()
                    raise
                logger.warning(f"Failed to create initial connection for {host}:{port}/{database}: {e}")

        logger.info(
            f"MySQLProtocolPool initialized: host={host}:{port}/{database}, "
            f"min={min_size}, max={max_size}, current={self._size}"
        )

    # ------------------------------------------------------------------
    #  BasePool interface implementation
    # ------------------------------------------------------------------

    def get_connection(self, timeout: float = 30.0):
        """Borrow a connection.

        1. Prefer an idle connection.
        2. If empty and below capacity, create a connection.
        3. At capacity, wait and raise ConnectionPoolExhaustedError on timeout.
        4. Ping connections idle beyond the threshold; discard dead ones and retry.

        Use a deadline so retries do not reset the timeout.
        """
        deadline = time.monotonic() + timeout
        while True:
            if self._closed:
                raise PoolClosedError(f"mysql://{self._host}:{self._port}/{self._database}")

            # 1. Try the idle queue.
            try:
                conn = self._pool.get_nowait()
            except Empty:
                pass
            else:
                with self._lock:
                    idle_start = self._idle_since.pop(id(conn), None)
                if idle_start is not None and (time.time() - idle_start) > IDLE_PING_THRESHOLD:
                    try:
                        conn.ping(reconnect=self._doris_endpoints is None)
                    except Exception as e:
                        logger.warning(f"Idle connection ping failed, discarding: {e}")
                        self._close_conn(conn)
                        with self._lock:
                            self._size = max(0, self._size - 1)
                        continue
                return self._activate_connection(conn)

            # 2. If empty, try to create a connection.
            with self._lock:
                if self._closed:
                    raise PoolClosedError(f"mysql://{self._host}:{self._port}/{self._database}")
                if self._size < self._max_size:
                    conn = self._create_connection()
                    self._size += 1
                    self._active_connections[id(conn)] = conn
                    self._record_borrow(conn)
                    return conn

            # 3. At capacity, wait for the remaining time.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ConnectionPoolExhaustedError(
                    f"mysql://{self._host}:{self._port}/{self._database}",
                    self._max_size,
                    timeout,
                )
            try:
                conn = self._pool.get(timeout=min(0.1, remaining))
            except Empty:
                if self._close_event.is_set():
                    raise PoolClosedError(
                        f"mysql://{self._host}:{self._port}/{self._database}"
                    )
                continue

            # 4. Apply idle-ping to connections obtained after waiting.
            with self._lock:
                idle_start = self._idle_since.pop(id(conn), None)
            if idle_start is not None and (time.time() - idle_start) > IDLE_PING_THRESHOLD:
                try:
                    conn.ping(reconnect=self._doris_endpoints is None)
                except Exception as e:
                    logger.warning(f"Idle connection ping failed, discarding: {e}")
                    self._close_conn(conn)
                    with self._lock:
                        self._size = max(0, self._size - 1)
                    continue

            return self._activate_connection(conn)

    def _activate_connection(self, conn):
        with self._lock:
            if not self._closed:
                self._active_connections[id(conn)] = conn
                self._record_borrow(conn)
                return conn
        self._close_conn(conn)
        with self._lock:
            self._size = max(0, self._size - 1)
        raise PoolClosedError(f"mysql://{self._host}:{self._port}/{self._database}")

    def return_connection(self, conn) -> None:
        """Return a connection to the pool."""
        if conn is None:
            return

        with self._lock:
            if self._active_connections.pop(id(conn), None) is None:
                return
            self._unrecord_borrow(conn)
            was_closed = self._closed

        try:
            reusable = not was_closed and self._prepare_return(conn)
        except Exception as exc:
            logger.warning("Failed to reset MySQL-protocol connection; discarding it (%s)", type(exc).__name__)
            reusable = False
        except BaseException:
            self._retire_connection(conn)
            raise
        if not reusable:
            self._retire_connection(conn)
            return

        # Recheck closure and enqueue in the same critical section so return_connection()
        # cannot return a connection after close() drains the pool.
        with self._lock:
            if not self._closed:
                try:
                    self._pool.put_nowait(conn)
                except Full:
                    pass
                else:
                    self._idle_since[id(conn)] = time.time()
                    return
        self._retire_connection(conn)

    def _prepare_return(self, conn) -> bool:
        if self._doris_endpoints is not None:
            with self._baseline_lock:
                baseline = self._doris_baselines.get(id(conn))
            return baseline is not None and baseline.restore(conn)

        if not conn.is_connected():
            return False
        if self._reset_on_return:
            conn.rollback()
        if self._restore_database_on_return:
            cursor = conn.cursor()
            try:
                escaped_database = self._database.replace("`", "``")
                cursor.execute(f"USE `{escaped_database}`")
            finally:
                cursor.close()
        return True

    def discard_connection(self, conn) -> None:
        """Close a borrowed connection and release its pool slot."""
        with self._lock:
            if self._active_connections.pop(id(conn), None) is None:
                return
            self._unrecord_borrow(conn)
        self._retire_connection(conn)

    def _retire_connection(self, conn) -> None:
        self._close_conn(conn)
        with self._lock:
            # Pool shutdown owns the connection count once it begins.
            if not self._closed:
                self._size -= 1

    def close(self) -> None:
        """Close the pool and release all connections."""
        with self._lock:
            self._closed = True
            self._close_event.set()

        # Close idle connections.
        while not self._pool.empty():
            try:
                conn = self._pool.get_nowait()
                self._close_conn(conn)
            except Empty:
                break

        # Close outstanding borrowed connections.
        with self._lock:
            active_conns = list(self._active_connections.values())
            self._active_connections.clear()
            self._idle_since.clear()
            self._borrowed_at.clear()
            self._borrowed_stack.clear()
        for conn in active_conns:
            self._close_conn(conn)

        if active_conns:
            logger.warning(
                f"MySQLProtocolPool({self._host}:{self._port}): "
                f"{len(active_conns)} active connection(s) were not returned before pool close"
            )

        self._size = 0
        logger.info(f"MySQLProtocolPool({self._host}:{self._port}) closed")

    def get_stats(self) -> PoolStats:
        """Return pool statistics."""
        with self._lock:
            active = len(self._active_connections)
        return PoolStats(
            engine=f"mysql://{self._host}:{self._port}/{self._database}",
            max_size=self._max_size,
            active_connections=active,
            idle_connections=self._pool.qsize(),
            total_connections=self._size,
        )

    @property
    def size(self) -> int:
        return self._size

    def _pool_label(self) -> str:
        return f"{self._host}:{self._port}/{self._database}"

    def _create_connection(self):
        """Create a MySQL connection."""
        endpoints = self._doris_endpoints or ((self._host, self._port),)
        kwargs = dict(self._connection_kwargs)
        if self._doris_failover:
            kwargs["connection_timeout"] = 10
        for index, (host, port) in enumerate(endpoints):
            try:
                conn = mysql.connector.connect(
                    host=host,
                    port=port,
                    user=self._user,
                    password=self._password,
                    database=self._database,
                    autocommit=self._autocommit,
                    **kwargs,
                )
                break
            except mysql.connector.Error as exc:
                # Retry connection establishment only. Authentication, permissions,
                # and database errors must remain visible to the caller.
                if not self._doris_failover or not _is_communication_error(exc) or index == len(endpoints) - 1:
                    raise
        if self._require_tls and not conn.is_secure:
            self._close_conn(conn)
            raise RuntimeError(f"MySQL TLS is required for {self._pool_label()}, but the connection is insecure")
        if self._doris_endpoints is not None:
            try:
                baseline = DorisSessionBaseline.capture(conn)
            except mysql.connector.Error as exc:
                logger.debug("Could not determine Doris session reset support (%s)", type(exc).__name__)
            else:
                if baseline is not None:
                    with self._baseline_lock:
                        self._doris_baselines[id(conn)] = baseline
        return conn

    def _needs_ping(self, conn) -> bool:
        """Whether an idle connection needs a liveness ping.

        The production idle-ping path is inlined in get_connection; this method is exposed for tests.
        """
        with self._lock:
            idle_start = self._idle_since.get(id(conn))
        if idle_start is None:
            return False  # Not idle (new or already borrowed), so no ping is needed.
        return (time.time() - idle_start) > IDLE_PING_THRESHOLD

    def _close_conn(self, conn) -> None:
        """Close a connection safely."""
        if self._doris_endpoints is not None:
            with self._baseline_lock:
                self._doris_baselines.pop(id(conn), None)
        try:
            conn.close()
        except Exception as e:
            logger.debug(f"Error closing connection: {e}")
