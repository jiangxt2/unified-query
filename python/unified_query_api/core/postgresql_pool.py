"""PostgreSQL pool adapter for the existing ``BasePool`` contract."""

import logging
import threading
from typing import Any

from .base_pool import BasePool, PoolStats
from .config import PostgreSQLConfig
from .exceptions import ConnectionPoolExhaustedError, PoolClosedError

logger = logging.getLogger(__name__)


class PostgreSQLPool(BasePool):
    """Wrap psycopg's maintained pool behind unified-query's pool interface."""

    def __init__(
        self,
        config: PostgreSQLConfig,
        min_size: int = 2,
        max_size: int = 20,
        timeout: float = 30.0,
    ) -> None:
        super().__init__()
        try:
            from psycopg.rows import dict_row
            from psycopg_pool import ConnectionPool
        except ImportError as exc:
            raise RuntimeError(
                "PostgreSQL support requires the optional dependency; install unified-query-api[postgres]"
            ) from exc

        self.config = config
        self.max_size = max_size
        self._lock = threading.Lock()
        self._closed = False
        self._active_connections: dict[int, Any] = {}
        kwargs = dict(config.connection_kwargs)
        kwargs["row_factory"] = dict_row
        self._pool = ConnectionPool(
            kwargs=kwargs,
            min_size=min_size,
            max_size=max_size,
            timeout=timeout,
            open=False,
            check=ConnectionPool.check_connection,
            name=f"unified-query-{config.host}-{config.port}-{config.database}",
        )
        self._pool.open(wait=False)

    def get_connection(self, timeout: float = 30.0):
        if self._closed:
            raise PoolClosedError(self._pool_label())
        try:
            conn = self._pool.getconn(timeout=timeout)
        except Exception as exc:
            if type(exc).__name__ == "PoolTimeout":
                raise ConnectionPoolExhaustedError(self._pool_label(), self.max_size, timeout) from exc
            if type(exc).__name__ == "PoolClosed":
                raise PoolClosedError(self._pool_label()) from exc
            raise
        with self._lock:
            self._active_connections[id(conn)] = conn
            self._record_borrow(conn)
        return conn

    def return_connection(self, conn) -> None:
        if conn is None:
            return
        self._unrecord_borrow(conn)
        with self._lock:
            self._active_connections.pop(id(conn), None)
            closed = self._closed
        if closed:
            try:
                conn.close()
            except Exception:
                logger.debug("Failed to close PostgreSQL connection returned after pool close", exc_info=True)
            return
        try:
            if not conn.closed:
                conn.rollback()
        except Exception:
            logger.exception("Failed to reset PostgreSQL connection; discarding it")
            try:
                conn.close()
            except Exception:
                logger.debug("Failed to close PostgreSQL connection", exc_info=True)
        try:
            self._pool.putconn(conn)
        except Exception:
            logger.exception("Failed to return PostgreSQL connection")
            try:
                conn.close()
            except Exception:
                logger.debug("Failed to close PostgreSQL connection", exc_info=True)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            active = list(self._active_connections.values())
            self._active_connections.clear()
            self._borrowed_at.clear()
            self._borrowed_stack.clear()
        for conn in active:
            try:
                conn.close()
            except Exception:
                logger.exception("Failed to close active PostgreSQL connection")
        self._pool.close()

    def get_stats(self) -> PoolStats:
        stats = self._pool.get_stats()
        with self._lock:
            active = len(self._active_connections)
        return PoolStats(
            engine=self._pool_label(),
            max_size=self.max_size,
            active_connections=active,
            idle_connections=int(stats.get("pool_available", 0)),
            total_connections=int(stats.get("pool_size", 0)),
        )

    @property
    def size(self) -> int:
        return int(self._pool.get_stats().get("pool_size", 0))

    def _pool_label(self) -> str:
        return f"postgresql://{self.config.host}:{self.config.port}/{self.config.database}/{self.config.schema_name}"
