"""Queue-based HiveServer2 pool using the optional Impyla DB-API driver."""

import logging
import threading
import time
from queue import Empty, Full, Queue

from .base_pool import BasePool, PoolStats
from .config import HiveConfig
from .exceptions import ConnectionPoolExhaustedError, PoolClosedError

logger = logging.getLogger(__name__)

# As in MySQLProtocolPool, check liveness only after the idle threshold,
# avoiding an extra HiveServer2 round trip for each short query.
IDLE_PING_THRESHOLD = 60.0


class HivePool(BasePool):
    def __init__(self, config: HiveConfig, min_size: int = 0, max_size: int = 10):
        super().__init__()
        self.config = config
        self._max_size = max_size
        self._pool: Queue = Queue(maxsize=max_size)
        self._lock = threading.Lock()
        self._size = 0
        self._closed = False
        self._close_event = threading.Event()
        self._active: dict[int, object] = {}
        self._idle_since: dict[int, float] = {}
        for _ in range(min_size):
            try:
                connection = self._create_connection()
                self._pool.put_nowait(connection)
                # Check liveness on first borrow to preserve startup validation.
                self._idle_since[id(connection)] = 0.0
                self._size += 1
            except Exception as error:
                logger.warning("Failed to create initial HiveServer2 connection: %s", error)

    def _create_connection(self):
        try:
            from impala.dbapi import connect
        except ImportError as error:
            raise RuntimeError("Hive support requires the optional dependency: uv sync --extra hive") from error
        return connect(**self.config.connection_kwargs)

    def get_connection(self, timeout: float = 30.0):
        deadline = time.monotonic() + timeout
        while True:
            if self._closed:
                raise PoolClosedError(self._pool_label())
            try:
                connection = self._pool.get_nowait()
            except Empty:
                connection = None

            if connection is not None and not self._is_healthy_after_idle(connection):
                logger.warning("Discarding an unhealthy HiveServer2 connection")
                self._discard(connection)
                continue

            with self._lock:
                closed = self._closed
                if not closed and connection is None and self._size < self._max_size:
                    connection = self._create_connection()
                    self._size += 1
            if closed:
                if connection is not None:
                    self._discard(connection)
                raise PoolClosedError(self._pool_label())
            if connection is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ConnectionPoolExhaustedError(self._pool_label(), self._max_size, timeout)
                try:
                    connection = self._pool.get(timeout=min(0.1, remaining))
                except Empty:
                    if self._close_event.is_set():
                        raise PoolClosedError(self._pool_label())
                    continue
                if not self._is_healthy_after_idle(connection):
                    logger.warning("Discarding an unhealthy HiveServer2 connection")
                    self._discard(connection)
                    continue

            with self._lock:
                if self._closed:
                    discard = True
                else:
                    discard = False
                    self._active[id(connection)] = connection
                    self._record_borrow(connection)
            if discard:
                self._discard(connection)
                raise PoolClosedError(self._pool_label())
            return connection

    def _is_healthy_after_idle(self, connection) -> bool:
        with self._lock:
            idle_start = self._idle_since.pop(id(connection), None)
        if idle_start is None or (time.time() - idle_start) <= IDLE_PING_THRESHOLD:
            return True
        return self._is_healthy(connection)

    @staticmethod
    def _is_healthy(connection) -> bool:
        """Open a lightweight HS2 operation so server restarts cannot poison the pool."""
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT 1")
            return True
        except Exception:
            return False
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    logger.debug("Failed to close HiveServer2 health-check cursor", exc_info=True)

    def return_connection(self, conn) -> None:
        if conn is None:
            return
        with self._lock:
            self._active.pop(id(conn), None)
            self._unrecord_borrow(conn)
            closed = self._closed
        if closed:
            self._discard(conn)
            return
        discard = False
        with self._lock:
            if self._closed:
                discard = True
            else:
                self._idle_since[id(conn)] = time.time()
                try:
                    self._pool.put_nowait(conn)
                except Full:
                    discard = True
                    self._idle_since.pop(id(conn), None)
        if discard:
            self._discard(conn)

    def discard_connection(self, conn) -> None:
        if conn is None:
            return
        with self._lock:
            self._active.pop(id(conn), None)
            self._unrecord_borrow(conn)
            self._idle_since.pop(id(conn), None)
        self._discard(conn)

    def _discard(self, conn) -> None:
        try:
            conn.close()
        except Exception:
            logger.debug("Failed to close discarded HiveServer2 connection", exc_info=True)
        finally:
            with self._lock:
                self._idle_since.pop(id(conn), None)
                self._size = max(0, self._size - 1)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._close_event.set()
            active = list(self._active.values())
            self._active.clear()
            self._idle_since.clear()
        while True:
            try:
                self._discard(self._pool.get_nowait())
            except Empty:
                break
        for connection in active:
            self._discard(connection)

    def get_stats(self) -> PoolStats:
        with self._lock:
            active = len(self._active)
            size = self._size
        return PoolStats(
            "hive://" + self._pool_label(),
            self._max_size,
            active,
            self._pool.qsize(),
            size,
        )

    @property
    def size(self) -> int:
        with self._lock:
            return self._size

    def _pool_label(self) -> str:
        return f"{self.config.host}:{self.config.port}/{self.config.database}"
