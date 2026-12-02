"""
ClickHouse HTTP connection pool

An HTTP pool using clickhouse-connect.
Implements the shared BasePool lifecycle interface.
"""
import logging
import threading
import time
from queue import Empty, Full, Queue

import clickhouse_connect
from clickhouse_connect.driver import HttpClient

from .base_pool import BasePool, PoolStats
from .config import ClickHouseConfig
from .exceptions import ConnectionPoolExhaustedError, PoolClosedError

logger = logging.getLogger(__name__)


class ClickHouseHttpPool(BasePool):
    """ClickHouse HTTP connection pool.

    Use queue.Queue to manage clickhouse-connect HttpClient borrows and returns.
    Thread-safe.
    """

    def __init__(self, config: ClickHouseConfig, min_size: int = 2, max_size: int = 20):
        """
        Args:
            config: ClickHouse connection configuration
            min_size: Minimum idle connections created at startup
            max_size: Maximum connections, aligned with ConnectionPools.maxconnections (default 20)
        """
        super().__init__()
        self.config = config
        self.max_size = max_size
        self._pool: Queue = Queue(maxsize=max_size)
        self._lock = threading.Lock()
        self._size: int = 0
        self._closed: bool = False
        self._close_event = threading.Event()
        self._active_connections: set = set()

        # Initialize the minimum connection count.
        for _ in range(min_size):
            try:
                client = self._create_client()
                self._pool.put(client)
                self._size += 1
            except Exception as e:
                logger.warning(f"Failed to create initial connection: {e}")

        logger.info(
            f"ClickHouse HTTP pool initialized: "
            f"host={config.host}:{config.port}/{config.database}, "
            f"min={min_size}, max={max_size}, current={self._size}"
        )

    # ------------------------------------------------------------------
    #  BasePool interface implementation
    # ------------------------------------------------------------------

    def get_connection(self, timeout: float = 30.0) -> HttpClient:
        """Borrow a connection.

        Args:
            timeout: Blocking wait timeout in seconds, default 30

        Returns:
            clickhouse-connect HttpClient instance

        Raises:
            PoolClosedError: Pool is closed
            ConnectionPoolExhaustedError: Wait timed out
        """
        if self._closed:
            raise PoolClosedError(f"clickhouse-http://{self.config.host}:{self.config.port}/{self.config.database}")

        try:
            client = self._pool.get_nowait()
            with self._lock:
                if self._closed:
                    close_client = True
                else:
                    close_client = False
                    self._active_connections.add(id(client))
                    self._record_borrow(client)
            if close_client:
                self._close_client(client)
                raise PoolClosedError(
                    f"clickhouse-http://{self.config.host}:{self.config.port}/{self.config.database}"
                )
            return client
        except Empty:
            pass

        # If the queue is empty, try to create a connection.
        with self._lock:
            if self._closed:
                raise PoolClosedError(f"clickhouse-http://{self.config.host}:{self.config.port}/{self.config.database}")
            if self._size < self.max_size:
                client = self._create_client()
                self._size += 1
                self._active_connections.add(id(client))
                self._record_borrow(client)
                return client

        # At capacity, wait with short polling so close() can wake borrowers.
        pool_label = f"clickhouse-http://{self.config.host}:{self.config.port}/{self.config.database}"
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ConnectionPoolExhaustedError(pool_label, self.max_size, timeout)
            try:
                client = self._pool.get(timeout=min(0.1, remaining))
            except Empty:
                if self._close_event.is_set():
                    raise PoolClosedError(pool_label)
                continue

            with self._lock:
                if self._closed:
                    close_client = True
                else:
                    close_client = False
                    self._active_connections.add(id(client))
                    self._record_borrow(client)
            if close_client:
                self._close_client(client)
                raise PoolClosedError(pool_label)
            return client

    def return_connection(self, conn: HttpClient) -> None:
        """Return a connection."""
        self._unrecord_borrow(conn)
        with self._lock:
            self._active_connections.discard(id(conn))
            was_closed = self._closed

        if was_closed:
            self._close_client(conn)
            with self._lock:
                self._size = max(0, self._size - 1)
            return

        # Restore the default database before return to avoid contaminating the pool.
        # Use is not None: an empty string is a valid absence of a default database.
        try:
            if self.config.database is not None:
                conn.database = self.config.database
        except Exception as e:
            logger.warning(f"Failed to restore default database before returning connection: {e}")
            try:
                conn.close()
            except Exception as close_ex:
                logger.error(f"Failed to close connection after restore failure: {close_ex}")
            with self._lock:
                self._size = max(0, self._size - 1)
            return

        discard = False
        with self._lock:
            if self._closed:
                discard = True
            else:
                try:
                    self._pool.put_nowait(conn)
                except Full:
                    discard = True
        if discard:
            self._close_client(conn)
            with self._lock:
                self._size = max(0, self._size - 1)

    def close(self) -> None:
        """Close the pool and idle connections; close borrowed connections on return."""
        with self._lock:
            self._closed = True
            self._close_event.set()

        # Close idle connections.
        while not self._pool.empty():
            try:
                client = self._pool.get_nowait()
                self._close_client(client)
            except Empty:
                break

        # Record outstanding borrows on a best-effort basis.
        with self._lock:
            active = len(self._active_connections)
            self._active_connections.clear()
            self._borrowed_at.clear()
            self._borrowed_stack.clear()

        if active:
            logger.warning(
                f"ClickHouseHttpPool({self.config.host}:{self.config.port}): "
                f"{active} active connection(s) were not returned before pool close"
            )

        self._size = 0
        logger.info(f"ClickHouseHttpPool({self.config.host}:{self.config.port}) closed")

    def close_all(self) -> None:
        """Close all connections; compatibility alias for close."""
        self.close()

    def get_stats(self) -> PoolStats:
        """Return pool statistics."""
        with self._lock:
            active = len(self._active_connections)
        return PoolStats(
            engine=f"clickhouse-http://{self.config.host}:{self.config.port}/{self.config.database}",
            max_size=self.max_size,
            active_connections=active,
            idle_connections=self._pool.qsize(),
            total_connections=self._size,
        )

    # ------------------------------------------------------------------
    #  Compatibility properties
    # ------------------------------------------------------------------

    @property
    def size(self) -> int:
        return self._size

    @property
    def available(self) -> int:
        """Idle connection count (compatibility)."""
        return self._pool.qsize()

    @property
    def active(self) -> int:
        """Borrowed connection count (compatibility)."""
        with self._lock:
            return len(self._active_connections)

    @property
    def closed(self) -> bool:
        """Whether the pool is closed (compatibility)."""
        return self._closed

    def _pool_label(self) -> str:
        return f"{self.config.host}:{self.config.port}/{self.config.database}"

    # ------------------------------------------------------------------
    #  Internal methods
    # ------------------------------------------------------------------

    def _create_client(self) -> HttpClient:
        """Create a ClickHouse client."""
        return clickhouse_connect.get_client(
            host=self.config.host,
            port=self.config.port,
            username=self.config.username,
            password=self.config.password,
            database=self.config.database,
        )

    @staticmethod
    def _close_client(client: HttpClient) -> None:
        try:
            client.close()
        except Exception:
            logger.debug("Failed to close ClickHouse HTTP client", exc_info=True)
