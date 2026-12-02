"""
ClickHouse native TCP connection pool

A native TCP pool on port 9000 using clickhouse-driver.
Implements the same BasePool lifecycle interface as ClickHouseHttpPool.

Native differs from HTTP:
- Batch insert: client.execute('INSERT INTO t VALUES', rows), with list parameters.
- Database switching uses the readable/writable client.connection.database per query.
"""
import logging
import threading
import time
from queue import Empty, Full, Queue

import clickhouse_driver

from .base_pool import BasePool, PoolStats
from .config import ClickHouseConfig
from .exceptions import ConnectionPoolExhaustedError, PoolClosedError
from .sql_safe import validate_identifier

logger = logging.getLogger(__name__)


class ClickHouseNativePool(BasePool):
    """ClickHouse native TCP connection pool.

    Use queue.Queue to manage clickhouse_driver.Client borrows and returns.
    Thread-safe.
    """

    def __init__(self, config: ClickHouseConfig, min_size: int = 2, max_size: int = 20):
        """
        Args:
            config: ClickHouse connection configuration
            min_size: Minimum idle connections created at startup
            max_size: Maximum pool connections
        """
        super().__init__()
        if min_size < 0:
            raise ValueError("min_size must be non-negative")
        if max_size <= 0:
            raise ValueError("max_size must be positive")
        if min_size > max_size:
            raise ValueError("min_size must not exceed max_size")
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
            f"ClickHouse native pool initialized: "
            f"host={config.host}:{config.port}/{config.database}, "
            f"min={min_size}, max={max_size}, current={self._size}"
        )

    # ------------------------------------------------------------------
    #  BasePool interface implementation
    # ------------------------------------------------------------------

    def get_connection(self, timeout: float = 30.0) -> clickhouse_driver.Client:
        """Borrow a connection.

        Args:
            timeout: Blocking wait timeout in seconds, default 30

        Returns:
            clickhouse_driver.Client instance

        Raises:
            PoolClosedError: Pool is closed
            ConnectionPoolExhaustedError: Wait timed out
        """
        pool_label = f"clickhouse-native://{self.config.host}:{self.config.port}/{self.config.database}"
        if self._closed:
            raise PoolClosedError(pool_label)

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
                raise PoolClosedError(pool_label)
            return client
        except Empty:
            pass

        # If the queue is empty, try to create a connection.
        with self._lock:
            if self._closed:
                raise PoolClosedError(pool_label)
            if self._size < self.max_size:
                client = self._create_client()
                self._size += 1
                self._active_connections.add(id(client))
                self._record_borrow(client)
                return client

        # At capacity, wait using the close event so borrowers do not wait until
        # the original timeout to learn that the pool closed.
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            with self._lock:
                if self._closed:
                    raise PoolClosedError(pool_label)

            try:
                client = self._pool.get_nowait()
            except Empty:
                if deadline is None:
                    wait_time = 0.1
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise ConnectionPoolExhaustedError(
                            pool_label, self.max_size, timeout
                        )
                    wait_time = min(0.1, remaining)

                if self._close_event.wait(wait_time):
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

    def return_connection(self, conn: clickhouse_driver.Client) -> None:
        """Return a connection."""
        self._unrecord_borrow(conn)
        with self._lock:
            self._active_connections.discard(id(conn))
            was_closed = self._closed

        if was_closed:
            self._close_client(conn)
            return

        # Restore the default before return: native sessions retain USE and the borrower
        # may have switched databases, so issue USE to avoid contaminating the pool.
        try:
            if self.config.database is not None:
                safe_database = validate_identifier(self.config.database, "database")
                conn.execute(f"USE {safe_database}")
        except Exception as e:
            logger.warning(f"Failed to restore default database before returning connection: {e}")
            self._close_client(conn)
            return

        # Enqueue under the lock and recheck _closed: after was_closed is captured,
        # concurrent close() may drain the pool while USE runs; do not requeue afterward.
        overflow = False
        with self._lock:
            if self._closed:
                overflow = True  # Closed: do not enqueue; close below.
            else:
                try:
                    self._pool.put_nowait(conn)
                except Full:
                    overflow = True
        if overflow:
            # If closed or full, close outside the lock to avoid I/O under lock.
            self._close_client(conn)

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
                f"ClickHouseNativePool({self.config.host}:{self.config.port}): "
                f"{active} active connection(s) were not returned before pool close"
            )

        self._size = 0
        logger.info(f"ClickHouseNativePool({self.config.host}:{self.config.port}) closed")

    def close_all(self) -> None:
        """Close all connections; compatibility alias for close."""
        self.close()

    def get_stats(self) -> PoolStats:
        """Return pool statistics."""
        with self._lock:
            active = len(self._active_connections)
        return PoolStats(
            engine=f"clickhouse-native://{self.config.host}:{self.config.port}/{self.config.database}",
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

    def _create_client(self) -> clickhouse_driver.Client:
        """Create a clickhouse-driver Client for native TCP."""
        return clickhouse_driver.Client(
            host=self.config.host,
            port=self.config.port,
            user=self.config.username,
            password=self.config.password,
            database=self.config.database,
        )

    def _close_client(self, client: clickhouse_driver.Client) -> None:
        """Close a client and update the pool count."""
        try:
            client.disconnect()
        except Exception as e:
            logger.error(f"Failed to close clickhouse native client: {e}")
        with self._lock:
            self._size = max(0, self._size - 1)
