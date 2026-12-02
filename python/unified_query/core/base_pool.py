"""
Abstract connection pool.

Defines the shared pool lifecycle interface implemented by ClickHouseHttpPool and MySQLProtocolPool.

The minimal interface follows SQLAlchemy QueuePool and Java javax.sql.DataSource.
"""
import logging
import time
import traceback
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class PoolStats:
    """Pool statistics common to all implementations.

    Attributes:
        engine: Engine identifier (for example, "clickhouse" or "doris")
        max_size: Maximum connections
        active_connections: Active borrowed connections
        idle_connections: Idle connections
        total_connections: Total connections (idle + active)
    """
    engine: str
    max_size: int
    active_connections: int
    idle_connections: int
    total_connections: int


class BasePool(ABC):
    """Abstract connection pool with a shared lifecycle interface.

    Concrete pools must implement:
    - get_connection: Borrow a connection; raise ConnectionPoolExhaustedError on timeout
    - return_connection: Return a connection
    - close: Close the pool and release connections
    - get_stats: Return pool statistics

    The base class provides shared leak detection:
    - _record_borrow / _unrecord_borrow: Called by subclasses on borrow and return
    - check_for_leaks: Warn about connections borrowed beyond the threshold
    """

    def __init__(self) -> None:
        # Leak tracking: id(conn) -> borrow timestamp and stack.
        self._borrowed_at: dict[int, float] = {}
        # Store traceback.StackSummary for lazy formatting and lower GC pressure.
        self._borrowed_stack: dict[int, traceback.StackSummary] = {}

    # ------------------------------------------------------------------
    #  Abstract interface implemented by subclasses
    # ------------------------------------------------------------------

    @abstractmethod
    def get_connection(self, timeout: float = 30.0) -> Any:
        """Borrow a connection.

        Args:
            timeout: Blocking wait timeout in seconds, default 30

        Returns:
            Database connection object

        Raises:
            ConnectionPoolExhaustedError: Wait timed out
            PoolClosedError: Pool is closed
        """
        ...

    @abstractmethod
    def return_connection(self, conn: Any) -> None:
        """Return a connection to the pool.

        Args:
            conn: Connection previously borrowed with get_connection
        """
        ...

    @abstractmethod
    def close(self) -> None:
        """Close the pool and release both idle and active connections."""
        ...

    @abstractmethod
    def get_stats(self) -> PoolStats:
        """Return pool statistics.

        Returns:
            PoolStats instance
        """
        ...

    @property
    @abstractmethod
    def size(self) -> int:
        """Current connection count (idle + active)."""
        ...

    # ------------------------------------------------------------------
    #  Shared leak detection; subclasses call _record_borrow and _unrecord_borrow.
    # ------------------------------------------------------------------

    def _record_borrow(self, conn: Any) -> None:
        """Record borrow time and the first eight stack frames for lazy formatting.

        Subclasses call this after borrowing successfully while holding self._lock.
        """
        self._borrowed_at[id(conn)] = time.monotonic()
        self._borrowed_stack[id(conn)] = traceback.extract_stack(limit=8)

    def _unrecord_borrow(self, conn: Any) -> None:
        """Remove a borrow record when returning or closing a connection.

        dict.pop is atomic under the CPython GIL.
        """
        self._borrowed_at.pop(id(conn), None)
        self._borrowed_stack.pop(id(conn), None)

    def check_for_leaks(self, max_lease_seconds: float = 300) -> None:
        """Warn with the borrow stack when a connection exceeds the lease threshold.

        Warn only; do not reclaim connections used by long queries.
        Subclasses must call super().__init__() to initialize _borrowed_at and _borrowed_stack;
        otherwise this method is a no-op.

        Args:
            max_lease_seconds: Borrow timeout threshold in seconds, default 300
        """
        if not hasattr(self, "_borrowed_at"):
            return
        now = time.monotonic()
        # list(dict.items()) is a safe snapshot under the CPython GIL.
        items = list(self._borrowed_at.items())
        for conn_id, borrowed_at in items:
            elapsed = now - borrowed_at
            if elapsed > max_lease_seconds:
                summary = self._borrowed_stack.get(conn_id)
                stack_text = "".join(summary.format()) if summary else "<no traceback>"
                logger.warning(
                    "Potential connection leak detected in %s(%s): "
                    "connection %d borrowed %.0fs ago (threshold=%.0fs)\n"
                    "Borrowed at:\n%s",
                    type(self).__name__,
                    self._pool_label(),
                    conn_id,
                    elapsed,
                    max_lease_seconds,
                    stack_text,
                )

    def _pool_label(self) -> str:
        """Pool identifier for logs; subclasses may override it."""
        return "unknown"
