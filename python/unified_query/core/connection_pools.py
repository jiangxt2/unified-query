"""
Connection-pool manager

Manage pools for multiple engines with thread-safe monitoring and lifecycle control.

Refactored on 2026/7/27:
- Removed DBUtils in favor of the BasePool interface.
- The MySQL protocol path uses MySQLProtocolPool.
- Pool keys include engine, address, database, and identity for isolation.
- LRU eviction with max_pools=16.
"""

import logging
import threading
from enum import Enum
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

if TYPE_CHECKING:
    from .events import QueryEvent, QueryEventListener

from .base_pool import BasePool, PoolStats
from .clickhouse_http_pool import ClickHouseHttpPool
from .clickhouse_native_pool import ClickHouseNativePool
from .config import ClickHouseConfig, DorisConfig, HiveConfig, MySQLConfig, PostgreSQLConfig
from .doris_endpoints import parse_doris_endpoints
from .exceptions import PoolClosedError
from .hive_pool import HivePool
from .mysql_protocol_pool import MySQLProtocolPool
from .postgresql_pool import PostgreSQLPool

logger = logging.getLogger(__name__)

# The first four items are engine/host/port/database; engine config adds identity.
PoolKey = Tuple[Any, ...]


class EngineType(str, Enum):
    """Database engine type."""

    DORIS = "doris"
    CLICKHOUSE = "clickhouse"
    MYSQL = "mysql"
    POSTGRESQL = "postgresql"
    HIVE = "hive"


class ConnectionPools:
    """
    Connection-pool manager

    Manage engine pools through the BasePool interface.
    Thread-safe with monitoring and lifecycle management.

    Pool keys include engine, address, database, and identity, isolating
    multiple instances and credentials for the same engine.
    """

    def __init__(
        self,
        min_size: int = 2,
        max_size: int = 20,
        pool_timeout: float = 30.0,
        max_pools: int = 16,
    ):
        """
        Initialize the connection-pool manager.

        Args:
            min_size: Minimum idle connections created at startup
            max_size: Maximum number of connections
            pool_timeout: Timeout in seconds when waiting for a full pool
            max_pools: Maximum pool count before LRU eviction
        """
        self._pools: Dict[PoolKey, BasePool] = {}
        self._pool_config_signatures: Dict[PoolKey, Any] = {}
        self._lock = threading.Lock()
        self._closed = False
        self._pending_pool_keys: set[PoolKey] = set()
        # Map connections to pool keys for return_connection.
        self._conn_pool_key: Dict[int, PoolKey] = {}

        # Track pool access order for LRU eviction.
        # max_pools is small (default 16), so O(n) list.remove() is acceptable.
        self._pool_order: List[PoolKey] = []
        self._max_pools = max_pools

        # Global query-event listeners.
        self._listeners: List["QueryEventListener"] = []

        # Background connection-leak detection thread.
        self._leak_thread: Optional[threading.Thread] = None
        self._leak_event: Optional[threading.Event] = None

        # Pool configuration.
        self._min_size = min_size
        self._max_size = max_size
        self._pool_timeout = pool_timeout

        logger.info(
            f"ConnectionPools initialized: min_size={min_size}, "
            f"max_size={max_size}, pool_timeout={pool_timeout}, max_pools={max_pools}"
        )

    # ==================== Pool key generation ====================

    @staticmethod
    def _make_pool_key(engine: EngineType, config: Any) -> PoolKey:
        """Derive a pool key from engine and config."""
        return (engine, *config.pool_key)

    @staticmethod
    def _config_signature(config: Any) -> Any:
        """Return a comparable full config without exposing it in pool keys or logs."""
        if hasattr(config, "model_dump"):
            signature = config.model_dump(mode="python")
        else:
            signature = dict(vars(config))
        if hasattr(config, "_normalized_protocol"):
            signature["protocol"] = config._normalized_protocol
        return signature

    @staticmethod
    def _resolve_pool_keys(
        pools: Dict[PoolKey, Any],
        engine: EngineType,
        host: Optional[str] = None,
        port: Optional[int] = None,
        database: Optional[str] = None,
        protocol: Optional[str] = None,
    ) -> List[PoolKey]:
        """Resolve matching pool keys.

        - When host/port/database are set, match the endpoint prefix; if protocol is set,
          also match the ClickHouse protocol suffix.
        - If any parameter is None, match every pool for the engine.
        """
        if host is not None and port is not None and database is not None:
            prefix = (engine, host, port, database)
            if protocol is not None:
                prefix_with_protocol = (*prefix, protocol)
                return [k for k in pools if k[:5] == prefix_with_protocol]
            return [k for k in pools if k[:4] == prefix]
        return [k for k in pools if k[0] == engine]

    # ==================== Pool creation and lookup ====================

    def get_or_create_pool(self, engine: EngineType, config: Any) -> BasePool:
        """
        Get or create a pool for the engine.

        The pool key is derived from config (engine, endpoint, database, and identity);
        callers do not need to supply it.

        Args:
            engine: Engine type
            config: Engine configuration

        Returns:
            BasePool instance
        """
        pool_key = self._make_pool_key(engine, config)

        with self._lock:
            return self._get_or_create_pool_unsafe(engine, config, pool_key)

    def _get_or_create_pool_unsafe(self, engine: EngineType, config: Any, pool_key: PoolKey) -> BasePool:
        """Get or create a pool while the manager lock is held."""
        if self._closed:
            raise PoolClosedError("ConnectionPools")
        signature = self._config_signature(config)
        if pool_key in self._pools:
            if self._pool_config_signatures.get(pool_key) == signature:
                self._touch_pool_unsafe(pool_key)
                return self._pools[pool_key]
            if not self._pool_is_idle_unsafe(pool_key):
                raise ValueError(
                    "Connection pool configuration changed for an endpoint and identity whose "
                    "existing pool still has borrowed connections; retry after those connections return"
                )
            logger.info("Replacing idle connection pool after configuration change: %s", pool_key)
            self._close_pool_internal(pool_key)

        self._evict_lru_if_needed()
        logger.info(
            f"Creating connection pool: engine={engine.value}, host={config.host}, "
            f"port={config.port}, database={config.database}"
        )
        pool = self._create_pool(engine, config)
        self._pools[pool_key] = pool
        self._pool_config_signatures[pool_key] = signature
        self._pool_order.append(pool_key)
        logger.info(f"Connection pool created: {pool_key}")
        return pool

    def _touch_pool_unsafe(self, pool_key: PoolKey):
        """Update LRU access order; the caller must hold _lock."""
        if pool_key in self._pool_order:
            self._pool_order.remove(pool_key)
            self._pool_order.append(pool_key)

    def _evict_lru_if_needed(self):
        """Above _max_pools, evict only the oldest pool without active or pending borrows."""
        while len(self._pools) >= self._max_pools:
            evict_key = next(
                (key for key in self._pool_order if self._pool_is_idle_unsafe(key)),
                None,
            )
            if evict_key is None:
                raise RuntimeError("Connection pool registry is full and every pool is currently in use")
            logger.warning(f"Evicting LRU pool: {evict_key} (pool count={len(self._pools)})")
            self._close_pool_internal(evict_key)

    def _pool_is_idle_unsafe(self, pool_key: PoolKey) -> bool:
        if pool_key in self._pending_pool_keys:
            return False
        pool = self._pools.get(pool_key)
        if pool is None:
            return False
        try:
            return pool.get_stats().active_connections == 0
        except Exception:
            logger.exception("Failed to inspect pool before automatic eviction: %s", pool_key)
            return False

    def _close_pool_internal(self, pool_key: PoolKey):
        """Close the specified pool while holding _lock."""
        pool = self._pools.pop(pool_key, None)
        self._pool_config_signatures.pop(pool_key, None)
        self._pending_pool_keys.discard(pool_key)
        if pool_key in self._pool_order:
            self._pool_order.remove(pool_key)
        # Clear connection-to-pool mappings for this pool.
        stale_ids = [cid for cid, pk in self._conn_pool_key.items() if pk == pool_key]
        for cid in stale_ids:
            del self._conn_pool_key[cid]
        if pool:
            try:
                # pool.close() runs under the lock; with max_pools=16 and lightweight close,
                # the impact is small. Revisit this if pool count or concurrency grows.
                pool.close()
                logger.info(f"Pool closed: {pool_key}")
            except Exception as e:
                logger.error(f"Failed to close pool {pool_key}: {e}")

    # ==================== Connection borrowing and return ====================

    def get_connection(self, engine: EngineType, config: Any):
        """
        Borrow a connection.

        Args:
            engine: Engine type
            config: Engine configuration

        Returns:
            Database connection
        """
        pool_key = self._make_pool_key(engine, config)
        with self._lock:
            pool = self._get_or_create_pool_unsafe(engine, config, pool_key)
            self._pending_pool_keys.add(pool_key)
        try:
            conn = pool.get_connection(timeout=self._pool_timeout)
        finally:
            with self._lock:
                self._pending_pool_keys.discard(pool_key)

        # Record the connection-to-pool mapping for return_connection.
        with self._lock:
            self._conn_pool_key[id(conn)] = pool_key

        return conn

    def return_connection(self, engine: EngineType, conn: Any) -> None:
        """
        Return a connection.

        Use _conn_pool_key to look up the pool by id(conn);
        engine remains for logging and backward compatibility.

        Args:
            engine: Engine type (for logging)
            conn: Database connection
        """
        if conn is None:
            return

        # Look up the pool key by id(conn).
        conn_id = id(conn)
        with self._lock:
            pool_key = self._conn_pool_key.pop(conn_id, None)
            pool = self._pools.get(pool_key) if pool_key else None

        if pool is None:
            logger.warning(f"No pool found for connection {conn_id}, closing directly")
            try:
                # clickhouse_driver.Client provides disconnect(), not close().
                if hasattr(conn, "close"):
                    conn.close()
                elif hasattr(conn, "disconnect"):
                    conn.disconnect()
            except Exception as e:
                logger.debug(f"Error closing orphaned connection: {e}")
            return

        pool.return_connection(conn)

    def discard_connection(self, engine: EngineType, conn: Any) -> None:
        """Remove a failed borrowed connection instead of returning it to its pool."""
        if conn is None:
            return
        conn_id = id(conn)
        with self._lock:
            pool_key = self._conn_pool_key.pop(conn_id, None)
            pool = self._pools.get(pool_key) if pool_key else None
        if pool is not None and hasattr(pool, "discard_connection"):
            pool.discard_connection(conn)
            return
        logger.warning("No discard-capable pool found for %s connection %s, closing directly", engine.value, conn_id)
        try:
            if hasattr(conn, "close"):
                conn.close()
            elif hasattr(conn, "disconnect"):
                conn.disconnect()
        except Exception as error:
            logger.debug("Error closing discarded connection: %s", error)

    # ==================== Pool statistics ====================

    def get_pool_stats(
        self,
        engine: EngineType,
        host: Optional[str] = None,
        port: Optional[int] = None,
        database: Optional[str] = None,
    ) -> Optional[PoolStats]:
        """
        Get pool statistics.

        Without host/port/database, return the first matching engine pool for compatibility.
        With all fields set, match the endpoint prefix and return the first matching identity.

        Args:
            engine: Engine type
            host: Host (optional)
            port: Port (optional)
            database: Database name (optional)

        Returns:
            PoolStats, or None if the pool does not exist
        """
        self._ensure_not_closed()

        with self._lock:
            keys = self._resolve_pool_keys(self._pools, engine, host, port, database)
            if not keys:
                return None
            pool = self._pools.get(keys[0])

        if not pool:
            return None
        return pool.get_stats()

    def get_all_pool_stats(self) -> Dict[str, PoolStats]:
        """
        Get statistics for all pools.

        Returns:
            Key format: "engine:host:port:database[:protocol][:user]" -> PoolStats
            Protocol and user suffixes distinguish pools at the same address.
        """
        self._ensure_not_closed()

        with self._lock:
            pools_snapshot = list(self._pools.items())

        stats = {}
        for pool_key, pool in pools_snapshot:
            pool_stats = pool.get_stats()
            engine, host, port, database = pool_key[:4]
            key_str = f"{engine.value}:{host}:{port}:{database}"
            if engine == EngineType.CLICKHOUSE and len(pool_key) > 5:
                key_str += f":{pool_key[4]}:user={pool_key[5]}"
            elif engine == EngineType.DORIS and len(pool_key) > 4:
                key_str += f":user={pool_key[4]}"
            elif engine == EngineType.MYSQL and len(pool_key) > 4:
                key_str += f":user={pool_key[4]}"
            elif engine == EngineType.POSTGRESQL and len(pool_key) > 5:
                key_str += f":schema={pool_key[4]}:user={pool_key[5]}"
            elif engine == EngineType.HIVE and len(pool_key) > 5:
                key_str += f":auth={pool_key[4]}:user={pool_key[5]}"
            stats[key_str] = pool_stats
        return stats

    # ==================== Pool shutdown ====================

    def close_pool(
        self,
        engine: EngineType,
        host: Optional[str] = None,
        port: Optional[int] = None,
        database: Optional[str] = None,
        *,
        protocol: Optional[str] = None,
    ) -> None:
        """
        Close pools.

        Without host/port/database, close all pools for the engine.
        With all fields set, close pools matching the endpoint; ClickHouse can also filter by protocol.

        Args:
            engine: Engine type
            host: Host (optional)
            port: Port (optional)
            database: Database name (optional)
            protocol: Normalized ClickHouse protocol (optional)
        """
        with self._lock:
            keys = self._resolve_pool_keys(self._pools, engine, host, port, database, protocol)
            for key in keys:
                logger.info(f"Closing connection pool: {key}")
                self._close_pool_internal(key)

    def add_listener(self, listener: "QueryEventListener") -> None:
        """
        Register a global query-event listener for all connectors.

        Args:
            listener: QueryEventListener instance
        """
        self._listeners.append(listener)

    def remove_listener(self, listener: "QueryEventListener") -> None:
        """
        Remove a global query-event listener.

        Args:
            listener: Previously registered QueryEventListener instance
        """
        if listener in self._listeners:
            self._listeners.remove(listener)

    def fire_event(self, event: "QueryEvent") -> None:
        """
        Dispatch an event to all global listeners.

        Listener exceptions are caught and do not propagate.

        Args:
            event: QueryEvent instance
        """
        for listener in self._listeners:
            try:
                listener.on_query_event(event)
            except Exception:
                logger.exception("listener.on_query_event failed (global-level)")

    def close_all_pools(self) -> None:
        """Close all pools."""
        if self._closed:
            logger.warning("Connection pools already closed")
            return

        self.stop_leak_detection()
        logger.info("Closing all connection pools")
        with self._lock:
            for pool_key in list(self._pools.keys()):
                pool = self._pools.pop(pool_key, None)
                if pool is None:
                    continue
                try:
                    logger.info(f"Closing pool: {pool_key}")
                    pool.close()
                except Exception as e:
                    logger.error(f"Failed to close pool {pool_key}: {e}")

            self._pools.clear()
            self._pool_config_signatures.clear()
            self._pool_order.clear()
            self._pending_pool_keys.clear()
            self._conn_pool_key.clear()
            self._closed = True
        logger.info("All connection pools closed")

    def start_leak_detection(self, interval: float = 10, threshold: float = 300) -> None:
        """Start the background connection-leak detector.

        Scan all pools every interval seconds and warn about leaks older than threshold.
        Repeated calls have no effect while the detector is running.

        Args:
            interval: Scan interval in seconds, default 10
            threshold: Leak threshold in seconds, default 300
        """
        if self._leak_thread is not None and self._leak_thread.is_alive():
            return

        self._leak_event = threading.Event()

        def _scan_loop():
            logger.info("Leak detection started: interval=%.0fs, threshold=%.0fs", interval, threshold)
            while not self._leak_event.is_set():
                self._leak_event.wait(interval)
                if self._leak_event.is_set():
                    break
                try:
                    with self._lock:
                        pools = list(self._pools.values())
                    for pool in pools:
                        pool.check_for_leaks(max_lease_seconds=threshold)
                except Exception as exc:
                    logger.warning("Leak detection scan error: %s", exc)
            logger.info("Leak detection stopped")

        self._leak_thread = threading.Thread(target=_scan_loop, daemon=True, name="leak-detection")
        self._leak_thread.start()

    def stop_leak_detection(self) -> None:
        """Stop the background connection-leak detector."""
        if self._leak_event is not None:
            self._leak_event.set()
        if self._leak_thread is not None:
            self._leak_thread.join(timeout=5)
            self._leak_thread = None
            self._leak_event = None

    def _ensure_not_closed(self) -> None:
        """Ensure the connection-pool manager is open."""
        if self._closed:
            raise PoolClosedError("ConnectionPools")

    # ==================== Internal pool creation ====================

    def _create_pool(self, engine: EngineType, config: Any) -> BasePool:
        """Create a pool."""
        try:
            if engine == EngineType.DORIS:
                return self._create_doris_pool(config)
            elif engine == EngineType.CLICKHOUSE:
                return self._create_clickhouse_pool(config)
            elif engine == EngineType.MYSQL:
                return self._create_mysql_pool(config)
            elif engine == EngineType.POSTGRESQL:
                return self._create_postgresql_pool(config)
            elif engine == EngineType.HIVE:
                return self._create_hive_pool(config)
            else:
                raise ValueError(f"Unsupported engine: {engine}")
        except Exception as e:
            logger.error(f"Failed to create connection pool for {engine}: {e}")
            raise

    def _create_doris_pool(self, config: DorisConfig) -> BasePool:
        """Create a Doris pool using the MySQL protocol."""
        return MySQLProtocolPool(
            host=config.host,
            port=config.port,
            user=config.username,
            password=config.password,
            database=config.database,
            min_size=self._min_size,
            max_size=self._max_size,
            restore_database_on_return=True,
            _doris_endpoints=parse_doris_endpoints(config.host, config.port),
        )

    def _create_mysql_pool(self, config: MySQLConfig) -> BasePool:
        """Create a MySQL pool using MySQLProtocolPool."""
        return MySQLProtocolPool(
            host=config.host,
            port=config.port,
            user=config.username,
            password=config.password,
            database=config.database,
            min_size=self._min_size,
            max_size=self._max_size,
            autocommit=config.autocommit,
            connection_kwargs=config.connection_kwargs,
            reset_on_return=not config.autocommit,
            restore_database_on_return=True,
        )

    def _create_postgresql_pool(self, config: PostgreSQLConfig) -> BasePool:
        """Create a PostgreSQL pool."""
        return PostgreSQLPool(
            config,
            min_size=self._min_size,
            max_size=self._max_size,
            timeout=self._pool_timeout,
        )

    def _create_hive_pool(self, config: HiveConfig) -> BasePool:
        """Create the optional Impyla HiveServer2 pool."""
        return HivePool(config, min_size=self._min_size, max_size=self._max_size)

    def _create_clickhouse_pool(self, config: ClickHouseConfig) -> BasePool:
        """Create a ClickHouse pool with the driver selected by protocol."""
        if config.is_http_protocol:
            return self._create_clickhouse_http_pool(config)
        elif config.is_native_protocol:
            return self._create_clickhouse_native_pool(config)
        else:
            return self._create_clickhouse_mysql_pool(config)

    def _create_clickhouse_http_pool(self, config: ClickHouseConfig) -> BasePool:
        """Create a ClickHouse HTTP pool."""
        return ClickHouseHttpPool(
            config,
            min_size=self._min_size,
            max_size=self._max_size,
        )

    def _create_clickhouse_native_pool(self, config: ClickHouseConfig) -> BasePool:
        """Create a ClickHouse native TCP pool."""
        return ClickHouseNativePool(
            config,
            min_size=self._min_size,
            max_size=self._max_size,
        )

    def _create_clickhouse_mysql_pool(self, config: ClickHouseConfig) -> BasePool:
        """Create a ClickHouse MySQL-protocol pool."""
        return MySQLProtocolPool(
            host=config.host,
            port=config.port,
            user=config.username,
            password=config.password,
            database=config.database,
            min_size=self._min_size,
            max_size=self._max_size,
            autocommit=True,
            restore_database_on_return=True,
        )

    # ==================== Context manager ====================

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close_all_pools()


# Global connection-pool manager instance.
_global_pools: Optional[ConnectionPools] = None
_global_pools_lock = threading.Lock()


def get_global_pools() -> ConnectionPools:
    """
    Get the global connection-pool manager instance.

    Returns:
        ConnectionPools instance
    """
    global _global_pools

    if _global_pools is None:
        with _global_pools_lock:
            if _global_pools is None:
                _global_pools = ConnectionPools()

    return _global_pools


def close_global_pools() -> None:
    """Close the global connection-pool manager."""
    global _global_pools

    if _global_pools is not None:
        with _global_pools_lock:
            if _global_pools is not None:
                _global_pools.close_all_pools()
                _global_pools = None
