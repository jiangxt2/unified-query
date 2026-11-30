"""
连接池管理器

管理多个数据库引擎的连接池。线程安全，支持连接池监控和生命周期管理。

重构于 2026/7/27：
- 移除 DBUtils 依赖，统一使用 BasePool 接口
- MySQL 协议路径改用 MySQLProtocolPool
- 池 key 包含 EngineType、地址、数据库和连接身份，支持实例与租户凭据隔离
- LRU 淘汰机制，max_pools=16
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
from .exceptions import PoolClosedError
from .hive_pool import HivePool
from .mysql_protocol_pool import MySQLProtocolPool
from .postgresql_pool import PostgreSQLPool

logger = logging.getLogger(__name__)

# 前四项固定为 engine/host/port/database，其余项由引擎配置补充连接身份。
PoolKey = Tuple[Any, ...]


class EngineType(str, Enum):
    """数据库引擎类型"""

    DORIS = "doris"
    CLICKHOUSE = "clickhouse"
    MYSQL = "mysql"
    POSTGRESQL = "postgresql"
    HIVE = "hive"


class ConnectionPools:
    """
    连接池管理器

    使用 BasePool 统一接口管理不同引擎的连接池。
    线程安全，支持连接池监控和生命周期管理。

    pool key 包含 EngineType、地址、数据库和连接身份，支持同一引擎下的
    多实例及多租户凭据隔离。
    """

    def __init__(
        self,
        min_size: int = 2,
        max_size: int = 20,
        pool_timeout: float = 30.0,
        max_pools: int = 16,
    ):
        """
        初始化连接池管理器

        Args:
            min_size: 启动时创建的最小空闲连接数
            max_size: 连接池允许的最大连接数
            pool_timeout: 连接池满时阻塞等待超时秒数
            max_pools: 最大池数量（超出时 LRU 淘汰最久未使用的池）
        """
        self._pools: Dict[PoolKey, BasePool] = {}
        self._pool_config_signatures: Dict[PoolKey, Any] = {}
        self._lock = threading.Lock()
        self._closed = False
        self._pending_pool_keys: set[PoolKey] = set()
        # conn → pool key 映射，用于 return_connection 反查池
        self._conn_pool_key: Dict[int, PoolKey] = {}

        # LRU 淘汰：记录池的访问顺序
        # 设计假设 max_pools 较小（默认 16），_touch_pool_unsafe 的 list.remove() 为 O(n) 可接受
        self._pool_order: List[PoolKey] = []
        self._max_pools = max_pools

        # 全局查询事件监听器
        self._listeners: List["QueryEventListener"] = []

        # 连接泄漏检测后台线程
        self._leak_thread: Optional[threading.Thread] = None
        self._leak_event: Optional[threading.Event] = None

        # 连接池配置
        self._min_size = min_size
        self._max_size = max_size
        self._pool_timeout = pool_timeout

        logger.info(
            f"ConnectionPools initialized: min_size={min_size}, "
            f"max_size={max_size}, pool_timeout={pool_timeout}, max_pools={max_pools}"
        )

    # ==================== 池 Key 生成 ====================

    @staticmethod
    def _make_pool_key(engine: EngineType, config: Any) -> PoolKey:
        """从 engine + config 推导池 key"""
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
        """解析匹配的池 key 列表

        - host/port/database 全提供 → 按三元组前缀匹配；protocol 同时提供时，
          进一步精确匹配 ClickHouse 的协议尾元
        - 任一参数为 None → 匹配该 engine 下所有池
        """
        if host is not None and port is not None and database is not None:
            prefix = (engine, host, port, database)
            if protocol is not None:
                prefix_with_protocol = (*prefix, protocol)
                return [k for k in pools if k[:5] == prefix_with_protocol]
            return [k for k in pools if k[:4] == prefix]
        return [k for k in pools if k[0] == engine]

    # ==================== 池创建与获取 ====================

    def get_or_create_pool(self, engine: EngineType, config: Any) -> BasePool:
        """
        获取或创建指定引擎的连接池

        pool key 从 config 内部推导（engine + endpoint + database + identity），
        调用方无需显式传入 key。

        Args:
            engine: 引擎类型
            config: 引擎配置

        Returns:
            BasePool 连接池实例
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
        """更新池的 LRU 访问顺序（假定已持有 _lock，供内部 locked 路径调用）"""
        if pool_key in self._pool_order:
            self._pool_order.remove(pool_key)
            self._pool_order.append(pool_key)

    def _evict_lru_if_needed(self):
        """超出 _max_pools 时只淘汰没有借用或待借连接的最旧池。"""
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
        """内部：关闭指定池（持有 _lock 时调用）"""
        pool = self._pools.pop(pool_key, None)
        self._pool_config_signatures.pop(pool_key, None)
        self._pending_pool_keys.discard(pool_key)
        if pool_key in self._pool_order:
            self._pool_order.remove(pool_key)
        # 清理该池所有的 conn→pool 映射，防止残留条目累积
        stale_ids = [cid for cid, pk in self._conn_pool_key.items() if pk == pool_key]
        for cid in stale_ids:
            del self._conn_pool_key[cid]
        if pool:
            try:
                # 注：pool.close() 在锁内执行——当前 max_pools=16 且关闭操作轻量，
                # 影响可忽略。若将来池规模或并发量增大，可将 close 移出锁外
                pool.close()
                logger.info(f"Pool closed: {pool_key}")
            except Exception as e:
                logger.error(f"Failed to close pool {pool_key}: {e}")

    # ==================== 连接获取与归还 ====================

    def get_connection(self, engine: EngineType, config: Any):
        """
        从连接池获取连接

        Args:
            engine: 引擎类型
            config: 引擎配置

        Returns:
            数据库连接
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

        # 记录 conn → pool key 映射，用于 return_connection 反查。
        with self._lock:
            self._conn_pool_key[id(conn)] = pool_key

        return conn

    def return_connection(self, engine: EngineType, conn: Any) -> None:
        """
        归还连接

        通过内部 _conn_pool_key 映射反查池（id(conn) → pool_key），
        engine 参数保留用于日志和向后兼容。

        Args:
            engine: 引擎类型（日志用途）
            conn: 数据库连接
        """
        if conn is None:
            return

        # 通过 id(conn) 反查 pool key
        conn_id = id(conn)
        with self._lock:
            pool_key = self._conn_pool_key.pop(conn_id, None)
            pool = self._pools.get(pool_key) if pool_key else None

        if pool is None:
            logger.warning(f"No pool found for connection {conn_id}, closing directly")
            try:
                # clickhouse_driver.Client 只有 disconnect()，无 close()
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

    # ==================== 池统计 ====================

    def get_pool_stats(
        self,
        engine: EngineType,
        host: Optional[str] = None,
        port: Optional[int] = None,
        database: Optional[str] = None,
    ) -> Optional[PoolStats]:
        """
        获取连接池统计信息

        未提供 host/port/database 时，返回该 engine 下第一个匹配池的统计（向后兼容）。
        全部提供时按端点前缀匹配；同一端点存在多个登录身份时返回第一个匹配池。

        Args:
            engine: 引擎类型
            host: 主机地址（可选）
            port: 端口（可选）
            database: 数据库名（可选）

        Returns:
            PoolStats 或 None（如果连接池不存在）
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
        获取所有连接池的统计信息

        Returns:
            key 格式 "engine:host:port:database[:protocol][:user]" → PoolStats
            （protocol 和 user 尾元区分同一地址下协议或身份不同的池）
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

    # ==================== 池关闭 ====================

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
        关闭连接池

        未提供 host/port/database → 关闭该 engine 下所有池。
        全部提供 → 关闭匹配该端点前缀的所有身份池；ClickHouse 可用 protocol 进一步缩小范围。

        Args:
            engine: 引擎类型
            host: 主机地址（可选）
            port: 端口（可选）
            database: 数据库名（可选）
            protocol: ClickHouse 规范化协议（可选）
        """
        with self._lock:
            keys = self._resolve_pool_keys(self._pools, engine, host, port, database, protocol)
            for key in keys:
                logger.info(f"Closing connection pool: {key}")
                self._close_pool_internal(key)

    def add_listener(self, listener: "QueryEventListener") -> None:
        """
        注册全局查询事件监听器（对所有 connector 生效）。

        Args:
            listener: QueryEventListener 实例
        """
        self._listeners.append(listener)

    def remove_listener(self, listener: "QueryEventListener") -> None:
        """
        移除全局查询事件监听器。

        Args:
            listener: 之前注册的 QueryEventListener 实例
        """
        if listener in self._listeners:
            self._listeners.remove(listener)

    def fire_event(self, event: "QueryEvent") -> None:
        """
        触发事件到所有全局 listener。

        每个 listener 调用包裹 try-except，异常不传播。

        Args:
            event: QueryEvent 实例
        """
        for listener in self._listeners:
            try:
                listener.on_query_event(event)
            except Exception:
                logger.exception("listener.on_query_event failed (global-level)")

    def close_all_pools(self) -> None:
        """关闭所有连接池"""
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
        """启动连接泄漏检测后台线程。

        每 interval 秒扫描所有池，泄漏超过 threshold 秒的连接输出 warning 日志。
        重复调用无副作用（已启动时忽略）。

        Args:
            interval: 扫描间隔秒数，默认 10 秒
            threshold: 泄漏阈值秒数，默认 300 秒（5 分钟）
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
        """停止连接泄漏检测后台线程。"""
        if self._leak_event is not None:
            self._leak_event.set()
        if self._leak_thread is not None:
            self._leak_thread.join(timeout=5)
            self._leak_thread = None
            self._leak_event = None

    def _ensure_not_closed(self) -> None:
        """确保连接池管理器未关闭"""
        if self._closed:
            raise PoolClosedError("ConnectionPools")

    # ==================== 内部：池创建 ====================

    def _create_pool(self, engine: EngineType, config: Any) -> BasePool:
        """创建连接池"""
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
        """创建 Doris 连接池（MySQL 协议）"""
        return MySQLProtocolPool(
            host=config.host,
            port=config.port,
            user=config.username,
            password=config.password,
            database=config.database,
            min_size=self._min_size,
            max_size=self._max_size,
            restore_database_on_return=True,
        )

    def _create_mysql_pool(self, config: MySQLConfig) -> BasePool:
        """创建 MySQL 连接池，复用现有 MySQLProtocolPool。"""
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
        """创建 PostgreSQL 连接池。"""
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
        """创建 ClickHouse 连接池（根据协议自动选择驱动）"""
        if config.is_http_protocol:
            return self._create_clickhouse_http_pool(config)
        elif config.is_native_protocol:
            return self._create_clickhouse_native_pool(config)
        else:
            return self._create_clickhouse_mysql_pool(config)

    def _create_clickhouse_http_pool(self, config: ClickHouseConfig) -> BasePool:
        """创建 ClickHouse HTTP 连接池"""
        return ClickHouseHttpPool(
            config,
            min_size=self._min_size,
            max_size=self._max_size,
        )

    def _create_clickhouse_native_pool(self, config: ClickHouseConfig) -> BasePool:
        """创建 ClickHouse native TCP 连接池"""
        return ClickHouseNativePool(
            config,
            min_size=self._min_size,
            max_size=self._max_size,
        )

    def _create_clickhouse_mysql_pool(self, config: ClickHouseConfig) -> BasePool:
        """创建 ClickHouse 连接池（MySQL 协议）"""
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

    # ==================== 上下文管理器 ====================

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close_all_pools()


# 全局连接池管理器实例
_global_pools: Optional[ConnectionPools] = None
_global_pools_lock = threading.Lock()


def get_global_pools() -> ConnectionPools:
    """
    获取全局连接池管理器实例

    Returns:
        ConnectionPools 实例
    """
    global _global_pools

    if _global_pools is None:
        with _global_pools_lock:
            if _global_pools is None:
                _global_pools = ConnectionPools()

    return _global_pools


def close_global_pools() -> None:
    """关闭全局连接池管理器"""
    global _global_pools

    if _global_pools is not None:
        with _global_pools_lock:
            if _global_pools is not None:
                _global_pools.close_all_pools()
                _global_pools = None
