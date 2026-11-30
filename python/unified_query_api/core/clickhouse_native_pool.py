"""
ClickHouse native TCP 连接池

使用 clickhouse-driver 库实现 native TCP 协议（端口 9000）连接池。
继承 BasePool，提供与 ClickHouseHttpPool 一致的连接池生命周期接口。

native 协议与 HTTP 的差异：
- 批量插入：client.execute('INSERT INTO t VALUES', rows)（params 为 list 即批量插入）
- database 切换：client.connection.database 可读写，随每次查询生效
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
    """ClickHouse native TCP 连接池。

    使用 queue.Queue 管理 clickhouse_driver.Client 实例的借还。
    Thread-safe.
    """

    def __init__(self, config: ClickHouseConfig, min_size: int = 2, max_size: int = 20):
        """
        Args:
            config: ClickHouse 连接配置
            min_size: 初始化时创建的最小空闲连接数
            max_size: 池中最大连接数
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

        # 初始化最小连接数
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
    #  BasePool 接口实现
    # ------------------------------------------------------------------

    def get_connection(self, timeout: float = 30.0) -> clickhouse_driver.Client:
        """获取连接。

        Args:
            timeout: 阻塞等待超时秒数，默认 30s

        Returns:
            clickhouse_driver.Client 实例

        Raises:
            PoolClosedError: 池已关闭
            ConnectionPoolExhaustedError: 等待超时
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

        # 队列空，尝试创建新连接
        with self._lock:
            if self._closed:
                raise PoolClosedError(pool_label)
            if self._size < self.max_size:
                client = self._create_client()
                self._size += 1
                self._active_connections.add(id(client))
                self._record_borrow(client)
                return client

        # 达上限，阻塞等待。使用 close event 作为唤醒通道，避免池关闭后
        # 等待线程必须等到原始 timeout 才能发现池已关闭。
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
        """归还连接。"""
        self._unrecord_borrow(conn)
        with self._lock:
            self._active_connections.discard(id(conn))
            was_closed = self._closed

        if was_closed:
            self._close_client(conn)
            return

        # 归还前恢复默认数据库：native 会话有状态（USE 持久化），借用者可能执行过
        # USE 切换服务端会话，必须用 USE 真实恢复，否则污染池内其他连接
        try:
            if self.config.database is not None:
                safe_database = validate_identifier(self.config.database, "database")
                conn.execute(f"USE {safe_database}")
        except Exception as e:
            logger.warning(f"Failed to restore default database before returning connection: {e}")
            self._close_client(conn)
            return

        # 入队放在锁内并再次检查 _closed：was_closed 快照后、USE 恢复执行期间
        # 并发 close() 可能已完成排空，此时入队会让连接滞留已关闭池而永远不被断开
        overflow = False
        with self._lock:
            if self._closed:
                overflow = True  # 已关闭：不入队，交给下方关闭
            else:
                try:
                    self._pool.put_nowait(conn)
                except Full:
                    overflow = True
        if overflow:
            # 池已关闭或池满未入队：锁外关闭（避免持锁做 IO）
            self._close_client(conn)

    def close(self) -> None:
        """关闭池和空闲连接；已借连接不中断，并在归还时关闭。"""
        with self._lock:
            self._closed = True
            self._close_event.set()

        # 关闭空闲连接
        while not self._pool.empty():
            try:
                client = self._pool.get_nowait()
                self._close_client(client)
            except Empty:
                break

        # 记录未归还的连接（best effort）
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
        """关闭所有连接（close 的别名，保持向后兼容）。"""
        self.close()

    def get_stats(self) -> PoolStats:
        """返回池统计信息。"""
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
    #  属性（向后兼容）
    # ------------------------------------------------------------------

    @property
    def size(self) -> int:
        return self._size

    @property
    def available(self) -> int:
        """空闲连接数（向后兼容）。"""
        return self._pool.qsize()

    @property
    def active(self) -> int:
        """已出借连接数（向后兼容）。"""
        with self._lock:
            return len(self._active_connections)

    @property
    def closed(self) -> bool:
        """连接池是否已关闭（向后兼容）。"""
        return self._closed

    def _pool_label(self) -> str:
        return f"{self.config.host}:{self.config.port}/{self.config.database}"

    # ------------------------------------------------------------------
    #  内部方法
    # ------------------------------------------------------------------

    def _create_client(self) -> clickhouse_driver.Client:
        """创建新的 clickhouse-driver Client（native TCP）。"""
        return clickhouse_driver.Client(
            host=self.config.host,
            port=self.config.port,
            user=self.config.username,
            password=self.config.password,
            database=self.config.database,
        )

    def _close_client(self, client: clickhouse_driver.Client) -> None:
        """关闭单个客户端并同步池计数。"""
        try:
            client.disconnect()
        except Exception as e:
            logger.error(f"Failed to close clickhouse native client: {e}")
        with self._lock:
            self._size = max(0, self._size - 1)
