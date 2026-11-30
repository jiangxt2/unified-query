"""
ClickHouse HTTP 连接池

使用 clickhouse-connect 库实现 HTTP 协议连接池。
继承 BasePool，提供统一的连接池生命周期接口。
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
    """ClickHouse HTTP 连接池。

    使用 queue.Queue 管理 clickhouse-connect HttpClient 实例的借还。
    Thread-safe.
    """

    def __init__(self, config: ClickHouseConfig, min_size: int = 2, max_size: int = 20):
        """
        Args:
            config: ClickHouse 连接配置
            min_size: 初始化时创建的最小空闲连接数
            max_size: 池中最大连接数（对齐 ConnectionPools.maxconnections，默认 20）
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

        # 初始化最小连接数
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
    #  BasePool 接口实现
    # ------------------------------------------------------------------

    def get_connection(self, timeout: float = 30.0) -> HttpClient:
        """获取连接。

        Args:
            timeout: 阻塞等待超时秒数，默认 30s

        Returns:
            clickhouse-connect HttpClient 实例

        Raises:
            PoolClosedError: 池已关闭
            ConnectionPoolExhaustedError: 等待超时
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

        # 队列空，尝试创建新连接
        with self._lock:
            if self._closed:
                raise PoolClosedError(f"clickhouse-http://{self.config.host}:{self.config.port}/{self.config.database}")
            if self._size < self.max_size:
                client = self._create_client()
                self._size += 1
                self._active_connections.add(id(client))
                self._record_borrow(client)
                return client

        # 达上限，阻塞等待；短轮询使 close() 能及时唤醒等待线程。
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
        """归还连接。"""
        self._unrecord_borrow(conn)
        with self._lock:
            self._active_connections.discard(id(conn))
            was_closed = self._closed

        if was_closed:
            self._close_client(conn)
            with self._lock:
                self._size = max(0, self._size - 1)
            return

        # 归还前恢复默认数据库，避免 database 切换污染池内其他连接
        # 使用 is not None 而非 truthiness：空字符串是合法的"无默认数据库"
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
                f"ClickHouseHttpPool({self.config.host}:{self.config.port}): "
                f"{active} active connection(s) were not returned before pool close"
            )

        self._size = 0
        logger.info(f"ClickHouseHttpPool({self.config.host}:{self.config.port}) closed")

    def close_all(self) -> None:
        """关闭所有连接（close 的别名，保持向后兼容）。"""
        self.close()

    def get_stats(self) -> PoolStats:
        """返回池统计信息。"""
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

    def _create_client(self) -> HttpClient:
        """创建新的 ClickHouse 客户端。"""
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
