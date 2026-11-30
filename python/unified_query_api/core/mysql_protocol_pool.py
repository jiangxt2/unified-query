"""
MySQL 协议连接池

Queue-based 连接池实现，管理 mysql.connector 连接实例。
替代 DBUtils PooledDB，同时服务 Doris 和 ClickHouse MySQL 协议两个路径。

设计参考 SQLAlchemy QueuePool 和 HikariCP 的 connectionTestQuery 策略。
"""

import logging
import threading
import time
from queue import Empty, Full, Queue
from typing import Any, Optional

import mysql.connector  # noqa: F401 — runtime dependency, not installed in dev venv

from .base_pool import BasePool, PoolStats
from .exceptions import ConnectionPoolExhaustedError, PoolClosedError

logger = logging.getLogger(__name__)

# 空闲超过此阈值（秒）才执行 ping 检测连接存活
IDLE_PING_THRESHOLD = 60.0


class MySQLProtocolPool(BasePool):
    """MySQL 协议连接池。

    使用 queue.Queue 管理 mysql.connector 连接实例的借还。
    支持 idle-ping 策略：仅在连接空闲超过 IDLE_PING_THRESHOLD 时才 ping，
    避免高频短查询场景的每次 borrow 都增加额外 RTT。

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
    ):
        """
        Args:
            host: MySQL 主机地址
            port: MySQL 端口
            user: 用户名
            password: 密码
            database: 默认数据库
            min_size: 初始化时创建的最小空闲连接数
            max_size: 池中最大连接数
            autocommit: 是否自动提交（ClickHouse MySQL 协议需要 True）
            connection_kwargs: 透传给 mysql.connector.connect 的非凭据驱动参数
            reset_on_return: 归还前回滚事务；默认关闭以保持现有 Doris/ClickHouse 行为
            restore_database_on_return: 归还前恢复默认数据库；MySQL 引擎启用
        """
        self._host = host
        self._port = port
        self._user = user
        self._password = password
        self._database = database
        self._max_size = max_size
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
        # 已借出连接: id(conn) → conn（存储引用以支持 close() 时关闭）
        self._active_connections: dict[int, object] = {}
        # 空闲连接归还时间: id(conn) → 归还时间戳（用于 idle-ping 判断）
        self._idle_since: dict[int, float] = {}

        # 初始化最小连接数
        for _ in range(min_size):
            try:
                conn = self._create_connection()
                self._pool.put_nowait(conn)
                self._size += 1
            except Exception as e:
                logger.warning(f"Failed to create initial connection for {host}:{port}/{database}: {e}")

        logger.info(
            f"MySQLProtocolPool initialized: host={host}:{port}/{database}, "
            f"min={min_size}, max={max_size}, current={self._size}"
        )

    # ------------------------------------------------------------------
    #  BasePool 接口实现
    # ------------------------------------------------------------------

    def get_connection(self, timeout: float = 30.0):
        """获取连接。

        1. 优先从空闲队列取
        2. 队列空且未达上限 → 创建新连接
        3. 达上限 → 阻塞等待，超时抛 ConnectionPoolExhaustedError
        4. 取到的连接若空闲超时 → ping 检测存活，死连接丢弃后循环重试

        使用 deadline 确保多轮循环（如 discard 死连接后重试）不会重复消费 timeout。
        """
        deadline = time.monotonic() + timeout
        while True:
            if self._closed:
                raise PoolClosedError(f"mysql://{self._host}:{self._port}/{self._database}")

            # 1. 尝试从空闲队列获取
            try:
                conn = self._pool.get_nowait()
            except Empty:
                pass
            else:
                with self._lock:
                    idle_start = self._idle_since.pop(id(conn), None)
                if idle_start is not None and (time.time() - idle_start) > IDLE_PING_THRESHOLD:
                    try:
                        conn.ping(reconnect=True)
                    except Exception as e:
                        logger.warning(f"Idle connection ping failed, discarding: {e}")
                        self._close_conn(conn)
                        with self._lock:
                            self._size = max(0, self._size - 1)
                        continue
                return self._activate_connection(conn)

            # 2. 队列空，尝试创建新连接
            with self._lock:
                if self._closed:
                    raise PoolClosedError(f"mysql://{self._host}:{self._port}/{self._database}")
                if self._size < self._max_size:
                    conn = self._create_connection()
                    self._size += 1
                    self._active_connections[id(conn)] = conn
                    self._record_borrow(conn)
                    return conn

            # 3. 达上限，阻塞等待（使用剩余时间，避免多轮重复消费 timeout）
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

            # 4. 阻塞取到的连接也需 idle-ping 检测
            with self._lock:
                idle_start = self._idle_since.pop(id(conn), None)
            if idle_start is not None and (time.time() - idle_start) > IDLE_PING_THRESHOLD:
                try:
                    conn.ping(reconnect=True)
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
        """归还连接到池中。"""
        if conn is None:
            return

        self._unrecord_borrow(conn)
        with self._lock:
            self._active_connections.pop(id(conn), None)
            was_closed = self._closed

        if was_closed:
            self._close_conn(conn)
            with self._lock:
                self._size = max(0, self._size - 1)
            return

        try:
            is_connected = conn.is_connected()
        except Exception:
            is_connected = False
        if not is_connected:
            self._close_conn(conn)
            with self._lock:
                self._size = max(0, self._size - 1)
            return

        if self._reset_on_return or self._restore_database_on_return:
            try:
                if self._reset_on_return:
                    conn.rollback()
                if self._restore_database_on_return:
                    cursor = conn.cursor()
                    try:
                        escaped_database = self._database.replace("`", "``")
                        cursor.execute(f"USE `{escaped_database}`")
                    finally:
                        cursor.close()
            except Exception as exc:
                logger.warning("Failed to reset MySQL connection; discarding it: %s", exc)
                self._close_conn(conn)
                with self._lock:
                    self._size = max(0, self._size - 1)
                return

        # 在同一个临界区内重新检查关闭状态并入队，避免 close() 排空后
        # return_connection() 又把连接放回已关闭的池。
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
            # 池已关闭或队列满：锁外关闭，避免持锁执行驱动 IO。
            with self._lock:
                self._idle_since.pop(id(conn), None)
            self._close_conn(conn)
            with self._lock:
                self._size = max(0, self._size - 1)

    def close(self) -> None:
        """关闭池，释放所有连接。"""
        with self._lock:
            self._closed = True
            self._close_event.set()

        # 关闭空闲连接
        while not self._pool.empty():
            try:
                conn = self._pool.get_nowait()
                self._close_conn(conn)
            except Empty:
                break

        # 关闭已借出未归还的连接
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
        """返回池统计信息。"""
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
        """创建新的 MySQL 连接。"""
        conn = mysql.connector.connect(
            host=self._host,
            port=self._port,
            user=self._user,
            password=self._password,
            database=self._database,
            autocommit=self._autocommit,
            **self._connection_kwargs,
        )
        if self._require_tls and not conn.is_secure:
            self._close_conn(conn)
            raise RuntimeError(f"MySQL TLS is required for {self._pool_label()}, but the connection is insecure")
        return conn

    def _needs_ping(self, conn) -> bool:
        """连接空闲超过阈值时需要 ping 检测存活。

        生产路径中 idle-ping 逻辑已内联在 get_connection 中，此方法 exposed for testing。
        """
        with self._lock:
            idle_start = self._idle_since.get(id(conn))
        if idle_start is None:
            return False  # 不在空闲集合中（可能是刚创建或已被取走），不需要 ping
        return (time.time() - idle_start) > IDLE_PING_THRESHOLD

    @staticmethod
    def _close_conn(conn) -> None:
        """安全关闭连接。"""
        try:
            conn.close()
        except Exception as e:
            logger.debug(f"Error closing connection: {e}")
