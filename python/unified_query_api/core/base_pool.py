"""
连接池抽象基类

定义统一的连接池生命周期接口。所有池实现（ClickHouseHttpPool、MySQLProtocolPool）均继承此基类。

参考 SQLAlchemy QueuePool 和 Java javax.sql.DataSource 的最小接口设计。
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
    """连接池统计信息（通用字段，所有池实现均适用）。

    Attributes:
        engine: 引擎标识（如 "clickhouse"、"doris"）
        max_size: 最大连接数
        active_connections: 当前活跃（借出）连接数
        idle_connections: 当前空闲连接数
        total_connections: 总连接数（idle + active）
    """
    engine: str
    max_size: int
    active_connections: int
    idle_connections: int
    total_connections: int


class BasePool(ABC):
    """连接池抽象基类，定义统一的生命周期接口。

    所有具体的池实现必须实现以下方法：
    - get_connection: 获取连接，超时抛 ConnectionPoolExhaustedError
    - return_connection: 归还连接
    - close: 关闭池，释放所有连接
    - get_stats: 返回池统计信息

    基类提供连接泄漏检测的共享实现：
    - _record_borrow / _unrecord_borrow: 子类在借还时调用
    - check_for_leaks: 检测超阈值未归还连接，输出 warning
    """

    def __init__(self) -> None:
        # 连接泄漏检测: id(conn) → 借出时间戳 + 借出调用栈
        self._borrowed_at: dict[int, float] = {}
        # 存储 traceback.StackSummary（惰性格式化，减轻高频借出时的 GC 压力）
        self._borrowed_stack: dict[int, traceback.StackSummary] = {}

    # ------------------------------------------------------------------
    #  抽象接口（子类必须实现）
    # ------------------------------------------------------------------

    @abstractmethod
    def get_connection(self, timeout: float = 30.0) -> Any:
        """获取连接。

        Args:
            timeout: 阻塞等待超时秒数，默认 30s

        Returns:
            数据库连接对象

        Raises:
            ConnectionPoolExhaustedError: 等待超时
            PoolClosedError: 池已关闭
        """
        ...

    @abstractmethod
    def return_connection(self, conn: Any) -> None:
        """归还连接到池中。

        Args:
            conn: 之前通过 get_connection 获取的连接
        """
        ...

    @abstractmethod
    def close(self) -> None:
        """关闭池，释放所有连接（包括空闲和活跃的）。"""
        ...

    @abstractmethod
    def get_stats(self) -> PoolStats:
        """返回池统计信息。

        Returns:
            PoolStats 实例
        """
        ...

    @property
    @abstractmethod
    def size(self) -> int:
        """当前总连接数（idle + active）。"""
        ...

    # ------------------------------------------------------------------
    #  连接泄漏检测（共享实现，子类调用 _record_borrow / _unrecord_borrow 即可）
    # ------------------------------------------------------------------

    def _record_borrow(self, conn: Any) -> None:
        """记录连接借出时间戳和调用栈（截取前 8 帧，惰性格式化）。

        子类在 get_connection 成功借出后调用此方法，应在 self._lock 保护范围内。
        """
        self._borrowed_at[id(conn)] = time.monotonic()
        self._borrowed_stack[id(conn)] = traceback.extract_stack(limit=8)

    def _unrecord_borrow(self, conn: Any) -> None:
        """移除连接借出记录（归还或关闭时调用）。

        线程安全：dict.pop 在 CPython GIL 下是原子操作。
        """
        self._borrowed_at.pop(id(conn), None)
        self._borrowed_stack.pop(id(conn), None)

    def check_for_leaks(self, max_lease_seconds: float = 300) -> None:
        """检测连接泄漏（借出超过阈值未归还的连接，输出 warning 含借出调用栈）。

        仅告警不强制回收——避免误杀长查询。
        子类必须调用 super().__init__() 初始化 _borrowed_at / _borrowed_stack，
        否则此方法为 no-op。

        Args:
            max_lease_seconds: 连接借出超时阈值，默认 300 秒（5 分钟）
        """
        if not hasattr(self, "_borrowed_at"):
            return
        now = time.monotonic()
        # 在 CPython GIL 下 list(dict.items()) 是安全的快照操作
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
        """池标识字符串，用于日志输出。子类可覆盖以提供更精确的定位信息。"""
        return "unknown"
