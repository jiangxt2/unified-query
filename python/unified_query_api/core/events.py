"""
查询级可观测性事件模型

提供 Observer/Hook 模式的核心组件：
- QueryEvent: 查询事件 dataclass
- QueryEventListener: 抽象监听器接口
- LoggingListener: 内置 JSON 日志监听器
- 工具函数: SQL 脱敏、hash 生成、query_id 生成
"""
import hashlib
import json
import logging
import re
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, Literal, Optional

logger = logging.getLogger(__name__)


# ==================== SQL 脱敏 ====================

_SQL_LITERAL_PATTERN = re.compile(r"'[^']*'")
_SQL_NUMBER_PATTERN = re.compile(r'(?<![a-zA-Z_])\d+(?:\.\d+)?(?![a-zA-Z_])')


def sanitize_sql_preview(sql: str, max_length: int = 200) -> str:
    """
    生成 SQL 预览——脱敏 + 截断。

    脱敏规则：
    1. 字符串字面量 'xxx' → ?
    2. 独立数字字面量 → ?（不误伤标识符中的数字，如 utf8mb4、col_1）
    3. 截断到 max_length 字符，末尾加 ...
    4. 若 SQL ≤ max_length，不做截断

    Args:
        sql: 原始 SQL 语句
        max_length: 最大长度，默认 200

    Returns:
        脱敏后的 SQL 预览字符串
    """
    safe = _SQL_LITERAL_PATTERN.sub("?", sql)
    safe = _SQL_NUMBER_PATTERN.sub("?", safe)
    if len(safe) <= max_length:
        return safe
    return safe[:max_length] + "..."


# ==================== 事件模型 ====================

@dataclass
class QueryEvent:
    """查询事件，在数据库操作前后触发。"""

    type: Literal["before", "after"]
    query_id: str
    engine: str
    host: str
    port: int
    database: str
    sql_hash: str
    sql_preview: str
    timestamp: float = field(default_factory=time.time)
    duration_ms: Optional[float] = None
    wait_ms: Optional[float] = None
    success: Optional[bool] = None
    row_count: Optional[int] = None
    error_type: Optional[str] = None
    retry_count: int = 0


# ==================== Listener 接口 ====================

class QueryEventListener(ABC):
    """查询事件监听器——业务方可实现此接口对接监控系统。"""

    @abstractmethod
    def on_query_event(self, event: QueryEvent) -> None:
        """收到查询事件。此方法不应抛异常——异常会被 SDK 捕获并 log。"""
        ...


# ==================== 工具函数 ====================

def _gen_query_id() -> str:
    """生成查询唯一标识（UUID4 前 8 位 hex）。"""
    return uuid.uuid4().hex[:8]


def _compute_sql_hash(sql: str) -> str:
    """计算 SQL 摘要 SHA256（前 16 位 hex，64 bit）。"""
    return hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]


def _event_to_dict(event: QueryEvent) -> Dict[str, Any]:
    """
    将 QueryEvent 转为可 JSON 序列化的字典。

    只保留非 None 的可选字段，过滤掉 Literal["before", "after"] 的 type hint 干扰。
    """
    d = {}
    d["type"] = event.type
    d["query_id"] = event.query_id
    d["engine"] = event.engine
    d["host"] = event.host
    d["port"] = event.port
    d["database"] = event.database
    d["sql_hash"] = event.sql_hash
    d["sql_preview"] = event.sql_preview
    d["timestamp"] = event.timestamp
    d["retry_count"] = event.retry_count
    if event.duration_ms is not None:
        d["duration_ms"] = event.duration_ms
    if event.wait_ms is not None:
        d["wait_ms"] = event.wait_ms
    if event.success is not None:
        d["success"] = event.success
    if event.row_count is not None:
        d["row_count"] = event.row_count
    if event.error_type is not None:
        d["error_type"] = event.error_type
    return d


# ==================== 内置 Listener ====================

class LoggingListener(QueryEventListener):
    """
    默认监听器，以结构化 JSON 格式输出到 logger "unified_query_api.events"。

    只记录 after 事件（有耗时和结果），忽略 before 事件。

    输出示例:
    {"type":"after","query_id":"a1b2c3d4","engine":"clickhouse","host":"192.0.2.1",
     "port":8123,"database":"db","sql_hash":"a1b2c3d4e5f6a7b8",
     "sql_preview":"SELECT count(*) FROM t WHERE ...",
     "timestamp":1722000000.123,"duration_ms":123,"wait_ms":2,
     "success":true,"row_count":456,"retry_count":0}
    """

    def __init__(self, logger_: Optional[logging.Logger] = None):
        self._logger = logger_ or logging.getLogger("unified_query_api.events")

    def on_query_event(self, event: QueryEvent) -> None:
        if event.type != "after":
            return
        d = _event_to_dict(event)
        self._logger.info(json.dumps(d, ensure_ascii=False))
