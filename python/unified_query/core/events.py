"""
Query-level observability event models.

Observer and hook components:
- QueryEvent: Query event dataclass
- QueryEventListener: Abstract listener interface
- LoggingListener: Built-in JSON logging listener
- Helpers for SQL redaction, hashing, and query IDs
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


# ==================== SQL redaction ====================

_SQL_LITERAL_PATTERN = re.compile(r"'[^']*'")
_SQL_NUMBER_PATTERN = re.compile(r'(?<![a-zA-Z_])\d+(?:\.\d+)?(?![a-zA-Z_])')


def sanitize_sql_preview(sql: str, max_length: int = 200) -> str:
    """
    Generate a redacted, truncated SQL preview.

    Redaction rules:
    1. String literals 'xxx' -> ?
    2. Standalone numeric literals -> ?, without altering identifiers such as utf8mb4 or col_1
    3. Truncate to max_length characters and append ...
    4. Do not truncate when SQL is at most max_length characters

    Args:
        sql: Original SQL statement
        max_length: Maximum length, default 200

    Returns:
        Redacted SQL preview
    """
    safe = _SQL_LITERAL_PATTERN.sub("?", sql)
    safe = _SQL_NUMBER_PATTERN.sub("?", safe)
    if len(safe) <= max_length:
        return safe
    return safe[:max_length] + "..."


# ==================== Event models ====================

@dataclass
class QueryEvent:
    """Query event emitted before and after database operations."""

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


# ==================== Listener interface ====================

class QueryEventListener(ABC):
    """Query-event listener interface for monitoring integrations."""

    @abstractmethod
    def on_query_event(self, event: QueryEvent) -> None:
        """Receive a query event. The SDK catches and logs listener exceptions."""
        ...


# ==================== Helpers ====================

def _gen_query_id() -> str:
    """Generate a query ID from the first eight UUID4 hex digits."""
    return uuid.uuid4().hex[:8]


def _compute_sql_hash(sql: str) -> str:
    """Hash SQL with SHA-256 and return the first 16 hex digits."""
    return hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]


def _event_to_dict(event: QueryEvent) -> Dict[str, Any]:
    """
    Convert a QueryEvent to a JSON-serializable dictionary.

    Keep non-None optional fields without Literal type-hint artifacts.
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


# ==================== Built-in listener ====================

class LoggingListener(QueryEventListener):
    """
    Default listener emitting structured JSON to logger "unified_query.events".

    Record after events with timing and results; ignore before events.

    Example output:
    {"type":"after","query_id":"a1b2c3d4","engine":"clickhouse","host":"192.0.2.1",
     "port":8123,"database":"db","sql_hash":"a1b2c3d4e5f6a7b8",
     "sql_preview":"SELECT count(*) FROM t WHERE ...",
     "timestamp":1722000000.123,"duration_ms":123,"wait_ms":2,
     "success":true,"row_count":456,"retry_count":0}
    """

    def __init__(self, logger_: Optional[logging.Logger] = None):
        self._logger = logger_ or logging.getLogger("unified_query.events")

    def on_query_event(self, event: QueryEvent) -> None:
        if event.type != "after":
            return
        d = _event_to_dict(event)
        self._logger.info(json.dumps(d, ensure_ascii=False))
