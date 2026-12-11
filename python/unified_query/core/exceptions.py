"""
Unified Query SDK exceptions.

Base, query execution, and connection-pool exceptions.
"""


class UnifiedQueryError(Exception):
    """Base class for all Unified Query SDK exceptions."""
    pass


class QueryExecutionError(UnifiedQueryError):
    """
    Query execution failed.

    Raised for SQL execution errors, timeouts, or engine errors.
    The original exception is available through __cause__.
    """

    def __init__(self, message: str, sql: str = "", engine: str = ""):
        self.sql = sql
        self.engine = engine
        super().__init__(message)

    def __str__(self):
        parts = [super().__str__()]
        if self.engine:
            parts.append(f"[engine={self.engine}]")
        if self.sql:
            preview = self.sql[:200] + "..." if len(self.sql) > 200 else self.sql
            parts.append(f"[sql={preview}]")
        return " ".join(parts)


class QueryTimeoutError(QueryExecutionError):
    """The database reported that its query execution timeout expired."""


class ConnectionPoolExhaustedError(UnifiedQueryError):
    """The pool is exhausted and the wait timed out.

    Attributes:
        engine: Engine identifier (for example, "clickhouse://host:port/db").
        max_size: Maximum pool size.
        timeout: Blocking wait timeout in seconds.
    """

    def __init__(self, engine: str, max_size: int, timeout: float):
        self.engine = engine
        self.max_size = max_size
        self.timeout = timeout
        super().__init__(
            f"Connection pool for '{engine}' exhausted: "
            f"all {max_size} connections in use, "
            f"timeout after {timeout:.1f}s waiting"
        )

    def __str__(self):
        return f"{super().__str__()} [engine={self.engine}]"


class PoolClosedError(UnifiedQueryError):
    """The pool is closed and cannot provide a connection.

    Attributes:
        engine: Engine identifier.
    """

    def __init__(self, engine: str):
        self.engine = engine
        super().__init__(
            f"Connection pool for '{engine}' has been closed"
        )

    def __str__(self):
        return f"{super().__str__()} [engine={self.engine}]"
