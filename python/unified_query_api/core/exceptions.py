"""
unified-query SDK 异常体系

所有 SDK 异常的公共基类 + 查询执行异常 + 连接池相关异常。
"""


class UnifiedQueryError(Exception):
    """unified-query SDK 所有异常的基类。"""
    pass


class QueryExecutionError(UnifiedQueryError):
    """
    查询执行失败

    当 SQL 执行过程中发生错误时抛出（语法错误、超时、引擎返回错误等）。
    原始异常可通过 __cause__ 获取。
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


class ConnectionPoolExhaustedError(UnifiedQueryError):
    """连接池耗尽——所有连接都在使用中，且等待超时。

    Attributes:
        engine: 引擎标识（如 "clickhouse://host:port/db"）
        max_size: 池最大连接数
        timeout: 阻塞等待超时秒数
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
    """连接池已关闭——无法获取连接。

    Attributes:
        engine: 引擎标识
    """

    def __init__(self, engine: str):
        self.engine = engine
        super().__init__(
            f"Connection pool for '{engine}' has been closed"
        )

    def __str__(self):
        return f"{super().__str__()} [engine={self.engine}]"
