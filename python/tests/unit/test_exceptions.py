"""
Custom exception unit tests.
"""
from unified_query.core.exceptions import (
    ConnectionPoolExhaustedError,
    PoolClosedError,
    QueryExecutionError,
    UnifiedQueryError,
)


class TestUnifiedQueryError:
    """Base exception tests."""

    def test_base_exception_creation(self):
        """Create a base exception."""
        err = UnifiedQueryError("test message")
        assert str(err) == "test message"
        assert isinstance(err, Exception)

    def test_subclass_chain(self):
        """Verify exception inheritance."""
        assert issubclass(QueryExecutionError, UnifiedQueryError)
        assert issubclass(ConnectionPoolExhaustedError, UnifiedQueryError)
        assert issubclass(PoolClosedError, UnifiedQueryError)


class TestPoolClosedError:
    """PoolClosedError tests."""

    def test_basic_error(self):
        """Create a basic error."""
        err = PoolClosedError("clickhouse")
        assert "clickhouse" in str(err)
        assert err.engine == "clickhouse"

    def test_str_includes_engine(self):
        """Include the engine in __str__."""
        err = PoolClosedError("doris")
        assert "[engine=doris]" in str(err)

    def test_inherits_from_unified_query_error(self):
        """Inherit from UnifiedQueryError."""
        err = PoolClosedError("test")
        assert isinstance(err, UnifiedQueryError)


class TestQueryExecutionError:
    """QueryExecutionError tests."""

    def test_basic_error(self):
        """Create a basic error."""
        err = QueryExecutionError("query failed")
        assert str(err) == "query failed"
        assert err.sql == ""
        assert err.engine == ""

    def test_with_sql_and_engine(self):
        """Include SQL and engine in the error."""
        err = QueryExecutionError(
            "query failed",
            sql="SELECT * FROM test",
            engine="clickhouse",
        )
        msg = str(err)
        assert "query failed" in msg
        assert "[engine=clickhouse]" in msg
        assert "[sql=SELECT * FROM test]" in msg

    def test_sql_preview_truncation(self):
        """Truncate long SQL."""
        long_sql = "SELECT " + ", ".join(f"col{i}" for i in range(100)) + " FROM big_table"
        err = QueryExecutionError("error", sql=long_sql, engine="doris")
        assert len(err.sql) > 200
        # str() truncates to 200 characters plus "...".
        sql_part_in_msg = str(err).split("[sql=")[1].rstrip("]") if "[sql=" in str(err) else ""
        assert len(sql_part_in_msg) <= 203  # 200 + "..."

    def test_error_cause_chain(self):
        """Preserve the original cause in the exception chain."""
        original = ValueError("original error")
        err = QueryExecutionError("wrapped", sql="SELECT 1", engine="clickhouse")
        err.__cause__ = original
        assert err.__cause__ is original


class TestConnectionPoolExhaustedError:
    """ConnectionPoolExhaustedError tests."""

    def test_basic_error(self):
        """Create a basic error."""
        err = ConnectionPoolExhaustedError("clickhouse://host:8123/db", max_size=10, timeout=5.0)
        assert "10 connections" in str(err)
        assert "5.0s" in str(err)
        assert err.engine == "clickhouse://host:8123/db"
        assert err.max_size == 10
        assert err.timeout == 5.0

    def test_str_includes_engine(self):
        """Include the engine in __str__."""
        err = ConnectionPoolExhaustedError("doris://host:9030/db", max_size=20, timeout=30.0)
        assert "[engine=doris://host:9030/db]" in str(err)

    def test_inherits_from_unified_query_error(self):
        """Inherit from UnifiedQueryError."""
        err = ConnectionPoolExhaustedError("test", max_size=1, timeout=1.0)
        assert isinstance(err, UnifiedQueryError)
