"""
ClickHouse native TCP integration tests

Verify the native workflow using the ClickHouse image in the version manifest:
create table -> batch insert -> query -> pagination -> first row -> streaming -> drop table
"""
import logging
import time
from contextlib import contextmanager
from typing import Iterator

import pytest

logger = logging.getLogger(__name__)


@contextmanager
def _cleanup_after(conn, drop_sql: str, database: str) -> Iterator[None]:
    """Clean test data without masking the assertion or query failure."""
    try:
        yield
    except BaseException:
        try:
            conn.execute_update(drop_sql, database)
        except Exception:
            logger.exception("Native IT cleanup failed after the primary test failure")
        raise
    else:
        conn.execute_update(drop_sql, database)


@pytest.mark.integration
class TestClickHouseNativeWorkflow:
    """ClickHouse native TCP workflow tests."""

    def test_complete_workflow(self, native_conn):
        """create table -> batch insert -> query -> pagination -> first row -> streaming -> drop table"""
        table_name = f"it_native_wf_{int(time.time() * 1000)}"
        with _cleanup_after(
            native_conn,
            f"DROP TABLE IF EXISTS default.{table_name}",
            "default",
        ):
            native_conn.create_table("default", table_name, [
                {"name": "id", "type": "UInt32"}
            ], order_by="id")

            ids = list(range(1, 101))
            count, _ = native_conn.insert_ids_batch("default", table_name, ids)
            assert count == 100, f"expected 100 rows, got {count}"

            rows, _, _ = native_conn.execute_query(f"SELECT * FROM default.{table_name}")
            assert len(rows) == 100, f"Full query should return 100 rows, got {len(rows)}"

            page, _, _ = native_conn.query_page(
                f"SELECT * FROM default.{table_name} ORDER BY id", 0, 10)
            assert len(page) == 10, f"Page should return 10 rows, got {len(page)}"

            first = native_conn.query_first(
                f"SELECT * FROM default.{table_name} ORDER BY id")
            assert first is not None
            assert first["id"] == 1, f"First row id should be 1, got {first}"

            # Stream rows without loading them all at once
            consumed = 0
            for row in native_conn.query_iterator(
                    f"SELECT * FROM default.{table_name} ORDER BY id"):
                consumed += 1
                assert "id" in row
            assert consumed == 100, f"Streaming should consume 100 rows, got {consumed}"

    def test_database_switch_unqualified_table(self, native_conn):
        """The database parameter changes the session for unqualified table names."""
        db_name = f"it_native_db_{int(time.time() * 1000)}"
        table_name = f"it_native_unq_{int(time.time() * 1000)}"
        with _cleanup_after(
            native_conn,
            f"DROP DATABASE IF EXISTS {db_name}",
            "default",
        ):
            native_conn.execute_update(f"CREATE DATABASE IF NOT EXISTS {db_name}", "default")

            # Create a table in db_name using an unqualified name and USE
            native_conn.create_table(db_name, table_name, [
                {"name": "id", "type": "UInt32"}
            ], order_by="id")

            # The database parameter must direct the unqualified name to db_name
            rows, _, _ = native_conn.execute_query(
                f"SELECT * FROM {table_name}", database=db_name)
            assert rows == [], f"Unqualified query should run in the new database, got {rows}"

            # Inserted rows are also visible through the database parameter
            count, _ = native_conn.insert_ids_batch(db_name, table_name, [1, 2, 3])
            assert count == 3
            rows, _, _ = native_conn.execute_query(
                f"SELECT COUNT(*) AS cnt FROM {table_name}", database=db_name)
            assert rows[0]["cnt"] == 3, f"New database should contain 3 rows, got {rows}"

    def test_insert_batch_multi_column(self, native_conn):
        """Native multi-column batch insert preserves data without duplicates."""
        table_name = f"it_native_batch_{int(time.time() * 1000)}"
        with _cleanup_after(
            native_conn,
            f"DROP TABLE IF EXISTS default.{table_name}",
            "default",
        ):
            native_conn.create_table("default", table_name, [
                {"name": "id", "type": "UInt32"},
                {"name": "name", "type": "String"},
                {"name": "age", "type": "UInt32"},
            ], order_by="id")

            data = [[i, f"user_{i}", 20 + (i % 50)] for i in range(1, 501)]
            count, _ = native_conn.insert_batch(
                "default", table_name, ["id", "name", "age"], iter(data))
            assert count == 500, f"Should insert 500 rows, got {count}"

            rows, _, _ = native_conn.execute_query(
                f"SELECT COUNT(*) AS cnt FROM default.{table_name}")
            assert rows[0]["cnt"] == 500, f"COUNT should be 500, got {rows}"

            distinct, _, _ = native_conn.execute_query(
                f"SELECT COUNT(DISTINCT id) AS cnt FROM default.{table_name}")
            assert distinct[0]["cnt"] == 500, "Batch insert should not duplicate ids"


@pytest.mark.integration
def test_query_iterator_tuple_mode_returns_positional_rows(native_conn):
    with native_conn.query_iterator("SELECT 1 AS a, 2 AS b", row_mode="tuple") as iterator:
        columns = iterator.columns
        rows = list(iterator)
    assert [column.name for column in columns] == ["a", "b"]
    assert all(column.type is not None for column in columns)
    assert rows == [(1, 2)]
    assert isinstance(rows[0], tuple)


@pytest.mark.integration
def test_query_iterator_tuple_mode_exposes_columns_for_zero_rows(native_conn):
    with native_conn.query_iterator(
        "SELECT number AS a, number + 1 AS b FROM numbers(0)", row_mode="tuple"
    ) as iterator:
        columns = iterator.columns
        rows = list(iterator)
    assert [column.name for column in columns] == ["a", "b"]
    assert rows == []
