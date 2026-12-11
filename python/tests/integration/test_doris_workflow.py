"""
Doris workflow integration tests corresponding to Scala WorkflowIT.
"""

import time
from dataclasses import asdict
from functools import partial

import mysql.connector
import pytest

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools


@pytest.mark.integration
class TestDorisWorkflow:
    @pytest.fixture(autouse=True)
    def setup(self, doris_conn):
        self.conn = doris_conn

    def test_complete_workflow(self):
        """Create a table, insert 100 rows, query, paginate, fetch the first row, and drop the table."""
        table_name = f"it_wf_{int(time.time() * 1000)}"
        selected_table = f"{table_name}_selected"
        try:
            self.conn.create_table("test", table_name, [{"name": "id", "type": "Int"}], order_by="id")

            ids = list(range(1, 101))
            count, _ = self.conn.insert_ids_batch("test", table_name, ids)
            assert count == 100, f"expected 100 rows, got {count}"

            # Query all rows; execute_query returns (rows, columns, duration).
            rows, _, _ = self.conn.execute_query(f"SELECT * FROM test.{table_name}")
            assert len(rows) == 100

            # Query a page.
            page, _, _ = self.conn.query_page(f"SELECT * FROM test.{table_name} ORDER BY id", 0, 10)
            assert len(page) == 10

            # Query the first row.
            first = self.conn.query_first(f"SELECT * FROM test.{table_name} ORDER BY id")
            assert first is not None
            assert first["id"] == 1

            self.conn.create_table("test", selected_table, [{"name": "id", "type": "Int"}], order_by="id")
            self.conn.execute_update(
                f"INSERT INTO test.{selected_table} SELECT id FROM test.{table_name} WHERE id >= 99"
            )
            selected, _, _ = self.conn.execute_query(f"SELECT id FROM test.{selected_table} ORDER BY id")
            assert [row["id"] for row in selected] == [99, 100]

        finally:
            self.conn.execute_update(f"DROP TABLE IF EXISTS test.{selected_table}", "test")
            self.conn.execute_update(f"DROP TABLE IF EXISTS test.{table_name}", "test")


@pytest.fixture(params=[pytest.param(False, id="c-extension"), pytest.param(True, id="pure-python")])
def single_slot_doris_connector(doris_endpoint, monkeypatch, request):
    connect = partial(mysql.connector.connect, use_pure=request.param)
    monkeypatch.setattr(mysql.connector, "connect", connect)
    config = DorisConfig(**asdict(doris_endpoint))
    with ConnectionPools(min_size=1, max_size=1, pool_timeout=1) as pools:
        yield DorisConnector(config, pools)


@pytest.mark.integration
class TestDorisQueryResult:
    def test_bounded_query_preserves_metadata_and_reclaims_slot(self, single_slot_doris_connector):
        connector = single_slot_doris_connector
        sql = (
            "SELECT n AS value, n + 10 AS value "
            "FROM (SELECT 1 AS n UNION ALL SELECT 2 AS n UNION ALL SELECT 3 AS n) AS source "
            "WHERE n >= %s ORDER BY n LIMIT 3"
        )
        connection_id = "SELECT CONNECTION_ID() AS id"
        initial = connector.query_first(connection_id)

        empty = connector.query_result(sql, max_rows=1, params=(4,))
        assert empty.rows == []
        assert [column.name for column in empty.columns] == ["value", "value"]
        assert empty.truncated is False

        exact = connector.query_result(sql, max_rows=2, params=(2,))
        assert exact.rows == [(2, 12), (3, 13)]
        assert exact.columns == empty.columns
        assert exact.truncated is False
        assert connector.query_first(connection_id) == initial

        truncated = connector.query_result(sql, max_rows=1, params=(1,))
        assert truncated.rows == [(1, 11)]
        assert truncated.columns == exact.columns
        assert truncated.truncated is True
        assert connector.query_first(connection_id)["id"] != initial["id"]

    def test_query_error_releases_slot(self, single_slot_doris_connector):
        connector = single_slot_doris_connector

        with pytest.raises(mysql.connector.Error, match="uq_missing_column"):
            connector.query_result("SELECT uq_missing_column", max_rows=1)

        assert connector.query_first("SELECT 1 AS n") == {"n": 1}


@pytest.mark.integration
class TestDorisSession:
    def test_session_state_stays_on_one_connection_and_does_not_leak(self, single_slot_doris_connector):
        connector = single_slot_doris_connector
        sql = "SELECT CONNECTION_ID() AS id, @@time_zone AS tz, DATABASE() AS db"

        with connector.session() as session:
            initial, = session.execute(sql).rows
            time_zone = "+00:00" if initial["tz"] == "+08:00" else "+08:00"
            assert session.execute("SET time_zone = %s", params=(time_zone,)).rows is None
            session.execute("USE information_schema")
            current, = session.execute(sql).rows
            assert current == {"id": initial["id"], "tz": time_zone, "db": "information_schema"}

        next_borrow = connector.query_first(sql)
        assert next_borrow["id"] != initial["id"]
        assert (next_borrow["tz"], next_borrow["db"]) == (initial["tz"], initial["db"])

    def test_stream_exhaustion_keeps_session_and_early_close_releases_slot(self, single_slot_doris_connector):
        connector = single_slot_doris_connector
        sql = "SELECT 1 AS n UNION ALL SELECT 2 AS n ORDER BY n"

        with connector.session() as session:
            with session.query_iterator(sql) as result:
                assert list(result) == [{"n": 1}, {"n": 2}]
            assert session.execute("SELECT 3 AS n").rows == [{"n": 3}]

            with session.query_iterator(sql) as result:
                assert next(result) == {"n": 1}
                with pytest.raises(RuntimeError, match="Exhaust the active Doris result"):
                    session.execute("SELECT 3 AS n")
            with pytest.raises(RuntimeError, match="Doris session is closed"):
                session.execute("SELECT 3 AS n")

        assert connector.query_first("SELECT 3 AS n") == {"n": 3}

    def test_extra_result_ends_session_and_releases_slot(self, single_slot_doris_connector):
        connector = single_slot_doris_connector

        with connector.session() as session:
            with pytest.raises(RuntimeError, match="must produce at most one result"):
                session.execute("SELECT 1 AS n; SELECT 2 AS n")
            with pytest.raises(RuntimeError, match="Doris session is closed"):
                session.execute("SELECT 3 AS n")

        assert connector.query_first("SELECT 3 AS n") == {"n": 3}
