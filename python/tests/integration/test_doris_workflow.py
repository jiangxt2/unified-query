"""
Doris workflow integration tests corresponding to Scala WorkflowIT.
"""

import os
import time
import uuid
from dataclasses import asdict
from functools import partial

import mysql.connector
import pytest

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools

from .it_versions import doris_component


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
class TestDorisPoolReturn:
    def test_return_isolates_session_state(self, single_slot_doris_connector, doris_conn):
        connector = single_slot_doris_connector
        reuse = doris_component(os.getenv("UQ_DORIS_IT_COMPONENT")) == "doris_4_1"
        catalog = f"uq_reset_{uuid.uuid4().hex}"
        sql = (
            "SELECT CONNECTION_ID() AS id, @@session.time_zone AS tz, "
            "CURRENT_CATALOG() AS catalog, DATABASE() AS db"
        )
        if reuse:
            # Switching catalogs does not require loading remote tables.
            doris_conn.execute_update(
                f"CREATE CATALOG {catalog} PROPERTIES ("
                "'type'='iceberg', 'iceberg.catalog.type'='rest', 'uri'='http://127.0.0.1:1')"
            )
        try:
            connection = connector.get_connection()
            try:
                with connection.cursor(dictionary=True) as cursor:
                    cursor.execute(sql)
                    initial = cursor.fetchone()
                    time_zone = "+00:00" if initial["tz"] == "+08:00" else "+08:00"
                    cursor.execute("SET SESSION time_zone = %s", (time_zone,))
                    cursor.execute("USE information_schema")
                    if reuse:
                        cursor.execute(f"SWITCH {catalog}")
                    cursor.execute(sql)
                    changed = cursor.fetchone()
                    assert changed["id"] == initial["id"]
                    assert changed["tz"] == time_zone
                    assert changed["db"] != initial["db"]
                    assert changed["catalog"] == (catalog if reuse else initial["catalog"])
            finally:
                connector.return_connection(connection)

            for _ in range(2):
                restored = connector.query_first(sql)
                assert (restored["tz"], restored["catalog"], restored["db"]) == (
                    initial["tz"], initial["catalog"], initial["db"]
                )
                assert (restored["id"] == initial["id"]) is reuse
        finally:
            if reuse:
                doris_conn.execute_update(f"DROP CATALOG IF EXISTS {catalog}")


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
