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

from unified_query import QueryTimeoutError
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
class TestDorisQueryResult:
    def test_bounded_query_preserves_metadata_and_reclaims_slot(self, single_slot_doris_connector):
        connector = single_slot_doris_connector
        reuse = doris_component(os.getenv("UQ_DORIS_IT_COMPONENT")) == "doris_4_1"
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
        after_exact = connector.query_first(connection_id)
        assert (after_exact == initial) is reuse

        truncated = connector.query_result(sql, max_rows=1, params=(1,))
        assert truncated.rows == [(1, 11)]
        assert truncated.columns == exact.columns
        assert truncated.truncated is True
        assert connector.query_first(connection_id)["id"] != after_exact["id"]

    def test_query_error_releases_slot(self, single_slot_doris_connector):
        connector = single_slot_doris_connector

        with pytest.raises(mysql.connector.Error, match="uq_missing_column"):
            connector.query_result("SELECT uq_missing_column", max_rows=1)

        assert connector.query_first("SELECT 1 AS n") == {"n": 1}

    def test_bounded_query_applies_timeout_and_cleans_up(self, single_slot_doris_connector):
        connector = single_slot_doris_connector
        sql = "SELECT CONNECTION_ID() AS id, @@query_timeout AS timeout_seconds"
        baseline = connector.query_first(sql)
        requested = baseline["timeout_seconds"] + 1

        result = connector.query_result(sql, max_rows=1, timeout_seconds=requested)
        (query_connection_id, effective_timeout), = result.rows
        assert effective_timeout == requested
        assert result.truncated is False

        after_success = connector.query_first(sql)
        assert after_success["timeout_seconds"] == baseline["timeout_seconds"]
        reuse = doris_component(os.getenv("UQ_DORIS_IT_COMPONENT")) == "doris_4_1"
        assert (after_success["id"] == query_connection_id) is reuse

        with pytest.raises(QueryTimeoutError) as caught:
            connector.query_result("SELECT SLEEP(%s)", max_rows=1, params=(3,), timeout_seconds=1)

        assert isinstance(caught.value.__cause__, mysql.connector.Error)
        assert connector.query_first(sql)["timeout_seconds"] == baseline["timeout_seconds"]

    def test_bounded_query_honors_sql_timeout_hint(self, single_slot_doris_connector):
        result = single_slot_doris_connector.query_result(
            "SELECT /*+ SET_VAR(query_timeout=10) */ SLEEP(%s) AS finished",
            max_rows=1,
            params=(2,),
            timeout_seconds=1,
        )
        assert [column.name for column in result.columns] == ["finished"]
        assert len(result.rows) == 1
        assert result.truncated is False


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
class TestDorisQueryTimeout:
    def test_statement_timeout_and_next_borrow(self, single_slot_doris_connector):
        connector = single_slot_doris_connector
        session_state = "SELECT CONNECTION_ID() AS id, @@query_timeout AS timeout_seconds"
        baseline_timeout = connector.query_first(session_state)["timeout_seconds"]

        rows, columns, _ = connector.execute_query(session_state, timeout_seconds=20)
        assert columns == ["id", "timeout_seconds"]
        timed_query, = rows
        assert timed_query["timeout_seconds"] == 20

        after_success = connector.query_first(session_state)
        assert after_success["id"] != timed_query["id"]
        assert after_success["timeout_seconds"] == baseline_timeout

        with pytest.raises(QueryTimeoutError) as caught:
            connector.execute_query("SELECT SLEEP(%s)", params=(3,), timeout_seconds=1)
        assert isinstance(caught.value.__cause__, mysql.connector.Error)

        after_timeout = connector.query_first(session_state)
        assert after_timeout["timeout_seconds"] == baseline_timeout

    def test_sql_hint_overrides_sdk_timeout(self, single_slot_doris_connector):
        rows, columns, _ = single_slot_doris_connector.execute_query(
            "SELECT /*+ SET_VAR(query_timeout=10) */ SLEEP(%s) AS finished",
            params=(2,),
            timeout_seconds=1,
        )
        assert columns == ["finished"]
        assert len(rows) == 1


@pytest.mark.integration
class TestDorisSession:
    def test_transaction_commits_and_rolls_back_on_one_connection(self, single_slot_doris_connector, doris_conn):
        connector = single_slot_doris_connector
        table_name = f"it_session_tx_{time.time_ns():x}"
        insert = f"INSERT INTO test.{table_name} VALUES (%s)"
        select = f"SELECT id FROM test.{table_name} ORDER BY id"
        connection_id = "SELECT CONNECTION_ID() AS id"
        committed = [{"id": 1}, {"id": 2}]

        doris_conn.create_table("test", table_name, [{"name": "id", "type": "INT"}])
        try:
            with connector.session() as session:
                initial = session.execute(connection_id).rows
                with session.transaction():
                    session.execute(insert, params=(1,))
                    session.execute(insert, params=(2,))

                deadline = time.monotonic() + 10
                while True:
                    rows, _, _ = doris_conn.execute_query(select)
                    if rows == committed or time.monotonic() >= deadline:
                        break
                    time.sleep(0.2)
                assert rows == committed

                with pytest.raises(ValueError, match="abort the transaction"):
                    with session.transaction():
                        session.execute(insert, params=(3,))
                        session.execute(insert, params=(4,))
                        raise ValueError("abort the transaction")

                # Keep the writer open so its teardown cannot hide a missing rollback.
                assert session.execute(connection_id).rows == initial
                rows, _, _ = doris_conn.execute_query(select)
                assert rows == committed
        finally:
            doris_conn.execute_update(f"DROP TABLE IF EXISTS test.{table_name}", "test")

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

    def test_session_set_then_delete_without_partition(self, single_slot_doris_connector, doris_conn):
        connector = single_slot_doris_connector
        table = f"test.it_session_delete_{time.time_ns():x}"
        create = f"""
            CREATE TABLE {table} (partition_id INT NOT NULL, id INT NOT NULL)
            ENGINE=OLAP DUPLICATE KEY(partition_id, id)
            PARTITION BY RANGE(partition_id) (
                PARTITION p_low VALUES LESS THAN ("10"),
                PARTITION p_high VALUES LESS THAN ("20")
            )
            DISTRIBUTED BY HASH(partition_id) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        setting = "SELECT CAST(@@session.delete_without_partition AS INT) AS enabled"
        # This key predicate cannot determine the partition.
        delete = f"DELETE FROM {table} WHERE id = %s"
        select = f"SELECT partition_id, id FROM {table} ORDER BY partition_id, id"
        seeded = [{"partition_id": partition_id, "id": row_id} for partition_id in (1, 11) for row_id in (1, 2)]
        remaining = [{"partition_id": 1, "id": 2}, {"partition_id": 11, "id": 2}]

        try:
            doris_conn.execute_update(create, "test")
            doris_conn.execute_update(f"INSERT INTO {table} VALUES (1, 1), (1, 2), (11, 1), (11, 2)", "test")
            assert connector.query_first(setting) == {"enabled": 0}

            # Doris 4.0.6 selects partitions in Nereids without applying this legacy flag check.
            if doris_component(os.getenv("UQ_DORIS_IT_COMPONENT")) == "doris":
                with connector.session() as session:
                    session.execute("SET delete_without_partition = false")
                    with pytest.raises(mysql.connector.DatabaseError, match="delete_without_partition"):
                        session.execute(delete, params=(1,))
            rows, _, _ = doris_conn.execute_query(select)
            assert rows == seeded

            with connector.session() as session:
                session.execute("SET delete_without_partition = true")
                assert session.execute(setting).rows == [{"enabled": 1}]
                session.execute(delete, params=(1,))

                deadline = time.monotonic() + 10
                while True:
                    rows, _, _ = doris_conn.execute_query(select)
                    if rows == remaining or time.monotonic() >= deadline:
                        break
                    time.sleep(0.2)
                assert rows == remaining

            assert connector.query_first(setting) == {"enabled": 0}
        finally:
            doris_conn.execute_update(f"DROP TABLE IF EXISTS {table}", "test")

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
