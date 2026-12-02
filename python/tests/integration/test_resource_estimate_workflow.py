"""Real ClickHouse and Doris coverage for structured SQL resource estimates."""

from __future__ import annotations

import time

import pytest

from tests.integration.it_versions import IT_VERSIONS
from tests.integration.native_container import NativeClickHouseEnvironment
from unified_query.connectors.clickhouse import ClickHouseConnector
from unified_query.core.config import ClickHouseConfig
from unified_query.core.connection_pools import ConnectionPools
from unified_query.core.resource_estimate import (
    DISTRIBUTED_ESTIMATE_PARTIAL,
    DORIS_COLUMN_STATISTICS_INCOMPLETE,
    RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY,
    SCAN_ESTIMATE_CORRELATION_UNAVAILABLE,
)


@pytest.fixture(scope="module")
def estimate_clickhouse_endpoint():
    environment = NativeClickHouseEnvironment(
        image=IT_VERSIONS.image("clickhouse_estimates"),
        expected_version=IT_VERSIONS.version("clickhouse_estimates"),
    )
    try:
        yield environment.start()
    finally:
        environment.stop()


@pytest.fixture(scope="module")
def estimate_clickhouse_conn(estimate_clickhouse_endpoint):
    endpoint = estimate_clickhouse_endpoint
    pools = ConnectionPools(min_size=1, max_size=2)
    connector = ClickHouseConnector(
        ClickHouseConfig(host=endpoint.host, port=endpoint.port,
                         username=endpoint.username, password=endpoint.password,
                         database=endpoint.database, protocol="native"),
        pools,
    )
    try:
        yield connector
    finally:
        pools.close_all_pools()


def _wait_for_doris_statistics_storage(conn, timeout: float = 90.0) -> None:
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            conn.execute_query("SELECT COUNT(*) FROM __internal_schema.column_statistics")
            return
        except Exception as error:
            last_error = error
            time.sleep(1)
    raise RuntimeError(f"Doris statistics storage did not become ready: {last_error}")


@pytest.mark.integration
def test_clickhouse_resource_estimate_workflow(
    estimate_clickhouse_conn, estimate_clickhouse_endpoint
):
    native_conn = estimate_clickhouse_conn
    native_clickhouse_endpoint = estimate_clickhouse_endpoint
    suffix = int(time.time() * 1000)
    local = f"it_resource_ch_{suffix}"
    distributed = f"{local}_all"
    try:
        native_conn.execute_update(
            f"CREATE TABLE default.{local} (id UInt32, part UInt32, payload String, "
            "INDEX payload_idx payload TYPE bloom_filter GRANULARITY 1) "
            "ENGINE=MergeTree PARTITION BY part ORDER BY id "
            "SETTINGS index_granularity=256",
            "default",
        )
        rows = [
            [index, index // 1000, f"payload-{index % 100}"]
            for index in range(10000)
        ]
        inserted, _ = native_conn.insert_batch(
            "default", local, ["id", "part", "payload"], rows, batch_size=1000
        )
        assert inserted == 10000

        single = native_conn.estimate_query(
            f"SELECT count() FROM default.{local} WHERE id = %s", params=(2,)
        )
        assert len(single.scans) == 1
        assert single.scans[0].estimated_read_rows is not None
        assert any(
            item.name == "PrimaryKey" and item.after < item.before
            for item in single.scans[0].pruning
        )

        assert native_clickhouse_endpoint.mysql_port is not None
        mysql_wire_pools = ConnectionPools(min_size=1, max_size=2)
        mysql_wire = ClickHouseConnector(
            ClickHouseConfig(
                host=native_clickhouse_endpoint.host,
                port=native_clickhouse_endpoint.mysql_port,
                username=native_clickhouse_endpoint.username,
                password=native_clickhouse_endpoint.password,
                database="default",
                protocol="mysql",
            ),
            mysql_wire_pools,
        )
        try:
            mysql_wire_result = mysql_wire.estimate_query(
                f"SELECT count() FROM default.{local} WHERE id = %s",
                params=(2,),
            )
            assert mysql_wire_result.scans[0].estimated_read_rows is not None
        finally:
            mysql_wire_pools.close_all_pools()

        full = native_conn.estimate_query(
            f"SELECT sum(id) FROM default.{local}"
        )
        partitioned = native_conn.estimate_query(
            f"SELECT sum(id) FROM default.{local} WHERE part = 1"
        )
        assert full.scans[0].estimated_read_rows is not None
        assert partitioned.scans[0].estimated_read_rows is not None
        assert (
            partitioned.scans[0].estimated_read_rows
            < full.scans[0].estimated_read_rows
        )

        skipped = native_conn.estimate_query(
            f"SELECT count() FROM default.{local} "
            "WHERE payload = 'definitely-missing'"
        )
        assert any(
            item.name == "payload_idx" and item.after < item.before
            for item in skipped.scans[0].pruning
        )

        repeated_cte = native_conn.estimate_query(
            f"WITH c AS (SELECT id FROM default.{local} WHERE id < 3) "
            "SELECT count() FROM c a JOIN c b ON a.id = b.id"
        )
        assert len(repeated_cte.scans) == 2
        assert all(scan.estimated_read_rows is None for scan in repeated_cte.scans)
        assert all(
            SCAN_ESTIMATE_CORRELATION_UNAVAILABLE in scan.limitations
            for scan in repeated_cte.scans
        )

        started = time.monotonic()
        unsafe = native_conn.estimate_query(
            f"SELECT count() FROM default.{local} WHERE id IN "
            "(SELECT number FROM numbers(3) WHERE sleepEachRow(2) = 0)"
        )
        assert time.monotonic() - started < 2
        assert RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY in unsafe.limitations

        scalar_with_started = time.monotonic()
        scalar_with = native_conn.estimate_query(
            "WITH (SELECT max(number) + sleepEachRow(2) FROM numbers(3)) AS target "
            f"SELECT count() FROM default.{local} WHERE id = target"
        )
        assert time.monotonic() - scalar_with_started < 2
        assert RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY in scalar_with.limitations

        native_conn.execute_update(
            f"CREATE TABLE default.{distributed} AS default.{local} "
            f"ENGINE=Distributed('uq_test_cluster', 'default', '{local}', rand())",
            "default",
        )
        distributed_result = native_conn.estimate_query(
            f"SELECT count() FROM default.{distributed} WHERE id = 2"
        )
        # The repository fixture has one local shard, so distributed=1 has no
        # ReadFromRemote branch and the complete local estimate is not partial.
        assert distributed_result.scans
        assert DISTRIBUTED_ESTIMATE_PARTIAL not in distributed_result.limitations
    finally:
        native_conn.execute_update(f"DROP TABLE IF EXISTS default.{distributed}", "default")
        native_conn.execute_update(f"DROP TABLE IF EXISTS default.{local}", "default")


@pytest.mark.integration
def test_doris_resource_estimate_workflow(doris_conn):
    _wait_for_doris_statistics_storage(doris_conn)
    table = f"it_resource_doris_{int(time.time() * 1000)}"
    try:
        doris_conn.execute_update(
            f"CREATE TABLE test.{table} ("
            "id INT NOT NULL, event_date DATE NOT NULL, bucket_key INT NOT NULL, "
            "payload VARCHAR(64)) DUPLICATE KEY(id) "
            "PARTITION BY RANGE(event_date) ("
            "PARTITION p202401 VALUES [('2024-01-01'), ('2024-02-01')), "
            "PARTITION p202402 VALUES [('2024-02-01'), ('2024-03-01')), "
            "PARTITION p202403 VALUES [('2024-03-01'), ('2024-04-01'))) "
            "DISTRIBUTED BY HASH(bucket_key) BUCKETS 3 "
            'PROPERTIES ("replication_num"="1")',
            "test",
        )
        rows = [
            [
                index,
                f"2024-{1 + index % 3:02d}-{1 + index % 27:02d}",
                index % 9,
                f"payload-{index % 100}",
            ]
            for index in range(9000)
        ]
        inserted, _ = doris_conn.insert_batch(
            "test",
            table,
            ["id", "event_date", "bucket_key", "payload"],
            rows,
            batch_size=1000,
        )
        assert inserted == 9000
        visible, _, _ = doris_conn.execute_query(f"SELECT count(*) AS count FROM test.{table}")
        assert visible[0]["count"] == 9000

        before_analyze = doris_conn.estimate_query(
            f"SELECT count(*) FROM test.{table} "
            "WHERE event_date='2024-02-02' AND bucket_key=1"
        )
        assert len(before_analyze.scans) == 1
        assert any(
            item.unit == "PARTITIONS" and (item.before, item.after) == (3, 1)
            for item in before_analyze.scans[0].pruning
        )
        assert any(
            item.unit == "TABLETS" and (item.before, item.after) == (3, 1)
            for item in before_analyze.scans[0].pruning
        )
        assert before_analyze.plan_cardinality is None
        assert before_analyze.scans[0].plan_cardinality is None
        assert DORIS_COLUMN_STATISTICS_INCOMPLETE in before_analyze.limitations

        doris_conn.execute_update(f"ANALYZE TABLE test.{table} WITH SYNC", "test")
        after_analyze = doris_conn.estimate_query(
            f"SELECT count(*) FROM test.{table} "
            "WHERE event_date='2024-02-02' AND bucket_key=1"
        )
        assert DORIS_COLUMN_STATISTICS_INCOMPLETE not in after_analyze.limitations
        assert after_analyze.scans[0].plan_cardinality is not None
        actual, _, _ = doris_conn.execute_query(
            f"SELECT count(*) AS count FROM test.{table} "
            "WHERE event_date='2024-02-02' AND bucket_key=1"
        )
        assert actual[0]["count"] == 334
        assert after_analyze.scans[0].plan_cardinality != actual[0]["count"]

        self_join = doris_conn.estimate_query(
            f"SELECT count(*) FROM test.{table} a JOIN test.{table} b "
            "ON a.id=b.id WHERE a.event_date='2024-02-02'"
        )
        assert len(self_join.scans) == 2
        assert len({scan.scan_id for scan in self_join.scans}) == 2
    finally:
        doris_conn.execute_update(f"DROP TABLE IF EXISTS test.{table}", "test")
