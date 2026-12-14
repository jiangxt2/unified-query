"""Real Doris ordered tuple rows and column metadata (issue #53)."""

import pytest

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools

pytestmark = pytest.mark.integration


def test_doris_query_iterator_returns_ordered_tuple_rows(doris_conn):
    with doris_conn.query_iterator("SELECT 1 AS id, 2 AS id", row_mode="tuple") as iterator:
        columns = iterator.columns
        rows = list(iterator)
    assert [column.name for column in columns] == ["id", "id"]
    assert rows == [(1, 2)]


def test_doris_query_iterator_exposes_columns_for_zero_rows(doris_conn):
    with doris_conn.query_iterator(
        "SELECT id, name FROM (SELECT CAST(1 AS BIGINT) AS id, CAST('x' AS VARCHAR(8)) AS name) AS t WHERE 1 = 0",
        row_mode="tuple",
    ) as iterator:
        columns = iterator.columns
        rows = list(iterator)
    assert [column.name for column in columns] == ["id", "name"]
    assert rows == []


def test_doris_tuple_mode_early_exit_releases_connection(doris_endpoint):
    pools = ConnectionPools(min_size=1, max_size=1, pool_timeout=2)
    connector = DorisConnector(
        DorisConfig(
            host=doris_endpoint.host,
            port=doris_endpoint.port,
            username=doris_endpoint.username,
            password=doris_endpoint.password,
            database=doris_endpoint.database,
        ),
        pools,
    )
    try:
        with connector.query_iterator(
            "SELECT id FROM (SELECT 1 AS id UNION ALL SELECT 2) AS merged ORDER BY id", row_mode="tuple"
        ) as iterator:
            assert next(iterator) == (1,)
        # Early exit must release the connection so the size-1 pool stays usable.
        assert connector.query_first("SELECT 9 AS id") == {"id": 9}
    finally:
        pools.close_all_pools()
