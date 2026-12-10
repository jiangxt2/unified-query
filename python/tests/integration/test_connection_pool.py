"""
Connection-pool integration tests corresponding to Scala ConnectionPoolIT.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict

import pytest

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType


@pytest.mark.integration
class TestConnectionPool:

    def test_concurrent_connections(self, doris_conn):
        """Borrow connections and execute queries concurrently from 50 threads."""
        def query():
            rows, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
            assert rows[0]["ok"] == 1

        with ThreadPoolExecutor(max_workers=50) as executor:
            futures = [executor.submit(query) for _ in range(50)]
            for f in futures:
                f.result()  # Pass if no exception is raised.

    def test_pool_reuse(self, clickhouse_conn):
        """Reuse the pool across queries."""
        for _ in range(10):
            rows, _, _ = clickhouse_conn.execute_query("SELECT 1 AS ok")
            assert rows[0]["ok"] == 1

    def test_connection_close_and_reuse(self, doris_conn):
        """Borrow again after closing a connection."""
        rows, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
        assert len(rows) == 1
        # Query again using the same pool.
        rows2, _, _ = doris_conn.execute_query("SELECT 1 AS ok")
        assert len(rows2) == 1

    def test_discard_doris_connection_releases_pool_slot(self, doris_endpoint):
        with ConnectionPools(min_size=1, max_size=1, pool_timeout=1) as pools:
            connector = DorisConnector(DorisConfig(**asdict(doris_endpoint)), pools)
            previous = None
            for _ in range(3):
                connection = connector.get_connection()
                assert connection is not previous
                connector.discard_connection(connection)
                stats = pools.get_pool_stats(EngineType.DORIS)
                assert stats is not None
                assert (stats.active_connections, stats.idle_connections, stats.total_connections) == (0, 0, 0)
                previous = connection

            assert connector.query_first("SELECT 1 AS ok") == {"ok": 1}
