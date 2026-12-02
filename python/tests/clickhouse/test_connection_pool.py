"""
Connection-pool tests
"""
import pytest

from unified_query.core.connection_pools import ConnectionPools, EngineType


@pytest.mark.integration
class TestConnectionPool:
    """Connection-pool tests"""

    def test_connection_pool_create_and_close(self, clickhouse_test_config):
        """Create and close a pool"""
        print("Testing connection pool creation and close")
        pools = ConnectionPools()
        config = clickhouse_test_config

        # Create a connection pool
        pool = pools.get_or_create_pool(EngineType.CLICKHOUSE, config)
        print(f"ClickHouse pool created: {pool}")

        # Get pool statistics
        stats = pools.get_pool_stats(EngineType.CLICKHOUSE)
        print(f"Pool stats: {stats}")

        # Close the pool
        pools.close_all_pools()
        print("Connection pool closed")

    def test_connection_pool_multiple_connections(self, clickhouse_test_config):
        """Borrow connections repeatedly"""
        print("Testing multiple connection acquisitions")
        pools = ConnectionPools()
        config = clickhouse_test_config

        pools.get_or_create_pool(EngineType.CLICKHOUSE, config)

        # Borrow multiple connections
        conn1 = pools.get_connection(EngineType.CLICKHOUSE, config)
        conn2 = pools.get_connection(EngineType.CLICKHOUSE, config)
        print("Two connections acquired")

        # Return connections
        pools.return_connection(EngineType.CLICKHOUSE, conn1)
        pools.return_connection(EngineType.CLICKHOUSE, conn2)
        print("Connections returned")

        pools.close_all_pools()

    def test_connection_pool_stats(self, clickhouse_test_config):
        """Get pool statistics."""
        print("Testing pool statistics")
        pools = ConnectionPools()
        config = clickhouse_test_config

        pools.get_or_create_pool(EngineType.CLICKHOUSE, config)

        # Get pool statistics
        stats = pools.get_pool_stats(EngineType.CLICKHOUSE)
        print(f"Pool stats: {stats}")

        # Get statistics for all pools
        all_stats = pools.get_all_pool_stats()
        assert isinstance(all_stats, dict)
        print(f"All pool stats: {all_stats}")

        pools.close_all_pools()
