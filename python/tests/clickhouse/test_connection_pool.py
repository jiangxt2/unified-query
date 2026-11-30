"""
连接池测试
"""
import pytest

from unified_query_api.core.connection_pools import ConnectionPools, EngineType


@pytest.mark.integration
class TestConnectionPool:
    """连接池测试"""

    def test_connection_pool_create_and_close(self, clickhouse_test_config):
        """测试连接池创建和关闭"""
        print("Testing connection pool creation and close")
        pools = ConnectionPools()
        config = clickhouse_test_config

        # 创建连接池
        pool = pools.get_or_create_pool(EngineType.CLICKHOUSE, config)
        print(f"ClickHouse pool created: {pool}")

        # 获取连接池统计
        stats = pools.get_pool_stats(EngineType.CLICKHOUSE)
        print(f"Pool stats: {stats}")

        # 关闭连接池
        pools.close_all_pools()
        print("Connection pool closed")

    def test_connection_pool_multiple_connections(self, clickhouse_test_config):
        """测试多次获取连接"""
        print("Testing multiple connection acquisitions")
        pools = ConnectionPools()
        config = clickhouse_test_config

        pools.get_or_create_pool(EngineType.CLICKHOUSE, config)

        # 获取多个连接
        conn1 = pools.get_connection(EngineType.CLICKHOUSE, config)
        conn2 = pools.get_connection(EngineType.CLICKHOUSE, config)
        print("Two connections acquired")

        # 归还连接
        pools.return_connection(EngineType.CLICKHOUSE, conn1)
        pools.return_connection(EngineType.CLICKHOUSE, conn2)
        print("Connections returned")

        pools.close_all_pools()

    def test_connection_pool_stats(self, clickhouse_test_config):
        """测试获取连接池统计信息"""
        print("Testing pool statistics")
        pools = ConnectionPools()
        config = clickhouse_test_config

        pools.get_or_create_pool(EngineType.CLICKHOUSE, config)

        # 获取连接池统计
        stats = pools.get_pool_stats(EngineType.CLICKHOUSE)
        print(f"Pool stats: {stats}")

        # 获取所有连接池统计
        all_stats = pools.get_all_pool_stats()
        assert isinstance(all_stats, dict)
        print(f"All pool stats: {all_stats}")

        pools.close_all_pools()
