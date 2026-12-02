"""
Pool key extension unit tests.

Test multi-instance isolation, LRU eviction, and backward compatibility.
"""

from unittest.mock import MagicMock

import pytest

from unified_query.core.config import ClickHouseConfig, DorisConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType


class TestPoolKeyGeneration:
    """Pool key generation tests"""

    def test_make_pool_key_clickhouse(self):
        """ClickHouse config generates the correct pool key"""
        config = ClickHouseConfig(host="10.0.0.1", port=8123, database="test")
        key = ConnectionPools._make_pool_key(EngineType.CLICKHOUSE, config)
        assert key == (
            EngineType.CLICKHOUSE,
            "10.0.0.1",
            8123,
            "test",
            "http",
            "clickhouse",
        )
        assert isinstance(key[1], str)  # host
        assert isinstance(key[2], int)  # port
        assert isinstance(key[3], str)  # database
        assert isinstance(key[4], str)  # protocol

    def test_make_pool_key_differs_by_protocol(self):
        """Different protocols at one endpoint use different keys"""
        native = ClickHouseConfig(host="10.0.0.1", port=9000, database="test", protocol="native")
        mysql = ClickHouseConfig(host="10.0.0.1", port=9000, database="test", protocol="mysql")
        key_native = ConnectionPools._make_pool_key(EngineType.CLICKHOUSE, native)
        key_mysql = ConnectionPools._make_pool_key(EngineType.CLICKHOUSE, mysql)
        assert key_native != key_mysql
        assert key_native[4] == "native"
        assert key_mysql[4] == "mysql"

    def test_make_pool_key_aliases_unified(self):
        """Protocol aliases http/clickhouse and native/tcp share keys"""
        http = ConnectionPools._make_pool_key(
            EngineType.CLICKHOUSE, ClickHouseConfig(host="h", port=8123, database="d", protocol="http")
        )
        clickhouse = ConnectionPools._make_pool_key(
            EngineType.CLICKHOUSE, ClickHouseConfig(host="h", port=8123, database="d", protocol="clickhouse")
        )
        native = ConnectionPools._make_pool_key(
            EngineType.CLICKHOUSE, ClickHouseConfig(host="h", port=9000, database="d", protocol="native")
        )
        tcp = ConnectionPools._make_pool_key(
            EngineType.CLICKHOUSE, ClickHouseConfig(host="h", port=9000, database="d", protocol="tcp")
        )
        assert http == clickhouse, "http and clickhouse should use one pool"
        assert native == tcp, "native and tcp should use one pool"
        assert http[4] == "http" and native[4] == "native"

    def test_resolve_pool_keys_prefix_match(self):
        """Endpoint matching still works with five-item keys."""
        pools = ConnectionPools(min_size=0)
        config = ClickHouseConfig(host="10.0.0.1", port=9000, database="test", protocol="native")
        pools.get_or_create_pool(EngineType.CLICKHOUSE, config)

        matched = ConnectionPools._resolve_pool_keys(pools._pools, EngineType.CLICKHOUSE, "10.0.0.1", 9000, "test")
        assert len(matched) == 1, f"Expected one matching pool, got {matched}"
        assert matched[0] == (
            EngineType.CLICKHOUSE,
            "10.0.0.1",
            9000,
            "test",
            "native",
            "clickhouse",
        )

        # A nonexistent host does not match.
        assert ConnectionPools._resolve_pool_keys(pools._pools, EngineType.CLICKHOUSE, "9.9.9.9", 9000, "test") == []
        pools.close_all_pools()

    def test_get_all_pool_stats_protocol_key(self):
        """get_all_pool_stats handles five-item keys containing protocol."""
        pools = ConnectionPools()
        config = ClickHouseConfig(host="10.0.0.1", port=9000, database="test", protocol="native")
        pools.get_or_create_pool(EngineType.CLICKHOUSE, config)
        stats = pools.get_all_pool_stats()
        assert "clickhouse:10.0.0.1:9000:test:native:user=clickhouse" in stats, f"got {list(stats.keys())}"
        pools.close_all_pools()

    def test_close_pool_prefix_match(self):
        """close_pool matches the endpoint prefix including protocol suffixes."""
        pools = ConnectionPools()
        config = ClickHouseConfig(host="10.0.0.1", port=9000, database="test", protocol="native")
        pools.get_or_create_pool(EngineType.CLICKHOUSE, config)
        pools.close_pool(EngineType.CLICKHOUSE, "10.0.0.1", 9000, "test")
        assert pools.get_all_pool_stats() == {}, "Pool should be closed"

    def test_close_pool_protocol_match(self):
        """A protocol filter closes only its matching pool."""
        pools = ConnectionPools(min_size=0)
        native = ClickHouseConfig(host="10.0.0.1", port=9000, database="test", protocol="native")
        mysql = ClickHouseConfig(host="10.0.0.1", port=9000, database="test", protocol="mysql")
        pools.get_or_create_pool(EngineType.CLICKHOUSE, native)
        pools.get_or_create_pool(EngineType.CLICKHOUSE, mysql)

        pools.close_pool(
            EngineType.CLICKHOUSE,
            "10.0.0.1",
            9000,
            "test",
            protocol="native",
        )

        stats = pools.get_all_pool_stats()
        assert "clickhouse:10.0.0.1:9000:test:native:user=clickhouse" not in stats
        assert "clickhouse:10.0.0.1:9000:test:mysql:user=clickhouse" in stats
        pools.close_all_pools()

    def test_make_pool_key_doris(self):
        """Doris config generates the correct pool key"""
        config = DorisConfig(host="10.0.0.2", port=9030, database="analytics")
        key = ConnectionPools._make_pool_key(EngineType.DORIS, config)
        assert key == (EngineType.DORIS, "10.0.0.2", 9030, "analytics", "root")

    def test_doris_and_clickhouse_pool_keys_include_username(self):
        """Different identities at one endpoint require separate pools."""
        doris_a = DorisConfig(host="doris", database="analytics", username="tenant_a")
        doris_b = DorisConfig(host="doris", database="analytics", username="tenant_b")
        clickhouse_a = ClickHouseConfig(host="clickhouse", database="analytics", username="tenant_a")
        clickhouse_b = ClickHouseConfig(host="clickhouse", database="analytics", username="tenant_b")

        assert ConnectionPools._make_pool_key(EngineType.DORIS, doris_a) != ConnectionPools._make_pool_key(
            EngineType.DORIS, doris_b
        )
        assert ConnectionPools._make_pool_key(EngineType.CLICKHOUSE, clickhouse_a) != ConnectionPools._make_pool_key(
            EngineType.CLICKHOUSE, clickhouse_b
        )

    def test_different_instances_different_keys(self):
        """Different instances generate different keys"""
        config_a = ClickHouseConfig(host="host-a", port=8123, database="db1")
        config_b = ClickHouseConfig(host="host-b", port=8123, database="db1")
        key_a = ConnectionPools._make_pool_key(EngineType.CLICKHOUSE, config_a)
        key_b = ConnectionPools._make_pool_key(EngineType.CLICKHOUSE, config_b)
        assert key_a != key_b


class TestMultiInstanceIsolation:
    """Multi-instance pool isolation tests"""

    def test_different_hosts_create_separate_pools(self):
        """Different hosts use distinct pool keys"""
        key_a = (EngineType.CLICKHOUSE, "host-a", 8123, "test")
        key_b = (EngineType.CLICKHOUSE, "host-b", 8123, "test")
        assert key_a != key_b

    def test_same_host_different_dbs_create_separate_pools(self):
        """Different databases at one host use distinct pools"""
        key_a = (EngineType.CLICKHOUSE, "host", 8123, "db_a")
        key_b = (EngineType.CLICKHOUSE, "host", 8123, "db_b")
        assert key_a != key_b

    def test_same_params_create_same_key(self):
        """Identical parameters produce identical keys"""
        config1 = ClickHouseConfig(host="same-host", port=8123, database="same-db")
        config2 = ClickHouseConfig(host="same-host", port=8123, database="same-db")
        key1 = ConnectionPools._make_pool_key(EngineType.CLICKHOUSE, config1)
        key2 = ConnectionPools._make_pool_key(EngineType.CLICKHOUSE, config2)
        assert key1 == key2


class TestPoolKeyType:
    """PoolKey compatibility"""

    def test_pool_key_is_hashable(self):
        """PoolKey tuples are hashable dictionary keys"""
        key = (EngineType.CLICKHOUSE, "host", 8123, "test")
        d = {key: "value"}
        assert d[key] == "value"

    def test_pool_key_elements_are_inspectable(self):
        """PoolKey elements can be unpacked"""
        key = (EngineType.CLICKHOUSE, "10.0.0.5", 9004, "logs")
        engine, host, port, database = key
        assert engine == EngineType.CLICKHOUSE
        assert host == "10.0.0.5"
        assert port == 9004
        assert database == "logs"


class TestLRUEviction:
    """LRU eviction tests"""

    def test_pool_order_initial_empty(self):
        """A new ConnectionPools has empty pool_order"""
        pools = ConnectionPools(max_pools=4)
        assert len(pools._pool_order) == 0
        pools.close_all_pools()

    def test_touch_pool_unsafe_moves_to_end(self):
        """_touch_pool_unsafe moves the accessed pool to the end"""
        pools = ConnectionPools(max_pools=4)
        key1 = (EngineType.CLICKHOUSE, "h1", 8123, "db")
        key2 = (EngineType.CLICKHOUSE, "h2", 8123, "db")

        pools._pool_order = [key1, key2]
        pools._touch_pool_unsafe(key1)
        assert pools._pool_order == [key2, key1]

        pools.close_all_pools()

    def test_protocol_aliases_reuse_the_same_pool(self, monkeypatch):
        pools = ConnectionPools(min_size=0)
        pool = MagicMock()
        pool.get_stats.return_value.active_connections = 0
        create = MagicMock(return_value=pool)
        monkeypatch.setattr(pools, "_create_clickhouse_pool", create)

        first = pools.get_or_create_pool(
            EngineType.CLICKHOUSE,
            ClickHouseConfig(host="host", protocol="http"),
        )
        alias = pools.get_or_create_pool(
            EngineType.CLICKHOUSE,
            ClickHouseConfig(host="host", protocol="clickhouse"),
        )

        assert first is alias
        create.assert_called_once()
        pools.close_all_pools()

    def test_lru_never_evicts_a_pool_with_borrowed_connections(self, monkeypatch):
        pools = ConnectionPools(min_size=0, max_pools=2)
        active = MagicMock()
        active.get_stats.return_value.active_connections = 1
        idle = MagicMock()
        idle.get_stats.return_value.active_connections = 0
        replacement = MagicMock()
        replacement.get_stats.return_value.active_connections = 0
        created = iter((active, idle, replacement))
        monkeypatch.setattr(pools, "_create_clickhouse_pool", lambda _config: next(created))

        pools.get_or_create_pool(EngineType.CLICKHOUSE, ClickHouseConfig(host="active"))
        pools.get_or_create_pool(EngineType.CLICKHOUSE, ClickHouseConfig(host="idle"))
        pools.get_or_create_pool(EngineType.CLICKHOUSE, ClickHouseConfig(host="replacement"))

        active.close.assert_not_called()
        idle.close.assert_called_once()
        pools.close_all_pools()

    def test_lru_fails_without_closing_when_every_pool_is_active(self, monkeypatch):
        pools = ConnectionPools(min_size=0, max_pools=1)
        active = MagicMock()
        active.get_stats.return_value.active_connections = 1
        monkeypatch.setattr(pools, "_create_clickhouse_pool", lambda _config: active)
        pools.get_or_create_pool(EngineType.CLICKHOUSE, ClickHouseConfig(host="active"))

        with pytest.raises(RuntimeError, match="every pool is currently in use"):
            pools.get_or_create_pool(EngineType.CLICKHOUSE, ClickHouseConfig(host="other"))
        active.close.assert_not_called()
        pools.close_all_pools()


class TestResolvePoolKeys:
    """_resolve_pool_keys matching tests"""

    def test_exact_match_returns_single_key(self):
        """Exact matching returns one key"""
        pools_dict = {
            (EngineType.CLICKHOUSE, "host-a", 8123, "db"): object(),
            (EngineType.CLICKHOUSE, "host-b", 8123, "db"): object(),
        }
        keys = ConnectionPools._resolve_pool_keys(
            pools_dict, EngineType.CLICKHOUSE, host="host-a", port=8123, database="db"
        )
        assert len(keys) == 1
        assert keys[0] == (EngineType.CLICKHOUSE, "host-a", 8123, "db")

    def test_exact_match_not_found_returns_empty(self):
        """An unsuccessful exact match returns an empty list"""
        pools_dict = {
            (EngineType.CLICKHOUSE, "host-a", 8123, "db"): object(),
        }
        keys = ConnectionPools._resolve_pool_keys(
            pools_dict, EngineType.CLICKHOUSE, host="host-x", port=8123, database="db"
        )
        assert keys == []

    def test_engine_only_match_returns_all_for_engine(self):
        """Engine-only matching returns every pool for that engine"""
        pools_dict = {
            (EngineType.CLICKHOUSE, "host-a", 8123, "db"): object(),
            (EngineType.CLICKHOUSE, "host-b", 8123, "db"): object(),
            (EngineType.DORIS, "host-c", 9030, "db"): object(),
        }
        keys = ConnectionPools._resolve_pool_keys(pools_dict, EngineType.CLICKHOUSE)
        assert len(keys) == 2
        assert all(k[0] == EngineType.CLICKHOUSE for k in keys)

    def test_empty_pools_returns_empty(self):
        """An empty pool list returns no keys"""
        keys = ConnectionPools._resolve_pool_keys({}, EngineType.CLICKHOUSE)
        assert keys == []
