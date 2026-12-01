import threading
import time
import types

import pytest

from unified_query_api.connectors.hive import HiveConnector
from unified_query_api.core.config import HiveConfig
from unified_query_api.core.connection_pools import ConnectionPools, EngineType
from unified_query_api.core.hive_pool import HivePool


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.description = [("items.id",), ("items.name",)]
        self.arraysize = 1
        self.rowcount = -1
        self._index = 0

    def execute(self, sql, params=None, configuration=None):
        self.connection.calls.append((sql, params))
        if configuration:
            self.connection.configurations.append(configuration)
        self._index = 0
        if sql.startswith(("CREATE", "DROP")):
            self.description = None
            self.rowcount = 0

    def fetchall(self):
        return [(1, "one"), (2, "two"), (3, "three")]

    def fetchone(self):
        rows = [(1, "one"), (2, "two")]
        if self._index >= len(rows):
            return None
        row = rows[self._index]
        self._index += 1
        return row

    def close(self):
        return None

    def cancel_operation(self):
        self.connection.cancelled += 1


class FakeConnection:
    def __init__(self):
        self.calls = []
        self.configurations = []
        self.cancelled = 0
        self.closed = False

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


class FakePools:
    def __init__(self):
        self.connection = FakeConnection()
        self.returned = 0

    def get_connection(self, engine, config):
        assert engine == EngineType.HIVE
        return self.connection

    def return_connection(self, engine, connection):
        assert engine == EngineType.HIVE
        assert connection is self.connection
        self.returned += 1

    def fire_event(self, event):
        return None


@pytest.mark.parametrize(
    ("names", "target", "expected"),
    [
        (["userXevents"], "user_events", False),
        (["userXevents", "user_events"], "user_events", True),
        (["user_events"], "USER_EVENTS", True),
        ([], "user_events", False),
    ],
)
def test_hive_table_exists_compares_returned_names(monkeypatch, names, target, expected):
    connector = HiveConnector(HiveConfig())
    monkeypatch.setattr(connector, "execute_query", lambda *_args, **_kwargs: (
        [{"tab_name": name} for name in names], ["tab_name"], 0.0
    ))
    assert connector.table_exists("example", target) is expected


def test_connection_pool_manager_discards_failed_hive_connection(monkeypatch):
    connection = FakeConnection()

    class DiscardingPool:
        def __init__(self):
            self.discarded = []
            self.closed = False

        def get_connection(self, timeout):
            return connection

        def discard_connection(self, candidate):
            self.discarded.append(candidate)

        def close(self):
            self.closed = True

    pool = DiscardingPool()
    monkeypatch.setattr(ConnectionPools, "_create_pool", lambda *_args: pool)
    pools = ConnectionPools(min_size=0, max_size=1)

    borrowed = pools.get_connection(EngineType.HIVE, HiveConfig())
    pools.discard_connection(EngineType.HIVE, borrowed)

    assert pool.discarded == [connection]
    assert id(connection) not in pools._conn_pool_key
    pools.close_all_pools()
    assert pool.closed


def test_hive_config_supports_only_the_verified_authentication_modes():
    config = HiveConfig(
        host="hive.example.com",
        auth_mechanism="PLAIN",
        username="user",
        password="secret",
    )
    assert config.pool_key[3:5] == ("PLAIN", "user")
    assert config.connection_kwargs["auth_mechanism"] == "PLAIN"
    assert config.connection_kwargs["use_http_transport"] is False
    assert config.connection_kwargs["use_ssl"] is False
    assert config.connection_kwargs["verify_cert"] is True
    assert HiveConfig(fetch_size=0).fetch_size == 0

    with pytest.raises(ValueError, match="auth_mechanism"):
        HiveConfig(auth_mechanism="LDAP")


def test_hive_config_maps_http_and_tls_to_impyla_without_exposing_ldap_mode():
    config = HiveConfig(
        host="hive.example.com",
        auth_mechanism="plain",
        username="user",
        password="secret",
        transport_mode="HTTP",
        http_path="gateway/cliservice",
        use_ssl=True,
        ca_cert=" /secure/hive-ca.pem ",
        verify_cert=True,
    )

    assert config.auth_mechanism == "PLAIN"
    assert config.transport_mode == "http"
    assert config.connection_kwargs == {
        "host": "hive.example.com",
        "port": 10000,
        "database": "default",
        "auth_mechanism": "PLAIN",
        "user": "user",
        "password": "secret",
        "timeout": 10,
        "use_ssl": True,
        "verify_cert": True,
        "use_http_transport": True,
        "ca_cert": "/secure/hive-ca.pem",
        "http_path": "gateway/cliservice",
    }
    assert config.pool_key[-5:] == ("http", "gateway/cliservice", True, "/secure/hive-ca.pem", True)

    with pytest.raises(ValueError, match="ca_cert requires use_ssl"):
        HiveConfig(ca_cert="/secure/hive-ca.pem", use_ssl=False)


def test_hive_pool_does_not_downgrade_plain_after_authentication_failure(monkeypatch):
    attempts = []

    def fail_connect(**kwargs):
        attempts.append(kwargs)
        raise RuntimeError("authentication failed")

    fake_dbapi = types.ModuleType("impala.dbapi")
    fake_dbapi.connect = fail_connect
    fake_impala = types.ModuleType("impala")
    fake_impala.dbapi = fake_dbapi
    monkeypatch.setitem(__import__("sys").modules, "impala", fake_impala)
    monkeypatch.setitem(__import__("sys").modules, "impala.dbapi", fake_dbapi)

    config = HiveConfig(auth_mechanism="PLAIN", username="user", password="secret")
    pool = HivePool(config, min_size=0, max_size=1)
    with pytest.raises(RuntimeError, match="authentication failed"):
        pool.get_connection(timeout=0.1)
    assert len(attempts) == 1
    assert attempts[0]["auth_mechanism"] == "PLAIN"
    pool.close()


def test_hive_connector_reuses_base_query_page_iterator_and_resource_path():
    pools = FakePools()
    connector = HiveConnector(HiveConfig(fetch_size=2, query_timeout=30), pools)

    rows, columns, _ = connector.query_page("SELECT id, name FROM items", 2, 1, "default")
    assert rows == [{"id": 3, "name": "three"}]
    assert columns == ["id", "name"]
    assert ("SELECT id, name FROM items LIMIT 3", None) in pools.connection.calls
    assert {"hive.query.timeout.seconds": "30"} in pools.connection.configurations

    with connector.query_iterator("SELECT id, name FROM items", "default", fetch_size=1) as iterator:
        assert list(iterator) == [{"id": 1, "name": "one"}, {"id": 2, "name": "two"}]
    assert pools.returned == 2

    iterator = connector.query_iterator("SELECT id, name FROM items", fetch_size=1)
    assert next(iterator)["id"] == 1
    iterator.close()
    assert pools.connection.cancelled == 1


def test_hive_generic_typed_ddl_and_batch_insert_fail_fast():
    pools = FakePools()
    connector = HiveConnector(HiveConfig(), pools)
    with pytest.raises(ValueError, match="generic create_table"):
        connector.create_table("analytics", "events", [{"name": "id", "type": "BIGINT"}])
    with pytest.raises(ValueError, match="batch insertion"):
        connector.insert_batch("analytics", "events", ["id"], [[1]])


def test_hive_dict_params_reject_ambiguous_percent_formatting():
    from unified_query_api.connectors.protocol_handler import ProtocolHandler

    ProtocolHandler._validate_hive_params("SELECT * FROM t WHERE id = %(id)s", {"id": 1})
    ProtocolHandler._validate_hive_params("SELECT '100%%' WHERE id = %(id)s", {"id": 1})
    with pytest.raises(ValueError, match="unescaped"):
        ProtocolHandler._validate_hive_params("SELECT '100%' WHERE id = %(id)s", {"id": 1})
    with pytest.raises(ValueError, match="named placeholders"):
        ProtocolHandler._validate_hive_params("SELECT * FROM t WHERE id = %s", {"id": 1})


def test_hive_pool_borrows_returns_and_closes(monkeypatch):
    created = []

    def create(_self):
        connection = FakeConnection()
        created.append(connection)
        return connection

    monkeypatch.setattr(HivePool, "_create_connection", create)
    pool = HivePool(HiveConfig(), min_size=1, max_size=1)
    connection = pool.get_connection()
    assert pool.get_stats().active_connections == 1
    pool.return_connection(connection)
    assert pool.get_stats().idle_connections == 1
    pool.close()
    assert created[0].closed


def test_hive_pool_discards_dead_idle_connection_and_recreates(monkeypatch):
    dead = FakeConnection()
    healthy = FakeConnection()
    dead_cursor = dead.cursor()

    def fail_health_check(*_args, **_kwargs):
        raise RuntimeError("dead transport")

    dead_cursor.execute = fail_health_check
    dead.cursor = lambda: dead_cursor
    created = iter((dead, healthy))
    monkeypatch.setattr(HivePool, "_create_connection", lambda _self: next(created))

    pool = HivePool(HiveConfig(), min_size=1, max_size=1)
    connection = pool.get_connection(timeout=0.1)

    assert connection is healthy
    assert dead.closed
    pool.return_connection(connection)
    pool.close()


def test_hive_pool_skips_health_check_for_recently_returned_connection(monkeypatch):
    connection = FakeConnection()
    monkeypatch.setattr(HivePool, "_create_connection", lambda _self: connection)
    health_checks = []

    def check_health(candidate):
        health_checks.append(candidate)
        return True

    monkeypatch.setattr(HivePool, "_is_healthy", staticmethod(check_health))
    pool = HivePool(HiveConfig(), min_size=1, max_size=1)

    first = pool.get_connection()
    pool.return_connection(first)
    second = pool.get_connection()

    assert second is connection
    assert health_checks == [connection]
    pool.return_connection(second)
    pool.close()


def test_hive_pool_close_wakes_blocked_borrower(monkeypatch):
    monkeypatch.setattr(HivePool, "_create_connection", lambda _self: FakeConnection())
    pool = HivePool(HiveConfig(), min_size=0, max_size=1)
    pool.get_connection(timeout=1.0)
    started = threading.Event()
    result = []

    def wait_for_connection():
        started.set()
        try:
            pool.get_connection(timeout=30.0)
        except Exception as error:
            result.append(error)

    thread = threading.Thread(target=wait_for_connection)
    thread.start()
    assert started.wait(1.0)
    time.sleep(0.05)
    pool.close()
    thread.join(1.0)

    assert not thread.is_alive()
    assert len(result) == 1
    from unified_query_api.core.exceptions import PoolClosedError

    assert isinstance(result[0], PoolClosedError)


def test_hive_pool_discards_dequeued_connection_when_close_wins(monkeypatch):
    connection = FakeConnection()
    health_started = threading.Event()
    release_health_check = threading.Event()

    monkeypatch.setattr(HivePool, "_create_connection", lambda _self: connection)

    def delayed_health_check(_connection):
        health_started.set()
        assert release_health_check.wait(1.0)
        return True

    monkeypatch.setattr(HivePool, "_is_healthy", staticmethod(delayed_health_check))
    pool = HivePool(HiveConfig(), min_size=1, max_size=1)
    result = []

    def borrow_connection():
        try:
            pool.get_connection(timeout=1.0)
        except Exception as error:
            result.append(error)

    thread = threading.Thread(target=borrow_connection)
    thread.start()
    assert health_started.wait(1.0)
    pool.close()
    release_health_check.set()
    thread.join(1.0)

    from unified_query_api.core.exceptions import PoolClosedError

    assert not thread.is_alive()
    assert len(result) == 1
    assert isinstance(result[0], PoolClosedError)
    assert connection.closed
    assert pool.size == 0
