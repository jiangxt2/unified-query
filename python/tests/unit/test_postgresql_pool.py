"""PostgreSQLPool adapter tests with a fake psycopg_pool module."""

import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from unified_query_api.core.config import PostgreSQLConfig
from unified_query_api.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError
from unified_query_api.core.postgresql_pool import PostgreSQLPool


class FakeConnectionPool:
    check_connection = staticmethod(lambda conn: None)
    next_connection = None
    get_error = None

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.opened = False
        self.closed = False
        self.returned = []

    def open(self, wait=False):
        self.opened = True

    def getconn(self, timeout=30):
        if self.get_error:
            raise self.get_error
        return self.next_connection

    def putconn(self, conn):
        self.returned.append(conn)

    def close(self):
        self.closed = True

    def get_stats(self):
        return {"pool_available": 1, "pool_size": 2}


@pytest.fixture
def fake_psycopg(monkeypatch):
    FakeConnectionPool.next_connection = MagicMock(closed=False)
    FakeConnectionPool.get_error = None
    fake_pool_module = SimpleNamespace(ConnectionPool=FakeConnectionPool)
    fake_rows_module = SimpleNamespace(dict_row=object())
    monkeypatch.setitem(sys.modules, "psycopg_pool", fake_pool_module)
    monkeypatch.setitem(sys.modules, "psycopg.rows", fake_rows_module)
    yield


def test_postgresql_pool_borrows_resets_and_returns(fake_psycopg):
    pool = PostgreSQLPool(PostgreSQLConfig(), min_size=0, max_size=2)
    conn = pool.get_connection(timeout=0.1)
    assert pool.get_stats().active_connections == 1

    pool.return_connection(conn)
    conn.rollback.assert_called_once()
    assert pool._pool.returned == [conn]
    assert pool.get_stats().active_connections == 0
    pool.close()


def test_postgresql_pool_does_not_mask_result_when_reset_fails(fake_psycopg):
    pool = PostgreSQLPool(PostgreSQLConfig(), min_size=0, max_size=2)
    conn = pool.get_connection(timeout=0.1)
    conn.rollback.side_effect = RuntimeError("reset failed")

    pool.return_connection(conn)

    conn.close.assert_called_once()
    assert pool._pool.returned == [conn]
    pool.close()


def test_return_after_pool_close_does_not_expose_connection_close_failure(fake_psycopg):
    pool = PostgreSQLPool(PostgreSQLConfig(), min_size=0, max_size=2)
    conn = pool.get_connection(timeout=0.1)
    conn.close.side_effect = RuntimeError("close failed")
    pool.close()

    pool.return_connection(conn)

    assert conn.close.call_count == 2
    assert pool.get_stats().active_connections == 0


def test_postgresql_pool_maps_timeout_and_closed_errors(fake_psycopg):
    pool = PostgreSQLPool(PostgreSQLConfig(), min_size=0, max_size=1)
    FakeConnectionPool.get_error = type("PoolTimeout", (Exception,), {})()
    with pytest.raises(ConnectionPoolExhaustedError):
        pool.get_connection(timeout=0.1)

    FakeConnectionPool.get_error = None
    pool.close()
    with pytest.raises(PoolClosedError):
        pool.get_connection()


def test_postgresql_pool_exposes_standard_stats(fake_psycopg):
    pool = PostgreSQLPool(PostgreSQLConfig(), min_size=0, max_size=4)
    stats = pool.get_stats()
    assert stats.max_size == 4
    assert stats.idle_connections == 1
    assert stats.total_connections == 2
    assert pool.size == 2
    pool.close()
