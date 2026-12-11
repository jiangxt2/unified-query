"""Focused regression tests for Doris FE connection selection."""

import time
from queue import Empty
from unittest.mock import MagicMock

import mysql.connector
import pytest

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType
from unified_query.core.mysql_protocol_pool import IDLE_PING_THRESHOLD
from unified_query.metadata import ErrorClass, MetadataProviderError, ResolverConfig


@pytest.fixture
def driver(monkeypatch):
    connect = MagicMock()
    monkeypatch.setattr(mysql.connector, "connect", connect)
    return connect


@pytest.fixture
def pools():
    with ConnectionPools(min_size=0, max_size=1) as manager:
        yield manager


def unavailable():
    return mysql.connector.InterfaceError("FE unavailable", errno=2003)


def test_connects_in_order_with_default_ports_ipv6_and_timeout(driver, pools):
    connection = MagicMock()
    driver.side_effect = [unavailable(), unavailable(), connection]
    config = DorisConfig(host=" fe-a ,fe-b:9031,[::1] ", port=9040)
    assert DorisConnector(config, pools).get_connection() is connection
    assert [(c.kwargs["host"], c.kwargs["port"]) for c in driver.call_args_list] == [
        ("fe-a", 9040), ("fe-b", 9031), ("::1", 9040)
    ]
    assert all(c.kwargs["connection_timeout"] == 10 for c in driver.call_args_list)
    assert config.host == " fe-a ,fe-b:9031,[::1] "


@pytest.mark.parametrize("host", ["fe-a,,fe-b", "fe-a:65536", "[::1", "user:secret@fe-a"])
def test_invalid_addresses_fail_before_connecting(driver, pools, host):
    with pytest.raises(ValueError) as failure:
        DorisConnector(DorisConfig(host=host), pools).get_connection()
    assert "secret" not in str(failure.value)
    with pytest.raises(MetadataProviderError) as failure:
        ResolverConfig.from_mapping({"mode": "DIRECT_ONLY", "direct": {"engine": "doris", "host": host}})
    assert failure.value.error_class == ErrorClass.INVALID_CONFIG
    driver.assert_not_called()


def test_invalid_default_port_fails_before_connecting(driver, pools):
    with pytest.raises(ValueError, match="port must be between"):
        DorisConnector(DorisConfig(host="fe-a,fe-b", port=0), pools).get_connection()
    driver.assert_not_called()


def test_all_unavailable_fes_return_the_last_error(driver, pools):
    last = unavailable()
    driver.side_effect = [unavailable(), last]
    with pytest.raises(mysql.connector.Error) as failure:
        DorisConnector(DorisConfig(host="fe-a,fe-b"), pools).get_connection()
    assert failure.value is last
    assert driver.call_count == 2


@pytest.mark.parametrize(("errno", "sqlstate"), [(1045, "28000"), (1044, "42000"), (1049, "42000")])
@pytest.mark.parametrize("min_size", [0, 1], ids=["borrow", "initialization"])
def test_server_errors_do_not_try_another_fe(driver, errno, sqlstate, min_size):
    error = mysql.connector.DatabaseError("Connection rejected", errno=errno, sqlstate=sqlstate)
    driver.side_effect = error
    with ConnectionPools(min_size=min_size) as manager:
        with pytest.raises(mysql.connector.Error) as failure:
            DorisConnector(DorisConfig(host="fe-a,fe-b"), manager).get_connection()
        assert failure.value is error
        driver.assert_called_once()


@pytest.mark.parametrize("wait_for_return", [False, True], ids=["idle-queue", "waiting-borrower"])
def test_dead_connection_rebuilds_through_the_fe_list(driver, pools, monkeypatch, wait_for_return):
    stale, replacement = MagicMock(), MagicMock()
    stale.ping.side_effect = unavailable()
    stale.cursor.return_value.__enter__.return_value.fetchone.return_value = (
        "doris version doris-4.1.5-abc123", "internal", "test"
    )
    stale.cmd_reset_connection.return_value = True
    driver.side_effect = [stale, unavailable(), replacement]
    config = DorisConfig(host="fe-a,fe-b")
    connector = DorisConnector(config, pools)
    assert connector.get_connection() is stale
    connector.return_connection(stale)
    pool = pools.get_or_create_pool(EngineType.DORIS, config)
    pool._idle_since[id(stale)] = time.time() - IDLE_PING_THRESHOLD - 1
    if wait_for_return:
        monkeypatch.setattr(pool._pool, "get_nowait", MagicMock(side_effect=Empty))
    assert connector.get_connection() is replacement
    stale.ping.assert_called_once_with(reconnect=False)
    stale.close.assert_called_once()
    assert [c.kwargs["host"] for c in driver.call_args_list] == ["fe-a", "fe-a", "fe-b"]
