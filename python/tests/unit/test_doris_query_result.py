from unittest.mock import MagicMock, Mock, call

import pytest
from mysql.connector.errors import DatabaseError, ReadTimeoutError

from unified_query import QueryTimeoutError
from unified_query.connectors.doris import DorisConnector, DorisQueryColumn
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType


@pytest.fixture
def connector():
    return DorisConnector(DorisConfig(), Mock(spec=ConnectionPools))


@pytest.fixture
def timed_cursors(connector):
    conn = connector.pool_manager.get_connection.return_value
    cursor = conn.cursor.return_value
    cursor.description = [("id", 3)]
    cursor.nextset.return_value = None
    settings = MagicMock()
    settings.__enter__.return_value = settings
    conn.cursor.side_effect = [settings, cursor]
    return conn, settings, cursor


@pytest.mark.parametrize(
    ("driver_rows", "expected_rows", "truncated", "fetch_calls"),
    [
        pytest.param([None], [], False, 1, id="empty"),
        pytest.param([(1, 11), None], [(1, 11)], False, 2, id="below-limit"),
        pytest.param([(1, 11), (2, 12), None], [(1, 11), (2, 12)], False, 3, id="exact-limit"),
        pytest.param([(1, 11), (2, 12), (3, 13), (4, 14)], [(1, 11), (2, 12)], True, 3, id="above-limit"),
    ],
)
def test_bounded_query_preserves_columns_and_stops_reading(
    connector, driver_rows, expected_rows, truncated, fetch_calls
):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = conn.cursor.return_value
    cursor.description = [("id", 3), ("id", 8)]
    cursor.fetchone.side_effect = driver_rows
    cursor.nextset.return_value = None
    sql = "SELECT id AS id, id + 10 AS id FROM events WHERE id >= %s ORDER BY id LIMIT 4"

    result = connector.query_result(sql, max_rows=2, params=[1])

    assert result.rows == expected_rows
    assert result.columns == [DorisQueryColumn("id", 3), DorisQueryColumn("id", 8)]
    assert result.truncated is truncated
    conn.cursor.assert_called_once_with(buffered=False)
    cursor.execute.assert_called_once_with(sql, (1,))
    assert cursor.fetchone.call_count == fetch_calls
    cursor.fetchall.assert_not_called()
    if truncated:
        cursor.close.assert_not_called()
        cursor.nextset.assert_not_called()
        pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
        pools.return_connection.assert_not_called()
    else:
        cursor.close.assert_called_once()
        pools.return_connection.assert_called_once_with(EngineType.DORIS, conn)
        pools.discard_connection.assert_not_called()


@pytest.mark.parametrize(
    ("limit", "error"),
    [
        pytest.param(0, ValueError, id="zero"),
        pytest.param(-1, ValueError, id="negative"),
        pytest.param(True, TypeError, id="bool"),
        pytest.param(1.5, TypeError, id="fraction"),
    ],
)
def test_invalid_row_limit_is_rejected_before_checkout(connector, limit, error):
    with pytest.raises(error, match="max_rows"):
        connector.query_result("SELECT 1", max_rows=limit)
    connector.pool_manager.get_connection.assert_not_called()


def test_invalid_params_are_rejected_before_checkout(connector):
    with pytest.raises(TypeError, match="sequence of positional values"):
        connector.query_result("SELECT %s", max_rows=1, params={"id": 1})
    connector.pool_manager.get_connection.assert_not_called()


@pytest.mark.parametrize(
    ("seconds", "error"),
    [pytest.param(0, ValueError, id="zero"), pytest.param(True, TypeError, id="bool")],
)
def test_invalid_timeout_is_rejected_before_checkout(connector, seconds, error):
    with pytest.raises(error, match="timeout_seconds"):
        connector.query_result("SELECT 1", max_rows=1, timeout_seconds=seconds)
    connector.pool_manager.get_connection.assert_not_called()


@pytest.mark.parametrize(
    ("extra_row", "truncated"),
    [pytest.param(None, False, id="complete"), pytest.param((2,), True, id="truncated")],
)
def test_bounded_query_sets_timeout_on_query_connection(connector, timed_cursors, extra_row, truncated):
    conn, settings, cursor = timed_cursors
    cursor.fetchone.side_effect = [(1,), extra_row]
    sql = "SELECT id FROM events WHERE id >= %s ORDER BY id"

    result = connector.query_result(sql, max_rows=1, params=(1,), timeout_seconds=5)

    assert result.rows == [(1,)]
    assert result.truncated is truncated
    assert conn.cursor.call_args_list == [call(), call(buffered=False)]
    settings.execute.assert_called_once_with("SET SESSION query_timeout = %s", (5,))
    cursor.execute.assert_called_once_with(sql, (1,))
    pools = connector.pool_manager
    if truncated:
        pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
        pools.return_connection.assert_not_called()
    else:
        pools.return_connection.assert_called_once_with(EngineType.DORIS, conn)
        pools.discard_connection.assert_not_called()


@pytest.mark.parametrize(
    ("method", "rows_before_error"),
    [
        pytest.param("execute", [], id="execute"),
        pytest.param("fetchone", [], id="fetch"),
        pytest.param("fetchone", [(1,)], id="lookahead"),
    ],
)
def test_bounded_query_timeout_preserves_cause_and_discards(connector, timed_cursors, method, rows_before_error):
    conn, _, cursor = timed_cursors
    cause = DatabaseError("errCode = 2, detailMessage = query timeout", errno=1105, sqlstate="HY000")
    getattr(cursor, method).side_effect = [*rows_before_error, cause]

    with pytest.raises(QueryTimeoutError) as raised:
        connector.query_result("SELECT id FROM events", max_rows=1, timeout_seconds=5)

    assert raised.value.__cause__ is cause
    cursor.close.assert_not_called()
    connector.pool_manager.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
    connector.pool_manager.return_connection.assert_not_called()


def test_bounded_query_preserves_network_timeout(connector, timed_cursors):
    conn, _, cursor = timed_cursors
    cause = ReadTimeoutError("socket read timed out", errno=3024)
    cursor.fetchone.side_effect = cause

    with pytest.raises(ReadTimeoutError) as raised:
        connector.query_result("SELECT id FROM events", max_rows=1, timeout_seconds=5)

    assert raised.value is cause
    connector.pool_manager.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_bounded_query_with_only_sql_hint_preserves_driver_error(connector):
    conn = connector.pool_manager.get_connection.return_value
    cause = DatabaseError("errCode = 2, detailMessage = query timeout", errno=1105, sqlstate="HY000")
    conn.cursor.return_value.execute.side_effect = cause

    with pytest.raises(DatabaseError) as raised:
        connector.query_result("SELECT /*+ SET_VAR(query_timeout=1) */ SLEEP(3)", max_rows=1)

    assert raised.value is cause
    conn.cursor.assert_called_once_with(buffered=False)
    connector.pool_manager.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_lookahead_failure_discards_connection_and_propagates(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = conn.cursor.return_value
    cursor.description = [("id", 3)]
    failure = OSError("connection lost")
    cursor.fetchone.side_effect = [(1,), failure]

    with pytest.raises(OSError) as raised:
        connector.query_result("SELECT id FROM events", max_rows=1)

    assert raised.value is failure
    cursor.close.assert_not_called()
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
    pools.return_connection.assert_not_called()


@pytest.mark.parametrize(
    ("description", "extra_result", "message"),
    [
        pytest.param(None, None, "requires a result set", id="no-result-set"),
        pytest.param([("id", 3)], True, "requires a single result set", id="extra-result-set"),
    ],
)
def test_unexpected_result_sets_are_discarded(connector, description, extra_result, message):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = conn.cursor.return_value
    cursor.description = description
    cursor.fetchone.return_value = None
    cursor.nextset.return_value = extra_result

    with pytest.raises(ValueError, match=message):
        connector.query_result("SELECT 1", max_rows=1)

    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
    pools.return_connection.assert_not_called()
