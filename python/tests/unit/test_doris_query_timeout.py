from unittest.mock import MagicMock, call

import pytest
from mysql.connector.errors import DatabaseError, ReadTimeoutError

from unified_query import ConnectionPoolExhaustedError, QueryExecutionError, QueryTimeoutError
from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import EngineType


@pytest.fixture
def query():
    pool = MagicMock()
    conn = pool.get_connection.return_value
    setting_cursor = MagicMock()
    setting_cursor.__enter__.return_value = setting_cursor
    result_cursor = MagicMock()
    result_cursor.description = [("n",)]
    result_cursor.fetchall.return_value = [{"n": 7}]
    conn.cursor.side_effect = [setting_cursor, result_cursor]
    connector = DorisConnector(DorisConfig(), pool)
    return connector, pool, conn, setting_cursor, result_cursor


def test_query_timeout_uses_same_connection_and_keeps_result_and_events(query):
    connector, pool, conn, setting_cursor, result_cursor = query
    sql = "SELECT /*+ SET_VAR(query_timeout=10) */ %s AS n"

    rows, columns, duration_ms = connector.execute_query(
        sql, "analytics", params=(7,), timeout_seconds=2,
    )

    assert (rows, columns) == ([{"n": 7}], ["n"])
    assert duration_ms >= 0
    pool.get_connection.assert_called_once_with(EngineType.DORIS, connector.config)
    assert conn.cursor.call_args_list == [call(), call(dictionary=True)]
    setting_cursor.execute.assert_called_once_with("SET SESSION query_timeout = %s", (2,))
    assert result_cursor.execute.call_args_list == [call("USE analytics"), call(sql, (7,))]
    pool.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
    pool.return_connection.assert_not_called()
    before, after = [event.args[0] for event in pool.fire_event.call_args_list]
    assert (before.type, after.type) == ("before", "after")
    assert before.query_id == after.query_id
    assert after.success is True
    assert after.row_count == 1


def test_omitted_timeout_preserves_regular_pool_reuse(query):
    connector, pool, conn, _, result_cursor = query
    conn.cursor.side_effect = [result_cursor]

    rows, columns, _ = connector.execute_query("SELECT 7 AS n")

    assert (rows, columns) == ([{"n": 7}], ["n"])
    conn.cursor.assert_called_once_with(dictionary=True)
    result_cursor.execute.assert_called_once_with("SELECT 7 AS n")
    pool.return_connection.assert_called_once_with(EngineType.DORIS, conn)
    pool.discard_connection.assert_not_called()


@pytest.mark.parametrize(
    ("value", "error"),
    [(0, ValueError), (-1, ValueError), (True, TypeError), (0.5, TypeError)],
)
def test_invalid_timeout_does_not_borrow_connection(query, value, error):
    connector, pool, *_ = query
    with pytest.raises(error, match="timeout_seconds"):
        connector.execute_query("SELECT 7", timeout_seconds=value)
    pool.get_connection.assert_not_called()


@pytest.mark.parametrize(
    ("phase", "message"),
    [
        pytest.param("execute", "query is timeout, killed by timeout checker", id="fe-execute"),
        pytest.param("fetchall", "query is timeout, killed by timeout checker", id="fe-fetch"),
        pytest.param(
            "fetchall",
            "(127.0.0.1)[TIMEOUT]FragmentMgr cancel worker going to cancel timeout instance ",
            id="be-fetch",
        ),
    ],
)
def test_server_timeout_is_typed_and_retains_driver_error(query, phase, message):
    connector, pool, conn, _, result_cursor = query
    cause = DatabaseError(
        f"errCode = 2, detailMessage = {message}",
        errno=1105,
        sqlstate="HY000",
    )
    getattr(result_cursor, phase).side_effect = cause

    with pytest.raises(QueryTimeoutError) as caught:
        connector.execute_query("SELECT 7", timeout_seconds=1)

    assert isinstance(caught.value, QueryExecutionError)
    assert caught.value.__cause__ is cause
    assert caught.value.sql == ""
    pool.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
    pool.return_connection.assert_not_called()
    event = pool.fire_event.call_args.args[0]
    assert event.success is False
    assert event.error_type == "QueryTimeoutError"


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(ReadTimeoutError("query timeout", errno=3024), id="socket-read"),
        pytest.param(DatabaseError("unknown column 'query timeout'", errno=1105), id="generic-server"),
        pytest.param(
            DatabaseError(
                "errCode = 2, detailMessage = (127.0.0.1)[TIMEOUT]connect to broker timeout",
                errno=1105,
            ),
            id="other-backend-timeout",
        ),
    ],
)
def test_other_query_errors_keep_driver_type(query, failure):
    connector, pool, conn, _, result_cursor = query
    result_cursor.execute.side_effect = failure
    with pytest.raises(type(failure)) as caught:
        connector.execute_query("SELECT 7", timeout_seconds=1)
    assert caught.value is failure
    pool.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_timeout_setting_failure_discards_without_executing_query(query):
    connector, pool, conn, setting_cursor, result_cursor = query
    failure = DatabaseError("permission denied")
    setting_cursor.execute.side_effect = failure
    with pytest.raises(DatabaseError) as caught:
        connector.execute_query("SELECT 7", timeout_seconds=2)
    assert caught.value is failure
    result_cursor.execute.assert_not_called()
    pool.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_pool_wait_timeout_is_preserved(query):
    connector, pool, _, setting_cursor, _ = query
    failure = ConnectionPoolExhaustedError("doris", 1, 0.5)
    pool.get_connection.side_effect = failure
    with pytest.raises(ConnectionPoolExhaustedError) as caught:
        connector.execute_query("SELECT 7", timeout_seconds=1)
    assert caught.value is failure
    setting_cursor.execute.assert_not_called()
    pool.discard_connection.assert_not_called()
