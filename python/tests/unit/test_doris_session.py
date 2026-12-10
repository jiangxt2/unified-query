from unittest.mock import Mock

import pytest

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType


@pytest.fixture
def connector():
    pools = Mock(spec=ConnectionPools)
    return DorisConnector(DorisConfig(), pools)


def _cursor(*, columns=None, rowcount=-1):
    cursor = Mock()
    cursor.description = [(column,) for column in columns] if columns is not None else None
    cursor.rowcount = rowcount
    cursor.nextset.return_value = None
    return cursor


def test_session_borrows_once_for_commands_and_empty_queries(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    command = _cursor(rowcount=0)
    query = _cursor(columns=["id"])
    query.fetchall.return_value = []
    conn.cursor.side_effect = [command, query]

    with connector.session() as session:
        result = session.execute("SET time_zone = %s", params=("+08:00",))
        assert result.rows is None
        assert result.columns == []
        assert result.affected_rows == 0
        result = session.execute("SELECT id FROM events WHERE 1 = 0")
        assert result.rows == []
        assert result.columns == ["id"]
        assert result.affected_rows is None
        pools.discard_connection.assert_not_called()

    pools.get_connection.assert_called_once_with(EngineType.DORIS, connector.config)
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
    pools.return_connection.assert_not_called()
    command.execute.assert_called_once_with("SET time_zone = %s", ("+08:00",))
    command.fetchall.assert_not_called()
    command.close.assert_called_once()
    query.close.assert_called_once()
    conn.commit.assert_not_called()


@pytest.mark.parametrize(
    ("method", "invalid_params"),
    [
        pytest.param("execute", {"id": 42}, id="mapping"),
        pytest.param("query_iterator", "a", id="text"),
        pytest.param("execute", b"a", id="bytes"),
        pytest.param("execute", bytearray(b"a"), id="bytearray"),
        pytest.param("execute", memoryview(b"a"), id="memoryview"),
        pytest.param("execute", {42}, id="unordered-values"),
    ],
)
def test_invalid_params_are_rejected_before_execution_without_closing_session(connector, method, invalid_params):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor(columns=["id"])
    cursor.fetchall.return_value = [{"id": 42}]
    conn.cursor.return_value = cursor
    sql = "SELECT %s AS id"

    with connector.session() as session:
        with pytest.raises(TypeError, match="sequence of positional values"):
            getattr(session, method)(sql, params=invalid_params)
        conn.cursor.assert_not_called()
        pools.discard_connection.assert_not_called()

        assert session.execute(sql, params=[42]).rows == [{"id": 42}]
        cursor.execute.assert_called_once_with(sql, (42,))


def test_session_blocks_new_statements_until_stream_exhaustion(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor(columns=["id"])
    cursor.fetchone.side_effect = [{"id": 1}, {"id": 2}, None]
    conn.cursor.side_effect = [cursor, _cursor()]

    with connector.session() as session:
        with session.query_iterator("SELECT id FROM events") as result:
            assert next(result) == {"id": 1}
            with pytest.raises(RuntimeError, match="Exhaust the active Doris result"):
                session.execute("USE another_db")
            conn.cursor.assert_called_once_with(dictionary=True, buffered=False)
            assert list(result) == [{"id": 2}]
        cursor.close.assert_called_once()
        assert session.execute("USE another_db").rows is None
        pools.discard_connection.assert_not_called()

    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_abandoning_a_stream_closes_the_session_once(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor(columns=["id"])
    cursor.fetchone.return_value = {"id": 1}
    conn.cursor.return_value = cursor

    with connector.session() as session:
        with session.query_iterator("SELECT id FROM events") as result:
            assert next(result) == {"id": 1}
        result.close()
        assert list(result) == []
        with pytest.raises(RuntimeError, match="Doris session is closed"):
            session.execute("SELECT 1")
        pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)

    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
    cursor.fetchone.assert_called_once()
    cursor.fetchall.assert_not_called()
    cursor.nextset.assert_not_called()
    cursor.close.assert_not_called()


def test_session_exit_invalidates_unfinished_results_on_user_error(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    conn.cursor.return_value = _cursor(columns=["id"])

    with pytest.raises(ValueError, match="user failure"):
        with connector.session() as session:
            result = session.query_iterator("SELECT id FROM events")
            raise ValueError("user failure")

    assert list(result) == []
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


@pytest.mark.parametrize("driver_method", ["execute", "fetchone"])
def test_driver_error_discard_preserves_exception(connector, driver_method):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor(columns=["id"])
    conn.cursor.return_value = cursor
    failure = OSError("connection lost")
    getattr(cursor, driver_method).side_effect = failure

    with connector.session() as session:
        with pytest.raises(OSError) as raised:
            next(session.query_iterator("SELECT id FROM events"))
        assert raised.value is failure
        with pytest.raises(RuntimeError, match="Doris session is closed"):
            session.execute("SELECT 1")

    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_unexpected_additional_result_invalidates_session(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor()
    cursor.nextset.return_value = True
    conn.cursor.return_value = cursor

    with connector.session() as session:
        with pytest.raises(RuntimeError, match="must produce at most one result"):
            session.execute("SELECT 1; SELECT 2")
        with pytest.raises(RuntimeError, match="Doris session is closed"):
            session.execute("SELECT 1")

    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
