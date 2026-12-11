from unittest.mock import Mock, PropertyMock, call, patch

import pytest
from mysql.connector.errors import DatabaseError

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


def test_transaction_sends_begin_and_commit_on_the_session_connection(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor()
    conn.cursor.return_value = cursor
    insert_sql = "INSERT INTO events VALUES (%s)"

    with connector.session() as session:
        with session.transaction():
            with pytest.raises(RuntimeError, match="cannot be nested"):
                with session.transaction():
                    pytest.fail("nested transaction entered")
            session.execute(insert_sql, params=(42,))
        with session.transaction():
            pass
        pools.discard_connection.assert_not_called()

    assert cursor.execute.call_args_list == [
        call("BEGIN", None),
        call(insert_sql, (42,)),
        call("COMMIT", None),
        call("BEGIN", None),
        call("COMMIT", None),
    ]
    conn.start_transaction.assert_not_called()
    pools.get_connection.assert_called_once()


def test_transaction_rolls_back_on_application_error(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor()
    conn.cursor.return_value = cursor
    error = ValueError("application error")

    with connector.session() as session:
        with pytest.raises(ValueError) as raised:
            with session.transaction():
                raise error
        assert raised.value is error
        pools.discard_connection.assert_not_called()

    assert cursor.execute.call_args_list == [call("BEGIN", None), call("ROLLBACK", None)]


def test_transaction_rollback_failure_preserves_application_error(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor()
    conn.cursor.return_value = cursor
    cursor.execute.side_effect = [None, OSError("rollback connection lost")]
    error = ValueError("application error")

    with connector.session() as session:
        with pytest.raises(ValueError) as raised:
            with session.transaction():
                raise error
        assert raised.value is error
        assert error.__notes__ == ["Doris transaction rollback failed"]

    assert cursor.execute.call_args_list == [call("BEGIN", None), call("ROLLBACK", None)]
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_transaction_begin_failure_does_not_enter_block(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor()
    conn.cursor.return_value = cursor
    failure = OSError("begin connection lost")
    cursor.execute.side_effect = failure

    with connector.session() as session:
        with pytest.raises(OSError) as raised:
            with session.transaction():
                pytest.fail("transaction block entered after failed BEGIN")
        assert raised.value is failure

    cursor.execute.assert_called_once_with("BEGIN", None)
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_transaction_sql_mode_failure_prevents_begin(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    failure = OSError("failed to read SQL mode")

    with patch.object(type(conn), "sql_mode", new_callable=PropertyMock, create=True) as sql_mode:
        sql_mode.side_effect = failure
        with connector.session() as session, pytest.raises(OSError) as raised:
            with session.transaction():
                pytest.fail("transaction block entered before SQL mode read")
        assert raised.value is failure

    conn.cursor.assert_not_called()
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_transaction_preserves_statement_error_after_connection_discard(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor()
    conn.cursor.return_value = cursor
    failure = OSError("statement connection lost")
    cursor.execute.side_effect = [None, failure]
    insert_sql = "INSERT INTO events VALUES (42)"

    with connector.session() as session:
        with pytest.raises(OSError) as raised:
            with session.transaction():
                session.execute(insert_sql)
        assert raised.value is failure

    assert cursor.execute.call_args_list == [call("BEGIN", None), call(insert_sql, None)]
    pools.get_connection.assert_called_once()
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_transaction_does_not_commit_after_caught_statement_error(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor()
    conn.cursor.return_value = cursor
    cursor.execute.side_effect = [None, OSError("statement connection lost")]
    insert_sql = "INSERT INTO events VALUES (42)"

    with connector.session() as session:
        with pytest.raises(RuntimeError, match="Cannot commit a Doris transaction"):
            with session.transaction():
                with pytest.raises(OSError, match="statement connection lost"):
                    session.execute(insert_sql)

    assert cursor.execute.call_args_list == [call("BEGIN", None), call(insert_sql, None)]
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


def test_transaction_discards_session_with_unfinished_result(connector):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    begin = _cursor()
    query = _cursor(columns=["id"])
    conn.cursor.side_effect = [begin, query]

    with connector.session() as session:
        with pytest.raises(RuntimeError, match="Cannot commit a Doris transaction"):
            with session.transaction():
                session.query_iterator("SELECT id FROM events")

    begin.execute.assert_called_once_with("BEGIN", None)
    query.execute.assert_called_once_with("SELECT id FROM events", None)
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(OSError("commit reply lost"), id="reply-lost"),
        pytest.param(
            DatabaseError("transaction commit successfully, BUT data will be visible later."),
            id="publication-delayed",
        ),
    ],
)
def test_transaction_reports_unconfirmed_commit_without_retry(connector, failure):
    pools = connector.pool_manager
    conn = pools.get_connection.return_value
    cursor = _cursor()
    conn.cursor.return_value = cursor
    cursor.execute.side_effect = [None, failure]

    with connector.session() as session:
        with pytest.raises(RuntimeError, match="COMMIT outcome could not be confirmed") as raised:
            with session.transaction():
                pass
        assert raised.value.__cause__ is failure

    assert cursor.execute.call_args_list == [call("BEGIN", None), call("COMMIT", None)]
    pools.get_connection.assert_called_once()
    pools.discard_connection.assert_called_once_with(EngineType.DORIS, conn)
