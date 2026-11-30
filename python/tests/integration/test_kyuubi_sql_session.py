"""Real Kyuubi SQL Session integration tests against the pinned Docker image."""

import os
from uuid import uuid4

import pytest

from tests.integration.kyuubi_container import KyuubiDockerEnvironment
from unified_query_api import KyuubiSqlSessionClient

pytestmark = pytest.mark.external_integration


@pytest.fixture(scope="module")
def kyuubi_uri():
    with KyuubiDockerEnvironment() as uri:
        yield uri


def _client(uri: str) -> KyuubiSqlSessionClient:
    return KyuubiSqlSessionClient(
        uri,
        username=os.environ.get("UQ_KYUUBI_USERNAME", ""),
        password=os.environ.get("UQ_KYUUBI_PASSWORD", ""),
        request_timeout_seconds=int(os.environ.get("UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS", "30")),
    )


def _wait_timeout() -> int:
    return int(os.environ.get("UQ_KYUUBI_SQL_IT_WAIT_SECONDS", "300"))


def _completed(client, session, sql):
    result = client.execute_sql(session, sql, sync_wait_timeout_seconds=_wait_timeout())
    if result.kind == "PENDING":
        result = client.get_result(result.handle, sync_wait_timeout_seconds=_wait_timeout())
    return result


def test_real_kyuubi_spark_sql_select_returns_result_and_operation_handle(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    session = client.open_session({"kyuubi.session.engine.type": "SPARK_SQL"})
    try:
        result = _completed(client, session, "SELECT 1 AS value")
        assert result.kind == "COMPLETED"
        assert [column.name for column in result.columns] == ["value"]
        assert result.rows == ((1,),)
        assert result.handle.session == session
    finally:
        client.close_session(session)


def test_real_kyuubi_sql_error_is_terminal_and_retains_operation_handle(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    session = client.open_session({"kyuubi.session.engine.type": "SPARK_SQL"})
    try:
        result = _completed(client, session, "SELECT * FROM __uq_missing_table_for_it__")
        assert result.kind == "FAILED"
        assert result.handle.operation_id
        assert result.status.is_terminal
        assert not result.status.is_successful
        assert result.status.diagnostic
    finally:
        client.close_session(session)


def test_real_kyuubi_ddl_returns_completed_operation(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    session = client.open_session({"kyuubi.session.engine.type": "SPARK_SQL"})
    try:
        view_name = f"uq_sql_session_it_{uuid4().hex}"
        result = _completed(
            client,
            session,
            f"CREATE TEMPORARY VIEW {view_name} AS SELECT 1 AS value",
        )
        assert result.kind == "COMPLETED"
        assert result.status.is_successful
        assert result.handle.operation_id
    finally:
        client.close_session(session)


def test_real_kyuubi_zero_row_select_preserves_schema_without_rows(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    session = client.open_session({"kyuubi.session.engine.type": "SPARK_SQL"})
    try:
        result = _completed(client, session, "SELECT 1 AS value WHERE 1 = 0")
        assert result.kind == "COMPLETED"
        assert [column.name for column in result.columns] == ["value"]
        assert result.rows == ()
    finally:
        client.close_session(session)


def test_real_kyuubi_drop_create_insert_select_runs_sequentially_in_one_session(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    session = client.open_session({"kyuubi.session.engine.type": "SPARK_SQL"})
    table_name = f"uq_sql_session_it_chain_{uuid4().hex}"
    try:
        statements = (
            f"DROP TABLE IF EXISTS {table_name}",
            f"CREATE TABLE {table_name} (id INT, label STRING) USING PARQUET",
            f"INSERT INTO {table_name} VALUES (1, 'first'), (2, 'second')",
        )
        for statement in statements:
            result = _completed(client, session, statement)
            assert result.kind == "COMPLETED"
            assert result.status.is_successful
            client.close_operation(result.handle)

        selected = _completed(
            client,
            session,
            f"SELECT id, label FROM {table_name} ORDER BY id",
        )
        assert selected.kind == "COMPLETED"
        assert [column.name for column in selected.columns] == ["id", "label"]
        assert selected.rows == ((1, "first"), (2, "second"))
        client.close_operation(selected.handle)
    finally:
        try:
            cleanup = _completed(client, session, f"DROP TABLE IF EXISTS {table_name}")
            client.close_operation(cleanup.handle)
        finally:
            client.close_session(session)
