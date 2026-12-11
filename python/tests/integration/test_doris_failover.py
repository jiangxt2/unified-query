"""Doris failover contracts using the existing session fixtures."""

import socket
import uuid
from contextlib import closing
from dataclasses import asdict

import mysql.connector
import pytest

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools
from unified_query.metadata import ResolverConfig
from unified_query.metadata_factory import new_resolver

pytestmark = pytest.mark.integration


@pytest.fixture
def unavailable_address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        yield f"127.0.0.1:{sock.getsockname()[1]}"


@pytest.fixture
def connector(doris_endpoint):
    with ConnectionPools(min_size=0, max_size=1) as pools:
        def create(**values):
            return DorisConnector(DorisConfig(**(asdict(doris_endpoint) | values)), pools)
        yield create


def test_failover_reads_writes_metadata_and_does_not_replay(
    doris_conn, doris_endpoint, unavailable_address, connector, monkeypatch
):
    host = f"{unavailable_address},{doris_endpoint.host}"
    client = connector(host=host)
    table = f"uq_py_failover_{uuid.uuid4().hex[:12]}"
    doris_conn.create_table("test", table, [{"name": "id", "type": "Int"}], order_by="id")
    try:
        client.execute_update(f"INSERT INTO test.{table} VALUES (7)")
        assert client.query_first(f"SELECT id FROM test.{table}")["id"] == 7
        config = ResolverConfig.from_mapping({
            "mode": "DIRECT_ONLY", "direct": {"engine": "doris", **asdict(doris_endpoint), "host": host}
        })
        with closing(new_resolver(config)) as resolver:
            assert resolver.load_table("doris", "test", table).data.name == table
        borrow = client.get_connection
        killed = False

        def borrow_and_kill_once():
            nonlocal killed
            connection = borrow()
            if not killed:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT CONNECTION_ID()")
                    connection_id, = cursor.fetchone()
                doris_conn.execute_update(f"KILL CONNECTION {int(connection_id)}")
                killed = True
            return connection

        with monkeypatch.context() as fault:
            fault.setattr(client, "get_connection", borrow_and_kill_once)
            with pytest.raises((mysql.connector.Error, RuntimeError)):
                client.execute_update(f"INSERT INTO test.{table} VALUES (11)")
        assert killed
        assert doris_conn.query_first(f"SELECT COUNT(*) AS n FROM test.{table}")["n"] == 1
    finally:
        doris_conn.execute_update(f"DROP TABLE IF EXISTS test.{table}")


@pytest.mark.parametrize(("field", "value", "errno"), [
    ("host", None, 2003), ("username", "uq_missing_failover_user", 1045),
    ("database", "uq_missing_failover_database", 1049),
])
def test_connection_errors_are_not_masked(doris_endpoint, unavailable_address, connector, field, value, errno):
    values = {"host": f"{doris_endpoint.host},{unavailable_address}"}
    values[field] = value if value is not None else f"{unavailable_address},{unavailable_address}"
    with pytest.raises(mysql.connector.Error) as failure:
        connector(**values).query_first("SELECT 1")
    assert failure.value.errno == errno
