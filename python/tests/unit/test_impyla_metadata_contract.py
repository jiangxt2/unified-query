from __future__ import annotations

import inspect
from types import SimpleNamespace

from impala import hiveserver2
from impala._thrift_gen.TCLIService.ttypes import (
    TGetColumnsReq,
    TGetColumnsResp,
    TGetSchemasReq,
    TGetSchemasResp,
    TGetTablesReq,
    TGetTablesResp,
    TOperationHandle,
    TProtocolVersion,
    TStatus,
    TStatusCode,
)
from thrift.Thrift import TApplicationException

from unified_query_api.metadata.hs2 import HiveServer2MetadataProvider


def test_impyla_024_cursor_routes_schema_and_table_calls_to_structured_operations():
    database_source = inspect.getsource(hiveserver2.HiveServer2Cursor.get_databases)
    tables_source = inspect.getsource(hiveserver2.HiveServer2Cursor.get_tables)
    assert "self.session.get_databases()" in database_source
    assert "self.session.get_tables(database_name)" in tables_source
    assert "execute(" not in database_source
    assert "execute(" not in tables_source


def test_impyla_024_session_builds_tcli_metadata_requests_with_full_getcolumns():
    captured = []
    service = type("Service", (), {"client": object()})()
    session = hiveserver2.HS2Session(
        service,
        handle="session-handle",
        config={},
        hs2_protocol_version=TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
    )
    session._operation = lambda kind, request, safe_to_retry: captured.append((kind, request, safe_to_retry)) or request

    assert isinstance(session.get_databases("db.*"), TGetSchemasReq)
    assert isinstance(session.get_tables("db", "table.*"), TGetTablesReq)
    request = session.get_table_schema("items", "db")
    assert isinstance(request, TGetColumnsReq)
    assert request.schemaName == "db"
    assert request.tableName == "items"
    assert request.columnName == ".*"
    assert [value[0] for value in captured] == ["GetSchemas", "GetTables", "GetColumns"]
    assert all(value[2] is True for value in captured)


def test_impyla_024_high_level_table_schema_trims_fields_so_provider_must_use_operation_rows():
    source = inspect.getsource(hiveserver2.HiveServer2Cursor.get_table_schema)
    assert "return [(r[3], r[5]) for r in results]" in source
    assert "self.session.get_table_schema" in source


def test_impyla_024_minimal_getcolumns_adapter_retains_status_and_full_operation():
    service = type("Service", (), {"client": object()})()
    session = hiveserver2.HS2Session(
        service,
        handle="session-handle",
        config={},
        hs2_protocol_version=TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
    )
    operation_handle = TOperationHandle()
    captured = []
    session._execute = lambda kind, request, safe_to_retry: (
        captured.append((kind, request, safe_to_retry))
        or TGetColumnsResp(
            status=TStatus(statusCode=TStatusCode.SUCCESS_STATUS),
            operationHandle=operation_handle,
        )
    )
    operation = object()
    session._get_operation = lambda handle: operation if handle is operation_handle else None

    result = HiveServer2MetadataProvider._get_columns_operation(session, "db_one", "items_2026")

    assert result is operation
    assert captured[0][0] == "GetColumns" and captured[0][2] is True
    request = captured[0][1]
    assert isinstance(request, TGetColumnsReq)
    assert request.schemaName == r"db\_one"
    assert request.tableName == r"items\_2026"
    assert request.columnName == "%"


def test_provider_uses_structured_status_preserving_adapters_for_all_metadata_operations():
    service = type("Service", (), {"client": object()})()
    session = hiveserver2.HS2Session(
        service,
        handle="session-handle",
        config={},
        hs2_protocol_version=TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
    )
    operation_handle = TOperationHandle()
    captured = []

    def execute(kind, request, safe_to_retry):
        captured.append((kind, request, safe_to_retry))
        response_type = {
            "GetSchemas": TGetSchemasResp,
            "GetTables": TGetTablesResp,
        }[kind]
        return response_type(
            status=TStatus(statusCode=TStatusCode.SUCCESS_STATUS),
            operationHandle=operation_handle,
        )

    session._execute = execute
    session._get_operation = lambda handle: handle

    assert HiveServer2MetadataProvider._get_schemas_operation(session, "db_one") is operation_handle
    assert HiveServer2MetadataProvider._get_tables_operation(session, "db_one", "items") is operation_handle
    assert [call[0] for call in captured] == ["GetSchemas", "GetTables"]
    assert all(call[2] is True for call in captured)
    assert captured[0][1].schemaName == r"db\_one"
    assert captured[1][1].schemaName == r"db\_one"


def test_provider_opens_session_without_dropping_tstatus():
    captured = []
    handle = object()
    service = SimpleNamespace(client=object(), retries=2)

    def execute(kind, request, safe_to_retry):
        captured.append((kind, request, safe_to_retry))
        return SimpleNamespace(
            status=TStatus(statusCode=TStatusCode.SUCCESS_STATUS),
            sessionHandle=handle,
            configuration={"server": "value"},
            serverProtocolVersion=TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
        )

    service._execute = execute
    session = HiveServer2MetadataProvider._open_session(service, "hive-user", {"use:database": "default"})
    assert isinstance(session, hiveserver2.HS2Session)
    assert session.handle is handle
    assert captured[0][0] == "OpenSession" and captured[0][2] is True
    assert captured[0][1].username == "hive-user"


def test_impyla_operation_fetch_batch_and_close_fallback_contract():
    session = SimpleNamespace(
        client=object(),
        hs2_protocol_version=TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
    )
    handle = TOperationHandle(hasResultSet=True)
    operation = hiveserver2.Operation(session, handle)
    calls = []

    def rpc(name, request, safe_to_retry):
        calls.append((name, safe_to_retry))
        if name == "FetchResults":
            return SimpleNamespace(results=None, hasMoreRows=True)
        if name == "CloseImpalaOperation":
            raise TApplicationException(TApplicationException.UNKNOWN_METHOD, "unsupported")
        return SimpleNamespace(status=TStatus(statusCode=TStatusCode.SUCCESS_STATUS))

    operation._rpc = rpc
    batch = operation.fetch(schema=[])
    assert list(batch) == []
    assert batch.expect_more_rows is True
    operation.close()
    assert calls == [
        ("FetchResults", False),
        ("CloseImpalaOperation", False),
        ("CloseOperation", False),
    ]
