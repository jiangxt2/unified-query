from __future__ import annotations

import json
import socket
from dataclasses import asdict
from types import SimpleNamespace

import pytest
from impala._thrift_gen.TCLIService.ttypes import TProtocolVersion, TStatusCode
from impala.error import HttpError
from thrift.Thrift import TApplicationException
from thrift.transport.TTransport import TTransportException

from unified_query_api.core.exceptions import ConnectionPoolExhaustedError, PoolClosedError
from unified_query_api.metadata import ErrorClass, HiveServer2MetadataProvider, MetadataProviderError, MetadataSource


class FakeBatch(list):
    def __init__(self, rows, expect_more_rows):
        super().__init__(rows)
        self.expect_more_rows = expect_more_rows


class FakeOperation:
    def __init__(
        self,
        schema,
        batches,
        *,
        states=None,
        error_message="",
        sql_state="",
        info_messages=(),
        cancel_error=None,
    ):
        self.schema = schema
        self.batches = list(batches)
        self.states = list(states or ["FINISHED_STATE"])
        self.error_message = error_message
        self.sql_state = sql_state
        self.info_messages = tuple(info_messages)
        self.cancel_error = cancel_error
        self.closed = 0
        self.cancelled = 0
        self.fetch_sizes = []

    def get_status(self):
        return self.states.pop(0) if len(self.states) > 1 else self.states[0]

    def get_state(self):
        return SimpleNamespace(
            errorMessage=self.error_message,
            sqlState=self.sql_state,
            status=SimpleNamespace(infoMessages=self.info_messages),
        )

    def get_result_schema(self):
        return [(label, "STRING", None, None, None, None, None) for label in self.schema]

    def fetch(self, schema, max_rows):
        self.fetch_sizes.append(max_rows)
        value = self.batches.pop(0) if self.batches else FakeBatch([], False)
        if isinstance(value, Exception):
            raise value
        return value

    def cancel(self):
        self.cancelled += 1
        if self.cancel_error is not None:
            raise self.cancel_error

    def close(self):
        self.closed += 1


class FakeSession:
    def __init__(self, operations, *, rpc_statuses=None):
        self.handle = "session-handle"
        self.operations = list(operations)
        self.rpc_statuses = dict(rpc_statuses or {})
        self.calls = []
        self.closed = 0

    def _next(self, name, *args):
        self.calls.append((name, args))
        return self.operations.pop(0)

    def get_databases(self, schema):
        return self._next("GetSchemas", schema)

    def get_tables(self, database, table_like):
        return self._next("GetTables", database, table_like)

    def get_table_schema(self, table, database):
        return self._next("GetColumns", database, table)

    def _execute(self, name, request, safe_to_retry):
        assert safe_to_retry is True
        if name == "GetSchemas":
            arguments = (request.schemaName,)
        elif name == "GetTables":
            arguments = (request.schemaName, request.tableName)
        else:
            assert name == "GetColumns"
            arguments = (request.schemaName, request.tableName, request.columnName)
        value = self._next(name, *arguments)
        return SimpleNamespace(
            status=self.rpc_statuses.get(
                name,
                SimpleNamespace(
                    statusCode=TStatusCode.SUCCESS_STATUS,
                    errorMessage="",
                    sqlState="",
                ),
            ),
            operationHandle=value,
        )

    @staticmethod
    def _get_operation(handle):
        return handle

    def close(self):
        self.closed += 1


class FakeService:
    def __init__(self, sessions=None, open_error=None, open_status=None):
        self.sessions = list(sessions or [])
        self.all_sessions = list(self.sessions)
        self.open_error = open_error
        self.open_status = open_status
        self.users = []
        self.configurations = []
        self.retries = 3

    def _execute(self, name, request, safe_to_retry):
        assert name == "OpenSession" and safe_to_retry is True
        self.users.append(request.username)
        self.configurations.append(request.configuration)
        if self.open_error:
            raise self.open_error
        return SimpleNamespace(
            status=self.open_status or SimpleNamespace(statusCode=TStatusCode.SUCCESS_STATUS),
            sessionHandle="session-handle",
            configuration=request.configuration,
            serverProtocolVersion=TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
        )


class FakeConnector:
    def __init__(self, sessions=None, *, open_error=None, open_status=None, fetch_size=2, query_timeout=0):
        self.service = FakeService(sessions, open_error, open_status)
        self.connection = SimpleNamespace(service=self.service)
        self.config = SimpleNamespace(
            username="hive-user",
            database="default",
            fetch_size=fetch_size,
            query_timeout=query_timeout,
        )
        self.borrowed = 0
        self.returned = 0
        self.discarded = 0

    def get_connection(self):
        self.borrowed += 1
        return self.connection

    def return_connection(self, connection):
        assert connection is self.connection
        self.returned += 1

    def discard_connection(self, connection):
        assert connection is self.connection
        self.discarded += 1


@pytest.fixture(autouse=True)
def use_fake_impyla_sessions(monkeypatch):
    def session_factory(service, handle, config, protocol, retries=3):
        assert handle == "session-handle"
        assert protocol == TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6
        assert retries == service.retries
        return service.sessions.pop(0)

    monkeypatch.setattr("impala.hiveserver2.HS2Session", session_factory)


SCHEMA_SCHEMA = ["table_cat", "table_schem"]
TABLE_SCHEMA = ["table_cat", "table_schem", "table_name", "table_type", "remarks"]
COLUMN_SCHEMA = [
    "table_cat",
    "table_schem",
    "table_name",
    "column_name",
    "type_name",
    "nullable",
    "ordinal_position",
    "remarks",
    "column_def",
]


def operation(schema, rows, *, multi_batch=False):
    if multi_batch:
        batches = [FakeBatch(rows[:1], True), FakeBatch(rows[1:], False)]
    else:
        batches = [FakeBatch(rows, False)]
    return FakeOperation(schema, batches)


def load_connector(column_rows=None):
    column_rows = column_rows or [
        (None, "db_one", "items_2026", "id", "int", 0, 1, "identifier", None),
        (None, "db_one", "items_2026", "payload", "array<string>", 1, 2, None, None),
        (None, "db_one", "items_2026", "region", "string", 2, 3, "partition", None),
    ]
    return FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db_one")])]),
            FakeSession([operation(TABLE_SCHEMA, [(None, "db_one", "items_2026", "MANAGED_TABLE", "items table")])]),
            FakeSession([operation(COLUMN_SCHEMA, column_rows, multi_batch=True)]),
        ]
    )


def test_maps_structured_hs2_metadata_and_preserves_unknown_nullable_json():
    connector = load_connector()
    provider = HiveServer2MetadataProvider("hive_catalog", connector)

    assert provider.source == MetadataSource.JDBC
    assert provider.list_catalogs()[0] == provider.list_catalogs()[0].__class__(
        "hive_catalog",
        "RELATIONAL",
        "hive",
        {"engine": "hive", "database": "default", "metadataTransport": "hiveserver2"},
    )
    assert provider.get_catalog_properties("hive_catalog") == {
        "engine": "hive",
        "database": "default",
        "metadataTransport": "hiveserver2",
    }
    table = provider.load_table("hive_catalog", "db_one", "items_2026")
    assert table.table_type == "MANAGED_TABLE"
    assert table.comment == "items table"
    assert [column.name for column in table.columns] == ["id", "payload", "region"]
    assert [column.data_type for column in table.columns] == ["int", "array<string>", "string"]
    assert [column.nullable for column in table.columns] == [False, True, True]
    assert table.columns[-1].properties == {"hiveNullable": "unknown"}
    assert table.columns[1].comment == ""
    assert all(column.default_value is None for column in table.columns)
    assert table.partition_keys == () and table.partitions == ()
    encoded = json.loads(json.dumps(asdict(table.columns[-1])))
    assert encoded["nullable"] is True
    assert encoded["properties"]["hiveNullable"] == "unknown"
    assert connector.borrowed == connector.returned == 3
    assert connector.discarded == 0
    assert all(value == {"use:database": "default"} for value in connector.service.configurations)
    assert connector.service.all_sessions[1].calls[0] == (
        "GetTables",
        ("db\\_one", "items\\_2026"),
    )
    assert connector.service.all_sessions[2].calls[0] == (
        "GetColumns",
        ("db\\_one", "items\\_2026", "%"),
    )


def test_schema_table_privileges_patterns_and_multi_batch_fetch():
    schemas = operation(
        SCHEMA_SCHEMA,
        [(None, "default"), (None, "db_one"), (None, "sys"), (None, "information_schema")],
        multi_batch=True,
    )
    tables = operation(
        TABLE_SCHEMA,
        [
            (None, "db_one", "base", "MANAGED_TABLE", None),
            (None, "db_one", "view_one", "VIEW", "view comment"),
            (None, "dbXone", "outside", "MANAGED_TABLE", None),
        ],
        multi_batch=True,
    )
    connector = FakeConnector(
        [
            FakeSession([schemas]),
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db_one")])]),
            FakeSession([tables]),
            FakeSession(
                [
                    operation(
                        SCHEMA_SCHEMA,
                        [(None, "default"), (None, "db_one"), (None, "sys"), (None, "information_schema")],
                    )
                ]
            ),
        ]
    )
    provider = HiveServer2MetadataProvider("catalog", connector)

    assert [schema.name for schema in provider.list_schemas("catalog")] == [
        "db_one",
        "default",
        "information_schema",
        "sys",
    ]
    listed = provider.list_tables("catalog", "db_one")
    assert [(table.name, table.table_type) for table in listed] == [
        ("base", "MANAGED_TABLE"),
        ("view_one", "VIEW"),
    ]
    privileges = provider.list_database_privileges("catalog")
    assert [value.name for value in privileges] == ["db_one", "default"]
    assert all(
        value is None
        for privilege in privileges
        for value in (
            privilege.can_select,
            privilege.can_insert,
            privilege.can_update,
            privilege.can_delete,
            privilege.can_create_table,
            privilege.can_create_distributed_table,
        )
    )
    assert schemas.fetch_sizes == [2, 2, 2]
    assert tables.fetch_sizes == [2, 2, 2]


def test_nonempty_batch_does_not_trust_hive_313_has_more_rows_false():
    tables = FakeOperation(
        TABLE_SCHEMA,
        [
            FakeBatch([(None, "db_one", "base", "MANAGED_TABLE", None)], False),
            FakeBatch([(None, "db_one", "view_one", "VIEW", None)], False),
            FakeBatch([], False),
        ],
    )
    connector = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db_one")])]),
            FakeSession([tables]),
        ],
        fetch_size=1,
    )

    listed = HiveServer2MetadataProvider("catalog", connector).list_tables("catalog", "db_one")

    assert [table.name for table in listed] == ["base", "view_one"]
    assert tables.fetch_sizes == [1, 1, 1]


@pytest.mark.parametrize(
    "columns,rows",
    [
        ([column for column in TABLE_SCHEMA if column != "table_type"], [(None, "db_one", "items", None)]),
        (TABLE_SCHEMA, [(None, "db_one", "items", None, None)]),
    ],
)
def test_missing_or_null_table_type_is_mapping(columns, rows):
    connector = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db_one")])]),
            FakeSession([operation(columns, rows)]),
        ]
    )
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).load_table("catalog", "db_one", "items")
    assert captured.value.error_class == ErrorClass.MAPPING


@pytest.mark.parametrize("nullable", [7, "invalid"])
def test_invalid_nullable_is_mapping(nullable):
    row = (None, "db_one", "items_2026", "id", "int", nullable, 1, None, None)
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", load_connector([row])).load_table("catalog", "db_one", "items_2026")
    assert captured.value.error_class == ErrorClass.MAPPING


def test_sql_null_nullable_is_preserved_as_unknown():
    row = (None, "db_one", "items_2026", "id", "int", None, 1, None, None)
    column = (
        HiveServer2MetadataProvider("catalog", load_connector([row]))
        .load_table("catalog", "db_one", "items_2026")
        .columns[0]
    )
    assert column.nullable is True
    assert column.properties == {"hiveNullable": "unknown"}


def test_hive_313_decimal_qualifiers_restore_precision_and_scale():
    schema = COLUMN_SCHEMA + ["column_size", "decimal_digits"]
    row = (None, "db_one", "items_2026", "amount", "DECIMAL", 1, 1, None, None, 18, 2)
    connector = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db_one")])]),
            FakeSession([operation(TABLE_SCHEMA, [(None, "db_one", "items_2026", "MANAGED_TABLE", None)])]),
            FakeSession([operation(schema, [row])]),
        ]
    )
    column = HiveServer2MetadataProvider("catalog", connector).load_table("catalog", "db_one", "items_2026").columns[0]
    assert column.data_type == "DECIMAL(18,2)"


def test_duplicate_ordinal_is_mapping_and_resources_are_closed():
    rows = [
        (None, "db_one", "items_2026", "id", "int", 0, 1, None, None),
        (None, "db_one", "items_2026", "name", "string", 1, 1, None, None),
    ]
    connector = load_connector(rows)
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).load_table("catalog", "db_one", "items_2026")
    assert captured.value.error_class == ErrorClass.MAPPING
    assert connector.returned == 3


def test_invalid_identifier_and_missing_objects_are_not_found_or_invalid_request():
    provider = HiveServer2MetadataProvider("catalog", FakeConnector([]))
    with pytest.raises(MetadataProviderError) as captured:
        provider.load_table("catalog", "db", "items%")
    assert captured.value.error_class == ErrorClass.INVALID_REQUEST

    missing_schema = FakeConnector([FakeSession([operation(SCHEMA_SCHEMA, [])])])
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", missing_schema).list_tables("catalog", "missing")
    assert captured.value.error_class == ErrorClass.NOT_FOUND

    missing_table = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db")])]),
            FakeSession([operation(TABLE_SCHEMA, [])]),
        ]
    )
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", missing_table).load_table("catalog", "db", "missing")
    assert captured.value.error_class == ErrorClass.NOT_FOUND


def test_duplicate_exact_table_rows_are_mapping():
    connector = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db")])]),
            FakeSession(
                [
                    operation(
                        TABLE_SCHEMA,
                        [
                            (None, "db", "items", "MANAGED_TABLE", None),
                            (None, "db", "items", "MANAGED_TABLE", None),
                        ],
                    )
                ]
            ),
        ]
    )
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).load_table("catalog", "db", "items")
    assert captured.value.error_class == ErrorClass.MAPPING


def test_get_columns_generic_42000_status_stays_fail_closed_unknown():
    denied = FakeOperation(
        COLUMN_SCHEMA,
        [],
        states=["ERROR_STATE"],
        error_message="generic Hive error",
        sql_state="42000",
    )
    connector = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db")])]),
            FakeSession([operation(TABLE_SCHEMA, [(None, "db", "items", "MANAGED_TABLE", None)])]),
            FakeSession([denied]),
        ]
    )
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).load_table("catalog", "db", "items")
    assert captured.value.error_class == ErrorClass.UNKNOWN
    assert captured.value.error_class.allows_fallback is False
    assert connector.returned == 3 and connector.discarded == 0
    assert denied.closed == 1


def test_hive_313_remote_access_control_status_is_permission_without_sqlstate():
    denied = FakeOperation(
        COLUMN_SCHEMA,
        [],
        states=["ERROR_STATE"],
        error_message="server denied metadata",
        info_messages=(
            "*org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAccessControlException:"
            "server denied metadata:1:0",
        ),
    )
    connector = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db")])]),
            FakeSession([operation(TABLE_SCHEMA, [(None, "db", "items", "MANAGED_TABLE", None)])]),
            FakeSession([denied]),
        ]
    )
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).load_table("catalog", "db", "items")
    assert captured.value.error_class == ErrorClass.PERMISSION
    assert captured.value.error_class.allows_fallback is False


@pytest.mark.parametrize(
    ("operation_name", "expected"),
    [("GET_COLUMNS", ErrorClass.PERMISSION), ("GET_TABLES", ErrorClass.UNKNOWN)],
)
def test_hive_42_columns_denial_message_is_classified_narrowly(operation_name, expected):
    denied = FakeOperation(
        COLUMN_SCHEMA,
        [],
        states=["ERROR_STATE"],
        error_message=(
            "org.apache.hive.service.cli.HiveSQLException: Permission denied: "
            "Principal [name=hiveuser, type=USER] does not have following privileges "
            f"for operation {operation_name} [[SELECT] on Object [type=TABLE_OR_VIEW, name=hive.db.items]]"
        ),
        info_messages=("Server-side error; please check HS2 logs.",),
    )
    connector = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db")])]),
            FakeSession([operation(TABLE_SCHEMA, [(None, "db", "items", "MANAGED_TABLE", None)])]),
            FakeSession([denied]),
        ]
    )
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).load_table("catalog", "db", "items")
    assert captured.value.error_class == expected
    assert captured.value.error_class.allows_fallback is False


def test_structured_getschemas_status_preserves_remote_metastore_network_failure():
    status = SimpleNamespace(
        statusCode=TStatusCode.ERROR_STATUS,
        errorMessage="metastore unavailable",
        sqlState="42000",
        infoMessages=("*java.net.ConnectException:Connection refused:1:0",),
    )
    connector = FakeConnector([FakeSession([object()], rpc_statuses={"GetSchemas": status})])
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == ErrorClass.NETWORK
    assert connector.discarded == 1


def test_network_fetch_error_discards_connection_and_closes_operation_and_session():
    failed = FakeOperation(SCHEMA_SCHEMA, [socket.timeout("fetch timed out")])
    session = FakeSession([failed])
    connector = FakeConnector([session])
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == ErrorClass.TIMEOUT
    assert connector.returned == 0 and connector.discarded == 1
    assert failed.closed == 1 and session.closed == 1


def test_unknown_open_session_failure_stays_unknown_and_list_partitions_unavailable():
    connector = FakeConnector(open_error=RuntimeError("login rejected"))
    provider = HiveServer2MetadataProvider("catalog", connector)
    with pytest.raises(MetadataProviderError) as captured:
        provider.list_schemas("catalog")
    assert captured.value.error_class == ErrorClass.UNKNOWN
    assert connector.returned == 1

    with pytest.raises(MetadataProviderError) as captured:
        provider.list_partitions("catalog", "db", "items", 10)
    assert captured.value.error_class == ErrorClass.UNAVAILABLE


def test_operation_timeout_cancels_and_discards_connection(monkeypatch):
    pending = FakeOperation(SCHEMA_SCHEMA, [], states=["RUNNING_STATE"])
    session = FakeSession([pending])
    connector = FakeConnector([session], query_timeout=1)
    times = iter([0.0, 1.0])
    monkeypatch.setattr("unified_query_api.metadata.hs2.time.monotonic", lambda: next(times))

    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == ErrorClass.TIMEOUT
    assert pending.cancelled == 1 and pending.closed == 1 and session.closed == 1
    assert connector.discarded == 1 and connector.returned == 0


def test_operation_timeout_preserves_cancel_failure_as_cause(monkeypatch):
    cancel_error = RuntimeError("cancel RPC failed")
    pending = FakeOperation(
        SCHEMA_SCHEMA,
        [],
        states=["RUNNING_STATE"],
        cancel_error=cancel_error,
    )
    connector = FakeConnector([FakeSession([pending])], query_timeout=1)
    times = iter([0.0, 1.0])
    monkeypatch.setattr("unified_query_api.metadata.hs2.time.monotonic", lambda: next(times))

    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == ErrorClass.TIMEOUT
    assert captured.value.__cause__ is cancel_error
    assert connector.discarded == 1 and connector.returned == 0


def test_operation_timeout_covers_fetch_and_discards_connection(monkeypatch):
    fetching = FakeOperation(SCHEMA_SCHEMA, [FakeBatch([(None, "db")], False)])
    connector = FakeConnector([FakeSession([fetching])], query_timeout=1)
    times = iter([0.0, 0.5, 1.1])
    monkeypatch.setattr("unified_query_api.metadata.hs2.time.monotonic", lambda: next(times))

    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == ErrorClass.TIMEOUT
    assert fetching.cancelled == 1 and fetching.closed == 1
    assert connector.discarded == 1 and connector.returned == 0


def test_invalid_handle_status_is_mapping():
    response = SimpleNamespace(
        status=SimpleNamespace(
            statusCode=TStatusCode.INVALID_HANDLE_STATUS,
            errorMessage="invalid handle",
            sqlState="",
            infoMessages=(),
        )
    )
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider._require_success_status("GetTables", response)
    assert captured.value.error_class == ErrorClass.MAPPING


def test_thrift_transport_errors_use_structural_error_classification():
    connector = FakeConnector(open_error=TTransportException(TTransportException.END_OF_FILE, "closed"))
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == ErrorClass.NETWORK
    assert connector.discarded == 1


def test_open_session_authentication_marker_wins_over_remote_timeout_marker():
    status = SimpleNamespace(
        statusCode=TStatusCode.ERROR_STATUS,
        errorMessage="LDAP login failed after a transport timeout",
        sqlState="08S01",
        infoMessages=(
            "*java.net.SocketTimeoutException:authentication backend timed out:1:0",
            "*javax.security.auth.login.LoginException:invalid credentials:2:0",
        ),
    )
    connector = FakeConnector(open_status=status)

    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == ErrorClass.AUTHENTICATION
    assert captured.value.error_class.allows_fallback is False
    assert connector.returned == 1 and connector.discarded == 0


@pytest.mark.parametrize(
    "error,error_class,discarded",
    [
        (HttpError(429, "busy", b"", {}), ErrorClass.OVERLOADED, 0),
        (HttpError(403, "forbidden", b"", {}), ErrorClass.PERMISSION, 0),
        (HttpError(404, "missing", b"", {}), ErrorClass.NOT_FOUND, 0),
        (
            TTransportException(TTransportException.UNKNOWN, "Peer indicated failure: Error validating the login"),
            ErrorClass.AUTHENTICATION,
            1,
        ),
        (TTransportException(TTransportException.UNKNOWN, "invalid transport frame"), ErrorClass.UNKNOWN, 1),
        (TApplicationException(TApplicationException.PROTOCOL_ERROR, "bad response"), ErrorClass.UNKNOWN, 1),
    ],
)
def test_open_session_classification_preserves_known_classes_and_discards_protocol_failures(
    error, error_class, discarded
):
    connector = FakeConnector(open_error=error)
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == error_class
    assert connector.discarded == discarded
    assert connector.returned == 1 - discarded


@pytest.mark.parametrize(
    "error,error_class",
    [
        (ConnectionPoolExhaustedError("hive", 1, 0.1), ErrorClass.OVERLOADED),
        (PoolClosedError("hive"), ErrorClass.UNAVAILABLE),
    ],
)
def test_pool_failures_have_explicit_fallback_classes(error, error_class):
    connector = FakeConnector([])
    connector.get_connection = lambda: (_ for _ in ()).throw(error)
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", connector).list_schemas("catalog")
    assert captured.value.error_class == error_class


@pytest.mark.parametrize(
    "value",
    [1.7, "1", b"1"],
)
def test_non_integer_ordinal_values_are_mapping(value):
    row = (None, "db_one", "items_2026", "id", "int", 1, value, None, None)
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", load_connector([row])).load_table("catalog", "db_one", "items_2026")
    assert captured.value.error_class == ErrorClass.MAPPING


def test_non_string_names_and_unqualified_decimal_are_mapping():
    non_string_table = FakeConnector(
        [
            FakeSession([operation(SCHEMA_SCHEMA, [(None, "db_one")])]),
            FakeSession([operation(TABLE_SCHEMA, [(None, "db_one", bytearray(b"items"), "MANAGED_TABLE", None)])]),
        ]
    )
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", non_string_table).list_tables("catalog", "db_one")
    assert captured.value.error_class == ErrorClass.MAPPING

    row = (None, "db_one", "items_2026", "amount", "DECIMAL", 1, 1, None, None)
    with pytest.raises(MetadataProviderError) as captured:
        HiveServer2MetadataProvider("catalog", load_connector([row])).load_table("catalog", "db_one", "items_2026")
    assert captured.value.error_class == ErrorClass.MAPPING
