"""HiveServer2 structured metadata provider using the existing Impyla pool."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ..connectors.hive import HiveConnector
from ..core.exceptions import ConnectionPoolExhaustedError, PoolClosedError
from ..core.sql_safe import validate_identifier
from .models import (
    CatalogMetadata,
    ColumnMetadata,
    DatabasePrivilegeMetadata,
    ErrorClass,
    MetadataSource,
    SchemaMetadata,
    TableMetadata,
)
from .provider import (
    MetadataProvider,
    MetadataProviderError,
    classify_error,
    is_system_schema,
    validate_logical_catalog,
)


@dataclass(frozen=True)
class _OperationFailureError(RuntimeError):
    operation: str
    state: str
    message: str = ""
    sql_state: str = ""
    info_messages: tuple[str, ...] = ()

    def __str__(self) -> str:
        return self.message or f"HiveServer2 {self.operation} entered {self.state}"


class HiveServer2MetadataProvider(MetadataProvider):
    """Expose only GetSchemas, GetTables and GetColumns through Impyla."""

    def __init__(self, catalog: str, connector: HiveConnector) -> None:
        validate_logical_catalog(catalog)
        self.catalog = catalog
        self.connector = connector

    @property
    def source(self) -> MetadataSource:
        return MetadataSource.JDBC

    @property
    def engine(self) -> str:
        return "hive"

    def list_catalogs(self) -> list[CatalogMetadata]:
        return [
            CatalogMetadata(
                self.catalog,
                "RELATIONAL",
                "hive",
                {
                    "engine": "hive",
                    "database": self.connector.config.database,
                    "metadataTransport": "hiveserver2",
                },
            )
        ]

    def list_schemas(self, catalog: str, include_system_schemas: bool = True) -> list[SchemaMetadata]:
        self._require_catalog(catalog)
        rows = self._run("GetSchemas", lambda session: self._get_schemas_operation(session, "%"))
        names = {self._required_string(row, "TABLE_SCHEM", "schema name") for row in rows}
        return [
            SchemaMetadata(self.catalog, name)
            for name in sorted(names)
            if include_system_schemas or not is_system_schema(self.engine, name)
        ]

    def list_tables(self, catalog: str, schema: str) -> list[TableMetadata]:
        self._require_catalog(catalog)
        safe_schema = self._identifier(schema, "schema")
        self._require_schema(safe_schema)
        rows = self._run(
            "GetTables",
            lambda session: self._get_tables_operation(session, safe_schema, "%"),
        )
        tables = []
        for row in rows:
            actual_schema = self._required_string(row, "TABLE_SCHEM", "table schema")
            if actual_schema != safe_schema:
                continue
            tables.append(self._table(row))
        return sorted(tables, key=lambda table: table.name)

    def load_table(self, catalog: str, schema: str, table: str) -> TableMetadata:
        self._require_catalog(catalog)
        safe_schema = self._identifier(schema, "schema")
        safe_table = self._identifier(table, "table")
        self._require_schema(safe_schema)
        table_rows = self._run(
            "GetTables",
            lambda session: self._get_tables_operation(session, safe_schema, safe_table),
        )
        exact = [
            row
            for row in table_rows
            if self._required_string(row, "TABLE_SCHEM", "table schema") == safe_schema
            and self._required_string(row, "TABLE_NAME", "table name") == safe_table
        ]
        if not exact:
            raise MetadataProviderError(ErrorClass.NOT_FOUND, f"Table '{safe_schema}.{safe_table}' does not exist")
        if len(exact) > 1:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"Duplicate Hive table metadata for '{safe_schema}.{safe_table}'",
            )
        table_metadata = self._table(exact[0])
        column_rows = self._run(
            "GetColumns",
            lambda session: self._get_columns_operation(session, safe_schema, safe_table),
        )
        columns = []
        ordinals: set[int] = set()
        for row in column_rows:
            actual_schema = self._required_string(row, "TABLE_SCHEM", "column schema")
            actual_table = self._required_string(row, "TABLE_NAME", "column table")
            if actual_schema != safe_schema or actual_table != safe_table:
                continue
            ordinal = self._required_int(row, "ORDINAL_POSITION", "column ordinal")
            if ordinal <= 0 or ordinal in ordinals:
                raise MetadataProviderError(
                    ErrorClass.MAPPING,
                    f"Invalid or duplicate Hive ORDINAL_POSITION '{ordinal}' for '{safe_schema}.{safe_table}'",
                )
            ordinals.add(ordinal)
            nullable_value = (
                None if row.get("NULLABLE") is None else self._required_int(row, "NULLABLE", "column nullable")
            )
            if nullable_value == 0:
                nullable, properties = False, {}
            elif nullable_value == 1:
                nullable, properties = True, {}
            elif nullable_value in {2, None}:
                nullable, properties = True, {"hiveNullable": "unknown"}
            else:
                raise MetadataProviderError(
                    ErrorClass.MAPPING,
                    f"Invalid Hive NULLABLE value '{nullable_value}' for '{safe_schema}.{safe_table}'",
                )
            columns.append(
                ColumnMetadata(
                    name=self._required_string(row, "COLUMN_NAME", "column name"),
                    data_type=self._column_data_type(row, safe_schema, safe_table),
                    nullable=nullable,
                    comment=self._optional_string(row, "REMARKS"),
                    ordinal_position=ordinal,
                    default_value=None,
                    properties=properties,
                )
            )
        return TableMetadata(
            catalog=table_metadata.catalog,
            schema=table_metadata.schema,
            name=table_metadata.name,
            table_type=table_metadata.table_type,
            comment=table_metadata.comment,
            columns=tuple(sorted(columns, key=lambda column: (column.ordinal_position, column.name))),
        )

    def list_database_privileges(self, catalog: str) -> list[DatabasePrivilegeMetadata]:
        return [
            DatabasePrivilegeMetadata(catalog, schema.name)
            for schema in self.list_schemas(catalog, include_system_schemas=False)
        ]

    def get_catalog_properties(self, catalog: str) -> dict[str, str]:
        self._require_catalog(catalog)
        return {
            "engine": "hive",
            "database": self.connector.config.database,
            "metadataTransport": "hiveserver2",
        }

    def _require_schema(self, schema: str) -> None:
        rows = self._run("GetSchemas", lambda session: self._get_schemas_operation(session, schema))
        names = {self._required_string(row, "TABLE_SCHEM", "schema name") for row in rows}
        if schema not in names:
            raise MetadataProviderError(ErrorClass.NOT_FOUND, f"Schema '{schema}' does not exist")

    def _run(self, operation_name: str, start: Callable[[Any], Any]) -> list[dict[str, Any]]:
        try:
            connection = self.connector.get_connection()
        except Exception as error:
            raise self._classify(error, "Connect") from error
        session = None
        operation = None
        result: list[dict[str, Any]] | None = None
        failure: Exception | None = None
        cleanup_failure: Exception | None = None
        try:
            try:
                session = self._open_session(
                    connection.service,
                    self.connector.config.username,
                    {"use:database": self.connector.config.database},
                )
            except Exception as error:
                raise self._classify(error, "OpenSession") from error
            operation = start(session)
            started = time.monotonic()
            timeout = self.connector.config.query_timeout
            deadline = started + timeout if timeout > 0 else None
            self._wait(operation_name, operation, started, deadline)
            schema = operation.get_result_schema()
            labels = self._labels(schema)
            required = {
                "GetSchemas": {"TABLE_SCHEM"},
                "GetTables": {"TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE"},
                "GetColumns": {
                    "TABLE_SCHEM",
                    "TABLE_NAME",
                    "COLUMN_NAME",
                    "TYPE_NAME",
                    "NULLABLE",
                    "ORDINAL_POSITION",
                },
            }[operation_name]
            missing = sorted(required.difference(labels))
            if missing:
                raise MetadataProviderError(
                    ErrorClass.MAPPING,
                    f"Hive metadata result is missing required columns: {', '.join(missing)}",
                )
            rows = []
            fetch_size = max(1, self.connector.config.fetch_size or 1024)
            while True:
                self._check_deadline(operation_name, operation, deadline)
                batch = operation.fetch(schema, max_rows=fetch_size)
                self._check_deadline(operation_name, operation, deadline)
                if batch is None or not hasattr(batch, "expect_more_rows"):
                    raise MetadataProviderError(ErrorClass.MAPPING, "Hive metadata fetch returned an invalid batch")
                batch_rows = list(batch)
                for values in batch_rows:
                    if len(values) != len(labels):
                        raise MetadataProviderError(
                            ErrorClass.MAPPING,
                            "Hive metadata row width does not match its result schema",
                        )
                    rows.append(dict(zip(labels, values)))
                # Hive 3.1.3 can leave hasMoreRows false on a non-empty batch.
                # Like Hive JDBC and Impyla's cursor, fetch once more until the
                # server returns an empty terminal batch.
                if not batch_rows and not batch.expect_more_rows:
                    break
            result = rows
        except Exception as error:
            failure = error
        finally:
            for resource in (operation, session):
                if resource is None:
                    continue
                try:
                    resource.close()
                except Exception as error:
                    if cleanup_failure is None:
                        cleanup_failure = error

        classified = self._classify(failure, operation_name) if failure is not None else None
        discard = cleanup_failure is not None or (
            failure is not None and classified is not None and self._must_discard(failure, classified)
        )
        if discard:
            self.connector.discard_connection(connection)
        else:
            self.connector.return_connection(connection)
        if classified is not None:
            if classified is failure:
                raise classified
            raise classified from failure
        if cleanup_failure is not None:
            raise self._classify(cleanup_failure, operation_name) from cleanup_failure
        return result or []

    def _wait(self, operation_name: str, operation: Any, started: float, deadline: float | None) -> None:
        while True:
            state = operation.get_status()
            if state == "FINISHED_STATE":
                return
            if state == "ERROR_STATE":
                detail = operation.get_state()
                raise _OperationFailureError(
                    operation_name,
                    state,
                    getattr(detail, "errorMessage", "") or "",
                    getattr(detail, "sqlState", "") or "",
                    tuple(getattr(getattr(detail, "status", None), "infoMessages", ()) or ()),
                )
            if state in {"CANCELED_STATE", "CLOSED_STATE"}:
                raise _OperationFailureError(operation_name, state)
            if state not in {"PENDING_STATE", "INITIALIZED_STATE", "RUNNING_STATE"}:
                raise MetadataProviderError(
                    ErrorClass.MAPPING,
                    f"HiveServer2 {operation_name} returned unknown operation state '{state}'",
                )
            current = time.monotonic()
            self._check_deadline(operation_name, operation, deadline, current)
            time.sleep(self._poll_delay(current - started))

    @staticmethod
    def _check_deadline(
        operation_name: str,
        operation: Any,
        deadline: float | None,
        current: float | None = None,
    ) -> None:
        if deadline is None:
            return
        if (time.monotonic() if current is None else current) < deadline:
            return
        timeout_error = MetadataProviderError(
            ErrorClass.TIMEOUT,
            f"HiveServer2 {operation_name} exceeded the configured query timeout",
        )
        try:
            operation.cancel()
        except Exception as error:
            raise timeout_error from error
        raise timeout_error

    @staticmethod
    def _poll_delay(elapsed: float) -> float:
        if elapsed < 0.05:
            return 0.01
        if elapsed < 1:
            return 0.05
        if elapsed < 10:
            return 0.1
        if elapsed < 60:
            return 0.5
        return 1.0

    @staticmethod
    def _labels(schema: Any) -> list[str]:
        if not isinstance(schema, (list, tuple)):
            raise MetadataProviderError(ErrorClass.MAPPING, "Hive metadata result has no valid result schema")
        labels = []
        for column in schema:
            if (
                not isinstance(column, (list, tuple))
                or not column
                or not isinstance(column[0], str)
                or not column[0].strip()
            ):
                raise MetadataProviderError(ErrorClass.MAPPING, "Hive metadata result contains an invalid column")
            labels.append(column[0].strip().upper())
        if len(labels) != len(set(labels)):
            raise MetadataProviderError(ErrorClass.MAPPING, "Hive metadata result contains duplicate column labels")
        return labels

    def _table(self, row: dict[str, Any]) -> TableMetadata:
        return TableMetadata(
            catalog=self.catalog,
            schema=self._required_string(row, "TABLE_SCHEM", "table schema"),
            name=self._required_string(row, "TABLE_NAME", "table name"),
            table_type=self._required_string(row, "TABLE_TYPE", "table type"),
            comment=self._optional_string(row, "REMARKS"),
        )

    @staticmethod
    def _required_string(row: dict[str, Any], label: str, field: str) -> str:
        if label not in row:
            raise MetadataProviderError(ErrorClass.MAPPING, f"Hive metadata result is missing required column {label}")
        value = row[label]
        if value is None or not isinstance(value, str) or value == "":
            raise MetadataProviderError(ErrorClass.MAPPING, f"Hive metadata {field} is null or empty")
        return value

    @staticmethod
    def _optional_string(row: dict[str, Any], label: str) -> str:
        value = row.get(label)
        if value is None:
            return ""
        if not isinstance(value, str):
            raise MetadataProviderError(ErrorClass.MAPPING, f"Hive metadata optional column {label} is not a string")
        return value

    @staticmethod
    def _required_int(row: dict[str, Any], label: str, field: str) -> int:
        if label not in row or row[label] is None or isinstance(row[label], bool):
            raise MetadataProviderError(ErrorClass.MAPPING, f"Hive metadata {field} is null or invalid")
        if not isinstance(row[label], int):
            raise MetadataProviderError(ErrorClass.MAPPING, f"Hive metadata {field} is not an integer")
        return row[label]

    @classmethod
    def _column_data_type(cls, row: dict[str, Any], schema: str, table: str) -> str:
        type_name = cls._required_string(row, "TYPE_NAME", "column type")
        if type_name.upper() != "DECIMAL" or "(" in type_name:
            return type_name
        precision = cls._optional_qualifier_int(row, "COLUMN_SIZE", "decimal precision")
        scale = cls._optional_qualifier_int(row, "DECIMAL_DIGITS", "decimal scale")
        if precision is None or scale is None or precision <= 0 or scale < 0 or scale > precision:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"Invalid Hive decimal qualifiers for '{schema}.{table}': precision={precision}, scale={scale}",
            )
        return f"{type_name}({precision},{scale})"

    @classmethod
    def _optional_qualifier_int(cls, row: dict[str, Any], label: str, field: str) -> int | None:
        if label not in row or row[label] is None:
            return None
        return cls._required_int(row, label, field)

    @staticmethod
    def _classify(error: Exception, operation_name: str) -> MetadataProviderError:
        if isinstance(error, MetadataProviderError):
            return error
        if isinstance(error, _OperationFailureError):
            error_class = HiveServer2MetadataProvider._status_error_class(error, operation_name)
            return MetadataProviderError(error_class, str(error))
        if operation_name == "OpenSession" and HiveServer2MetadataProvider._is_authentication_failure(error):
            return MetadataProviderError(ErrorClass.AUTHENTICATION, str(error) or type(error).__name__)
        dependency_class = HiveServer2MetadataProvider._dependency_error_class(error)
        if dependency_class is not None:
            return MetadataProviderError(dependency_class, str(error) or type(error).__name__)
        return classify_error(error)

    @staticmethod
    def _dependency_error_class(error: Exception) -> ErrorClass | None:
        if isinstance(error, ConnectionPoolExhaustedError):
            return ErrorClass.OVERLOADED
        if isinstance(error, PoolClosedError):
            return ErrorClass.UNAVAILABLE
        # Imports stay lazy so metadata support remains importable without the optional Hive extra.
        try:
            from impala.error import HttpError
            from thrift.transport.TTransport import TTransportException
        except ImportError:
            return None

        if isinstance(error, TTransportException):
            if error.type == TTransportException.TIMED_OUT:
                return ErrorClass.TIMEOUT
            if error.type in {TTransportException.NOT_OPEN, TTransportException.END_OF_FILE}:
                return ErrorClass.NETWORK
            return ErrorClass.UNKNOWN
        if isinstance(error, HttpError):
            if error.code in {408, 504}:
                return ErrorClass.TIMEOUT
            if error.code == 429:
                return ErrorClass.OVERLOADED
            if error.code in {500, 502, 503}:
                return ErrorClass.UNAVAILABLE
            if error.code == 401:
                return ErrorClass.AUTHENTICATION
            if error.code == 403:
                return ErrorClass.PERMISSION
            if error.code == 404:
                return ErrorClass.NOT_FOUND
            return ErrorClass.UNKNOWN
        return None

    @staticmethod
    def _must_discard(error: Exception, classified: MetadataProviderError) -> bool:
        if classified.error_class in {ErrorClass.NETWORK, ErrorClass.TIMEOUT, ErrorClass.UNAVAILABLE}:
            return True
        try:
            from thrift.Thrift import TApplicationException
            from thrift.transport.TTransport import TTransportException
        except ImportError:
            return False
        pending: list[BaseException] = [error]
        visited: set[int] = set()
        while pending:
            current = pending.pop()
            if id(current) in visited:
                continue
            visited.add(id(current))
            if isinstance(current, (TTransportException, TApplicationException)):
                return True
            if current.__cause__ is not None:
                pending.append(current.__cause__)
            if current.__context__ is not None:
                pending.append(current.__context__)
        return False

    @staticmethod
    def _status_error_class(error: _OperationFailureError, operation_name: str) -> ErrorClass:
        # Hive 4.2 can omit the remote exception class from infoMessages.
        if (
            operation_name == "GetColumns"
            and error.message.startswith("org.apache.hive.service.cli.HiveSQLException: Permission denied: Principal [")
            and "] does not have following privileges for operation GET_COLUMNS [" in error.message
        ):
            return ErrorClass.PERMISSION
        if operation_name == "GetColumns" and HiveServer2MetadataProvider._has_remote_exception(
            error.info_messages,
            "org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAccessControlException",
        ):
            return ErrorClass.PERMISSION
        # Exact fail-closed identity evidence must win over transport wrappers.
        if operation_name == "OpenSession" and HiveServer2MetadataProvider._is_authentication_failure(error):
            return ErrorClass.AUTHENTICATION
        for class_name in (
            "java.net.SocketTimeoutException",
            "java.util.concurrent.TimeoutException",
        ):
            if HiveServer2MetadataProvider._has_remote_exception(error.info_messages, class_name):
                return ErrorClass.TIMEOUT
        for class_name in (
            "java.net.ConnectException",
            "java.net.NoRouteToHostException",
            "java.net.UnknownHostException",
        ):
            if HiveServer2MetadataProvider._has_remote_exception(error.info_messages, class_name):
                return ErrorClass.NETWORK
        for class_name in (
            "org.apache.thrift.transport.TTransportException",
            "org.apache.hadoop.hive.metastore.HiveMetaException",
        ):
            if HiveServer2MetadataProvider._has_remote_exception(error.info_messages, class_name):
                return ErrorClass.UNAVAILABLE
        return ErrorClass.UNKNOWN

    @staticmethod
    def _is_authentication_failure(error: BaseException) -> bool:
        if isinstance(error, _OperationFailureError):
            for class_name in (
                "javax.security.sasl.SaslException",
                "javax.security.auth.login.LoginException",
                "org.apache.hive.service.auth.AuthenticationException",
            ):
                if HiveServer2MetadataProvider._has_remote_exception(error.info_messages, class_name):
                    return True
        pending: list[BaseException] = [error]
        visited: set[int] = set()
        while pending:
            current = pending.pop()
            if id(current) in visited:
                continue
            visited.add(id(current))
            message = str(current)
            if "Error validating the login" in message or "SASL(-13): authentication failure" in message:
                return True
            if current.__cause__ is not None:
                pending.append(current.__cause__)
            if current.__context__ is not None:
                pending.append(current.__context__)
        return False

    @staticmethod
    def _has_remote_exception(info_messages: tuple[str, ...], class_name: str) -> bool:
        marker = f"*{class_name}:"
        return any(str(message).strip().startswith(marker) for message in info_messages)

    @staticmethod
    def _open_session(service: Any, user: str, configuration: dict[str, str]) -> Any:
        from impala import hiveserver2
        from impala._thrift_gen.TCLIService.ttypes import TOpenSessionReq, TProtocolVersion

        protocol = TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6
        response = service._execute(
            "OpenSession",
            TOpenSessionReq(client_protocol=protocol, username=user, configuration=configuration),
            True,
        )
        HiveServer2MetadataProvider._require_success_status("OpenSession", response)
        handle = getattr(response, "sessionHandle", None)
        server_protocol = getattr(response, "serverProtocolVersion", None)
        if handle is None or server_protocol is None:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                "HiveServer2 OpenSession returned an incomplete session response",
            )
        return hiveserver2.HS2Session(
            service,
            handle,
            getattr(response, "configuration", None),
            server_protocol,
            retries=getattr(service, "retries", 3),
        )

    @staticmethod
    def _get_schemas_operation(session: Any, schema: str) -> Any:
        from impala._thrift_gen.TCLIService.ttypes import TGetSchemasReq

        request = TGetSchemasReq(
            sessionHandle=session.handle,
            schemaName=HiveServer2MetadataProvider._pattern(schema),
        )
        return HiveServer2MetadataProvider._metadata_operation(session, "GetSchemas", request)

    @staticmethod
    def _get_tables_operation(session: Any, schema: str, table: str) -> Any:
        from impala._thrift_gen.TCLIService.ttypes import TGetTablesReq

        request = TGetTablesReq(
            sessionHandle=session.handle,
            schemaName=HiveServer2MetadataProvider._pattern(schema),
            tableName=HiveServer2MetadataProvider._pattern(table),
        )
        return HiveServer2MetadataProvider._metadata_operation(session, "GetTables", request)

    @staticmethod
    def _get_columns_operation(session: Any, schema: str, table: str) -> Any:
        # Impyla's public high-level helper drops comment, nullable and ordinal. The
        # common adapter retains TStatus for every metadata operation.
        from impala._thrift_gen.TCLIService.ttypes import TGetColumnsReq

        request = TGetColumnsReq(
            sessionHandle=session.handle,
            schemaName=HiveServer2MetadataProvider._pattern(schema),
            tableName=HiveServer2MetadataProvider._pattern(table),
            columnName="%",
        )
        return HiveServer2MetadataProvider._metadata_operation(session, "GetColumns", request)

    @staticmethod
    def _metadata_operation(session: Any, operation_name: str, request: Any) -> Any:
        response = session._execute(operation_name, request, True)
        HiveServer2MetadataProvider._require_success_status(operation_name, response)
        handle = getattr(response, "operationHandle", None)
        if handle is None:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"HiveServer2 {operation_name} returned no operation handle",
            )
        return session._get_operation(handle)

    @staticmethod
    def _require_success_status(operation_name: str, response: Any) -> None:
        from impala._thrift_gen.TCLIService.ttypes import TStatusCode

        status = getattr(response, "status", None)
        if status is None:
            raise MetadataProviderError(ErrorClass.MAPPING, f"HiveServer2 {operation_name} returned no TStatus")
        status_code = getattr(status, "statusCode", None)
        if status_code not in TStatusCode._VALUES_TO_NAMES:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"HiveServer2 {operation_name} returned an invalid TStatus code '{status_code}'",
            )
        success = {
            TStatusCode.SUCCESS_STATUS,
            TStatusCode.SUCCESS_WITH_INFO_STATUS,
            # TCLI may acknowledge an asynchronous metadata operation before
            # it finishes; _wait() owns the subsequent operation-state polling.
            TStatusCode.STILL_EXECUTING_STATUS,
        }
        if status_code == TStatusCode.INVALID_HANDLE_STATUS:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"HiveServer2 {operation_name} returned INVALID_HANDLE_STATUS",
            )
        if status_code not in success:
            state = TStatusCode._VALUES_TO_NAMES[status_code]
            raise _OperationFailureError(
                operation_name,
                state,
                getattr(status, "errorMessage", "") or "",
                getattr(status, "sqlState", "") or "",
                tuple(getattr(status, "infoMessages", ()) or ()),
            )

    @staticmethod
    def _pattern(value: str) -> str:
        if value == "%":
            return value
        return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")

    @staticmethod
    def _identifier(value: str, field: str) -> str:
        try:
            return validate_identifier(value, field)
        except ValueError as error:
            raise MetadataProviderError(ErrorClass.INVALID_REQUEST, str(error)) from error

    def _require_catalog(self, catalog: str) -> None:
        if catalog != self.catalog:
            raise MetadataProviderError(
                ErrorClass.NOT_FOUND,
                f"Catalog '{catalog}' is not bound to HiveServer2 provider '{self.catalog}'",
            )
