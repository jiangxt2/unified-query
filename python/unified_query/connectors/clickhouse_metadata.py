"""
ClickHouse metadata client.

Read schema, table, and column metadata directly from ClickHouse.
"""

import logging
import re
import socket
from typing import Any, Dict, List, Optional, Sequence, Tuple

from clickhouse_driver.errors import NetworkError, ServerException, SocketTimeoutError

from ..core.config import ClickHouseConfig
from ..core.connection_pools import ConnectionPools, EngineType, get_global_pools
from ..core.exceptions import ConnectionPoolExhaustedError, PoolClosedError
from ..core.json_utils import compact_json
from ..core.sql_safe import validate_identifier
from .protocol_handler import ProtocolHandler

logger = logging.getLogger(__name__)

_INTERNAL_DATABASES = {
    "system",
    "information_schema",
    "INFORMATION_SCHEMA",
    "_temporary_and_external_tables",
}

_LEGACY_COLUMNS_SQL = (
    "SELECT name AS field, type, startsWith(type, 'Nullable') AS `null`, "
    "trim(concatWithSeparator(' ', if(is_in_primary_key, 'PRI', ''), "
    "if(is_in_sorting_key, 'SOR', ''))) AS `key`, "
    "if(default_kind IN ('ALIAS', 'DEFAULT', 'MATERIALIZED'), default_expression, NULL) AS `default`, comment "
    "FROM system.columns WHERE database = %s AND table = %s ORDER BY position"
)


def _quote_identifier(value: str, field: str) -> str:
    return f"`{validate_identifier(value, field)}`"


def _qualified_name(database: str, table: str) -> str:
    return f"{_quote_identifier(database, 'database')}.{_quote_identifier(table, 'table')}"


def _normalize_row(row: Dict[str, Any]) -> Dict[str, Any]:
    return {str(key).lower(): value for key, value in row.items()}


def _first_value(row: Dict[str, Any]) -> Any:
    return next(iter(row.values()), None)


def _key_tokens(value: Any) -> set[str]:
    return {token.upper() for token in re.split(r"[,\s]+", str(value or "")) if token.strip()}


def _boolean_value(value: Any) -> bool:
    return str(value or "").lower() in {"1", "true", "t", "yes"}


def _required_check_grant_result(rows: Sequence[Dict[str, Any]]) -> bool:
    value = _first_value(rows[0]) if rows else None
    if value is None:
        raise RuntimeError("CHECK GRANT returned no result row")
    if isinstance(value, bytes):
        value = value.decode()
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "yes"}:
        return True
    if normalized in {"0", "false", "no"}:
        return False
    raise RuntimeError("CHECK GRANT returned an invalid result value")


def _distributed_capability(
    can_create_table: bool,
    clusters: bool | None,
    engine_grant: bool | None,
    remote_grant: bool | None,
) -> bool | None:
    if not can_create_table or clusters is False or remote_grant is False:
        return False
    if clusters is True and engine_grant is True and remote_grant is True:
        return True
    return None


def _is_optional_metadata_failure(error: BaseException) -> bool:
    if isinstance(error, (TimeoutError, ConnectionError)):
        return False
    message = str(error).lower()
    return any(
        fragment in message
        for fragment in (
            "access denied",
            "not enough privileges",
            "syntax error",
            "unknown query",
            "doesn't exist",
            "does not exist",
            "not found",
        )
    )


def _is_not_found_failure(error: BaseException) -> bool:
    message = str(error).lower()
    return any(fragment in message for fragment in ("doesn't exist", "does not exist", "not found", "unknown database"))


def _is_unsupported_check_grant(error: BaseException) -> bool:
    message = str(error).lower()
    start = message.find("syntax error:")
    expected = message.rfind("expected one of:")
    alternatives = "expected one of: all tables, table"
    end = expected + len(alternatives)
    is_24_8_syntax = (
        start >= 0
        and expected > start
        and message[start:].startswith("syntax error: failed at position 7 ('grant'):")
        and message[expected:].startswith(alternatives)
        and (end == len(message) or message[end] in ". \t\r\n(")
    )
    return (
        _is_unclassified_syntax_error(error)
        and "code: 62" in message
        and "syntax error" in message
        and ("expected table" in message or is_24_8_syntax)
    )


def _is_unsupported_show_columns(error: BaseException) -> bool:
    message = str(error).lower()
    return _is_unclassified_syntax_error(error) and all(
        part in message for part in ("code: 62", "syntax error", "columns", "expected one of: databases")
    )


def _is_unclassified_syntax_error(error: BaseException) -> bool:
    from ..metadata.models import ErrorClass
    from ..metadata.provider import MetadataProviderError, _classify_graph, _exception_graph

    graph = _exception_graph(error)
    has_server_syntax_error = False
    for item in graph:
        if isinstance(item, (TimeoutError, ConnectionError, socket.gaierror, NetworkError, SocketTimeoutError,
                             ConnectionPoolExhaustedError, PoolClosedError)):
            return False
        code = getattr(item, "code", None)
        if isinstance(code, int) and code != 62:
            return False
        if isinstance(item, ServerException) and code == 62:
            has_server_syntax_error = True
        if isinstance(item, MetadataProviderError) and item.error_class != ErrorClass.UNKNOWN:
            return False
        status = getattr(item, "status_code", None)
        if isinstance(status, int) and (status in {401, 403, 404, 429} or 500 <= status < 600):
            return False
        errno = getattr(item, "errno", None)
        if errno in {1044, 1045, 1049, 1142, 1146, 1227}:
            return False
        sqlstate = str(getattr(item, "sqlstate", "") or "")
        if sqlstate.startswith(("08", "28")) or sqlstate in {"42501", "42S02", "3D000"}:
            return False
    if has_server_syntax_error:
        return True
    return _classify_graph(graph) == ErrorClass.UNKNOWN


def _validate_legacy_columns(rows: List[Dict[str, Any]]) -> None:
    from ..metadata.models import ErrorClass
    from ..metadata.provider import MetadataProviderError

    required = {"field", "type", "null", "key", "default", "comment"}
    if not rows:
        raise MetadataProviderError(ErrorClass.MAPPING, "system.columns returned no visible columns")
    for row in rows:
        if not required.issubset(row) or any(row[name] is None for name in required - {"default"}):
            raise MetadataProviderError(ErrorClass.MAPPING, "system.columns returned invalid column metadata")
        if not row["field"] or not row["type"]:
            raise MetadataProviderError(ErrorClass.MAPPING, "system.columns returned an empty column name or type")


def _is_internal_table(name: str) -> bool:
    return name.startswith((".inner.", ".inner_id."))


def _order_column_rows(rows: List[Dict[str, Any]], ordered_names: Sequence[str]) -> List[Dict[str, Any]]:
    positions = {name: index for index, name in enumerate(ordered_names)}
    return [
        row
        for _, row in sorted(
            enumerate(rows),
            key=lambda item: (positions.get(str(item[1].get("field") or ""), len(positions)), item[0]),
        )
    ]


def _extract_table_comment(ddl: str) -> str | None:
    index = 0
    depth = 0
    candidate = None
    while index < len(ddl):
        char = ddl[index]
        if char in "'\"`":
            index = _skip_quoted(ddl, index, char)
        elif ddl.startswith("--", index):
            index = _skip_line_comment(ddl, index + 2)
        elif ddl.startswith("/*", index):
            index = _skip_block_comment(ddl, index + 2)
        elif char == "(":
            depth += 1
            index += 1
        elif char == ")":
            depth = max(0, depth - 1)
            index += 1
        elif depth == 0 and _token_at(ddl, index, "COMMENT"):
            literal_start = _skip_whitespace_and_comments(ddl, index + len("COMMENT"))
            if literal_start < len(ddl) and ddl[literal_start] == "'":
                candidate, index = _parse_single_quoted(ddl, literal_start)
            else:
                index += len("COMMENT")
        else:
            index += 1
    return candidate


def _token_at(text: str, index: int, token: str) -> bool:
    end = index + len(token)
    return (
        text[index:end].upper() == token
        and (index == 0 or not (text[index - 1].isalnum() or text[index - 1] == "_"))
        and (end == len(text) or not (text[end].isalnum() or text[end] == "_"))
    )


def _skip_quoted(text: str, start: int, quote: str) -> int:
    index = start + 1
    while index < len(text):
        if text[index] == "\\":
            index = min(len(text), index + 2)
        elif text[index] == quote:
            if index + 1 < len(text) and text[index + 1] == quote:
                index += 2
            else:
                return index + 1
        else:
            index += 1
    return len(text)


def _skip_line_comment(text: str, start: int) -> int:
    newline = text.find("\n", start)
    return len(text) if newline < 0 else newline + 1


def _skip_block_comment(text: str, start: int) -> int:
    end = text.find("*/", start)
    return len(text) if end < 0 else end + 2


def _skip_whitespace_and_comments(text: str, start: int) -> int:
    index = start
    while index < len(text):
        while index < len(text) and text[index].isspace():
            index += 1
        if text.startswith("--", index):
            index = _skip_line_comment(text, index + 2)
        elif text.startswith("/*", index):
            index = _skip_block_comment(text, index + 2)
        else:
            break
    return index


def _parse_single_quoted(text: str, start: int) -> tuple[str, int]:
    value = []
    index = start + 1
    escapes = {"n": "\n", "r": "\r", "t": "\t", "0": "\0"}
    while index < len(text):
        char = text[index]
        if char == "\\" and index + 1 < len(text):
            escaped = text[index + 1]
            value.append(escapes.get(escaped, escaped))
            index += 2
        elif char == "'" and index + 1 < len(text) and text[index + 1] == "'":
            value.append("'")
            index += 2
        elif char == "'":
            if _looks_like_quoted_literal_terminator(text, index):
                return "".join(value), index + 1
            value.append(char)
            index += 1
        else:
            value.append(char)
            index += 1
    return "".join(value), len(text)


def _looks_like_quoted_literal_terminator(text: str, index: int) -> bool:
    """Accept Doris SHOW CREATE's unescaped apostrophes inside table comments."""
    remainder = text[index + 1 :].lstrip()
    if not remainder or remainder[0] in ",;)":
        return True
    return re.match(
        r"(?i)^(?:ENGINE|DISTRIBUTED|PROPERTIES|SETTINGS|PARTITION|BUCKETS|AUTO|COMMENT|"
        r"UNIQUE|DUPLICATE|AGGREGATE|ROLLUP|PRIMARY|AS)\b",
        remainder,
    ) is not None


class ColumnMetadata:
    """Column metadata."""

    def __init__(self, name: str, data_type: str, nullable: bool = False, comment: str = ""):
        self.name = name
        self.data_type = data_type
        self.nullable = nullable
        self.comment = comment

    def to_dict(self) -> Dict[str, Any]:
        return {"name": self.name, "dataType": self.data_type, "nullable": self.nullable, "comment": self.comment}

    def __repr__(self):
        return f"ColumnMetadata(name='{self.name}', dataType='{self.data_type}')"


class ColumnDetail:
    """Column details including keys and index tags."""

    def __init__(
        self,
        name: str,
        column_type: str,
        nullable: bool = False,
        is_primary_key: bool = False,
        default_value: str = "",
        comment: str = "",
        index_tags: Optional[List[str]] = None,
        date_format: Optional[str] = None,
    ):
        self.name = name
        self.column_type = column_type
        self.nullable = nullable
        self.is_primary_key = is_primary_key
        self.default_value = default_value
        self.comment = comment
        self.index_tags = index_tags or []
        self.date_format = date_format

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "type": self.column_type,
            "nullable": self.nullable,
            "isPrimaryKey": self.is_primary_key,
            "defaultValue": self.default_value,
            "comment": self.comment,
            "indexTags": self.index_tags,
            "dateFormat": self.date_format,
        }

    def __repr__(self):
        return f"ColumnDetail(name='{self.name}', type='{self.column_type}', isPrimaryKey={self.is_primary_key})"


class ClickHouseMetadataClient:
    """
    ClickHouse metadata client.

    Read metadata directly from ClickHouse without Gravitino.

    Example:
        config = ClickHouseConfig(host="127.0.0.1", port=8123, username="default", password="")
        client = ClickHouseMetadataClient(config)

        # Get all metadata as JSON.
        json_str = client.fetch_all_metadata()

        # Get all schemas.
        schemas = client.list_databases()

        client.close()
    """

    def __init__(self, config: ClickHouseConfig, pool_manager: Optional[ConnectionPools] = None):
        self.config = config
        self._is_http = config.is_http_protocol
        self._is_native = config.is_native_protocol
        self._pool = pool_manager if pool_manager is not None else get_global_pools()

    def _get_connection(self):
        """Borrow a database connection from the pool."""
        return self._pool.get_connection(EngineType.CLICKHOUSE, self.config)

    def close(self):
        """Close the client; the pool remains owned by its creator."""

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    # ==================== JSON methods ====================

    def fetch_schemas(self) -> str:
        """
        Get schemas as JSON.
        Example:
            json_str = client.fetch_schemas()
            # {"schemas": [{"name": "default"}, {"name": "test"}]}
        """
        databases = self.list_databases()
        schemas = [{"name": db} for db in databases]
        return compact_json({"schemas": schemas})

    def fetch_tables(self, schema: str = "") -> str:
        """
        Get tables as JSON.
        Example:
            # Schema specified.
            json_str = client.fetch_tables("test")
            # {"schema": "test", "tables": [{"name": "users"}, {"name": "orders"}]}

            # No schema specified.
            json_str = client.fetch_tables()
            # {"schemas": [{"schema": "test", "tables": [{"name": "users"}]}]}
        """
        if schema:
            tables = self.list_tables(schema)
            return compact_json({"schema": schema, "tables": [{"name": t} for t in tables]})
        else:
            databases = self.list_databases()
            schemas = []
            for db in databases:
                tables = self.list_tables(db)
                schemas.append({"schema": db, "tables": [{"name": t} for t in tables]})
            return compact_json({"schemas": schemas})

    def fetch_columns(self, schema: str, table: str) -> str:
        """
        Get table columns as JSON.
        Example:
            json_str = client.fetch_columns("test", "users")
            # {"schema": "test", "table": "users", "columns": [{"name": "id", "data_type": "UInt32", ...}]}
        """
        columns = self.list_columns(schema, table)
        return compact_json(
            {
                "schema": schema,
                "table": table,
                "columns": [
                    {"name": col.name, "data_type": col.data_type, "nullable": col.nullable, "comment": col.comment}
                    for col in columns
                ],
            }
        )

    def fetch_all_metadata(self) -> str:
        """
        Get all metadata as JSON.
        Returns:
            JSON containing all schema -> table -> column metadata
        Example:
            json_str = client.fetch_all_metadata()
        """
        databases = self.list_databases()
        schemas = []
        for db in databases:
            tables = self.list_tables(db)
            table_list = []
            for table in tables:
                columns = self.list_columns(db, table)
                table_list.append(
                    {
                        "table": table,
                        "columns": [
                            {
                                "name": col.name,
                                "data_type": col.data_type,
                                "nullable": col.nullable,
                                "comment": col.comment,
                            }
                            for col in columns
                        ],
                    }
                )
            schemas.append({"schema": db, "tables": table_list})
        return compact_json({"schemas": schemas})

    # ==================== Structured methods ====================

    def list_databases(self, include_system_databases: bool = False) -> List[str]:
        """
        Get non-system databases.

        Example:
            databases = client.list_databases()
            print(databases)  # ['default', 'example_db', 'test']
        """
        results = self._execute_query("SHOW DATABASES")
        databases = [str(_first_value(row)) for row in results]
        if include_system_databases:
            return sorted(databases)
        internal = {name.casefold() for name in _INTERNAL_DATABASES}
        return sorted(database for database in databases if database.casefold() not in internal)

    def list_tables(self, database: str) -> List[str]:
        """
        Get tables in a database.

        Example:
            tables = client.list_tables("test")
            print(tables)  # ['users', 'orders']
        """
        sql = f"SHOW TABLES FROM {_quote_identifier(database, 'database')}"
        try:
            return sorted(
                name
                for name in (str(_first_value(row)) for row in self._execute_query(sql))
                if not _is_internal_table(name)
            )
        except Exception as error:
            if not _is_not_found_failure(error):
                raise
            return []

    def list_table_comments(self, database: str) -> Dict[str, str]:
        """
        Map table names to comments in a database.

        Example:
            comments = client.list_table_comments("test")
            print(comments)  # {"users": "users table", "orders": ""}
        """
        comments = {}
        for table in self.list_tables(database):
            try:
                rows = self._execute_query(f"SHOW CREATE TABLE {_qualified_name(database, table)}")
                ddl = "" if not rows else str(_first_value(rows[0]) or "")
                comments[table] = _extract_table_comment(ddl) or ""
            except Exception as error:
                if not _is_optional_metadata_failure(error):
                    raise
                comments[table] = ""
        return comments

    def list_columns(self, database: str, table: str) -> List[ColumnMetadata]:
        """
        Get all columns in a table.

        Example:
            columns = client.list_columns("test", "users")
            for col in columns:
                print(f"{col.name} ({col.data_type})")
        """
        results = self._ordered_column_rows(database, table)
        return [
            ColumnMetadata(
                name=str(row.get("field") or ""),
                data_type=row["type"],
                nullable=_boolean_value(row.get("null")),
                comment="" if row.get("comment") is None else str(row["comment"]),
            )
            for row in results
        ]

    # ==================== Column detail methods corresponding to Scala fetchColumnDetails ====================

    def list_table_key_info(self, database: str, table: str) -> Tuple[List[str], List[str]]:
        """
        Get primary and sorting key column names.

        Read complete PRI and SOR key tokens from SHOW FULL COLUMNS;
        do not split primary or sorting key expressions.

        Returns:
            (primary_key_columns, sorting_key_columns)
        """
        results = self._ordered_column_rows(database, table)
        pk = [str(row.get("field") or "") for row in results if "PRI" in _key_tokens(row.get("key"))]
        sk = [str(row.get("field") or "") for row in results if "SOR" in _key_tokens(row.get("key"))]
        return pk, sk

    def _list_column_details(self, database: str, table: str) -> List[ColumnDetail]:
        """
        Get table column details, including default_expression.

        Example:
            details = client._list_column_details("test", "users")
            for d in details:
                print(f"{d.name} ({d.column_type}) default={d.default_value}")
        """
        results = self._ordered_column_rows(database, table)
        details = []
        for row in results:
            key_tokens = _key_tokens(row.get("key"))
            details.append(
                ColumnDetail(
                    name=str(row.get("field") or ""),
                    column_type=row["type"],
                    nullable=_boolean_value(row.get("null")),
                    is_primary_key="PRI" in key_tokens,
                    default_value="" if row.get("default") is None else str(row["default"]),
                    comment="" if row.get("comment") is None else str(row["comment"]),
                    index_tags=[tag for token, tag in (("PRI", "PK"), ("SOR", "SK")) if token in key_tokens],
                )
            )
        return details

    def _list_database_privileges(self) -> List[Dict[str, Any]]:
        databases = self.list_databases()
        clusters = self._optional_boolean("SHOW CLUSTERS", lambda rows: bool(rows))
        engine_grant = self._optional_boolean(
            "CHECK GRANT TABLE ENGINE ON Distributed",
            _required_check_grant_result,
        )
        remote_grant = self._optional_boolean(
            "CHECK GRANT REMOTE ON *.*",
            _required_check_grant_result,
        )
        privileges = []
        for database in databases:
            target = f"{_quote_identifier(database, 'database')}.*"
            try:
                can_select = self._check_grant(f"CHECK GRANT SELECT ON {target}")
            except Exception as error:
                if not _is_unsupported_check_grant(error):
                    raise
                privileges.append({
                    "name": database,
                    "can_select": None,
                    "can_insert": None,
                    "can_update": None,
                    "can_delete": None,
                    "can_create_table": None,
                    "can_create_distributed_table": None,
                })
                continue
            can_insert = self._check_grant(f"CHECK GRANT INSERT ON {target}")
            can_update = self._check_grant(f"CHECK GRANT ALTER UPDATE ON {target}")
            can_delete = self._check_grant(f"CHECK GRANT ALTER DELETE ON {target}")
            can_create_table = self._check_grant(f"CHECK GRANT CREATE TABLE ON {target}")
            can_create_distributed_table = _distributed_capability(
                can_create_table,
                clusters,
                engine_grant,
                remote_grant,
            )
            privileges.append(
                {
                    "name": database,
                    "can_select": can_select,
                    "can_insert": can_insert,
                    "can_update": can_update,
                    "can_delete": can_delete,
                    "can_create_table": can_create_table,
                    "can_create_distributed_table": can_create_distributed_table,
                }
            )
        return privileges

    def _check_grant(self, sql: str) -> bool:
        return _required_check_grant_result(self._execute_query(sql))

    def _optional_boolean(self, sql: str, mapper) -> bool | None:
        try:
            return mapper(self._execute_query(sql))
        except Exception as error:
            if not _is_optional_metadata_failure(error):
                raise
            return None

    def fetch_column_details(self, schema: str, table: str) -> str:
        """
        Get column details, including keys and index tags, as JSON.

        Corresponds to Scala ClickHouseMetadataClient.fetchColumnDetails.

        Example:
            json_str = client.fetch_column_details("test", "users")
        """
        pk_columns, sk_columns = self.list_table_key_info(schema, table)
        pk_set = set(pk_columns)
        sk_set = set(sk_columns)

        details = self._list_column_details(schema, table)
        columns = []
        for col in details:
            tags = []
            if col.name in pk_set:
                tags.append("PK")
            if col.name in sk_set:
                tags.append("SK")

            columns.append(
                {
                    "name": col.name,
                    "type": col.column_type,
                    "nullable": col.nullable,
                    "isPrimaryKey": col.name in pk_set,
                    "defaultValue": col.default_value,
                    "comment": col.comment,
                    "indexTags": tags,
                    "dateFormat": col.date_format,
                }
            )

        return compact_json({"schema": schema, "table": table, "columns": columns})

    # ==================== Internal methods ====================

    def _ordered_column_rows(self, database: str, table: str) -> List[Dict[str, Any]]:
        qualified_name = _qualified_name(database, table)
        try:
            rows = self._execute_query(f"SHOW FULL COLUMNS FROM {qualified_name}")
        except Exception as error:
            if not _is_unsupported_show_columns(error):
                raise
            rows = self._execute_query(_LEGACY_COLUMNS_SQL, (database, table))
            _validate_legacy_columns(rows)
        try:
            description = self._execute_query(f"DESCRIBE TABLE {qualified_name}")
            ordered_names = [str(row.get("name") or "") for row in description]
        except Exception as error:
            if not _is_optional_metadata_failure(error):
                raise
            ordered_names = []
        return _order_column_rows(rows, ordered_names)

    def _execute_query(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Dict[str, Any]]:
        """Execute through ProtocolHandler for HTTP, MySQL, and native protocols."""
        if self._is_native and params is not None:
            # The native driver treats list/tuple parameters as INSERT data rather than %s values.
            # Validate internal database/table parameters and pass them to the native binder,
            # avoiding Python '%' interpolation of literals and comments.
            safe_params = tuple(validate_identifier(str(p), "metadata parameter") for p in params)
            sql, params = ProtocolHandler._native_bind_params(sql, safe_params)

        conn = self._get_connection()
        try:
            results, _, _ = ProtocolHandler.execute_query(
                conn, sql, database=None, params=params, is_http=self._is_http, is_native=self._is_native
            )
            return [_normalize_row(row) for row in results]
        finally:
            self._pool.return_connection(EngineType.CLICKHOUSE, conn)
