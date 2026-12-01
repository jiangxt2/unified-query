"""Direct database metadata providers built on existing connector execution paths."""

from __future__ import annotations

import re
from dataclasses import replace
from typing import Any

from ..connectors.base import BaseConnector
from ..connectors.clickhouse_metadata import ClickHouseMetadataClient, _extract_table_comment
from ..connectors.gravitino_client import GravitinoClient
from ..core.sql_safe import validate_identifier
from .models import (
    CatalogMetadata,
    ColumnMetadata,
    DatabasePrivilegeMetadata,
    ErrorClass,
    MetadataSource,
    PartitionMetadata,
    SchemaMetadata,
    TableMetadata,
    freeze_properties,
)
from .provider import (
    MetadataProvider,
    MetadataProviderError,
    classify_error,
    is_system_schema,
    validate_logical_catalog,
)

_SENSITIVE_CATALOG_PROPERTY_FRAGMENTS = (
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "credential",
    "accesskey",
    "privatekey",
    "apikey",
    "accountkey",
    "clientkey",
)
_URI_USERINFO_PATTERN = re.compile(r"://[^/?#\s]*@")
_PROPERTY_ASSIGNMENT_PATTERN = re.compile(r"[?&;#]([^?&;#=]+)=")
_DORIS_INTEGER_TYPE = re.compile(r"^(tinyint|smallint|int|integer|bigint)(?:\(\d+\))?$", re.IGNORECASE)
_DORIS_DECIMAL_TYPE = re.compile(r"^decimal(?:v3)?\s*\((\d+)\s*,\s*(\d+)\)$", re.IGNORECASE)
_DORIS_DATETIME_TYPE = re.compile(r"^datetime(?:v2)?(?:\((\d+)\))?$", re.IGNORECASE)
_DORIS_CHAR_TYPE = re.compile(r"^(char|varchar)\s*\((\d+)\)$", re.IGNORECASE)


def _is_sensitive_catalog_property(key: str) -> bool:
    normalized = "".join(char for char in key.casefold() if char.isalnum())
    return normalized.endswith(("user", "username")) or any(
        fragment in normalized for fragment in _SENSITIVE_CATALOG_PROPERTY_FRAGMENTS
    )


def _contains_embedded_credential(value: str) -> bool:
    return bool(_URI_USERINFO_PATTERN.search(value)) or any(
        _is_sensitive_catalog_property(match.group(1)) for match in _PROPERTY_ASSIGNMENT_PATTERN.finditer(value)
    )


def _filter_catalog_properties(value: dict[str, Any] | None) -> dict[str, str]:
    properties = freeze_properties(value)
    return {
        key: item
        for key, item in properties.items()
        if not _is_sensitive_catalog_property(key) and not _contains_embedded_credential(item)
    }


def _canonical_engine(value: str) -> str:
    normalized = value.strip().lower()
    return {
        "doris-instance": "doris",
        "mysql-instance": "mysql",
        "postgresql-database": "postgresql",
    }.get(normalized, normalized)


def _direct_catalog_properties(engine: str, database: str, transport: str = "sql") -> dict[str, str]:
    return {
        "engine": engine,
        "database": database,
        "metadataTransport": transport,
    }


def _metadata_name(value: Any, field: str) -> str:
    if value is None or str(value) == "":
        raise MetadataProviderError(ErrorClass.INVALID_REQUEST, f"{field} must not be empty")
    name = str(value)
    if any(ord(char) <= 31 or 127 <= ord(char) <= 159 for char in name):
        raise MetadataProviderError(ErrorClass.INVALID_REQUEST, f"invalid control character in metadata {field}")
    return name


def _metadata_mapping(message: str) -> MetadataProviderError:
    return MetadataProviderError(ErrorClass.MAPPING, message)


def _required_metadata_value(row: dict[str, Any], key: str, field: str) -> Any:
    if key not in row or row[key] is None or (isinstance(row[key], str) and row[key] == ""):
        raise _metadata_mapping(f"{field} is missing or empty")
    return row[key]


def _optional_metadata_text(row: dict[str, Any], key: str) -> str:
    if key not in row:
        raise _metadata_mapping(f"metadata result is missing required column '{key}'")
    return "" if row[key] is None else str(row[key])


def _optional_metadata_value(row: dict[str, Any], key: str) -> str | None:
    if key not in row:
        raise _metadata_mapping(f"metadata result is missing required column '{key}'")
    return None if row[key] is None else str(row[key])


def _required_metadata_int(row: dict[str, Any], key: str, field: str) -> int:
    value = _required_metadata_value(row, key, field)
    if isinstance(value, bool):
        raise _metadata_mapping(f"{field} is not an integer")
    try:
        result = int(value)
    except (TypeError, ValueError, OverflowError) as error:
        raise _metadata_mapping(f"{field} is not an integer") from error
    if isinstance(value, float) and value != result:
        raise _metadata_mapping(f"{field} is not an integer")
    return result


def _optional_metadata_int(row: dict[str, Any], key: str, field: str) -> int | None:
    if key not in row:
        raise _metadata_mapping(f"metadata result is missing required column '{key}'")
    value = row[key]
    if value is None:
        return None
    return _required_metadata_int(row, key, field)


def _required_metadata_bool(row: dict[str, Any], key: str, field: str) -> bool:
    value = _required_metadata_value(row, key, field)
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in {0, 1}:
        return bool(value)
    text = str(value).strip().casefold()
    if text in {"0", "false", "f", "no", "n"}:
        return False
    if text in {"1", "true", "t", "yes", "y"}:
        return True
    raise _metadata_mapping(f"{field} has an invalid boolean value")


def _required_metadata_nullable(row: dict[str, Any], key: str) -> bool:
    value = str(_required_metadata_value(row, key, "column nullable marker")).strip().upper()
    if value == "YES":
        return True
    if value == "NO":
        return False
    raise _metadata_mapping("column nullable marker is invalid")


def _normalize_metadata_table_type(value: Any) -> str | None:
    raw = str(value).strip().upper()
    if raw in {"BASE TABLE", "TABLE", "PARTITIONED TABLE", "FOREIGN", "FOREIGN TABLE"}:
        return "TABLE"
    if raw in {"VIEW", "MATERIALIZED VIEW"}:
        return "VIEW"
    if raw in {"SYSTEM VIEW", "LOCAL TEMPORARY", "GLOBAL TEMPORARY"}:
        return None
    raise _metadata_mapping(f"unsupported table type '{raw}'")


def _metadata_properties(row: dict[str, Any], mappings: tuple[tuple[str, str], ...]) -> dict[str, str]:
    result = {}
    for source, target in mappings:
        value = _optional_metadata_text(row, source)
        if value:
            result[target] = value
    return freeze_properties(result)


def _metadata_decimal_type(precision: int | None, scale: int | None) -> str:
    if precision is None and scale is None:
        return "decimal"
    if precision is None or scale is None or precision <= 0 or scale < 0 or scale > precision:
        raise _metadata_mapping("decimal precision or scale is invalid")
    return f"decimal({precision},{scale})"


def _metadata_time_type(name: str, precision: int | None) -> str:
    if precision is None:
        return name
    if not 0 <= precision <= 6:
        raise _metadata_mapping("time precision is invalid")
    return f"{name}({precision})"


def _metadata_sized_type(name: str, native: str, length: int | None) -> str:
    if length is not None:
        if length <= 0:
            raise _metadata_mapping(f"{name} length is invalid")
        return f"{name}({length})"
    match = re.match(rf"^{re.escape(name)}\((\d+)\)", native, re.IGNORECASE)
    if match:
        return f"{name}({match.group(1)})"
    if native.casefold().startswith(f"{name}("):
        raise _metadata_mapping(f"{name} length is invalid")
    return name


def _canonical_metadata_type(engine: str, row: dict[str, Any]) -> str:
    data_type = str(_required_metadata_value(row, "data_type", "column type")).strip()
    native = str(_required_metadata_value(row, "native_type", "native column type")).strip()
    base = data_type.casefold()
    native_lower = native.casefold()
    precision = _optional_metadata_int(row, "numeric_precision", "numeric precision")
    scale = _optional_metadata_int(row, "numeric_scale", "numeric scale")
    time_precision = _optional_metadata_int(row, "datetime_precision", "datetime precision")
    character_length = _optional_metadata_int(row, "character_maximum_length", "character length")

    if engine == "mysql":
        if base == "bit" and re.fullmatch(r"bit\(1\)", native_lower):
            return "boolean"
        if base == "bit":
            return "binary"
        if base == "tinyint":
            return "byte"
        if base == "smallint":
            return "short"
        if base in {"int", "integer", "mediumint"}:
            return "integer"
        if base == "bigint":
            return "long"
        if base == "float":
            return "float"
        if base in {"double", "real"}:
            return "double"
        if base in {"decimal", "numeric"}:
            return _metadata_decimal_type(precision, scale)
        if base == "date":
            return "date"
        if base == "time":
            return _metadata_time_type("time", time_precision)
        if base == "datetime":
            return _metadata_time_type("timestamp", time_precision)
        if base == "timestamp":
            return _metadata_time_type("timestamp_tz", time_precision)
        if base == "char":
            return _metadata_sized_type("char", native, character_length)
        if base == "varchar":
            return _metadata_sized_type("varchar", native, character_length)
        if base == "text":
            return "string"
        if base in {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}:
            return "binary"
        return native

    if base in {"user-defined", "domain"}:
        base = native_lower
    if base in {"boolean", "bool"}:
        return "boolean"
    if base in {"smallint", "int2"}:
        return "short"
    if base in {"integer", "int4"}:
        return "integer"
    if base in {"bigint", "int8"}:
        return "long"
    if base in {"real", "float4"}:
        return "float"
    if base in {"double precision", "float8"}:
        return "double"
    if base in {"numeric", "decimal"}:
        return _metadata_decimal_type(precision, scale)
    if base == "date":
        return "date"
    if base in {"time", "time without time zone"}:
        return _metadata_time_type("time", time_precision)
    if base in {"timestamp", "timestamp without time zone"}:
        return _metadata_time_type("timestamp", time_precision)
    if base in {"timestamp with time zone", "timestamptz"}:
        return _metadata_time_type("timestamp_tz", time_precision)
    if base in {"character varying", "varchar"}:
        return _metadata_sized_type("varchar", native, character_length)
    if base in {"character", "bpchar"}:
        return _metadata_sized_type("char", native, character_length)
    if base == "text":
        return "string"
    if base == "bytea":
        return "binary"
    return native


def _mysql_grant_scope(value: str) -> tuple[str, str] | None:
    target = value.strip()
    if target == "*.*":
        return "global", ""
    in_quote = False
    dot = -1
    index = 0
    while index < len(target):
        char = target[index]
        if char == "`":
            if in_quote and index + 1 < len(target) and target[index + 1] == "`":
                index += 1
            else:
                in_quote = not in_quote
        elif char == "." and not in_quote:
            dot = index
            break
        index += 1
    if dot < 0 or target[dot + 1 :].strip() != "*":
        return None
    raw_database = target[:dot].strip()
    quoted = raw_database.startswith("`") and raw_database.endswith("`")
    database = raw_database[1:-1].replace("``", "`") if quoted else raw_database
    if not database:
        raise _metadata_mapping("MySQL grant returned an empty database scope")
    if not quoted and any(char in database for char in "%_"):
        raise _metadata_mapping("MySQL wildcard database grant cannot be mapped safely")
    return "database", database


def _mysql_grant_privileges(value: str) -> set[str]:
    normalized = value.strip().upper()
    model = {"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE"}
    if normalized in {"ALL", "ALL PRIVILEGES"}:
        return model
    return {token.strip() for token in normalized.split(",") if token.strip() in model}


def _parse_mysql_grants(lines: list[str]) -> tuple[set[str], dict[str, set[str]], dict[str, set[str]]]:
    global_privileges: set[str] = set()
    database_privileges: dict[str, set[str]] = {}
    revoked: dict[str, set[str]] = {}
    grant_pattern = re.compile(r"^\s*GRANT\s+(.+?)\s+ON\s+(.+?)\s+TO\s+.+$", re.IGNORECASE | re.DOTALL)
    revoke_pattern = re.compile(r"^\s*REVOKE\s+(.+?)\s+ON\s+(.+?)\s+FROM\s+.+$", re.IGNORECASE | re.DOTALL)
    for line in lines:
        match = grant_pattern.match(line) or revoke_pattern.match(line)
        if not match:
            continue
        is_revoke = bool(revoke_pattern.match(line))
        scope = _mysql_grant_scope(match.group(2))
        if scope is None:
            continue
        privileges = _mysql_grant_privileges(match.group(1))
        if scope[0] == "global":
            if is_revoke:
                global_privileges -= privileges
            else:
                global_privileges |= privileges
        elif is_revoke:
            revoked.setdefault(scope[1], set()).update(privileges)
        else:
            database_privileges.setdefault(scope[1], set()).update(privileges)
    return global_privileges, database_privileges, revoked


def _escape_mysql_string(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "''")


def _mysql_quote(value: Any, field: str) -> str:
    safe = _metadata_name(value, field)
    return f"`{safe.replace('`', '``')}`"


def _mysql_type_metadata(native: str) -> tuple[str, int | None, int | None, int | None, int | None]:
    text = str(native).strip()
    if not text:
        raise _metadata_mapping("MySQL column type is empty")
    lowered = text.casefold()
    base = re.split(r"[\s(]", lowered, maxsplit=1)[0]
    precision = None
    scale = None
    time_precision = None
    character_length = None
    opening = lowered.find("(")
    if opening >= 0:
        closing = lowered.find(")", opening + 1)
        if closing < 0:
            raise _metadata_mapping("MySQL column type has an unterminated argument list")
        arguments = [item.strip() for item in lowered[opening + 1 : closing].split(",")]

        def parse_argument(value: str) -> int:
            if not re.fullmatch(r"\d+", value):
                raise _metadata_mapping("MySQL column type has an invalid numeric argument")
            return int(value)

        if base in {"decimal", "numeric"}:
            if len(arguments) != 2:
                raise _metadata_mapping("MySQL decimal type must contain precision and scale")
            precision = parse_argument(arguments[0])
            scale = parse_argument(arguments[1])
        elif base in {"time", "datetime", "timestamp"}:
            if len(arguments) != 1:
                raise _metadata_mapping("MySQL temporal type must contain one precision argument")
            time_precision = parse_argument(arguments[0])
        elif base in {"char", "varchar"}:
            if len(arguments) != 1:
                raise _metadata_mapping("MySQL character type must contain one length argument")
            character_length = parse_argument(arguments[0])
    return base, precision, scale, time_precision, character_length


def _normalize_mysql_column_rows(rows: list[dict[str, Any]], columns: list[str]) -> list[dict[str, Any]]:
    if not columns:
        raise _metadata_mapping("MySQL SHOW FULL COLUMNS returned no columns")
    result = []
    for index, row in enumerate(rows, 1):
        field = _metadata_name(_required_metadata_value(row, "field", "column name"), "column name")
        native_type = str(_required_metadata_value(row, "type", "column type"))
        base_type, precision, scale, time_precision, character_length = _mysql_type_metadata(native_type)
        nullable = str(_required_metadata_value(row, "null", "column nullable marker"))
        if "key" not in row:
            raise _metadata_mapping("column key marker is missing")
        key = str(row.get("key") or "")
        collation = str(row.get("collation") or "")
        character_set = collation.split("_", 1)[0] if collation else ""
        result.append(
            {
                "column_name": field,
                "data_type": base_type,
                "native_type": native_type,
                "is_nullable": nullable,
                "column_default": row.get("default"),
                "ordinal_position": index,
                "comment": str(row.get("comment") or ""),
                "extra": str(row.get("extra") or ""),
                "character_set_name": character_set,
                "collation_name": collation,
                "character_maximum_length": character_length,
                "numeric_precision": precision,
                "numeric_scale": scale,
                "datetime_precision": time_precision,
                "is_primary_key": key.strip().upper() == "PRI",
            }
        )
    return result


def _split_mysql_account_list(value: str) -> list[str]:
    result = []
    start = 0
    quote = None
    index = 0
    while index < len(value):
        character = value[index]
        if quote is not None:
            if character == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 1
                else:
                    quote = None
        elif character in {"`", "'"}:
            quote = character
        elif character == ",":
            part = value[start:index].strip()
            if not part:
                raise _metadata_mapping("MySQL CURRENT_ROLE returned an empty role")
            result.append(part)
            start = index + 1
        index += 1
    if quote is not None:
        raise _metadata_mapping("MySQL CURRENT_ROLE returned an unterminated role")
    part = value[start:].strip()
    if not part:
        raise _metadata_mapping("MySQL CURRENT_ROLE returned an empty role")
    result.append(part)
    return result


def _mysql_account_separator(value: str) -> int:
    quote = None
    separator = -1
    index = 0
    while index < len(value):
        character = value[index]
        if quote is not None:
            if character == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 1
                else:
                    quote = None
        elif character in {"`", "'"}:
            quote = character
        elif character == "@":
            if separator >= 0:
                raise _metadata_mapping("MySQL CURRENT_ROLE returned an invalid account")
            separator = index
        index += 1
    if quote is not None or separator <= 0 or separator + 1 >= len(value):
        raise _metadata_mapping("MySQL CURRENT_ROLE returned an invalid account")
    return separator


def _mysql_account_part(value: str, field: str) -> str:
    text = value.strip()
    if len(text) >= 2 and text[0] in {"`", "'"} and text[-1] == text[0]:
        quote = text[0]
        text = text[1:-1].replace(quote * 2, quote)
    elif "`" in text or "'" in text:
        raise _metadata_mapping("MySQL CURRENT_ROLE returned an invalid account part")
    return _metadata_name(text, field)


def _mysql_active_roles(value: str) -> list[tuple[str, str]]:
    if value.strip().casefold() == "none":
        return []
    roles = []
    for part in _split_mysql_account_list(value):
        separator = _mysql_account_separator(part)
        roles.append(
            (
                _mysql_account_part(part[:separator], "MySQL role name"),
                _mysql_account_part(part[separator + 1 :], "MySQL role host"),
            )
        )
    return roles


def _classify_metadata_error(error: BaseException) -> MetadataProviderError:
    if isinstance(error, MetadataProviderError):
        return error
    errno, _, _ = _mysql_error_details(error)
    if errno == 1045:
        return MetadataProviderError(ErrorClass.AUTHENTICATION, str(error))
    if errno in {1044, 1142, 1227}:
        return MetadataProviderError(ErrorClass.PERMISSION, str(error))
    text = str(error).casefold()
    if any(
        fragment in text
        for fragment in (
            "permission denied",
            "command denied",
            "access denied",
            "insufficient privilege",
            "not enough privilege",
        )
    ):
        return MetadataProviderError(ErrorClass.PERMISSION, str(error))
    return classify_error(error)


def _doris_segment(value: str | None, field: str) -> str:
    if value is None or value == "":
        raise MetadataProviderError(ErrorClass.INVALID_REQUEST, f"{field} must not be empty")
    if any(ord(char) <= 31 or 127 <= ord(char) <= 159 for char in value):
        raise MetadataProviderError(ErrorClass.INVALID_REQUEST, f"invalid control character in Doris {field}")
    return value


def _doris_quote(value: str | None, field: str) -> str:
    return f"`{_doris_segment(value, field).replace('`', '``')}`"


def _doris_database(database: str) -> str:
    return f"{_doris_quote('internal', 'catalog')}.{_doris_quote(database, 'database')}"


def _doris_name(database: str, table: str) -> str:
    return f"{_doris_database(database)}.{_doris_quote(table, 'table')}"


def _normalize_doris_type(value: str) -> str:
    text = value.strip()
    lowered = text.lower()
    if lowered in {"boolean", "tinyint(1)"}:
        return "boolean"
    integer = _DORIS_INTEGER_TYPE.fullmatch(text)
    if integer:
        return {
            "tinyint": "byte",
            "smallint": "short",
            "int": "integer",
            "integer": "integer",
            "bigint": "long",
        }[integer.group(1).lower()]
    if lowered in {"float", "double"}:
        return lowered
    decimal = _DORIS_DECIMAL_TYPE.fullmatch(text)
    if decimal:
        return f"decimal({decimal.group(1)},{decimal.group(2)})"
    if lowered == "date":
        return "date"
    date_time = _DORIS_DATETIME_TYPE.fullmatch(text)
    if date_time:
        return f"timestamp({date_time.group(1) or '0'})"
    char_type = _DORIS_CHAR_TYPE.fullmatch(text)
    if char_type:
        return f"{char_type.group(1).lower()}({char_type.group(2)})"
    if lowered in {"string", "text"}:
        return "string"
    return text


def _doris_mapping(message: str) -> MetadataProviderError:
    return MetadataProviderError(ErrorClass.MAPPING, message)


def _required_doris_value(row: dict[str, Any], key: str, context: str) -> Any:
    if key not in row or row[key] is None or str(row[key]) == "":
        raise _doris_mapping(f"{context} is missing or empty")
    return row[key]


def _grant_text(row: dict[str, Any], key: str) -> str | None:
    if key not in row:
        raise _doris_mapping(f"SHOW GRANTS is missing required column '{key}'")
    value = row[key]
    if value is None:
        return None
    text = str(value).strip()
    return None if not text or text.casefold() == "null" else text


def _grant_tokens(value: str, field: str) -> set[str]:
    tokens = [token.strip() for token in value.split(",")]
    if any(not token for token in tokens):
        raise _doris_mapping(f"Malformed {field} privilege token")
    return {token.upper() for token in tokens}


def _scoped_grants(value: str | None, field: str) -> dict[str, set[str]]:
    result: dict[str, set[str]] = {}
    if value is None:
        return result
    for entry in value.split(";"):
        separator = entry.rfind(": ")
        if separator <= 0 or separator + 2 >= len(entry):
            raise _doris_mapping(f"Malformed {field} scope entry")
        scope = entry[:separator].strip()
        if not scope:
            raise _doris_mapping(f"Malformed {field} scope entry")
        result.setdefault(scope, set()).update(_grant_tokens(entry[separator + 2 :], field))
    return result


def _database_privileges(
    catalog: str,
    databases: list[str],
    row: dict[str, Any],
) -> list[DatabasePrivilegeMetadata]:
    global_text = _grant_text(row, "globalprivs")
    global_tokens = set() if global_text is None else _grant_tokens(global_text, "GlobalPrivs")
    catalog_grants = _scoped_grants(_grant_text(row, "catalogprivs"), "CatalogPrivs")
    database_grants = _scoped_grants(_grant_text(row, "databaseprivs"), "DatabasePrivs")
    internal: set[str] = set()
    for scope, tokens in catalog_grants.items():
        if scope.casefold() == "internal":
            internal.update(tokens)
    global_select = "SELECT_PRIV" in global_tokens or "ADMIN_PRIV" in global_tokens
    global_load = "LOAD_PRIV" in global_tokens or "ADMIN_PRIV" in global_tokens
    result = []
    for database in sorted(databases):
        scoped = database_grants.get(f"internal.{database}", set())
        can_select = global_select or "SELECT_PRIV" in internal or "SELECT_PRIV" in scoped
        can_load = global_load or "LOAD_PRIV" in internal or "LOAD_PRIV" in scoped
        result.append(
            DatabasePrivilegeMetadata(
                catalog,
                database,
                can_select,
                can_load,
                can_select and can_load,
                can_load,
                None,
                None,
            )
        )
    return result


def _mysql_error_details(error: BaseException) -> tuple[int | None, str | None, str]:
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        errno = getattr(current, "errno", None)
        sqlstate = getattr(current, "sqlstate", None)
        if errno is not None:
            message = getattr(current, "msg", "")
            return (
                int(errno),
                None if sqlstate is None else str(sqlstate),
                message if isinstance(message, str) else "",
            )
        current = current.__cause__ or current.__context__
    return None, None, ""


def _classify_doris_error(error: BaseException) -> MetadataProviderError:
    errno, _, _ = _mysql_error_details(error)
    if errno == 1045:
        return MetadataProviderError(ErrorClass.AUTHENTICATION, str(error))
    if errno in {1044, 1142, 1227}:
        return MetadataProviderError(ErrorClass.PERMISSION, str(error))
    if errno in {1049, 1146}:
        return MetadataProviderError(ErrorClass.NOT_FOUND, str(error))
    return classify_error(error)


def _is_view_comment_permission_error(error: BaseException) -> bool:
    errno, sqlstate, message = _mysql_error_details(error)
    return (errno == 1142 and sqlstate == "42000") or (
        errno == 1105
        and sqlstate == "HY000"
        and message.startswith("errCode = 2, detailMessage = SHOW CREATE TABLE command denied to user '")
    )


class SqlMetadataProvider(MetadataProvider):
    """Predefined read-only metadata SQL using BaseConnector and its shared pool."""

    def __init__(
        self,
        connector: BaseConnector,
        engine: str,
        logical_catalog: str,
        default_schema: str | None = None,
    ) -> None:
        normalized = engine.strip().lower()
        if normalized not in {
            "doris",
            "doris-instance",
            "mysql",
            "mysql-instance",
            "postgresql",
            "postgresql-database",
        }:
            raise ValueError(f"unsupported SQL metadata engine: {engine}")
        self.connector = connector
        self._engine = _canonical_engine(normalized)
        self._doris_instance = normalized in {"doris", "doris-instance"}
        self._mysql_instance = normalized in {"mysql", "mysql-instance"}
        self._postgresql_database = normalized in {"postgresql", "postgresql-database"}
        self.logical_catalog = validate_logical_catalog(logical_catalog)
        self.default_schema = (
            _doris_segment(default_schema, "schema")
            if default_schema and self.engine == "doris"
            else validate_identifier(default_schema, "schema")
            if default_schema and not (self._mysql_instance or self._postgresql_database)
            else None
        )

    @property
    def source(self) -> MetadataSource:
        return MetadataSource.JDBC

    @property
    def engine(self) -> str:
        return self._engine

    def list_catalogs(self) -> list[CatalogMetadata]:
        return [
            CatalogMetadata(
                self.logical_catalog,
                catalog_type="RELATIONAL",
                provider=self.engine,
                properties=self.get_catalog_properties(self.logical_catalog),
            )
        ]

    def list_schemas(self, catalog: str, include_system_schemas: bool = True) -> list[SchemaMetadata]:
        self._require_catalog(catalog)
        if self.engine == "doris" and self._doris_instance:
            result = []
            for row in self._doris_query("SHOW DATABASES FROM `internal`"):
                name = _doris_segment(str(next(iter(row.values()), "")), "database")
                if include_system_schemas or not is_system_schema(self.engine, name):
                    result.append(SchemaMetadata(catalog, name))
            return sorted(result, key=lambda item: item.name)
        if self._mysql_instance:
            rows, columns = self._metadata_query(
                "SHOW DATABASES",
                operation="MySQL SHOW DATABASES",
                required=(),
            )
            if not columns:
                raise _metadata_mapping("MySQL SHOW DATABASES returned no columns")
            database_column = columns[0]
            result = []
            for row in rows:
                name = _metadata_name(_required_metadata_value(row, database_column, "schema name"), "schema name")
                if include_system_schemas or not is_system_schema(self.engine, name):
                    result.append(SchemaMetadata(catalog, name))
            return sorted(result, key=lambda item: item.name)
        if self._postgresql_database:
            rows, _ = self._metadata_query(
                "SELECT schema_name AS schema_name FROM information_schema.schemata ORDER BY schema_name",
                operation="PostgreSQL schemata",
                required=("schema_name",),
            )
            result = []
            for row in rows:
                name = _metadata_name(_required_metadata_value(row, "schema_name", "schema name"), "schema name")
                if include_system_schemas or not is_system_schema(self.engine, name):
                    result.append(SchemaMetadata(catalog, name))
            return sorted(result, key=lambda item: item.name)
        if self.default_schema:
            return [SchemaMetadata(catalog, self.default_schema)]
        if self.engine == "doris":
            database = self._require_schema_scope(getattr(self.connector.config, "database", ""))
            return [SchemaMetadata(catalog, database)]
        if self.engine == "mysql":
            database = self._require_schema_scope(getattr(self.connector.config, "database", ""))
            return [SchemaMetadata(catalog, database)]
        sql = "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name"
        return [
            SchemaMetadata(catalog, str(row["schema_name"]))
            for row in self._query(sql)
            if include_system_schemas or not is_system_schema(self.engine, str(row["schema_name"]))
        ]

    def list_tables(self, catalog: str, schema: str) -> list[TableMetadata]:
        self._require_catalog(catalog)
        if self.engine == "doris":
            return [
                replace(table, comment=self._doris_table_comment(table))
                for table in self._doris_raw_tables(catalog, schema)
            ]
        if self._mysql_instance or self._postgresql_database:
            return self._list_expanded_tables(catalog, schema)
        safe_schema = validate_identifier(schema, "schema")
        self._require_schema_scope(safe_schema)
        if self.engine == "mysql":
            return self._list_mysql_expanded_tables(catalog, safe_schema)
        else:
            sql = (
                "SELECT t.table_name, t.table_type, "
                "COALESCE(pg_catalog.obj_description(c.oid), '') AS table_comment "
                "FROM information_schema.tables t "
                "LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = t.table_schema "
                "LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name "
                "WHERE t.table_schema = %s ORDER BY t.table_name"
            )
        return [
            TableMetadata(
                catalog,
                safe_schema,
                str(row["table_name"]),
                table_type=str(row.get("table_type") or "TABLE"),
                comment=str(row.get("table_comment") or ""),
            )
            for row in self._query(sql, (safe_schema,))
        ]

    def load_table(self, catalog: str, schema: str, table: str) -> TableMetadata:
        self._require_catalog(catalog)
        if self.engine == "doris":
            safe_schema = self._require_schema_scope(_doris_segment(schema, "database"))
            safe_table = _doris_segment(table, "table")
            table_info = next(
                (item for item in self._doris_raw_tables(catalog, safe_schema) if item.name == safe_table),
                None,
            )
            if table_info is None:
                raise MetadataProviderError(
                    ErrorClass.NOT_FOUND,
                    f"Table '{safe_schema}.{safe_table}' does not exist",
                )
            rows = self._doris_query(f"SHOW FULL COLUMNS FROM {_doris_name(safe_schema, safe_table)}")
            if not rows:
                raise _doris_mapping(f"SHOW FULL COLUMNS returned no columns for '{safe_schema}.{safe_table}'")
            columns = tuple(self._doris_column(row, index) for index, row in enumerate(rows, 1))
            return replace(
                table_info,
                comment=self._doris_table_comment(table_info),
                columns=columns,
            )
        if self._mysql_instance or self._postgresql_database:
            return self._load_expanded_table(catalog, schema, table)
        safe_schema = validate_identifier(schema, "schema")
        safe_table = validate_identifier(table, "table")
        listed = self.list_tables(catalog, safe_schema)
        table_info = next((item for item in listed if item.name == safe_table), None)
        if table_info is None:
            raise MetadataProviderError(ErrorClass.NOT_FOUND, f"Table '{safe_schema}.{safe_table}' does not exist")

        if self.engine != "mysql":
            column_sql = (
                "SELECT cols.column_name, "
                "CASE WHEN cols.data_type = 'USER-DEFINED' THEN cols.udt_name ELSE cols.data_type END "
                "AS data_type, cols.is_nullable, cols.column_default, cols.ordinal_position, "
                "COALESCE(pg_catalog.col_description(pc.oid, cols.ordinal_position), '') AS comment, "
                "'' AS extra, EXISTS ("
                "SELECT 1 FROM information_schema.table_constraints tc "
                "JOIN information_schema.key_column_usage kcu "
                "ON kcu.constraint_name = tc.constraint_name "
                "AND kcu.constraint_schema = tc.constraint_schema "
                "AND kcu.table_schema = tc.table_schema AND kcu.table_name = tc.table_name "
                "WHERE tc.constraint_type = 'PRIMARY KEY' "
                "AND kcu.table_schema = cols.table_schema AND kcu.table_name = cols.table_name "
                "AND kcu.column_name = cols.column_name) AS is_primary_key "
                "FROM information_schema.columns cols "
                "JOIN pg_catalog.pg_namespace pn ON pn.nspname = cols.table_schema "
                "JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.oid AND pc.relname = cols.table_name "
                "WHERE cols.table_schema = %s AND cols.table_name = %s "
                "ORDER BY cols.ordinal_position"
            )
        else:
            return self._load_expanded_table(catalog, safe_schema, safe_table)
        columns = []
        for row in self._query(column_sql, (safe_schema, safe_table)):
            name = str(row["column_name"])
            columns.append(
                ColumnMetadata(
                    name=name,
                    data_type=str(row.get("data_type") or ""),
                    nullable=str(row.get("is_nullable") or "").upper() == "YES",
                    comment=str(row.get("comment") or ""),
                    ordinal_position=int(row.get("ordinal_position") or 0),
                    default_value=(None if row.get("column_default") is None else str(row["column_default"])),
                    is_primary_key=str(row.get("is_primary_key") or "").lower() in {"1", "true", "t", "yes"},
                    properties=freeze_properties(
                        {
                            "extra": row.get("extra"),
                        }
                    ),
                )
            )
        return TableMetadata(**{**table_info.__dict__, "columns": tuple(columns)})

    def _list_expanded_tables(
        self,
        catalog: str,
        schema: str,
        connection: Any | None = None,
        table: str | None = None,
    ) -> list[TableMetadata]:
        safe_schema = _metadata_name(schema, "schema")
        if self._mysql_instance:
            return self._list_mysql_expanded_tables(catalog, safe_schema, connection, table=table)
        sql = (
            "SELECT t.table_name, t.table_type, "
            "COALESCE(pg_catalog.obj_description(c.oid), '') AS table_comment, "
            "'' AS table_engine, '' AS table_collation "
            "FROM information_schema.tables t "
            "LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = t.table_schema "
            "LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name "
            "WHERE t.table_schema = %s"
            + (" AND t.table_name = %s" if table is not None else "")
            + " ORDER BY t.table_name"
        )
        required = ("table_name", "table_type", "table_comment", "table_engine", "table_collation")
        rows, _ = self._metadata_query(
            sql,
            (safe_schema,) if table is None else (safe_schema, table),
            operation="metadata tables",
            required=required,
            connection=connection,
        )
        result = []
        for row in rows:
            name = _metadata_name(_required_metadata_value(row, "table_name", "table name"), "table name")
            table_type = _normalize_metadata_table_type(_required_metadata_value(row, "table_type", "table type"))
            if table_type is None:
                continue
            properties = _metadata_properties(
                row,
                (
                    ("table_engine", "engine"),
                    ("table_collation", "collation"),
                ),
            )
            properties["nativeTableType"] = str(row["table_type"])
            result.append(
                TableMetadata(
                    catalog,
                    safe_schema,
                    name,
                    table_type=table_type,
                    comment=_optional_metadata_text(row, "table_comment"),
                    properties=freeze_properties(properties),
                )
            )
        return sorted(result, key=lambda item: item.name)

    def _list_mysql_expanded_tables(
        self,
        catalog: str,
        schema: str,
        connection: Any | None = None,
        table: str | None = None,
    ) -> list[TableMetadata]:
        safe_schema = _metadata_name(schema, "schema")
        quoted_schema = _mysql_quote(safe_schema, "schema")
        table_rows, table_columns = self._metadata_query(
            f"SHOW FULL TABLES FROM {quoted_schema}",
            operation="MySQL SHOW FULL TABLES",
            required=("table_type",),
            connection=connection,
        )
        name_column = next((column for column in table_columns if column != "table_type"), None)
        if not name_column:
            raise _metadata_mapping("MySQL SHOW FULL TABLES returned no table-name column")

        status_rows, _ = self._metadata_query(
            f"SHOW TABLE STATUS FROM {quoted_schema}",
            operation="MySQL SHOW TABLE STATUS",
            required=("name", "engine", "collation", "comment"),
            connection=connection,
        )
        status_by_name: dict[str, dict[str, Any]] = {}
        for row in status_rows:
            name = _metadata_name(_required_metadata_value(row, "name", "table status name"), "table name")
            if name in status_by_name:
                raise _metadata_mapping(f"MySQL SHOW TABLE STATUS returned duplicate table '{name}'")
            status_by_name[name] = row

        result = []
        for row in table_rows:
            name = _metadata_name(_required_metadata_value(row, name_column, "table name"), "table name")
            if table is not None and name != table:
                continue
            raw_type = str(_required_metadata_value(row, "table_type", "table type"))
            table_type = _normalize_metadata_table_type(raw_type)
            if table_type is None:
                continue
            status = status_by_name.get(name, {})
            properties = {"nativeTableType": raw_type}
            if status.get("engine") not in {None, ""}:
                properties["engine"] = str(status["engine"])
            if status.get("collation") not in {None, ""}:
                properties["collation"] = str(status["collation"])
            result.append(
                TableMetadata(
                    catalog,
                    safe_schema,
                    name,
                    table_type=table_type,
                    comment=str(status.get("comment") or ""),
                    properties=freeze_properties(properties),
                )
            )
        return sorted(result, key=lambda item: item.name)

    def _read_mysql_expanded_columns(
        self,
        schema: str,
        table: str,
        connection: Any | None = None,
    ) -> list[dict[str, Any]]:
        quoted_schema = _mysql_quote(schema, "schema")
        quoted_table = _mysql_quote(table, "table")
        rows, columns = self._metadata_query(
            f"SHOW FULL COLUMNS FROM {quoted_table} FROM {quoted_schema}",
            operation="MySQL SHOW FULL COLUMNS",
            required=("field", "type", "collation", "null", "key", "default", "extra", "comment"),
            connection=connection,
        )
        return _normalize_mysql_column_rows(rows, columns)

    def _load_expanded_table(self, catalog: str, schema: str, table: str) -> TableMetadata:
        safe_schema = _metadata_name(schema, "schema")
        safe_table = _metadata_name(table, "table")
        with self.connector._metadata_connection() as connection:
            if self._mysql_instance:
                table_info = next(
                    (
                        item
                        for item in self._list_mysql_expanded_tables(catalog, safe_schema, connection, table=safe_table)
                        if item.name == safe_table
                    ),
                    None,
                )
                if table_info is None:
                    raise MetadataProviderError(
                        ErrorClass.NOT_FOUND,
                        f"Table '{safe_schema}.{safe_table}' does not exist",
                    )
                rows = self._read_mysql_expanded_columns(safe_schema, safe_table, connection)
                columns = []
                for row in rows:
                    name = _metadata_name(_required_metadata_value(row, "column_name", "column name"), "column name")
                    ordinal = _required_metadata_int(row, "ordinal_position", "column ordinal")
                    if ordinal <= 0:
                        raise _metadata_mapping("column ordinal must be positive")
                    columns.append(
                        ColumnMetadata(
                            name=name,
                            data_type=_canonical_metadata_type(self.engine, row),
                            nullable=_required_metadata_nullable(row, "is_nullable"),
                            comment=_optional_metadata_text(row, "comment"),
                            ordinal_position=ordinal,
                            default_value=_optional_metadata_value(row, "column_default"),
                            is_primary_key=_required_metadata_bool(row, "is_primary_key", "primary key marker"),
                            properties=_metadata_properties(
                                row,
                                (
                                    ("native_type", "nativeType"),
                                    ("extra", "extra"),
                                    ("character_set_name", "characterSet"),
                                    ("collation_name", "collation"),
                                ),
                            ),
                        )
                    )
                return replace(
                    table_info, columns=tuple(sorted(columns, key=lambda item: (item.ordinal_position, item.name)))
                )
            table_info = next(
                (
                    item
                    for item in self._list_expanded_tables(catalog, safe_schema, connection, table=safe_table)
                    if item.name == safe_table
                ),
                None,
            )
            if table_info is None:
                raise MetadataProviderError(
                    ErrorClass.NOT_FOUND,
                    f"Table '{safe_schema}.{safe_table}' does not exist",
                )
            if self._mysql_instance:
                raise AssertionError("MySQL expanded path must return above")
            else:
                column_sql = (
                    "SELECT c.column_name AS column_name, c.data_type AS data_type, "
                    "c.udt_schema AS udt_schema, c.udt_name AS native_type, "
                    "c.domain_schema AS domain_schema, c.domain_name AS domain_name, "
                    "c.is_nullable AS is_nullable, c.column_default AS column_default, "
                    "c.ordinal_position AS ordinal_position, "
                    "COALESCE(pg_catalog.col_description(pc.oid, pca.attnum), '') AS comment, "
                    "'' AS extra, c.character_maximum_length AS character_maximum_length, "
                    "c.numeric_precision AS numeric_precision, c.numeric_scale AS numeric_scale, "
                    "c.datetime_precision AS datetime_precision, "
                    "EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con "
                    "JOIN pg_catalog.pg_attribute pa ON pa.attrelid = con.conrelid "
                    "AND pa.attnum = ANY(con.conkey) "
                    "WHERE con.contype = 'p' AND con.conrelid = pc.oid "
                    "AND pa.attnum = c.ordinal_position) AS is_primary_key "
                    "FROM information_schema.columns c "
                    "JOIN pg_catalog.pg_namespace pn ON pn.nspname = c.table_schema "
                    "JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.oid "
                    "AND pc.relname = c.table_name "
                    "LEFT JOIN pg_catalog.pg_attribute pca ON pca.attrelid = pc.oid "
                    "AND pca.attnum = c.ordinal_position AND NOT pca.attisdropped "
                    "WHERE c.table_schema = %s AND c.table_name = %s ORDER BY c.ordinal_position"
                )
                required = (
                    "column_name",
                    "data_type",
                    "udt_schema",
                    "native_type",
                    "domain_schema",
                    "domain_name",
                    "is_nullable",
                    "column_default",
                    "ordinal_position",
                    "comment",
                    "extra",
                    "character_maximum_length",
                    "numeric_precision",
                    "numeric_scale",
                    "datetime_precision",
                    "is_primary_key",
                )
            rows, _ = self._metadata_query(
                column_sql,
                (safe_schema, safe_table),
                operation="metadata columns",
                required=required,
                connection=connection,
            )
            columns = []
            for row in rows:
                name = _metadata_name(_required_metadata_value(row, "column_name", "column name"), "column name")
                ordinal = _required_metadata_int(row, "ordinal_position", "column ordinal")
                if ordinal <= 0:
                    raise _metadata_mapping("column ordinal must be positive")
                property_mappings = (
                    (
                        ("native_type", "nativeType"),
                        ("extra", "extra"),
                        ("character_set_name", "characterSet"),
                        ("collation_name", "collation"),
                    )
                    if self._mysql_instance
                    else (
                        ("udt_schema", "udtSchema"),
                        ("native_type", "udtName"),
                        ("domain_schema", "domainSchema"),
                        ("domain_name", "domainName"),
                        ("extra", "extra"),
                    )
                )
                columns.append(
                    ColumnMetadata(
                        name=name,
                        data_type=_canonical_metadata_type(self.engine, row),
                        nullable=_required_metadata_nullable(row, "is_nullable"),
                        comment=_optional_metadata_text(row, "comment"),
                        ordinal_position=ordinal,
                        default_value=_optional_metadata_value(row, "column_default"),
                        is_primary_key=_required_metadata_bool(row, "is_primary_key", "primary key marker"),
                        properties=_metadata_properties(row, property_mappings),
                    )
                )
            return replace(
                table_info, columns=tuple(sorted(columns, key=lambda item: (item.ordinal_position, item.name)))
            )

    def get_catalog_properties(self, catalog: str) -> dict[str, str]:
        self._require_catalog(catalog)
        config = self.connector.config
        return _direct_catalog_properties(self.engine, getattr(config, "database", ""))

    def list_database_privileges(self, catalog: str) -> list[DatabasePrivilegeMetadata]:
        self._require_catalog(catalog)
        if self._mysql_instance:
            with self.connector._metadata_connection() as connection:
                schema_rows, schema_columns = self._metadata_query(
                    "SHOW DATABASES",
                    operation="MySQL SHOW DATABASES",
                    required=(),
                    connection=connection,
                )
                schemas = []
                schema_column = schema_columns[0] if schema_columns else None
                if schema_column is None:
                    raise _metadata_mapping("MySQL SHOW DATABASES returned no columns")
                for row in schema_rows:
                    schema = _metadata_name(
                        _required_metadata_value(row, schema_column, "schema name"),
                        "schema name",
                    )
                    if schema.casefold() not in {
                        "information_schema",
                        "mysql",
                        "performance_schema",
                        "sys",
                    }:
                        schemas.append(schema)
                role_rows, role_columns = self._metadata_query(
                    "SELECT CURRENT_ROLE() AS current_role",
                    operation="MySQL CURRENT_ROLE",
                    required=("current_role",),
                    connection=connection,
                )
                if len(role_rows) != 1 or not role_columns:
                    raise _metadata_mapping("MySQL CURRENT_ROLE returned an invalid result")
                current_role = str(_required_metadata_value(role_rows[0], role_columns[0], "current role"))
                roles = _mysql_active_roles(current_role)
                using = ", ".join(
                    f"'{_escape_mysql_string(role)}'@'{_escape_mysql_string(host)}'" for role, host in roles
                )
                grants_sql = "SHOW GRANTS" if not using else f"SHOW GRANTS FOR CURRENT_USER USING {using}"
                grant_rows, grant_columns = self._metadata_query(
                    grants_sql,
                    operation="MySQL SHOW GRANTS",
                    required=(),
                    connection=connection,
                )
                lines = []
                if not grant_columns:
                    raise _metadata_mapping("MySQL SHOW GRANTS returned no columns")
                grant_column = grant_columns[0]
                for row in grant_rows:
                    line = row.get(grant_column)
                    if line is None or str(line) == "":
                        raise _metadata_mapping("MySQL SHOW GRANTS returned an empty grant row")
                    lines.append(str(line))
            global_privileges, database_privileges, revoked = _parse_mysql_grants(lines)
            result = []
            for schema in sorted(set(schemas)):
                effective = (global_privileges - revoked.get(schema, set())) | database_privileges.get(schema, set())
                result.append(
                    DatabasePrivilegeMetadata(
                        catalog,
                        schema,
                        can_select="SELECT" in effective,
                        can_insert="INSERT" in effective,
                        can_update="UPDATE" in effective,
                        can_delete="DELETE" in effective,
                        can_create_table="CREATE" in effective,
                    )
                )
            return result
        if self._postgresql_database:
            with self.connector._metadata_connection() as connection:
                rows, _ = self._metadata_query(
                    "SELECT schema_name AS schema_name, "
                    "has_schema_privilege(current_user, schema_name, 'CREATE') AS can_create "
                    "FROM information_schema.schemata "
                    "WHERE schema_name NOT IN ('information_schema','pg_catalog','pg_toast') "
                    "ORDER BY schema_name",
                    operation="PostgreSQL schema privileges",
                    required=("schema_name", "can_create"),
                    connection=connection,
                )
            result = []
            for row in rows:
                name = _metadata_name(_required_metadata_value(row, "schema_name", "schema name"), "schema name")
                if not is_system_schema(self.engine, name):
                    result.append(
                        DatabasePrivilegeMetadata(
                            catalog,
                            name,
                            can_create_table=_required_metadata_bool(row, "can_create", "schema CREATE privilege"),
                        )
                    )
            return result
        if self.engine != "doris" or not self._doris_instance:
            return [
                DatabasePrivilegeMetadata(catalog, schema.name)
                for schema in self.list_schemas(catalog, include_system_schemas=False)
            ]
        databases = [schema.name for schema in self.list_schemas(catalog, include_system_schemas=False)]
        rows = self._doris_query("SHOW GRANTS")
        if len(rows) != 1:
            raise _doris_mapping(f"SHOW GRANTS returned {len(rows)} rows; expected exactly one")
        return _database_privileges(catalog, databases, rows[0])

    def _doris_raw_tables(self, catalog: str, schema: str) -> list[TableMetadata]:
        safe_schema = self._require_schema_scope(_doris_segment(schema, "database"))
        result = []
        for row in self._doris_query(f"SHOW FULL TABLES FROM {_doris_database(safe_schema)}"):
            name = _doris_segment(str(next(iter(row.values()), "")), "table")
            native_type = str(_required_doris_value(row, "table_type", "SHOW FULL TABLES Table_type"))
            if self._doris_instance:
                properties = {"dorisNativeTableType": native_type}
                inverted = row.get("inverted_index_storage_format")
                if inverted is not None and str(inverted) != "":
                    properties["dorisInvertedIndexStorageFormat"] = str(inverted)
                storage = None if row.get("storage_format") in {None, ""} else str(row["storage_format"])
                table_type = "TABLE" if native_type.upper() == "BASE TABLE" else native_type.upper()
            else:
                properties = {}
                storage = None
                table_type = native_type
            result.append(
                TableMetadata(
                    catalog,
                    safe_schema,
                    name,
                    table_type=table_type,
                    storage_format=storage,
                    properties=properties,
                )
            )
        return sorted(result, key=lambda item: item.name)

    def _doris_column(self, row: dict[str, Any], ordinal: int) -> ColumnMetadata:
        name = _doris_segment(str(_required_doris_value(row, "field", "SHOW FULL COLUMNS Field")), "column")
        native_type = str(_required_doris_value(row, "type", "SHOW FULL COLUMNS Type"))
        nullable_value = str(_required_doris_value(row, "null", "SHOW FULL COLUMNS Null")).upper()
        if nullable_value not in {"YES", "NO"}:
            raise _doris_mapping(f"Unsupported Doris nullable value '{nullable_value}' for column '{name}'")
        if self._doris_instance:
            properties = {"dorisNativeType": native_type}
            if row.get("key") not in {None, ""}:
                properties["dorisColumnKey"] = str(row["key"])
            if row.get("extra") not in {None, ""}:
                properties["extra"] = str(row["extra"])
            data_type = _normalize_doris_type(native_type)
        else:
            properties = freeze_properties({"extra": row.get("extra")})
            data_type = native_type
        key_tokens = {token.strip().upper() for token in str(row.get("key") or "").split(",") if token.strip()}
        default_value = None if row.get("default") is None else str(row["default"])
        return ColumnMetadata(
            name,
            data_type,
            nullable_value == "YES",
            str(row.get("comment") or ""),
            ordinal,
            default_value,
            "PRI" in key_tokens if not self._doris_instance else False,
            properties=properties,
        )

    def _doris_table_comment(self, table: TableMetadata) -> str:
        is_view = table.table_type.upper() == "VIEW"
        operation = "VIEW" if is_view else "TABLE"
        column = "create view" if is_view else "create table"
        try:
            rows = self._doris_query(f"SHOW CREATE {operation} {_doris_name(table.schema, table.name)}")
        except MetadataProviderError as error:
            if is_view and _is_view_comment_permission_error(error):
                return ""
            raise
        if len(rows) != 1:
            raise _doris_mapping(f"SHOW CREATE {operation} returned {len(rows)} rows; expected exactly one")
        ddl = str(_required_doris_value(rows[0], column, f"SHOW CREATE {operation} {column}"))
        return _extract_table_comment(ddl) or ""

    def _doris_query(self, sql: str) -> list[dict[str, Any]]:
        try:
            rows, _, _ = self.connector.execute_query(sql, params=None)
            normalized = []
            for row in rows:
                if not isinstance(row, dict):
                    raise _doris_mapping("Doris metadata row is not a mapping")
                normalized.append({str(key).lower(): value for key, value in row.items()})
            return normalized
        except MetadataProviderError:
            raise
        except Exception as error:
            raise _classify_doris_error(error) from error

    def _query(self, sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
        try:
            rows, _, _ = self.connector.execute_query(sql, params=params)
            return rows
        except Exception as error:
            raise classify_error(error) from error

    def _metadata_query(
        self,
        sql: str,
        params: tuple[Any, ...] | None = None,
        *,
        operation: str,
        required: tuple[str, ...],
        connection: Any | None = None,
    ) -> tuple[list[dict[str, Any]], list[str]]:
        try:
            if connection is None:
                rows, columns, _ = self.connector.execute_query(sql, params=params)
            else:
                rows, columns, _ = self.connector._execute_query_on_connection(connection, sql, params=params)
            labels = []
            for index, value in enumerate(columns or [], 1):
                label = str(value).strip().casefold()
                if not label:
                    raise _metadata_mapping(f"{operation} returned an empty column label at position {index}")
                labels.append(label)
            seen_labels = set()
            duplicates = set()
            for label in labels:
                if label in seen_labels:
                    duplicates.add(label)
                else:
                    seen_labels.add(label)
            duplicates = sorted(duplicates)
            if duplicates:
                raise _metadata_mapping(f"{operation} returned duplicate columns: {', '.join(duplicates)}")
            normalized_required = tuple(dict.fromkeys(key.casefold() for key in required))
            missing = [key for key in normalized_required if key not in labels]
            if missing:
                raise _metadata_mapping(f"{operation} is missing required columns: {', '.join(missing)}")
            result = []
            for raw_row in rows or []:
                if not isinstance(raw_row, dict):
                    raise _metadata_mapping(f"{operation} returned a non-mapping row")
                row = {}
                for key, value in raw_row.items():
                    normalized_key = str(key).strip().casefold()
                    if not normalized_key or normalized_key in row:
                        raise _metadata_mapping(f"{operation} returned invalid or duplicate row columns")
                    row[normalized_key] = value
                for key in normalized_required:
                    if key not in row:
                        raise _metadata_mapping(f"{operation} returned a row without '{key}'")
                result.append(row)
            return result, labels
        except MetadataProviderError:
            raise
        except Exception as error:
            raise _classify_metadata_error(error) from error

    def _require_catalog(self, catalog: str) -> None:
        if catalog != self.logical_catalog:
            raise MetadataProviderError(
                ErrorClass.NOT_FOUND,
                f"Catalog '{catalog}' is not bound to provider '{self.logical_catalog}'",
            )

    def _require_schema_scope(self, schema: str) -> str:
        safe_schema = (
            _doris_segment(schema, "schema") if self.engine == "doris" else validate_identifier(schema, "schema")
        )
        if self.engine == "doris" and self._doris_instance:
            return safe_schema
        if self.engine not in {"doris", "mysql"}:
            return safe_schema
        configured = self.default_schema or (
            _doris_segment(getattr(self.connector.config, "database", ""), "database")
            if self.engine == "doris"
            else validate_identifier(getattr(self.connector.config, "database", ""), "database")
        )
        if safe_schema != configured:
            raise MetadataProviderError(
                ErrorClass.NOT_FOUND,
                f"Schema '{safe_schema}' is not bound to provider '{self.logical_catalog}'",
            )
        return safe_schema


class ClickHouseMetadataProvider(MetadataProvider):
    """Typed adapter over the existing ClickHouse metadata client."""

    def __init__(self, client: ClickHouseMetadataClient, logical_catalog: str) -> None:
        self.client = client
        self.logical_catalog = validate_logical_catalog(logical_catalog)

    @property
    def source(self) -> MetadataSource:
        return MetadataSource.JDBC

    @property
    def engine(self) -> str:
        return "clickhouse"

    def list_catalogs(self) -> list[CatalogMetadata]:
        return [
            CatalogMetadata(
                self.logical_catalog,
                catalog_type="RELATIONAL",
                provider=self.engine,
                properties=self.get_catalog_properties(self.logical_catalog),
            )
        ]

    def list_schemas(self, catalog: str, include_system_schemas: bool = True) -> list[SchemaMetadata]:
        self._require_catalog(catalog)
        return [
            SchemaMetadata(catalog, value)
            for value in self.client.list_databases(include_system_databases=include_system_schemas)
        ]

    def list_tables(self, catalog: str, schema: str) -> list[TableMetadata]:
        self._require_catalog(catalog)
        safe_schema = validate_identifier(schema, "schema")
        comments = self.client.list_table_comments(safe_schema)
        return [
            TableMetadata(catalog, safe_schema, name, comment=comments.get(name, ""))
            for name in self.client.list_tables(safe_schema)
        ]

    def load_table(self, catalog: str, schema: str, table: str) -> TableMetadata:
        self._require_catalog(catalog)
        safe_schema = validate_identifier(schema, "schema")
        safe_table = validate_identifier(table, "table")
        table_info = next(
            (value for value in self.list_tables(catalog, safe_schema) if value.name == safe_table),
            None,
        )
        if table_info is None:
            raise MetadataProviderError(ErrorClass.NOT_FOUND, f"Table '{safe_schema}.{safe_table}' does not exist")
        primary_keys = set(self.client.list_table_key_info(safe_schema, safe_table)[0])
        details = self.client._list_column_details(safe_schema, safe_table)
        columns = tuple(
            ColumnMetadata(
                name=value.name,
                data_type=value.column_type,
                nullable=value.nullable,
                comment=value.comment,
                ordinal_position=index,
                default_value=value.default_value or None,
                is_primary_key=value.name in primary_keys,
            )
            for index, value in enumerate(details, 1)
        )
        return TableMetadata(**{**table_info.__dict__, "columns": columns})

    def get_catalog_properties(self, catalog: str) -> dict[str, str]:
        self._require_catalog(catalog)
        config = self.client.config
        return _direct_catalog_properties(self.engine, config.database)

    def list_database_privileges(self, catalog: str) -> list[DatabasePrivilegeMetadata]:
        self._require_catalog(catalog)
        return [
            DatabasePrivilegeMetadata(catalog=catalog, **value) for value in self.client._list_database_privileges()
        ]

    def _require_catalog(self, catalog: str) -> None:
        if catalog != self.logical_catalog:
            raise MetadataProviderError(
                ErrorClass.NOT_FOUND,
                f"Catalog '{catalog}' is not bound to provider '{self.logical_catalog}'",
            )

    def close(self) -> None:
        self.client.close()


class GravitinoMetadataProvider(MetadataProvider):
    def __init__(self, client: GravitinoClient) -> None:
        self.client = client

    @property
    def source(self) -> MetadataSource:
        return MetadataSource.GRAVITINO

    @property
    def engine(self) -> str:
        return "gravitino"

    def list_catalogs(self) -> list[CatalogMetadata]:
        body = self._get("catalogs")
        values, error = self.client._parse_catalog_entries_strict(body)
        self._raise_parse(error)
        result = []
        for item in sorted(values, key=lambda value: value["name"]):
            if item["type"] and item["provider"]:
                result.append(CatalogMetadata(item["name"], item["type"], item["provider"]))
                continue
            result.append(self._load_catalog_identity(item["name"]))
        return result

    def list_bound_catalog(self, catalog: str) -> list[CatalogMetadata]:
        body = self._get("catalogs")
        values, error = self.client._parse_catalog_entries_strict(body)
        self._raise_parse(error)
        match = next((item for item in values if item["name"] == catalog), None)
        if match is None:
            raise MetadataProviderError(ErrorClass.NOT_FOUND, f"Gravitino catalog '{catalog}' does not exist")
        if match["type"] and match["provider"]:
            return [CatalogMetadata(catalog, match["type"], match["provider"])]
        return [self._load_catalog_identity(catalog)]

    def list_schemas(self, catalog: str, include_system_schemas: bool = True) -> list[SchemaMetadata]:
        engine = ""
        if not include_system_schemas:
            engine = self._catalog_engine(catalog)
        body = self._get("catalogs", catalog, "schemas")
        values, error = self.client._parse_schemas_strict(body)
        self._raise_parse(error)
        return [
            SchemaMetadata(catalog, name)
            for name in sorted(values)
            if include_system_schemas or not is_system_schema(engine, name)
        ]

    def list_tables(self, catalog: str, schema: str) -> list[TableMetadata]:
        body = self._get("catalogs", catalog, "schemas", schema, "tables")
        values, error = self.client._parse_tables_strict(body)
        self._raise_parse(error)
        return [TableMetadata(catalog, schema, name) for name in sorted(values)]

    def load_table(self, catalog: str, schema: str, table: str) -> TableMetadata:
        body = self._get("catalogs", catalog, "schemas", schema, "tables", table)
        detail, error = self.client._parse_table_detail_strict(body)
        self._raise_parse(error)
        if detail is None:
            raise MetadataProviderError(ErrorClass.MAPPING, "Gravitino table response is empty")
        if detail.name != table:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"Gravitino table detail name '{detail.name}' does not match requested table '{table}'",
            )
        columns = tuple(
            ColumnMetadata(
                item.name,
                item.data_type,
                item.nullable,
                item.comment,
                ordinal_position=index,
            )
            for index, item in enumerate(detail.columns, 1)
        )
        partition_column_names = {field[0] for field in detail.partition_fields}
        missing = partition_column_names - {column.name for column in columns}
        if missing:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"Gravitino table '{table}' partitioning references unknown top-level columns: "
                + ", ".join(sorted(missing)),
            )
        marked_columns = tuple(
            replace(column, is_partition_key=True) if column.name in partition_column_names else column
            for column in columns
        )
        properties = _filter_catalog_properties(detail.properties)
        return TableMetadata(
            catalog,
            schema,
            table,
            comment=detail.comment,
            location=properties.get("location"),
            storage_format=properties.get("format"),
            columns=marked_columns,
            partition_keys=tuple(column for column in marked_columns if column.is_partition_key),
            properties=properties,
        )

    def list_partitions(
        self,
        catalog: str,
        schema: str,
        table: str,
        max_partitions: int,
    ) -> list[PartitionMetadata]:
        if max_partitions <= 0:
            raise MetadataProviderError(ErrorClass.INVALID_REQUEST, "max_partitions must be greater than zero")
        body = self._get(
            "catalogs",
            catalog,
            "schemas",
            schema,
            "tables",
            table,
            "partitions",
            query="?details=true",
            unavailable_on_method_not_allowed=True,
        )
        values, error = self.client._parse_partitions_strict(body)
        self._raise_parse(error)
        return sorted(
            (PartitionMetadata(value.name, value.values, value.location, value.properties) for value in values),
            key=lambda value: value.name,
        )[:max_partitions]

    def get_catalog_properties(self, catalog: str) -> dict[str, str]:
        import json

        body = self._get("catalogs", catalog)
        try:
            data = json.loads(body)
            properties = data.get("properties")
            if properties is None and isinstance(data.get("catalog"), dict):
                properties = data["catalog"].get("properties")
            return _filter_catalog_properties(properties)
        except (ValueError, TypeError, AttributeError) as error:
            raise MetadataProviderError(ErrorClass.MAPPING, str(error)) from error

    def _load_catalog_identity(self, catalog: str) -> CatalogMetadata:
        import json

        try:
            data = json.loads(self._get("catalogs", catalog))
            value = data.get("catalog", data)
            if not isinstance(value, dict):
                raise TypeError("catalog metadata must be an object")
            name = value.get("name")
            catalog_type = value.get("type") or value.get("catalogType")
            provider = value.get("provider")
            if not all(isinstance(item, str) and item.strip() for item in (name, catalog_type, provider)):
                raise ValueError("Gravitino catalog metadata is missing name, type, or provider")
            if name != catalog:
                raise ValueError(f"Gravitino catalog detail name '{name}' does not match '{catalog}'")
            return CatalogMetadata(name, catalog_type, provider)
        except (ValueError, TypeError, AttributeError, json.JSONDecodeError) as error:
            raise MetadataProviderError(ErrorClass.MAPPING, str(error)) from error

    def _catalog_engine(self, catalog: str) -> str:
        identity = self._load_catalog_identity(catalog)
        if identity.catalog_type.strip().casefold() != "relational":
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"Gravitino catalog '{catalog}' type '{identity.catalog_type}' is not relational",
            )
        normalized = identity.provider.strip().lower()
        for prefix in ("jdbc-", "jdbc_"):
            if normalized.startswith(prefix):
                normalized = normalized[len(prefix) :]
        if normalized == "postgres":
            return "postgresql"
        if normalized in {"lakehouse-generic", "lakehouse-iceberg"}:
            return ""
        if normalized in {"clickhouse", "doris", "mysql", "postgresql", "hive"}:
            return normalized
        raise MetadataProviderError(
            ErrorClass.MAPPING,
            f"Gravitino catalog '{catalog}' provider '{identity.provider}' cannot be mapped to a supported metadata engine",
        )

    def _get(
        self,
        *segments: str,
        query: str = "",
        unavailable_on_method_not_allowed: bool = False,
    ) -> str:
        body, error = self.client._get(self.client._path("api", "metalakes", self.client.metalake, *segments) + query)
        if error:
            lowered = error.lower()
            status_code = getattr(error, "status_code", None)
            error_kind = getattr(error, "error_kind", None)
            if status_code == 401:
                error_class = ErrorClass.AUTHENTICATION
            elif status_code == 403:
                error_class = ErrorClass.PERMISSION
            elif status_code == 404:
                error_class = ErrorClass.NOT_FOUND
            elif status_code == 429:
                error_class = ErrorClass.OVERLOADED
            elif unavailable_on_method_not_allowed and status_code == 405:
                error_class = ErrorClass.UNAVAILABLE
            elif status_code is not None and 400 <= status_code < 500:
                error_class = ErrorClass.INVALID_REQUEST
            elif status_code is not None and 500 <= status_code < 600:
                error_class = ErrorClass.UNAVAILABLE
            elif error_kind in {item.value for item in ErrorClass}:
                error_class = ErrorClass(error_kind)
            elif "timed out" in lowered or "timeout" in lowered:
                error_class = ErrorClass.TIMEOUT
            elif any(
                marker in lowered
                for marker in (
                    "invalid url",
                    "no scheme supplied",
                    "unsupported protocol",
                    "no connection adapters",
                )
            ):
                error_class = ErrorClass.INVALID_CONFIG
            elif any(
                marker in lowered
                for marker in ("connection refused", "connection reset", "no such host", "name or service not known")
            ):
                error_class = ErrorClass.NETWORK
            else:
                error_class = ErrorClass.UNKNOWN
            raise MetadataProviderError(error_class, error)
        if body is None:
            raise MetadataProviderError(ErrorClass.MAPPING, "empty Gravitino response")
        return body

    @staticmethod
    def _raise_parse(error: str | None) -> None:
        if error:
            cause = ValueError(error)
            raise MetadataProviderError(ErrorClass.MAPPING, error) from cause

    def close(self) -> None:
        self.client.close()
