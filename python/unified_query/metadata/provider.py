"""Metadata provider contract and safe error classification."""

from __future__ import annotations

import re
import socket
from abc import ABC, abstractmethod

from ..core.exceptions import ConnectionPoolExhaustedError, PoolClosedError
from .models import (
    CatalogMetadata,
    ColumnMetadata,
    DatabasePrivilegeMetadata,
    ErrorClass,
    MetadataSource,
    PartitionMetadata,
    SchemaMetadata,
    TableMetadata,
)


class MetadataProviderError(RuntimeError):
    def __init__(self, error_class: ErrorClass, message: str):
        super().__init__(message)
        self.error_class = error_class


def classify_error(error: BaseException) -> MetadataProviderError:
    if isinstance(error, MetadataProviderError):
        return error
    graph = _exception_graph(error)
    error_class = _classify_graph(graph)
    return MetadataProviderError(error_class, _safe_error_message(error))


def _exception_graph(error: BaseException) -> list[BaseException]:
    result: list[BaseException] = []
    pending = [error]
    visited: set[int] = set()
    while pending:
        current = pending.pop()
        if current is None or id(current) in visited:
            continue
        visited.add(id(current))
        result.append(current)
        cause = current.__cause__ or current.__context__
        if cause is not None:
            pending.append(cause)
    return result


def _classify_graph(graph: list[BaseException]) -> ErrorClass:
    def messages() -> list[str]:
        return [str(item).casefold() for item in graph if str(item)]

    for item in graph:
        status = getattr(item, "status_code", None)
        if status == 401:
            return ErrorClass.AUTHENTICATION
        if status == 403:
            return ErrorClass.PERMISSION
        if status == 404:
            return ErrorClass.NOT_FOUND
        if status == 429:
            return ErrorClass.OVERLOADED
        if status is not None and 500 <= status < 600:
            return ErrorClass.UNAVAILABLE
        errno = getattr(item, "errno", None)
        if errno == 1045:
            return ErrorClass.AUTHENTICATION
        if errno in {1044, 1142, 1227}:
            return ErrorClass.PERMISSION
        if errno in {1049, 1146}:
            return ErrorClass.NOT_FOUND
        sqlstate = str(getattr(item, "sqlstate", "") or "")
        if sqlstate.startswith("28"):
            return ErrorClass.AUTHENTICATION
        if sqlstate == "42501":
            return ErrorClass.PERMISSION
        if sqlstate in {"42S02", "3D000"}:
            return ErrorClass.NOT_FOUND

    for item in graph:
        if isinstance(item, ConnectionPoolExhaustedError):
            return ErrorClass.OVERLOADED
        if isinstance(item, PoolClosedError):
            return ErrorClass.UNAVAILABLE

    text = messages()
    if any("permission denied" in value or "command denied" in value or "not enough privilege" in value for value in text):
        return ErrorClass.PERMISSION
    if any("authentication" in value or "access denied for user" in value for value in text):
        return ErrorClass.AUTHENTICATION
    if any("connection refused" in value or "connection reset" in value or "no such host" in value for value in text):
        return ErrorClass.NETWORK
    if any("timed out" in value or "timeout" in value for value in text):
        return ErrorClass.TIMEOUT

    for item in graph:
        if isinstance(item, (TimeoutError, socket.timeout)):
            return ErrorClass.TIMEOUT
        if isinstance(item, (ConnectionError, socket.gaierror)):
            return ErrorClass.NETWORK

    names = [type(item).__name__.casefold() for item in graph]
    if any("operational" in name or "interface" in name for name in names):
        return ErrorClass.UNAVAILABLE
    if any("valueerror" in name or "invalid" in name for name in names):
        return ErrorClass.INVALID_REQUEST
    return ErrorClass.UNKNOWN


def _safe_error_message(error: BaseException) -> str:
    graph = _exception_graph(error)
    message = max(
        (_sanitize_error_message(str(item)) for item in graph if str(item)),
        key=len,
        default=type(error).__name__,
    )
    return message


def _sanitize_error_message(message: str) -> str:
    message = re.sub(r"(?i)jdbc:[^\r\n]*", "jdbc:***", message)
    message = re.sub(r"(?i)([a-z][a-z0-9+.-]*://)[^/@\s]+@", r"\1***@", message)
    message = re.sub(r"(?i)([a-z][a-z0-9+.-]*://[^?\s]+\?)[^\s]*", r"\1***", message)
    message = re.sub(r"(?i)([^\s:@/]+):([^\s]+)@((?:tcp|unix)\()", r"\1:***@\3", message)
    message = re.sub(r"(?i)(authorization\s*[:=]\s*(?:bearer|basic)\s+)[^\s,;]+", r"\1***", message)
    message = re.sub(
        r"(?i)((?:password|passwd|pwd|token|secret|credential|apikey|accesskey)[^:=\s]*\s*[:=]\s*)"
        r"('(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.)*\")",
        r"\1***",
        message,
    )
    message = re.sub(
        r"(?i)((?:password|passwd|pwd|token|secret|credential|apikey|accesskey)[^:=\s]*\s*[:=]\s*)[^\s,;&]+",
        r"\1***",
        message,
    )
    return message


class MetadataProvider(ABC):
    @property
    @abstractmethod
    def source(self) -> MetadataSource: ...

    @property
    @abstractmethod
    def engine(self) -> str: ...

    @abstractmethod
    def list_catalogs(self) -> list[CatalogMetadata]: ...

    @abstractmethod
    def list_schemas(self, catalog: str, include_system_schemas: bool = True) -> list[SchemaMetadata]: ...

    @abstractmethod
    def list_tables(self, catalog: str, schema: str) -> list[TableMetadata]: ...

    @abstractmethod
    def load_table(self, catalog: str, schema: str, table: str) -> TableMetadata: ...

    def list_columns(self, catalog: str, schema: str, table: str) -> list[ColumnMetadata]:
        return list(self.load_table(catalog, schema, table).columns)

    def list_partitions(self, catalog: str, schema: str, table: str, max_partitions: int) -> list[PartitionMetadata]:
        raise MetadataProviderError(
            ErrorClass.UNAVAILABLE,
            f"Metadata provider '{self.engine}' does not expose table partitions",
        )

    def get_catalog_properties(self, catalog: str) -> dict[str, str]:
        return {}

    def list_database_privileges(self, catalog: str) -> list[DatabasePrivilegeMetadata]:
        return [
            DatabasePrivilegeMetadata(catalog, schema.name)
            for schema in self.list_schemas(catalog, include_system_schemas=False)
        ]

    def close(self) -> None:
        return None


def is_system_schema(engine: str, name: str) -> bool:
    normalized_engine = engine.strip().lower()
    normalized_name = name.lower()
    if normalized_engine == "clickhouse":
        return normalized_name in {"system", "information_schema", "_temporary_and_external_tables"}
    if normalized_engine == "doris":
        return normalized_name in {"information_schema", "mysql", "__internal_schema"}
    if normalized_engine == "mysql":
        return normalized_name in {"information_schema", "mysql", "performance_schema", "sys"}
    if normalized_engine == "postgresql":
        return normalized_name == "information_schema" or normalized_name.startswith("pg_")
    if normalized_engine == "hive":
        return normalized_name in {"sys", "information_schema"}
    return False


def validate_logical_catalog(value: str, field: str = "catalog") -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must not be empty")
    if any(char.isspace() or ord(char) <= 31 or 127 <= ord(char) <= 159 for char in value):
        raise ValueError(f"{field} must not contain whitespace or control characters")
    allowed = set("._-$")
    if any(not (char.isascii() and (char.isalnum() or char in allowed)) for char in value):
        raise ValueError(f"invalid {field} '{value}'")
    return value
