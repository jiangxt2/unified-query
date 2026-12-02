"""Language-neutral typed metadata model."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Generic, TypeVar


class MetadataSource(str, Enum):
    GRAVITINO = "GRAVITINO"
    JDBC = "JDBC"


class ErrorClass(str, Enum):
    NETWORK = "NETWORK"
    TIMEOUT = "TIMEOUT"
    UNAVAILABLE = "UNAVAILABLE"
    OVERLOADED = "OVERLOADED"
    AUTHENTICATION = "AUTHENTICATION"
    PERMISSION = "PERMISSION"
    NOT_FOUND = "NOT_FOUND"
    INVALID_REQUEST = "INVALID_REQUEST"
    INVALID_CONFIG = "INVALID_CONFIG"
    MAPPING = "MAPPING"
    UNKNOWN = "UNKNOWN"

    @property
    def allows_fallback(self) -> bool:
        return self in {
            ErrorClass.NETWORK,
            ErrorClass.TIMEOUT,
            ErrorClass.UNAVAILABLE,
            ErrorClass.OVERLOADED,
        }


@dataclass(frozen=True)
class CatalogMetadata:
    name: str
    catalog_type: str = ""
    provider: str = ""
    properties: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class DorisCatalogMetadata:
    name: str
    catalog_type: str


@dataclass(frozen=True)
class DorisTableReference:
    catalog: str
    database: str
    name: str
    qualified_name: str


@dataclass(frozen=True)
class DorisTableLookup:
    matches: tuple[DorisTableReference, ...]
    truncated: bool


@dataclass(frozen=True)
class ColumnMetadata:
    name: str
    data_type: str
    nullable: bool
    comment: str = ""
    ordinal_position: int = 0
    default_value: str | None = None
    is_primary_key: bool = False
    is_partition_key: bool = False
    properties: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class PartitionMetadata:
    name: str
    values: dict[str, str] = field(default_factory=dict)
    location: str | None = None
    properties: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class TableMetadata:
    catalog: str
    schema: str
    name: str
    table_type: str = "TABLE"
    comment: str = ""
    owner: str | None = None
    location: str | None = None
    storage_format: str | None = None
    serde: str | None = None
    columns: tuple[ColumnMetadata, ...] = ()
    partition_keys: tuple[ColumnMetadata, ...] = ()
    partitions: tuple[PartitionMetadata, ...] = ()
    properties: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class SchemaMetadata:
    catalog: str
    name: str
    comment: str = ""
    properties: dict[str, str] = field(default_factory=dict)
    tables: tuple[TableMetadata, ...] = ()


@dataclass(frozen=True)
class DatabasePrivilegeMetadata:
    catalog: str
    name: str
    can_select: bool | None = None
    can_insert: bool | None = None
    can_update: bool | None = None
    can_delete: bool | None = None
    can_create_table: bool | None = None
    can_create_distributed_table: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "catalog": self.catalog,
            "name": self.name,
            "canSelect": self.can_select,
            "canInsert": self.can_insert,
            "canUpdate": self.can_update,
            "canDelete": self.can_delete,
            "canCreateTable": self.can_create_table,
            "canCreateDistributedTable": self.can_create_distributed_table,
        }


T = TypeVar("T")


@dataclass(frozen=True)
class MetadataResult(Generic[T]):
    data: T
    source: MetadataSource
    fallback: bool
    fallback_reason: str | None = None


def freeze_properties(value: dict[str, Any] | None) -> dict[str, str]:
    """Normalize provider-specific properties without leaking mutable non-strings."""
    if not value:
        return {}
    return {str(key): "" if item is None else str(item) for key, item in value.items()}
