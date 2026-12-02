"""Typed metadata contracts, providers and fallback resolver."""

from .assembly import new_resolver
from .direct import (
    ClickHouseMetadataProvider,
    GravitinoMetadataProvider,
    SqlMetadataProvider,
)
from .hs2 import HiveServer2MetadataProvider
from .models import (
    CatalogMetadata,
    ColumnMetadata,
    DatabasePrivilegeMetadata,
    DorisCatalogMetadata,
    DorisTableLookup,
    DorisTableReference,
    ErrorClass,
    MetadataResult,
    MetadataSource,
    PartitionMetadata,
    SchemaMetadata,
    TableMetadata,
)
from .provider import MetadataProvider, MetadataProviderError
from .resolver import (
    DirectMetadataConfig,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    MetadataResolver,
    ResolverConfig,
)

__all__ = [
    "CatalogMetadata",
    "ClickHouseMetadataProvider",
    "ColumnMetadata",
    "DatabasePrivilegeMetadata",
    "DirectMetadataConfig",
    "DorisCatalogMetadata",
    "DorisTableLookup",
    "DorisTableReference",
    "ErrorClass",
    "FallbackStrategy",
    "HiveServer2MetadataProvider",
    "MetadataProvider",
    "MetadataProviderError",
    "MetadataResolver",
    "MetadataResult",
    "MetadataSource",
    "PartitionMetadata",
    "ResolverConfig",
    "GravitinoMetadataProvider",
    "GravitinoConnection",
    "GravitinoMetadataConfig",
    "SchemaMetadata",
    "TableMetadata",
    "SqlMetadataProvider",
    "new_resolver",
]
