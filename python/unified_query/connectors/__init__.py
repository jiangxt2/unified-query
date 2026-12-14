from typing import TYPE_CHECKING

__all__ = [
    "BaseConnector",
    "ClickHouseConnector",
    "DorisConnector",
    "MysqlConnector",
    "PostgresConnector",
    "HiveConnector",
    "ClickHouseMetadataClient",
    "GravitinoClient",
    "CatalogPrivilegeClient",
    "ColumnInfo",
]

if TYPE_CHECKING:
    from .base import BaseConnector
    from .catalog_privilege_client import CatalogPrivilegeClient
    from .clickhouse import ClickHouseConnector
    from .clickhouse_metadata import ClickHouseMetadataClient
    from .doris import DorisConnector
    from .gravitino_client import GravitinoClient
    from .hive import HiveConnector
    from .mysql import MysqlConnector
    from .postgresql import PostgresConnector


def __getattr__(name: str):
    if name == "BaseConnector":
        from .base import BaseConnector

        return BaseConnector
    if name == "ClickHouseConnector":
        from .clickhouse import ClickHouseConnector

        return ClickHouseConnector
    if name == "DorisConnector":
        from .doris import DorisConnector

        return DorisConnector
    if name == "MysqlConnector":
        from .mysql import MysqlConnector

        return MysqlConnector
    if name == "PostgresConnector":
        from .postgresql import PostgresConnector

        return PostgresConnector
    if name == "HiveConnector":
        from .hive import HiveConnector

        return HiveConnector
    if name == "ClickHouseMetadataClient":
        from .clickhouse_metadata import ClickHouseMetadataClient

        return ClickHouseMetadataClient
    if name == "GravitinoClient":
        from .gravitino_client import GravitinoClient

        return GravitinoClient
    if name == "CatalogPrivilegeClient":
        from .catalog_privilege_client import CatalogPrivilegeClient

        return CatalogPrivilegeClient
    if name == "ColumnInfo":
        from .base import ColumnInfo

        return ColumnInfo
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
