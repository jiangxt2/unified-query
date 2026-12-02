"""
Privilege catalog service.

Query metadata within the access granted by the privilege and metadata clients.
"""
import logging
import threading
import time
from typing import List, Optional, Tuple

from ..connectors.catalog_privilege_client import CatalogPrivilegeClient, CatalogTableInfo
from ..connectors.clickhouse_metadata import ClickHouseMetadataClient
from ..core.json_utils import compact_json

logger = logging.getLogger(__name__)


class PrivilegeCatalogService:
    """
    Privilege catalog service.

    Query databases, tables, and columns; cache privileges for 10 minutes by default.

    Example:
        from unified_query.core.config import CatalogPrivilegeConfig, ClickHouseConfig
        from unified_query.connectors import CatalogPrivilegeClient, ClickHouseMetadataClient
        from unified_query.service import PrivilegeCatalogService

        privilege_client = CatalogPrivilegeClient(CatalogPrivilegeConfig())
        metadata_client = ClickHouseMetadataClient(ClickHouseConfig())
        service = PrivilegeCatalogService(privilege_client, metadata_client)

        databases_json = service.privilege_fetch_schemas()
        tables_json = service.privilege_fetch_tables("example_catalog")
        columns_json = service.privilege_fetch_columns("example_catalog", "user_info")
    """

    def __init__(
        self,
        privilege_client: CatalogPrivilegeClient,
        metadata_client: ClickHouseMetadataClient,
        cache_ttl_ms: int = 10 * 60 * 1000
    ):
        self.privilege_client = privilege_client
        self.metadata_client = metadata_client
        self.cache_ttl_ms = cache_ttl_ms

        self._cache: Optional[Tuple[List[CatalogTableInfo], float]] = None
        self._lock = threading.RLock()

    def _get_privileges(self) -> Tuple[List[CatalogTableInfo], Optional[str]]:
        """Use cached privileges until expiration, then call the remote service."""
        now = time.time() * 1000

        with self._lock:
            cached = self._cache
            if cached is not None:
                tables, expire_at = cached
                if expire_at > now:
                    logger.debug("Privilege cache hit")
                    return tables, None
                logger.info("Privilege cache expired")

        logger.info("Privilege cache miss, fetching from remote")
        tables, error = self.privilege_client.fetch_table_privileges()

        with self._lock:
            if error:
                self._cache = None
                return [], error
            now = time.time() * 1000
            self._cache = (tables, now + self.cache_ttl_ms)

        return tables, None

    def privilege_fetch_schemas(self) -> str:
        """Return accessible databases as JSON."""
        logger.info("Listing databases")

        tables, error = self._get_privileges()
        if error:
            return compact_json({
                "schemas": [],
                "error": error
            })

        schemas = sorted(set(t.db_name for t in tables))
        return compact_json({"schemas": schemas})

    def privilege_fetch_tables(self, db_name: str) -> str:
        """Return accessible tables in a database as JSON."""
        logger.info(f"Listing tables for db: {db_name}")

        tables, error = self._get_privileges()
        if error:
            return compact_json({
                "schema": db_name,
                "tables": [],
                "error": error
            })

        try:
            comments = self.metadata_client.list_table_comments(db_name)
        except Exception as e:
            logger.warning(
                f"Failed to fetch table comments for db={db_name} "
                f"returning empty comments: {e}"
            )
            comments = {}
        filtered = [
            {
                "table_name": comments.get(t.table_name_en, ""),
                "table_name_en": t.table_name_en
            }
            for t in tables if t.db_name == db_name
        ]
        return compact_json({
            "schema": db_name,
            "tables": filtered
        })

    def privilege_fetch_columns(
        self,
        db_name: str,
        table_name_en: str,
    ) -> str:
        """Return table columns as JSON."""
        logger.info(f"Describing table: {db_name}.{table_name_en}")

        tables, error = self._get_privileges()
        if error:
            return compact_json({
                "schema": db_name,
                "table": table_name_en,
                "columns": [],
                "error": error
            })

        if not any(t.db_name == db_name and t.table_name_en == table_name_en for t in tables):
            permission_error = f"Permission denied: no access to {db_name}.{table_name_en}"
            return compact_json({
                "schema": db_name,
                "table": table_name_en,
                "columns": [],
                "error": permission_error
            })

        try:
            return self.metadata_client.fetch_column_details(db_name, table_name_en)
        except Exception as e:
            logger.error(
                f"Failed to fetch columns for {db_name}.{table_name_en}",
                exc_info=True,
            )
            return compact_json({
                "schema": db_name,
                "table": table_name_en,
                "columns": [],
                "error": str(e)
            })

    def clear_cache(self) -> None:
        """Clear the privilege cache."""
        with self._lock:
            self._cache = None
            logger.info("Privilege cache cleared")
