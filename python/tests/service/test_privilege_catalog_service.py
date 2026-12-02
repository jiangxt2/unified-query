"""
PrivilegeCatalogService tests

Requires an external Catalog API and ClickHouse service.
Covers privilegeFetchTables table_name_en,
privilegeFetchColumns integration with fetchColumnDetails,
and listTableComments error handling.
"""
import json

import pytest

from unified_query.connectors import CatalogPrivilegeClient, ClickHouseMetadataClient
from unified_query.core.config import CatalogPrivilegeConfig
from unified_query.service import PrivilegeCatalogService

pytestmark = pytest.mark.integration


class TestPrivilegeCatalogService:
    """PrivilegeCatalogService tests"""

    @pytest.fixture(autouse=True)
    def setup(self, catalog_privilege_url, service_clickhouse_config):
        """Test setup"""
        privilege_config = CatalogPrivilegeConfig(url=catalog_privilege_url)
        privilege_client = CatalogPrivilegeClient(privilege_config)

        self.metadata_client = ClickHouseMetadataClient(service_clickhouse_config)

        self.service = PrivilegeCatalogService(privilege_client, self.metadata_client)
        yield
        self.metadata_client.close()

    def test_privilege_fetch_schemas(self):
        """List databases accessible to the current identity."""
        json_str = self.service.privilege_fetch_schemas()
        print(json_str)
        assert '"schemas"' in json_str
        assert '"error":' not in json_str

    def test_privilege_fetch_tables(self):
        """Return table_name and table_name_en including comments"""
        db_name = "test_db"
        json_str = self.service.privilege_fetch_tables(db_name)
        print(json_str)
        assert '"tables"' in json_str
        assert '"error":' not in json_str
        assert '"table_name"' in json_str
        assert '"table_name_en"' in json_str, "Response should contain 'table_name_en' field"

    def test_privilege_fetch_tables_no_access(self):
        """Return empty tables for an inaccessible database."""
        json_str = self.service.privilege_fetch_tables("___no_access_db___")
        print(json_str)
        assert json.loads(json_str)["tables"] == []

    def test_privilege_fetch_columns(self):
        """Return detailed fields from fetch_column_details"""
        db_name = "test_db"
        table_name_en = "cohort_assets"
        json_str = self.service.privilege_fetch_columns(db_name, table_name_en)
        print(json_str)
        assert '"columns"' in json_str
        assert '"error":' not in json_str
        # Verify fetchColumnDetails format against Scala privilegeFetchColumns.
        # fetchColumnDetails returns type/isPrimaryKey/indexTags/defaultValue/dateFormat.
        assert '"isPrimaryKey"' in json_str
        assert '"indexTags"' in json_str, "Response should contain 'indexTags'"
        assert '"defaultValue"' in json_str, "Response should contain 'defaultValue'"
        assert '"dateFormat"' in json_str, "Response should contain 'dateFormat'"

    def test_privilege_fetch_columns_no_access(self):
        """Return empty columns and an error for an inaccessible table"""
        json_str = self.service.privilege_fetch_columns("test_db", "___no_access_table___")
        print(json_str)
        assert '"error"' in json_str

    def test_clear_cache(self):
        """Reload after clearing the cache"""
        self.service.clear_cache()
        json_str = self.service.privilege_fetch_schemas()
        print(json_str)
        assert '"schemas"' in json_str
        assert '"error":' not in json_str
