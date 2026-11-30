"""
PrivilegeCatalogService 测试

需要外部 Catalog API + ClickHouse 服务。
覆盖 privilegeFetchTables 的 table_name_en 字段、
privilegeFetchColumns 的 fetchColumnDetails 集成、
listTableComments try-catch 容错。
"""
import json

import pytest

from unified_query_api.connectors import CatalogPrivilegeClient, ClickHouseMetadataClient
from unified_query_api.core.config import CatalogPrivilegeConfig
from unified_query_api.service import PrivilegeCatalogService

pytestmark = pytest.mark.integration


class TestPrivilegeCatalogService:
    """PrivilegeCatalogService 测试"""

    @pytest.fixture(autouse=True)
    def setup(self, catalog_privilege_url, service_clickhouse_config):
        """测试前置"""
        privilege_config = CatalogPrivilegeConfig(url=catalog_privilege_url)
        privilege_client = CatalogPrivilegeClient(privilege_config)

        self.metadata_client = ClickHouseMetadataClient(service_clickhouse_config)

        self.service = PrivilegeCatalogService(privilege_client, self.metadata_client)
        yield
        self.metadata_client.close()

    def test_privilege_fetch_schemas(self):
        """测试 privilege_fetch_schemas - 获取当前身份可访问的数据库。"""
        json_str = self.service.privilege_fetch_schemas()
        print(json_str)
        assert '"schemas"' in json_str
        assert '"error":' not in json_str

    def test_privilege_fetch_tables(self):
        """测试 privilege_fetch_tables - 返回 table_name 和 table_name_en（含注释）"""
        db_name = "test_db"
        json_str = self.service.privilege_fetch_tables(db_name)
        print(json_str)
        assert '"tables"' in json_str
        assert '"error":' not in json_str
        assert '"table_name"' in json_str
        assert '"table_name_en"' in json_str, "Response should contain 'table_name_en' field"

    def test_privilege_fetch_tables_no_access(self):
        """测试 privilege_fetch_tables - 无权限数据库返回空 tables。"""
        json_str = self.service.privilege_fetch_tables("___no_access_db___")
        print(json_str)
        assert json.loads(json_str)["tables"] == []

    def test_privilege_fetch_columns(self):
        """测试 privilege_fetch_columns - 返回 fetch_column_details 丰富字段"""
        db_name = "test_db"
        table_name_en = "cohort_assets"
        json_str = self.service.privilege_fetch_columns(db_name, table_name_en)
        print(json_str)
        assert '"columns"' in json_str
        assert '"error":' not in json_str
        # 验证使用 fetchColumnDetails 格式 — 与 Scala privilegeFetchColumns 对齐
        # fetchColumnDetails 返回 type/isPrimaryKey/indexTags/defaultValue/dateFormat
        assert '"isPrimaryKey"' in json_str
        assert '"indexTags"' in json_str, "Response should contain 'indexTags'"
        assert '"defaultValue"' in json_str, "Response should contain 'defaultValue'"
        assert '"dateFormat"' in json_str, "Response should contain 'dateFormat'"

    def test_privilege_fetch_columns_no_access(self):
        """测试 privilege_fetch_columns - 无权限表返回空 columns 和 error"""
        json_str = self.service.privilege_fetch_columns("test_db", "___no_access_table___")
        print(json_str)
        assert '"error"' in json_str

    def test_clear_cache(self):
        """测试清除缓存后重新加载"""
        self.service.clear_cache()
        json_str = self.service.privilege_fetch_schemas()
        print(json_str)
        assert '"schemas"' in json_str
        assert '"error":' not in json_str
