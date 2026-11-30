"""
GravitinoClient 测试
"""
import os

import pytest

from unified_query_api.connectors import GravitinoClient
from unified_query_api.core.config import GravitinoConfig


@pytest.mark.external_integration
class TestGravitinoClient:
    """GravitinoClient 集成测试"""

    @pytest.fixture(autouse=True)
    def setup(self):
        """测试前置"""
        self.config = GravitinoConfig()
        self.catalog = os.environ["GRAVITINO_TEST_CATALOG"]
        self.schema = os.environ["GRAVITINO_TEST_SCHEMA"]
        self.table = os.environ["GRAVITINO_TEST_TABLE"]
        self.client = GravitinoClient(self.config)
        yield
        self.client.close()

    def test_fetch_catalogs(self):
        """测试 fetch_catalogs - 获取所有 catalogs (JSON)"""
        print("Testing fetch_catalogs")
        json_str = self.client.fetch_catalogs()
        print(f"fetch_catalogs result: {json_str}")
        assert '"catalogs"' in json_str

    def test_fetch_schemas(self):
        """测试 fetch_schemas - 获取指定 catalog 的 schemas (JSON)"""
        print("Testing fetch_schemas")
        json_str = self.client.fetch_schemas(self.catalog)
        print(f"fetch_schemas result: {json_str}")
        assert '"schemas"' in json_str

    def test_fetch_tables(self):
        """测试 fetch_tables - 获取指定 schema 的 tables (JSON)"""
        print("Testing fetch_tables")
        json_str = self.client.fetch_tables(self.catalog, self.schema)
        print(f"fetch_tables result: {json_str}")
        assert '"tables"' in json_str

    def test_fetch_columns(self):
        """测试 fetch_columns - 获取指定 table 的 columns (JSON)，含丰富字段"""
        print("Testing fetch_columns")
        json_str = self.client.fetch_columns(self.catalog, self.schema, self.table)
        print(f"fetch_columns result: {json_str}")
        assert '"columns"' in json_str
        # 验证丰富字段（之前只有 name），仅在成功且有数据时检查
        if '"error"' not in json_str and '"data_type"' in json_str:
            assert '"nullable"' in json_str, "Response should contain 'nullable' field"
            assert '"comment"' in json_str, "Response should contain 'comment' field"

    def test_fetch_all_metadata(self):
        """测试 fetch_all_metadata - 获取全量元数据 (JSON)，columns 含丰富字段"""
        print("Testing fetch_all_metadata")
        json_str = self.client.fetch_all_metadata()
        print(f"fetchAllMetadata result (first 300 chars): {json_str[:300]}")
        assert '"catalogs"' in json_str
        # 验证 columns 含丰富字段，仅在成功且有数据时检查
        if '"data_type"' in json_str:
            assert '"nullable"' in json_str, "Columns should contain 'nullable' field"

    def test_custom_config(self):
        """测试自定义配置"""
        print("Testing custom config")
        config = GravitinoConfig(
            host="192.0.2.1",
            port=8090,
            metalake="test_metalake"
        )
        client = GravitinoClient(config)
        assert client.host == "192.0.2.1"
        assert client.port == 8090
        assert client.metalake == "test_metalake"
        client.close()
