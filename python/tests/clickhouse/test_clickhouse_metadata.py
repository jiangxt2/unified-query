"""
ClickHouseMetadataClient 测试
"""
import pytest

from unified_query_api.connectors import ClickHouseMetadataClient


@pytest.mark.integration
class TestClickHouseMetadataClient:
    """ClickHouseMetadataClient 测试"""

    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_test_config):
        """测试前置"""
        self.client = ClickHouseMetadataClient(clickhouse_test_config)
        yield
        self.client.close()

    def test_fetch_schemas(self):
        """测试 fetch_schemas - 获取所有 schema (JSON)"""
        print("Testing fetch_schemas")
        json_str = self.client.fetch_schemas()
        print(f"fetch_schemas result: {json_str}")
        assert '"schemas"' in json_str

    def test_fetch_tables(self):
        """测试 fetch_tables - 获取指定 schema 的 tables (JSON)"""
        print("Testing fetch_tables")
        databases = self.client.list_databases()
        if databases:
            json_str = self.client.fetch_tables(databases[0])
            print(f"fetch_tables({databases[0]}) result: {json_str}")
            assert '"tables"' in json_str

    def test_fetch_columns(self):
        """测试 fetch_columns - 获取指定 table 的 columns (JSON)"""
        print("Testing fetch_columns")
        databases = self.client.list_databases()
        for db in databases:
            tables = self.client.list_tables(db)
            if tables:
                json_str = self.client.fetch_columns(db, tables[0])
                print(f"fetch_columns({db}, {tables[0]}) result: {json_str}")
                assert '"columns"' in json_str
                break

    def test_fetch_all_metadata(self):
        """测试 fetch_all_metadata - 获取全量元数据 (JSON)"""
        print("Testing fetch_all_metadata")
        json_str = self.client.fetch_all_metadata()
        print(f"fetchAllMetadata result (first 200 chars): {json_str[:200]}")
        assert '"schemas"' in json_str

    def test_list_databases(self):
        """测试 list_databases - 获取数据库列表"""
        print("Testing list_databases")
        databases = self.client.list_databases()
        print(f"Databases: {databases}")
        assert len(databases) > 0

    def test_list_tables(self):
        """测试 list_tables - 获取表列表"""
        print("Testing list_tables")
        databases = self.client.list_databases()
        for db in databases:
            tables = self.client.list_tables(db)
            print(f"Tables in {db}: {tables}")

    def test_list_columns(self):
        """测试 list_columns - 获取字段列表"""
        print("Testing list_columns")
        databases = self.client.list_databases()
        for db in databases:
            tables = self.client.list_tables(db)
            if tables:
                columns = self.client.list_columns(db, tables[0])
                print(f"Columns in {db}.{tables[0]}: {[c.name for c in columns]}")
                assert len(columns) > 0
                for c in columns:
                    assert c.name
                    assert c.data_type
                break

    # ==================== 新增方法测试 ====================

    def test_list_table_comments(self):
        """测试 list_table_comments - 获取表注释映射"""
        print("Testing list_table_comments")
        databases = self.client.list_databases()
        for db in databases:
            comments = self.client.list_table_comments(db)
            print(f"Table comments in {db}: {comments}")
            for table_name, comment in comments.items():
                assert table_name
                assert comment is not None
            # 至少验证返回值是 dict
            assert isinstance(comments, dict)

    def test_list_table_comments_nonexistent_db(self):
        """测试 list_table_comments - 不存在的数据库返回空 dict"""
        comments = self.client.list_table_comments("___nonexistent_db___")
        assert comments == {}

    def test_list_table_key_info(self):
        """测试 list_table_key_info - 获取主键和排序键"""
        print("Testing list_table_key_info")
        databases = self.client.list_databases()
        for db in databases:
            tables = self.client.list_tables(db)
            if tables:
                pk, sk = self.client.list_table_key_info(db, tables[0])
                print(f"Key info for {db}.{tables[0]}: PK={pk}, SK={sk}")
                assert isinstance(pk, list)
                assert isinstance(sk, list)
                break

    def test_list_column_details(self):
        """测试 _list_column_details - 获取字段详情（含 default_expression）"""
        print("Testing list_column_details")
        databases = self.client.list_databases()
        for db in databases:
            tables = self.client.list_tables(db)
            if tables:
                details = self.client._list_column_details(db, tables[0])
                print(f"ColumnDetails in {db}.{tables[0]}: "
                      f"{[f'{d.name}({d.column_type}) default={d.default_value}' for d in details]}")
                assert len(details) > 0
                for d in details:
                    assert d.name
                    assert d.column_type
                    # default_value 可能是空字符串（无默认值的列），但绝不应为 None
                    assert isinstance(d.default_value, str), f"default_value should be str, got {type(d.default_value)}"
                break

    def test_fetch_column_details(self):
        """测试 fetch_column_details - 获取字段详情 JSON（含主键、排序键、索引标签）"""
        print("Testing fetch_column_details")
        databases = self.client.list_databases()
        tested = False
        for db in databases:
            tables = self.client.list_tables(db)
            if tables:
                json_str = self.client.fetch_column_details(db, tables[0])
                print(f"fetch_column_details({db}, {tables[0]}): {json_str}")
                assert '"columns"' in json_str
                assert '"type"' in json_str
                assert '"isPrimaryKey"' in json_str
                assert '"indexTags"' in json_str
                assert '"defaultValue"' in json_str
                assert '"dateFormat"' in json_str
                tested = True
                break
        assert tested, "Should have tested at least one table"

    def test_fetch_column_details_schema_table_in_response(self):
        """验证 fetch_column_details 返回的 JSON 包含 schema 和 table"""
        databases = self.client.list_databases()
        for db in databases:
            tables = self.client.list_tables(db)
            if tables:
                json_str = self.client.fetch_column_details(db, tables[0])
                assert f'"schema": "{db}"' in json_str or f'"schema":"{db}"' in json_str
                assert f'"table": "{tables[0]}"' in json_str or f'"table":"{tables[0]}"' in json_str
                break
