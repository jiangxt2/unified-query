"""
ClickHouseMetadataClient tests
"""
import pytest

from unified_query.connectors import ClickHouseMetadataClient


@pytest.mark.integration
class TestClickHouseMetadataClient:
    """ClickHouseMetadataClient tests"""

    @pytest.fixture(autouse=True)
    def setup(self, clickhouse_test_config):
        """Test setup"""
        self.client = ClickHouseMetadataClient(clickhouse_test_config)
        yield
        self.client.close()

    def test_fetch_schemas(self):
        """Fetch schemas as JSON"""
        print("Testing fetch_schemas")
        json_str = self.client.fetch_schemas()
        print(f"fetch_schemas result: {json_str}")
        assert '"schemas"' in json_str

    def test_fetch_tables(self):
        """Fetch schema tables as JSON"""
        print("Testing fetch_tables")
        databases = self.client.list_databases()
        if databases:
            json_str = self.client.fetch_tables(databases[0])
            print(f"fetch_tables({databases[0]}) result: {json_str}")
            assert '"tables"' in json_str

    def test_fetch_columns(self):
        """Fetch table columns as JSON"""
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
        """Fetch all metadata as JSON"""
        print("Testing fetch_all_metadata")
        json_str = self.client.fetch_all_metadata()
        print(f"fetchAllMetadata result (first 200 chars): {json_str[:200]}")
        assert '"schemas"' in json_str

    def test_list_databases(self):
        """List databases"""
        print("Testing list_databases")
        databases = self.client.list_databases()
        print(f"Databases: {databases}")
        assert len(databases) > 0

    def test_list_tables(self):
        """List tables"""
        print("Testing list_tables")
        databases = self.client.list_databases()
        for db in databases:
            tables = self.client.list_tables(db)
            print(f"Tables in {db}: {tables}")

    def test_list_columns(self):
        """List columns"""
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

    # ==================== Additional method tests ====================

    def test_list_table_comments(self):
        """Get the table comment mapping"""
        print("Testing list_table_comments")
        databases = self.client.list_databases()
        for db in databases:
            comments = self.client.list_table_comments(db)
            print(f"Table comments in {db}: {comments}")
            for table_name, comment in comments.items():
                assert table_name
                assert comment is not None
            # At minimum, check that the return value is a dict.
            assert isinstance(comments, dict)

    def test_list_table_comments_nonexistent_db(self):
        """Return an empty dict for a nonexistent database"""
        comments = self.client.list_table_comments("___nonexistent_db___")
        assert comments == {}

    def test_list_table_key_info(self):
        """Get primary and ordering keys"""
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
        """Get detailed columns including default_expression"""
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
                    # default_value may be empty when there is no default, but must not be None.
                    assert isinstance(d.default_value, str), f"default_value should be str, got {type(d.default_value)}"
                break

    def test_fetch_column_details(self):
        """Fetch column details as JSON, including key and index metadata"""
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
        """Check that fetch_column_details includes schema and table"""
        databases = self.client.list_databases()
        for db in databases:
            tables = self.client.list_tables(db)
            if tables:
                json_str = self.client.fetch_column_details(db, tables[0])
                assert f'"schema": "{db}"' in json_str or f'"schema":"{db}"' in json_str
                assert f'"table": "{tables[0]}"' in json_str or f'"table":"{tables[0]}"' in json_str
                break
