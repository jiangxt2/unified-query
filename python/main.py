"""
Unified Query Python feature checks

Exercise the main features:
1. Configuration loading
2. Connection-pool management
3. Query operations
4. Table operations
5. Insert operations
6. Metadata queries
"""
import logging
import os

from unified_query.connectors import (
    CatalogPrivilegeClient,
    ClickHouseConnector,
    ClickHouseMetadataClient,
    GravitinoClient,
)
from unified_query.core.config import CatalogPrivilegeConfig, ClickHouseConfig, DorisConfig, GravitinoConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType
from unified_query.service import PrivilegeCatalogService


def test_config():
    """Test configuration loading"""
    print("=" * 60)
    print("[1] Test configuration loading")
    print("=" * 60)

    # ClickHouse configuration
    ch_config = ClickHouseConfig.from_env_file("./.env")
    print("ClickHouse configuration:")
    print(f"  host: {ch_config.host}")
    print(f"  port: {ch_config.port}")


    # Doris configuration
    doris_config = DorisConfig()
    print("\nDoris configuration:")
    print(f"  host: {doris_config.host}")
    print(f"  port: {doris_config.port}")


    # Custom configuration
    custom_config = ClickHouseConfig(
        host="127.0.0.1",
        port=8123
    )
    print("\nCustom ClickHouse configuration:")
    print(f"  host: {custom_config.host}")
    print(f"  port: {custom_config.port}")

    print("\n[1] Configuration loading check PASSED!\n")
    return ch_config


def test_connection_pool(config):
    """Test connection-pool management"""
    print("=" * 60)
    print("[2] Test connection-pool management")
    print("=" * 60)

    # Create the connection-pool manager.
    pools = ConnectionPools()

    # Create a ClickHouse pool.
    pool = pools.get_or_create_pool(EngineType.CLICKHOUSE, config)
    print(f"ClickHouse pool created: {pool}")

    # Get pool statistics.
    stats = pools.get_pool_stats(EngineType.CLICKHOUSE)
    if stats:
        print("Pool statistics:")
        print(f"  engine: {stats.engine}")
        print(f"  max_size: {stats.max_size}")
        print(f"  total_connections: {stats.total_connections}")

    # Get statistics for all pools.
    all_stats = pools.get_all_pool_stats()
    print(f"\nAll pools: {list(all_stats.keys())}")

    # Close the pool.
    pools.close_all_pools()
    print("Pool closed")

    print("\n[2] Connection-pool management check PASSED!\n")


def test_connector(config):
    """Test connectors"""
    print("=" * 60)
    print("[3] Test connectors")
    print("=" * 60)

    # Create a ClickHouse connector.
    connector = ClickHouseConnector(config)
    print("ClickHouse connector created:")
    print(f"  engine_type: {connector.engine_type}")
    print(f"  supports_transactions: {connector.supports_transactions}")

    print("\n[3] Connector check PASSED!\n")
    return connector


def test_query_operations(connector):
    """Test query operations"""
    print("=" * 60)
    print("[4] Test query operations")
    print("=" * 60)

    try:
        # Test execute_query.
        print("[4.1] execute_query - SELECT 1")
        results, columns, duration = connector.execute_query("SELECT count(*) as count_num from  example_db.test_table")
        print(f"  Result: {results}")
        print(f"  Columns: {columns}")
        print(f"  Elapsed: {duration:.2f}ms")

        # Test query_first.
        print("\n[4.2] query_first - SELECT 1")
        result = connector.query_first("SELECT * from  example_db.test_table")
        print(f"  Result: {result}")

        # Test query_page.
        print("\n[4.3] query_page - SELECT 1 LIMIT 1 OFFSET 0")
        results, columns, duration = connector.query_page("SELECT * from  example_db.test_table", offset=0, limit=10)
        print(f"  Result: {results}")

        # Test explain_query.
        print("\n[4.4] explain_query - EXPLAIN SELECT 1")
        plan = connector.explain_query("SELECT * from  example_db.test_table")
        print(f"  Execution plan: {plan}")

        print("\n[4] Query operation check PASSED!")
    except Exception as e:
        print(f"\n[4] Query operation check FAILED: {e}")


def test_table_operations(connector):
    """Test table operations"""
    print("\n" + "=" * 60)
    print("[5] Test table operations")
    print("=" * 60)

    try:
        # Test table_exists.
        print("[5.1] table_exists - check whether the table exists")
        exists = connector.table_exists("example_db", "test_table")
        print(f"  example_db.test_table exists: {exists}")

        # Test create_table.
        print("\n[5.2] create_table - create a table with custom columns")
        columns = [
            {"name": "id", "type": "UInt32", "comment": "User ID"},
            {"name": "name", "type": "String", "comment": "Username"},
            {"name": "age", "type": "UInt32", "comment": "Age"}
        ]
        connector.create_table("example_db", "test_python_table", columns, order_by="id")
        print("  Table created")

        # Check table existence again.
        exists = connector.table_exists("example_db", "test_python_table")
        print(f"  example_db.test_python_table exists: {exists}")

        # Test describe_table.
        print("\n[5.3] describe_table - inspect table schema")
        schema = connector.describe_table("example_db", "test_python_table")
        print(f"  Table schema: {schema}")

        print("\n[5] Table operation check PASSED!")
    except Exception as e:
        print(f"\n[5] Table operation check FAILED: {e}")


def test_insert_operations(connector):
    """Test insert operations"""
    print("\n" + "=" * 60)
    print("[6] Test insert operations")
    print("=" * 60)

    try:
        # Ensure the table exists.
        columns = [
            {"name": "id", "type": "UInt32"},
            {"name": "name", "type": "String"},
            {"name": "age", "type": "UInt32"},
            {"name": "city", "type": "String"}
        ]
        connector.create_table("example_db", "test_insert_table", columns, order_by="id")

        # Test insert_batch.
        print("[6.1] insert_batch - insert multi-column batches")
        col_names = ["id", "name", "age", "city"]
        data = [
            [1, "Alice", 25, "North"],
            [2, "Bob", 30, "East"],
            [3, "Carol", 28, "South"]
        ]
        inserted, duration = connector.insert_batch("example_db", "test_insert_table", col_names, data)
        print(f"  Inserted {inserted} rows in {duration:.2f}ms")

        # Test parallel insertion.
        print("\n[6.2] insert_batch - parallel batch insertion")
        data_parallel = [[i, f"user_{i}", 20 + (i % 50), f"city_{i % 10}"] for i in range(1, 200)]
        inserted, duration = connector.insert_batch(
            "example_db", "test_insert_table", col_names, data_parallel,
            batch_size=10000, parallelism=4
        )
        print(f"  Inserted {inserted} rows in parallel in {duration:.2f}ms")

        # Verify the inserted data.
        print("\n[6.3] Query and verify inserted rows")
        results, _, _ = connector.execute_query("SELECT * FROM example_db.test_insert_table")
        print(f"  Retrieved {len(results)} rows:")
        for row in results[:5]:  # Show only the first five rows.
            print(f"    {row}")

        # Test insert_ids_batch.
        print("\n[6.4] insert_ids_batch - insert IDs in batches")
        # First create a table containing only id.
        id_columns = [{"name": "id", "type": "UInt32"}]
        connector.create_table("example_db", "test_id_table", id_columns, order_by="id")
        ids = [1, 2, 3, 4, 5]
        inserted, duration = connector.insert_ids_batch("example_db", "test_id_table", ids)
        print(f"  Inserted {inserted} IDs in {duration:.2f}ms")

        print("\n[6] Insert operation check PASSED!")
        connector.execute_update("drop table example_db.test_id_table")
        connector.execute_update("drop table example_db.test_insert_table")
        connector.execute_update("drop table example_db.test_python_table")
    except Exception as e:
        print(f"\n[6] Insert operation check FAILED: {e}")


def test_metadata_client(config):
    """Test metadata queries"""
    print("\n" + "=" * 60)
    print("[7] Test metadata queries")
    print("=" * 60)

    try:
        client = ClickHouseMetadataClient(config)

        # Test list_databases.
        print("[7.1] list_databases - list databases")
        databases = client.list_databases()
        print(f"  databases: {databases}")

        # Test list_tables.
        print("\n[7.2] list_tables - list tables")
        if databases:
            tables = client.list_tables(databases[1])
            print(f"  {databases[1]}: {tables}")

        # Test list_columns.
        print("\n[7.3] list_columns - list columns")
        if databases and tables:
            columns = client.list_columns(databases[1], tables[1])
            print(f"  {databases[1]}.{tables[1]}: {[c.name for c in columns]}")

        # Test fetch_schemas.
        print("\n[7.4] fetch_schemas - fetch schemas (JSON)")
        json_str = client.fetch_schemas()
        print(f"  {json_str}")

        # Test fetch_tables.
        print("\n[7.5] fetch_tables - fetch tables (JSON)")
        if databases:
            json_str = client.fetch_tables()
            print(f"  {json_str}")

        # Test fetch_tables for a specific schema.
        print("\n[7.5.1] fetch_tables - fetch tables (JSON)")
        if databases:
            json_str = client.fetch_tables(databases[1])
            print(f"  {json_str}")

        # Test fetch_columns.
        print("\n[7.6] fetch_columns - fetch columns (JSON)")
        if databases and tables:
            json_str = client.fetch_columns(databases[1], tables[1])
            print(f"  {json_str}")

        # Test fetch_all_metadata.
        print("\n[7.7] fetch_all_metadata - fetch all metadata (JSON)")
        json_str = client.fetch_all_metadata()
        print(f"  {json_str}")

        client.close()
        print("\n[7] Metadata query check PASSED!")
    except Exception as e:
        print(f"\n[7] Metadata query check FAILED: {e}")


def test_gravitino_client():
    """Test Gravitino metadata queries"""
    print("\n" + "=" * 60)
    print("[8] Test Gravitino metadata queries")
    print("=" * 60)

    try:
        # Use configuration; GRAVITINO_HOST, GRAVITINO_PORT, and GRAVITINO_METALAKE are required.
        # config = GravitinoConfig()

        # Pass arguments directly.
        # config = GravitinoConfig(
        #     host="127.0.0.1",
        #     port=8091,
        #     metalake="metalake_demo"
        # )
        # Read .env configuration.
        config = GravitinoConfig.from_env_file("./.env")
        client = GravitinoClient(config)

        # Test fetch_catalogs.
        print("[8.1] fetch_catalogs - list catalogs")
        catalogs_json = client.fetch_catalogs()
        print(f"  {catalogs_json}")

        # Test fetch_schemas.
        print("\n[8.2] fetch_schemas - fetch schemas")
        schemas_json = client.fetch_schemas("clickhouse")
        print(f"  {schemas_json}")

        # Test fetch_tables for a specific schema.
        print("\n[8.3] fetch_tables - fetch tables for a schema")
        tables_json = client.fetch_tables("clickhouse","example_db")
        print(f"  {tables_json}")

        # Test fetch_tables without a schema.
        print("\n[8.4] fetch_tables - fetch tables without a schema")
        all_tables_json = client.fetch_tables("clickhouse")
        print(f"  {all_tables_json}")

        # Test fetch_columns.
        print("\n[8.5] fetch_columns - fetch columns")
        columns_json = client.fetch_columns("clickhouse", "example_db", "test_table")
        print(f"  {columns_json}")

        # # Test fetch_all_metadata.
        print("\n[8.6] fetch_all_metadata - fetch all metadata")
        metadata_json = client.fetch_all_metadata()
        print(f"  {metadata_json}")

        client.close()
        print("\n[8] Gravitino metadata query check PASSED!")
    except Exception as e:
        print(f"\n[8] Gravitino metadata query check FAILED: {e}")


def test_privilege_catalog_service():
    """Test the privilege catalog service"""
    print("\n" + "=" * 60)
    print("[9] Test the privilege catalog service")
    print("=" * 60)

    try:
        privilege_config = CatalogPrivilegeConfig.from_env_file("./.env")
        privilege_client = CatalogPrivilegeClient(privilege_config)

        ch_config = ClickHouseConfig.from_env_file("./.env")
        metadata_client = ClickHouseMetadataClient(ch_config)

        service = PrivilegeCatalogService(privilege_client, metadata_client)

        print("[9.1] privilege_fetch_databases - list databases visible to the current identity")
        databases_json = service.privilege_fetch_schemas()
        print(f"  {databases_json}")

        print("\n[9.2] privilege_fetch_tables - list tables in example_catalog")
        tables_json = service.privilege_fetch_tables("test_db")
        print(f"  {tables_json}")

        print("\n[9.3] privilege_fetch_columns - list table columns")
        columns_json = service.privilege_fetch_columns("test_db", "cohort_assets")
        print(f"  {columns_json}")

        print("\n[9] Privilege catalog service check PASSED!")

    except Exception as e:
        print(f"\n[9] Privilege catalog service check FAILED: {e}")



def main():
    """Main test function."""
    print("=" * 60)
    print("Unified Query Python feature checks")
    print("=" * 60)
    print()

    # 1. Test configuration
    config = test_config()

    # 2. Test the connection pool
    test_connection_pool(config)

    # 3. Test connectors
    #connector = test_connector(config)

    # 4. Test query operations
    #test_query_operations(connector)

    # 5. Test table operations
    #test_table_operations(connector)

    # 6. Test insert operations
    #test_insert_operations(connector)

    # 7. Test metadata queries
    test_metadata_client(config)

    # 8. Test Gravitino metadata queries
    test_gravitino_client()

    # 9. Test the privilege catalog service
    test_privilege_catalog_service()

    print("=" * 60)
    print("All checks completed!")
    print("=" * 60)


def setup_logging():
    """Write logs to a file and leave print output on the console."""
    log_dir = "logs"
    os.makedirs(log_dir, exist_ok=True)
    logging.basicConfig(
        filename=os.path.join(log_dir, "unified-query.txt"),
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        encoding="utf-8"
    )


if __name__ == "__main__":
    setup_logging()
    main()
