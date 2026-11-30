"""
unified-query Python 版本功能测试

测试所有主要功能：
1. 配置读取
2. 连接池管理
3. 查询操作
4. 表操作
5. 插入操作
6. 元数据查询
"""
import logging
import os

from unified_query_api.connectors import (
    CatalogPrivilegeClient,
    ClickHouseConnector,
    ClickHouseMetadataClient,
    GravitinoClient,
)
from unified_query_api.core.config import CatalogPrivilegeConfig, ClickHouseConfig, DorisConfig, GravitinoConfig
from unified_query_api.core.connection_pools import ConnectionPools, EngineType
from unified_query_api.service import PrivilegeCatalogService


def test_config():
    """测试配置读取"""
    print("=" * 60)
    print("[1] 测试配置读取")
    print("=" * 60)

    # ClickHouse 配置
    ch_config = ClickHouseConfig.from_env_file("./.env")
    print("ClickHouse 配置:")
    print(f"  host: {ch_config.host}")
    print(f"  port: {ch_config.port}")


    # Doris 配置
    doris_config = DorisConfig()
    print("\nDoris 配置:")
    print(f"  host: {doris_config.host}")
    print(f"  port: {doris_config.port}")


    # 自定义配置
    custom_config = ClickHouseConfig(
        host="127.0.0.1",
        port=8123
    )
    print("\n自定义 ClickHouse 配置:")
    print(f"  host: {custom_config.host}")
    print(f"  port: {custom_config.port}")

    print("\n[1] 配置读取测试 PASSED!\n")
    return ch_config


def test_connection_pool(config):
    """测试连接池管理"""
    print("=" * 60)
    print("[2] 测试连接池管理")
    print("=" * 60)

    # 创建连接池管理器
    pools = ConnectionPools()

    # 创建 ClickHouse 连接池
    pool = pools.get_or_create_pool(EngineType.CLICKHOUSE, config)
    print(f"ClickHouse 连接池创建成功: {pool}")

    # 获取连接池统计
    stats = pools.get_pool_stats(EngineType.CLICKHOUSE)
    if stats:
        print("连接池统计:")
        print(f"  engine: {stats.engine}")
        print(f"  max_size: {stats.max_size}")
        print(f"  total_connections: {stats.total_connections}")

    # 获取所有连接池统计
    all_stats = pools.get_all_pool_stats()
    print(f"\n所有连接池: {list(all_stats.keys())}")

    # 关闭连接池
    pools.close_all_pools()
    print("连接池已关闭")

    print("\n[2] 连接池管理测试 PASSED!\n")


def test_connector(config):
    """测试连接器"""
    print("=" * 60)
    print("[3] 测试连接器")
    print("=" * 60)

    # 创建 ClickHouse 连接器
    connector = ClickHouseConnector(config)
    print("ClickHouse 连接器创建成功:")
    print(f"  engine_type: {connector.engine_type}")
    print(f"  supports_transactions: {connector.supports_transactions}")

    print("\n[3] 连接器测试 PASSED!\n")
    return connector


def test_query_operations(connector):
    """测试查询操作"""
    print("=" * 60)
    print("[4] 测试查询操作")
    print("=" * 60)

    try:
        # 测试 execute_query
        print("[4.1] execute_query - SELECT 1")
        results, columns, duration = connector.execute_query("SELECT count(*) as count_num from  example_db.test_table")
        print(f"  结果: {results}")
        print(f"  列名: {columns}")
        print(f"  耗时: {duration:.2f}ms")

        # 测试 query_first
        print("\n[4.2] query_first - SELECT 1")
        result = connector.query_first("SELECT * from  example_db.test_table")
        print(f"  结果: {result}")

        # 测试 query_page
        print("\n[4.3] query_page - SELECT 1 LIMIT 1 OFFSET 0")
        results, columns, duration = connector.query_page("SELECT * from  example_db.test_table", offset=0, limit=10)
        print(f"  结果: {results}")

        # 测试 explain_query
        print("\n[4.4] explain_query - EXPLAIN SELECT 1")
        plan = connector.explain_query("SELECT * from  example_db.test_table")
        print(f"  执行计划: {plan}")

        print("\n[4] 查询操作测试 PASSED!")
    except Exception as e:
        print(f"\n[4] 查询操作测试 FAILED: {e}")


def test_table_operations(connector):
    """测试表操作"""
    print("\n" + "=" * 60)
    print("[5] 测试表操作")
    print("=" * 60)

    try:
        # 测试 table_exists
        print("[5.1] table_exists - 检查表是否存在")
        exists = connector.table_exists("example_db", "test_table")
        print(f"  example_db.test_table 存在: {exists}")

        # 测试 create_table
        print("\n[5.2] create_table - 创建自定义字段表")
        columns = [
            {"name": "id", "type": "UInt32", "comment": "用户ID"},
            {"name": "name", "type": "String", "comment": "用户名"},
            {"name": "age", "type": "UInt32", "comment": "年龄"}
        ]
        connector.create_table("example_db", "test_python_table", columns, order_by="id")
        print("  表创建成功")

        # 再次检查表是否存在
        exists = connector.table_exists("example_db", "test_python_table")
        print(f"  example_db.test_python_table 存在: {exists}")

        # 测试 describe_table
        print("\n[5.3] describe_table - 查看表结构")
        schema = connector.describe_table("example_db", "test_python_table")
        print(f"  表结构: {schema}")

        print("\n[5] 表操作测试 PASSED!")
    except Exception as e:
        print(f"\n[5] 表操作测试 FAILED: {e}")


def test_insert_operations(connector):
    """测试插入操作"""
    print("\n" + "=" * 60)
    print("[6] 测试插入操作")
    print("=" * 60)

    try:
        # 确保表存在
        columns = [
            {"name": "id", "type": "UInt32"},
            {"name": "name", "type": "String"},
            {"name": "age", "type": "UInt32"},
            {"name": "city", "type": "String"}
        ]
        connector.create_table("example_db", "test_insert_table", columns, order_by="id")

        # 测试 insert_batch
        print("[6.1] insert_batch - 批量插入多列数据")
        col_names = ["id", "name", "age", "city"]
        data = [
            [1, "张三", 25, "北京"],
            [2, "李四", 30, "上海"],
            [3, "王五", 28, "广州"]
        ]
        inserted, duration = connector.insert_batch("example_db", "test_insert_table", col_names, data)
        print(f"  插入 {inserted} 条数据，耗时 {duration:.2f}ms")

        # 测试多线程插入
        print("\n[6.2] insert_batch - 多线程批量插入")
        data_parallel = [[i, f"user_{i}", 20 + (i % 50), f"city_{i % 10}"] for i in range(1, 200)]
        inserted, duration = connector.insert_batch(
            "example_db", "test_insert_table", col_names, data_parallel,
            batch_size=10000, parallelism=4
        )
        print(f"  多线程插入 {inserted} 条数据，耗时 {duration:.2f}ms")

        # 查询验证
        print("\n[6.3] 查询验证插入的数据")
        results, _, _ = connector.execute_query("SELECT * FROM example_db.test_insert_table")
        print(f"  查询到 {len(results)} 条数据:")
        for row in results[:5]:  # 只显示前5条
            print(f"    {row}")

        # 测试 insert_ids_batch
        print("\n[6.4] insert_ids_batch - 批量插入 ID")
        # 先创建一个只有 id 的表
        id_columns = [{"name": "id", "type": "UInt32"}]
        connector.create_table("example_db", "test_id_table", id_columns, order_by="id")
        ids = [1, 2, 3, 4, 5]
        inserted, duration = connector.insert_ids_batch("example_db", "test_id_table", ids)
        print(f"  插入 {inserted} 条 ID 数据，耗时 {duration:.2f}ms")

        print("\n[6] 插入操作测试 PASSED!")
        connector.execute_update("drop table example_db.test_id_table")
        connector.execute_update("drop table example_db.test_insert_table")
        connector.execute_update("drop table example_db.test_python_table")
    except Exception as e:
        print(f"\n[6] 插入操作测试 FAILED: {e}")


def test_metadata_client(config):
    """测试元数据查询"""
    print("\n" + "=" * 60)
    print("[7] 测试元数据查询")
    print("=" * 60)

    try:
        client = ClickHouseMetadataClient(config)

        # 测试 list_databases
        print("[7.1] list_databases - 获取所有数据库")
        databases = client.list_databases()
        print(f"  databases: {databases}")

        # 测试 list_tables
        print("\n[7.2] list_tables - 获取表列表")
        if databases:
            tables = client.list_tables(databases[1])
            print(f"  {databases[1]}: {tables}")

        # 测试 list_columns
        print("\n[7.3] list_columns - 获取字段列表")
        if databases and tables:
            columns = client.list_columns(databases[1], tables[1])
            print(f"  {databases[1]}.{tables[1]}: {[c.name for c in columns]}")

        # 测试 fetch_schemas
        print("\n[7.4] fetch_schemas - 获取所有 schema (JSON)")
        json_str = client.fetch_schemas()
        print(f"  {json_str}")

        # 测试 fetch_tables
        print("\n[7.5] fetch_tables - 获取 tables (JSON)")
        if databases:
            json_str = client.fetch_tables()
            print(f"  {json_str}")

        # 测试 fetch_tables(指定schema)
        print("\n[7.5.1] fetch_tables - 获取 tables (JSON)")
        if databases:
            json_str = client.fetch_tables(databases[1])
            print(f"  {json_str}")

        # 测试 fetch_columns
        print("\n[7.6] fetch_columns - 获取 columns (JSON)")
        if databases and tables:
            json_str = client.fetch_columns(databases[1], tables[1])
            print(f"  {json_str}")

        # 测试 fetch_all_metadata
        print("\n[7.7] fetch_all_metadata - 获取全量元数据 (JSON)")
        json_str = client.fetch_all_metadata()
        print(f"  {json_str}")

        client.close()
        print("\n[7] 元数据查询测试 PASSED!")
    except Exception as e:
        print(f"\n[7] 元数据查询测试 FAILED: {e}")


def test_gravitino_client():
    """测试 Gravitino 元数据查询"""
    print("\n" + "=" * 60)
    print("[8] 测试 Gravitino 元数据查询")
    print("=" * 60)

    try:
        # 使用配置文件（必须配置 GRAVITINO_HOST, GRAVITINO_PORT, GRAVITINO_METALAKE 环境变量）
        # config = GravitinoConfig()

        # 直接传参
        # config = GravitinoConfig(
        #     host="127.0.0.1",
        #     port=8091,
        #     metalake="metalake_demo"
        # )
        # 读.env配置
        config = GravitinoConfig.from_env_file("./.env")
        client = GravitinoClient(config)

        # 测试 fetch_catalogs
        print("[8.1] fetch_catalogs - 获取所有 catalogs")
        catalogs_json = client.fetch_catalogs()
        print(f"  {catalogs_json}")

        # 测试 fetch_schemas
        print("\n[8.2] fetch_schemas - 获取 schemas")
        schemas_json = client.fetch_schemas("clickhouse")
        print(f"  {schemas_json}")

        # 测试 fetch_tables (指定 schema)
        print("\n[8.3] fetch_tables - 获取 tables (指定 schema)")
        tables_json = client.fetch_tables("clickhouse","example_db")
        print(f"  {tables_json}")

        # 测试 fetch_tables (不指定 schema)
        print("\n[8.4] fetch_tables - 获取 tables (不指定 schema)")
        all_tables_json = client.fetch_tables("clickhouse")
        print(f"  {all_tables_json}")

        # 测试 fetch_columns
        print("\n[8.5] fetch_columns - 获取 columns")
        columns_json = client.fetch_columns("clickhouse", "example_db", "test_table")
        print(f"  {columns_json}")

        # # 测试 fetch_all_metadata
        print("\n[8.6] fetch_all_metadata - 获取全量元数据")
        metadata_json = client.fetch_all_metadata()
        print(f"  {metadata_json}")

        client.close()
        print("\n[8] Gravitino 元数据查询测试 PASSED!")
    except Exception as e:
        print(f"\n[8] Gravitino 元数据查询测试 FAILED: {e}")


def test_privilege_catalog_service():
    """测试权限目录服务"""
    print("\n" + "=" * 60)
    print("[9] 测试权限目录服务")
    print("=" * 60)

    try:
        privilege_config = CatalogPrivilegeConfig.from_env_file("./.env")
        privilege_client = CatalogPrivilegeClient(privilege_config)

        ch_config = ClickHouseConfig.from_env_file("./.env")
        metadata_client = ClickHouseMetadataClient(ch_config)

        service = PrivilegeCatalogService(privilege_client, metadata_client)

        print("[9.1] privilege_fetch_databases - 获取当前身份可访问的数据库")
        databases_json = service.privilege_fetch_schemas()
        print(f"  {databases_json}")

        print("\n[9.2] privilege_fetch_tables - 获取 example_catalog 库下的表")
        tables_json = service.privilege_fetch_tables("test_db")
        print(f"  {tables_json}")

        print("\n[9.3] privilege_fetch_columns - 查询表字段")
        columns_json = service.privilege_fetch_columns("test_db", "cohort_assets")
        print(f"  {columns_json}")

        print("\n[9] 权限目录服务测试 PASSED!")

    except Exception as e:
        print(f"\n[9] 权限目录服务测试 FAILED: {e}")



def main():
    """主测试函数"""
    print("=" * 60)
    print("unified-query Python 版本功能测试")
    print("=" * 60)
    print()

    # 1. 测试配置
    config = test_config()

    # 2. 测试连接池
    test_connection_pool(config)

    # 3. 测试连接器
    #connector = test_connector(config)

    # 4. 测试查询操作
    #test_query_operations(connector)

    # 5. 测试表操作
    #test_table_operations(connector)

    # 6. 测试插入操作
    #test_insert_operations(connector)

    # 7. 测试元数据查询
    test_metadata_client(config)

    # 8. 测试 Gravitino 元数据查询
    test_gravitino_client()

    # 9. 测试权限目录服务
    test_privilege_catalog_service()

    print("=" * 60)
    print("所有测试完成！")
    print("=" * 60)


def setup_logging():
    """配置日志写入文件，控制台只保留 print 输出"""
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
