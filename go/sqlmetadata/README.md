# Go SQL metadata provider

`sqlmetadata` 提供固定、只读的数据库元数据查询，支持 ClickHouse、Doris、MySQL 和
PostgreSQL。它不提供任意 SQL、业务数据查询、写入或 DDL API。

## 创建 provider

业务代码通过统一 factory 传结构化配置，SDK 负责驱动选择、DSN 和连接池生命周期：

```go
resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
	Mode: unifiedquery.DirectOnly,
	Direct: &unifiedquery.DirectMetadataConfig{
		Catalog: "analytics", Engine: unifiedquery.EnginePostgreSQL,
		Host: "postgres.example.internal", Port: 5432,
		Username: os.Getenv("POSTGRES_USERNAME"),
		Password: os.Getenv("POSTGRES_PASSWORD"),
		Database: "analytics",
	},
})
if err != nil {
	return err
}
defer resolver.Close()
```

低层 `sqlmetadata.New` 只作为 SDK 内部装配和测试接缝。

`sqlmetadata` 只实现 ClickHouse、Doris、MySQL 和 PostgreSQL。统一 direct engine 枚举位于
`unifiedquery` 包；Hive 使用 `unifiedquery.EngineHive`，由 `hiveserver2metadata` 实现，不属于
SQL provider。

## 支持范围

| 引擎常量 | `ListSchemas` 范围 |
| --- | --- |
| `EngineClickHouse` | 当前身份可见 database |
| `EngineDoris` | ``SHOW DATABASES FROM `internal``` 返回的可见 database |
| `EngineMySQL` | 当前身份可见 database |
| `EnginePostgreSQL` | 配置 physical database 内当前身份可见 schema |

配置 database 只作为初始连接目标，不限制 MySQL/Doris 枚举。`ListSchemas` 默认包含来源实际
可见系统库，传 `false` 时按引擎规则过滤；返回的业务库可继续用于 table/column 下钻。

provider 实现 `unifiedquery.MetadataProvider`，包括 catalog、schema、table、column 和 catalog
properties 和库级权限等固定元数据方法。Hive direct 使用
[`hiveserver2metadata`](../hiveserver2metadata/README.md)。

ClickHouse 分支使用 `SHOW DATABASES`、`SHOW TABLES`、`SHOW FULL COLUMNS` 和
`SHOW CREATE TABLE`，不读取 `system.databases/tables/columns`。具体 `*Provider` 另提供
`ListDatabasePrivileges(ctx, catalog)`，使用整库 `CHECK GRANT` 返回权限；该能力属于公共
`MetadataProvider` interface。Distributed 能力额外检查 cluster、TABLE ENGINE 和全局
REMOTE 权限；Doris、MySQL、PostgreSQL 继续使用原 information schema 路径。

## 验证

单元测试位于根 Go module。四引擎真实基础设施测试位于独立 integration module：

```bash
cd go
go test ./...

cd sqlmetadata/integration
go test -tags=integration ./...
```

真实运行时版本以仓库根目录 `it-versions.json` 为唯一来源。
