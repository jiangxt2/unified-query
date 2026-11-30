# Unified Query Go SDK

Go SDK 提供 Gravitino、JDBC 和 HiveServer2 的固定只读元数据接口，不提供业务数据查询、
任意 SQL、写入或 DDL API。

## 功能

- Gravitino catalog、schema、table 和 column 元数据；
- catalog 非敏感属性过滤；
- Resolver 级 `GRAVITINO_ONLY`、`DIRECT_ONLY`、`GRAVITINO_THEN_DIRECT`；
- `sqlmetadata`：ClickHouse、Doris、MySQL、PostgreSQL；
- `hiveserver2metadata`：通过结构化 TCLI operation 读取 Hive 元数据；
- `metadatafactory`：从结构化配置完成驱动选择、DSN 构造、连接创建和资源关闭。

## Go 模块

源码模块路径为 `github.com/jiangxt2/unified-query/go/v2`。从源码目录运行测试：

```bash
cd go
go test ./...
```

仓库发布相应 Go 版本后，可通过该模块路径安装。尚未发布的版本不能通过 `go get` 获取。

## 使用示例

```go
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jiangxt2/unified-query/go/v2"
)

func main() {
	client := unifiedquery.NewGravitinoClient(unifiedquery.GravitinoConfig{
		URI:         "https://gravitino.example.internal",
		HTTPTimeout: 30 * time.Second,
		Username:    os.Getenv("GRAVITINO_USERNAME"),
		Password:    os.Getenv("GRAVITINO_PASSWORD"),
	})

	catalogs, err := client.ListCatalogs(context.Background(), "production")
	if err != nil {
		panic(err)
	}
	for _, catalog := range catalogs {
		fmt.Println(catalog.Name)
	}
}
```

Basic Auth 优先通过 `Username` 和 `Password` 传入。兼容已有连接串时会提取 URI userinfo，
并从保存的 URI、日志、错误和 fallback reason 中移除。示例凭据必须通过环境变量注入。

## Gravitino API

| 方法 | 说明 |
| --- | --- |
| `ListCatalogs` | 列出 catalog |
| `ListSchemas` | 列出 schema |
| `ListTables` | 列出 table；不额外合并 view |
| `LoadTable` | 获取单表和列详情 |
| `FetchMetadata` | 递归读取一个 catalog；单表失败跳过 |
| `FetchAllMetadata` / `FetchAllMetadataStrict` | 递归读取全部 catalog；遇错停止 |
| `FetchAllMetadataLenient` | 跳过不可用 catalog/schema |
| `GetCatalogProperties` | 返回过滤后的非敏感属性 |

## Resolver 装配

推荐入口只接收一个完整配置。下面示例创建 MySQL 直连 resolver；用户名和密码可通过环境变量传入，
调用方无需注册驱动、拼接 DSN 或调用 `sql.Open`：

```go
resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
	Mode: unifiedquery.DirectOnly,
	Direct: &unifiedquery.DirectMetadataConfig{
		Catalog:  "sales",
		Engine:   unifiedquery.EngineMySQL,
		Host:     "mysql.example.internal",
		Port:     3306,
		Username: os.Getenv("MYSQL_USERNAME"),
		Password: os.Getenv("MYSQL_PASSWORD"),
		Database: "sales",
	},
})
if err != nil {
	return err
}
defer resolver.Close()

catalogs, err := resolver.ListCatalogs(ctx)
schemas, err := resolver.ListSchemas(ctx, "sales")        // 默认包括系统库
business, err := resolver.ListSchemas(ctx, "sales", false) // 排除系统库
tables, err := resolver.ListTables(ctx, "sales", "orders")
```

Gravitino 优先、直连兜底必须同时给出两端配置：

```go
config := unifiedquery.MetadataResolverConfig{
	Mode: unifiedquery.GravitinoThenDirect,
	Direct: &unifiedquery.DirectMetadataConfig{
		Catalog: "sales", Engine: unifiedquery.EngineMySQL, Host: "mysql.example.internal",
		Username: os.Getenv("MYSQL_USERNAME"), Password: os.Getenv("MYSQL_PASSWORD"),
		Database: "sales",
	},
	Gravitino: &unifiedquery.GravitinoMetadataConfig{
		Connection: unifiedquery.GravitinoConfig{
			URI: "https://gravitino.example.internal",
			Username: os.Getenv("GRAVITINO_USERNAME"),
			Password: os.Getenv("GRAVITINO_PASSWORD"),
		},
		Metalake: "production",
	},
}
```

统一 direct engine 常量位于 `unifiedquery` 包：`EngineClickHouse`、`EngineDoris`、`EngineMySQL`、
`EnginePostgreSQL` 和 `EngineHive`，对应值分别为 `clickhouse`、`doris`、`mysql`、`postgresql` 和
`hive`。`EngineDorisInstance`、`EngineMySQLInstance` 和 `EnginePostgreSQLDatabase` 是兼容别名，
不是新的引擎。端口为 0 时使用引擎默认端口；
database 为空时使用引擎默认值；catalog 为空时使用 canonical engine 名。`hive` 只创建
HiveServer2 provider。MySQL 和 Doris 默认列出当前身份可见的全部 database，并允许对返回项继续
查询表和列。

`DIRECT_ONLY` 缺 direct、`GRAVITINO_ONLY` 缺 Gravitino、或 `GRAVITINO_THEN_DIRECT` 缺任一端时，
factory 在创建资源前返回 `INVALID_CONFIG`，不静默降级。配置可通过
`ParseMetadataResolverConfigJSON` 或 `LoadMetadataResolverConfigEnv`（默认 `UQ_METADATA_CONFIG`）加载。
配置对象的字符串表示会隐藏密码；仍不得主动记录完整配置或 JSON。

旧的 named source/binding、注入连接、metastore 和租户维度构造方式不提供运行时转换；迁移时统一使用
`MetadataResolverConfig` 和 `metadatafactory.NewResolver(config)`。完整的新旧构造对照见
[Go API 一次性迁移说明](../docs/api/go-api.md#一次性迁移说明)。

具体回退类别和 fail-closed 边界以[兼容矩阵](../docs/compatibility-matrix.md#错误与回退)为准。
`resolver.ListDatabasePrivileges(ctx, catalog)` 是 `MetadataProvider` 与 resolver 的正式方法。
ClickHouse 直连通过整库 `CHECK GRANT` 填充权限指针，Gravitino 路径返回 `nil`；Distributed 能力还检查可见 cluster、
`TABLE ENGINE ON Distributed` 和全局 `REMOTE ON *.*`。

`ListSchemas` 省略可选参数或显式传 `true` 时保留来源可见系统库；传 `false` 时过滤。
`mysql-instance`、`doris-instance`、`postgresql-database` 仅保留为兼容 engine 别名。

## Provider

- [SQL metadata provider](sqlmetadata/README.md)
- [HiveServer2 metadata provider](hiveserver2metadata/README.md)
- [完整 Go API](../docs/api/go-api.md)

## 测试

```bash
cd go

# 根 module 单元测试
go test ./...

# 根 module Gravitino 集成测试
go test -tags=integration ./...

# 四引擎 SQL provider、HiveServer2 与 Gravitino Hive 集成测试
cd sqlmetadata/integration
go test -tags=integration ./...
```

集成测试版本读取仓库根目录 `it-versions.json`。外部 Gravitino 环境可通过
`GRAVITINO_URI`、`GRAVITINO_METALAKE`、`GRAVITINO_CATALOG` 和可选认证环境变量配置。
上述命令是验证入口，不表示本次文档修改已重新执行长耗时测试。
