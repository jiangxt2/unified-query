# Unified Query Go API

## 适用范围

Go SDK 只提供固定、只读的元数据 API：Gravitino、ClickHouse、Doris、MySQL、PostgreSQL 和
HiveServer2。它不提供业务数据查询、任意 SQL、写入或 DDL。

## Go 模块

源码模块路径为 `github.com/jiangxt2/unified-query/go/v2`：

```go
import unifiedquery "github.com/jiangxt2/unified-query/go/v2"
```

仓库发布相应 Go 版本后可使用该路径安装；本地开发和测试使用仓库内 `go/` 目录。

## GravitinoClient

```go
client := unifiedquery.NewGravitinoClient(unifiedquery.GravitinoConfig{
	URI:         "https://gravitino.example.internal",
	HTTPTimeout: 30 * time.Second,
	Username:    os.Getenv("GRAVITINO_USERNAME"),
	Password:    os.Getenv("GRAVITINO_PASSWORD"),
})
```

`HTTPTimeout=0` 时默认为 10 秒。Basic Auth 优先使用字段配置；为兼容旧连接串，URI userinfo
会被提取为认证头并从保存的 URI、日志和错误链中移除。

### Gravitino 方法

```go
ListCatalogs(ctx, metalake) ([]CatalogInfo, error)
ListSchemas(ctx, metalake, catalog) ([]SchemaInfo, error)
ListTables(ctx, metalake, catalog, schema) ([]TableInfo, error)
LoadTable(ctx, metalake, catalog, schema, table) (*TableDetail, error)
FetchMetadata(ctx, metalake, catalog) ([]DatabaseMeta, error)
FetchAllMetadata(ctx, metalake) (map[string]map[string][]string, error)
FetchAllMetadataStrict(ctx, metalake) (map[string]map[string][]string, error)
FetchAllMetadataLenient(ctx, metalake) (map[string]map[string][]string, []error, error)
GetCatalogProperties(ctx, metalake, catalog) (map[string]string, error)
```

`ListTables` 调用 Gravitino `/tables`，不额外合并 view。`FetchMetadata` 在单表读取失败时跳过；
`FetchAllMetadata` 和显式的 `FetchAllMetadataStrict` 遇错停止，`FetchAllMetadataLenient` 返回被跳过
catalog/schema 的错误列表。

`FetchMetadata`、`FetchAllMetadata` 和 `FetchAllMetadataLenient` 都没有数量上限或分页参数，会按
catalog、schema、table 逐层发起串行请求并在内存中组装结果；对象较多时可能长时间运行并返回
较大结果。新调用优先使用 `ListSchemas`、`ListTables` 和 `LoadTable` 等定向入口。

`GetCatalogProperties` 过滤包含 password、secret、token、credential 等敏感片段的 key，以及值中
含内嵌凭据的 URL。不得把返回属性用作动态构造直连凭据。

## 统一元数据模型

核心接口：

```go
type MetadataProvider interface {
	Source() MetadataSource
	Engine() string
	ListCatalogs(context.Context) ([]CatalogMetadata, error)
	ListSchemas(context.Context, string, ...bool) ([]SchemaMetadata, error)
	ListTables(context.Context, string, string) ([]TableMetadata, error)
	LoadTable(context.Context, string, string, string) (*TableMetadata, error)
	ListColumns(context.Context, string, string, string) ([]ColumnMetadata, error)
	ListPartitions(context.Context, string, string, string, int) ([]PartitionMetadata, error)
	GetCatalogProperties(context.Context, string) (map[string]string, error)
	ListDatabasePrivileges(context.Context, string) ([]DatabasePrivilegeMetadata, error)
	Close() error
}
```

Go 保留现有 `URI` 配置，兼容 HTTPS、path prefix 和已有调用方；也接受结构化的
`host`/`port` 形式，缺少 URI 时由 SDK 构造 `http://host:port`。URI 优先于 host/port。
Resolver JSON 对 URI userinfo、query 和 fragment 执行严格校验；独立 legacy
`NewGravitinoClient` 入口保留历史 URI userinfo 兼容行为。
Hive direct 的公共 JSON timeout 字段使用秒整数 `connectTimeoutSeconds` 和
`operationTimeoutSeconds`；代码层原有的 `time.Duration` 字段继续兼容，但不再作为 resolver JSON
字段接受；`queryTimeoutSeconds` 也作为旧操作超时字段兼容。旧 JSON 中的 `connectTimeout`/
`operationTimeout` 会以 `INVALID_CONFIG` 拒绝，避免把秒误解为纳秒。

来源是 `GRAVITINO` 或 `JDBC`。HiveServer2 direct 返回 `JDBC`，
catalog properties 通过 `metadataTransport=hiveserver2` 区分通道。表模型包含列、partition key、
可选 partition、owner、location、storage format、table properties 和 SerDe。Gravitino
`lakehouse-generic` 本次只支持 `format=lance` 的 Generic Lakehouse table；`lakehouse-iceberg`
保留其 table detail 中可表达的 format-related properties。两者均不属于 direct engine。

Go 公共模型沿用既有 `encoding/json` 兼容行为：值为 `nil` 的 `defaultValue` 和空或 `nil` 的
`properties` 会被省略。消费方必须把缺失的 `defaultValue` 解释为 `null`，把缺失的
`properties` 解释为空属性；Hive nullable 未知时 `properties.hiveNullable=unknown` 非空，因此
该键始终进入 JSON。

## Resolver 配置

```go
config, err := unifiedquery.ParseMetadataResolverConfigJSON(document)
config, err := unifiedquery.LoadMetadataResolverConfigEnv("") // UQ_METADATA_CONFIG
```

JSON 结构：

```json
{
  "metadata": {
    "mode": "GRAVITINO_THEN_DIRECT",
    "direct": {
      "catalog": "analytics",
      "engine": "postgresql",
      "host": "postgres.example.internal",
      "port": 5432,
      "username": "reader",
      "password": "${POSTGRES_PASSWORD}",
      "database": "analytics"
    },
    "gravitino": {
      "connection": {
        "URI": "https://gravitino.example.internal",
        "Username": "metadata-user",
        "Password": "${GRAVITINO_PASSWORD}",
        "httpTimeoutSeconds": 10
      },
      "metalake": "production"
    }
  }
}
```

JSON 中的 `${...}` 不会自动展开；调用方必须在解析前通过受保护的配置系统注入真实密码。
`httpTimeoutSeconds` 默认 10 秒，控制单个 Gravitino HTTP 请求；Go 代码调用仍可使用已有的
`HTTPTimeout time.Duration`，新字段存在时优先使用它。
resolver-only JSON 顶层只能是裸 metadata section，或只包含 `metadata` 的 envelope；完整应用配置
应由应用层先选出 `metadata` section 后再传入解析器。
`DIRECT_ONLY` 必须有 `direct`，`GRAVITINO_ONLY` 必须有 `gravitino`，
`GRAVITINO_THEN_DIRECT` 必须同时有两者。直连 catalog 为空时使用 canonical engine 名。统一 direct
engine 常量位于 `unifiedquery` 包：`EngineClickHouse`、`EngineDoris`、`EngineMySQL`、
`EnginePostgreSQL` 和 `EngineHive`；`EngineDorisInstance`、`EngineMySQLInstance`、
`EnginePostgreSQLDatabase` 仅是兼容别名。

```go
type MetadataEngine string

const (
	EngineClickHouse   MetadataEngine = "clickhouse"
	EngineDoris        MetadataEngine = "doris"
	EngineMySQL        MetadataEngine = "mysql"
	EnginePostgreSQL   MetadataEngine = "postgresql"
	EngineHive         MetadataEngine = "hive"
)
```

导出的配置和装配入口为：

```go
type MetadataResolverConfig struct {
	Mode      FallbackStrategy
	Direct    *DirectMetadataConfig
	Gravitino *GravitinoMetadataConfig
}

func ParseMetadataResolverConfigJSON(data []byte) (MetadataResolverConfig, error)
func LoadMetadataResolverConfigEnv(variable string) (MetadataResolverConfig, error)
func NewMetadataResolver(
	config MetadataResolverConfig,
	gravitino MetadataProvider,
	direct MetadataProvider,
) (*MetadataResolver, error)
```

`NewMetadataResolver` 是 provider 单测接缝；业务代码使用下面的 factory。

## Factory 装配

```go
resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
	Mode: unifiedquery.DirectOnly,
	Direct: &unifiedquery.DirectMetadataConfig{
		Catalog: "warehouse", Engine: unifiedquery.EngineHive,
		Host: "hiveserver2.example.internal", Port: 10000,
		Username: os.Getenv("HIVE_USERNAME"),
		Password: os.Getenv("HIVE_PASSWORD"),
		Database: "default",
	},
})
if err != nil {
	return err
}
defer resolver.Close()
```

Factory 内部注册 ClickHouse、MySQL/Doris 和 PostgreSQL 驱动并构造 DSN；Hive 使用现有
HiveServer2 Thrift transport。Resolver 只关闭 factory 自己创建的资源，`Close` 可重复调用。
端口为 0 时使用引擎默认端口，database 为空时使用引擎默认值。
空 database 的 Doris/MySQL 默认值为 `information_schema`；MySQL metadata direct 默认使用
driver 的 preferred TLS 协商。Resolver JSON 的未知字段会以 `INVALID_CONFIG` 失败；logical Catalog
只能包含 ASCII 字母、数字、`_`、`-`、`.`、`$`，不能包含空白或控制字符。

Hive direct 继续使用 `DirectMetadataConfig` 的 Hive 专用结构化字段：
`AuthMechanism`、`TransportMode`、`HTTPPath`、`ConnectTimeout` 和 `OperationTimeout`。未设置时分别使用
`PLAIN/NOSASL`、binary、`cliservice` 和 10 秒连接超时。CA 文件、证书校验和 truststore 不属于
元数据 Resolver 公共配置。

## 一次性迁移说明

本次是一次性破坏性替换，不提供运行时兼容 wrapper：

| 旧构造方式 | 新构造方式 |
| --- | --- |
| `metadatafactory.NewResolver(config, gravitino, connections)` | `metadatafactory.NewResolver(MetadataResolverConfig{...})` |
| `NewResolverWithHiveServer2(...)` | `Direct.Engine = unifiedquery.EngineHive`，仍通过统一 `NewResolver` 创建 |
| 注入 `*sql.DB` 或传入 `DriverName + DSN` | 传入 `Host/Port/Username/Password/Database`，SDK 内部选择驱动并建连 |
| 调用方关闭连接句柄 | 调用方只需幂等调用 `resolver.Close()` |
| 旧的 source/binding、metastore 和租户维度配置 | 迁移为 resolver-level `mode + direct + gravitino`；旧字段不会被转换 |

三种 mode 的必填配置、fallback 错误边界、逻辑 Catalog 规则和 MySQL/Doris 默认枚举范围，
以本页“Resolver 配置”“回退语义”和“直接 provider”章节为准。

## Resolver 方法

```go
resolver.ListCatalogs(ctx)
resolver.ListSchemas(ctx, catalog)
resolver.ListSchemas(ctx, catalog, false)
resolver.ListDatabasePrivileges(ctx, catalog)
resolver.ListTables(ctx, catalog, schema)
resolver.LoadTable(ctx, catalog, schema, table)
resolver.ListColumns(ctx, catalog, schema, table)
resolver.GetCatalogProperties(ctx, catalog)
resolver.ListPartitions(ctx, catalog, schema, table, maximum)
resolver.Close()
```

`ListSchemas` 的 variadic 参数只允许省略或传一个值；省略等于 `true`，超过一个值返回
`INVALID_REQUEST`。`ListDatabasePrivileges` 是 Provider 正式方法。结果中的六个权限字段为
`*bool`：ClickHouse 直连返回可确定的整库权限；Doris 根据 global、`internal` catalog 和 database 级
`SELECT_PRIV`/`LOAD_PRIV` 填充四个读写指针，两个创建权限保持 `nil`；Gravitino 或其他不支持
该能力的 provider 返回 `nil`，JSON 固定输出 `null`。ClickHouse 的
`CanCreateDistributedTable` 还检查可见 cluster、
`TABLE ENGINE ON Distributed` 和全局 `REMOTE ON *.*`。

Direct Catalog 统一返回 `type=RELATIONAL`，properties 使用 `engine`、`database` 和
`metadataTransport`；SQL direct 的 transport 为 `sql`，HiveServer2 direct 为 `hiveserver2`。

ClickHouse 23.3 不支持 `SHOW FULL COLUMNS` 和 `CHECK GRANT`。直连在识别到旧版语法错误后，
使用 `system.columns` 获取列和键标记，库级权限保持未知；如系统表不可访问，返回错误。Go 的
`MetadataError` 保留错误分类和 `Unwrap` 原因，`Error()` 包含经脱敏的数据库错误详情。

返回 `MetadataResult[T]`：

```go
type MetadataResult[T any] struct {
	Data           T
	Source         MetadataSource
	Fallback       bool
	FallbackReason string
}
```

Gravitino `LoadTable` 将 `partitioning` 引用的源列填入现有 `PartitionKeys`，并设置
`PartitionKey=true`；`day(event_time)` 返回源列 `event_time` 及其原始类型，不生成派生列。
列类型支持 Gravitino 普通字符串以及嵌套的 `list`、`map`、`struct`、`union`、`unparsed` 和
`external` 对象，并递归返回稳定的 Unified Query 字符串表示。非法类型返回包含 column index 和具体字段原因的
`MAPPING`；`error.Error()` 不用通用 table-detail 文案覆盖真实解析原因，也不包含完整响应。成功响应上限为
10 MiB，类型嵌套上限为 64 层；HTTP 200 中的非零 Gravitino `code` 保留经脱敏的服务端
`type`、`message` 和 code。
`ListPartitions` 仅由 Gravitino 支持，`maximum` 必须大于零；identity 返回可表达字段值，
range/list 只返回名称和 properties。HiveServer2 和 SQL direct 返回 `UNAVAILABLE`，且
`GRAVITINO_THEN_DIRECT.ListPartitions` 不向 direct fallback。Gravitino 与直连 provider 的对象
集合差异见[兼容矩阵](../compatibility-matrix.md#元数据对象集合)。

Gravitino `LoadTable` 会把 table-level `properties` 映射到已有 `TableMetadata.Properties`，并从
安全属性中填充 `StorageFormat`/`Location`；Generic Lakehouse 的 Lance table 保留 `format=lance`。
凭据、access key、secret、token 和带凭据 URI 等敏感属性会被过滤。`lakehouse-generic` 和
`lakehouse-iceberg` 的 `ListSchemas(..., false)` 不套用数据库系统库过滤规则，直接返回 Gravitino
服务端可见 namespace。由于这两个 Catalog 没有本项目对应的 direct provider，调用方应使用
`GRAVITINO_ONLY`；`GRAVITINO_THEN_DIRECT` 仅用于已有 direct-backed Gravitino provider。

## 回退语义

策略：

- `GRAVITINO_ONLY`；
- `DIRECT_ONLY`；
- `GRAVITINO_THEN_DIRECT`。

允许回退的错误类别和其余类别的 fail-closed 语义以[兼容矩阵](../compatibility-matrix.md#错误与回退)
为唯一说明。

三种模式缺少必需配置都在资源创建前以 `INVALID_CONFIG` 失败，不发生静默降级。两侧都失败时
错误链保留两侧上下文，但顶层消息和 fallback reason
不复制服务端响应正文或凭据。

Resolver 不提供缓存、stale 数据、重试框架、熔断、指标或业务 SQL 代理。

## 直接 provider

低层 provider 构造器保留为 SDK 内部装配和测试接缝。业务代码应使用
`metadatafactory.NewResolver(config)`，不自行管理 `*sql.DB` 或 HiveServer2 transport。

MySQL 和 Doris canonical engine 默认枚举当前身份可见的全部 database；配置 database 只作为
初始连接 database。PostgreSQL 枚举配置 physical database 内当前身份可见的 schema。
`mysql-instance`、`doris-instance` 和 `postgresql-database` 只保留为兼容别名。

独立 Provider 与 Resolver 使用相同的 `ListSchemas` 参数语义：

```go
schemas, err := provider.ListSchemas(ctx, "sales")
businessSchemas, err := provider.ListSchemas(ctx, "sales", false)
```

## 错误处理

Resolver/provider 错误使用 `*MetadataError`，调用方应按 `Class` 判断。Gravitino 原始客户端错误
保留 HTTP 和底层 cause，但会清理 URI userinfo、敏感 query/fragment 和认证头信息。

使用 `context.WithTimeout` 控制整次调用；客户端 `HTTPTimeout` 控制单个 HTTP 请求。不要在日志中
输出 DSN、完整 URL、Basic Auth 或服务端响应正文。

## 验证

```bash
cd go
go test ./...
go test -tags=integration ./...

cd sqlmetadata/integration
go test -tags=integration ./...
```

真实版本读取根目录 `it-versions.json`。命令是验证入口，不表示本次文档修改已重新运行测试。

## 相关文档

- [Go README](../../go/README.md)
- [SQL provider](../../go/sqlmetadata/README.md)
- [HiveServer2 provider](../../go/hiveserver2metadata/README.md)
- [兼容矩阵](../compatibility-matrix.md)
