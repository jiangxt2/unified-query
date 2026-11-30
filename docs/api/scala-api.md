# Unified Query Scala API

## 适用范围

Scala API 通过 `EngineUtils` 统一访问 Doris、ClickHouse、MySQL、PostgreSQL 和 Hive。调用任何
数据库操作前必须注册引擎配置。Go SDK 不属于本 API，Java 调用见 [Java API](java-api.md)。

Kyuubi Spark 批作业提交使用独立的 `com.portofino.unifiedquery.submission` API，不属于数据库
`Engine`。它只发送 Kyuubi Batch REST 请求，不引入 Spark 或 Pista 依赖，详见
[Kyuubi 提交指南](../guides/kyuubi-submission.md)。

除 Batch REST 外，submission API 还提供原生 SparkSQL Session REST：复用 session、逐条提交 SQL，
客户端等待窗口默认 300 秒且可按次覆盖，超时返回 operation handle。实现不依赖 Pista；
完整语义见 [Kyuubi 提交指南](../guides/kyuubi-submission.md)。

## Maven 依赖

当前仓库构建版本为 `2.1.0`。

```xml
<dependency>
  <groupId>com.portofino.unifiedquery</groupId>
  <artifactId>unified-query</artifactId>
  <version>2.1.0</version>
</dependency>
```

项目使用 Scala 2.13.12、Java 11。Hive JDBC 是可选依赖，部署时应提供与目标 HiveServer2 匹配的
standalone JDBC；兼容边界见[兼容矩阵](../compatibility-matrix.md)。

## 引擎与配置

| 引擎 | 配置类 | 说明 |
| --- | --- | --- |
| `ClickHouseEngine` | `ClickHouseConfig` | 普通操作支持 HTTP/clickhouse、native/tcp 和 MySQL wire；metadata resolver direct 默认 native TCP 9000 |
| `DorisEngine` | `DorisConfig` | 使用 MySQL Connector/J |
| `MySQLEngine` | `MySQLConfig` | 支持 SSL mode、超时、只读和 datasource properties |
| `PostgreSQLEngine` | `PostgreSQLConfig` | 支持 schema、SSL mode 和查询超时 |
| `HiveEngine` | `HiveConfig` | HiveServer2；通用建表和批量插入不支持 |

```scala
import com.portofino.unifiedquery.config.MySQLConfig
import com.portofino.unifiedquery.connector.MySQLEngine
import com.portofino.unifiedquery.utils.EngineUtils

val config = MySQLConfig(
  host = "mysql.example.internal",
  port = "3306",
  username = "app_reader",
  password = sys.env("MYSQL_PASSWORD"),
  database = "application"
)

EngineUtils.register(MySQLEngine, config)
```

上述配置也可通过 `MySQLConfig("./application.yml")` 读取对应 YAML section；
`ClickHouseConfig`、`DorisConfig`、`PostgreSQLConfig`、`HiveConfig`、`GravitinoConfig` 和
`CatalogPrivilegeConfig` 的伴生对象提供相同的配置路径入口。配置文件系统路径优先，找不到时
回退到 classpath。敏感值应由受保护配置或环境变量注入，不写入仓库。

Hive 的认证和传输通过 `HiveConnectionOptions` 应用：

```scala
val hive = HiveConfig.withConnectionOptions(
  HiveConfig(
    host = "hiveserver2.example.internal",
    port = "10000",
    username = "hive_reader",
    password = sys.env("HIVE_PASSWORD")
  ),
  HiveConnectionOptions(
    authMechanism = "PLAIN",
    transportMode = "http",
    httpPath = "cliservice",
    sslEnabled = true,
    sslTrustStore = Some(sys.env("HIVE_SSL_TRUST_STORE")),
    sslTrustStorePassword = Some(sys.env("HIVE_SSL_TRUST_STORE_PASSWORD"))
  )
)
```

`transportMode` 支持 `binary` 和 `http`；HTTP 模式必须提供非空 `httpPath`。`PLAIN` 提交用户名
密码，由 HiveServer2 的 LDAP/CUSTOM/PAM/NONE 配置校验；`NOSASL` 只用于服务端明确关闭 SASL
的端点。认证失败不会自动降级。

从 YAML 加载 Hive 配置时，顶层 `authMechanism`、`transportMode`、`httpPath` 和 TLS 字段只有在
显式出现时才覆盖 `sessionVariables` 中对应的旧参数。例如只新增 TLS 字段不会把已有
`auth=noSasl` 或 HTTP 传输参数重置为默认值；直接调用 `withConnectionOptions` 时，传入对象则
表示一套完整的新连接选项。

## 查询 API

所有异步方法需要隐式 `ExecutionContext`。

| 方法 | 返回值 | 说明 |
| --- | --- | --- |
| `queryAsync(engine, sql, params)` | `Future[List[Map[String, Any]]]` | 返回全部结果 |
| `queryFirst(engine, sql, params)` | `Future[Option[Map[String, Any]]]` | 返回第一行 |
| `queryPage(engine, sql, offset, limit, params)` | `Future[List[Map[String, Any]]]` | 零基 offset 分页 |
| `queryIterator(engine, sql, params, fetchSize)` | `Iterator[...] with AutoCloseable` | 流式读取，默认 fetch size 1000 |
| `queryConsumeAsync(engine, sql, params)(consumeRow)` | `Future[Unit]` | 逐行消费 |
| `explainQueryAsync(engine, sql, params)` | `Future[String]` | 查询计划 |
| `estimateQueryAsync(engine, sql, params)` | `Future[QueryResourceEstimate]` | ClickHouse/Doris 计划级资源与裁剪预估 |

```scala
import scala.concurrent.ExecutionContext.Implicits.global

val rows = EngineUtils.queryAsync(
  MySQLEngine,
  "SELECT id, name FROM users WHERE status = ?",
  Seq("active")
)
```

`queryIterator` 会持有 JDBC 连接。必须耗尽或关闭：

```scala
val rows = EngineUtils.queryIterator(
  MySQLEngine,
  "SELECT id FROM users",
  fetchSize = 500
)

try rows.foreach(println)
finally rows.close()
```

PostgreSQL 的流式游标会在迭代期间持有只用于该查询的事务。Hive 分页只请求
`LIMIT (offset + limit)` 的有界前缀，再在客户端丢弃 offset 行。

### SQL 资源与裁剪预估

```scala
val estimate = EngineUtils.estimateQueryAsync(
  ClickHouseEngine,
  "SELECT count() FROM analytics.events WHERE uid = ?",
  Seq(42)
)
```

`QueryResourceEstimate` 按独立 Scan 返回 `estimatedReadRows`、Doris `planCardinality`、
索引/分区/Tablet 的 before/after，以及稳定 limitation code。ClickHouse 的预计读取行数不是
结果行数；Doris plan cardinality 只是优化器估算。MySQL、PostgreSQL 和 HiveServer2 调用该入口
会抛 `UnsupportedOperationException`。

ClickHouse MySQL wire 在 JVM 端也明确不支持资源预估，并在创建连接池前抛
`UnsupportedOperationException`；普通 ClickHouse 查询的协议能力不因此改变。

表达式位置的 ClickHouse IN/EXISTS/scalar 子查询只做安全 QUERY TREE 分析，不执行资源型
EXPLAIN；此时返回 `RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY`。重复表扫描无法与
`EXPLAIN ESTIMATE` 安全关联时返回 `SCAN_ESTIMATE_CORRELATION_UNAVAILABLE`。

## 表和更新 API

| 方法 | 返回值 |
| --- | --- |
| `executeUpdateAsync(engine, sql, params)` | `Future[Int]` |
| `tableExistsAsync(engine, database, tableName)` | `Future[Boolean]` |
| `describeTableAsync(engine, database, tableName)` | `Future[List[Map[String, Any]]]` |
| `createTableAsync(engine, database, tableName, columns, orderBy)` | `Future[(String, String)]` |
| `dropTableAsync(engine, database, tableName, throwIfNotExists)` | `Future[Unit]` |

当前表创建入口是 `createTableAsync`；不存在 `getOrCreateTableAsync`。方法会复用已存在的表，
否则按引擎方言创建。Hive 会拒绝通用类型化建表，业务方可通过 `executeUpdateAsync` 执行经过
审查的兼容 HiveQL。

```scala
import com.portofino.unifiedquery.config.Column

val columns = Seq(
  Column("id", "BIGINT", "primary identifier"),
  Column("name", "VARCHAR(128)", "display name")
)

EngineUtils.createTableAsync(
  MySQLEngine,
  "application",
  "users",
  columns,
  orderBy = "id"
)
```

## 批量写入 API

| 方法 | 默认值 | 返回值 |
| --- | --- | --- |
| `insertBatchAsync` | `batchSize=1000`, `parallelism=4` | `Future[Long]` |
| `insertIdsAsync` | `batchSize=1000` | `Future[(String, String, Long)]` |
| `insertRoaringBitmapAsync` | `batchSize=1000`, `parallelism=4` | `Future[(String, String, Long)]` |

```scala
val data = Iterator(
  Seq[Any](1L, "Alice"),
  Seq[Any](2L, "Bob")
)

EngineUtils.insertBatchAsync(
  MySQLEngine,
  "application",
  "users",
  Seq("id", "name"),
  data
)
```

`insertIdsAsync` 和 `insertRoaringBitmapAsync` 会创建或复用目标表，并返回实际数据库名、表名和
插入数：

```scala
EngineUtils.insertRoaringBitmapAsync(
  DorisEngine,
  "application",
  "active_user_ids",
  bitmap
).foreach { case (database, table, count) =>
  println(s"Inserted $count rows into $database.$table")
}
```

Hive 不支持这些批量写入方法。ClickHouse 不提供事务回滚保证；其他支持批量写入的 JDBC 引擎
按当前 capability 使用事务。详见 [RoaringBitmap 指南](../guides/roaringbitmap.md)。

## 连接池生命周期

| 方法 | 说明 |
| --- | --- |
| `register` / `registerEngine` | 注册引擎配置 |
| `getSharedPools` | 获取 `EngineUtils` 使用的共享 pool manager |
| `getPoolStats` / `getAllPoolStats` | 获取已初始化 pool 的统计 |
| `preloadPools` | 预热多个配置 |
| `evictIdleConnections` | 清理指定引擎空闲连接 |
| `closePool` / `closeAllPools` | 关闭一个或全部 pool |
| `registerShutdownHook` | 幂等注册 JVM 关闭钩子 |

长生命周期服务建议在启动时注册并可选预热，在应用关闭流程调用 `closeAllPools`。详见
[连接池指南](../guides/connection-pool.md)。

## 兼容元数据客户端

现有 JSON 客户端继续保留，和 `MetadataResolver` 相互独立：

| 客户端 | 定向入口 | 全量入口 |
| --- | --- | --- |
| `GravitinoClient` | `fetchCatalogs`、`fetchSchemas`、`fetchTables`、`fetchColumns` | `fetchAllMetadata`、`fetchAllMetadataStrict`、`fetchAllMetadataLenient` |
| `ClickHouseMetadataClient` | `fetchSchemas`、`fetchTables`、`fetchColumns`、`fetchColumnDetails` | `fetchAllMetadata` |

`fetchAllMetadata` 保持兼容的 lenient 行为；`fetchAllMetadataStrict` 在首个请求或映射错误时抛错，
`fetchAllMetadataLenient` 返回部分结果和 error 字段。三者都是无界全量入口，没有数量上限或分页参数。Gravitino 路径
按 catalog、schema、table 逐层发起请求，ClickHouse 路径按 database、table 逐层查询并在内存中
组装完整 JSON；对象较多时可能产生大量串行调用、长耗时和较大结果。新调用优先使用定向入口或
resolver 的定向方法。

## 元数据 resolver

Scala/Java 使用结构化配置创建一个 resolver。Factory 负责选择 connector、创建连接池并在 resolver
关闭时释放资源：

```yaml
metadata:
  mode: GRAVITINO_THEN_DIRECT
  direct:
    catalog: sales
    engine: mysql
    host: mysql.example.internal
    port: 3306
    username: reader
    password: ${MYSQL_PASSWORD}
    database: sales
  gravitino:
    connection:
      host: gravitino.example.internal
      port: 8090
      username: metadata-user
      password: ${GRAVITINO_PASSWORD}
      httpTimeoutSeconds: 10
    metalake: production
```

Gravitino connection also accepts a complete `uri` instead of `host`/`port`, for example
`uri: https://gravitino.example.internal/prefix`. When both forms are provided, URI takes precedence;
URI userinfo, query and fragment are rejected. Existing `host`/`port` construction remains supported.

`${...}` 只是配置形状说明，`fromYaml` 不负责展开环境变量；生产密码应由受保护的配置系统在解析前
注入。`httpTimeoutSeconds` 默认 10 秒，控制单个 Gravitino HTTP 请求。配置对象的 `toString` 隐藏密码。

```scala
import com.portofino.unifiedquery.metadata._

val resolverConfig = MetadataResolverConfig.fromYaml("./application.yml")
val resolver = MetadataResolverFactory.newResolver(resolverConfig)

try {
  val catalogs = resolver.listCatalogs()
  val schemas = resolver.listSchemas("sales")
  val businessSchemas = resolver.listSchemas("sales", includeSystemSchemas = false)
  val result = resolver.listTables("sales", "application")
  println(result.source.name, result.fallback, result.data)
} finally resolver.close()
```

`DIRECT_ONLY` 必须有 direct，`GRAVITINO_ONLY` 必须有 Gravitino Connection 与 metalake，
`GRAVITINO_THEN_DIRECT` 必须同时有两者；缺项在创建资源前以 `INVALID_CONFIG` 失败，不静默降级。
一个带 direct 的 resolver 对应一个逻辑 Catalog；catalog 为空时使用 canonical engine 名。
metadata/direct/gravitino 及其 connection section 的未知字段会以 `INVALID_CONFIG` 失败；
`MetadataResolverConfig.fromResolverMap` 的 resolver-only 外层拒绝无关 root section，完整应用配置的
`fromYaml`/`fromApplicationMap` 允许其他 root section；logical Catalog 允许 ASCII 字母、数字、`_`、`-`、`.`、`$`，不允许空白或控制字符。

Resolver 与独立 Provider 提供同构方法：

```scala
resolver.listCatalogs()
resolver.listSchemas(catalog)
resolver.listSchemas(catalog, includeSystemSchemas = false)
resolver.listTables(catalog, schema)
resolver.loadTable(catalog, schema, table)
resolver.listColumns(catalog, schema, table)
resolver.getCatalogProperties(catalog)
resolver.listDatabasePrivileges(catalog)
resolver.listPartitions(catalog, schema, table, maximum)
```

`listSchemas(catalog)` 固定等价于双参数版本传 `true`，Java 也可直接调用两个手写重载。`false`
按目标引擎过滤系统库；对于 `lakehouse-generic` 和 `lakehouse-iceberg`，不套用数据库系统库规则，
直接返回 Gravitino 当前身份可见 namespace。由于这两个 Catalog 没有本项目对应的 direct provider，
调用方应使用 `GRAVITINO_ONLY`；`GRAVITINO_THEN_DIRECT` 仅用于已有 direct-backed Gravitino provider。

Gravitino `loadTable` 把 `partitioning` 引用的源列填入现有 `partitionKeys`，并在 `columns` 中设置
`isPartitionKey=true`。字段类型沿用源列；`day(event_time)` 返回 `event_time`，不会合成新的
物理分区列。列类型支持 Gravitino 普通字符串以及嵌套的 `list`、`map`、`struct`、`union`、
`unparsed` 和 `external` 对象，并递归返回稳定的 Unified Query 字符串表示；非法类型返回带 column index 和
具体字段原因的 `MAPPING`，但不包含完整响应。成功响应上限为 10 MiB，类型嵌套上限为 64 层；HTTP 200
中的非零 Gravitino `code` 保留经脱敏的服务端 `type`、`message` 和 code。`listPartitions` 仅由 Gravitino 支持，
`maxPartitions` 必须大于零；identity 返回
现有模型可表达的字段值，range/list 只返回名称和 properties。直连继续返回 `UNAVAILABLE`，
`GRAVITINO_THEN_DIRECT.listPartitions` 不回退直连。

Gravitino `loadTable` 会将 table-level `properties` 映射到已有 `TableMetadata.properties`，并从
安全属性中填充 `storageFormat`/`location`。Generic Lakehouse 本次只支持 `format=lance` 的表；
Catalog 名称不用于推断格式。凭据、access key、secret、token 和带凭据 URI 等敏感属性会被过滤。
Lance 不伪造 partition keys 或 partition instances，Iceberg 只投影当前模型能表达的 partition
source columns。

该方法返回独立的 `DatabasePrivilegeMetadata`，其中 `canSelect`、`canInsert`、`canUpdate`、
`canDelete`、`canCreateTable`、`canCreateDistributedTable` 均为 `Option[Boolean]`。ClickHouse
直连按整库 `CHECK GRANT ... ON database.*` 填充；Gravitino 只能确认数据库身份时返回 `None`。
ClickHouse 23.3 不支持 `CHECK GRANT` 和 `SHOW FULL COLUMNS`；此时权限保持 `None`，列和键标记
从 `system.columns` 获取，系统表查询失败会返回错误。
`canCreateDistributedTable` 还检查可见 cluster、`TABLE ENGINE ON Distributed` 和全局
`REMOTE ON *.*`；cluster 或服务端表引擎配置无法安全判断时保持 `None`。
`listDatabasePrivileges` 已属于正式 `MetadataProvider` trait。Hive direct 通过
HiveServer2 结构化 metadata operation 返回 `source=JDBC`；六个库级权限字段为 `None`，分区枚举
返回 `UNAVAILABLE`。MySQL 和 Doris 默认枚举当前身份可见的全部 database，配置 database 只作为
初始连接 database；PostgreSQL 枚举配置 physical database 内当前身份可见的 schema。
`mysql-instance`、`doris-instance` 和 `postgresql-database` 只保留为兼容 engine 别名。

Hive direct 可在 `direct` 中显式配置 `authMechanism`、`transportMode`、`httpPath`、
`connectTimeoutSeconds` 和 `operationTimeoutSeconds`。`queryTimeoutSeconds` 作为旧字段继续兼容，
其语义等价于 `operationTimeoutSeconds`。只接受 `PLAIN/NOSASL` 与
`binary/http`，认证失败不会自动降级；省略认证机制时，有用户名使用 `PLAIN`，无用户名使用
`NOSASL`，传输默认使用 binary 和 `cliservice`。CA 文件、证书校验和 truststore 不属于元数据
Resolver 公共配置。

Direct Catalog 统一返回 `catalogType=RELATIONAL`，properties 使用 `engine`、`database` 和
`metadataTransport` 三个稳定字段；SQL direct 为 `metadataTransport=sql`，HiveServer2 为
`metadataTransport=hiveserver2`。

Doris 根据 `SHOW GRANTS` 中 global、`internal` catalog 和 database 级
`SELECT_PRIV`/`LOAD_PRIV` 返回整库读写能力；表级权限不提升为整库权限。
`canCreateTable` 和 `canCreateDistributedTable` 对 Doris 始终为 `None`。连接池内部固定
Connector/J `useInformationSchema=false`，不要求账号读取 `information_schema`。

`GRAVITINO_THEN_DIRECT` 的回退类别及 fail-closed 边界以[兼容矩阵](../compatibility-matrix.md#错误与回退)
为准。`MetadataResult` 记录 `source`、`fallback` 和安全的 `fallbackReason`；resolver 不缓存
数据，也不代理业务 SQL。Gravitino 与直连 provider 的对象集合差异见
[兼容矩阵](../compatibility-matrix.md#元数据对象集合)。

`GRAVITINO_ONLY` 的 `listCatalogs` 返回 metalake 中全部可见 Catalog；
`GRAVITINO_THEN_DIRECT` 只返回与当前 direct 配置绑定的一个逻辑 Catalog。Gravitino 成功但目标
Catalog 不存在时返回 `NOT_FOUND`，不触发 fallback。

## 安全与错误处理

- SQL 值使用 `params` 参数绑定；数据库名、表名、列名走现有标识符校验；
- `Future` 失败会保留底层异常，调用方应统一 `recover` 或在边界转换；
- 不把密码、Token、证书密码或完整连接串写入日志；
- Gravitino catalog properties 会过滤凭据字段和包含内嵌凭据的 URL；
- 关闭流式迭代器和 resolver，避免连接泄漏。

## 相关文档

- [Scala 业务方指南](../scala-业务方使用文档.md)
- [Java API](java-api.md)
- [兼容矩阵](../compatibility-matrix.md)
