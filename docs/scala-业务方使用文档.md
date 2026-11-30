# Unified Query Scala 业务方使用指南

## 什么时候使用

适合需要在 JVM 服务中统一访问 Doris、ClickHouse、MySQL、PostgreSQL 或 HiveServer2 的业务。
Scala 入口是异步 `EngineUtils`；Java 只需同步查询、写入和 execute 时使用 `EngineUtilsJava`。

Go SDK 只查询元数据，不是业务 SQL 客户端。

## 安装

```xml
<dependency>
  <groupId>com.portofino.unifiedquery</groupId>
  <artifactId>unified-query</artifactId>
  <version>2.1.0</version>
</dependency>
```

当前版本号以仓库构建文件为准。项目要求 Java 11、Scala 2.13.12。

## 选择引擎

| 引擎 | 查询 | 通用建表 | 批量写入 | 事务语义 |
| --- | --- | --- | --- | --- |
| Doris | 是 | 是 | 是 | 是 |
| ClickHouse | 是 | 是 | 是 | 否 |
| MySQL | 是 | 是 | 是 | 是 |
| PostgreSQL | 是 | 是 | 是 | 是 |
| Hive | 是 | 否 | 否 | 否 |

Hive 可通过 `executeUpdateAsync` 执行兼容 HiveQL，但 SDK 不生成通用 Hive storage、partition、
SerDe 建表语句。具体运行时版本和认证范围见[兼容矩阵](compatibility-matrix.md)。

## 配置和注册

推荐由业务配置系统注入参数：

```scala
import com.portofino.unifiedquery.config.PostgreSQLConfig
import com.portofino.unifiedquery.connector.PostgreSQLEngine
import com.portofino.unifiedquery.utils.EngineUtils

val postgresql = PostgreSQLConfig(
  host = "postgresql.example.internal",
  port = "5432",
  username = "app_reader",
  password = sys.env("POSTGRESQL_PASSWORD"),
  database = "application",
  schema = "public"
)

EngineUtils.register(PostgreSQLEngine, postgresql)
```

也可从 YAML 加载：

```scala
val postgresql = PostgreSQLConfig("./application.yml")
```

文件系统路径优先，找不到时读取 classpath。不要把密码、Token、Access Key 或 truststore 密码
提交到 YAML；使用环境变量或受保护的 secret 注入。

## 普通查询

```scala
import scala.concurrent.ExecutionContext.Implicits.global

val future = EngineUtils.queryAsync(
  PostgreSQLEngine,
  "SELECT id, name FROM users WHERE status = ?",
  Seq("active")
)

future.foreach(_.foreach(println))
```

值使用参数绑定。动态 database/table/column 不能绑定为 SQL 值，应使用固定映射或项目现有
标识符校验。

常用方法：

- `queryFirst`：只取第一行；
- `queryPage`：零基 offset 分页；
- `explainQueryAsync`：获取执行计划；
- `executeUpdateAsync`：执行 DDL/DML；
- `tableExistsAsync`、`describeTableAsync`：表元数据。

## 大结果集

回调模式由 SDK 保证在完成或失败后释放资源：

```scala
EngineUtils.queryConsumeAsync(
  PostgreSQLEngine,
  "SELECT id, payload FROM events"
) { row =>
  process(row)
}
```

迭代器模式由调用方负责关闭：

```scala
val rows = EngineUtils.queryIterator(
  PostgreSQLEngine,
  "SELECT id, payload FROM events",
  fetchSize = 1000
)

try rows.foreach(process)
finally rows.close()
```

PostgreSQL 流式查询在迭代器生命周期内持有事务快照；不要跨长时间业务流程保留迭代器。

## 建表和写入

```scala
import com.portofino.unifiedquery.config.Column

val columns = Seq(
  Column("id", "BIGINT", "identifier"),
  Column("name", "VARCHAR(128)", "display name")
)

EngineUtils.createTableAsync(
  PostgreSQLEngine,
  "application",
  "users",
  columns,
  orderBy = "id"
)
```

当前入口是 `createTableAsync`，不存在 `getOrCreateTableAsync`。方法复用已经存在的表，否则创建。

```scala
val rows = Iterator(
  Seq[Any](1L, "Alice"),
  Seq[Any](2L, "Bob")
)

val inserted = EngineUtils.insertBatchAsync(
  PostgreSQLEngine,
  "application",
  "users",
  Seq("id", "name"),
  rows,
  batchSize = 1000,
  parallelism = 4
)
```

ID 和位图快捷方法会创建或复用目标表，返回 `(database, table, count)`：

```scala
EngineUtils.insertIdsAsync(
  DorisEngine,
  "application",
  "active_user_ids",
  ids
).foreach { case (database, table, count) =>
  println(s"Inserted $count rows into $database.$table")
}
```

Scala `insertRoaringBitmapAsync` 默认 `batchSize=1000`、`parallelism=4`。不要把返回三元组直接
当作数量。ClickHouse 不保证事务回滚，写入幂等性由业务设计负责。

## Hive 连接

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
    sslEnabled = true,
    sslTrustStore = Some(sys.env("HIVE_SSL_TRUST_STORE")),
    sslTrustStorePassword = Some(sys.env("HIVE_SSL_TRUST_STORE_PASSWORD"))
  )
)

EngineUtils.register(HiveEngine, hive)
```

`PLAIN` 是客户端协议名，不等于跳过认证；HiveServer2 可以在服务端接入 LDAP。`NOSASL` 只用于
明确的无 SASL 端点。密码认证必须使用 TLS，认证失败不会自动降级。

## 元数据读取与安全回退

业务 SQL 始终直接访问目标引擎，不经过 Gravitino 或 resolver。只有元数据查询使用
`MetadataResolver`。

```yaml
metadata:
  mode: GRAVITINO_THEN_DIRECT
  direct:
    catalog: analytics
    engine: postgresql
    host: postgres.example.internal
    port: 5432
    username: reader
    password: ${POSTGRES_PASSWORD}
    database: analytics
  gravitino:
    connection:
      host: gravitino.example.internal
      port: 8090
      username: metadata-user
      password: ${GRAVITINO_PASSWORD}
    metalake: production
```

示例中的 `${...}` 不会由 `MetadataResolverConfig.fromYaml` 自动展开；生产密码应在
解析 YAML 前由受保护的配置系统注入。

```scala
val metadataConfig = MetadataResolverConfig.fromYaml("./application.yml")
val resolver = MetadataResolverFactory.newResolver(metadataConfig)

try {
  val catalogs = resolver.listCatalogs()
  val schemas = resolver.listSchemas("analytics")
  val businessSchemas = resolver.listSchemas("analytics", includeSystemSchemas = false)
  val result = resolver.listTables("analytics", "public")
  val databasePrivileges = resolver.listDatabasePrivileges("analytics")
  result.data.foreach(table => println(table.name))
} finally resolver.close()
```

具体回退类别和 fail-closed 边界以[兼容矩阵](compatibility-matrix.md#错误与回退)为准。
`GRAVITINO_THEN_DIRECT` 必须同时给出 direct 与 Gravitino Connection/metalake，缺项不会静默
降级。一个带 direct 的 resolver 对应一个逻辑 Catalog；未配置 catalog 时使用 canonical engine 名。
MySQL/Doris 默认列出当前身份可见的全部 database。`listSchemas` 默认包括来源可见系统库，显式
传 `false` 时过滤。Hive direct 只连接 HiveServer2。resolver 不缓存元数据。

库级权限使用独立模型：ClickHouse 直连返回能够确定的整库权限，Gravitino 路径的权限字段为
`None`。Distributed 建表能力同时要求可见 cluster、TABLE ENGINE 和全局 REMOTE 权限；
无法安全确认时为 `None`。调用方使用同一个 resolver 方法，不需要按元数据来源切换 API。

旧的 `ClickHouseMetadataClient`、`GravitinoClient` 和 `PrivilegeCatalogService` 仍保留兼容入口。
新建跨来源调用优先使用 resolver；权限服务只过滤当前身份的业务可见范围，不改变底层元数据授权。

## Java 调用

Java Facade 提供同步 `register`、`query`、`insert` 和 `execute`：

```java
String json = EngineUtilsJava.query(
    ClickHouseEngine$.MODULE$,
    "SELECT id FROM application.users LIMIT 10"
);
```

分页、流式和 resolver 需要 Scala 互操作，详见 [Java API](api/java-api.md)。

## 应用关闭

```scala
EngineUtils.closeAllPools()
```

也可在启动时调用 `registerShutdownHook()`。显式关闭更便于测试、应用容器和优雅停机管理。

## 排障顺序

- 确认 engine 与 config 类型一致且已注册；
- 确认实际协议、端口、database/schema 与服务端一致；
- 参数值使用绑定，标识符不拼接未校验输入；
- 流式查询确认迭代器已关闭；
- 元数据失败按 `errorClass` 判断是否允许回退；
- Hive 检查 PLAIN/NOSASL、transport 和 TLS 配置，不自动尝试其他认证模式。

完整签名见 [Scala API](api/scala-api.md)，连接管理见[连接池指南](guides/connection-pool.md)。
