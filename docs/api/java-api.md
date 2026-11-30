# Unified Query Java API

## 适用范围

Java 调用优先使用 `EngineUtilsJava`。它是同步、Java 友好的 Facade，公开注册、查询、批量插入
和更新入口。流式、分页、表辅助方法及 metadata resolver 仍是 Scala API，需要显式进行
Scala/Java 互操作。

Kyuubi Spark 批作业提交使用 `KyuubiBatchClientJava`。它是 Scala
`KyuubiBatchClient` 的同步薄包装，不属于 `EngineUtilsJava`，也不引入 Spark 或 Pista 依赖。
完整示例见 [Kyuubi 提交指南](../guides/kyuubi-submission.md)。

除 Batch REST 薄包装外，Java 还提供 SparkSQL Session 的同步薄包装。客户端等待窗口默认
300 秒且可按次覆盖；超时返回 operation handle 供后续查询，完整示例见
[Kyuubi 提交指南](../guides/kyuubi-submission.md)。

## Maven 依赖

当前仓库构建版本为 `2.1.0`。

```xml
<dependency>
  <groupId>com.portofino.unifiedquery</groupId>
  <artifactId>unified-query</artifactId>
  <version>2.1.0</version>
</dependency>
```

项目字节码目标是 Java 11，Scala 二进制版本是 2.13。

## 注册引擎

Java 访问 Scala `case object` 时使用 `MODULE$`：

```java
import com.portofino.unifiedquery.config.ClickHouseConfig;
import com.portofino.unifiedquery.config.ClickHouseConfig$;
import com.portofino.unifiedquery.connector.ClickHouseEngine$;
import com.portofino.unifiedquery.utils.EngineUtilsJava;

ClickHouseConfig config = ClickHouseConfig$.MODULE$.apply(
    "clickhouse.example.internal",
    "8123",
    "app_reader",
    System.getenv("CLICKHOUSE_PASSWORD"),
    "http"
);

EngineUtilsJava.register(ClickHouseEngine$.MODULE$, config);
```

对应对象如下：

| 引擎 | Java 引用 | 配置 |
| --- | --- | --- |
| ClickHouse | `ClickHouseEngine$.MODULE$` | `ClickHouseConfig` |
| Doris | `DorisEngine$.MODULE$` | `DorisConfig` |
| MySQL | `MySQLEngine$.MODULE$` | `MySQLConfig` |
| PostgreSQL | `PostgreSQLEngine$.MODULE$` | `PostgreSQLConfig` |
| Hive | `HiveEngine$.MODULE$` | `HiveConfig` |

复杂配置的 Java 构造器会暴露 Scala `Option` 和 immutable `Map`。业务代码可优先使用各配置
伴生对象的 `apply(path)` 从 YAML 读取，或在 Java 边界封装项目自己的配置工厂。

```java
MySQLConfig mysql = MySQLConfig$.MODULE$.apply("./application.yml");
EngineUtilsJava.register(MySQLEngine$.MODULE$, mysql);
```

## EngineUtilsJava 方法

| 方法 | 返回值 | 超时 |
| --- | --- | --- |
| `register(engine, config)` | `void` | 不适用 |
| `query(engine, sql)` | JSON `String` | 30 秒 |
| `query(engine, sql, Object[] params)` | JSON `String` | 30 秒 |
| `estimateQuery(engine, sql)` | JSON `String` | 30 秒 |
| `estimateQuery(engine, sql, Object[] params)` | JSON `String` | 30 秒 |
| `insert(engine, database, table, columns, Object[][] data)` | `long` | 300 秒 |
| `insert(..., data, batchSize, parallelism)` | `long` | 300 秒 |
| `insert(..., Iterator<Object[]> data, ...)` | `long` | 300 秒 |
| `execute(engine, sql)` | `int` | 30 秒 |
| `execute(engine, sql, Object[] params)` | `int` | 30 秒 |

这些超时是当前包装层固定值，调用方不能通过本 Facade 覆盖。需要异步或自定义等待策略时使用
Scala `EngineUtils`。

## 查询

```java
String json = EngineUtilsJava.query(
    ClickHouseEngine$.MODULE$,
    "SELECT id, name FROM application.users WHERE status = ? LIMIT 20",
    new Object[]{"active"}
);
```

查询返回 JSON 字符串，不返回 Java DTO。值必须使用参数数组绑定；数据库名、表名或列名不能作为
参数绑定，动态标识符应在业务边界做白名单校验。

## SQL 资源与裁剪预估

```java
String estimate = EngineUtilsJava.estimateQuery(
    ClickHouseEngine$.MODULE$,
    "SELECT count() FROM analytics.events WHERE uid = ?",
    new Object[]{42}
);
```

返回字符串是 Scala `QueryResourceEstimate` 的直接 JSON 序列化，包含 `scans`、
`planCardinality` 和 `limitations`，不增加 `code/message/data` 包装。该入口只支持 ClickHouse
和 Doris；预计读取行数、Doris 计划基数和执行后实际指标具有不同语义。

ClickHouse MySQL wire 不支持 JVM 资源预估；调用时在创建 Hikari pool 前抛出
`UnsupportedOperationException`。ClickHouse HTTP/JDBC 路径保持支持。

## 批量插入

数组方式：

```java
long inserted = EngineUtilsJava.insert(
    ClickHouseEngine$.MODULE$,
    "application",
    "users",
    new String[]{"id", "name"},
    new Object[][]{
        {1, "Alice"},
        {2, "Bob"}
    },
    1000,
    4
);
```

大数据量可使用 `java.util.Iterator<Object[]>`，避免一次构造完整二维数组：

```java
Iterator<Object[]> rows = source.iterator();
long inserted = EngineUtilsJava.insert(
    MySQLEngine$.MODULE$,
    "application",
    "events",
    new String[]{"id", "payload"},
    rows,
    1000,
    4
);
```

Hive 不支持批量插入。ClickHouse 不声明事务回滚；Doris、MySQL 和 PostgreSQL 按当前
capability 使用事务。

## DDL 和 DML

```java
int affected = EngineUtilsJava.execute(
    MySQLEngine$.MODULE$,
    "UPDATE users SET status = ? WHERE id = ?",
    new Object[]{"disabled", 42}
);
```

`execute` 直接调用 `executeUpdateAsync`。Hive 可执行兼容 HiveQL，但通用类型化建表和批量写入
不属于 `EngineUtilsJava`。

## 直接使用 Scala API

`EngineUtilsJava` 不公开以下能力：

- `queryFirst`、`queryPage`、`queryIterator` 和 `queryConsumeAsync`；
- `tableExistsAsync`、`describeTableAsync`、`createTableAsync` 和 `dropTableAsync`；
- `insertIdsAsync` 和 `insertRoaringBitmapAsync`；
- 连接池统计与 metadata resolver。

需要这些能力时，应在一个独立适配层集中处理 `ExecutionContext`、Scala `Future`、集合和
`Option`，不要把 `MODULE$`、`Seq` 与 `Future` 互操作散落到业务代码。

Scala `Future` 可通过 `scala.compat.java8` 等外部桥接库转换，但本项目没有声明这类依赖。
调用方也可以像当前 Facade 一样使用 `Await`，但必须显式选择超时和执行上下文。完整 Scala
签名见 [Scala API](scala-api.md)。

## 元数据能力

Java 没有单独的 metadata Facade。可直接使用以下 Scala 类：

- `GravitinoClient`：原有 Gravitino JSON/typed 方法；
- `MetadataResolverConfig.fromYaml`：读取 resolver 级 direct/Gravitino 配置；
- `MetadataResolverFactory.newResolver`：由 SDK 创建连接池和 resolver；
- `MetadataResolver`：`listCatalogs`、`listSchemas`、`listTables`、`loadTable`、
  `listColumns`、`getCatalogProperties`、`listDatabasePrivileges`、`listPartitions`。

Resolver 支持 `GRAVITINO_ONLY`、`DIRECT_ONLY`、`GRAVITINO_THEN_DIRECT`。具体回退类别和
fail-closed 边界以[兼容矩阵](../compatibility-matrix.md#错误与回退)为准。

Gravitino `loadTable` 使用现有 `partitionKeys`/`isPartitionKey` 返回分区表达式引用的源列；
`day(event_time)` 仍返回源列 `event_time` 及其原始类型，不生成派生列。`listPartitions` 仅由
Gravitino 支持，maximum 必须大于零；直连返回 `UNAVAILABLE`，且该方法不向 direct fallback。

Gravitino `lakehouse-generic` 本次仅支持 `format=lance` 的 table，`lakehouse-iceberg` 保留
table detail 中可表达的 format-related properties。`loadTable` 会返回已有模型中的安全 table
properties、storage format 和 location；凭据、access key、secret、token 和带凭据 URI 等敏感
属性会被过滤。两个 Lakehouse provider 的 `listSchemas(..., false)` 不套用数据库系统库规则，
直接返回 Gravitino 当前身份可见 namespace。由于这两个 Catalog 没有本项目对应的 direct provider，
调用方应使用 `GRAVITINO_ONLY`；`GRAVITINO_THEN_DIRECT` 仅用于已有 direct-backed Gravitino provider。

`GRAVITINO_THEN_DIRECT` 必须同时配置 direct 和 Gravitino，缺项以 `INVALID_CONFIG` 失败，
不会静默降级。`listSchemas(catalog)` 与 `listSchemas(catalog, true)` 都是显式 JVM 重载；传
`false` 时过滤系统库。Hive direct 只使用 HiveServer2。

若 Java 业务大量使用 resolver，建议在项目内增加自己的纯 Java 适配层；该工作不属于当前
`EngineUtilsJava` 公共 API。

## 资源与错误

- `EngineUtilsJava` 的同步方法会把底层失败直接抛给调用方；
- 应在应用关闭流程调用 Scala `EngineUtils.closeAllPools()`，或注册其 shutdown hook；
- 流式迭代器必须在 `finally` 或 try-with-resources 兼容层中关闭；
- 密码和 Token 通过环境变量或受保护配置传入，不进入日志和异常；
- 参数化 SQL 不替代动态标识符白名单。

## 相关文档

- [Scala API](scala-api.md)
- [Scala 业务方指南](../scala-业务方使用文档.md)
- [连接池指南](../guides/connection-pool.md)
- [兼容矩阵](../compatibility-matrix.md)
