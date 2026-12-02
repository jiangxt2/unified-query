# Unified Query Scala user guide

Use asynchronous `EngineUtils` from JVM services; `EngineUtilsJava` offers synchronous query, write, and execute methods. The Go SDK provides metadata, not business SQL.

## Install and select an engine

```xml
<dependency>
  <groupId>io.github.jiangxt2</groupId>
  <artifactId>unified-query</artifactId>
  <version>2.1.0</version>
</dependency>
```

The build defines the current version. Java 11 and Scala 2.13.12 are required.

| Engine | Query | Generic table creation | Batch writes | Transaction capability |
| --- | --- | --- | --- | --- |
| Doris | Yes | Yes | Yes | Yes |
| ClickHouse | Yes | Yes | Yes | No |
| MySQL | Yes | Yes | Yes | Yes |
| PostgreSQL | Yes | Yes | Yes | Yes |
| Hive | Yes | No | No | No |

Hive can execute compatible HiveQL through `executeUpdateAsync`; the SDK does not generate generic Hive storage, partition, or SerDe DDL. See the [compatibility matrix](compatibility-matrix.md).

## Configure and query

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

Configurations can also load from YAML:

```scala
val postgresql = PostgreSQLConfig("./application.yml")
```

Filesystem paths take precedence over classpath resources. Do not commit passwords, tokens, access keys, or truststore passwords; use environment variables or protected configuration.

```scala
import scala.concurrent.ExecutionContext.Implicits.global

val future = EngineUtils.queryAsync(
  PostgreSQLEngine,
  "SELECT id, name FROM users WHERE status = ?",
  Seq("active")
)

future.foreach(_.foreach(println))
```

Bind values and validate dynamic database/table/column identifiers. `queryFirst`, `queryPage`, `explainQueryAsync`, `executeUpdateAsync`, `tableExistsAsync`, and `describeTableAsync` provide common operations.

## Large results

The callback API closes resources after success or failure:

```scala
EngineUtils.queryConsumeAsync(
  PostgreSQLEngine,
  "SELECT id, payload FROM events"
) { row =>
  process(row)
}
```

Close iterators explicitly:

```scala
val rows = EngineUtils.queryIterator(
  PostgreSQLEngine,
  "SELECT id, payload FROM events",
  fetchSize = 1000
)

try rows.foreach(process)
finally rows.close()
```

A PostgreSQL streaming iterator holds a transaction snapshot for its lifetime.

## Tables and writes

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

`createTableAsync` creates or reuses a table; there is no `getOrCreateTableAsync`.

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

ID and bitmap helpers create or reuse a target table and return `(database, table, count)`:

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

Scala's bitmap defaults are `batchSize=1000` and `parallelism=4`. Do not treat the result tuple as a count. ClickHouse does not guarantee rollback; applications must plan for idempotency.

## Hive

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

PLAIN is a client protocol; HiveServer2 may authenticate through LDAP. NOSASL requires an explicitly configured endpoint. Use TLS for password authentication; failures do not automatically downgrade.

## Metadata and fallback

Business SQL accesses the target engine directly; `MetadataResolver` is for metadata:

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

`${...}` is illustrative and is not expanded by `MetadataResolverConfig.fromYaml`. Inject real credentials before parsing.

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

`GRAVITINO_THEN_DIRECT` requires both sources, binds one logical catalog, and never silently downgrades missing configuration. MySQL/Doris enumerate databases visible to the identity. `listSchemas` includes visible system schemas by default; `false` filters them. Hive direct uses HiveServer2, and the resolver does not cache metadata.

Database privileges use a common model: ClickHouse direct returns determinable rights; Gravitino returns `None` where rights are unknown. Distributed-table creation additionally depends on cluster visibility, TABLE ENGINE, and global REMOTE rights. `ClickHouseMetadataClient`, `GravitinoClient`, and `PrivilegeCatalogService` remain compatibility APIs; new cross-source metadata calls should use the resolver. The privilege service filters application visibility and does not replace underlying authorization. See the [compatibility matrix](compatibility-matrix.md) for fallback rules.

## Java and shutdown

```java
String json = EngineUtilsJava.query(
    ClickHouseEngine$.MODULE$,
    "SELECT id FROM application.users LIMIT 10"
);
```

Pagination, streaming, and resolvers require Scala interoperability; see the [Java API](api/java-api.md).

```scala
EngineUtils.closeAllPools()
```

`registerShutdownHook()` is an alternative; explicit shutdown is easier to manage and test.

For failures, check engine/config registration, protocol and endpoint, parameter binding and identifiers, iterator closure, metadata error classification, and Hive authentication/transport/TLS. Hive authentication does not automatically switch modes. See the [Scala API](api/scala-api.md) and [connection-pool guide](guides/connection-pool.md).
