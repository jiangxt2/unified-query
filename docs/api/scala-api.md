# Unified Query Scala API

`EngineUtils` provides access to Doris, ClickHouse, MySQL, PostgreSQL, and Hive. Register engine configuration before database operations. For Java, see the [Java API](java-api.md).

Kyuubi Batch REST and Spark SQL Session use the separate `com.portofino.unifiedquery.submission` API, not a database `Engine`. The SQL Session wait window defaults to 300 seconds and can return a reusable operation handle. See the [Kyuubi guide](../guides/kyuubi-submission.md).

## Dependency and configuration

The JVM artifact targets Java 11 and uses Scala 2.13.12. See [Install an SDK](../quickstart.md#install-an-sdk) for the Maven dependency for this documentation version.

Hive JDBC is optional; supply a standalone driver compatible with the target HiveServer2. See the [compatibility matrix](../compatibility-matrix.md).

| Engine | Configuration | Notes |
| --- | --- | --- |
| `ClickHouseEngine` | `ClickHouseConfig` | HTTP/clickhouse, native/tcp, and MySQL wire; direct metadata defaults to native TCP 9000 |
| `DorisEngine` | `DorisConfig` | MySQL Connector/J |
| `MySQLEngine` | `MySQLConfig` | SSL, timeouts, read-only, and datasource properties |
| `PostgreSQLEngine` | `PostgreSQLConfig` | Schema, SSL, and query timeout |
| `HiveEngine` | `HiveConfig` | HiveServer2; generic table creation and batch insertion are unsupported |

```scala
import com.portofino.unifiedquery.config.DorisConfig
import com.portofino.unifiedquery.connector.DorisEngine
import com.portofino.unifiedquery.utils.EngineUtils

val config = DorisConfig(
  host = "doris.example.internal",
  port = "9030",
  username = "app_reader",
  password = sys.env("DORIS_PASSWORD"),
  database = "application"
)

EngineUtils.register(DorisEngine, config)
```

Configuration companions also accept a YAML path, for example `DorisConfig("./application.yml")`. Filesystem paths take precedence over classpath resources. Keep credentials in protected configuration or environment variables.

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

Hive supports binary/http transport and requires a nonempty HTTP path for HTTP. PLAIN submits credentials to the server's LDAP/CUSTOM/PAM/NONE implementation; NOSASL requires a server configured without SASL. Authentication failures do not downgrade. YAML top-level authentication, transport, HTTP path, and TLS fields override corresponding legacy `sessionVariables` only when explicitly present. `withConnectionOptions` supplies a complete new options object.

The development SDK supports [Doris FE connection failover](../compatibility-matrix.md#doris-fe-connection-failover).

## Queries

Async methods require an implicit `ExecutionContext`:

| Method | Result | Behavior |
| --- | --- | --- |
| `queryAsync(engine, sql, params)` | `Future[List[Map[String, Any]]]` | All rows |
| `queryFirst(engine, sql, params)` | `Future[Option[Map[String, Any]]]` | First row |
| `queryPage(engine, sql, offset, limit, params)` | `Future[List[Map[String, Any]]]` | Zero-based pagination |
| `queryIterator(engine, sql, params, fetchSize)` | `Iterator[...] with AutoCloseable` | Row iteration, default fetch size 1000 |
| `queryConsumeAsync(engine, sql, params)(consumeRow)` | `Future[Unit]` | Row callback |
| `explainQueryAsync(engine, sql, params)` | `Future[String]` | Query plan |
| `estimateQueryAsync(engine, sql, params)` | `Future[QueryResourceEstimate]` | ClickHouse/Doris plan-level estimate |

```scala
import scala.concurrent.ExecutionContext.Implicits.global

val rows = EngineUtils.queryAsync(
  DorisEngine,
  "SELECT id FROM events WHERE event_type = ?",
  Seq("click")
)
```

`queryIterator` holds a JDBC connection and must be exhausted or closed. Iterating rows does not guarantee that the JDBC driver fetches them incrementally. With the default Doris connection configuration, a positive fetch size alone does not prevent Connector/J from buffering the result.

```scala
val rows = EngineUtils.queryIterator(
  DorisEngine,
  "SELECT id FROM events"
)

try rows.foreach(println)
finally rows.close()
```

PostgreSQL streaming holds a query-specific transaction while the iterator is open. Hive pagination fetches a bounded `LIMIT (offset + limit)` prefix and discards the offset locally.

```scala
val estimate = EngineUtils.estimateQueryAsync(
  DorisEngine,
  "SELECT count(*) FROM analytics.events WHERE id = ?",
  Seq(42)
)
```

`QueryResourceEstimate` includes per-scan estimated rows, Doris plan cardinality, pruning before/after values, and limitation codes. Estimated reads and optimizer cardinality are not runtime metrics. MySQL, PostgreSQL, Hive, and JVM ClickHouse MySQL wire reject this API; the latter is rejected before pool creation. Executable expression subqueries yield `RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY`; ambiguous repeated scans yield `SCAN_ESTIMATE_CORRELATION_UNAVAILABLE`.

## Table operations and writes

| Method | Result |
| --- | --- |
| `executeUpdateAsync(engine, sql, params)` | `Future[Int]` |
| `tableExistsAsync(engine, database, tableName)` | `Future[Boolean]` |
| `describeTableAsync(engine, database, tableName)` | `Future[List[Map[String, Any]]]` |
| `createTableAsync(engine, database, tableName, columns, orderBy)` | `Future[(String, String)]` |
| `dropTableAsync(engine, database, tableName, throwIfNotExists)` | `Future[Unit]` |

`createTableAsync` reuses an existing table or creates one; there is no `getOrCreateTableAsync`. Hive rejects generic typed creation, but reviewed HiveQL can use `executeUpdateAsync`.

```scala
import com.portofino.unifiedquery.config.Column

val columns = Seq(
  Column("id", "BIGINT", "primary identifier"),
  Column("name", "VARCHAR(128)", "display name")
)

EngineUtils.createTableAsync(
  DorisEngine,
  "application",
  "users",
  columns,
  orderBy = "id"
)
```

| Method | Defaults | Result |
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
  DorisEngine,
  "application",
  "users",
  Seq("id", "name"),
  data
)
```

The ID and bitmap methods create or reuse the target table and return database, table, and count:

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

Hive rejects these batch writes. ClickHouse does not guarantee rollback; other supported JDBC engines use transactions according to their capability.

## Gravitino catalog discovery

`GravitinoClient.listCatalogNames()` returns a sorted `Seq[String]` of visible names with one request. Call `loadCatalogTyped(name)` for a selected catalog's type and provider. Both report request failures through `MetadataProviderException`.

## Pool lifecycle and legacy clients

`register`/`registerEngine` register configuration; `getSharedPools`, `getPoolStats`, and `getAllPoolStats` expose pool information. `preloadPools` warms pools, `evictIdleConnections` evicts idle connections, `closePool`/`closeAllPools` close them, and `registerShutdownHook` registers an idempotent JVM hook. Register at startup and close at shutdown.

`GravitinoClient` and `ClickHouseMetadataClient` remain independent of `MetadataResolver`. Their targeted `fetch*` methods avoid unbounded full enumeration. Legacy `fetchAllMetadata` is lenient; `fetchAllMetadataStrict` fails on the first request or mapping error and `fetchAllMetadataLenient` returns partial results and errors. Full metadata traversal has no count or pagination limit and can make many serial requests and materialize large JSON results.

## Metadata resolver

```yaml
metadata:
  mode: GRAVITINO_THEN_DIRECT
  direct:
    catalog: sales
    engine: doris
    host: doris.example.internal
    port: 9030
    username: reader
    password: ${DORIS_PASSWORD}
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

Gravitino also accepts a full `uri`, which takes precedence over host/port and rejects userinfo, query, and fragment. `${...}` in the example is illustrative: `fromYaml` does not expand environment variables. Inject real credentials through protected configuration before parsing. `httpTimeoutSeconds` defaults to 10 seconds per Gravitino HTTP request; configuration `toString` redacts passwords.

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

`DIRECT_ONLY` requires direct configuration; `GRAVITINO_ONLY` requires a Gravitino connection and metalake; `GRAVITINO_THEN_DIRECT` requires both. Missing fields fail with `INVALID_CONFIG` before resources are created. One direct resolver binds one logical catalog, defaulting to the canonical engine name. Unknown metadata/direct/gravitino/connection fields fail closed. `fromResolverMap` rejects unrelated root sections; `fromYaml` and `fromApplicationMap` allow application sections. Catalog names accept ASCII letters, digits, `_`, `-`, `.`, and `$`, not whitespace or controls.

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

`listSchemas(catalog)` equals the explicit `true` overload; `false` filters system schemas. Lakehouse generic and Iceberg return visible namespaces without database-system filtering and require `GRAVITINO_ONLY`, since no direct provider exists. `GRAVITINO_ONLY.listCatalogs` returns all visible catalogs; Gravitino-then-direct returns the bound catalog only. A missing catalog after successful Gravitino access is `NOT_FOUND`, not fallback.

`loadTable` projects partition source columns into `partitionKeys` and `isPartitionKey` without fabricating transformed columns. Supported structured types map recursively to stable strings; malformed types fail as `MAPPING` with field context, not the full response. Successful Gravitino responses are limited to 10 MiB and nesting to 64 levels. Nonzero Gravitino response codes retain sanitized server details. Only Gravitino supports `listPartitions`; its maximum must be positive and it does not fall back to direct.

Safe table properties populate `properties`, `storageFormat`, and `location`; credentials and credential-bearing URIs are filtered. Generic Lakehouse supports Lance (`format=lance`), while Iceberg projects representable partition source columns.

`listDatabasePrivileges` returns six `Option[Boolean]` fields. ClickHouse direct uses database-level `CHECK GRANT`; Gravitino returns unknown values where it cannot determine native privileges. ClickHouse 23.3 falls back to `system.columns` for unsupported `SHOW FULL COLUMNS` and reports unknown privileges when `CHECK GRANT` is unavailable. Distributed capability also checks cluster visibility, engine permission, and `REMOTE ON *.*`; indeterminate results remain `None`. Doris maps global, `internal` catalog, and database-level `SELECT_PRIV`/`LOAD_PRIV` to read/write rights; table grants are not promoted and create-table/Distributed rights remain unknown. Hive rights remain unknown and partitions return `UNAVAILABLE`.

MySQL and Doris enumerate all identity-visible databases; the configured database is an initial connection target. PostgreSQL enumerates visible schemas in the configured physical database. Instance/database engine names are compatibility aliases. Hive direct supports PLAIN/NOSASL, binary/http, HTTP path, and integer-second connection/operation timeouts, with legacy `queryTimeoutSeconds` compatibility. It does not expose CA files, verification, or truststore fields in resolver configuration.

Direct catalogs use `catalogType=RELATIONAL` with `engine`, `database`, and `metadataTransport` properties (`sql` or `hiveserver2`). `MetadataResult` reports source, fallback, and sanitized reason. See the [compatibility matrix](../compatibility-matrix.md) for fallback and source-specific behavior.

### Native Doris catalogs

This capability requires the development SDK.

Use these methods on a `DIRECT_ONLY` resolver configured with engine `doris`. The names returned by `listDorisCatalogs` are Doris catalog names. The common `listCatalogs` method continues to return the configured logical catalog.

```scala
dorisResolver.listDorisCatalogs()
dorisResolver.listDorisDatabases("iceberg_lake")
dorisResolver.listDorisTables("iceberg_lake", "sales")
dorisResolver.findDorisTables("iceberg_lake", "customer_profile")
dorisResolver.findDorisTables("iceberg_lake", "customer_profile", Some("sales"), maxResults = 10)
```

Read the references from `result.data.matches`. Each reference has a catalog, database, table name, and quoted `qualifiedName` usable in SQL. A zero limit returns all visible exact matches. A positive limit sets `truncated` when the lookup encounters an additional match. See the [lookup semantics](../compatibility-matrix.md#native-doris-catalogs).

## Safety

Bind SQL values and validate identifiers. Handle failed Futures at application boundaries. Keep passwords, tokens, certificate passwords, and complete connection strings out of logs. Close streaming iterators and resolvers. See the [Java API](java-api.md) and [compatibility matrix](../compatibility-matrix.md).
