# Unified Query Java API

`EngineUtilsJava` is a synchronous Java facade for engine registration, queries, batch insertion, and updates. Streaming, pagination, table helpers, and metadata resolver APIs use Scala interoperability. `KyuubiBatchClientJava` and the SQL Session wrapper are separate synchronous facades; see the [Kyuubi guide](../guides/kyuubi-submission.md).

## Dependency and registration

The JVM artifact targets Java 11 and Scala binary 2.13. See [Install an SDK](../quickstart.md#install-an-sdk) for the Maven dependency for this documentation version.

Use `MODULE$` to access Scala engine case objects:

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
    "http",
    "default"
);

EngineUtilsJava.register(ClickHouseEngine$.MODULE$, config);
```

| Engine | Java reference | Configuration |
| --- | --- | --- |
| ClickHouse | `ClickHouseEngine$.MODULE$` | `ClickHouseConfig` |
| Doris | `DorisEngine$.MODULE$` | `DorisConfig` |
| MySQL | `MySQLEngine$.MODULE$` | `MySQLConfig` |
| PostgreSQL | `PostgreSQLEngine$.MODULE$` | `PostgreSQLConfig` |
| Hive | `HiveEngine$.MODULE$` | `HiveConfig` |

For Doris, the existing `host` argument may contain ordered FE addresses, for example `"fe-a,fe-b,fe-c:9031"`. Addresses without an explicit port use the existing `port` argument. Constructor signatures are unchanged. See [Doris FE connection failover](../guides/connection-pool.md#doris-fe-connection-failover).

Complex constructors expose Scala `Option` and immutable `Map`. Applications can load YAML with companion `apply(path)` methods or provide their own Java configuration adapter:

```java
MySQLConfig mysql = MySQLConfig$.MODULE$.apply("./application.yml");
EngineUtilsJava.register(MySQLEngine$.MODULE$, mysql);
```

## Facade methods

| Method | Result | Fixed timeout |
| --- | --- | --- |
| `register(engine, config)` | `void` | Not applicable |
| `query(engine, sql[, Object[] params])` | JSON `String` | 30 seconds |
| `estimateQuery(engine, sql[, Object[] params])` | JSON `String` | 30 seconds |
| `insert(engine, database, table, columns, Object[][] data)` | `long` | 300 seconds |
| `insert(..., data, batchSize, parallelism)` | `long` | 300 seconds |
| `insert(..., Iterator<Object[]> data, ...)` | `long` | 300 seconds |
| `execute(engine, sql[, Object[] params])` | `int` | 30 seconds |

Use Scala `EngineUtils` for asynchronous execution or custom waits.

## Query and estimate

```java
String json = EngineUtilsJava.query(
    ClickHouseEngine$.MODULE$,
    "SELECT id, name FROM application.users WHERE status = ? LIMIT 20",
    new Object[]{"active"}
);
```

Queries return JSON strings, not Java DTOs. Bind values as parameters and validate dynamic identifiers at the application boundary.

```java
String estimate = EngineUtilsJava.estimateQuery(
    ClickHouseEngine$.MODULE$,
    "SELECT count() FROM analytics.events WHERE uid = ?",
    new Object[]{42}
);
```

`estimateQuery` returns the direct JSON serialization of `QueryResourceEstimate` (`scans`, `planCardinality`, `limitations`) without a `code/message/data` envelope. It supports ClickHouse and Doris. Estimates are not actual runtime metrics. ClickHouse MySQL wire rejects JVM estimates before pool creation; HTTP/JDBC remains supported.

## Batch insertion and updates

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

Use `Iterator<Object[]>` for large inputs:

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

Hive rejects batch insertion. ClickHouse provides no transaction rollback guarantee; Doris, MySQL, and PostgreSQL use transactions according to engine capability.

```java
int affected = EngineUtilsJava.execute(
    MySQLEngine$.MODULE$,
    "UPDATE users SET status = ? WHERE id = ?",
    new Object[]{"disabled", 42}
);
```

`execute` calls `executeUpdateAsync`. Hive can execute compatible HiveQL; generic typed table creation and batch writes are not part of the facade.

## Scala interoperability and metadata

`EngineUtilsJava` does not expose streaming/pagination, table helpers, ID/bitmap insertion, pool statistics, or metadata resolvers. Encapsulate Scala `ExecutionContext`, `Future`, collections, `Option`, and `MODULE$` interop in an application adapter. The project does not declare a Scala-to-Java Future bridge dependency; callers may use `Await` with explicit timeouts and execution contexts. See the [Scala API](scala-api.md).

Java can use Scala `GravitinoClient`, `MetadataResolverConfig.fromYaml`, `MetadataResolverFactory.newResolver`, and `MetadataResolver` directly. Modes are `GRAVITINO_ONLY`, `DIRECT_ONLY`, and `GRAVITINO_THEN_DIRECT`; the last requires both sources and fails with `INVALID_CONFIG` when one is missing. `listSchemas(catalog)` and `listSchemas(catalog, true)` are JVM overloads; `false` filters system schemas. Hive direct metadata uses HiveServer2.

For a `DIRECT_ONLY` Doris resolver, call `listDorisCatalogs()`, `listDorisDatabases(catalog)`, `listDorisTables(catalog, database)`, or `findDorisTables(catalog, table)`. The four-argument lookup accepts a `scala.Option<String>` database and an integer result limit. Read the matches from `result.data().matches()` and use each match's `qualifiedName()` in SQL. See [native Doris catalogs in the Scala API](scala-api.md#native-doris-catalogs).

Gravitino `loadTable` maps partition source columns into `partitionKeys`/`isPartitionKey` without inventing transformed columns. Only Gravitino supports `listPartitions`, with a positive maximum and no direct fallback. Lakehouse generic supports Lance (`format=lance`); Iceberg retains representable format properties. Sensitive properties and credential-bearing URIs are filtered. Both Lakehouse providers return visible namespaces without database system-schema filtering and require `GRAVITINO_ONLY` because no direct provider exists. See the [compatibility matrix](../compatibility-matrix.md) for fallback and source differences.

## Resources and errors

Synchronous facade methods propagate underlying failures. Close pools on application shutdown and close streaming iterators through a `finally` block or Java-compatible close wrapper. Keep passwords and tokens in environment variables or protected configuration. Parameterized SQL does not replace identifier validation.

See the [Scala API](scala-api.md), [Scala user guide](../scala-user-guide.md), [connection pools](../guides/connection-pool.md), and [compatibility matrix](../compatibility-matrix.md).
