# Java user guide

Use `EngineUtilsJava` for synchronous SQL queries, updates, and batch insertion. The JVM SDK also provides Gravitino metadata and Kyuubi clients.

## Setup

Use JDK 11 and Maven. Follow the [Quickstart setup](quickstart.md#configure-the-connection) to create the MySQL orders table and export its connection variables. Use the [sample Maven project](quickstart.md#jvm-project) to install this documentation version's JVM dependency.

## Query orders

Save the following as `src/main/java/QuickstartJava.java`. Values are bound through `Object[]` parameters, and the `finally` block closes the shared pools.

```{literalinclude} quickstart.md
:language: java
:start-after: ```java
:end-before: ```
```

```bash
mvn -Duq.version="$UQ_VERSION" compile exec:java -Dexec.mainClass=QuickstartJava
```

The result contains orders `101` and `103` as JSON.

## Updates and batch writes

| Method | Use | Result |
| --- | --- | --- |
| `query(engine, sql, params)` | Parameterized query | JSON string |
| `execute(engine, sql, params)` | DDL or DML supported by the engine | Affected row count |
| `insert(engine, database, table, columns, data)` | Batch insertion into an existing table | Inserted row count |

Queries and updates wait up to 30 seconds. Batch insertion waits up to 300 seconds. Batch writes support Doris, ClickHouse, MySQL, and PostgreSQL. See the [Java API](api/java-api.md) for signatures and engine limits.

## Metadata and Kyuubi

Java uses the JVM `MetadataResolver` through Scala interoperability. The [Gravitino guide](guides/gravitino.md) explains metalakes, metadata routing, and fallback. The [Java metadata reference](api/java-api.md#scala-interoperability-and-metadata) lists the resolver entry points.

Use the synchronous Java clients to submit Spark applications or SQL through [Kyuubi](guides/kyuubi-submission.md#java-sql-session).

## Resource lifecycle

Register engine configuration at startup and call `EngineUtils.closeAllPools()` at shutdown. Streaming and pagination use the Scala APIs described in the [Java interoperability reference](api/java-api.md#scala-interoperability-and-metadata). Close streaming iterators and metadata resolvers when finished.
