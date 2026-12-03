# Java user guide

Use `EngineUtilsJava` for synchronous queries, updates, and batch insertion.

```{toctree}
:hidden:

Java API <api/java-api>
Scala API <api/scala-api>
```

(updates-and-batch-writes)=
## Common calls

| Task | Call | Result |
| --- | --- | --- |
| Query rows | `query(engine, sql, params)` | JSON string |
| Estimate a query | `estimateQuery(engine, sql, params)` | JSON plan estimate |
| Run DDL or DML | `execute(engine, sql, params)` | Affected row count |
| Insert a batch | `insert(engine, database, table, columns, data)` | Inserted row count |

Queries and updates wait up to 30 seconds. Batch insertion waits up to 300 seconds and supports Doris, ClickHouse, MySQL, and PostgreSQL.

## Query Doris

Use JDK 11 and Maven. Save the {download}`example pom.xml <examples/doris/pom.xml>` as `pom.xml` in a new project directory.

```{include} examples/doris/setup.inc
```

From the project directory, save the program as `src/main/java/QueryDoris.java`. It passes the event type as a bound parameter and closes the shared pool.

```{literalinclude} examples/doris/QueryDoris.java
:language: java
```

```bash
mvn -Duq.version=2.1.0 compile exec:java -Dexec.mainClass=QueryDoris
```

The query prints the matching event IDs as JSON.

```json
[
  {"id": 101},
  {"id": 103}
]
```

(metadata-and-kyuubi)=
(resource-lifecycle)=
## Metadata, streaming, and Spark

- Streaming, pagination, and metadata use [Scala interoperability](api/java-api.md#scala-interoperability-and-metadata). Close streaming iterators and resolvers after use.
- [Inspect Gravitino metadata](api/java-api.md#scala-interoperability-and-metadata) with the JVM resolver.
- [Submit Spark applications and SQL through Kyuubi](guides/kyuubi-submission.md#java-sql-session) with the synchronous Java clients.

## Connection pools

- Register engine configuration at startup with `EngineUtilsJava.register`.
- Close all shared pools at shutdown with `EngineUtils.closeAllPools()`.
- Close streaming iterators and metadata resolvers after use.

The [Java API](api/java-api.md) covers estimates, batch insertion, updates, and error handling.
