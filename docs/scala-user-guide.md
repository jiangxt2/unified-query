# Unified Query Scala user guide

Use `EngineUtils` for Scala queries and writes. `queryAsync` returns a `Future`.

```{toctree}
:hidden:

Scala API <api/scala-api>
```

(large-results)=
(tables-and-writes)=
## Common calls

| Task | Call | Result |
| --- | --- | --- |
| Query rows | `queryAsync(engine, sql, params)` | Future with all rows |
| Read the first row | `queryFirst(engine, sql, params)` | Future with an optional row |
| Read a page | `queryPage(engine, sql, offset, limit, params)` | Future with a page of rows |
| Stream a large result | `queryIterator(engine, sql, params, fetchSize)` | Closeable iterator |
| Write a batch | `insertBatchAsync` | Future with the row count |

Close iterators and connection pools after use. See the [Scala API](api/scala-api.md) for full signatures and engine limits.

(install-and-select-an-engine)=
(configure-and-query)=
## Query orders

Use JDK 11 and Maven. Save the {download}`example pom.xml <examples/orders/pom.xml>` as `pom.xml` in a new project directory.

```{include} examples/orders/setup.inc
```

From the project directory, save the program as `src/main/scala/QuickstartScala.scala`. It binds the order status as a parameter and closes the connection pools when it finishes.

```{literalinclude} examples/orders/QuickstartScala.scala
:language: scala
```

```bash
mvn -Duq.version=2.1.0 compile exec:java -Dexec.mainClass=QuickstartScala
```

The query prints `101, 103`.

(metadata-and-fallback)=
## Metadata and Spark

- [Inspect metadata through Gravitino](guides/gravitino.md) with `MetadataResolver`.
- [Submit Spark applications and SQL through Kyuubi](guides/kyuubi-submission.md#scala-sql-session).
