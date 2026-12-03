---
html_theme.sidebar_secondary.remove: true
---

(unified-query-documentation)=
# Unified Query

::::{container} uq-hero
:::{container} uq-hero-copy
```{rubric} Run SQL and inspect database metadata
```

Connect your application to Doris, ClickHouse, MySQL, PostgreSQL, or HiveServer2.

SDK version **{{ sdk_version }}**

```{container} uq-actions
[Quickstart](quickstart.md)
[Compatibility](compatibility-matrix.md)
```
:::

:::{container} uq-hero-example
```{rubric} Query paid orders with Python
```

```{literalinclude} quickstart.md
:language: python
:start-at: sql = (
:end-at: print([row["id"] for row in rows])
```

Result: `[101, 103]`
:::
::::

## Choose an SDK

::::{container} uq-sdk-grid
:::{container} uq-sdk-card
```{rubric} JVM
```

Query, write, inspect metadata, and use Kyuubi with Scala's asynchronous API or Java's synchronous facade.

[Scala example](quickstart.md#scala) · [Java example](quickstart.md#java)
:::

:::{container} uq-sdk-card
```{rubric} Python
```

Query, write, inspect metadata, and use Kyuubi with engine-specific connectors and pooled connections.

[Python example](quickstart.md#python)
:::

:::{container} uq-sdk-card
```{rubric} Go
```

Read-only metadata for schemas, tables, and columns through direct connections or Gravitino.

[Go example](quickstart.md#go)
:::
::::

## Operation coverage

| Operation | JVM (Scala and Java) | Python | Go |
| --- | --- | --- | --- |
| Business SQL, streaming, and pagination | Supported | Supported | — |
| DDL and DML | Varies by engine | Varies by connector | — |
| Batch writes | Doris, ClickHouse, MySQL, PostgreSQL | Doris, ClickHouse, MySQL, PostgreSQL | — |
| SQL resource estimates | Doris and ClickHouse | Doris and ClickHouse | — |
| Spark application and SQL submission through Kyuubi | Supported | Supported | — |
| Metadata through Gravitino or direct connections | Supported | Supported | Read-only metadata |

Java's synchronous facade covers queries, updates, and batch insertion. Streaming, pagination, table helpers, and metadata resolvers use [Scala interoperability](api/java-api.md#scala-interoperability-and-metadata).

See the [compatibility matrix](compatibility-matrix.md) for engine versions and operation limits, and [key concepts](concepts.md) for direct and Gravitino metadata routing.

## Metadata with Gravitino

Read catalogs, schemas, tables, columns, and supported partitions from a Gravitino metalake. The SDK records the metadata source and fallback status. Business SQL uses a direct database connection.

[Connect to Gravitino](guides/gravitino.md) includes a runnable metadata example and routing rules.

## User guides

- Run queries in [Scala](scala-user-guide.md), [Java](java-user-guide.md), or [Python](python-user-guide.md).
- [Read metadata with Go](go-user-guide.md).
- [Configure and close connection pools](guides/connection-pool.md).
- [Submit Spark applications and SQL through Kyuubi](guides/kyuubi-submission.md).

## API reference

[Scala](api/scala-api.md) · [Java](api/java-api.md) · [Python](api/python-api.md) · [Go](api/go-api.md)

```{toctree}
:caption: Get started
:hidden:

quickstart
Concepts <concepts>
```

```{toctree}
:caption: SDK guides
:hidden:

Scala guide <scala-user-guide>
Java guide <java-user-guide>
Python guide <python-user-guide>
Go metadata guide <go-user-guide>
```

```{toctree}
:caption: Feature guides
:hidden:

Gravitino metadata <guides/gravitino>
guides/connection-pool
Kyuubi submission <guides/kyuubi-submission>
```

```{toctree}
:caption: Reference
:hidden:

Compatibility <compatibility-matrix>
Scala API <api/scala-api>
Java API <api/java-api>
Python API <api/python-api>
Go API <api/go-api>
```
