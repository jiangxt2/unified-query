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

This is the development documentation for the `master` branch. Build the SDK from source to try unreleased features.

```{container} uq-actions
[Get started](quickstart.md)
[Compatibility](compatibility-matrix.md)
[SDK 2.1.0 documentation](https://unified-query.readthedocs.io/en/releases-2.1.0/)
```
:::

:::{container} uq-hero-example
```{rubric} Query Doris events with Python
```

```{literalinclude} examples/doris/query.py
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

[Java guide](java-user-guide.md)
:::

:::{container} uq-sdk-card
```{rubric} Python
```

Query, write, inspect metadata, and use Kyuubi with engine-specific connectors and pooled connections.

[Python guide](python-user-guide.md)
:::

:::{container} uq-sdk-card
```{rubric} Go
```

Read-only metadata for schemas, tables, and columns through direct connections or Gravitino.

[Go guide](go-user-guide.md)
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

See the [compatibility matrix](compatibility-matrix.md) for engine versions and operation limits.

## Metadata with Gravitino

Read catalogs, schemas, tables, columns, and supported partitions from a Gravitino metalake. The SDK records the metadata source and fallback status. Business SQL uses a direct database connection.

[Connect to Gravitino](go-user-guide.md#gravitino-metadata) with the Go SDK.

## In development

- [Browse native Doris catalogs and find exact table names](compatibility-matrix.md#native-doris-catalogs)
- [Configure Doris FE connection failover](compatibility-matrix.md#doris-fe-connection-failover)

```{toctree}
:hidden:

quickstart
```

```{toctree}
:caption: SDK guides
:hidden:

Java guide <java-user-guide>
Python guide <python-user-guide>
Go metadata guide <go-user-guide>
Kyuubi submission <guides/kyuubi-submission>
Compatibility <compatibility-matrix>
```
