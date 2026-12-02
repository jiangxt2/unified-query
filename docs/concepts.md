# Key concepts

## Business SQL

Scala, Java, and Python connect directly to a database to run SQL. Use the connector that matches your engine. Scala exposes asynchronous operations through `EngineUtils`, Java provides the synchronous `EngineUtilsJava` facade, and Python provides engine-specific connectors. Use a streaming API for large results and close the iterator when you finish. Write, rollback, and driver support depend on the engine and SDK. See [Compatibility](compatibility-matrix.md) and [Connection pools](guides/connection-pool.md).

## Metadata resolution

Scala, Java, Python, and Go can inspect catalogs, schemas, tables, and columns. Go exposes read-only metadata operations. Choose a resolver mode according to where you want to read metadata.

| Mode | Behavior |
| --- | --- |
| `GRAVITINO_ONLY` | Read metadata from the configured Gravitino metalake. |
| `DIRECT_ONLY` | Read metadata from a database or HiveServer2 using an explicit direct configuration. |
| `GRAVITINO_THEN_DIRECT` | Try Gravitino first and use the configured direct provider for eligible fallback errors. |

Authentication and permission failures remain visible to the caller. Resolver results record the source and whether fallback occurred. See [Errors and fallback](compatibility-matrix.md#errors-and-fallback) for the supported fallback cases.

## Kyuubi submission

Use the Scala, Java, or Python Kyuubi clients to submit a Spark application through Batch REST or run Spark SQL through a SQL Session. Kyuubi and Spark run the work. If the SQL Session wait expires, use the returned operation handle to check the existing operation. See [Kyuubi Batch REST and SQL Session](guides/kyuubi-submission.md).
