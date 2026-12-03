# Unified Query Python user guide

Use an engine connector for queries and writes, and a connection pool to reuse connections.

```{toctree}
:hidden:

Python API <api/python-api>
```

(create-tables-and-write-batches)=
(quick-api)=
## Common calls

| Task | Call | Result |
| --- | --- | --- |
| Query rows | `execute_query(sql, params=...)` | Rows, columns, elapsed time |
| Read the first row | `query_first(sql, params=...)` | Row or `None` |
| Read a page | `query_page(sql, offset=..., limit=...)` | Rows, columns, elapsed time |
| Stream a large result | `query_iterator(sql, params=...)` | Closeable iterator |
| Run an update | `execute_update(sql, params=...)` | Affected row count and elapsed time |
| Estimate a query | `estimate_query(sql, params=...)` | Plan estimate |
| Write a batch | `insert_batch` | Inserted row count and elapsed time |

Choose a [connector for your engine](api/python-api.md#connectors-and-queries). PostgreSQL and HiveServer2 use the optional `postgres` and `hive` extras. Close iterators after use.

(install-and-choose-a-connector)=
(connect-and-query)=
## Query Doris

Install the [Python SDK](quickstart.md#python) and prepare the Doris sample data.

```{include} examples/doris/setup.inc
```

Save the program as `query.py`. The pool closes when the `with` block ends.

```{literalinclude} examples/doris/query.py
:language: python
```

```bash
python query.py
```

The query prints `[101, 103]`.

(metadata-resolver)=
## Metadata and Spark

- [Submit Spark applications and SQL through Kyuubi](guides/kyuubi-submission.md#python-sql-session).

## Gravitino metadata

Set `GRAVITINO_URI`, `GRAVITINO_METALAKE`, `GRAVITINO_CATALOG`, `GRAVITINO_SCHEMA`, and `GRAVITINO_TABLE` for a registered table. Set `GRAVITINO_USERNAME` and `GRAVITINO_PASSWORD` if Basic Auth is enabled. To create the shared demo table and set these variables, follow the [Go guide's demo setup](go-user-guide.md#gravitino-metadata).

Save this program as `gravitino_columns.py`:

```{literalinclude} guides/gravitino.md
:language: python
:start-after: ```python
:end-before: ```
```

```bash
python gravitino_columns.py
```

The resolver returns the source and column names. See [Python metadata configuration](api/python-api.md#metadata-resolver) and [routing modes](go-user-guide.md#routing-and-fallback).

## Connection pools

- Create a `ConnectionPools` manager and pass it as `pool_manager` to a connector.
- Use the manager as a context manager or call `close_all_pools()` at shutdown.
- Exhaust or explicitly close streaming iterators. The connector context does not close the pool.

The [Python API](api/python-api.md) covers connector configuration, estimates, writes, and error handling.
