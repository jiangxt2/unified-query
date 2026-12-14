# Unified Query Python API

## Installation and configuration

Python 3.12 or later is required:

```bash
cd python
uv sync --extra dev --extra postgres --extra hive
```

Configuration classes are in `unified_query.core.config`; connectors are in `unified_query.connectors`. `QueryResourceEstimate`, `ScanEstimate`, and `PruningEstimate` are also exported from the package root.

```python
from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools
```

| Configuration | Environment prefix | Important fields |
| --- | --- | --- |
| `ClickHouseConfig` | `CLICKHOUSE_` | host, port, database, protocol |
| `DorisConfig` | `DORIS_` | host, port, database |
| `MySQLConfig` | `MYSQL_` | database, SSL, timeouts, TLS files |
| `PostgreSQLConfig` | `POSTGRESQL_` | database, schema, SSL, timeouts |
| `HiveConfig` | `HIVE_` | database, authentication, transport, TLS, fetch size |
| `GravitinoConfig` | `GRAVITINO_` | host, port, metalake, optional Basic Auth, HTTP timeout |

Construct configurations directly or use `from_env_file(path)`. Keep credentials out of examples, logs, and version control. ClickHouse protocols are `http`/`clickhouse` (usually 8123), `native`/`tcp` (9000), and `mysql` (9004). Hive authentication accepts PLAIN or NOSASL and binary or HTTP transport; the server decides how PLAIN authenticates. `ca_cert` requires `use_ssl=true`.

The development SDK supports [Doris FE connection failover](../compatibility-matrix.md#doris-fe-connection-failover).

## Kyuubi

The Batch REST client accepts the Spark resource, class, configuration, and arguments; it does not depend on Spark or a particular application runtime:

```python
import os

from unified_query import KyuubiBatchClient, KyuubiBatchRequest

client = KyuubiBatchClient(
    "https://kyuubi.example.internal",
    username=os.environ.get("KYUUBI_USERNAME", ""),
    password=os.environ.get("KYUUBI_PASSWORD", ""),
)
batch = client.submit(KyuubiBatchRequest(
    resource="hdfs:///jobs/example.jar",
    class_name="example.Main",
    conf={"spark.master": "yarn"},
    args=["--input", "hdfs:///data/input"],
))
```

It provides `submit`, `get_batch`, `get_local_log`, and `cancel`, without automatic resubmission, polling, or `spark-submit` fallback. SQL Session supports sequential statements in a reused session; its client wait defaults to 300 seconds and can return an operation handle without canceling or resubmitting SQL. See the [Kyuubi guide](../guides/kyuubi-submission.md).

## Connectors and queries

```python
import os

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools

config = DorisConfig(
    host="doris.example.internal",
    port=9030,
    username="app_reader",
    password=os.environ["DORIS_PASSWORD"],
    database="analytics",
)

with ConnectionPools() as pools:
    connector = DorisConnector(config, pool_manager=pools)
    rows, columns, duration_ms = connector.execute_query(
        "SELECT id FROM events WHERE event_type = %s",
        params=("click",),
    )
```

| Engine | Connector |
| --- | --- |
| ClickHouse | `ClickHouseConnector` |
| Doris | `DorisConnector` |
| MySQL | `MysqlConnector` |
| PostgreSQL | `PostgresConnector` |
| HiveServer2 | `HiveConnector` |

`BaseConnector.__exit__` does not close pools or streaming iterators. Ordinary calls borrow and return connections; manage application pools with `ConnectionPools` or `close_global_pools()`, and exhaust or close iterators.

```python
execute_query(sql, database=None, *, params=None)
query_first(sql, database=None, *, params=None)
query_page(sql, offset, limit, database=None, *, params=None)
query_iterator(sql, database=None, *, params=None, fetch_size=1000, row_mode="dict")
query_consume(sql, database=None, *, params=None, consume_row=callback)
explain_query(sql, database=None, *, params=None)
estimate_query(sql, database=None, *, params=None)
execute_update(sql, database=None, *, params=None)
```

`execute_query` and `query_page` return `(rows, columns, duration_ms)`; `query_first` returns a dict or None; `query_iterator` returns a closeable iterator; `query_consume` returns None; `explain_query` returns a string; `estimate_query` returns `QueryResourceEstimate`; `execute_update` returns `(affected_rows, duration_ms)`. Iterators hold a connection and cursor or stream until exhausted or closed. Python PostgreSQL uses a regular DB-API cursor, not a server-side cursor. Hive pagination uses a bounded prefix and client slicing.

By default `query_iterator` yields dict rows, so duplicate column names collapse. Pass `row_mode="tuple"` to yield positional tuple rows that preserve projection order and duplicate column names (for example, `SELECT 1 AS id, 2 AS id` yields `(1, 2)` with two `id` columns). The returned iterator also exposes `columns: list[ColumnInfo]`, where each `ColumnInfo` has a `name` and a driver-provided `type` (or `None` when the driver does not provide one). Column metadata is available after execution and before the first row, including zero-row results; reading `.columns` triggers execution if the iterator has not started, and raises `RuntimeError` if the iterator was closed or failed before a successful execution. A successfully executed iterator keeps its cached metadata readable after close. Tuple mode is supported for Doris, MySQL, Hive, and ClickHouse; `row_mode="tuple"` is not supported for PostgreSQL.

```python
estimate = connector.estimate_query(
    "SELECT count(*) FROM analytics.events WHERE id = %s",
    params=(42,),
)
```

Estimate models are frozen dataclasses with snake_case fields. ClickHouse and Doris are supported; MySQL, PostgreSQL, and Hive raise `NotImplementedError`. ClickHouse native and MySQL-wire parameterized estimates have real IT coverage; HTTP reuses clickhouse-connect binding. IN/EXISTS/scalar expression subqueries return safe scan topology and `RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY` without continuing to indexes/ESTIMATE.

MySQL, PostgreSQL, Hive, and ClickHouse MySQL wire use DB-API binding with `%s`; Quick API uses `%(name)s` dict parameters. ClickHouse native uses `%(name)s` for dicts and `%s` for list/tuple values. Escape literal percent signs as `%%` in parameterized SQL; unescaped `%` raises `ValueError`. INSERT/REPLACE without placeholders accepts batch rows or a generator; scalar tuples with `%s` bind one row.

Before reusing a Python Doris connection, the pool resets session variables set through SQL and restores the catalog and database selected when the connection was opened. The pool uses this path for recognized Apache Doris builds in the 4.0 series starting at 4.0.7 and the 4.1 series starting at 4.1.2. For older or unrecognized builds, or if cleanup fails, the pool closes the connection and releases its slot.

Doris can retain the last database selected in each catalog across a reset. Specify both the catalog and database explicitly when switching catalogs. Callers who change connection settings through the raw Connector/Python API must call `DorisConnector.discard_connection(connection)`. Connector/Python can reapply driver-side settings such as `connection.time_zone` after reset. Use the same method if the raw connection's state is uncertain.

### Doris result row limit

`DorisConnector.query_result(sql, max_rows=N, params=None, timeout_seconds=None)` runs one read query. Pass a positive integer for `max_rows` and positional values for any `%s` placeholders. The result contains tuple `rows`, ordered `columns` with a `name` and driver `type_code`, and a boolean `truncated`. Empty results retain the column metadata.

`truncated` is true when the SDK reads an additional row beyond the returned prefix. The cap applies to rows delivered by the SDK. Doris executes the supplied SQL and determines how much work the query performs. Use `ORDER BY` when the order of the returned rows matters. A truncated or failed read discards the borrowed connection and releases its pool slot.

```python
result = connector.query_result(
    "SELECT id FROM events WHERE event_type = %s ORDER BY id",
    max_rows=100,
    params=("click",),
    timeout_seconds=5,
)
print(result.rows, result.truncated)
```

### Doris query execution timeout

`DorisConnector.execute_query()` and `DorisConnector.query_result()` accept `timeout_seconds` for a single read query. Pass a positive integer in seconds. The connector sets Doris `query_timeout` on the connection used for the query. Doris applies its own precedence rules, including user-level settings and SQL `SET_VAR(query_timeout=...)` hints.

With this option, the SDK raises `unified_query.QueryTimeoutError` for recognized Doris server execution timeouts, including timeouts while fetching rows. The driver error is available as the exception's cause. A failed read discards any partial result. Pool acquisition and socket read errors keep their existing types.

`execute_query()` returns `(rows, columns, duration_ms)` and discards the physical connection after a call with this option. A fully consumed `query_result()` returns the connection through the pool's normal reset policy.

### Doris sessions

`DorisConnector.session()` borrows one connection for sequential statements inside a `with` block. The session starts with the borrowed connection's state. On exit, the SDK discards the physical connection and releases its pool slot to keep session changes from reaching the next borrower.

`session.execute(sql, params=...)` takes one SQL statement and returns a `StatementResult`. A query has `rows` and `columns`, including column names when the result is empty. A command has `rows=None`, an empty `columns` list, and `affected_rows` when the driver reports a count.

`session.query_iterator(sql, params=...)` returns a closeable iterator over rows. Use `execute()` for statements without a result set. Exhaust the iterator before issuing another statement. Closing it before exhaustion ends the session. A statement or fetch failure also ends the session.

Pass one SQL statement per call and supply positional values as a sequence, such as a list or tuple, for `%s` placeholders. Multi-statement scripts are unsupported. If the SDK reports an additional result, SQL may already have executed and its effects may still be present.

```python
with connector.session() as session:
    session.execute("SET time_zone = %s", params=("+08:00",))
    result = session.execute("SELECT @@time_zone AS time_zone")
    print(result.rows)
```

`session.transaction()` groups writes that Doris supports in one explicit transaction. It sends SQL `BEGIN` on the session's connection, commits on normal exit, and rolls back on an exception while the connection is usable. Use one managed transaction at a time.

Leave `BEGIN`, `COMMIT`, and `ROLLBACK` to the context inside the block. Use a separate session for manual transaction control. A successful manual `COMMIT` inside the block commits the writes early, so a later exception cannot roll them back.

If a statement error ends the session, the transaction cannot commit even if the caller catches the error inside the block. If `COMMIT` raises, the SDK reports an unconfirmed outcome and chains the original error. Check the outcome before retrying because Doris can commit data that becomes visible later.

```python
with connector.session() as session:
    with session.transaction():
        session.execute("INSERT INTO events (id) VALUES (%s)", params=(1,))
        session.execute("INSERT INTO events (id) VALUES (%s)", params=(2,))
```

## Tables and batch writes

```python
table_exists(database, table_name) -> bool
describe_table(database, table_name) -> list[dict]
create_table(database, table_name, columns, order_by="id") -> None
```

```python
columns = [
    {"name": "id", "type": "BIGINT", "comment": "identifier"},
    {"name": "name", "type": "VARCHAR(128)", "comment": "display name"},
]
```

Hive supports table existence, description, and reviewed HiveQL updates but not generic `create_table` type mapping.

```python
insert_batch(
    database,
    table_name,
    columns,
    data,
    batch_size=10000,
    parallelism=1,
) -> tuple[int, float]

insert_ids_batch(
    database,
    table_name,
    ids,
    batch_size=1000,
    parallelism=1,
) -> tuple[int, float]

insert_roaring_bitmap(
    database,
    table_name,
    bitmap,
    batch_size=10000,
    parallelism=1,
) -> tuple[int, float]
```

These methods return `(inserted_rows, duration_ms)` and require an existing table, unlike Scala's ID/bitmap helpers. Hive rejects batch insertion; ClickHouse does not guarantee rollback.

## Quick API, pools, and events

```python
from unified_query import close_global_pools, quick_command, quick_query

rows = quick_query(
    connection_string,
    "SELECT id FROM events WHERE event_type = %(event_type)s",
    params={"event_type": "click"},
)

quick_command(connection_string, "TRUNCATE TABLE staging_events")
close_global_pools()
```

`quick_query` returns tuples without column names. Supported schemes are `clickhouse`, `doris`, `mysql`, `postgresql`/`postgres`, and `hive`. Do not log credential-bearing connection strings. The `timeout` keyword on `quick_query`/`quick_command` is not currently propagated. The distinct connection-string `?timeout=<seconds>` controls connection timeout for MySQL, PostgreSQL, and Hive only; Hive query timeout uses `query_timeout`.

```python
from unified_query.core.connection_pools import (
    close_global_pools,
    get_global_pools,
)

pools = get_global_pools()
pools.add_listener(listener)
pools.start_leak_detection(interval=10, threshold=300)

stats = pools.get_all_pool_stats()

pools.stop_leak_detection()
close_global_pools()
```

Connectors also offer `add_listener` and `remove_listener`. Listeners receive before/after `QueryEvent`s; their exceptions are logged without propagating. Leak detection reports overdue borrows but does not forcibly reclaim connections.

## Compatibility clients

`CatalogPrivilegeClient` and `PrivilegeCatalogService` are independent of `MetadataResolver`. The service combines privilege and ClickHouse metadata, caches privileges for the current identity, and does not replace underlying service authorization:

```python
from unified_query.connectors import CatalogPrivilegeClient, ClickHouseMetadataClient
from unified_query.core.config import CatalogPrivilegeConfig
from unified_query.service import PrivilegeCatalogService

privilege_client = CatalogPrivilegeClient(CatalogPrivilegeConfig())
metadata_client = ClickHouseMetadataClient(clickhouse_config)
service = PrivilegeCatalogService(privilege_client, metadata_client)

schemas_json = service.privilege_fetch_schemas()
tables_json = service.privilege_fetch_tables("application")
columns_json = service.privilege_fetch_columns("application", "users")
service.clear_cache()
```

Set `CATALOG_PRIVILEGE_URL` and optionally `CATALOG_PRIVILEGE_ACCESS_TOKEN`; `cache_ttl_ms` controls expiration. Do not log the URL, token, or full response. Sanitize server messages in the returned `error` field before exposing them.

`GravitinoClient.list_catalog_names()` returns a sorted `list[str]` of visible names with one request. `load_catalog(name)` returns `CatalogMetadata` for the selected catalog. Both raise `MetadataProviderError`, which exposes `error_class`.

Legacy `GravitinoClient` and `ClickHouseMetadataClient` retain targeted `fetch_*` methods and full metadata methods. Legacy `fetch_all_metadata` is lenient; strict fails at the first request/mapping error, while lenient returns partial results and errors. Full traversal has no count or pagination limit and may make many sequential calls and materialize large JSON; prefer targeted methods.

## Metadata resolver

```python
from unified_query.metadata import ResolverConfig
from unified_query.metadata_factory import new_resolver

resolver_config = ResolverConfig.from_env()
resolver = new_resolver(resolver_config)
```

`ResolverConfig.from_env()` reads the JSON object stored in the `UQ_METADATA_CONFIG` environment variable. The variable contains the JSON itself.

```json
{
  "metadata": {
    "mode": "GRAVITINO_THEN_DIRECT",
    "direct": {
      "catalog": "sales",
      "engine": "doris",
      "host": "doris.example.internal",
      "port": 9030,
      "username": "reader",
      "password": "${DORIS_PASSWORD}",
      "database": "sales"
    },
    "gravitino": {
      "connection": {
        "host": "gravitino.example.internal",
        "port": 8090,
        "username": "metadata-user",
        "password": "${GRAVITINO_PASSWORD}",
        "httpTimeoutSeconds": 10
      },
      "metalake": "production"
    }
  }
}
```

`${...}` is illustrative and is not expanded automatically. Inject credentials through protected configuration; `repr` hides passwords. Gravitino may use `uri` instead of host/port; URI takes precedence and rejects userinfo, query, and fragment. Per-request timeout defaults to 10 seconds.

`DIRECT_ONLY` requires direct configuration, `GRAVITINO_ONLY` requires a Gravitino connection and metalake, and `GRAVITINO_THEN_DIRECT` requires both. Missing or unknown fields fail with `INVALID_CONFIG` before creating resources. Resolver-only mappings reject unrelated root sections; full application mappings use `ResolverConfig.from_application_mapping`. Logical catalogs accept ASCII letters, digits, `_`, `-`, `.`, and `$`, not whitespace or controls.

Hive direct supports PLAIN/NOSASL authentication, binary/http transport, HTTP path, and integer-second connection/operation timeouts, with legacy timeout field compatibility. It does not expose CA files, certificate verification, or truststores in resolver configuration. MySQL and Doris enumerate all identity-visible databases; PostgreSQL enumerates visible schemas in its configured database. Instance/database names are compatibility aliases.

```python
resolver.list_catalogs()
resolver.list_schemas(catalog)
resolver.list_schemas(catalog, include_system_schemas=False)
resolver.list_database_privileges(catalog)
resolver.list_tables(catalog, schema)
resolver.load_table(catalog, schema, table)
resolver.list_columns(catalog, schema, table)
resolver.get_catalog_properties(catalog)
resolver.list_partitions(catalog, schema, table, max_partitions)
resolver.close()
```

`list_schemas` includes source-visible system schemas by default; `False` filters them. Lakehouse generic and Iceberg return visible namespaces without database-system filtering and require `GRAVITINO_ONLY` because no direct provider exists. `list_database_privileges` returns six `bool | None` fields: ClickHouse direct fills determinable rights, Doris fills four read/write rights with creation rights unknown, and Gravitino returns unknown native privileges as JSON `null`. Distributed capability also requires cluster visibility, engine permission, and global REMOTE permission.

Each `MetadataResult` includes data, source (`GRAVITINO` or `JDBC`), fallback, and sanitized fallback reason. Only supported transient classes fall back; cancellation and certificate errors fail closed. Catalog properties filter credentials and credential-bearing URLs. See the [compatibility matrix](../compatibility-matrix.md).

Gravitino `load_table` projects partition source columns into `partition_keys`/`is_partition_key` and recursively maps structured type objects to strings; malformed types return `MAPPING` with field context. Successful responses are limited to 10 MiB and nested types to 64 levels. Nonzero body codes preserve sanitized server details. Only Gravitino supports `list_partitions`, with a positive maximum and no direct fallback. Safe table properties populate storage format and location; Generic Lakehouse supports Lance (`format=lance`) and Iceberg projects representable source columns.

`GRAVITINO_ONLY.list_catalogs` returns visible catalogs; Gravitino-then-direct returns the one bound catalog. A missing catalog after successful Gravitino access returns `NOT_FOUND`, not fallback. Direct ClickHouse defaults to native TCP 9000. Direct catalogs expose `RELATIONAL`, canonical provider, engine, database, and transport properties. On ClickHouse 23.3, unsupported `SHOW FULL COLUMNS` falls back to `system.columns`, while unsupported `CHECK GRANT` leaves privileges unknown; system-table failures are reported.

### Native Doris catalogs

This capability requires the development SDK.

A `DIRECT_ONLY` Doris resolver exposes the native catalog names visible to its connection identity.

```python
doris_resolver.list_doris_catalogs()
doris_resolver.list_doris_databases("iceberg_lake")
doris_resolver.list_doris_tables("iceberg_lake", "sales")
result = doris_resolver.find_doris_tables("iceberg_lake", "customer_profile")
qualified_names = [table.qualified_name for table in result.data.matches]
```

Pass `database="sales"` to scope an exact lookup to one database. The default `max_results=0` returns all visible matches. A positive limit reports additional matches through `result.data.truncated`. The common `list_catalogs` method returns the configured logical catalog. See the [lookup semantics](../compatibility-matrix.md#native-doris-catalogs).

## Errors and references

The package exports `UnifiedQueryError`, `QueryExecutionError`, `ConnectionPoolExhaustedError`, and `PoolClosedError`. Metadata uses `MetadataProviderError` and `ErrorClass`; handle classifications rather than depending on full strings, and do not expose exceptions containing business SQL to external users.

See the [Python user guide](../python-user-guide.md) and [compatibility matrix](../compatibility-matrix.md). The source checkout also includes `python/README.md`.
