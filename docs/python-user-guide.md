# Unified Query Python user guide

Use a connector for business queries, the quick API for small one-off calls, and `MetadataResolver` for Gravitino/JDBC/HiveServer2 metadata.

## Install and choose a connector

See [Install an SDK](quickstart.md#install-an-sdk) to install the package. To set up a local source checkout with uv:

```bash
cd python

uv sync
uv sync --extra postgres --extra hive
```

Python 3.12 or later is required; PostgreSQL and Hive drivers are optional extras.

| Engine | Connector | Queries | Generic table creation and batch writes |
| --- | --- | --- | --- |
| Doris | `DorisConnector` | Yes | Yes |
| ClickHouse | `ClickHouseConnector` | Yes | Yes; rollback is not guaranteed |
| MySQL | `MysqlConnector` | Yes | Yes |
| PostgreSQL | `PostgresConnector` | Yes | Yes |
| Hive | `HiveConnector` | Yes | Unsupported |

## Connect and query

```python
import os

from unified_query.connectors.mysql import MysqlConnector
from unified_query.core.config import MySQLConfig

config = MySQLConfig(
    host="mysql.example.internal",
    port=3306,
    username="app_reader",
    password=os.environ["MYSQL_PASSWORD"],
    database="application",
)

connector = MysqlConnector(config)
rows, columns, duration_ms = connector.execute_query(
    "SELECT id, name FROM users WHERE status = %s",
    params=("active",),
)
```

Configurations can also be loaded from `.env`. Ordinary methods borrow and return connections internally, but `with connector` does not close pools or streaming iterators. Close pools at application shutdown and keep real endpoints, credentials, and certificate material out of the repository.

Fetch all rows:

```python
rows, columns, duration_ms = connector.execute_query(
    "SELECT id, name FROM users WHERE created_at >= %s",
    params=(start_time,),
)
```

Fetch one row or a page:

```python
row = connector.query_first("SELECT id FROM users ORDER BY id")
rows, columns, duration_ms = connector.query_page(
    "SELECT id, name FROM users ORDER BY id",
    offset=100,
    limit=50,
)
```

For large results, close the iterator:

```python
iterator = connector.query_iterator(
    "SELECT id, payload FROM events",
    fetch_size=1000,
)
try:
    for row in iterator:
        process(row)
finally:
    iterator.close()
```

`query_consume(..., consume_row=process)` is an alternative. Python PostgreSQL uses a regular DB-API cursor, not a server-side cursor; its iterator still holds a connection.

## Create tables and write batches

```python
connector.create_table(
    "application",
    "users",
    [
        {"name": "id", "type": "BIGINT", "comment": "identifier"},
        {"name": "name", "type": "VARCHAR(128)", "comment": "display name"},
    ],
    order_by="id",
)
```

```python
inserted, duration_ms = connector.insert_batch(
    "application",
    "users",
    ["id", "name"],
    iter([(1, "Alice"), (2, "Bob")]),
    batch_size=1000,
    parallelism=4,
)
```

The table must exist before insertion. ID and RoaringBitmap helpers return `(inserted, duration_ms)`:

```python
inserted, duration_ms = connector.insert_ids_batch(
    "application",
    "active_user_ids",
    ids,
    batch_size=1000,
    parallelism=4,
)

inserted, duration_ms = connector.insert_roaring_bitmap(
    "application",
    "active_user_ids",
    bitmap,
    batch_size=10000,
    parallelism=4,
)
```

Python's bitmap batch size defaults to 10000, while Scala's defaults to 1000. Hive rejects batch writes.

## Quick API

```python
from unified_query import close_global_pools, quick_query

try:
    rows = quick_query(
        connection_string,
        "SELECT id FROM users WHERE status = %(status)s",
        params={"status": "active"},
    )
finally:
    close_global_pools()
```

Quick queries return tuples rather than named rows. Do not log connection strings, which may contain credentials. Long-running applications should prefer configuration objects and connectors.

## Hive

```python
from unified_query.connectors.hive import HiveConnector
from unified_query.core.config import HiveConfig

hive = HiveConfig(
    host="hiveserver2.example.internal",
    username="hive_reader",
    password=os.environ["HIVE_PASSWORD"],
    auth_mechanism="PLAIN",
    use_ssl=True,
    ca_cert="/path/to/ca.pem",
)

connector = HiveConnector(hive)
rows, columns, duration_ms = connector.execute_query("SELECT * FROM sample LIMIT 10")
```

The server can validate PLAIN with LDAP/CUSTOM/PAM/NONE; NOSASL requires a server without SASL. Authentication failures do not downgrade. Use TLS for production password authentication.

## Metadata resolver

Business SQL goes directly to the target engine. The factory constructs metadata connectors and owns their pools:

```python
from unified_query.metadata import ResolverConfig
from unified_query.metadata_factory import new_resolver

resolver_config = ResolverConfig.from_env()  # UQ_METADATA_CONFIG
resolver = new_resolver(resolver_config)

try:
    catalogs = resolver.list_catalogs()
    schemas = resolver.list_schemas("sales")
    business_schemas = resolver.list_schemas("sales", include_system_schemas=False)
    result = resolver.list_tables("sales", "application")
    database_privileges = resolver.list_database_privileges("sales")
    for table in result.data:
        print(table.name)
finally:
    resolver.close()
```

Modes are `GRAVITINO_ONLY`, `DIRECT_ONLY`, and `GRAVITINO_THEN_DIRECT`. The last requires both configurations; missing fields fail rather than downgrade. One direct resolver binds one logical catalog, defaulting to the canonical engine name. MySQL/Doris list identity-visible databases; system schemas are included by default and filtered with `False`. Hive direct uses HiveServer2 only. See the [compatibility matrix](compatibility-matrix.md) for fallback boundaries.

Database privileges use a shared model: ClickHouse direct returns determinable rights; Gravitino and unsupported sources use `None`. Distributed-table creation also requires cluster, TABLE ENGINE, and global REMOTE rights; uncertain values remain unknown. `CatalogPrivilegeClient`/`PrivilegeCatalogService` cache permissions for the current identity. Hive direct reports `JDBC`, does not connect to the metastore database, and returns `UNAVAILABLE` for partitions and unknown database privileges.

## Events and shutdown

```python
from unified_query.core.connection_pools import get_global_pools

pools = get_global_pools()
pools.add_listener(listener)
pools.start_leak_detection(interval=10, threshold=300)

try:
    ...
finally:
    pools.stop_leak_detection()
    pools.close_all_pools()
```

Listener errors do not affect query results. Leak detection warns but does not forcibly close connections. Establish an explicit shutdown path.

| Category | Methods |
| --- | --- |
| Query | `execute_query`, `query_first`, `query_page`, `query_iterator`, `query_consume` |
| Analysis/update | `explain_query`, `execute_update` |
| Tables | `table_exists`, `describe_table`, `create_table` |
| Writes | `insert_batch`, `insert_ids_batch`, `insert_roaring_bitmap` |
| Quick | `quick_query`, `quick_command`, `close_global_pools` |
| Metadata | `list_schemas`, `list_tables`, `load_table`, `list_columns`, `list_partitions` |

See the [Python API](api/python-api.md) and [connection-pool guide](guides/connection-pool.md).
