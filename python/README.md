# Unified Query Python SDK

The SDK provides unified queries for Doris, ClickHouse, MySQL, PostgreSQL, and HiveServer2, plus read-only Gravitino, JDBC, and HiveServer2 metadata resolution.

## Install and configure

To install a published PyPI version, run `pip install unified-query-api`.

Python 3.12 or later and uv are required:

```bash
cd python

# Base dependencies: Doris, ClickHouse, MySQL
uv sync

# Add PostgreSQL, Hive, and development tools as needed
uv sync --extra postgres --extra hive --extra dev
```

The `postgres` extra provides `psycopg`; `hive` provides `impyla`. Dependency ranges are defined by `pyproject.toml` and `uv.lock`.

Pydantic Settings loads configuration from environment variables, `.env`, or constructor arguments. Do not commit real credentials:

```dotenv
CLICKHOUSE_HOST=clickhouse.example.internal
CLICKHOUSE_PORT=8123
CLICKHOUSE_USERNAME=app_reader
CLICKHOUSE_PASSWORD=
CLICKHOUSE_DATABASE=default
CLICKHOUSE_PROTOCOL=http

DORIS_HOST=doris.example.internal
DORIS_PORT=9030
DORIS_USERNAME=app_reader
DORIS_PASSWORD=
DORIS_DATABASE=application

MYSQL_HOST=mysql.example.internal
MYSQL_PORT=3306
MYSQL_USERNAME=app_reader
MYSQL_PASSWORD=
MYSQL_DATABASE=application
MYSQL_SSL_MODE=PREFERRED

POSTGRESQL_HOST=postgresql.example.internal
POSTGRESQL_PORT=5432
POSTGRESQL_USERNAME=app_reader
POSTGRESQL_PASSWORD=
POSTGRESQL_DATABASE=application
POSTGRESQL_SCHEMA=public
POSTGRESQL_SSL_MODE=disable

HIVE_HOST=hiveserver2.example.internal
HIVE_PORT=10000
HIVE_USERNAME=hive_reader
HIVE_PASSWORD=
HIVE_DATABASE=default
HIVE_AUTH_MECHANISM=PLAIN
HIVE_TRANSPORT_MODE=binary
HIVE_USE_SSL=true
HIVE_CA_CERT=/path/to/ca.pem
```

Hive accepts PLAIN or NOSASL. The server decides whether PLAIN uses LDAP, CUSTOM, PAM, or NONE; authentication failure does not downgrade. Enable TLS and verify certificates for password authentication. ClickHouse supports `http`/`clickhouse`, `native`/`tcp`, and `mysql`, typically on ports 8123, 9000, and 9004 respectively.

## Connectors and query API

```python
import os

from unified_query_api.connectors.mysql import MysqlConnector
from unified_query_api.core.config import MySQLConfig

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

| Engine | Connector | Configuration |
| --- | --- | --- |
| Doris | `DorisConnector` | `DorisConfig` |
| ClickHouse | `ClickHouseConnector` | `ClickHouseConfig` |
| MySQL | `MysqlConnector` | `MySQLConfig` |
| PostgreSQL | `PostgresConnector` | `PostgreSQLConfig` |
| Hive | `HiveConnector` | `HiveConfig` |

| Method | Result |
| --- | --- |
| `execute_query`, `query_page` | `(rows, columns, duration_ms)` |
| `query_first` | `dict` or `None` |
| `query_iterator` | Closeable row iterator |
| `query_consume` | `None` |
| `explain_query` | Plan string |
| `estimate_query` | `QueryResourceEstimate` for ClickHouse/Doris |
| `execute_update` | `(affected, duration_ms)` |
| `table_exists`, `describe_table` | Existence or schema |

Hive rejects generic `create_table`, `insert_batch`, `insert_ids_batch`, and `insert_roaring_bitmap`. Python bitmap insertion defaults to batch size 10000 and parallelism 1, unlike Scala's defaults. Ordinary methods borrow and return connections. `with connector` does not close the pool or streaming iterators; exhaust or close iterators and close global or owned pools at shutdown.

## Quick API and events

```python
import os
from urllib.parse import quote

from unified_query_api import close_global_pools, quick_query

password = quote(os.environ["MYSQL_PASSWORD"], safe="")
url = f"mysql://app_reader:{password}@mysql.example.internal:3306/application"

try:
    rows = quick_query(
        url,
        "SELECT id FROM users WHERE status = %(status)s",
        params={"status": "active"},
    )
finally:
    close_global_pools()
```

`quick_query` returns tuples and reuses global pools. Supported schemes are `clickhouse`, `doris`, `mysql`, `postgresql`/`postgres`, and `hive`. Connection strings may contain credentials; do not log them. Long-running services should prefer configuration objects and connectors.

Connectors and global `ConnectionPools` can register query-event listeners for before/after events, query identity, engine, target, SQL hash/preview, timing, success, and row count. Listener exceptions are logged but do not change query results:

```python
from unified_query_api.core.connection_pools import get_global_pools

pools = get_global_pools()
pools.add_listener(listener)
pools.start_leak_detection(interval=10, threshold=300)

try:
    # execute work
    ...
finally:
    pools.stop_leak_detection()
```

Intervals and thresholds are seconds. Leak detection warns about long-held connections and does not forcibly close them.

## Metadata resolver

The factory selects connectors, owns pools, and closes them with the resolver:

```python
import os

from unified_query_api.metadata import (
    DirectMetadataConfig,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    ResolverConfig,
)
from unified_query_api.metadata_factory import new_resolver

config = ResolverConfig(
    mode=FallbackStrategy.GRAVITINO_THEN_DIRECT,
    direct=DirectMetadataConfig(
        catalog="sales",
        engine="mysql",
        host="mysql.example.internal",
        port=3306,
        username=os.environ["MYSQL_USERNAME"],
        password=os.environ["MYSQL_PASSWORD"],
        database="sales",
    ),
    gravitino=GravitinoMetadataConfig(
        connection=GravitinoConnection(
            host="gravitino.example.internal",
            port=8090,
            username=os.environ["GRAVITINO_USERNAME"],
            password=os.environ["GRAVITINO_PASSWORD"],
        ),
        metalake="production",
    ),
)

resolver = new_resolver(config)
try:
    catalogs = resolver.list_catalogs()
    schemas = resolver.list_schemas("sales")  # Includes system schemas by default
    business_schemas = resolver.list_schemas("sales", include_system_schemas=False)
    tables = resolver.list_tables("sales", "orders")
finally:
    resolver.close()
```

Configuration can also come from a mapping or `UQ_METADATA_CONFIG` JSON:

```json
{
  "metadata": {
    "mode": "GRAVITINO_THEN_DIRECT",
    "direct": {
      "catalog": "sales",
      "engine": "mysql",
      "host": "mysql.example.internal",
      "port": 3306,
      "username": "reader",
      "password": "${MYSQL_PASSWORD}",
      "database": "sales"
    },
    "gravitino": {
      "connection": {
        "host": "gravitino.example.internal",
        "port": 8090,
        "username": "metadata-user",
        "password": "${GRAVITINO_PASSWORD}"
      },
      "metalake": "production"
    }
  }
}
```

`${...}` is illustrative and is not expanded by `ResolverConfig.from_mapping`. Inject credentials through a protected system. `ResolverConfig.from_env()` reads `UQ_METADATA_CONFIG` by default, and configuration `repr` hides passwords.

`DIRECT_ONLY` requires direct configuration, `GRAVITINO_ONLY` requires a Gravitino connection and metalake, and `GRAVITINO_THEN_DIRECT` requires both; missing fields fail with `INVALID_CONFIG` before connections are created. A direct resolver binds one logical catalog, defaulting to the canonical engine name.

MySQL/Doris enumerate databases visible to the identity; the configured database is the initial connection target. `list_schemas` includes visible system schemas by default and filters them with `False`. Hive direct uses HiveServer2 only. See the [compatibility matrix](https://github.com/jiangxt2/unified-query/blob/master/docs/compatibility-matrix.md) for fallback and fail-closed rules.

`list_database_privileges` is a provider and resolver API. Direct ClickHouse returns determinable fields as booleans; unavailable native rights remain `None`. Distributed capability also depends on cluster visibility, TABLE ENGINE, and global REMOTE permissions. Hive direct uses structured `GetSchemas`/`GetTables`/`GetColumns`, reports `JDBC` with `metadataTransport=hiveserver2`, returns unknown database rights, and reports `UNAVAILABLE` for partitions.

## Development

```bash
cd python
uv sync --extra dev --extra postgres --extra hive

uv run --extra dev ruff check .
uv run --extra dev pytest -q tests/unit
```

See the [Python API](https://github.com/jiangxt2/unified-query/blob/master/docs/api/python-api.md), [user guide](https://github.com/jiangxt2/unified-query/blob/master/docs/python-user-guide.md), [test guide](https://github.com/jiangxt2/unified-query/blob/master/docs/python-tests-guide.md), [connection pools](https://github.com/jiangxt2/unified-query/blob/master/docs/guides/connection-pool.md), and [compatibility matrix](https://github.com/jiangxt2/unified-query/blob/master/docs/compatibility-matrix.md). Commands are entry points, not evidence of a test run for a particular checkout.
