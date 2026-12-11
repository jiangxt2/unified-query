# Connection pools

Use the SDK pool manager, return borrowed connections on every path, and exhaust or close streaming iterators. Register configuration at startup and close pools at shutdown. Statistics, preloading, and leak detection are diagnostic tools, not availability guarantees.

## Doris FE connection failover

Doris `host` accepts an ordered, comma-separated list of Frontend (FE) addresses in Scala/Java, Python, and Go direct metadata configuration:

```yaml
doris:
  host: "fe-a.example.internal,fe-b.example.internal,fe-c.example.internal:9031"
  port: 9030
  database: analytics
```

Each address uses the configured `port` unless it includes its own port. Bracket IPv6 addresses when supplying a port, for example `[2001:db8::1]:9030`; a bare IPv6 address uses the configured port. Whitespace around addresses is ignored. Empty addresses, invalid ports, URLs, and embedded credentials are rejected. All addresses share the configured credentials and initial database.

For connections obtained through SDK-managed pools and metadata factories, FE selection happens only when opening a physical connection. The SDK tries addresses in order and proceeds to the next address only after a communication failure. Authentication, authorization, and missing-database errors are returned immediately. Each new connection starts from the first address. Multiple addresses use a 10-second driver connection timeout per address; this is not an overall request or handshake deadline. Go also honors the connection context's cancellation and deadline. Existing plain single-host configurations retain their connection behavior.

For these SDK-managed connections, failures after SQL execution starts are returned to the caller. The SDK does not replay failed SQL or migrate transactions or session state between FEs. Pool replacement creates a new session. Go retains `database/sql`'s existing safe handling of connections reported unusable before execution.

On the JVM, passing `DorisConfig.jdbcUrl` directly to `DriverManager` or a caller-managed pool follows [Connector/J's native multi-host behavior](https://github.com/mysql/mysql-connector-j/blob/8.4.0/src/main/user-impl/java/com/mysql/cj/jdbc/ha/FailoverConnectionProxy.java). Connector/J 8.4.0 may try another FE if the initial connection to the first FE raises `SQLException`, and may switch the underlying connection after a communication error on an established connection while synchronizing selected session settings. The driver's error and session semantics apply to these connections; a connection switch does not imply automatic replay of the failed SQL.

## JVM

Scala/Java use HikariCP and the shared `ConnectionPools` owned by `EngineUtils`:

```scala
EngineUtils.register(MySQLEngine, mysqlConfig)
EngineUtils.register(PostgreSQLEngine, postgresqlConfig)

EngineUtils.preloadPools(Seq(
  MySQLEngine -> mysqlConfig,
  PostgreSQLEngine -> postgresqlConfig
))
```

| Method | Purpose |
| --- | --- |
| `register` / `registerEngine` | Register or replace engine configuration |
| `getSharedPools` | Access the shared manager |
| `preloadPools` | Initialize specified pools |
| `getPoolStats` / `getAllPoolStats` | Read statistics |
| `getActiveEngines` / `hasPool` | Inspect registration |
| `evictIdleConnections` | Evict idle connections for an engine |
| `closePool` / `closeAllPools` | Close one or all pools |
| `registerShutdownHook` | Register an idempotent shutdown hook |

Resolvers may reuse the shared physical configuration. Do not re-register the same engine key to another target while a resolver is active.

```scala
val rows = EngineUtils.queryIterator(
  PostgreSQLEngine,
  "SELECT id, payload FROM events",
  fetchSize = 1000
)

try rows.foreach(process)
finally rows.close()
```

An iterator returns its connection only after exhaustion or close. PostgreSQL server-side cursors hold a transaction snapshot during iteration. `queryConsumeAsync` closes resources after the callback succeeds or fails.

Hikari defaults are in `src/main/resources/hikari.properties`. `EngineConfig` supports read-only mode, initialization SQL, timeouts, and datasource properties. Sensitive datasource properties, including Hive truststore passwords, must not enter JDBC URLs or logs. Hive standalone JDBC is excluded from the core fat JAR.

## Python

Python uses engine/protocol-specific pools. Connectors default to global `ConnectionPools`, or accept an owned manager:

```python
from unified_query.core.connection_pools import ConnectionPools

with ConnectionPools() as pools:
    connector = MysqlConnector(mysql_config, pool_manager=pools)
    rows, columns, duration_ms = connector.execute_query("SELECT 1")
```

The outer `ConnectionPools` context closes the manager. `BaseConnector.__exit__` does not close pools or streaming iterators, so `with connector` is not a resource shutdown boundary. Ordinary operations borrow and return connections internally. For direct borrowing:

```python
connection = pools.get_connection(engine_type, config)
try:
    ...
finally:
    pools.return_connection(engine_type, connection)
```

Do not treat a raw connection's `close()` as a generic pool return; ownership varies by protocol.

Before reusing a Python Doris connection, the pool resets session variables set through SQL and restores the catalog and database selected when the connection was opened. The pool uses this path for recognized Apache Doris builds in the 4.0 series starting at 4.0.7 and the 4.1 series starting at 4.1.2. For older or unrecognized builds, or if cleanup fails, the pool closes the connection and releases its slot.

Doris can retain the last database selected in each catalog across a reset. Specify both the catalog and database explicitly when switching catalogs. Callers who change connection settings through the raw Connector/Python API must call `DorisConnector.discard_connection(connection)`. Connector/Python can reapply driver-side settings such as `connection.time_zone` after reset. Use the same method if the raw connection's state is uncertain.

Pool keys include engine, host, port, and database, with protocol, schema, authentication, or username where applicable. Different identities at the same address do not intentionally share a pool.

```python
stats = pools.get_pool_stats(
    EngineType.POSTGRESQL,
    host="postgresql.example.internal",
    port=5432,
    database="application",
)
all_stats = pools.get_all_pool_stats()
```

Without endpoint fields, `get_pool_stats` returns the first matching engine pool for compatibility. Pass host, port, and database for precise diagnostics.

```python
pools.add_listener(listener)
pools.start_leak_detection(interval=10, threshold=300)

try:
    ...
finally:
    pools.stop_leak_detection()
```

Leak detection checks every `interval` seconds and logs borrows older than `threshold`; it does not reclaim application connections. Starting twice has no effect. Listener failures are logged without propagating.

## Shutdown

JVM:

```scala
EngineUtils.closeAllPools()
```

Python:

```python
from unified_query import close_global_pools

close_global_pools()
```

Explicitly created Python managers use `close_all_pools()` or a context manager. Do not reuse a closed manager; create a new one for a new lifecycle.

## Troubleshooting and validation

For pool exhaustion, check unclosed iterators, slow callbacks holding connections, and excess pool keys before tuning pool size. For initialization failures, check engine, protocol, endpoint, driver, TLS, and authentication without logging credentials or complete URLs. Hive authentication never downgrades from PLAIN to NOSASL. For long-held connections, inspect Python leak events or Hikari statistics and iterator cleanup; do not mask lifecycle problems by forcibly closing connections.

```bash
# JVM pool suite
mvn test -Dsuites=com.portofino.unifiedquery.connector.ConnectionPoolSuite

# Python pool unit tests
cd python
uv run --extra dev pytest -q \
  tests/unit/test_connection_pools_concurrency.py \
  tests/unit/test_connection_pools_key.py \
  tests/unit/test_leak_detection.py
```

Real pool behavior requires integration infrastructure. Documentation-only edits do not require rerunning container suites. See the [Scala API](../api/scala-api.md), [Python API](../api/python-api.md), and [compatibility matrix](../compatibility-matrix.md).
