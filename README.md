<img src="docs/_static/unified-query-icon.png" alt="" width="64" height="64">

# Unified Query

Unified Query provides database operations for Doris, ClickHouse, MySQL, PostgreSQL, and HiveServer2. It includes Scala/Java and Python clients, plus a Go SDK for read-only metadata.

## Capabilities

| Capability | Scala/Java | Python | Go |
| --- | --- | --- | --- |
| Business queries | All five engines | All five engines | Not provided |
| DDL and DML | Engine-dependent | Connector-dependent | Not provided |
| Streaming and pagination | Supported | Supported | Not provided |
| Batch writes | Doris, ClickHouse, MySQL, PostgreSQL | Doris, ClickHouse, MySQL, PostgreSQL | Not provided |
| Gravitino and direct metadata | Supported | Supported | Supported |
| SQL resource estimates | Doris and ClickHouse | Doris and ClickHouse | Not provided |

Resource estimates describe plans and pruning, not actual rows, bytes, or elapsed time. Hive supports queries, pagination, `EXPLAIN`, table inspection, and HiveQL updates; generic typed table creation and batch writes reject Hive. `INSERT INTO ... SELECT` is supported within an engine, not across engines. ClickHouse does not provide transaction semantics through this library. See the [compatibility matrix](docs/compatibility-matrix.md) for version-specific behavior.

## Requirements

- Scala 2.13.12 and Maven, targeting Java 11.
- Python 3.12 or later, managed with uv.
- Go 1.21 or later.
- Integration service versions are pinned in `it-versions.json`.

Dependency versions are defined in `pom.xml`, `python/pyproject.toml`, and `go/go.mod`.

## Scala

Add the Unified Query dependency to your Maven project.

```xml
<dependency>
  <groupId>io.github.jiangxt2</groupId>
  <artifactId>unified-query</artifactId>
  <version>2.1.0</version>
</dependency>
```

Register the engine before running queries.

```scala
import com.portofino.unifiedquery.config.MySQLConfig
import com.portofino.unifiedquery.connector.MySQLEngine
import com.portofino.unifiedquery.utils.EngineUtils

import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

EngineUtils.register(
  MySQLEngine,
  MySQLConfig(
    host = "mysql.example.internal",
    port = "3306",
    username = "app_reader",
    password = sys.env("MYSQL_PASSWORD"),
    database = "application"
  )
)

val rows = Await.result(
  EngineUtils.queryAsync(
    MySQLEngine,
    "SELECT id, name FROM users WHERE status = ?",
    Seq("active")
  ),
  30.seconds
)

EngineUtils.closeAllPools()
```

A `queryIterator` holds its connection until exhausted or explicitly closed. See the [Scala quickstart](docs/quickstart.md#scala) and [Scala API](docs/api/scala-api.md).

## Java

The synchronous `EngineUtilsJava` facade provides `register`, `query`, `insert`, and `execute`:

```java
import com.portofino.unifiedquery.config.DorisConfig;
import com.portofino.unifiedquery.connector.DorisEngine$;
import com.portofino.unifiedquery.utils.EngineUtilsJava;

DorisConfig config = new DorisConfig(
    "doris.example.internal", "9030", "app_reader",
    System.getenv("DORIS_PASSWORD"), "application");

EngineUtilsJava.register(DorisEngine$.MODULE$, config);
String json = EngineUtilsJava.query(
    DorisEngine$.MODULE$,
    "SELECT id, name FROM users LIMIT 10");
```

See the [Java API](docs/api/java-api.md) for streaming, pagination, and metadata resolver interoperability.

## Python

```bash
cd python
uv sync --extra dev --extra postgres --extra hive
```

```python
import os

from unified_query.connectors.mysql import MysqlConnector
from unified_query.core.config import MySQLConfig
from unified_query.core.connection_pools import ConnectionPools

config = MySQLConfig(
    host="mysql.example.internal",
    username="app_reader",
    password=os.environ["MYSQL_PASSWORD"],
    database="application",
)

with ConnectionPools() as pools:
    connector = MysqlConnector(config, pool_manager=pools)
    rows, columns, duration_ms = connector.execute_query(
        "SELECT id, name FROM users WHERE status = %s",
        params=("active",),
    )
```

The `postgres` and `hive` extras supply the optional PostgreSQL and HiveServer2 dependencies. See the [Python README](python/README.md) and [Python API](docs/api/python-api.md).

## Go

The Go module is `github.com/jiangxt2/unified-query/go/v2`. It provides metadata APIs, not business SQL:

```go
client := unifiedquery.NewGravitinoClient(unifiedquery.GravitinoConfig{
	URI:         "https://gravitino.example.internal",
	HTTPTimeout: 30 * time.Second,
	Username:    os.Getenv("GRAVITINO_USERNAME"),
	Password:    os.Getenv("GRAVITINO_PASSWORD"),
})

catalogs, err := client.ListCatalogs(context.Background(), "production")
```

The module can be installed through that path after a Go release is published. See the [Go README](go/README.md) and [Go API](docs/api/go-api.md).

## Kyuubi

Scala and Python provide Batch REST clients; Java provides a synchronous wrapper. The caller supplies the Spark application resource, class, configuration, and arguments. Unified Query does not run Spark or manage the Kyuubi cluster.

Scala/Java and Python also expose a Spark SQL Session API. The default wait window is 300 seconds and can be overridden per call; a timeout returns an operation handle that can be queried later. See the [Kyuubi guide](docs/guides/kyuubi-submission.md) for lifecycle, timeout, and result semantics.

## Metadata resolution

All three SDKs expose structured resolver configuration and the `GRAVITINO_ONLY`, `DIRECT_ONLY`, and `GRAVITINO_THEN_DIRECT` modes. Missing required configuration fails with `INVALID_CONFIG`. Direct configuration belongs to one logical catalog; absent an explicit catalog, the canonical engine name is used. The SDK chooses drivers, constructs connections, and manages resolver resources.

The hierarchy is `ListCatalogs` → `ListSchemas` → `ListTables` → table and column details. System schemas visible to the current identity are included by default; pass `false` to filter them. MySQL and Doris enumerate all databases visible to the identity; the configured database is only the initial connection target. Hive direct metadata uses HiveServer2.

Fallback is restricted to the error classes documented in the [compatibility matrix](docs/compatibility-matrix.md). Credentials and targets are not inferred from Gravitino catalog properties. `MetadataResult` records the source, fallback status, and sanitized fallback reason. The resolver does not provide caching, stale data, circuit breaking, or business-data proxying.

Database-level permissions are tri-state: unknown is `null`, not `false`. ClickHouse 23.3 lacks `CHECK GRANT` and retains unknown privileges; its direct metadata path falls back to `system.columns` when `SHOW FULL COLUMNS` is unsupported. Distributed-table capability also depends on cluster visibility and the applicable engine and remote privileges. Gravitino supports partition listing; direct metadata returns `UNAVAILABLE` and is not used as a partition fallback. Type mapping, size limits, and version-specific details are in the [compatibility matrix](docs/compatibility-matrix.md).

## Build and test

```bash
# JVM
mvn clean compile
mvn test
mvn test -Pintegration
mvn -Phive,hive-integration test

# Python
cd python
uv run --extra dev ruff check .
uv run --extra dev pytest -q tests/unit

# Go
cd ../go
go test ./...
```

These commands describe test entry points, not results for a particular checkout. Container-backed suites use the versions in `it-versions.json`. See the [Python test guide](docs/python-tests-guide.md) and [Go README](go/README.md) for integration tests.

## Continuous integration

Pull requests, pushes to `main` or `master`, and manual runs start language checks, database integration tests, and the ClickHouse metadata compatibility matrix.

- JDK 11 runs unit and database tests; JDK 17 runs a compatibility compile. Python 3.12 and 3.13 run unit tests. Go 1.21 runs unit tests; Go 1.27 runs a compatibility compile. Support depends on actual CI results.
- Database jobs separate JVM, HiveServer2, Python, Go Gravitino, and Go SQL/HiveServer2. The `ClickHouse metadata / required` job checks that all three compatibility versions from `it-versions.json` passed.
- Container-test diagnostics are retained as workflow artifacts on failure.

Lakehouse CI starts isolated Gravitino and PostgreSQL containers, creates Lance and Iceberg tables, and runs the Python, JVM, and Go metadata contracts. It does not require repository secrets.

Language CI runs the JVM and Python Kyuubi unit tests. Run the real Kyuubi/Spark integration tests manually as described in the [Kyuubi guide](docs/guides/kyuubi-submission.md). Legacy quick-query and `tests/gravitino` entries require caller-provided environments.

## Documentation

- [Documentation home](docs/index.md), [quickstart](docs/quickstart.md), and [key concepts](docs/concepts.md)
- [Scala API](docs/api/scala-api.md) and [user guide](docs/scala-user-guide.md)
- [Java API](docs/api/java-api.md)
- [Python API](docs/api/python-api.md) and [user guide](docs/python-user-guide.md)
- [Go API](docs/api/go-api.md)
- [Connection pools](docs/guides/connection-pool.md), [RoaringBitmap](docs/guides/roaringbitmap.md), and [compatibility](docs/compatibility-matrix.md)
- [Python tests](docs/python-tests-guide.md)

## License and security

Licensed under [Apache License 2.0](LICENSE). Bind SQL values as parameters and validate identifiers with the existing helpers. Supply passwords, tokens, access keys, and certificate passwords through environment variables or protected configuration. Do not expose credentials or complete connection strings in logs, exceptions, examples, or catalog properties. Use properly configured TLS for password authentication in production and do not downgrade after authentication failure.
