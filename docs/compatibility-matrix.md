# Unified Query compatibility

## Runtime requirements

| SDK | Runtime |
| --- | --- |
| JVM | JDK 11, Scala 2.13.12 |
| Python | Python 3.12 or later |
| Go | Go 1.21 or later |

## Validated services

| Service | Tested version | Validated scope |
| --- | --- | --- |
| Doris | 3.0.6.2, 4.0.6 | JVM/Python queries, writes, estimates, and three-language metadata |
| ClickHouse | 23.3.22.3 | Default integration baseline and direct metadata |
| ClickHouse | 24.8.14.39, 26.8.1.2041 | Direct metadata across the three SDKs |
| ClickHouse | 25.3.2.39 | JVM/Python plan-level resource estimates |
| MySQL | 8.4.10 | JVM/Python queries and three-language metadata |
| PostgreSQL | 16.14 | JVM/Python queries and three-language metadata |
| HiveServer2 | 4.2.0 | JVM/Python queries and three-language metadata |
| Gravitino | 1.3.1 | Metadata, fallback, and Lakehouse integration |

The development branch also has integration suites for native catalogs and FE connection failover on both Doris versions. These features require a development SDK built from source.

## Operation limits

| Capability | JVM and Python | Go |
| --- | --- | --- |
| Business SQL and writes | Supported with engine-specific limits | Metadata only |
| Batch writes | Doris, ClickHouse, MySQL, PostgreSQL | Not provided |
| Plan-level estimates | Doris and ClickHouse | Not provided |
| Metadata | Gravitino or direct database connections | Gravitino or direct database connections |
| Kyuubi | Spark application and SQL submission | Not provided |

- HiveServer2 supports queries and HiveQL updates. Generic typed table creation and batch writes are unavailable.
- ClickHouse does not guarantee rollback for batch writes.
- Hive JDBC must be supplied separately for JVM applications. Python PostgreSQL and Hive drivers use the `postgres` and `hive` extras.
- SQL estimates describe a plan. They are not measured execution metrics.

## Metadata and authentication

- `GRAVITINO_THEN_DIRECT` requires both configurations and falls back only for eligible network, timeout, unavailable, and overloaded errors. Authentication and permission failures remain visible.
- Gravitino clients can list sorted visible catalog names in one request on 1.3.1. Load a selected catalog separately for its type and provider. The resolver's full catalog list returns these fields for every visible catalog.
- Gravitino supports partition listing when the catalog provides it. Direct metadata returns `UNAVAILABLE` for partitions.
- HiveServer2 supports PLAIN and NOSASL. The server determines how PLAIN authenticates. Authentication failures do not trigger automatic downgrade.
- Some database privileges cannot be determined and remain unknown. ClickHouse 23.3 falls back to `system.columns` when `SHOW FULL COLUMNS` is unsupported.

## Native Doris catalogs

The Doris-specific methods require a `DIRECT_ONLY` Doris resolver. They list visible native catalogs, databases, tables, and views. The common catalog methods still use the configured logical catalog.

- Exact table lookup preserves case and underscores, and sorts matches by database. An optional database scopes the lookup to one `SHOW TABLES` query. Without it, the resolver first lists databases and may query each visible database.
- A zero limit returns all visible matches. A positive limit reports truncation when another match is found. An empty result is successful when Doris reports no visible match. Server errors and timeouts remain visible to callers.

## Doris FE connection failover

JVM and Python connectors, and direct Doris metadata in all three SDKs, accept an ordered, comma-separated list of FE addresses in the existing `host` field. An address without a port uses the configured `port`. Use brackets for an IPv6 address with an explicit port.

```yaml
doris:
  host: "fe-a.example.internal,fe-b.example.internal:9031"
  port: 9030
  database: analytics
```

- SDK-managed pools try the next FE only after a communication failure while opening a physical connection. Permission, authentication, and missing-database errors surface immediately. The 10-second driver connection timeout applies per address, and Go also honors the connection context.
- Failures after SQL execution starts surface to the caller. The SDK does not replay SQL or migrate session state or transactions. JVM callers using `DorisConfig.jdbcUrl` directly follow [Connector/J failover behavior](https://github.com/mysql/mysql-connector-j/blob/8.4.0/src/main/user-impl/java/com/mysql/cj/jdbc/ha/FailoverConnectionProxy.java).

See the Java, Python, and Go API pages for engine-specific configuration, metadata, and error details.
