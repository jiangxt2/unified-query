# Unified Query compatibility

## Runtime requirements

| SDK | Runtime |
| --- | --- |
| JVM | JDK 11, Scala 2.13.12 |
| Python | Python 3.12 or later |
| Go | Go 1.21 or later |

## Validated services

| Service | Tested versions |
| --- | --- |
| Doris | 3.0.6.2, 4.0.6 |
| ClickHouse | 23.3.22.3, 24.8.14.39, 26.8.1.2041 |
| MySQL | 8.4.10 |
| PostgreSQL | 16.14 |
| HiveServer2 | 4.2.0 |
| Gravitino | 1.3.1 |

## Operation limits

| Capability | JVM and Python | Go |
| --- | --- | --- |
| Business SQL and writes | Supported with engine-specific limits | Metadata only |
| Batch writes | Doris, ClickHouse, MySQL, PostgreSQL | Not provided |
| Plan-level estimates | Doris and ClickHouse 25.3.2.39 | Not provided |
| Metadata | Gravitino or direct database connections | Gravitino or direct database connections |
| Kyuubi | Spark application and SQL submission | Not provided |

- HiveServer2 supports queries and HiveQL updates. Generic typed table creation and batch writes are unavailable.
- ClickHouse does not guarantee rollback for batch writes.
- Hive JDBC must be supplied separately for JVM applications. Python PostgreSQL and Hive drivers use the `postgres` and `hive` extras.
- SQL estimates describe a plan. They are not measured execution metrics.

## Metadata and authentication

- `GRAVITINO_THEN_DIRECT` requires both configurations and falls back only for eligible network, timeout, unavailable, and overloaded errors. Authentication and permission failures remain visible.
- Gravitino supports partition listing when the catalog provides it. Direct metadata returns `UNAVAILABLE` for partitions.
- HiveServer2 supports PLAIN and NOSASL. The server determines how PLAIN authenticates. Authentication failures do not trigger automatic downgrade.
- Some database privileges cannot be determined and remain unknown. ClickHouse 23.3 falls back to `system.columns` when `SHOW FULL COLUMNS` is unsupported.

See the Java, Python, and Go API pages for engine-specific configuration, metadata, and error details.
