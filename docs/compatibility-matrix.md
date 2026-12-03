# Unified Query compatibility

## Scope and toolchains

This document describes the real-environment validation boundary. Do not infer support for untested versions, authentication modes, or distributions from driver theory or unit tests.

| Component | Baseline |
| --- | --- |
| JVM | OpenJDK 11; Java 11 bytecode |
| Scala | 2.13.12 |
| Python | 3.12 |
| Go | 1.21 as declared by `go.mod` |

Set `JAVA_HOME` explicitly for Maven validation. The system default Java does not establish which JDKs are installed.

## Service versions

| Service | Version | Validated scope |
| --- | --- | --- |
| Doris | 3.0.6.2 | Default integration baseline for JVM/Python queries, writes, and resource estimates, plus three-language metadata and FE connection failover |
| Doris | 4.0.6 | Dedicated JVM/Python query, write, and resource-estimate cases, plus three-language metadata and FE connection failover |
| ClickHouse | 23.3.22.3 | Default integration baseline; native direct metadata and restricted-user compatibility |
| ClickHouse | 24.8.14.39, 26.8.1.2041 | Three-language native direct metadata and restricted-user compatibility |
| MySQL | 8.4.10 | JVM/Python queries, three-language metadata, and server-side Hive Metastore backend |
| PostgreSQL | 16.14 | JVM/Python queries and three-language metadata |
| Hive | 4.2.0 | Integration-test baseline for JVM/Python queries and three-language HiveServer2 metadata |
| OpenLDAP | 2.4.57 (`osixia/openldap:1.5.0`) | HiveServer2 password authentication |
| Gravitino | 1.3.1 | Metadata, fallback, and Lakehouse integration baseline |

`it-versions.json` is the integration infrastructure version source. Do not use floating container tags; verify the running version through SQL, API, or CLI. Hive 3.1.3 observations below describe previous validation; the current CI baseline is Hive 4.2.0.

The database integration workflow (`.github/workflows/integration.yml` in the source checkout) runs the general database suites on Doris 3.0.6.2 and dedicated Doris cases on 4.0.6. The test fixtures select 4.0.6 with `UQ_DORIS_IT_COMPONENT=doris_4_0` and default to 3.0.6.2. They verify the running FE and BE versions before executing the cases.

The ClickHouse metadata compatibility entry point, `scripts/ci_clickhouse_metadata.sh`, requires a fresh isolated service. Set `UQ_CLICKHOUSE_COMPAT_HOST`, `UQ_CLICKHOUSE_COMPAT_PORT`, `UQ_CLICKHOUSE_COMPAT_ISOLATED=1`, and `UQ_CLICKHOUSE_COMPAT_COMPONENT` (`clickhouse_legacy`, `clickhouse_24_8`, `clickhouse`, or `clickhouse_26_8`). Set `UQ_CLICKHOUSE_COMPAT_ADMIN_USER` and `UQ_CLICKHOUSE_COMPAT_ADMIN_PASSWORD` if the admin is not passwordless `default`; outside CI provide a new `UQ_CLICKHOUSE_COMPAT_STATE_FILE`. The script verifies the version, runs Go, Python, and Scala direct metadata tests, and cleans up only the resources recorded in its state file. Each component needs a fresh service; callers provide the service and language toolchains.

## Drivers and connections

| Path | Implementation |
| --- | --- |
| JVM → ClickHouse | `clickhouse-jdbc` 0.7.1 over HTTP or `mysql-connector-j` 8.4.0 over MySQL wire; direct metadata uses `clickhouse-native-jdbc-shaded` 2.7.1 and HikariCP |
| JVM → MySQL/PostgreSQL | MySQL Connector/J 8.4.0 or PostgreSQL JDBC 42.7.3 with HikariCP |
| JVM → HiveServer2 | Official `HiveDriver`; standalone version selected by `hive.jdbc.version` |
| Python → MySQL/ClickHouse | `mysql-connector-python`; ClickHouse also supports `clickhouse-connect` HTTP and `clickhouse-driver` native pools |
| Python → PostgreSQL/Hive | Optional `psycopg` or `impyla` with existing pools |
| Go → ClickHouse | `clickhouse-go/v2` 2.23.2, factory-owned pool |
| Go → MySQL/Doris/PostgreSQL | `go-sql-driver/mysql` 1.7.1 or `lib/pq` 1.10.9, factory-owned pool |
| Go → Hive metadata | GoHive 1.8.0 generated TCLI types and Apache Thrift 0.18.1; no business queries |

JVM PostgreSQL `queryIterator` uses a server-side cursor and holds a query-specific transaction until exhausted or closed; close it promptly to avoid retaining a database snapshot. Ordinary queries are unaffected.

The JVM core fat JAR excludes Hive standalone JDBC. `HiveConfig` defaults to `org.apache.hive.jdbc.HiveDriver`; `-Phive -Dhive.jdbc.version=<version>` adds the optional build/test driver, default 3.1.3. Use `com.portofino.unifiedquery.connector.IsolatedHiveDriver` only for a supplied legacy standalone JAR that conflicts with host dependencies.

Python's `hive` extra uses Impyla 0.24.x structured TCLI operations rather than high-level helpers that lose comments, nullability, ordinals, or failed TStatus details. Hive 3.1.3 can return `hasMoreRows=false` with a nonempty batch, so Python and Go read until an empty terminal batch. Go accepts exactly one zero null-bitmap byte for an empty terminal column; other invalid padding fails mapping. Go uses public GoHive/Thrift types and transport and selects `golang.org/x/net` 0.33.0.

### HiveServer2 authentication

Scala, Python, and Go expose `PLAIN` and `NOSASL`, not an `LDAP` client mode. The server decides whether PLAIN uses LDAP, CUSTOM, PAM, or NONE; NOSASL requires an explicitly configured server endpoint. Authentication failures never trigger automatic NOSASL fallback. Binary PLAIN uses SASL; HTTP uses Basic authentication. TLS policy is deployment-specific.

Scala preserves the JDBC PLAIN default; Python preserves NOSASL for compatibility. New deployments should configure the mode explicitly. The metadata resolver does not expose CA files, verification switches, or truststores; the ordinary Hive query connector can independently use deployment-provided TLS trust material. Real integration uses Hive 3.1.3 LDAP over binary PLAIN and tests valid, invalid, and missing credentials.

For external Hive IT, set `UQ_HIVE_HOST`, `UQ_HIVE_HS2_PORT`, and optionally `UQ_HIVE_USERNAME`, `UQ_HIVE_PASSWORD`, and `UQ_HIVE_DATABASE`. JVM callers may select a legacy isolated driver with `UQ_HIVE_JDBC_DRIVER_CLASS`.

## HiveServer2 metadata and SQL

Direct metadata uses only `GetSchemas`, `GetTables`, and `GetColumns`; it does not parse `SHOW`/`DESCRIBE` output or connect to the metastore database. Patterns use Hive 3.1.3 backslash escaping and exact client-side matching. Table type and comments, column type and comment, and ordinal come from structured results; default values are `null`. SQL NULL or `columnNullableUnknown` is represented by `nullable=true` plus `properties.hiveNullable=unknown`.

Bare `DECIMAL` maps to `DECIMAL(10,0)`; explicit precision and scale come from `COLUMN_SIZE` and `DECIMAL_DIGITS`. Scala/Python use the existing strict identifier policy with a 128-character limit. Go retains its existing provider compatibility for `-`, `$`, `.`, and leading digits without an additional client-side length limit. All three escape allowed pattern characters and perform exact matching.

Hive database privileges remain unknown and partition listing returns `UNAVAILABLE`. Hive business-query IT covers ordinary queries, parameter binding, pagination, `EXPLAIN`, HiveQL updates, and resource cleanup; generic typed table creation and batch writes reject Hive. Due to HIVE-23265, pagination requests a bounded `LIMIT (offset + rows)` prefix and discards the offset locally. Table existence uses exact comparison of listed names. See [HIVE-11531](https://issues.apache.org/jira/browse/HIVE-11531) and the [Hive SELECT manual](https://hive.apache.org/docs/latest/language/languagemanual-select/).

## SQL resource estimates

Scala/Java and Python provide structured plan-level estimates for ClickHouse 25.3.2.39 and Doris 3.0.6.2 and 4.0.6. MySQL, PostgreSQL, HiveServer2, and Go do not provide them. Resource-estimate tests start a separate pinned ClickHouse 25.3 container alongside the general 23.3 integration baseline. ClickHouse reports estimated MergeTree rows and index or partition parts or granules. Ambiguous repeated scans use `SCAN_ESTIMATE_CORRELATION_UNAVAILABLE`. Executable expression subqueries receive only safe topology analysis. Doris reports partition and tablet pruning and optimizer cardinality. Plans with missing global column statistics and nodes with negative cardinality sentinels yield unknown cardinality.

For ClickHouse, JVM HTTP/JDBC is validated and native follows the same JDBC contract; MySQL wire is rejected before pool creation because Connector/J 8.4 is incompatible with ClickHouse 25.3's compatibility interface. Python native and MySQL-wire parameterized estimates have real IT coverage; HTTP uses the existing clickhouse-connect query path.

Estimation does not run the full original query, use EXPLAIN ANALYZE or Doris Profile, or return predicted time or physical bytes. When total Distributed reads cannot be established, the result includes `DISTRIBUTED_ESTIMATE_PARTIAL`. There is no hard latency SLA.

## System schema filtering

`ListSchemas` defaults to including everything visible to the current identity and source. Passing `false` filters the following names case-insensitively; the SDK does not invent server results:

| Engine | Filtered when `false` |
| --- | --- |
| ClickHouse | `system`, `information_schema`, `_temporary_and_external_tables` |
| Doris | `information_schema`, `mysql`, `__internal_schema` |
| MySQL | `information_schema`, `mysql`, `performance_schema`, `sys` |
| PostgreSQL | `information_schema` and all `pg_`-prefixed schemas |
| HiveServer2 | `sys`, `information_schema` when returned by the server |

For explicit filtering, Gravitino loads the catalog `provider/type` and applies the corresponding Hive or JDBC-engine rule. `RELATIONAL` `lakehouse-generic` and `lakehouse-iceberg` return visible namespaces without database system-schema rules. Generic Lakehouse has only been validated for Lance tables with `format=lance`. Unknown provider/type fails closed as `MAPPING`; the default include path does not load the catalog or cache it. See [Gravitino relational catalogs](https://gravitino.apache.org/docs/1.2.0/manage-relational-metadata-using-gravitino/). Lakehouse catalogs use `GRAVITINO_ONLY`; no direct fallback is fabricated.

## Metadata objects and privileges

Gravitino providers request `/tables` only and do not merge `/views`. Column types accept strings and structured `list`, `map`, `struct`, `union`, `unparsed`, and `external` objects. Nested types map recursively to stable strings; External Type retains `catalogString`. Invalid structures, missing nested types, or empty types fail as `MAPPING`. Go preserves field-level causes without exposing full responses. Successful responses are limited to 10 MiB and nesting to 64 levels; nonzero response-body `code` values retain sanitized server type, message, and code. Legacy `fetchAllMetadata` defaults remain lenient in Scala/Python and strict in Go; explicit strict/lenient variants remain available.

Gravitino `LoadTable` projects partition source columns into existing `partitionKeys` and `isPartitionKey`, retaining source types rather than inventing transformed columns. Recognized references are deduplicated in column order; nested paths mark the top-level column. Unknown strategies are not guessed, and invalid structures or missing columns fail mapping. Table properties retain safe values such as `format`, `format-version`, and `location`, while credentials and credential-bearing URIs are filtered. Lance keeps `format=lance` but does not invent partition data; Iceberg projects representable source columns only.

`ListPartitions` is supported only by the Gravitino provider. Identity partitions expose names, values, and available locations/properties; range/list expose only representable names and properties. Results are sorted before applying a positive maximum. Unsupported partition instances return `UNAVAILABLE`; `GRAVITINO_THEN_DIRECT` does not fall back for this operation. HiveServer2 direct results can include views, so object sets and table types may differ between sources.

ClickHouse direct metadata prefers `SHOW`. For 23.3, unsupported `SHOW FULL COLUMNS` falls back to `system.columns`; failure or no visible columns returns an error instead of inventing key flags. Versions 23.3 and 24.8 return unknown database privileges when `CHECK GRANT` is unsupported. Same-identity Gravitino objects must be a subset of direct objects, with shared fields compared semantically using the [Gravitino ClickHouse type mapping](https://gravitino.apache.org/docs/1.2.0/jdbc-clickhouse-catalog/#table-column-types). Nullability is compared separately; native type strings need not match canonical strings. Direct mode may expose additional comments, keys, and privileges.

Doris direct metadata enumerates visible databases with `SHOW DATABASES`, `SHOW FULL TABLES`, `SHOW FULL COLUMNS`, `SHOW CREATE`, and `SHOW GRANTS`; `doris-instance` is a compatibility alias for canonical `doris`. It does not read `information_schema` or MySQL privilege tables in the production metadata path. Only global, `internal` catalog, and database-level `SELECT_PRIV`/`LOAD_PRIV` contribute to database read/write flags; table/column grants are not promoted. Create-table and Distributed-table privileges remain unknown. Identifier segments are quoted and backticks escaped, subject to server naming rules. Gravitino objects are compared as a same-identity subset; known Gravitino 1.2.0 Doris complex-type mapping defects are not copied by direct mode.

When Doris denies `SHOW CREATE VIEW` for a visible view, the metadata provider returns the view with an empty comment.

MySQL direct mode enumerates visible databases and uses server `SHOW GRANTS`, including enabled roles; `mysql-instance` is an alias. PostgreSQL enumerates visible schemas within the configured database and uses `has_schema_privilege` for determinable schema CREATE rights; `postgresql-database` is an alias. Both retain canonical engine names and same-identity Gravitino subset expectations.

For Hive, same-catalog comparison also requires Gravitino `impersonation-enable` and the same effective principal and authorization policy. Compare database, table, and column names as subsets and types semantically rather than by exact strings. Hive 3.1.3 uses uppercase primitive `TYPE_NAME` and complete complex-type text; decimal is constructed from the same `GetColumns` row. The SDK does not merge sets or normalize across sources.

### Native Doris catalogs

The Doris-specific discovery methods use `DIRECT_ONLY` with a Doris provider. Native catalogs include `internal` and visible external catalogs. The common resolver operations continue to use their existing logical catalog mapping. Other resolver modes and engines report `UNAVAILABLE` for the Doris-specific methods.

Discovery uses `SHOW CATALOGS`, `SHOW DATABASES FROM <catalog>`, and `SHOW TABLES FROM <catalog>.<database>` with the configured Doris identity. Browsing returns the table and view names exposed by `SHOW TABLES`. Exact lookup compares the reported names literally with case and underscores preserved. It returns matches sorted by database. Scoped lookup uses one `SHOW TABLES` statement. Lookup across databases uses a listing query plus up to one query for each visible database.

An empty successful result means Doris returned no visible match. Errors Doris reports and connection timeouts surface as metadata errors. A positive result limit sets the truncated flag after an extra visible match is found. Doris can cache catalog metadata, and query cost depends on the number of databases and tables the server enumerates.

## Errors and fallback

Only `NETWORK`, `TIMEOUT`, `UNAVAILABLE`, and `OVERLOADED` allow fallback; DNS failure is `NETWORK`. Authentication, permission, not-found, invalid-request/configuration, mapping, and unknown errors fail closed. Cancellation and certificate-validation failures do not trigger fallback. Classify using structured HTTP, SQLState/vendor, Thrift, exception-chain, and exact privilege evidence; report sanitized operation/source and cause without promising identical underlying exception text.

An exact `HiveAccessControlException` maps `GetColumns` to `PERMISSION`. Scala and Python also recognize the specific Hive 4.2 `Permission denied: Principal ... GET_COLUMNS` message when the remote exception class is omitted. Login rejection requires the exact authentication class or observed `Error validating the login` marker. Authentication/permission markers take precedence over infrastructure markers. Unproven remote `ConnectException`/`HiveMetaException` class names remain `UNKNOWN` in Go; structured local socket, context, and Thrift transport errors retain their classifications.

Configuration parsing does not open connections. Factories validate the mode and required fields before creating providers; `GRAVITINO_THEN_DIRECT` requires both sides. A resolver with direct configuration binds one logical catalog. A missing catalog after successful Gravitino access is `NOT_FOUND`, not a fallback trigger.

Hive direct reports `source=JDBC` with `engine=hive`, initial `database`, and `metadataTransport=hiveserver2`; other direct SQL providers use `metadataTransport=sql`. Gravitino accepts URI or host/port, with URI taking precedence; direct credentials are never inferred from that URI. The default Gravitino request timeout is 10 seconds. Resolver configuration rejects URI userinfo, query, and fragment; the legacy Go `NewGravitinoClient` retains userinfo compatibility. Hive direct timeout fields use integer seconds; MySQL metadata connections default to preferred TLS negotiation.

## Not declared supported

- MySQL/PostgreSQL client certificates and mutual TLS.
- HiveServer2 Kerberos, Knox, ZooKeeper discovery, or mutual TLS.
- Real-environment compatibility of CUSTOM/PAM server plugins, cloud or commercial extensions, or untested Hive patch versions.
- Performance or memory guarantees for very large Hive results.

Mocks do not substitute for real compatibility evidence. The password-authentication baseline is binary PLAIN with LDAP; ordinary query connectors can independently use TLS trust material.

## Validation

```bash
# JVM unit, general integration, and Hive integration
mvn test
mvn test -Pintegration
mvn -Phive,hive-integration test

# Python unit and reproducible integration
cd python
uv run --extra dev pytest -q tests/unit
UQ_NATIVE_IT_REQUIRED=1 UQ_RELATIONAL_IT_REQUIRED=1 \
  uv run --extra dev --extra postgres --extra hive --extra integration \
  pytest -q -m integration tests/integration \
  --ignore=tests/integration/test_quick_query_integration.py

# Go unit, Gravitino, and SQL/HiveServer2 integration
cd ../go
go test ./...
go test -tags=integration ./...
cd sqlmetadata/integration
go test -tags=integration ./...
```

Lakehouse CI creates isolated Generic/Lance and Iceberg catalogs and tables in Gravitino using PostgreSQL for Iceberg metadata. For direct manual execution, the three language suites also accept caller-provisioned catalogs through `GRAVITINO_URI`, `GRAVITINO_METALAKE`, and catalog/schema/table environment variables. Unconfigured direct runs skip or cancel tests and do not establish integration coverage.

Doris native catalog CI runs the JVM, Python, and Go contracts with one isolated FE/BE pair and real Hive and Iceberg tables in a Hive Metastore on each Doris baseline. To reproduce the job with the pinned images present, prepare the Python environment from `python/` with `uv sync --locked --extra dev --extra hive --extra integration` and run `uv run --locked --no-sync python -m tests.integration.doris_catalog_runner`. Select Doris 4.0.6 with `UQ_DORIS_IT_COMPONENT=doris_4_0`. The runner requires each suite to pass and collects logs under `UQ_IT_LOG_DIR`.

Integration uses `apache/gravitino:1.3.1`; the ClickHouse fixture adds the matching `gravitino-catalog-jdbc-clickhouse` plugin and ClickHouse JDBC 0.7.1 from Maven Central. See [Gravitino installation](https://gravitino.apache.org/docs/1.2.0/how-to-install/).

Real suites cover HiveServer2 metadata in all three languages, JVM/Python LDAP and TLS, five direct engines, and same-identity Gravitino Hive comparisons, authentication/permission fail-closed behavior, and fallback. Historical results apply only to their recorded code and environment. Revalidate the affected real IT when upgrading a database, Hive, Gravitino, driver, or runtime; HiveServer2 or protocol changes require all three metadata suites and the Gravitino Hive comparison.
