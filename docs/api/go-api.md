# Unified Query Go API

The Go SDK provides fixed, read-only metadata for Gravitino, ClickHouse, Doris, MySQL, PostgreSQL, and HiveServer2. It does not execute business queries, arbitrary SQL, writes, or DDL.

## Module and Gravitino client

```go
import unifiedquery "github.com/jiangxt2/unified-query/go/v2"
```

The module can be installed through this path after a Go release is published; use the repository's `go/` directory for local development.

```go
client := unifiedquery.NewGravitinoClient(unifiedquery.GravitinoConfig{
	URI:         "https://gravitino.example.internal",
	HTTPTimeout: 30 * time.Second,
	Username:    os.Getenv("GRAVITINO_USERNAME"),
	Password:    os.Getenv("GRAVITINO_PASSWORD"),
})
```

`HTTPTimeout=0` defaults to 10 seconds. Prefer explicit Basic Auth fields. For legacy connection strings, URI userinfo is extracted into authentication and removed from saved URIs, logs, and error chains.

```go
ListCatalogNames(ctx, metalake) ([]string, error)
ListCatalogs(ctx, metalake) ([]CatalogInfo, error)
LoadCatalog(ctx, metalake, catalog) (CatalogInfo, error)
ListSchemas(ctx, metalake, catalog) ([]SchemaInfo, error)
ListTables(ctx, metalake, catalog, schema) ([]TableInfo, error)
LoadTable(ctx, metalake, catalog, schema, table) (*TableDetail, error)
FetchMetadata(ctx, metalake, catalog) ([]DatabaseMeta, error)
FetchAllMetadata(ctx, metalake) (map[string]map[string][]string, error)
FetchAllMetadataStrict(ctx, metalake) (map[string]map[string][]string, error)
FetchAllMetadataLenient(ctx, metalake) (map[string]map[string][]string, []error, error)
GetCatalogProperties(ctx, metalake, catalog) (map[string]string, error)
```

`ListCatalogNames` returns sorted visible names with one request and reports errors as `*MetadataError`. Use `LoadCatalog` to read the type and provider of the selected catalog.

`ListTables` calls Gravitino `/tables` without merging views. `FetchMetadata` skips failed tables; `FetchAllMetadata` and `FetchAllMetadataStrict` stop on error, while `FetchAllMetadataLenient` reports skipped catalog/schema errors. Recursive fetches have no pagination or count limit, make sequential requests, and materialize results; prefer targeted listing and loading for large catalogs. `GetCatalogProperties` removes sensitive keys and credential-bearing URLs; do not use its output to construct direct credentials.

## Metadata model

```go
type MetadataProvider interface {
	Source() MetadataSource
	Engine() string
	ListCatalogs(context.Context) ([]CatalogMetadata, error)
	ListSchemas(context.Context, string, ...bool) ([]SchemaMetadata, error)
	ListTables(context.Context, string, string) ([]TableMetadata, error)
	LoadTable(context.Context, string, string, string) (*TableMetadata, error)
	ListColumns(context.Context, string, string, string) ([]ColumnMetadata, error)
	ListPartitions(context.Context, string, string, string, int) ([]PartitionMetadata, error)
	GetCatalogProperties(context.Context, string) (map[string]string, error)
	ListDatabasePrivileges(context.Context, string) ([]DatabasePrivilegeMetadata, error)
	Close() error
}
```

Gravitino accepts a URI or structured host/port; URI takes precedence. Resolver JSON rejects URI userinfo, query, and fragment, while the legacy standalone client retains userinfo compatibility. Hive direct JSON uses integer-second `connectTimeoutSeconds` and `operationTimeoutSeconds`; code-level `time.Duration` fields and the legacy `queryTimeoutSeconds` remain compatible. Old JSON `connectTimeout` and `operationTimeout` fail with `INVALID_CONFIG`.

Sources are `GRAVITINO` and `JDBC`; HiveServer2 direct uses `JDBC` with `metadataTransport=hiveserver2`. Table metadata includes columns, partition keys, optional partitions, owner, location, storage format, properties, and SerDe. `lakehouse-generic` is validated for Lance (`format=lance`); `lakehouse-iceberg` preserves representable format properties. Neither has a direct provider.

The public model preserves existing `encoding/json` behavior: nil `defaultValue` and empty/nil `properties` are omitted. Consumers should treat missing default values as null and missing properties as empty. Hive unknown nullability includes `properties.hiveNullable=unknown`.

## Configuration and factory

```go
config, err := unifiedquery.ParseMetadataResolverConfigJSON(document)
config, err := unifiedquery.LoadMetadataResolverConfigEnv("") // UQ_METADATA_CONFIG
```

```json
{
  "metadata": {
    "mode": "GRAVITINO_THEN_DIRECT",
    "direct": {
      "catalog": "analytics",
      "engine": "doris",
      "host": "doris.example.internal",
      "port": 9030,
      "username": "reader",
      "password": "${DORIS_PASSWORD}",
      "database": "analytics"
    },
    "gravitino": {
      "connection": {
        "URI": "https://gravitino.example.internal",
        "Username": "metadata-user",
        "Password": "${GRAVITINO_PASSWORD}",
        "httpTimeoutSeconds": 10
      },
      "metalake": "production"
    }
  }
}
```

JSON does not expand `${...}`. Inject actual credentials through a protected configuration system before parsing. `httpTimeoutSeconds` defaults to 10 seconds per HTTP request and takes precedence over the Go `HTTPTimeout time.Duration` field when supplied. Resolver-only JSON must be a bare metadata section or an envelope containing only `metadata`; applications must extract it from larger configurations first.

`DIRECT_ONLY` requires `direct`, `GRAVITINO_ONLY` requires `gravitino`, and `GRAVITINO_THEN_DIRECT` requires both. An empty direct catalog uses the canonical engine name:

```go
type MetadataEngine string

const (
	EngineClickHouse   MetadataEngine = "clickhouse"
	EngineDoris        MetadataEngine = "doris"
	EngineMySQL        MetadataEngine = "mysql"
	EnginePostgreSQL   MetadataEngine = "postgresql"
	EngineHive         MetadataEngine = "hive"
)
```

```go
type MetadataResolverConfig struct {
	Mode      FallbackStrategy
	Direct    *DirectMetadataConfig
	Gravitino *GravitinoMetadataConfig
}

func ParseMetadataResolverConfigJSON(data []byte) (MetadataResolverConfig, error)
func LoadMetadataResolverConfigEnv(variable string) (MetadataResolverConfig, error)
func NewMetadataResolver(
	config MetadataResolverConfig,
	gravitino MetadataProvider,
	direct MetadataProvider,
) (*MetadataResolver, error)
```

`NewMetadataResolver` is a provider-test seam. Application code uses the factory:

```go
resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
	Mode: unifiedquery.DirectOnly,
	Direct: &unifiedquery.DirectMetadataConfig{
		Catalog: "warehouse", Engine: unifiedquery.EngineHive,
		Host: "hiveserver2.example.internal", Port: 10000,
		Username: os.Getenv("HIVE_USERNAME"),
		Password: os.Getenv("HIVE_PASSWORD"),
		Database: "default",
	},
})
if err != nil {
	return err
}
defer resolver.Close()
```

The factory registers SQL drivers and builds DSNs; Hive uses the existing HiveServer2 Thrift transport. `Close` is idempotent and closes factory-owned resources. Zero port and empty database select engine defaults; an empty MySQL/Doris database defaults to `information_schema`. MySQL direct metadata defaults to preferred TLS negotiation. Unknown JSON fields and malformed logical catalog names fail with `INVALID_CONFIG`; catalog names accept ASCII letters, digits, `_`, `-`, `.`, and `$`, not whitespace or control characters.

Hive direct accepts `AuthMechanism`, `TransportMode`, `HTTPPath`, `ConnectTimeout`, and `OperationTimeout`; defaults include PLAIN/NOSASL, binary, `cliservice`, and a 10-second connection timeout. CA files, certificate verification, and truststores are not in the metadata resolver's public configuration.

The development SDK supports [Doris FE connection failover](../compatibility-matrix.md#doris-fe-connection-failover).

### Migration

Legacy named source/binding, metastore, tenant, injected `*sql.DB`, and `DriverName + DSN` constructors do not have runtime compatibility wrappers. Migrate to `MetadataResolverConfig` and `metadatafactory.NewResolver(config)`, supplying host, port, username, password, and database; close the resolver rather than injected handles. `NewResolverWithHiveServer2` becomes the unified factory with `Direct.Engine = unifiedquery.EngineHive`.

## Resolver operations

```go
resolver.ListCatalogs(ctx)
resolver.ListSchemas(ctx, catalog)
resolver.ListSchemas(ctx, catalog, false)
resolver.ListDatabasePrivileges(ctx, catalog)
resolver.ListTables(ctx, catalog, schema)
resolver.LoadTable(ctx, catalog, schema, table)
resolver.ListColumns(ctx, catalog, schema, table)
resolver.GetCatalogProperties(ctx, catalog)
resolver.ListPartitions(ctx, catalog, schema, table, maximum)
resolver.Close()
```

`ListSchemas` accepts zero or one optional boolean: omitted means `true`; more than one returns `INVALID_REQUEST`. `ListDatabasePrivileges` returns six `*bool` fields: direct ClickHouse supplies determinable database rights; Doris maps global, `internal` catalog, and database `SELECT_PRIV`/`LOAD_PRIV` to four read/write fields while creation rights remain nil. Gravitino and unsupported providers return nil, serialized as `null`. ClickHouse Distributed capability additionally checks cluster visibility, `TABLE ENGINE ON Distributed`, and global `REMOTE ON *.*`.

Direct catalogs have `type=RELATIONAL` and `engine`, `database`, and `metadataTransport` properties; SQL uses `sql`, Hive uses `hiveserver2`. On ClickHouse 23.3, unsupported `SHOW FULL COLUMNS` falls back to `system.columns` and unsupported `CHECK GRANT` leaves privileges unknown; system-table access failure is reported. `MetadataError` keeps its classification and `Unwrap` cause, with sanitized database details.

```go
type MetadataResult[T any] struct {
	Data           T
	Source         MetadataSource
	Fallback       bool
	FallbackReason string
}
```

Gravitino projects partition source columns into `PartitionKeys` and `PartitionKey` without synthesizing transform columns. Type strings and structured `list`, `map`, `struct`, `union`, `unparsed`, and `external` objects map recursively to stable strings; invalid types fail as `MAPPING` with field context, not the full response. Successful responses are limited to 10 MiB and nested types to 64 levels; nonzero Gravitino response codes retain sanitized server type, message, and code.

Only Gravitino supports `ListPartitions`; its maximum must be positive. Identity exposes representable values; range/list expose names and properties. SQL and Hive direct return `UNAVAILABLE`, with no direct fallback for this operation. Safe table properties populate `Properties`, `StorageFormat`, and `Location`; credentials and credential-bearing URLs are filtered. Lakehouse schema listing does not apply database-system filtering and should use `GRAVITINO_ONLY`.

### Native Doris catalogs

This capability requires the development SDK.

Use a `DirectOnly` resolver configured with `EngineDoris` to list native catalogs, browse databases and tables, and find an exact table name.

```go
dorisResolver.ListDorisCatalogs(ctx)
dorisResolver.ListDorisDatabases(ctx, "iceberg_lake")
dorisResolver.ListDorisTables(ctx, "iceberg_lake", "sales")
dorisResolver.FindDorisTables(ctx, "iceberg_lake", "customer_profile")
dorisResolver.FindDorisTables(ctx, "iceberg_lake", "customer_profile",
	unifiedquery.DorisTableLookupOptions{Database: "sales", MaxResults: 10})
```

The lookup returns `Data.Matches` with SQL-ready `QualifiedName` fields. An empty `Database` searches visible databases in the supplied catalog. Zero `MaxResults` is unlimited. A positive limit reports additional matches through `Data.Truncated`. The common `ListCatalogs` method returns the configured logical catalog. See the [lookup semantics](../compatibility-matrix.md#native-doris-catalogs).

## Fallback and direct providers

The modes are `GRAVITINO_ONLY`, `DIRECT_ONLY`, and `GRAVITINO_THEN_DIRECT`. Missing required configuration fails before resource creation. When both sources fail, error chains retain both contexts without copying credentials or response bodies. The resolver does not add caching, stale data, retries, circuit breaking, metrics, or business SQL proxying. See the [compatibility matrix](../compatibility-matrix.md) for fallback classifications.

Applications should use the factory instead of constructing low-level providers, managing `*sql.DB`, or creating HiveServer2 transports. MySQL and Doris enumerate all databases visible to the identity; the configured database is the initial connection target. PostgreSQL enumerates visible schemas within its physical database. The instance/database engine aliases remain compatibility aliases.

```go
schemas, err := provider.ListSchemas(ctx, "sales")
businessSchemas, err := provider.ListSchemas(ctx, "sales", false)
```

## Errors and validation

Use `*MetadataError.Class` for resolver/provider error classification. The raw Gravitino client retains HTTP and underlying causes while sanitizing URI userinfo, sensitive query/fragment data, and authentication headers. Use `context.WithTimeout` for the whole operation and `HTTPTimeout` for individual requests; do not log DSNs, complete URLs, Basic Auth, or server response bodies.

```bash
cd go
go test ./...
go test -tags=integration ./...

# Prepare the ClickHouse test image as described in the SQL provider guide first.
cd sqlmetadata/integration
go test -tags=integration ./...
```

See the [compatibility matrix](../compatibility-matrix.md) for validated service versions. In the source checkout, `it-versions.json` pins the test infrastructure and `go/README.md`, `go/sqlmetadata/README.md`, and `go/hiveserver2metadata/README.md` describe the integration setup.
