# Unified Query Go SDK

The Go SDK provides fixed, read-only Gravitino, JDBC, and HiveServer2 metadata APIs. It does not provide business-data queries, arbitrary SQL, writes, or DDL.

## Capabilities

- Gravitino catalogs, schemas, tables, columns, and filtered catalog properties.
- Resolver modes `GRAVITINO_ONLY`, `DIRECT_ONLY`, and `GRAVITINO_THEN_DIRECT`.
- `sqlmetadata` for ClickHouse, Doris, MySQL, and PostgreSQL; `hiveserver2metadata` for HiveServer2 TCLI metadata operations.
- `metadatafactory` selects drivers, builds DSNs, creates connections, and closes owned resources from structured configuration.

The module path is `github.com/jiangxt2/unified-query/go/v2`. After the corresponding version is published, install it from a consumer module, for example:

```bash
go get github.com/jiangxt2/unified-query/go/v2@v2.1.0
```

From a full source checkout, run `go test ./...` in `go/`. Some repository tests use fixtures outside the module directory.

## Gravitino client

```go
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jiangxt2/unified-query/go/v2"
)

func main() {
	client := unifiedquery.NewGravitinoClient(unifiedquery.GravitinoConfig{
		URI:         "https://gravitino.example.internal",
		HTTPTimeout: 30 * time.Second,
		Username:    os.Getenv("GRAVITINO_USERNAME"),
		Password:    os.Getenv("GRAVITINO_PASSWORD"),
	})

	catalogs, err := client.ListCatalogs(context.Background(), "production")
	if err != nil {
		panic(err)
	}
	for _, catalog := range catalogs {
		fmt.Println(catalog.Name)
	}
}
```

Prefer `Username` and `Password` for Basic Auth. URI userinfo is extracted for compatibility and removed from stored URIs, logs, errors, and fallback reasons. Supply example credentials through environment variables.

| Method | Behavior |
| --- | --- |
| `ListCatalogs`, `ListSchemas`, `ListTables` | List the requested objects; tables do not include additional views. |
| `LoadTable` | Load table and column details. |
| `FetchMetadata` | Recursively read one catalog, skipping failed tables. |
| `FetchAllMetadata`, `FetchAllMetadataStrict` | Recursively read all catalogs and stop on error. |
| `FetchAllMetadataLenient` | Skip unavailable catalogs or schemas. |
| `GetCatalogProperties` | Return filtered non-sensitive properties. |

## Resolver

The factory takes one complete configuration. The caller does not register a driver, construct a DSN, or call `sql.Open`:

```go
resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
	Mode: unifiedquery.DirectOnly,
	Direct: &unifiedquery.DirectMetadataConfig{
		Catalog:  "sales",
		Engine:   unifiedquery.EngineMySQL,
		Host:     "mysql.example.internal",
		Port:     3306,
		Username: os.Getenv("MYSQL_USERNAME"),
		Password: os.Getenv("MYSQL_PASSWORD"),
		Database: "sales",
	},
})
if err != nil {
	return err
}
defer resolver.Close()

catalogs, err := resolver.ListCatalogs(ctx)
schemas, err := resolver.ListSchemas(ctx, "sales")        // Includes system schemas by default
business, err := resolver.ListSchemas(ctx, "sales", false) // Excludes system schemas
tables, err := resolver.ListTables(ctx, "sales", "orders")
```

Gravitino-first routing requires both configurations:

```go
config := unifiedquery.MetadataResolverConfig{
	Mode: unifiedquery.GravitinoThenDirect,
	Direct: &unifiedquery.DirectMetadataConfig{
		Catalog: "sales", Engine: unifiedquery.EngineMySQL, Host: "mysql.example.internal",
		Username: os.Getenv("MYSQL_USERNAME"), Password: os.Getenv("MYSQL_PASSWORD"),
		Database: "sales",
	},
	Gravitino: &unifiedquery.GravitinoMetadataConfig{
		Connection: unifiedquery.GravitinoConfig{
			URI: "https://gravitino.example.internal",
			Username: os.Getenv("GRAVITINO_USERNAME"),
			Password: os.Getenv("GRAVITINO_PASSWORD"),
		},
		Metalake: "production",
	},
}
```

The `unifiedquery` package defines `EngineClickHouse`, `EngineDoris`, `EngineMySQL`, `EnginePostgreSQL`, and `EngineHive`, with canonical values `clickhouse`, `doris`, `mysql`, `postgresql`, and `hive`. `EngineDorisInstance`, `EngineMySQLInstance`, and `EnginePostgreSQLDatabase` are compatibility aliases. Zero port or empty database selects the engine default; an empty catalog selects the canonical engine name. Hive creates only a HiveServer2 provider. MySQL and Doris list all databases visible to the current identity, and returned databases support table and column discovery.

Missing a direct configuration for `DIRECT_ONLY`, a Gravitino configuration for `GRAVITINO_ONLY`, or either configuration for `GRAVITINO_THEN_DIRECT` returns `INVALID_CONFIG` before creating resources. Parse configuration with `ParseMetadataResolverConfigJSON` or `LoadMetadataResolverConfigEnv` (default `UQ_METADATA_CONFIG`). String representations redact passwords, but complete configuration and JSON should not be logged.

Legacy named sources, bindings, injected connections, metastore access, and tenant-based constructors do not have runtime conversion. Migrate to `MetadataResolverConfig` and `metadatafactory.NewResolver(config)`; see the [Go API](../docs/api/go-api.md).

`ListSchemas` includes visible system schemas by default and with `true`; `false` filters them. `ListDatabasePrivileges` is a provider and resolver API. ClickHouse direct mode uses database-level `CHECK GRANT`; Gravitino returns unknown (`nil`) privilege values. Distributed capability also checks cluster visibility, `TABLE ENGINE ON Distributed`, and global `REMOTE ON *.*`. See the [compatibility matrix](../docs/compatibility-matrix.md) for fallback and fail-closed boundaries.

## Providers and tests

See the [SQL provider](sqlmetadata/README.md), [HiveServer2 provider](hiveserver2metadata/README.md), and [Go API](../docs/api/go-api.md).

```bash
cd go
go test ./...

# Gravitino integration
go test -tags=integration ./...

# SQL, HiveServer2, and Gravitino/Hive integration (prepare the image as described in sqlmetadata/README.md)
cd sqlmetadata/integration
go test -tags=integration ./...
```

Integration versions come from `it-versions.json`. An external Gravitino instance can be configured with `GRAVITINO_URI`, `GRAVITINO_METALAKE`, `GRAVITINO_CATALOG`, and optional authentication variables. These commands are test entry points, not evidence that a particular checkout has been tested.
