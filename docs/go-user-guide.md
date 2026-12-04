# Go metadata guide

The Go SDK provides read-only catalog, schema, table, and column metadata through a database connection or Gravitino.

```{toctree}
:hidden:

Go API <api/go-api>
```

## Common calls

| Task | Call |
| --- | --- |
| List visible catalogs | `ListCatalogs(ctx)` |
| List schemas | `ListSchemas(ctx, catalog)` |
| List tables | `ListTables(ctx, catalog, schema)` |
| Load a table | `LoadTable(ctx, catalog, schema, table)` |
| List columns | `ListColumns(ctx, catalog, schema, table)` |
| Read database privileges | `ListDatabasePrivileges(ctx, catalog)` |
| Read catalog properties | `GetCatalogProperties(ctx, catalog)` |
| List partitions | `ListPartitions(ctx, catalog, schema, table, maximum)` |

(timeouts-and-cleanup)=
Use `context.WithTimeout` to bound each operation and `defer resolver.Close()` to release factory-owned resources.

## Read table columns

Install the [Go SDK](quickstart.md#go) and prepare the Doris sample data.

```{include} examples/doris/setup.inc
```

Save the program as `main.go` in your module. The factory creates the metadata provider and manages its pool.

```{literalinclude} examples/doris/main.go
:language: go
```

```bash
go mod tidy
go run .
```

The program prints the column names and normalized types.

```text
id integer
event_type varchar(16)
```

## Choose a metadata source

This example uses `DIRECT_ONLY` with Doris. Use `GRAVITINO_ONLY` for a Gravitino metalake or `GRAVITINO_THEN_DIRECT` to enable eligible fallback.

## Gravitino metadata

Gravitino organizes catalogs, schemas, tables, and columns in a metalake. Configure the resolver with your Gravitino URI and metalake, then list columns for a registered table. Set `GRAVITINO_URI`, `GRAVITINO_METALAKE`, `GRAVITINO_CATALOG`, `GRAVITINO_SCHEMA`, and `GRAVITINO_TABLE`. When Basic Auth is enabled, also set `GRAVITINO_USERNAME` and `GRAVITINO_PASSWORD`.

For a local demo with an unauthenticated Gravitino 1.3.1 service, download {download}`setup.sh <examples/gravitino/setup.sh>` and run it. It creates the `uq_demo` metalake and a Generic Lakehouse table.

```bash
bash setup.sh
```

Set the variables for the example:

```bash
export GRAVITINO_URI=http://127.0.0.1:8090
export GRAVITINO_METALAKE=uq_demo
export GRAVITINO_CATALOG=lakehouse
export GRAVITINO_SCHEMA=sales
export GRAVITINO_TABLE=events
```

Save this program as `main.go` in a Go module with the [SDK installed](quickstart.md#go).

```{literalinclude} examples/gravitino/main.go
:language: go
```

```bash
go mod tidy
go run .
```

The program prints the source and the visible column names. On the demo table used for validation, it prints `GRAVITINO`, `id`, and `event_type`.

## Routing and fallback

| Mode | Metadata source |
| --- | --- |
| `GRAVITINO_ONLY` | Gravitino, including Lakehouse catalogs |
| `DIRECT_ONLY` | Database using explicit direct configuration |
| `GRAVITINO_THEN_DIRECT` | Gravitino first, with direct fallback for eligible errors |

The fallback mode requires both configurations and binds one logical catalog. Network, timeout, unavailable, and overloaded errors may trigger fallback. Authentication, permission, missing-object, mapping, cancellation, and certificate errors are returned to the caller.

The [Go API](api/go-api.md) covers partitions, catalog properties, result sources, and error classification.
