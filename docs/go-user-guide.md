# Go metadata guide

The Go SDK reads catalogs, schemas, tables, and columns through direct connections or Gravitino. It provides read-only metadata operations.

## Setup

Use Go 1.21 or later. Follow [Install an SDK](quickstart.md#install-an-sdk) to initialize a module and install the SDK. The [MySQL setup](quickstart.md#configure-the-connection) creates the orders table and lists the connection variables used below.

## Read table columns

Save this as `main.go` in your module. The factory creates the provider and owns its connection pool.

```{literalinclude} quickstart.md
:language: go
:start-after: ```go
:end-before: ```
```

```bash
go mod tidy
go run .
```

The program returns the column names and normalized types.

```text
id integer
status varchar(16)
```

## Choose a metadata source

The example uses `DIRECT_ONLY` with MySQL. Use `GRAVITINO_ONLY` to read a registered catalog from a metalake. `GRAVITINO_THEN_DIRECT` requires both configurations and permits fallback for eligible transient errors. See the [Gravitino guide](guides/gravitino.md) and [Go resolver reference](api/go-api.md#configuration-and-factory).

## Timeouts and cleanup

Use `context.WithTimeout` to bound each operation and `defer resolver.Close()` to release factory-owned resources. Handle errors by their metadata classification. The [Go API](api/go-api.md#errors-and-validation) describes error classes, source information, and provider limits.
