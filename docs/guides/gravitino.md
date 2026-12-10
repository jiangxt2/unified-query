# Gravitino metadata

Gravitino organizes registered catalogs in metalakes. Unified Query reads their schemas, tables, columns, and supported partitions through the metadata resolver. Scala, Java, Python, and Go share this model. SQL queries and writes connect directly to the target database.

## Prepare demo metadata

Use a local Gravitino 1.3.1 service with authentication disabled for this demo. These requests create a `uq_demo` metalake and register an orders table in a Generic Lakehouse catalog. The example reads registered metadata.

```bash
export GRAVITINO_URI=http://127.0.0.1:8090
export GRAVITINO_METALAKE=uq_demo
export GRAVITINO_CATALOG=lakehouse
export GRAVITINO_SCHEMA=sales
export GRAVITINO_TABLE=orders

curl -fsS -X POST "$GRAVITINO_URI/api/metalakes" \
  -H 'Content-Type: application/json' \
  -d '{"name":"uq_demo","comment":"SDK example"}'

curl -fsS -X POST "$GRAVITINO_URI/api/metalakes/uq_demo/catalogs" \
  -H 'Content-Type: application/json' \
  -d '{"name":"lakehouse","type":"RELATIONAL","provider":"lakehouse-generic","properties":{"location":"/tmp/uq_demo_lance"}}'

curl -fsS -X POST "$GRAVITINO_URI/api/metalakes/uq_demo/catalogs/lakehouse/schemas" \
  -H 'Content-Type: application/json' \
  -d '{"name":"sales","properties":{}}'

curl -fsS -X POST "$GRAVITINO_URI/api/metalakes/uq_demo/catalogs/lakehouse/schemas/sales/tables" \
  -H 'Content-Type: application/json' \
  -d '{"name":"orders","columns":[{"name":"id","type":"integer","nullable":false},{"name":"status","type":"string","nullable":true}],"properties":{"format":"lance"}}'
```

For an existing catalog, set the five connection and object variables to its values and use the registered table. Set `GRAVITINO_USERNAME` and `GRAVITINO_PASSWORD` if the service requires Basic Auth.

## Populate a catalog selector

Fetch the visible names when opening the selector and load one descriptor after selection. The name list takes one request on Gravitino 1.3.1, and the selected catalog's type and provider take a separate request.

```python
import os

from unified_query.connectors import GravitinoClient

with GravitinoClient(
    os.environ["GRAVITINO_URI"],
    os.environ["GRAVITINO_METALAKE"],
    username=os.getenv("GRAVITINO_USERNAME", ""),
    password=os.getenv("GRAVITINO_PASSWORD", ""),
) as client:
    names = client.list_catalog_names()
    print(names)
    selected = os.environ["GRAVITINO_CATALOG"]
    if selected in names:
        catalog = client.load_catalog(selected)
        print(catalog.catalog_type, catalog.provider)
```

## Read columns with Python

Install the [Python SDK](../quickstart.md#install-an-sdk). Save this as `gravitino_columns.py`.

```python
import os

from unified_query.metadata import (
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    ResolverConfig,
)
from unified_query.metadata_factory import new_resolver

config = ResolverConfig(
    mode=FallbackStrategy.GRAVITINO_ONLY,
    gravitino=GravitinoMetadataConfig(
        connection=GravitinoConnection.from_uri(
            os.environ["GRAVITINO_URI"],
            username=os.getenv("GRAVITINO_USERNAME", ""),
            password=os.getenv("GRAVITINO_PASSWORD", ""),
        ),
        metalake=os.environ["GRAVITINO_METALAKE"],
    ),
)

resolver = new_resolver(config)
try:
    result = resolver.list_columns(
        os.environ["GRAVITINO_CATALOG"],
        os.environ["GRAVITINO_SCHEMA"],
        os.environ["GRAVITINO_TABLE"],
    )
    print(result.source.value)
    for column in result.data:
        print(column.name)
finally:
    resolver.close()
```

```bash
python gravitino_columns.py
```

The demo returns the metadata source followed by the two columns.

```text
GRAVITINO
id
status
```

## Routing and fallback

| Mode | When to use it |
| --- | --- |
| `GRAVITINO_ONLY` | Read metadata from Gravitino, including Lakehouse catalogs. |
| `DIRECT_ONLY` | Read metadata from a database using explicit direct credentials. |
| `GRAVITINO_THEN_DIRECT` | Prefer Gravitino and enable direct fallback for one logical catalog. Configure both sources. |

- Network, timeout, unavailable, and overloaded errors can trigger fallback.
- Authentication, permission, missing-object, mapping, cancellation, and certificate errors return to the caller.

See the [fallback rules](../compatibility-matrix.md#errors-and-fallback).

## SDK references

The resolver exposes catalog and schema listing, table loading, columns, and source information across all three SDKs. Gravitino partition listing depends on catalog support. The [compatibility matrix](../compatibility-matrix.md#metadata-objects-and-privileges) describes source-specific fields and unknown permissions.

[Scala](../api/scala-api.md#metadata-resolver) · [Java](../api/java-api.md#scala-interoperability-and-metadata) · [Python](../api/python-api.md#metadata-resolver) · [Go](../api/go-api.md#resolver-operations)
