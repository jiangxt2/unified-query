# Python testing

## Test levels

| Level | Location | Infrastructure | Coverage |
| --- | --- | --- | --- |
| Unit | `python/tests/unit` | None | Configuration, protocols, pools, SQL safety, metadata, and events |
| Reproducible integration | `python/tests/integration` | Docker and real services | Five engines, Gravitino, HiveServer2, fallback, and writes |
| Legacy external integration | `test_quick_query_integration.py`, `tests/gravitino` | Caller-provided services | Marked `external_integration`; outside the standard reproducible suite |

Real service versions come from `it-versions.json`. The standard release command marks native and relational infrastructure as required: startup, version, or Docker failures must fail rather than skip. Local diagnostics without those flags may skip and do not constitute release evidence.

## Dependencies and unit tests

```bash
cd python
uv sync --extra dev --extra postgres --extra hive --extra integration
```

The `dev` extra includes pytest, Docker, and Testcontainers. Include the PostgreSQL and Hive extras for their runtime dependencies. Unit tests run with:

```bash
cd python
uv run --extra dev pytest -q tests/unit
```

They cover protocol pools, connectors, pool isolation and concurrency, connection strings, SQL safety, metadata providers and resolvers, events, errors, and parallel writes. Impyla contract tests check structured column metadata; server compatibility requires real Hive integration.

## Reproducible integration

```bash
cd python
UQ_NATIVE_IT_REQUIRED=1 UQ_RELATIONAL_IT_REQUIRED=1 \
  uv run --extra dev --extra postgres --extra hive --extra integration \
  pytest -q -m integration tests/integration \
  --ignore=tests/integration/test_quick_query_integration.py
```

The required flags make unavailable ClickHouse native, MySQL, and PostgreSQL infrastructure fail rather than skip. Preserve logs and run each planned full suite once for a given code, test, configuration, and environment state.

| Test file | Real coverage |
| --- | --- |
| `test_clickhouse_workflow.py` | ClickHouse HTTP queries, DDL, and writes |
| `test_clickhouse_native_workflow.py` | Native queries, streaming, and pools |
| `test_doris_workflow.py` | Doris queries, pagination, DDL, and writes |
| `test_relational_workflow.py` | MySQL and PostgreSQL queries and writes |
| `test_hive_workflow.py` | HiveServer2 queries, metadata, authorization, authentication, TLS, and HiveQL |
| `test_connection_pool.py` | Connection lifecycle |
| `test_roaring_bitmap.py` | Bitmap writes |
| `test_metadata_routing.py` | Gravitino, five direct engines, and fallback |
| `test_it_versions.py` | Manifest and runtime version checks |

Fixtures manage their own ClickHouse, Doris, MySQL, PostgreSQL, Hive, OpenLDAP, and Gravitino containers. Use `it-versions.json` as the version source.

## Targeted diagnostics

Use targeted integration tests to diagnose failures or verify a local change:

```bash
uv run --extra dev --extra postgres pytest -q \
  tests/integration/test_relational_workflow.py -m integration

uv run --extra dev --extra hive pytest -q \
  tests/integration/test_hive_workflow.py -m integration

uv run --extra dev --extra postgres --extra hive pytest -q \
  tests/integration/test_metadata_routing.py -m integration
```

Do not rerun a passed long suite without a relevant code, test, infrastructure, or configuration change, or an invalid previous result.

## External environments

`test_quick_query_integration.py` and `tests/gravitino` require caller-provisioned services and are marked `external_integration`:

```bash
uv run --extra dev pytest -q \
  tests/integration/test_quick_query_integration.py -m external_integration
```

For `tests/gravitino`, set `GRAVITINO_URI` or `GRAVITINO_HOST` and `GRAVITINO_PORT`, plus `GRAVITINO_METALAKE`, `GRAVITINO_TEST_CATALOG`, `GRAVITINO_TEST_SCHEMA`, and `GRAVITINO_TEST_TABLE`. Set `GRAVITINO_USERNAME` and `GRAVITINO_PASSWORD` when authentication is required. Do not print credential-bearing connection strings.

The legacy runner remains available:

```bash
cd python/tests
uv run python run_all_tests.py --unit
uv run python run_all_tests.py --integration
```

It filters by pytest marker but does not install optional extras or automatically exclude the legacy quick-query entry. Prefer explicit pytest commands for release verification.

## Static checks and troubleshooting

```bash
cd python
uv run --extra dev ruff check .
```

Static checks do not replace tests. For import failures, install the relevant extras:

```bash
uv sync --extra dev --extra postgres --extra hive
```

For Docker failures, inspect the daemon, disk, ports, and logs; do not convert failures into skips or clear shared caches. For version failures, compare the image with `it-versions.json` rather than relaxing assertions. For Hive authentication, check PLAIN/NOSASL, binary/http, TLS CA, and server configuration; authentication failure must not fall back to NOSASL.

Before long runs, record the suite, coverage, code state, runtime, reason, result, and log path. See the [Python user guide](python-user-guide.md), [Python API](api/python-api.md), and [compatibility matrix](compatibility-matrix.md).
