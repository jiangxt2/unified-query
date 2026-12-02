# Unified Query documentation

Unified Query connects applications to Doris, ClickHouse, MySQL, PostgreSQL, and HiveServer2. Use Scala, Java, or Python to run SQL and perform engine-specific writes. Use any of the SDKs, including Go, to inspect metadata.

```{only} sdk_preview
This preview reflects the source checkout. Use the checkout to try the APIs described here.
```

```{only} sdk_release
This documentation applies to Unified Query **{{ sdk_version }}**.
```

- [Quickstart](quickstart.md) walks through a first query or metadata request.
- [Key concepts](concepts.md) explains how to choose an SDK and an execution path.
- [Compatibility](compatibility-matrix.md) lists tested service versions and operation limits.

## User guides

- [Run queries in Scala](scala-user-guide.md) or [Python](python-user-guide.md).
- [Configure and close connection pools](guides/connection-pool.md).
- [Submit Spark applications and SQL through Kyuubi](guides/kyuubi-submission.md).

## API reference

[Scala](api/scala-api.md) · [Java](api/java-api.md) · [Python](api/python-api.md) · [Go](api/go-api.md)

```{toctree}
:caption: Get started
:hidden:

quickstart
Concepts <concepts>
Compatibility <compatibility-matrix>
```

```{toctree}
:caption: User guides
:hidden:

Scala guide <scala-user-guide>
Python guide <python-user-guide>
guides/connection-pool
Kyuubi submission <guides/kyuubi-submission>
guides/roaringbitmap
```

```{toctree}
:caption: API reference
:hidden:

Scala API <api/scala-api>
Java API <api/java-api>
Python API <api/python-api>
Go API <api/go-api>
```

```{toctree}
:caption: Contribute
:hidden:

Python tests <python-tests-guide>
guides/release
```
