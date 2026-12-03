# Agent Instructions for Unified Query

## Project overview

Unified Query provides database operations for Doris, ClickHouse, MySQL, PostgreSQL, and HiveServer2. Scala/Java and Python expose query and engine-specific write capabilities. The Go SDK exposes read-only metadata. Gravitino is a metadata source. See the [README](README.md) and [compatibility matrix](docs/compatibility-matrix.md) for supported operations and service versions.

| Area | Entry points |
| --- | --- |
| Scala/Java | `src/main/scala/com/portofino/unifiedquery/`, `src/main/java/`, and `pom.xml` |
| Python | `python/unified_query/`, `python/tests/`, and `python/pyproject.toml` |
| Go | `go/` for the SDK and `go/sqlmetadata/integration/` for the separate integration module |
| Tests and contracts | `src/test/`, `src/hive/test/`, `testdata/`, `it-versions.json`, and [language CI](.github/workflows/ci.yml) |

## Architecture and compatibility

- Keep shared metadata behavior consistent across Scala/Java, Python, and Go. Reuse the existing provider, resolver, and factory boundaries. Preserve routing modes, error categories, and the documented conditions for direct fallback. Authentication and authorization failures must remain visible to callers. Keep unknown privileges distinct from denied privileges.
- Keep SDK behavior within each engine's documented capabilities. Reuse existing dialect, connector, and connection-pool code. Keep query estimates distinct from metrics measured during execution.
- Bind SQL values as parameters and validate identifiers through the existing helpers. Keep credentials and unsanitized connection strings out of logs, exceptions, and examples. Resolve direct credentials from explicit configuration.
- When changing a public API, update the corresponding [language reference](docs/api/) and affected examples in the same change. Add a test for the public behavior, including relevant error or compatibility cases. For a shared metadata change, check all affected language implementations and the [compatibility matrix](docs/compatibility-matrix.md).

## Documentation and releases

- Publish documentation matching each released version, and preserve documentation for previous releases. Do not maintain or publish documentation for the `master` branch.
- Verify SDK capabilities, installation versions, configuration, examples, and compatibility claims against the corresponding release's source, artifacts, and test evidence. State each service version's validated scope without presenting a tested version as an API version restriction.
- Keep English and Simplified Chinese documentation aligned and provide language switching. A page reload when switching languages is acceptable.
- Provide a useful home page and a standalone getting-started page with Java, Python, and Go SDK installation examples. Organize the guides around each SDK's capabilities and common calls; keep page sections expanded in the left navigation.
- Make examples complete and runnable, with required services, data, imports, dependencies, and environment variables explained. Use Doris for data-engine query examples. Place the shared Gravitino demo setup in the Go metadata guide and link to it from other guides when needed.
- Keep content concise and use tables, bullet points, and code blocks to aid scanning. Avoid standalone Scala, core concepts, feature, reference, JVM project configuration, Gravitino metadata, and connection-pool pages; incorporate necessary material into the SDK guides. Omit contribution and RoaringBitmap bulk-insertion content from the documentation site, and do not show a yellow notice bar.
- Before each release, verify both language builds, internal links and anchors, affected examples, and the versioned Read the Docs build and language entry points. Report real-service and mocked verification accurately. Visual review can be performed by the user without screenshot confirmation.

## Build and test

Use Maven with JDK 11 for the JVM baseline, uv with Python 3.12 or newer, and Go 1.21 or newer. Consult [language CI](.github/workflows/ci.yml) for the full version matrix. Run commands from the checkout root unless a subshell selects the module directory.

```bash
mvn --batch-mode --no-transfer-progress test
(cd python && uv sync --locked --extra dev --extra postgres --extra hive)
(cd python && uv run --locked --no-sync ruff check .)
(cd go && go test -mod=readonly ./...)
```

Language CI includes Kyuubi unit tests on JDK 11, Python 3.12, and Python 3.13. Follow the [Kyuubi guide](docs/guides/kyuubi-submission.md) to run integration tests against Kyuubi and Spark.

For changes to database behavior, run the affected real-service tests using the versions in `it-versions.json`. JVM entry points include `mvn test -Pintegration` and `mvn test -Phive,hive-integration`. Use the [Python test guide](docs/python-tests-guide.md), [Go test documentation](go/README.md), and [integration workflow](.github/workflows/integration.yml) to select the matching suite. Record the test scope, commands, and results.

## Pull request precheck

Work from a dedicated feature worktree and respect applicable workspace approval rules. Before requesting review, read the full diff, confirm each changed behavior has appropriate test evidence, and include the commands and results in the [PR template](.github/PULL_REQUEST_TEMPLATE.md). Use `git commit -s` when committing.

```bash
python3 scripts/pr-precheck.py
```

The default base is the locally available `origin/master`. Pass `--base <ref>` to select a different local target ref. The precheck inspects changes since the merge base, including staged, unstaged, and non-ignored untracked files. It checks whitespace and `Signed-off-by` trailers on non-merge branch commits. It runs Ruff, Go formatting, script syntax, and Python lockfile checks when their corresponding files change. Prepare Ruff with the `uv sync` command above for Python SDK changes.

Stage the intended versions when a checked file has both staged or committed changes and unstaged edits. Stage related Python project and lockfile changes together. Run the precheck from a clean worktree to validate the commit you plan to push. Use the existing build and test commands above to validate changed behavior.
