# Release guide

Before publishing JVM, Python, or Go artifacts, confirm the target repository, coordinates, version, license, and publishing permissions. Use the same approved source commit for each SDK and verify each public installation separately.

## Maven Central publishing preparation

The JVM coordinates are `io.github.jiangxt2:unified-query`; confirm publishing permission for that namespace and the target version in the Central Portal before release. The `central-release` Maven profile publishes the ordinary library JAR with its declared dependencies, sources, Scala API documentation, and GPG signatures. The default Maven build continues to produce the existing shaded JAR.

Use Java 11 and configure a GPG signing key and the Central Portal user token in a local Maven `settings.xml` server named `central`. Keep credentials out of the repository. From the reviewed release commit, run `mvn -Pcentral-release verify`, inspect the artifacts and signatures, and verify consumption in a separate Maven project.

After explicit approval, `mvn -Pcentral-release -Dmaven.install.skip=true deploy` uploads a deployment to the Central Portal for validation without installing the release in the local Maven repository. Automatic publication is disabled; review the deployment in the Portal before separately approving publication. Confirm that the published coordinates and version can be resolved by a fresh consumer.

## Python publishing preparation

The Python package is named `unified-query`; its version is defined in `python/pyproject.toml`. Before publishing, confirm PyPI project ownership, version availability, and CI results for the release commit. Inspect the wheel and source distribution and verify installation and import in isolated environments.

Before the first release, configure a pending Trusted Publisher on PyPI with project name `unified-query`, owner `jiangxt2`, repository `unified-query`, workflow filename `python-publish.yml`, and environment `pypi`. For an existing project, configure a Trusted Publisher in the project settings. A pending publisher does not reserve the project name.

After merging the publishing workflow into the default branch, create and push a tag matching the package version (for example, `v2.1.0`) on the approved commit. Manually run `Python PyPI Publish` for that tag. The workflow checks the tag and version, builds and checks both distributions, and uploads them to PyPI with Trusted Publishing. After publication, install the version from PyPI and verify its import.

## Go publishing preparation

The Go SDK is in `go/` and uses the module path `github.com/jiangxt2/unified-query/go/v2`. A version tag must include the module subdirectory and major version: for example, version `v2.1.0` uses the Git tag `go/v2.1.0`. Confirm the final version, release commit, and validation results before creating or pushing the tag.

Use the same approved release commit as the Python and JVM SDKs. After the Go tag is public, verify the version from an isolated consumer with `go get github.com/jiangxt2/unified-query/go/v2@v2.1.0`, `go list -m`, and `go mod verify`. Use the public checksum database for the first download; `go mod verify` checks the downloaded module cache against its recorded hashes. Do not move an existing public version tag; correct an incorrect release with a new version.

## Documentation builds

Documentation lives under `docs/`. Use Python 3.12 to build both languages from the root of the checkout you want to preview. Build Chinese into the `zh/` directory of the English output so the language links work in the local preview.

```bash
python -m venv /tmp/unified-query-docs-venv
. /tmp/unified-query-docs-venv/bin/activate
python -m pip install -r docs/requirements.txt
python -m sphinx -W -b html -d /tmp/unified-query-doctrees/en docs /tmp/unified-query-docs-html
python -m sphinx -W -b html -D language=zh_CN -d /tmp/unified-query-doctrees/zh \
  docs /tmp/unified-query-docs-html/zh
```

Chinese translations are stored under `docs/locale/zh_CN/LC_MESSAGES/`. When updating the English docs, extract the current messages with `python -m sphinx -b gettext docs /tmp/unified-query-messages` and update the matching Chinese messages. Keep Markdown links and substitutions intact. Both builds use the same source code blocks.

Keep public API references and examples in the same change as the corresponding SDK behavior. Update the compatibility matrix when verified support changes. Use the Read the Docs pull request preview to check navigation, language links, and code blocks before merging.

Read the Docs builds `master` as `latest` and each verified release branch at its own versioned URL. Check `/en/latest/` and `/en/latest/zh/` after changes to the development site. Label unreleased features and link to the corresponding published documentation for each release.

## Release documentation

1. Verify the SDKs from Maven Central, PyPI, and the public Go module proxy. Record the version and source commit for all three.
2. Base `releases/X.Y.Z` on that SDK source commit. If the release commit predates the documentation build, backport the needed documentation and build files through a documentation-only PR. Keep the SDK release tags at their original commit.
3. Activate the verified release branch in Read the Docs. Review the version label, pinned installation instructions, four language examples, and compatibility matrix in both languages. Switch languages from a nested page to confirm that it opens the same page under the same release.
4. Verify the direct link to the new release and update the published-version link on the development site. Keep previous versioned documentation available.

To correct published documentation, open a documentation-only pull request against its release branch. Keep API examples and compatibility statements aligned with the published artifacts. Rebuild that branch and check the affected links and examples.
