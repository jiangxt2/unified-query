# Release guide

The public release process is not yet defined. Before publishing Maven, Python, or Go artifacts, confirm the target repository, coordinates, version, license, and publishing permissions, then validate the artifacts and consumption from the release source.

## Python publishing preparation

The Python package is named `unified-query-api`; its version is defined in `python/pyproject.toml`. Before publishing, confirm PyPI project ownership, version availability, and CI results for the release commit. Inspect the wheel and source distribution and verify installation and import in isolated environments.

Before the first release, configure a pending Trusted Publisher on PyPI with owner `jiangxt2`, repository `unified-query`, workflow filename `python-publish.yml`, and environment `pypi`. For an existing project, configure a Trusted Publisher in the project settings. A pending publisher does not reserve the project name.

After merging the publishing workflow into the default branch, create and push a tag matching the package version (for example, `v2.1.0`) on the approved commit. Manually run `Python PyPI Publish` for that tag. The workflow checks the tag and version, builds and checks both distributions, and uploads them to PyPI with Trusted Publishing. After publication, install the version from PyPI and verify its import.

The Go SDK is in `go/` and uses the module path `github.com/jiangxt2/unified-query/go/v2`. Go version tags must match the module subdirectory and major version. Confirm the version and validation results before creating a tag or publishing artifacts.
