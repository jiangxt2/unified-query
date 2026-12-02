# Release guide

The public release process is not yet defined. Before publishing Maven, Python, or Go artifacts, confirm the target repository, coordinates, version, license, and publishing permissions, then validate the artifacts and consumption from the release source.

## Python publishing preparation

The Python package is named `unified-query-api`; its version is defined in `python/pyproject.toml`. Before publishing, confirm PyPI project ownership, version availability, and CI results for the release commit. Inspect the wheel and source distribution and verify installation and import in isolated environments.

Before the first release, configure a pending Trusted Publisher on PyPI with owner `jiangxt2`, repository `unified-query`, workflow filename `python-publish.yml`, and environment `pypi`. For an existing project, configure a Trusted Publisher in the project settings. A pending publisher does not reserve the project name.

After merging the publishing workflow into the default branch, create and push a tag matching the package version (for example, `v2.1.0`) on the approved commit. Manually run `Python PyPI Publish` for that tag. The workflow checks the tag and version, builds and checks both distributions, and uploads them to PyPI with Trusted Publishing. After publication, install the version from PyPI and verify its import.

## Go publishing preparation

The Go SDK is in `go/` and uses the module path `github.com/jiangxt2/unified-query/go/v2`. A version tag must include the module subdirectory and major version: for example, version `v2.1.0` uses the Git tag `go/v2.1.0`. Confirm the final version, release commit, and validation results before creating or pushing the tag.

Use the same approved release commit as the Python and JVM SDKs. After the Go tag is public, verify the version from an isolated consumer with `go get github.com/jiangxt2/unified-query/go/v2@v2.1.0`, `go list -m`, and `go mod verify`. Use the public checksum database for the first download; `go mod verify` checks the downloaded module cache against its recorded hashes. Do not move an existing public version tag; correct an incorrect release with a new version.
