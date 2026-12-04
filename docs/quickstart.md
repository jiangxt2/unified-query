# Get started

Use the published SDK 2.1.0 for the Doris examples below. To try unreleased features, [build the SDK from source](#build-from-source).

(configure-the-connection)=
## Install an SDK

(jvm)=
(jvm-project)=
(scala)=
(java)=
### Scala and Java (JVM)

Use JDK 11 and Maven. Scala applications use Scala 2.13. Add this dependency to `pom.xml`.

```xml
<dependency>
  <groupId>io.github.jiangxt2</groupId>
  <artifactId>unified-query</artifactId>
  <version>2.1.0</version>
</dependency>
```

[Run a Java query](java-user-guide.md#query-doris) · [Scala API](api/scala-api.md)

### Python

In a Python 3.12+ virtual environment, install the package from PyPI.

```bash
python -m pip install unified-query==2.1.0
```

For PostgreSQL or HiveServer2, install the corresponding extra.

```bash
python -m pip install "unified-query[postgres]==2.1.0"
python -m pip install "unified-query[hive]==2.1.0"
```

[Run a Python query](python-user-guide.md#query-doris)

### Go

Use Go 1.21 or later. In a new directory, initialize a module and install the SDK. In an existing module, run only `go get`.

```bash
go mod init example.com/doris
go get github.com/jiangxt2/unified-query/go/v2@v2.1.0
```

[Read table columns with Go](go-user-guide.md#read-table-columns)

## Build from source

Check out `master`. Run the JVM and Python commands from the repository root.

```bash
git clone --branch master https://github.com/jiangxt2/unified-query.git
cd unified-query
export UQ_SOURCE="$PWD"
```

| SDK | Development checkout |
| --- | --- |
| JVM | Use an isolated local Maven repository to keep the development artifact separate from SDK 2.1.0. Pass the same `-Dmaven.repo.local` option and the version in the source `pom.xml` when running the Java example. |
| Python | Install the source package inside a Python 3.12+ virtual environment. |
| Go | Save the example in a Go module, then replace the SDK dependency with the source checkout. If the directory has no module, run `go mod init example.com/doris` first. |

```bash
# JVM
export UQ_MAVEN_REPO="$(mktemp -d)"
mvn -Dmaven.repo.local="$UQ_MAVEN_REPO" -DskipTests install

# Python
python -m pip install ./python
```

```bash
# Go (from the example directory)
go mod edit -replace "github.com/jiangxt2/unified-query/go/v2=$UQ_SOURCE/go"
go mod tidy
```
