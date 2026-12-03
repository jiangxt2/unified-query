# Get started

Install Unified Query **{{ sdk_version }}**. Choose the package for your runtime, then open its guide to run a Doris example.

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
