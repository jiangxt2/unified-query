# Quickstart

Connect to a MySQL database and run a parameterized query in Scala, Java, or Python. The Go example lists visible schemas through the read-only metadata API.

## Install an SDK

````{only} sdk_preview
Use the source checkout corresponding to this documentation. From the repository root, install the JVM artifact into your local Maven repository or install the Python package into a Python 3.12+ virtual environment:

```bash
mvn -DskipTests install
python -m pip install ./python
```

For a Scala or Java application, use the Maven dependency below with version **{{ sdk_version }}**. For a Go application, run `go mod init` in your application directory if it has no module yet. Point the dependency at your checkout, then run `go mod tidy` after adding the example:

```bash
go mod edit -replace=github.com/jiangxt2/unified-query/go/v2=/path/to/unified-query/go
```
````

````{only} sdk_release
Use **{{ sdk_version }}** for the Maven dependency below. To install Python or Go, set `UQ_VERSION` to that same version, without a leading `v`. Run the Go command from an application directory with a `go.mod` file.

```bash
python -m pip install "unified-query==${UQ_VERSION}"
go get "github.com/jiangxt2/unified-query/go/v2@v${UQ_VERSION}"
```
````

Use JDK 11 for the JVM quickstarts and Scala 2.13 for the Scala application. Python requires 3.12 or later. Go requires 1.21 or later.

```xml
<dependency>
  <groupId>io.github.jiangxt2</groupId>
  <artifactId>unified-query</artifactId>
  <version>VERSION</version>
</dependency>
```

Replace `VERSION` with the version shown above.

## Configure the connection

Use a MySQL server and an existing database that your account can access. Set `MYSQL_HOST`, `MYSQL_PORT` (typically `3306`), `MYSQL_DATABASE`, `MYSQL_USERNAME`, and `MYSQL_PASSWORD` in the application's environment. See the [compatibility matrix](compatibility-matrix.md) for the verified service versions and production connection options.

## Scala

Run this object from a Scala application. It prints `42` and closes the connection pools before exiting.

```scala
import com.portofino.unifiedquery.config.MySQLConfig
import com.portofino.unifiedquery.connector.MySQLEngine
import com.portofino.unifiedquery.utils.EngineUtils

import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

object QuickstartScala extends App {
  val config = MySQLConfig(
    host = sys.env("MYSQL_HOST"),
    port = sys.env("MYSQL_PORT"),
    username = sys.env("MYSQL_USERNAME"),
    password = sys.env("MYSQL_PASSWORD"),
    database = sys.env("MYSQL_DATABASE")
  )
  EngineUtils.register(MySQLEngine, config)
  try {
    val rows = Await.result(
      EngineUtils.queryAsync(MySQLEngine, "SELECT ? AS value", Seq(42)),
      30.seconds
    )
    println(rows.head("value"))
  } finally {
    EngineUtils.closeAllPools()
  }
}
```

See the [Scala user guide](scala-user-guide.md) and [Scala API](api/scala-api.md).

## Java

Save this class as `QuickstartJava.java`. It prints a JSON array containing a row with `"value":42`.

```java
import com.portofino.unifiedquery.config.MySQLConfig;
import com.portofino.unifiedquery.connector.MySQLEngine$;
import com.portofino.unifiedquery.utils.EngineUtils;
import com.portofino.unifiedquery.utils.EngineUtilsJava;
import scala.Option;
import scala.collection.immutable.Map$;

public final class QuickstartJava {
    public static void main(String[] args) {
        MySQLConfig config = new MySQLConfig(
            System.getenv("MYSQL_HOST"), System.getenv("MYSQL_PORT"),
            System.getenv("MYSQL_USERNAME"), System.getenv("MYSQL_PASSWORD"),
            System.getenv("MYSQL_DATABASE"), "PREFERRED", 10000, 0, false,
            Option.empty(), Map$.MODULE$.empty(), Map$.MODULE$.empty());

        EngineUtilsJava.register(MySQLEngine$.MODULE$, config);
        try {
            String rows = EngineUtilsJava.query(
                MySQLEngine$.MODULE$, "SELECT ? AS value", new Object[] {42});
            System.out.println(rows);
        } finally {
            EngineUtils.closeAllPools();
        }
    }
}
```

See the [Java API](api/java-api.md).

## Python

This script prints `42`. The context manager closes the connection pools.

```python
import os

from unified_query.connectors.mysql import MysqlConnector
from unified_query.core.config import MySQLConfig
from unified_query.core.connection_pools import ConnectionPools

config = MySQLConfig(
    host=os.environ["MYSQL_HOST"],
    port=int(os.environ["MYSQL_PORT"]),
    username=os.environ["MYSQL_USERNAME"],
    password=os.environ["MYSQL_PASSWORD"],
    database=os.environ["MYSQL_DATABASE"],
)

with ConnectionPools() as pools:
    connector = MysqlConnector(config, pool_manager=pools)
    rows, _, _ = connector.execute_query("SELECT %s AS value", params=(42,))
    print(rows[0]["value"])
```

See the [Python user guide](python-user-guide.md) and [Python API](api/python-api.md).

## Go

Save this program as `main.go`. It prints the names of visible non-system MySQL databases, including the configured database. The resolver closes its connection pool when the function returns.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/jiangxt2/unified-query/go/v2"
	"github.com/jiangxt2/unified-query/go/v2/metadatafactory"
)

func listSchemas() error {
	port, err := strconv.Atoi(os.Getenv("MYSQL_PORT"))
	if err != nil {
		return fmt.Errorf("MYSQL_PORT must be an integer")
	}
	const catalog = "mysql"
	resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
		Mode: unifiedquery.DirectOnly,
		Direct: &unifiedquery.DirectMetadataConfig{
			Catalog:  catalog,
			Engine:   unifiedquery.EngineMySQL,
			Host:     os.Getenv("MYSQL_HOST"),
			Port:     port,
			Username: os.Getenv("MYSQL_USERNAME"),
			Password: os.Getenv("MYSQL_PASSWORD"),
			Database: os.Getenv("MYSQL_DATABASE"),
		},
	})
	if err != nil {
		return err
	}
	defer resolver.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := resolver.ListSchemas(ctx, catalog, false)
	if err != nil {
		return err
	}
	for _, schema := range result.Data {
		fmt.Println(schema.Name)
	}
	return nil
}

func main() {
	if err := listSchemas(); err != nil {
		log.Fatal(err)
	}
}
```

See the [Go API](api/go-api.md).
