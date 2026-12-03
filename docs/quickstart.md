# Quickstart

Query paid order IDs with Scala, Java, or Python. Use Go to inspect the same MySQL table.

## Install an SDK

Set `UQ_VERSION` to **{{ sdk_version }}**, without a leading `v`. Activate a Python 3.12+ virtual environment before installing the package.

```bash
python -m pip install "unified-query==${UQ_VERSION}"
```

For Go, run the following from a new application directory. In an existing module, use its `go.mod` and run the `go get` command.

```bash
go mod init example.com/orders
go get "github.com/jiangxt2/unified-query/go/v2@v${UQ_VERSION}"
```
Use JDK 11 and Maven for JVM examples, Python 3.12 or later for Python, and Go 1.21 or later for Go.

## Configure the connection

Use a MySQL server and an empty database. Export `MYSQL_HOST`, `MYSQL_PORT` (usually `3306`), `MYSQL_DATABASE`, `MYSQL_USERNAME`, and `MYSQL_PASSWORD`. Setup needs table creation and insertion privileges. The examples need read or metadata access.

Use the MySQL command-line client to connect to the example database. It prompts for the password.

```bash
mysql --host="$MYSQL_HOST" --port="$MYSQL_PORT" \
  --user="$MYSQL_USERNAME" --password "$MYSQL_DATABASE"
```

Run this SQL once in that database.

```sql
CREATE TABLE orders (
    id INT PRIMARY KEY,
    status VARCHAR(16) NOT NULL
);

INSERT INTO orders (id, status) VALUES
    (101, 'paid'),
    (102, 'pending'),
    (103, 'paid');
```

See the [compatibility matrix](compatibility-matrix.md) for verified service versions and connection options.

(jvm)=
## JVM project

Save this `pom.xml` in a new Maven project for either JVM example. Run the subsequent Maven commands from that project directory.

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>example</groupId>
  <artifactId>unified-query-orders</artifactId>
  <version>1.0.0</version>
  <properties>
    <maven.compiler.release>11</maven.compiler.release>
  </properties>
  <dependencies>
    <dependency>
      <groupId>io.github.jiangxt2</groupId>
      <artifactId>unified-query</artifactId>
      <version>${uq.version}</version>
    </dependency>
  </dependencies>
  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.13.0</version>
      </plugin>
      <plugin>
        <groupId>net.alchim31.maven</groupId>
        <artifactId>scala-maven-plugin</artifactId>
        <version>4.9.2</version>
        <configuration>
          <scalaVersion>2.13.12</scalaVersion>
          <sendJavaToScalac>false</sendJavaToScalac>
        </configuration>
        <executions>
          <execution>
            <goals>
              <goal>compile</goal>
            </goals>
          </execution>
        </executions>
      </plugin>
      <plugin>
        <groupId>org.codehaus.mojo</groupId>
        <artifactId>exec-maven-plugin</artifactId>
        <version>3.5.1</version>
      </plugin>
    </plugins>
  </build>
</project>
```

## Scala

Save as `src/main/scala/QuickstartScala.scala`. It queries asynchronously and closes the pools on exit.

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
    val sql = "SELECT id FROM orders WHERE status = ? ORDER BY id"
    val rows = Await.result(
      EngineUtils.queryAsync(MySQLEngine, sql, Seq("paid")),
      30.seconds
    )
    println(rows.map(_("id")).mkString(", "))
  } finally {
    EngineUtils.closeAllPools()
  }
}
```

```bash
mvn -Duq.version="$UQ_VERSION" compile exec:java -Dexec.mainClass=QuickstartScala
```

The query prints `101, 103`.

## Java

Save as `src/main/java/QuickstartJava.java`.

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
            String sql = "SELECT id FROM orders WHERE status = ? ORDER BY id";
            String rows = EngineUtilsJava.query(
                MySQLEngine$.MODULE$, sql, new Object[] {"paid"});
            System.out.println(rows);
        } finally {
            EngineUtils.closeAllPools();
        }
    }
}
```

```bash
mvn -Duq.version="$UQ_VERSION" compile exec:java -Dexec.mainClass=QuickstartJava
```

The query prints the following JSON.

```json
[
  {"id": 101},
  {"id": 103}
]
```

## Python

Save as `orders.py`. `%s` binds parameters, and the context manager closes the pools.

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

sql = (
    "SELECT id FROM orders "
    "WHERE status = %s ORDER BY id"
)

with ConnectionPools() as pools:
    connector = MysqlConnector(
        config, pool_manager=pools
    )
    rows, _, _ = connector.execute_query(
        sql, params=("paid",)
    )
    print([row["id"] for row in rows])
```

```bash
python orders.py
```

The query prints `[101, 103]`.

## Go

Save as `main.go` in your Go module. The resolver reads the orders table's columns and closes its pool on return.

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

func inspectOrders() error {
	port, err := strconv.Atoi(os.Getenv("MYSQL_PORT"))
	if err != nil {
		return fmt.Errorf("MYSQL_PORT must be an integer")
	}
	const catalog = "mysql"
	database := os.Getenv("MYSQL_DATABASE")
	resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
		Mode: unifiedquery.DirectOnly,
		Direct: &unifiedquery.DirectMetadataConfig{
			Catalog:  catalog,
			Engine:   unifiedquery.EngineMySQL,
			Host:     os.Getenv("MYSQL_HOST"),
			Port:     port,
			Username: os.Getenv("MYSQL_USERNAME"),
			Password: os.Getenv("MYSQL_PASSWORD"),
			Database: database,
		},
	})
	if err != nil {
		return err
	}
	defer resolver.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := resolver.ListColumns(ctx, catalog, database, "orders")
	if err != nil {
		return err
	}
	for _, column := range result.Data {
		fmt.Printf("%s %s\n", column.Name, column.DataType)
	}
	return nil
}

func main() {
	if err := inspectOrders(); err != nil {
		log.Fatal(err)
	}
}
```

```bash
go mod tidy
go run .
```

The program prints the column names and the SDK's normalized types.

```text
id integer
status varchar(16)
```
