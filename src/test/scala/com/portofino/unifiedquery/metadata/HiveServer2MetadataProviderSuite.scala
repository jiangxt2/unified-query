package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.connector.{ConnectionPools, Engine, HiveEngine}
import com.portofino.unifiedquery.utils.JsonUtils
import com.zaxxer.hikari.HikariDataSource
import org.scalatest.funsuite.AnyFunSuite

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.net.{ConnectException, SocketTimeoutException}
import java.sql.{Connection, DatabaseMetaData, ResultSet, SQLDataException, SQLException, SQLTransientConnectionException, Types}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import javax.sql.rowset.{RowSetMetaDataImpl, RowSetProvider}
import scala.collection.mutable.ListBuffer

class HiveServer2MetadataProviderSuite extends AnyFunSuite {

  private case class ResultData(columns: Seq[(String, Int)], rows: Seq[Seq[AnyRef]])

  private class Fixture(
    schemas: String => ResultData,
    tables: (String, String) => ResultData,
    columns: (String, String) => ResultData,
    failure: Option[Throwable] = None,
    failures: Map[String, Throwable] = Map.empty,
    poolFailure: Option[Throwable] = None,
    resultFailures: Map[String, Throwable] = Map.empty,
    searchStringEscape: String = "\\"
  ) {
    val calls = ListBuffer.empty[(String, Seq[AnyRef])]
    val connectionClosed = new AtomicBoolean(false)
    val openedResults = ListBuffer.empty[ResultSet]
    val closedResults = new AtomicInteger(0)

    private val metadata = Proxy.newProxyInstance(
      getClass.getClassLoader,
      Array(classOf[DatabaseMetaData]),
      new InvocationHandler {
        override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
          val arguments = Option(args).map(_.toSeq).getOrElse(Seq.empty)
          calls += method.getName -> arguments
          failure.foreach(throw _)
          failures.get(method.getName).foreach(throw _)
          method.getName match {
            case "getSchemas" => result(schemas(arguments(1).asInstanceOf[String]))
            case "getTables" => result(tables(
              arguments(1).asInstanceOf[String], arguments(2).asInstanceOf[String]))
            case "getColumns" => result(columns(
              arguments(1).asInstanceOf[String], arguments(2).asInstanceOf[String]))
            case "getSearchStringEscape" => searchStringEscape
            case "getURL" | "isReadOnly" | "getPrimaryKeys" =>
              throw new AssertionError(s"Hive provider called unsupported method ${method.getName}")
            case "toString" => "HiveDatabaseMetaDataFixture"
            case other => throw new UnsupportedOperationException(
              s"Unexpected DatabaseMetaData method: $other")
          }
        }
      }
    ).asInstanceOf[DatabaseMetaData]

    private val connection = Proxy.newProxyInstance(
      getClass.getClassLoader,
      Array(classOf[Connection]),
      new InvocationHandler {
        override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef =
          method.getName match {
            case "getMetaData" => metadata
            case "close" => connectionClosed.set(true); null
            case "isClosed" => java.lang.Boolean.valueOf(connectionClosed.get())
            case "toString" => "HiveConnectionFixture"
            case other => throw new UnsupportedOperationException(s"Unexpected Connection method: $other")
          }
      }
    ).asInstanceOf[Connection]

    private val dataSource = new HikariDataSource {
      override def getConnection: Connection = connection
    }
    val pools: ConnectionPools = new ConnectionPools {
      override def getOrCreateDataSource(engine: Engine): HikariDataSource = {
        assert(engine == HiveEngine)
        poolFailure.foreach(throw _)
        dataSource
      }
    }

    private def result(data: ResultData): ResultSet = {
      val resultMetadata = new RowSetMetaDataImpl()
      resultMetadata.setColumnCount(data.columns.size)
      data.columns.zipWithIndex.foreach { case ((label, sqlType), index) =>
        resultMetadata.setColumnName(index + 1, label)
        resultMetadata.setColumnLabel(index + 1, label)
        resultMetadata.setColumnType(index + 1, sqlType)
      }
      val resultSet = RowSetProvider.newFactory().createCachedRowSet()
      resultSet.setMetaData(resultMetadata)
      data.rows.reverse.foreach { values =>
        resultSet.moveToInsertRow()
        values.zipWithIndex.foreach { case (value, index) => resultSet.updateObject(index + 1, value) }
        resultSet.insertRow()
        resultSet.moveToCurrentRow()
      }
      resultSet.beforeFirst()
      val tracked = Proxy.newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[ResultSet]),
        new InvocationHandler {
          override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
            if (method.getName == "close") closedResults.incrementAndGet()
            resultFailures.get(method.getName).foreach(throw _)
            try method.invoke(resultSet, Option(args).getOrElse(Array.empty[AnyRef]): _*)
            catch { case target: InvocationTargetException => throw target.getCause }
          }
        }
      ).asInstanceOf[ResultSet]
      openedResults += tracked
      tracked
    }
  }

  private val schemaColumns = Seq("table_schem" -> Types.VARCHAR)
  private val tableColumns = Seq(
    "table_schem" -> Types.VARCHAR,
    "table_name" -> Types.VARCHAR,
    "table_type" -> Types.VARCHAR,
    "remarks" -> Types.VARCHAR)
  private val columnColumns = Seq(
    "table_schem" -> Types.VARCHAR,
    "table_name" -> Types.VARCHAR,
    "column_name" -> Types.VARCHAR,
    "type_name" -> Types.VARCHAR,
    "nullable" -> Types.INTEGER,
    "ordinal_position" -> Types.INTEGER,
    "remarks" -> Types.VARCHAR,
    "column_def" -> Types.VARCHAR)

  private def standardFixture(columnRows: Seq[Seq[AnyRef]] = Seq(
    Seq("db_one", "items_2026", "id", "int", Int.box(0), Int.box(1), "identifier", null),
    Seq("db_one", "items_2026", "payload", "struct<a:int>", Int.box(1), Int.box(2), null, null),
    Seq("db_one", "items_2026", "region", "string", Int.box(2), Int.box(3), "partition", null)
  )): Fixture = new Fixture(
    _ => ResultData(schemaColumns,
      Seq(Seq("default"), Seq("db_one"), Seq("sys"), Seq("information_schema"))),
    (_, _) => ResultData(tableColumns, Seq(
      Seq("db_one", "items_2026", "MANAGED_TABLE", "items table"),
      Seq("db_one", "itemsX2026", "VIEW", "wrong fuzzy match"))),
    (_, _) => ResultData(columnColumns, columnRows))

  test("maps HiveServer2 catalogs, schemas, table/view and full column metadata") {
    val fixture = standardFixture()
    val provider = new HiveServer2MetadataProvider(fixture.pools, "hive_catalog")

    assert(provider.listCatalogs() == Seq(CatalogMetadata(
      "hive_catalog", "RELATIONAL", "hive",
      Map("engine" -> "hive", "database" -> "", "metadataTransport" -> "hiveserver2"))))
    assert(provider.getCatalogProperties("hive_catalog") ==
      Map("engine" -> "hive", "database" -> "", "metadataTransport" -> "hiveserver2"))
    assert(provider.listSchemas("hive_catalog").map(_.name) ==
      Seq("db_one", "default", "information_schema", "sys"))
    assert(provider.listSchemas("hive_catalog", includeSystemSchemas = false).map(_.name) ==
      Seq("db_one", "default"))

    val table = provider.loadTable("hive_catalog", "db_one", "items_2026")
    assert(table.tableType == "MANAGED_TABLE")
    assert(table.comment == "items table")
    assert(table.columns.map(_.name) == Seq("id", "payload", "region"))
    assert(table.columns.map(_.dataType) == Seq("int", "struct<a:int>", "string"))
    assert(table.columns.map(_.nullable) == Seq(false, true, true))
    assert(table.columns(1).comment.isEmpty)
    assert(table.columns(2).properties == Map("hiveNullable" -> "unknown"))
    assert(table.columns.forall(_.defaultValue.isEmpty))
    assert(table.partitionKeys.isEmpty)
    assert(table.partitions.isEmpty)

    val tableCall = fixture.calls.find(_._1 == "getTables").get._2
    assert(tableCall(1) == "db\\_one")
    assert(tableCall(2) == "items\\_2026")
    assert(tableCall(3) == null)
    val columnCall = fixture.calls.find(_._1 == "getColumns").get._2
    assert(columnCall(1) == "db\\_one")
    assert(columnCall(2) == "items\\_2026")
    assert(columnCall(3) == "%")
    assert(!fixture.calls.exists(call =>
      Set("getURL", "isReadOnly", "getPrimaryKeys").contains(call._1)))
    assert(fixture.connectionClosed.get())
    assert(fixture.closedResults.get() == fixture.openedResults.size)
  }

  test("empty metadata enumeration succeeds and empty search escape falls back to backslash") {
    val fixture = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq.empty),
      (_, _) => ResultData(columnColumns, Seq.empty),
      searchStringEscape = "")
    val provider = new HiveServer2MetadataProvider(fixture.pools, "catalog")

    assert(provider.listTables("catalog", "db_one").isEmpty)
    val tableCall = fixture.calls.find(_._1 == "getTables").get._2
    assert(tableCall(1) == "db\\_one")
    assert(tableCall(2) == "%")
  }

  test("nullable unknown and database privilege nulls survive JSON serialization") {
    val provider = new HiveServer2MetadataProvider(standardFixture().pools, "hive_catalog")
    val column = provider.loadTable("hive_catalog", "db_one", "items_2026").columns.last
    val columnJson = JsonUtils.mapper.readTree(JsonUtils.mapper.writeValueAsString(column))
    assert(columnJson.get("nullable").asBoolean())
    assert(columnJson.get("properties").get("hiveNullable").asText() == "unknown")

    val privileges = provider.listDatabasePrivileges("hive_catalog")
    assert(privileges.map(_.name) == Seq("db_one", "default"))
    val privilegeJson = JsonUtils.mapper.readTree(
      JsonUtils.mapper.writeValueAsString(privileges.head))
    Seq("canSelect", "canInsert", "canUpdate", "canDelete",
      "canCreateTable", "canCreateDistributedTable").foreach { field =>
      assert(privilegeJson.has(field) && privilegeJson.get(field).isNull)
    }
  }

  test("listTables keeps exact schema matches and table/view types") {
    val fixture = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(
        Seq("db_one", "base", "MANAGED_TABLE", null),
        Seq("db_one", "view_one", "VIEW", "view comment"),
        Seq("dbXone", "outside", "MANAGED_TABLE", null))),
      (_, _) => ResultData(columnColumns, Seq.empty))
    val provider = new HiveServer2MetadataProvider(fixture.pools, "catalog")

    val tables = provider.listTables("catalog", "db_one")
    assert(tables.map(table => table.name -> table.tableType) ==
      Seq("base" -> "MANAGED_TABLE", "view_one" -> "VIEW"))
    assert(tables.last.comment == "view comment")
  }

  test("invalid identifiers, missing schema and missing table have stable classifications") {
    val provider = new HiveServer2MetadataProvider(standardFixture().pools, "catalog")
    val invalid = intercept[MetadataProviderException] {
      provider.loadTable("catalog", "db_one", "items%")
    }
    assert(invalid.errorClass == MetadataInvalidRequestError)

    val missingSchema = intercept[MetadataProviderException] {
      provider.listTables("catalog", "missing")
    }
    assert(missingSchema.errorClass == MetadataNotFoundError)

    val missingTable = intercept[MetadataProviderException] {
      provider.loadTable("catalog", "db_one", "missing")
    }
    assert(missingTable.errorClass == MetadataNotFoundError)
  }

  test("invalid result schemas and values fail with MAPPING instead of partial metadata") {
    val missingType = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns.filterNot(_._1 == "table_type"),
        Seq(Seq("db_one", "items_2026", null))),
      (_, _) => ResultData(columnColumns, Seq.empty))
    val nullType = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(Seq("db_one", "items_2026", null, null))),
      (_, _) => ResultData(columnColumns, Seq.empty))
    val invalidNullable = standardFixture(Seq(
      Seq("db_one", "items_2026", "id", "int", Int.box(7), Int.box(1), null, null)))
    val duplicateOrdinal = standardFixture(Seq(
      Seq("db_one", "items_2026", "id", "int", Int.box(0), Int.box(1), null, null),
      Seq("db_one", "items_2026", "name", "string", Int.box(1), Int.box(1), null, null)))
    val nullSchema = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq(null))),
      (_, _) => ResultData(tableColumns, Seq.empty),
      (_, _) => ResultData(columnColumns, Seq.empty))
    val nonIntegralOrdinal = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(
        Seq("db_one", "items_2026", "MANAGED_TABLE", null))),
      (_, _) => ResultData(
        columnColumns.map {
          case ("ordinal_position", _) => "ordinal_position" -> Types.JAVA_OBJECT
          case value => value
        },
        Seq(Seq("db_one", "items_2026", "id", "int", Int.box(1),
          Double.box(1.7), null, null))))
    val nonStringTableName = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(
        tableColumns.map {
          case ("table_name", _) => "table_name" -> Types.JAVA_OBJECT
          case value => value
        },
        Seq(Seq("db_one", Array[Byte](1, 2), "MANAGED_TABLE", null))),
      (_, _) => ResultData(columnColumns, Seq.empty))
    val duplicateExactTable = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(
        Seq("db_one", "items_2026", "MANAGED_TABLE", null),
        Seq("db_one", "items_2026", "MANAGED_TABLE", null))),
      (_, _) => ResultData(columnColumns, Seq.empty))

    Seq(missingType, nullType, invalidNullable, duplicateOrdinal,
      nullSchema, nonIntegralOrdinal, nonStringTableName, duplicateExactTable).foreach { fixture =>
      val error = intercept[MetadataProviderException] {
        new HiveServer2MetadataProvider(fixture.pools, "catalog")
          .loadTable("catalog", "db_one", "items_2026")
      }
      assert(error.errorClass == MetadataMappingError)
      assert(fixture.connectionClosed.get())
      assert(fixture.closedResults.get() == fixture.openedResults.size)
    }
  }

  test("JDBC data conversion failure is MAPPING while transport failures remain infrastructure errors") {
    val dataFailure = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq.empty),
      (_, _) => ResultData(columnColumns, Seq.empty),
      resultFailures = Map("getObject" -> new SQLDataException("bad value", "22018")))
    val mappingError = intercept[MetadataProviderException] {
      new HiveServer2MetadataProvider(dataFailure.pools, "catalog").listSchemas("catalog")
    }
    assert(mappingError.errorClass == MetadataMappingError)

    val networkFailure = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq.empty),
      (_, _) => ResultData(columnColumns, Seq.empty),
      resultFailures = Map("getObject" -> new SQLException("link lost", "08S01")))
    val networkError = intercept[MetadataProviderException] {
      new HiveServer2MetadataProvider(networkFailure.pools, "catalog").listSchemas("catalog")
    }
    assert(networkError.errorClass == MetadataNetworkError)
  }

  test("SQL NULL nullable is preserved as explicit Hive unknown") {
    val fixture = standardFixture(Seq(
      Seq("db_one", "items_2026", "id", "int", null, Int.box(1), null, null)))
    val column = new HiveServer2MetadataProvider(fixture.pools, "catalog")
      .loadTable("catalog", "db_one", "items_2026").columns.head

    assert(column.nullable)
    assert(column.properties == Map("hiveNullable" -> "unknown"))
  }

  test("Hive 3.1.3 decimal qualifiers restore precision and scale") {
    val qualifiedColumns = columnColumns ++ Seq(
      "column_size" -> Types.INTEGER,
      "decimal_digits" -> Types.INTEGER)
    val fixture = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(
        Seq("db_one", "items_2026", "MANAGED_TABLE", null))),
      (_, _) => ResultData(qualifiedColumns, Seq(Seq(
        "db_one", "items_2026", "amount", "DECIMAL", Int.box(1), Int.box(1),
        null, null, Int.box(18), Int.box(2)))))

    val column = new HiveServer2MetadataProvider(fixture.pools, "catalog")
      .loadTable("catalog", "db_one", "items_2026").columns.head
    assert(column.dataType == "DECIMAL(18,2)")
  }

  test("missing or invalid decimal qualifiers fail closed as MAPPING") {
    val missing = standardFixture(Seq(
      Seq("db_one", "items_2026", "amount", "DECIMAL", Int.box(1), Int.box(1), null, null)))
    val qualifiedColumns = columnColumns ++ Seq(
      "column_size" -> Types.INTEGER,
      "decimal_digits" -> Types.INTEGER)
    val invalid = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(
        Seq("db_one", "items_2026", "MANAGED_TABLE", null))),
      (_, _) => ResultData(qualifiedColumns, Seq(Seq(
        "db_one", "items_2026", "amount", "DECIMAL", Int.box(1), Int.box(1),
        null, null, Int.box(0), Int.box(1)))))

    Seq(missing, invalid).foreach { fixture =>
      val error = intercept[MetadataProviderException] {
        new HiveServer2MetadataProvider(fixture.pools, "catalog")
          .loadTable("catalog", "db_one", "items_2026")
      }
      assert(error.errorClass == MetadataMappingError)
    }
  }

  test("listPartitions is explicitly unavailable") {
    val provider = new HiveServer2MetadataProvider(standardFixture().pools, "catalog")
    val error = intercept[MetadataProviderException] {
      provider.listPartitions("catalog", "db_one", "items_2026", 10)
    }
    assert(error.errorClass == MetadataUnavailableError)
  }

  test("JDBC failures are classified and close the borrowed connection") {
    val fixture = new Fixture(
      _ => ResultData(schemaColumns, Seq.empty),
      (_, _) => ResultData(tableColumns, Seq.empty),
      (_, _) => ResultData(columnColumns, Seq.empty),
      Some(new SQLException("authentication failed", "28000")))
    val error = intercept[MetadataProviderException] {
      new HiveServer2MetadataProvider(fixture.pools, "catalog").listSchemas("catalog")
    }
    assert(error.errorClass == MetadataAuthenticationError)
    assert(fixture.connectionClosed.get())
  }

  test("generic GetColumns SQLState 42000 remains fail-closed UNKNOWN") {
    val fixture = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(
        Seq("db_one", "items_2026", "MANAGED_TABLE", null))),
      (_, _) => ResultData(columnColumns, Seq.empty),
      failures = Map("getColumns" -> new SQLException("denied", "42000")))

    val error = intercept[MetadataProviderException] {
      new HiveServer2MetadataProvider(fixture.pools, "catalog")
        .loadTable("catalog", "db_one", "items_2026")
    }
    assert(error.errorClass == MetadataUnknownError)
    assert(!error.errorClass.allowsFallback)
    assert(fixture.connectionClosed.get())
    assert(fixture.closedResults.get() == fixture.openedResults.size)
  }

  test("nested fail-closed SQLState is not promoted by a transport wrapper") {
    val permission = new SQLException("server denied metadata", "42000")
    val transport = new SQLException("fetch failed", "08S01", permission)
    val fixture = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(
        Seq("db_one", "items_2026", "MANAGED_TABLE", null))),
      (_, _) => ResultData(columnColumns, Seq.empty),
      failures = Map("getColumns" -> transport))

    val error = intercept[MetadataProviderException] {
      new HiveServer2MetadataProvider(fixture.pools, "catalog")
        .loadTable("catalog", "db_one", "items_2026")
    }
    assert(error.errorClass == MetadataUnknownError)
    assert(!error.errorClass.allowsFallback)
  }

  test("Hive 3.1.3 remote access-control cause is PERMISSION when SQLState is absent") {
    // HiveSQLException reconstructs this exact RuntimeException marker when the
    // remote server exception class is absent from the standalone JDBC jar.
    val permission = new RuntimeException(
      "org.apache.hadoop.hive.ql.security.authorization.plugin." +
        "HiveAccessControlException:server denied metadata")
    val transport = new SQLException("Error retrieving next row", null, permission)
    val fixture = new Fixture(
      _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
      (_, _) => ResultData(tableColumns, Seq(
        Seq("db_one", "items_2026", "MANAGED_TABLE", null))),
      (_, _) => ResultData(columnColumns, Seq.empty),
      failures = Map("getColumns" -> transport))

    val error = intercept[MetadataProviderException] {
      new HiveServer2MetadataProvider(fixture.pools, "catalog")
        .loadTable("catalog", "db_one", "items_2026")
    }
    assert(error.errorClass == MetadataPermissionError)
    assert(!error.errorClass.allowsFallback)
  }

  test("Hive 4.2 GetColumns denial is classified without broadening other errors") {
    Seq("GET_COLUMNS" -> MetadataPermissionError, "GET_TABLES" -> MetadataUnknownError)
      .foreach { case (operation, expected) =>
        val message = "org.apache.hive.service.cli.HiveSQLException: Permission denied: " +
          "Principal [name=hiveuser, type=USER] does not have following privileges " +
          s"for operation $operation [[SELECT] on Object [type=TABLE_OR_VIEW, name=hive.db.items]]"
        val fixture = new Fixture(
          _ => ResultData(schemaColumns, Seq(Seq("db_one"))),
          (_, _) => ResultData(tableColumns, Seq(Seq("db_one", "items_2026", "MANAGED_TABLE", null))),
          (_, _) => ResultData(columnColumns, Seq.empty),
          failures = Map("getColumns" -> new SQLException(message)))

        val error = intercept[MetadataProviderException] {
          new HiveServer2MetadataProvider(fixture.pools, "catalog")
            .loadTable("catalog", "db_one", "items_2026")
        }
        assert(error.errorClass == expected)
        assert(!error.errorClass.allowsFallback)
      }
  }

  test("connection wrappers classify nested infrastructure roots and redact JDBC URIs") {
    val failures = Seq(
      new RuntimeException("pool failed", new ConnectException("refused")) -> MetadataNetworkError,
      new SQLTransientConnectionException("borrow failed", null,
        new SocketTimeoutException("timed out")) -> MetadataTimeoutError,
      new SQLException("communication link failure", "08S01") -> MetadataNetworkError,
      new RuntimeException("wrapped invalid data",
        new SQLException("invalid value", "22018")) -> MetadataMappingError,
      new RuntimeException("wrapped missing object",
        new SQLException("table missing", "42S02")) -> MetadataNotFoundError,
      new RuntimeException("pool failed",
        new SQLException("invalid credentials", "28000")) -> MetadataAuthenticationError)

    failures.foreach { case (failure, expected) =>
      val fixture = new Fixture(
        _ => ResultData(schemaColumns, Seq.empty),
        (_, _) => ResultData(tableColumns, Seq.empty),
        (_, _) => ResultData(columnColumns, Seq.empty),
        poolFailure = Some(failure))
      val error = intercept[MetadataProviderException] {
        new HiveServer2MetadataProvider(fixture.pools, "catalog").listSchemas("catalog")
      }
      assert(error.errorClass == expected)
      assert(error.getCause eq failure)
    }

    val exposed = new RuntimeException(
      "Failed jdbc:hive2://secret-host:10000/default;user=alice;password=secret value " +
        "still-secret")
    val fixture = new Fixture(
      _ => ResultData(schemaColumns, Seq.empty),
      (_, _) => ResultData(tableColumns, Seq.empty),
      (_, _) => ResultData(columnColumns, Seq.empty),
      poolFailure = Some(exposed))
    val redacted = intercept[MetadataProviderException] {
      new HiveServer2MetadataProvider(fixture.pools, "catalog").listSchemas("catalog")
    }
    assert(redacted.getMessage.contains("jdbc:***"))
    assert(!redacted.getMessage.contains("secret-host"))
    assert(!redacted.getMessage.contains("alice"))
    assert(!redacted.getMessage.contains("secret"))
    assert(!redacted.getMessage.contains("still-secret"))
    assert(redacted.getCause eq exposed)
  }
}
