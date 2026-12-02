package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.connector.{ConnectionPools, DorisEngine, Engine}
import com.zaxxer.hikari.HikariDataSource
import org.scalatest.funsuite.AnyFunSuite

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.sql.{Connection, ResultSet, SQLException, SQLTimeoutException, Statement}
import java.util.concurrent.CopyOnWriteArrayList
import javax.sql.rowset.{RowSetMetaDataImpl, RowSetProvider}
import scala.jdk.CollectionConverters._

class DorisInstanceMetadataProviderSuite extends AnyFunSuite {

  test("Doris identifier quoting accepts server-valid names and rejects controls") {
    assert(DorisInstanceMetadataProvider.quoteSegment("销售.明细 `2026`", "database") ==
      "`销售.明细 ``2026```" )
    assert(DorisInstanceMetadataProvider.qualifiedName("space db", "table.name") ==
      "`internal`.`space db`.`table.name`")
    Seq[String](null, "", "bad\u0000name", "bad\nname", "bad\u007fname").foreach { value =>
      val error = intercept[MetadataProviderException] {
        DorisInstanceMetadataProvider.quoteSegment(value, "database")
      }
      assert(error.errorClass == MetadataInvalidRequestError)
    }
  }

  test("Doris instance scalar types normalize without corrupting complex types") {
    val values = Map(
      "BOOLEAN" -> "boolean",
      "TINYINT(1)" -> "boolean",
      "TINYINT(4)" -> "byte",
      "SMALLINT(6)" -> "short",
      "INT(11)" -> "integer",
      "BIGINT(20)" -> "long",
      "DECIMALV3(18, 2)" -> "decimal(18,2)",
      "DATETIME" -> "timestamp(0)",
      "DATETIMEV2(0)" -> "timestamp(0)",
      "DATETIME(6)" -> "timestamp(6)",
      "DATETIMEV2(6)" -> "timestamp(6)",
      "VARCHAR(32)" -> "varchar(32)",
      "TEXT" -> "string",
      "ARRAY<INT>" -> "ARRAY<INT>",
      "MAP<STRING,INT>" -> "MAP<STRING,INT>",
      "STRUCT<a:INT>" -> "STRUCT<a:INT>")
    values.foreach { case (input, expected) =>
      assert(DorisInstanceMetadataProvider.normalizeType(input) == expected)
    }
  }

  test("Doris SHOW GRANTS expands only database-wide Select and Load privileges") {
    val row = DorisRow(
      "GlobalPrivs" -> null,
      "CatalogPrivs" -> "internal: Select_priv; internal: Usage_priv",
      "DatabasePrivs" ->
        "internal.sales.eu: Load_priv; internal.sales.eu: Select_priv; external.other: Load_priv",
      "TablePrivs" -> "internal.table_only.events: Select_priv")
    val values = DorisInstanceMetadataProvider.databasePrivileges(
      "catalog", Seq("sales.eu", "table_only"), row)

    val sales = values.find(_.name == "sales.eu").get
    assert(sales.canSelect.contains(true))
    assert(sales.canInsert.contains(true))
    assert(sales.canUpdate.contains(true))
    assert(sales.canDelete.contains(true))
    assert(sales.canCreateTable.isEmpty)
    assert(sales.canCreateDistributedTable.isEmpty)

    val tableOnly = values.find(_.name == "table_only").get
    assert(tableOnly.canSelect.contains(true), "catalog privilege applies to every visible database")
    assert(tableOnly.canInsert.contains(false), "table privilege must not become database write access")
  }

  test("Doris SHOW GRANTS maps LOAD-only and global ADMIN while preserving null creation fields") {
    val loadOnly = DorisInstanceMetadataProvider.databasePrivileges(
      "catalog",
      Seq("load_db"),
      DorisRow(
        "GlobalPrivs" -> "NULL",
        "CatalogPrivs" -> null,
        "DatabasePrivs" -> "internal.load_db: Load_priv" )).head
    assert(loadOnly.canSelect.contains(false))
    assert(loadOnly.canInsert.contains(true))
    assert(loadOnly.canDelete.contains(true))
    assert(loadOnly.canUpdate.contains(false))
    assert(loadOnly.canCreateTable.isEmpty && loadOnly.canCreateDistributedTable.isEmpty)

    val admin = DorisInstanceMetadataProvider.databasePrivileges(
      "catalog",
      Seq("one"),
      DorisRow(
        "GlobalPrivs" -> "Admin_priv",
        "CatalogPrivs" -> "",
        "DatabasePrivs" -> null)).head
    assert(Seq(admin.canSelect, admin.canInsert, admin.canUpdate, admin.canDelete)
      .forall(_.contains(true)))
  }

  test("Doris SHOW GRANTS malformed protocol fails closed as mapping") {
    val invalidRows = Seq(
      DorisRow("GlobalPrivs" -> null, "CatalogPrivs" -> null),
      DorisRow(
        "GlobalPrivs" -> null,
        "CatalogPrivs" -> "internal Select_priv",
        "DatabasePrivs" -> null),
      DorisRow(
        "GlobalPrivs" -> "Select_priv,",
        "CatalogPrivs" -> null,
        "DatabasePrivs" -> null))
    invalidRows.foreach { row =>
      val error = intercept[MetadataProviderException] {
        DorisInstanceMetadataProvider.databasePrivileges("catalog", Seq("db"), row)
      }
      assert(error.errorClass == MetadataMappingError)
    }
  }

  test("Doris resolver discovers native catalogs and exact names while keeping its logical catalog") {
    val queries = new CopyOnWriteArrayList[String]()
    val provider = providerWith(queries, {
      case "SHOW CATALOGS" => resultSet(Seq("CatalogId", "CatalogName", "Type"),
        Seq(Seq("1", "lake", "hms"), Seq("2", "ice", "iceberg"), Seq("0", "internal", "internal")))
      case "SHOW DATABASES FROM `lake`" =>
        resultSet(Seq("Database"), Seq(Seq("dwd"), Seq("ads.eu")))
      case "SHOW TABLES FROM `lake`.`dwd`" =>
        resultSet(Seq("Tables_in_dwd"), Seq(Seq("customer_profile"), Seq("customerXprofile")))
      case "SHOW TABLES FROM `lake`.`ads.eu`" =>
        resultSet(Seq("Tables_in_ads.eu"), Seq(Seq("customer_profile")))
      case "SHOW TABLES FROM `lake`.`unavailable`" => throw new SQLTimeoutException("fixture timeout")
      case other => fail(s"Unexpected SQL: $other")
    })
    val resolver = MetadataResolverFactory.assemble(
      MetadataResolverConfig(DirectOnly, Some(DirectMetadataConfig("doris-instance", "localhost",
        catalog = Some("catalog")))), None, Some(provider))

    assert(resolver.listCatalogs().data.map(_.name) == Seq("catalog"))
    assert(queries.isEmpty)
    assert(resolver.listDorisCatalogs().data == Seq(
      DorisCatalogMetadata("ice", "iceberg"), DorisCatalogMetadata("internal", "internal"),
      DorisCatalogMetadata("lake", "hms")))
    assert(resolver.listDorisDatabases("lake").data.map(_.name) == Seq("ads.eu", "dwd"))
    assert(resolver.listDorisTables("lake", "dwd").data.map(_.name) == Seq("customerXprofile", "customer_profile"))

    val result = resolver.findDorisTables("lake", "customer_profile")
    assert(result.source == JdbcMetadataSource)
    assert(!result.fallback)
    assert(result.data.matches.map(_.qualifiedName) ==
      Seq("`lake`.`ads.eu`.`customer_profile`", "`lake`.`dwd`.`customer_profile`"))
    assert(!result.data.truncated)
    assert(resolver.findDorisTables("lake", "customer_profile", None, 1).data ==
      DorisTableLookup(result.data.matches.take(1), truncated = true))

    queries.clear()
    assert(resolver.findDorisTables("lake", "customer_profile", Some("dwd"), 1).data ==
      DorisTableLookup(result.data.matches.takeRight(1), truncated = false))
    assert(queries.asScala.toSeq == Seq("SHOW TABLES FROM `lake`.`dwd`"))
    assert(resolver.findDorisTables("lake", "missing", Some("dwd")).data == DorisTableLookup(Seq.empty, false))
    val failure = intercept[MetadataProviderException] {
      resolver.findDorisTables("lake", "customer_profile", Some("unavailable"))
    }
    assert(failure.errorClass == MetadataTimeoutError)
  }

  test("Doris exact lookup truncates matches in Unicode code point order") {
    val provider = providerWith(new CopyOnWriteArrayList[String](), {
      case "SHOW DATABASES FROM `internal`" =>
        resultSet(Seq("Database"), Seq(Seq("𠮷sales"), Seq("Ａsales")))
      case "SHOW TABLES FROM `internal`.`𠮷sales`" | "SHOW TABLES FROM `internal`.`Ａsales`" =>
        resultSet(Seq("Tables"), Seq(Seq("customer_profile")))
      case other => fail(s"Unexpected SQL: $other")
    })
    val resolver = MetadataResolverFactory.assemble(
      MetadataResolverConfig(DirectOnly, Some(DirectMetadataConfig("doris", "localhost",
        catalog = Some("catalog")))), None, Some(provider))

    val found = resolver.findDorisTables("internal", "customer_profile", None, 1).data
    assert(found == DorisTableLookup(Seq(DorisTableReference(
      "internal", "Ａsales", "customer_profile", "`internal`.`Ａsales`.`customer_profile`")), truncated = true))
  }

  test("Doris schema enumeration includes system databases by default and filters on request") {
    val provider = providerWith(new CopyOnWriteArrayList[String](), {
      case "SHOW DATABASES FROM `internal`" => resultSet(
        Seq("Database"),
        Seq(Seq("app"), Seq("information_schema"), Seq("mysql"), Seq("__internal_schema")))
      case other => fail(s"Unexpected SQL: $other")
    })

    assert(provider.listSchemas("catalog").map(_.name) ==
      Seq("__internal_schema", "app", "information_schema", "mysql"))
    assert(provider.listSchemas("catalog", includeSystemSchemas = false).map(_.name) == Seq("app"))
  }

  test("Doris instance listTables is 1+N while loadTable enriches only its target") {
    val queries = new CopyOnWriteArrayList[String]()
    val responses: String => ResultSet = {
      case sql if sql.startsWith("SHOW FULL TABLES") => resultSet(
        Seq("Tables_in_app", "Table_type", "Storage_format", "Inverted_index_storage_format"),
        Seq(
          Seq("orders", "BASE TABLE", "V2", "V2"),
          Seq("orders_view", "VIEW", null, null)))
      case sql if sql.contains("SHOW CREATE TABLE") => resultSet(
        Seq("Table", "Create Table"),
        Seq(Seq("orders", "CREATE TABLE orders (id BIGINT COMMENT 'column') COMMENT 'people'")))
      case sql if sql.contains("SHOW CREATE VIEW") => resultSet(
        Seq("View", "Create View"),
        Seq(Seq("orders_view", "CREATE VIEW orders_view AS SELECT 'COMMENT fake' COMMENT 'view people'")))
      case sql if sql.startsWith("SHOW FULL COLUMNS") => resultSet(
        Seq("Field", "Type", "Null", "Key", "Default", "Extra", "Comment"),
        Seq(Seq("id", "BIGINT(20)", "NO", "YES", null, "", "identifier")))
      case other => fail(s"Unexpected SQL: $other")
    }
    val provider = providerWith(queries, responses)

    val tables = provider.listTables("catalog", "app")
    assert(tables.map(_.comment) == Seq("people", "view people"))
    assert(queries.asScala.count(_.startsWith("SHOW FULL TABLES")) == 1)
    assert(queries.asScala.count(_.startsWith("SHOW CREATE")) == 2)

    queries.clear()
    val table = provider.loadTable("catalog", "app", "orders")
    assert(table.comment == "people")
    assert(table.tableType == "TABLE")
    assert(table.storageFormat.contains("V2"))
    assert(table.properties("dorisNativeTableType") == "BASE TABLE")
    assert(table.columns.head.dataType == "long")
    assert(!table.columns.head.isPrimaryKey)
    assert(table.columns.head.properties == Map(
      "dorisNativeType" -> "BIGINT(20)",
      "dorisColumnKey" -> "YES"))
    assert(queries.asScala.count(_.startsWith("SHOW FULL TABLES")) == 1)
    assert(queries.asScala.count(_.startsWith("SHOW FULL COLUMNS")) == 1)
    assert(queries.asScala.count(_.startsWith("SHOW CREATE TABLE")) == 1)
    assert(!queries.asScala.exists(query =>
      query.contains("orders_view") && query.startsWith("SHOW CREATE")))
    assert(!queries.asScala.exists(_.toLowerCase.contains("information_schema")))
  }

  test("Doris view comments are optional only for a denied SHOW CREATE VIEW") {
    def providerFor(viewError: SQLException): DorisInstanceMetadataProvider = providerWith(
      new CopyOnWriteArrayList[String](), {
        case sql if sql.startsWith("SHOW FULL TABLES") => resultSet(
          Seq("Tables_in_app", "Table_type", "Storage_format", "Inverted_index_storage_format"),
          Seq(Seq("orders", "BASE TABLE", "V2", "V2"), Seq("orders_view", "VIEW", null, null)))
        case sql if sql.contains("SHOW CREATE TABLE") => resultSet(
          Seq("Table", "Create Table"), Seq(Seq("orders", "CREATE TABLE orders (id BIGINT)")))
        case sql if sql.contains("SHOW CREATE VIEW") => throw viewError
        case other => fail(s"Unexpected SQL: $other")
      })

    val viewDenied = "errCode = 2, detailMessage = SHOW CREATE TABLE command denied to user " +
      "'reader'@'localhost' for table 'app: orders_view'"
    Seq(
      new SQLException("command denied", "42000", 1142),
      new SQLException(viewDenied, "HY000", 1105)
    ).foreach { denied =>
      val tables = providerFor(denied).listTables("catalog", "app")
      assert(tables.find(_.name == "orders_view").exists(_.comment.isEmpty))
    }

    val authenticationFailure = new SQLException("authentication failed", "28000", 1045)
    val authentication = intercept[MetadataProviderException] {
      providerFor(authenticationFailure).listTables("catalog", "app")
    }
    assert(authentication.getCause eq authenticationFailure)
    assert(authentication.errorClass == MetadataAuthenticationError)

    Seq(
      new SQLException("errCode = 2, detailMessage = internal failure", "HY000", 1105),
      new SQLException(viewDenied, "42000", 1105)
    ).foreach { unrelated =>
      val error = intercept[MetadataProviderException] {
        providerFor(unrelated).listTables("catalog", "app")
      }
      assert(error.getCause eq unrelated)
    }
  }

  private def providerWith(
    queries: CopyOnWriteArrayList[String],
    response: String => ResultSet
  ): DorisInstanceMetadataProvider = {
    val statement = proxy(classOf[Statement]) { (method, args) =>
      method.getName match {
        case "executeQuery" =>
          val sql = args(0).toString
          queries.add(sql)
          response(sql)
        case "close" => null
        case "isClosed" => Boolean.box(false)
        case other => throw new UnsupportedOperationException(s"Unexpected Statement method: $other")
      }
    }
    val connection = proxy(classOf[Connection]) { (method, _) =>
      method.getName match {
        case "createStatement" => statement
        case "close" => null
        case "isClosed" => Boolean.box(false)
        case other => throw new UnsupportedOperationException(s"Unexpected Connection method: $other")
      }
    }
    val dataSource = new HikariDataSource {
      override def getConnection: Connection = connection
    }
    val pools = new ConnectionPools {
      override def getOrCreateDataSource(engine: Engine): HikariDataSource = {
        assert(engine == DorisEngine)
        dataSource
      }
    }
    new DorisInstanceMetadataProvider(pools, "catalog")
  }

  private def resultSet(columns: Seq[String], rows: Seq[Seq[Any]]): ResultSet = {
    val metadata = new RowSetMetaDataImpl
    metadata.setColumnCount(columns.size)
    columns.zipWithIndex.foreach { case (column, index) =>
      metadata.setColumnName(index + 1, column)
      metadata.setColumnLabel(index + 1, column)
      metadata.setColumnType(index + 1, java.sql.Types.VARCHAR)
    }
    val result = RowSetProvider.newFactory().createCachedRowSet()
    result.setMetaData(metadata)
    rows.reverse.foreach { row =>
      result.moveToInsertRow()
      row.zipWithIndex.foreach { case (value, index) => result.updateObject(index + 1, value) }
      result.insertRow()
      result.moveToCurrentRow()
    }
    result.beforeFirst()
    result
  }

  private def proxy[T](typeClass: Class[T])(
    handler: (Method, Array[AnyRef]) => AnyRef
  ): T = Proxy.newProxyInstance(
    getClass.getClassLoader,
    Array(typeClass),
    new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef =
        handler(method, Option(args).getOrElse(Array.empty[AnyRef]))
    }).asInstanceOf[T]
}
