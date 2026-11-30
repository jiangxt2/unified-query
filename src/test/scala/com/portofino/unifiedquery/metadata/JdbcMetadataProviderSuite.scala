package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.connector.{ConnectionPools, Engine, MySQLEngine, PostgreSQLEngine}
import com.zaxxer.hikari.HikariDataSource
import org.scalatest.funsuite.AnyFunSuite

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.sql.{Connection, DatabaseMetaData, PreparedStatement, ResultSet, ResultSetMetaData}
import java.util.concurrent.atomic.AtomicInteger

class JdbcMetadataProviderSuite extends AnyFunSuite {

  test("metadata engine aliases preserve canonical providers") {
    assert(MetadataEngines.canonical("mysql") == "mysql")
    assert(MetadataEngines.canonical("mysql-instance") == "mysql")
    assert(MetadataEngines.canonical("postgresql") == "postgresql")
    assert(MetadataEngines.canonical("postgresql-database") == "postgresql")
  }

  test("catalog properties do not expose the JDBC URL") {
    val metadata = Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[DatabaseMetaData]),
      new InvocationHandler {
        override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = method.getName match {
          case "getDatabaseProductName" => "MySQL"
          case "getDatabaseProductVersion" => "8.4"
          case "getDriverName" => "Connector/J"
          case "getDriverVersion" => "8.4"
          case "getURL" => "jdbc:mysql://host/app?password=secret"
          case "isReadOnly" => Boolean.box(false)
          case _ => defaultReturn(method.getReturnType)
        }
      }).asInstanceOf[DatabaseMetaData]
    val connection = Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[Connection]),
      new InvocationHandler {
        override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = method.getName match {
          case "getMetaData" => metadata
          case "close" => null
          case _ => defaultReturn(method.getReturnType)
        }
      }).asInstanceOf[Connection]
    val dataSource = new HikariDataSource {
      override def getConnection: Connection = connection
    }
    val pools = new ConnectionPools {
      override def getOrCreateDataSource(ignored: Engine): HikariDataSource = dataSource
    }

    val properties = new JdbcMetadataProvider(pools, MySQLEngine, "catalog").listCatalogs().head.properties
    assert(!properties.contains("url"))
    assert(!properties.values.exists(_.contains("secret")))
  }

  test("canonical relational providers expose stable catalog metadata") {
    val provider = new JdbcMetadataProvider(
      new ConnectionPools(), PostgreSQLEngine, "catalog", physicalCatalog = Some("analytics"))

    assert(provider.listCatalogs() == Seq(CatalogMetadata(
      "catalog",
      "RELATIONAL",
      "postgresql",
      Map("engine" -> "postgresql", "database" -> "analytics", "metadataTransport" -> "sql"))))
  }

  test("MySQL grant parser maps global and database scopes and partial revokes") {
    val lines = Seq(
      "GRANT SELECT, CREATE ON *.* TO `user`@`%`",
      "GRANT INSERT ON `app`.* TO `user`@`%`",
      "REVOKE CREATE ON `restricted`.* FROM `user`@`%`",
      "GRANT SELECT ON `app`.`orders` TO `user`@`%`",
      "GRANT `reporting`@`%` TO `user`@`%`"
    )
    val snapshot = MySqlGrantSnapshot.parse(lines)
    assert(snapshot.effective("app") == Set("SELECT", "CREATE", "INSERT"))
    assert(snapshot.effective("restricted") == Set("SELECT"))
    assert(MySqlGrantSnapshot.parse(lines.reverse).effective("restricted") == snapshot.effective("restricted"))
    assert(MySqlGrantSnapshot.parse(Seq(
      "GRANT SELECT ON *.* TO `user`@`%`",
      "REVOKE SELECT ON `app`.* FROM `user`@`%`",
      "GRANT SELECT ON `app`.* TO `user`@`%`"
    )).effective("app") == Set("SELECT"))
    intercept[MetadataProviderException] {
      MySqlGrantSnapshot.parse(Seq("GRANT SELECT ON app_%.* TO `user`@`%`"))
    }
  }

  test("MySQL SHOW metadata restores type qualifiers and active roles") {
    val provider = new JdbcMetadataProvider(new ConnectionPools(), MySQLEngine, "catalog")
    assert(provider.mysqlTypeMetadata("DECIMAL(10,2)") ==
      MySqlTypeMetadata("decimal", Some(10), Some(2), None, None))
    assert(provider.mysqlTypeMetadata("DATETIME(6)") ==
      MySqlTypeMetadata("datetime", None, None, Some(6), None))
    assert(provider.mysqlTypeMetadata("VARCHAR(64)") ==
      MySqlTypeMetadata("varchar", None, None, None, Some(64)))
    assert(provider.parseMySqlActiveRoles("`reporting`@`%`,`writer`@`localhost`") ==
      Seq("reporting" -> "%", "writer" -> "localhost"))
    assert(provider.parseMySqlActiveRoles("NONE").isEmpty)
  }

  test("loadTable rejects invalid schema and table identifiers before JDBC lookup") {
    val provider = new JdbcMetadataProvider(
      new ConnectionPools(), PostgreSQLEngine, "catalog")

    val invalidTable = intercept[MetadataProviderException] {
      provider.loadTable("catalog", "public", "orders\u0000")
    }
    assert(invalidTable.errorClass == MetadataInvalidRequestError)
    val invalidSchema = intercept[MetadataProviderException] {
      provider.loadTable("catalog", "public\n", "orders")
    }
    assert(invalidSchema.errorClass == MetadataInvalidRequestError)
  }

  test("expanded MySQL provider filters, sorts, loads columns, and evaluates privileges on one connection") {
    val (provider, borrows) = fakeExpandedProvider(MySQLEngine, JdbcMetadataScope.MySqlInstance) {
      case sql if sql == "SHOW DATABASES" => FakeRows(
        Seq("Database"), Seq(
          fakeRow("restricted"), fakeRow("information_schema"), fakeRow("mysql"), fakeRow("app")))
      case sql if sql.startsWith("SHOW TABLE STATUS") => FakeRows(
        Seq("Name", "Engine", "Collation", "Comment"),
        Seq(fakeRow("z-orders", "InnoDB", "utf8mb4", "orders"),
          fakeRow("a-orders", null, null, "view orders")))
      case sql if sql.startsWith("SHOW FULL TABLES") => FakeRows(
        Seq("Tables_in_app", "Table_type"),
        Seq(fakeRow("z-orders", "BASE TABLE"), fakeRow("a-orders", "VIEW")))
      case sql if sql.startsWith("SHOW FULL COLUMNS") => FakeRows(
        Seq("Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"),
        Seq(fakeRow("id", "INT", null, "NO", "PRI", null, "", "select,insert", "identifier")))
      case sql if sql == "SELECT CURRENT_ROLE() AS current_role" =>
        FakeRows(Seq("current_role"), Seq(fakeRow("`reporting`@`%`")))
      case sql if sql.startsWith("SHOW GRANTS") => FakeRows(
        Seq("grant"), Seq(
          fakeRow("GRANT SELECT, CREATE ON *.* TO `user`@`%`"),
          fakeRow("GRANT INSERT ON `app`.* TO `user`@`%`"),
          fakeRow("REVOKE CREATE ON `restricted`.* FROM `user`@`%`")))
      case sql => throw new UnsupportedOperationException(s"Unexpected fake MySQL query: $sql")
    }

    assert(provider.listSchemas("catalog").map(_.name) ==
      Seq("app", "information_schema", "mysql", "restricted"))
    assert(provider.listSchemas("catalog", includeSystemSchemas = false).map(_.name) ==
      Seq("app", "restricted"))
    assert(provider.listTables("catalog", "app").map(_.name) == Seq("a-orders", "z-orders"))
    val table = provider.loadTable("catalog", "app", "z-orders")
    assert(table.comment == "orders")
    assert(table.columns.map(_.dataType) == Seq("integer"))
    assert(table.columns.head.isPrimaryKey)

    val beforePrivileges = borrows.get()
    val privileges = provider.listDatabasePrivileges("catalog")
    val app = privileges.find(_.name == "app").get
    val restricted = privileges.find(_.name == "restricted").get
    assert((app.canSelect, app.canInsert, app.canCreateTable) == (Some(true), Some(true), Some(true)))
    assert((restricted.canSelect, restricted.canCreateTable) == (Some(true), Some(false)))
    assert(borrows.get() == beforePrivileges + 1)
  }

  test("expanded PostgreSQL provider reads table comments and primary keys by ordinal") {
    val (provider, borrows) = fakeExpandedProvider(PostgreSQLEngine, JdbcMetadataScope.PostgreSqlDatabase) {
      case sql if sql.contains("information_schema.tables") => FakeRows(
        Seq("table_name", "table_type", "table_comment", "table_engine", "table_collation"),
        Seq(fakeRow("orders", "BASE TABLE", "orders comment", "", "")))
      case sql if sql.contains("information_schema.columns") => FakeRows(
        Seq("column_name", "data_type", "udt_schema", "udt_name", "domain_schema", "domain_name",
          "is_nullable", "column_default", "ordinal_position", "comment", "extra",
          "character_maximum_length", "numeric_precision", "numeric_scale", "datetime_precision",
          "is_primary_key"),
        Seq(fakeRow("id", "integer", "pg_catalog", "int4", null, null, "NO", null, 1,
          "identifier", "", null, 32, 0, null, true)))
      case sql if sql.contains("has_schema_privilege") => FakeRows(
        Seq("schema_name", "can_create"), Seq(fakeRow("public", true), fakeRow("pg_temp_1", false)))
      case sql if sql.contains("information_schema.schemata") => FakeRows(
        Seq("schema_name"), Seq(fakeRow("public"), fakeRow("pg_temp_1")))
      case sql => throw new UnsupportedOperationException(s"Unexpected fake PostgreSQL query: $sql")
    }

    assert(provider.listSchemas("catalog").map(_.name) == Seq("pg_temp_1", "public"))
    assert(provider.listSchemas("catalog", includeSystemSchemas = false).map(_.name) == Seq("public"))
    assert(provider.listTables("catalog", "public").head.comment == "orders comment")
    val table = provider.loadTable("catalog", "public", "orders")
    assert(table.comment == "orders comment")
    assert(table.columns.head.isPrimaryKey)
    val privileges = provider.listDatabasePrivileges("catalog")
    assert(privileges == Seq(DatabasePrivilegeMetadata(
      "catalog", "public", canCreateTable = Some(true), canCreateDistributedTable = None)))
    assert(borrows.get() == 5)
  }

  test("expanded provider reports missing required columns as mapping errors") {
    val (provider, _) = fakeExpandedProvider(MySQLEngine, JdbcMetadataScope.MySqlInstance) {
      case sql if sql.startsWith("SHOW TABLE STATUS") => FakeRows(
        Seq("Name", "Engine", "Collation", "Comment"),
        Seq(fakeRow("orders", "InnoDB", "utf8mb4", "orders")))
      case sql if sql.startsWith("SHOW FULL TABLES") =>
        FakeRows(Seq("table_type"), Seq(fakeRow("BASE TABLE")))
      case sql => throw new UnsupportedOperationException(s"Unexpected fake query: $sql")
    }
    val error = intercept[MetadataProviderException] {
      provider.listTables("catalog", "app")
    }
    assert(error.errorClass == MetadataMappingError)
  }

  private case class FakeRows(columns: Seq[String], rows: Seq[Seq[AnyRef]])

  private def fakeRow(values: Any*): Seq[AnyRef] = values.map {
    case value: Boolean => Boolean.box(value)
    case value: Byte => Byte.box(value)
    case value: Short => Short.box(value)
    case value: Int => Int.box(value)
    case value: Long => Long.box(value)
    case value: Float => Float.box(value)
    case value: Double => Double.box(value)
    case null => null
    case value => value.asInstanceOf[AnyRef]
  }

  private def defaultReturn(returnType: Class[_]): AnyRef = {
    if (returnType == java.lang.Boolean.TYPE) Boolean.box(false)
    else if (returnType == java.lang.Byte.TYPE) Byte.box(0)
    else if (returnType == java.lang.Short.TYPE) Short.box(0)
    else if (returnType == java.lang.Integer.TYPE) Int.box(0)
    else if (returnType == java.lang.Long.TYPE) Long.box(0L)
    else if (returnType == java.lang.Float.TYPE) Float.box(0.0f)
    else if (returnType == java.lang.Double.TYPE) Double.box(0.0d)
    else if (returnType == java.lang.Character.TYPE) Char.box('\u0000')
    else null
  }

  private def fakeExpandedProvider(
    engine: Engine,
    scope: JdbcMetadataScope
  )(rowsFor: String => FakeRows): (JdbcMetadataProvider, AtomicInteger) = {
    val borrows = new AtomicInteger(0)
    val connection = fakeConnection(rowsFor)
    val dataSource = new HikariDataSource {
      override def getConnection: Connection = {
        borrows.incrementAndGet()
        connection
      }
    }
    val pools = new ConnectionPools {
      override def getOrCreateDataSource(ignored: Engine): HikariDataSource = dataSource
    }
    new JdbcMetadataProvider(pools, engine, "catalog", metadataScope = scope) -> borrows
  }

  private def fakeConnection(rowsFor: String => FakeRows): Connection =
    Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[Connection]), new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = method.getName match {
        case "prepareStatement" => fakePreparedStatement(args(0).toString, rowsFor)
        case "close" => null
        case "isClosed" => Boolean.box(false)
        case _ => defaultReturn(method.getReturnType)
      }
    }).asInstanceOf[Connection]

  private def fakePreparedStatement(sql: String, rowsFor: String => FakeRows): PreparedStatement =
    Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[PreparedStatement]), new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = method.getName match {
        case "setString" | "setObject" | "setInt" => null
        case "executeQuery" => fakeResultSet(rowsFor(sql))
        case "close" => null
        case "isClosed" => Boolean.box(false)
        case _ => defaultReturn(method.getReturnType)
      }
    }).asInstanceOf[PreparedStatement]

  private def fakeResultSet(fakeRows: FakeRows): ResultSet = {
    val metadata = Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[ResultSetMetaData]),
      new InvocationHandler {
        override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = method.getName match {
          case "getColumnCount" => Int.box(fakeRows.columns.size)
          case "getColumnLabel" | "getColumnName" =>
            fakeRows.columns(args(0).asInstanceOf[java.lang.Integer].intValue() - 1)
          case _ => defaultReturn(method.getReturnType)
        }
      }).asInstanceOf[ResultSetMetaData]
    var rowIndex = -1
    var lastValue: AnyRef = null
    def valueAt(args: Array[AnyRef]): AnyRef = {
      val index = args.headOption match {
        case Some(value: java.lang.Integer) => value.intValue() - 1
        case Some(value: String) => fakeRows.columns.indexWhere(_.equalsIgnoreCase(value))
        case _ => -1
      }
      lastValue = if (rowIndex >= 0 && rowIndex < fakeRows.rows.size && index >= 0 && index < fakeRows.columns.size)
        fakeRows.rows(rowIndex)(index) else null
      lastValue
    }
    Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[ResultSet]), new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = method.getName match {
        case "next" =>
          if (rowIndex + 1 < fakeRows.rows.size) { rowIndex += 1; Boolean.box(true) }
          else Boolean.box(false)
        case "getMetaData" => metadata
        case "getObject" => valueAt(args)
        case "getString" => Option(valueAt(args)).map(_.toString).orNull
        case "getInt" => valueAt(args) match {
          case value: java.lang.Number => Int.box(value.intValue())
          case null => Int.box(0)
          case value => Int.box(value.toString.toInt)
        }
        case "wasNull" => Boolean.box(lastValue == null)
        case "close" => null
        case "isClosed" => Boolean.box(false)
        case _ => defaultReturn(method.getReturnType)
      }
    }).asInstanceOf[ResultSet]
  }
}
