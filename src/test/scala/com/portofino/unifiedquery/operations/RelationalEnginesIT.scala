package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.{BaseIT, UQContainers}
import com.portofino.unifiedquery.config.{Column, MySQLConfig}
import com.portofino.unifiedquery.connector.{ConnectionPools, Engine, MySQLEngine, PostgreSQLEngine}
import com.portofino.unifiedquery.metadata.JdbcMetadataProvider
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import java.sql.{Date, DriverManager, Timestamp}
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Try

class RelationalEnginesIT extends BaseIT {

  implicit val ec: scala.concurrent.ExecutionContext =
    scala.concurrent.ExecutionContext.global

  test("MySQL real JDBC workflow covers query, DDL, DML, types and comments",
    Tag("integration")) {
    runWorkflow(
      engine = MySQLEngine,
      namespace = UQContainers.MYSQL_DATABASE,
      binaryType = "VARBINARY(16)",
      commentQuery = table =>
        s"SELECT column_comment AS comment FROM information_schema.columns " +
          s"WHERE table_schema = ? AND table_name = ? AND column_name = ?",
      commentParams = table => Seq(UQContainers.MYSQL_DATABASE, table, "name")
    )
  }

  test("MySQL low-privilege users use SHOW metadata without system-table access",
    Tag("integration")) {
    val uq = UQContainers.getInstance()
    val user = "uq_scala_mysql_low_priv"
    val password = "uq-scala-mysql-low-priv-it"
    val table = s"uq_scala_low_priv_${System.nanoTime()}"
    val qualifiedTable = s"`${UQContainers.MYSQL_DATABASE}`.`$table`"
    val admin = DriverManager.getConnection(
      s"jdbc:mysql://${uq.getMySQLHost}:${uq.getMySQLPort}/?sslMode=DISABLED&allowPublicKeyRetrieval=true",
      "root",
      "unified-query-root-it")
    val lowPools = new ConnectionPools
    try {
      val statement = admin.createStatement()
      try {
        statement.executeUpdate(s"DROP USER IF EXISTS '$user'@'%'")
        statement.executeUpdate(
          s"CREATE TABLE $qualifiedTable (" +
            "id BIGINT PRIMARY KEY COMMENT 'identifier', amount DECIMAL(10,2)) COMMENT='people'")
        statement.executeUpdate(s"CREATE USER '$user'@'%' IDENTIFIED BY '$password'")
        statement.executeUpdate(
          s"GRANT SELECT ON `${UQContainers.MYSQL_DATABASE}`.* TO '$user'@'%'" )
      } finally statement.close()

      val lowConnection = DriverManager.getConnection(
        s"jdbc:mysql://${uq.getMySQLHost}:${uq.getMySQLPort}/${UQContainers.MYSQL_DATABASE}?" +
          "sslMode=DISABLED&allowPublicKeyRetrieval=true",
        user,
        password)
      try {
        val denied = Try {
          val systemStatement = lowConnection.createStatement()
          try systemStatement.executeQuery("SELECT COUNT(*) FROM mysql.user")
          finally systemStatement.close()
        }.isFailure
        assert(denied, "low-privilege MySQL user unexpectedly queried mysql.user")
      } finally lowConnection.close()

      lowPools.register(MySQLEngine, MySQLConfig(
        host = uq.getMySQLHost,
        port = uq.getMySQLPort.toString,
        username = user,
        password = password,
        database = UQContainers.MYSQL_DATABASE,
        sslMode = "DISABLED",
        extraProperties = Map("allowPublicKeyRetrieval" -> "true")
      ))
      val provider = new JdbcMetadataProvider(
        lowPools,
        MySQLEngine,
        "low",
        defaultSchema = Some(UQContainers.MYSQL_DATABASE),
        closePoolsOnClose = true)
      val schemas = provider.listSchemas("low", includeSystemSchemas = false)
      assert(schemas.map(_.name) == Seq(UQContainers.MYSQL_DATABASE))
      assert(provider.listTables("low", UQContainers.MYSQL_DATABASE).map(_.name) == Seq(table))
      val loaded = provider.loadTable("low", UQContainers.MYSQL_DATABASE, table)
      assert(loaded.comment == "people")
      assert(loaded.columns.head.comment == "identifier")
      assert(loaded.columns.head.isPrimaryKey)
      assert(loaded.columns(1).dataType == "decimal(10,2)")
      val privilege = provider.listDatabasePrivileges("low").find(_.name == UQContainers.MYSQL_DATABASE).get
      assert(privilege.canSelect.contains(true))
      assert(privilege.canInsert.contains(false))
      provider.close()
    } finally {
      lowPools.closeAllPools()
      val cleanup = admin.createStatement()
      try {
        cleanup.executeUpdate(s"DROP TABLE IF EXISTS $qualifiedTable")
        cleanup.executeUpdate(s"DROP USER IF EXISTS '$user'@'%'")
      } finally {
        cleanup.close()
        admin.close()
      }
    }
  }

  test("PostgreSQL real JDBC workflow covers query, DDL, DML, types and comments",
    Tag("integration")) {
    runWorkflow(
      engine = PostgreSQLEngine,
      namespace = "public",
      binaryType = "BYTEA",
      commentQuery = _ =>
        "SELECT col_description(c.oid, a.attnum) AS comment " +
          "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace " +
          "JOIN pg_attribute a ON a.attrelid = c.oid " +
          "WHERE n.nspname = ? AND c.relname = ? AND a.attname = ?",
      commentParams = table => Seq("public", table, "name")
    )
  }

  test("MySQL and PostgreSQL reuse pools and return connections", Tag("integration")) {
    Seq(MySQLEngine, PostgreSQLEngine).foreach { engine =>
      val first = Await.result(EngineUtils.queryFirst(engine, "SELECT 1 AS value"), 30.seconds)
      val second = Await.result(EngineUtils.queryFirst(engine, "SELECT 1 AS value"), 30.seconds)
      assert(first.exists(row => numeric(row("value")) == 1L))
      assert(second.exists(row => numeric(row("value")) == 1L))

      val stats = connectionPools.getPoolStats(engine)
      assert(stats.isDefined, s"pool stats unavailable for ${engine.name}")
      assert(stats.get("activeConnections") == 0)
      assert(stats.get("idleConnections").asInstanceOf[Int] >= 1)
    }
  }

  test("MySQL and PostgreSQL pools remain usable after invalid SQL", Tag("integration")) {
    Seq(MySQLEngine, PostgreSQLEngine).foreach { engine =>
      val failure = Try(Await.result(
        EngineUtils.queryAsync(engine, "SELECT * FROM uq_missing_table"), 30.seconds))
      assert(failure.isFailure, s"invalid SQL unexpectedly succeeded on ${engine.name}")

      val recovered = Await.result(
        EngineUtils.queryFirst(engine, "SELECT 1 AS value"), 30.seconds)
      assert(recovered.exists(row => numeric(row("value")) == 1L))
    }
  }

  test("MySQL and PostgreSQL execute INSERT INTO SELECT within the same engine",
    Tag("integration")) {
    Seq(
      MySQLEngine -> UQContainers.MYSQL_DATABASE,
      PostgreSQLEngine -> "public"
    ).foreach { case (engine, namespace) =>
      val suffix = System.nanoTime()
      val source = s"uq_insert_select_source_$suffix"
      val target = s"uq_insert_select_target_$suffix"
      try {
        Seq(source, target).foreach { table =>
          Await.result(EngineUtils.executeUpdateAsync(
            engine, s"CREATE TABLE $namespace.$table (id INTEGER)"), 30.seconds)
        }
        Await.result(EngineUtils.executeUpdateAsync(
          engine, s"INSERT INTO $namespace.$source VALUES (1), (2), (3)"), 30.seconds)
        Await.result(EngineUtils.executeUpdateAsync(
          engine,
          s"INSERT INTO $namespace.$target SELECT id FROM $namespace.$source WHERE id >= 2"),
          30.seconds)
        val rows = Await.result(EngineUtils.queryAsync(
          engine, s"SELECT id FROM $namespace.$target ORDER BY id"), 30.seconds)
        assert(rows.map(row => numeric(row("id"))) == List(2L, 3L), engine.name)
      } finally {
        Seq(target, source).foreach { table =>
          Await.result(EngineUtils.executeUpdateAsync(
            engine, s"DROP TABLE IF EXISTS $namespace.$table"), 30.seconds)
        }
      }
    }
  }

  test("MySQL and PostgreSQL roll back a failed transactional batch", Tag("integration")) {
    Seq(
      MySQLEngine -> UQContainers.MYSQL_DATABASE,
      PostgreSQLEngine -> "public"
    ).foreach { case (engine, namespace) =>
      val table = s"uq_rollback_${engine.name}_${System.nanoTime()}"
      try {
        Await.result(
          EngineUtils.createTableAsync(
            engine, namespace, table, Seq(Column("id", "INTEGER PRIMARY KEY"))),
          30.seconds)
        val failed = Try(Await.result(
          EngineUtils.insertBatchAsync(
            engine,
            namespace,
            table,
            Seq("id"),
            Iterator(Seq(1), Seq(1)),
            batchSize = 2,
            parallelism = 1),
          30.seconds))
        assert(failed.isFailure, s"duplicate batch unexpectedly succeeded on ${engine.name}")
        val count = Await.result(
          EngineUtils.queryFirst(engine, s"SELECT COUNT(*) AS count FROM $namespace.$table"),
          30.seconds)
        assert(count.exists(row => numeric(row("count")) == 0L))
      } finally {
        Await.result(EngineUtils.dropTableAsync(engine, namespace, table), 30.seconds)
      }
    }
  }

  test("relational inserts quote mixed-case identifiers and PostgreSQL uses configured schema namespace",
    Tag("integration")) {
    val pgSchema = s"uq_reporting_${System.nanoTime()}"
    Await.result(EngineUtils.executeUpdateAsync(
      PostgreSQLEngine, s"CREATE SCHEMA \"$pgSchema\""), 30.seconds)
    try {
      Seq(
        MySQLEngine -> UQContainers.MYSQL_DATABASE,
        PostgreSQLEngine -> pgSchema
      ).foreach { case (engine, namespace) =>
        val table = s"CaseTable${System.nanoTime()}"
        val column = "MixedId"
        val dialect = DatabaseDialects.forEngine(engine)
        try {
          Await.result(EngineUtils.createTableAsync(
            engine, namespace, table, Seq(Column(column, "INTEGER"))), 30.seconds)
          val inserted = Await.result(EngineUtils.insertBatchAsync(
            engine, namespace, table, Seq(column), Iterator(Seq(7)),
            batchSize = 1, parallelism = 1), 30.seconds)
          assert(inserted == 1L)
          val row = Await.result(EngineUtils.queryFirst(
            engine,
            s"SELECT ${dialect.quoteIdentifier(column)} AS value " +
              s"FROM ${dialect.qualifiedName(namespace, table)}"), 30.seconds)
          assert(row.exists(value => numeric(value("value")) == 7L))
        } finally {
          Await.result(EngineUtils.dropTableAsync(engine, namespace, table), 30.seconds)
        }
      }
    } finally {
      Await.result(EngineUtils.executeUpdateAsync(
        PostgreSQLEngine, s"DROP SCHEMA \"$pgSchema\""), 30.seconds)
    }
  }

  test("JDBC metadata loadTable matches underscore names exactly", Tag("integration")) {
    Seq(
      (MySQLEngine, UQContainers.MYSQL_DATABASE, None),
      (PostgreSQLEngine, "public", Some(UQContainers.POSTGRESQL_DATABASE))
    ).foreach { case (engine, namespace, physicalCatalog) =>
      val suffix = System.nanoTime().toString
      val requested = s"orders_${suffix}"
      val sibling = s"ordersX${suffix}"
      val logicalCatalog = s"logical_${engine.name}"
      try {
        Seq(requested, sibling).foreach { table =>
          Await.result(EngineUtils.createTableAsync(
            engine, namespace, table, Seq(Column("id", "INTEGER PRIMARY KEY"))), 30.seconds)
        }
        val provider = new JdbcMetadataProvider(
          connectionPools,
          engine,
          logicalCatalog,
          physicalCatalog = physicalCatalog,
          defaultSchema = Some(namespace))
        val loaded = provider.loadTable(logicalCatalog, namespace, requested)
        assert(loaded.name == requested)
        assert(loaded.columns.map(_.name) == Seq("id"))
        assert(loaded.columns.head.isPrimaryKey)
      } finally {
        Seq(requested, sibling).foreach { table =>
          Await.result(EngineUtils.dropTableAsync(engine, namespace, table), 30.seconds)
        }
      }
    }
  }

  test("streaming fetch modes return reusable connections", Tag("integration")) {
    val mysql = EngineUtils.queryIterator(
      MySQLEngine, "SELECT 1 AS value", fetchSize = Integer.MIN_VALUE)
    try assert(mysql.map(row => numeric(row("value"))).toList == List(1L))
    finally mysql.close()

    val postgres = EngineUtils.queryIterator(
      PostgreSQLEngine, "SELECT generate_series(1, 3) AS value", fetchSize = 1)
    try assert(postgres.map(row => numeric(row("value"))).toList == List(1L, 2L, 3L))
    finally postgres.close()

    val connection = connectionPools.getOrCreateDataSource(PostgreSQLEngine).getConnection
    try assert(connection.getAutoCommit)
    finally connection.close()
  }

  private def runWorkflow(
    engine: Engine,
    namespace: String,
    binaryType: String,
    commentQuery: String => String,
    commentParams: String => Seq[Any]
  ): Unit = {
    val table = s"uq_rel_${engine.name}_${System.nanoTime()}"
    val qualifiedTable = s"$namespace.$table"
    val columns = Seq(
      Column("id", if (engine == MySQLEngine) "INT" else "INTEGER"),
      Column("name", "VARCHAR(64)", "display name"),
      Column("amount", "DECIMAL(10,2)"),
      Column("active", "BOOLEAN"),
      Column("event_date", "DATE"),
      Column("created_at", "TIMESTAMP"),
      Column("payload", binaryType),
      Column("note", "VARCHAR(128)")
    )

    try {
      val before = Await.result(
        EngineUtils.tableExistsAsync(engine, namespace, table), 30.seconds)
      assert(!before)

      Await.result(
        EngineUtils.createTableAsync(engine, namespace, table, columns), 30.seconds)
      assert(Await.result(
        EngineUtils.tableExistsAsync(engine, namespace, table), 30.seconds))

      val inserted = Await.result(
        EngineUtils.insertBatchAsync(
          engine,
          namespace,
          table,
          columns.map(_.name),
          Iterator(
            Seq(1, "alpha", new java.math.BigDecimal("10.25"), true,
              Date.valueOf("2026-08-01"), Timestamp.valueOf("2026-08-01 10:11:12"),
              Array[Byte](1, 2, 3), null),
            Seq(2, "beta", new java.math.BigDecimal("20.50"), false,
              Date.valueOf("2026-08-02"), Timestamp.valueOf("2026-08-02 10:11:12"),
              Array[Byte](4, 5), "before update"),
            Seq(3, "gamma", new java.math.BigDecimal("30.75"), true,
              Date.valueOf("2026-08-03"), Timestamp.valueOf("2026-08-03 10:11:12"),
              Array[Byte](6), "last row")
          ),
          batchSize = 2,
          parallelism = 1
        ),
        60.seconds)
      assert(inserted == 3L)

      val selected = Await.result(
        EngineUtils.queryAsync(
          engine,
          s"SELECT * FROM $qualifiedTable WHERE id >= ? ORDER BY id",
          Seq(1)),
        30.seconds)
      assert(selected.size == 3)
      assert(selected.head("name") == "alpha")
      assert(selected.head("amount").toString == "10.25")
      assert(selected.head("active").toString.toBoolean)
      assert(selected.head("event_date").toString == "2026-08-01")
      assert(selected.head("created_at").toString.startsWith("2026-08-01 10:11:12"))
      assert(selected.head("payload").asInstanceOf[Array[Byte]].sameElements(Array[Byte](1, 2, 3)))
      assert(selected.head("note") == null)

      val page = Await.result(
        EngineUtils.queryPage(
          engine, s"SELECT id FROM $qualifiedTable ORDER BY id", offset = 2, limit = 1),
        30.seconds)
      assert(page.size == 1)
      assert(numeric(page.head("id")) == 3L)

      val first = Await.result(
        EngineUtils.queryFirst(
          engine, s"SELECT id, name FROM $qualifiedTable WHERE id = ?", Seq(2)),
        30.seconds)
      assert(first.exists(row => row("name") == "beta"))

      val iterator = EngineUtils.queryIterator(
        engine, s"SELECT id FROM $qualifiedTable ORDER BY id", fetchSize = 1)
      try {
        assert(iterator.map(row => numeric(row("id"))).toList == List(1L, 2L, 3L))
      } finally {
        iterator.close()
      }

      val updated = Await.result(
        EngineUtils.executeUpdateAsync(
          engine, s"UPDATE $qualifiedTable SET note = ? WHERE id = ?", Seq("updated", 2)),
        30.seconds)
      assert(updated == 1)
      val updatedRow = Await.result(
        EngineUtils.queryFirst(engine, s"SELECT note FROM $qualifiedTable WHERE id = 2"),
        30.seconds)
      assert(updatedRow.exists(row => row("note") == "updated"))

      val plan = Await.result(
        EngineUtils.explainQueryAsync(engine, s"SELECT * FROM $qualifiedTable WHERE id = 1"),
        30.seconds)
      assert(plan.nonEmpty)

      val described = Await.result(
        EngineUtils.describeTableAsync(engine, namespace, table), 30.seconds)
      assert(described.size == columns.size)

      val comment = Await.result(
        EngineUtils.queryFirst(engine, commentQuery(table), commentParams(table)), 30.seconds)
      assert(comment.exists(row => row("comment") == "display name"))
    } finally {
      Await.result(
        EngineUtils.dropTableAsync(engine, namespace, table), 30.seconds)
      assert(!Await.result(
        EngineUtils.tableExistsAsync(engine, namespace, table), 30.seconds))
    }
  }

  private def numeric(value: Any): Long = value match {
    case number: java.lang.Number => number.longValue()
    case other => other.toString.toLong
  }
}
