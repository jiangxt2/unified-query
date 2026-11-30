package com.portofino.unifiedquery.connector

import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.config.ClickHouseConfig
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll

import java.sql.{Connection, DriverManager, SQLException}

private[unifiedquery] object ClickHouseMetadataClientSuite {
  def checkGrantSupported(connection: Connection): Boolean = {
    val statement = connection.createStatement()
    try {
      statement.executeQuery("CHECK GRANT SELECT ON *.*").close()
      true
    } catch {
      case error: SQLException if ClickHouseMetadataClient.isUnsupportedCheckGrant(error) => false
    } finally statement.close()
  }
}

@DoNotDiscover
class ClickHouseMetadataClientSuite extends AnyFunSuite with BeforeAndAfterAll {

  private var client: ClickHouseMetadataClient = _
  private var showOnlyClient: ClickHouseMetadataClient = _
  private var roleClient: ClickHouseMetadataClient = _
  private var tableOnlyClient: ClickHouseMetadataClient = _
  private var createOnlyClient: ClickHouseMetadataClient = _
  private var ordinaryClient: ClickHouseMetadataClient = _
  private var clickHouseHost: String = _
  private var clickHousePort: Int = 0

  private val metadataDatabase = "uq_metadata_access"
  private val password = "uq-metadata-it"

  override def beforeAll(): Unit = {
    println("========== Starting ClickHouseMetadataClient Test Suite ==========")
    val uq = UQContainers.getInstance()
    uq.start()
    clickHouseHost = uq.getClickHouseHost
    clickHousePort = uq.getClickHousePort
    val config = ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse")
    client = new ClickHouseMetadataClient(config)
    setupMetadataFixture()
    showOnlyClient = userClient("uq_show_only")
    roleClient = userClient("uq_role_user")
    tableOnlyClient = userClient("uq_table_only")
    createOnlyClient = userClient("uq_create_only")
    ordinaryClient = userClient("uq_ordinary")
  }

  override def afterAll(): Unit = {
    Seq(client, showOnlyClient, roleClient, tableOnlyClient, createOnlyClient, ordinaryClient)
      .filter(_ != null).foreach(_.close())
    cleanupMetadataFixture()
    println("========== ClickHouseMetadataClient Test Suite Completed ==========")
  }

  private def userClient(username: String): ClickHouseMetadataClient =
    new ClickHouseMetadataClient(ClickHouseConfig(
      host = clickHouseHost,
      port = clickHousePort.toString,
      username = username,
      password = password,
      protocol = "clickhouse"))

  private def withAdmin(statements: Seq[String]): Unit = {
    val jdbcUrl = s"jdbc:clickhouse://$clickHouseHost:$clickHousePort"
    val connection = DriverManager.getConnection(
      jdbcUrl, UQContainers.CLICKHOUSE_USER, UQContainers.CLICKHOUSE_PASSWORD)
    try {
      val statement = connection.createStatement()
      try statements.foreach { sql =>
        try statement.execute(sql)
        catch {
          case error: SQLException
            if sql == "GRANT TABLE ENGINE ON Distributed TO uq_role_user" && error.getErrorCode == 62 &&
              Option(error.getMessage).exists(_.toLowerCase(java.util.Locale.ROOT)
                .contains("syntax error: failed at position 20 ('on'):")) => ()
        }
      }
      finally statement.close()
    } finally connection.close()
  }

  private def checkGrantSupported(): Boolean = {
    val connection = DriverManager.getConnection(
      s"jdbc:clickhouse://$clickHouseHost:$clickHousePort", UQContainers.CLICKHOUSE_USER, UQContainers.CLICKHOUSE_PASSWORD)
    try ClickHouseMetadataClientSuite.checkGrantSupported(connection)
    finally connection.close()
  }

  private def setupMetadataFixture(): Unit = {
    val perfDatabases = (1 to 20).map(index => f"uq_metadata_perf_$index%02d")
    withAdmin(Seq(
      s"DROP DATABASE IF EXISTS $metadataDatabase",
      s"CREATE DATABASE $metadataDatabase",
      s"CREATE TABLE $metadataDatabase.events (" +
        "id UInt64 COMMENT 'identifier', status Nullable(String) DEFAULT 'new', " +
        "tags Array(String), payload Tuple(code UInt32, message String)) " +
        "ENGINE=MergeTree PRIMARY KEY id ORDER BY id COMMENT 'business orders with \\'quote\\''",
      s"CREATE TABLE $metadataDatabase.no_comment (id UInt64) ENGINE=MergeTree ORDER BY id",
      s"CREATE TABLE $metadataDatabase.sorting_only (id UInt64) " +
        "ENGINE=MergeTree PRIMARY KEY tuple() ORDER BY id",
      s"CREATE TABLE $metadataDatabase.comment_traps " +
        "(id UInt64, note String DEFAULT 'COMMENT fake') " +
        "ENGINE=MergeTree ORDER BY id COMMENT 'real ''comment'''",
      s"CREATE VIEW $metadataDatabase.events_view AS SELECT id, status FROM $metadataDatabase.events",
      s"CREATE MATERIALIZED VIEW $metadataDatabase.events_mv ENGINE=Memory AS SELECT id FROM $metadataDatabase.events"
    ) ++ perfDatabases.map(database => s"CREATE DATABASE IF NOT EXISTS $database") ++ Seq(
      "CREATE USER IF NOT EXISTS uq_ordinary IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
      "CREATE USER IF NOT EXISTS uq_show_only IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
      "CREATE USER IF NOT EXISTS uq_role_user IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
      "CREATE USER IF NOT EXISTS uq_table_only IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
      "CREATE USER IF NOT EXISTS uq_create_only IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
      "CREATE ROLE IF NOT EXISTS uq_metadata_role",
      "GRANT SHOW DATABASES ON *.* TO uq_show_only, uq_role_user, uq_table_only, uq_create_only",
      s"GRANT SHOW TABLES ON $metadataDatabase.* TO uq_show_only, uq_role_user, uq_table_only, uq_create_only",
      s"GRANT SHOW COLUMNS ON $metadataDatabase.* TO uq_show_only, uq_role_user, uq_table_only, uq_create_only",
      s"GRANT SELECT, INSERT, ALTER UPDATE, ALTER DELETE, CREATE TABLE ON $metadataDatabase.* TO uq_metadata_role",
      "GRANT uq_metadata_role TO uq_role_user",
      "SET DEFAULT ROLE uq_metadata_role TO uq_role_user",
      "GRANT TABLE ENGINE ON Distributed TO uq_role_user",
      "GRANT SELECT(cluster) ON system.clusters TO uq_role_user",
      "GRANT REMOTE ON *.* TO uq_role_user",
      s"GRANT SELECT, INSERT ON $metadataDatabase.events TO uq_table_only",
      s"GRANT CREATE TABLE ON $metadataDatabase.* TO uq_create_only"
    ))
  }

  private def cleanupMetadataFixture(): Unit = {
    if (clickHouseHost == null) return
    val perfDatabases = (1 to 20).map(index => f"uq_metadata_perf_$index%02d")
    withAdmin(Seq(s"DROP DATABASE IF EXISTS $metadataDatabase") ++
      perfDatabases.map(database => s"DROP DATABASE IF EXISTS $database") ++ Seq(
      "DROP USER IF EXISTS uq_ordinary",
      "DROP USER IF EXISTS uq_show_only",
      "DROP USER IF EXISTS uq_role_user",
      "DROP USER IF EXISTS uq_table_only",
      "DROP USER IF EXISTS uq_create_only",
      "DROP ROLE IF EXISTS uq_metadata_role"))
  }

  // ==================== 原有方法 ====================

  test("listDatabases - 获取数据库列表") {
    val databases = client.listDatabases()
    println(s"Databases: $databases")
    assert(databases.nonEmpty, "Should return at least one database")
  }

  test("listTables - 获取表列表") {
    val databases = client.listDatabases()
    databases.foreach { db =>
      val tables = client.listTables(db)
      println(s"Tables in $db: $tables")
    }
  }

  test("listColumns - 获取字段列表") {
    val databases = client.listDatabases()
    databases.foreach { db =>
      val tables = client.listTables(db)
      tables.headOption.foreach { table =>
        val columns = client.listColumns(db, table)
        println(s"Columns in $db.$table: ${columns.map(_.name)}")
        assert(columns.nonEmpty, s"Table $db.$table should have columns")
        columns.foreach { c =>
          assert(c.name.nonEmpty, "Column name should not be empty")
          assert(c.dataType.nonEmpty, "Column dataType should not be empty")
        }
      }
    }
  }

  test("fetchSchemas - 获取所有 schema (JSON)") {
    val json = client.fetchSchemas()
    println(json)
    assert(json.contains("\"schemas\""), "Response should contain 'schemas' key")
  }

  test("fetchTables - 获取指定 schema 的 tables (JSON)") {
    val databases = client.listDatabases()
    databases.foreach { db =>
      val json = client.fetchTables(db)
      println(s"fetchTables($db): $json")
      assert(json.contains("\"tables\""), "Response should contain 'tables' key")
    }
  }

  test("fetchColumns - 获取指定 table 的 columns (JSON)，含丰富字段") {
    val databases = client.listDatabases()
    databases.foreach { db =>
      val tables = client.listTables(db)
      tables.headOption.foreach { table =>
        val json = client.fetchColumns(db, table)
        println(s"fetchColumns($db, $table): $json")
        assert(json.contains("\"columns\""), "Response should contain 'columns' key")
        assert(json.contains("\"data_type\""), "Response should contain 'data_type' field")
        assert(json.contains("\"nullable\""), "Response should contain 'nullable' field")
        assert(json.contains("\"comment\""), "Response should contain 'comment' field")
      }
    }
  }

  test("fetchAllMetadata - 获取全量元数据 (JSON)") {
    val json = client.fetchAllMetadata()
    println(s"fetchAllMetadata (first 300 chars): ${json.take(300)}")
    assert(json.contains("\"schemas\""), "Response should contain 'schemas' key")
    if (json.contains("\"columns\"")) {
      assert(json.contains("\"data_type\""), "Columns should contain 'data_type' when present")
    }
  }

  // ==================== 新增方法 ====================

  test("listTableComments - 获取表注释映射") {
    val databases = client.listDatabases()
    var tested = false
    databases.foreach { db =>
      val comments = client.listTableComments(db)
      println(s"Table comments in $db: $comments")
      comments.foreach { case (tableName, comment) =>
        assert(tableName.nonEmpty, "Table name should not be empty")
        assert(comment != null, "Comment should not be null")
      }
      tested = true
    }
    if (!tested) cancel("No databases available for listTableComments test")
  }

  test("listTableComments - 不存在的数据库返回空 Map") {
    val comments = client.listTableComments("___nonexistent_db___")
    assert(comments.isEmpty, "Non-existent database should return empty map")
  }

  test("fetchColumnDetails - 获取字段详情 JSON（含主键、排序键、索引标签）") {
    val databases = client.listDatabases()
    var tested = false
    databases.foreach { db =>
      val tables = client.listTables(db)
      tables.headOption.foreach { table =>
        val json = client.fetchColumnDetails(db, table)
        println(s"fetchColumnDetails($db, $table): $json")
        assert(json.contains("\"columns\""), "Response should contain 'columns' key")
        assert(json.contains("\"type\""), "Response should contain 'type' field")
        assert(json.contains("\"isPrimaryKey\""), "Response should contain 'isPrimaryKey' field")
        assert(json.contains("\"indexTags\""), "Response should contain 'indexTags' field")
        assert(json.contains("\"defaultValue\""), "Response should contain 'defaultValue' field")
        assert(json.contains("\"dateFormat\""), "Response should contain 'dateFormat' field")
        tested = true
      }
    }
    if (!tested) cancel("No tables available for fetchColumnDetails test")
  }

  test("SHOW metadata preserves comments, complex types, keys, views and column order") {
    val tables = client.listTables(metadataDatabase)
    assert(Seq("comment_traps", "events", "events_mv", "events_view", "no_comment", "sorting_only")
      .forall(tables.contains))
    assert(!tables.exists(ClickHouseMetadataClient.isInternalTable))
    val comments = client.listTableComments(metadataDatabase)
    assert(comments("events") == "business orders with 'quote'")
    assert(comments("no_comment").isEmpty)
    assert(comments("comment_traps") == "real 'comment'")

    val columns = client.listColumnDetails(metadataDatabase, "events")
    assert(columns.map(_.name) == Seq("id", "status", "tags", "payload"))
    assert(columns.find(_.name == "status").exists(column => column.nullable && column.defaultValue == "'new'"))
    assert(columns.find(_.name == "tags").exists(_.`type` == "Array(String)"))
    assert(columns.find(_.name == "payload").exists(_.`type`.startsWith("Tuple(")))
    val keys = client.listTableKeyInfo(metadataDatabase, "events")
    assert(keys._1 == Seq("id"))
    assert(keys._2 == Seq("id"))
    val sortingOnly = client.listTableKeyInfo(metadataDatabase, "sorting_only")
    assert(sortingOnly._1.isEmpty)
    assert(sortingOnly._2 == Seq("id"))
  }

  test("SHOW-only user reads structure without SELECT permission") {
    assert(showOnlyClient.listDatabases().contains(metadataDatabase))
    assert(showOnlyClient.listTables(metadataDatabase).contains("events"))
    assert(showOnlyClient.listColumns(metadataDatabase, "events").map(_.name) ==
      Seq("id", "status", "tags", "payload"))

    val jdbcUrl = s"jdbc:clickhouse://$clickHouseHost:$clickHousePort"
    val adminConnection = DriverManager.getConnection(
      jdbcUrl, UQContainers.CLICKHOUSE_USER, UQContainers.CLICKHOUSE_PASSWORD)
    try {
      val statement = adminConnection.createStatement()
      try {
        statement.execute("CREATE TEMPORARY TABLE uq_scala_temporary (id UInt64)")
        assert(!showOnlyClient.listTables(metadataDatabase).contains("uq_scala_temporary"))
      } finally statement.close()
    } finally adminConnection.close()

    val connection = DriverManager.getConnection(jdbcUrl, "uq_show_only", password)
    try {
      val statement = connection.createStatement()
      try intercept[SQLException](statement.executeQuery(s"SELECT count() FROM $metadataDatabase.events"))
      finally statement.close()
    } finally connection.close()
  }

  test("database privileges distinguish role, table-only, create-only and ordinary users") {
    val grantSupported = checkGrantSupported()
    val role = roleClient.listDatabasePrivileges().find(_.database == metadataDatabase).get
    val roleValues = Seq(role.canSelect, role.canInsert, role.canUpdate, role.canDelete, role.canCreateTable)
    if (grantSupported) {
      assert(roleValues.forall(_.contains(true)), role.toString)
      assert(role.canCreateDistributedTable.contains(true))
    } else {
      assert((roleValues :+ role.canCreateDistributedTable).forall(_.isEmpty), role.toString)
    }
    val distributedTable = s"$metadataDatabase.role_distributed_probe"
    val roleConnection = DriverManager.getConnection(
      s"jdbc:clickhouse://$clickHouseHost:$clickHousePort", "uq_role_user", password)
    try {
      val statement = roleConnection.createStatement()
      try statement.execute(
        s"CREATE TABLE $distributedTable (id UInt64) " +
          s"ENGINE=Distributed('uq_test_cluster', '$metadataDatabase', 'events', rand())")
      finally statement.close()
    } finally {
      roleConnection.close()
      withAdmin(Seq(s"DROP TABLE IF EXISTS $distributedTable"))
    }

    val tableOnly = tableOnlyClient.listDatabasePrivileges().find(_.database == metadataDatabase).get
    val tableValues = Seq(tableOnly.canSelect, tableOnly.canInsert, tableOnly.canUpdate,
      tableOnly.canDelete, tableOnly.canCreateTable, tableOnly.canCreateDistributedTable)
    if (grantSupported) assert(tableValues.forall(_.contains(false)))
    else assert(tableValues.forall(_.isEmpty))

    val createOnly = createOnlyClient.listDatabasePrivileges().find(_.database == metadataDatabase).get
    if (grantSupported) {
      assert(createOnly.canCreateTable.contains(true))
      assert(createOnly.canCreateDistributedTable.contains(false))
    } else {
      assert(createOnly.canCreateTable.isEmpty && createOnly.canCreateDistributedTable.isEmpty)
    }
    assert(!ordinaryClient.listDatabases().contains(metadataDatabase))
  }

  test("database privilege serial baseline records twenty visible databases") {
    val started = System.nanoTime()
    val privileges = client.listDatabasePrivileges()
    val elapsedMillis = (System.nanoTime() - started) / 1000000L
    assert((1 to 20).forall(index => privileges.exists(_.database == f"uq_metadata_perf_$index%02d")))
    println(s"ClickHouse database privilege serial baseline: databases=${privileges.size}, elapsedMs=$elapsedMillis")
  }
}
