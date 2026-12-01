package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.{BaseIT, DorisCompatibility, UQContainers}
import com.portofino.unifiedquery.config.{DorisConfig, GravitinoConfig}
import com.portofino.unifiedquery.connector.{ConnectionPools, DorisEngine, GravitinoClient}
import org.scalatest.{DoNotDiscover, Tag}

import java.sql.{Connection, ResultSet, SQLException}
import java.util.UUID
import scala.collection.mutable.ListBuffer
import scala.util.Using

@DoNotDiscover
class DorisMetadataCompatibilityIT extends BaseIT {

  private val MetadataDatabase = "uq_scala_metadata_access"
  private val MetadataUser = "uq_scala_metadata_user"

  private val tables = Seq(
    "uq_doris_compat_duplicate" ->
      """CREATE TABLE test.uq_doris_compat_duplicate (
        |  id BIGINT NOT NULL COMMENT 'identifier',
        |  amount DECIMAL(18, 2) NULL DEFAULT '1.25' COMMENT '金额',
        |  created_at DATETIME NULL DEFAULT CURRENT_TIMESTAMP,
        |  label VARCHAR(32) NULL DEFAULT ''
        |) DUPLICATE KEY(id)
        |COMMENT 'compat people'
        |DISTRIBUTED BY HASH(id) BUCKETS 1
        |PROPERTIES ('replication_num' = '1')""".stripMargin,
    "uq_doris_compat_unique" ->
      """CREATE TABLE test.uq_doris_compat_unique (
        |  id BIGINT NOT NULL COMMENT 'identifier',
        |  value VARCHAR(32) NULL
        |) UNIQUE KEY(id)
        |DISTRIBUTED BY HASH(id) BUCKETS 1
        |PROPERTIES ('replication_num' = '1')""".stripMargin,
    "uq_doris_compat_aggregate" ->
      """CREATE TABLE test.uq_doris_compat_aggregate (
        |  id BIGINT NOT NULL COMMENT 'identifier',
        |  value BIGINT SUM NULL DEFAULT '0'
        |) AGGREGATE KEY(id)
        |DISTRIBUTED BY HASH(id) BUCKETS 1
        |PROPERTIES ('replication_num' = '1')""".stripMargin)

  test("Doris default metadata preserves the JDBC fixture on the SHOW backend", Tag("integration"), DorisCompatibility) {
    Using.resource(connectionPools.getOrCreateDataSource(DorisEngine).getConnection) { connection =>
      prepareTables(connection)
      try {
        val metadata = connection.getMetaData
        assert(!metadata.getClass.getName.contains("DatabaseMetaDataUsingInfoSchema"))
        val provider = new JdbcMetadataProvider(
          connectionPools,
          DorisEngine,
          "compat_catalog",
          physicalCatalog = Some("test"),
          defaultSchema = Some("test"))

        val listed = provider.listTables("compat_catalog", "test")
          .filter(_.name.startsWith("uq_doris_compat_"))
        assert(listed.map(_.name) == tables.map(_._1).sorted)

        tables.foreach { case (name, _) =>
          val loaded = provider.loadTable("compat_catalog", "test", name)
          println(s"DORIS_COMPAT_TABLE[$name]=${renderTable(loaded)}")
          assert(loaded.columns.nonEmpty)
          assert(loaded.columns.forall(!_.isPrimaryKey))

          val rawKeys = queryRows(connection,
            s"SHOW FULL COLUMNS FROM `internal`.`test`.`$name`", "Key")
          val showKeys = queryRows(connection,
            s"SHOW KEYS FROM `internal`.`test`.`$name`", "Key_name")
          val jdbcPrimaryKeys = Using.resource(metadata.getPrimaryKeys("test", null, name)) { resultSet =>
            readColumn(resultSet, "COLUMN_NAME")
          }
          println(s"DORIS_COMPAT_KEYS[$name]=fullColumns=${rawKeys.mkString("[", ",", "]")};" +
            s"showKeys=${showKeys.mkString("[", ",", "]")};" +
            s"jdbcPrimaryKeys=${jdbcPrimaryKeys.mkString("[", ",", "]")}")
          assert(jdbcPrimaryKeys.isEmpty)
        }

        val duplicate = provider.loadTable("compat_catalog", "test", tables.head._1)
        assert(duplicate.comment.isEmpty)
        assert(duplicate.columns.map(_.comment) == Seq("identifier", "金额", "", ""))

        Using.resource(connection.prepareStatement("SELECT ? AS value")) { statement =>
          statement.setInt(1, 7)
          Using.resource(statement.executeQuery()) { resultSet =>
            assert(resultSet.next())
            assert(resultSet.getInt("value") == 7)
          }
        }
      } finally dropTables(connection)
    }
  }

  test("Doris instance metadata is SHOW-only and Gravitino objects are its subset",
    Tag("integration"), DorisCompatibility) {
    val infrastructure = UQContainers.getInstance()
    Using.resource(connectionPools.getOrCreateDataSource(DorisEngine).getConnection) { connection =>
      prepareTables(connection)
      val extraTables = Seq(
        "test.uq_scala_metadata_complex",
        "test.`table`")
      try {
        execute(connection,
          """CREATE TABLE test.uq_scala_metadata_complex (
            |  id BIGINT NOT NULL,
            |  values_array ARRAY<INT>,
            |  values_map MAP<STRING, INT>,
            |  value_struct STRUCT<a:INT>
            |) DUPLICATE KEY(id)
            |DISTRIBUTED BY HASH(id) BUCKETS 1
            |PROPERTIES ('replication_num'='1')""".stripMargin)
        execute(connection,
          """CREATE TABLE test.`table` (`order id.name` BIGINT NOT NULL)
            |DUPLICATE KEY(`order id.name`)
            |DISTRIBUTED BY HASH(`order id.name`) BUCKETS 1
            |PROPERTIES ('replication_num'='1')""".stripMargin)

        val direct = new DorisInstanceMetadataProvider(connectionPools, "direct_catalog")
        assert(direct.engine == "doris")
        val directSchemas = direct.listSchemas("direct_catalog")
        assert(directSchemas.exists(_.name == "test"))
        val directTables = direct.listTables("direct_catalog", "test")
        assert(directTables.exists(_.name == tables.head._1))
        assert(directTables.exists(_.name == "table"))

        val special = direct.loadTable("direct_catalog", "test", "table")
        assert(special.columns.map(_.name) == Seq("order id.name"))
        val complex = direct.loadTable("direct_catalog", "test", "uq_scala_metadata_complex")
        assert(complex.columns(1).dataType.toLowerCase.startsWith("array"))
        assert(complex.columns(2).dataType.toLowerCase.startsWith("map"))
        assert(complex.columns(3).dataType.toLowerCase.startsWith("struct"))

        val privilege = direct.listDatabasePrivileges("direct_catalog").find(_.name == "test").get
        assert(Seq(privilege.canSelect, privilege.canInsert, privilege.canUpdate, privilege.canDelete)
          .forall(_.contains(true)))
        assert(privilege.canCreateTable.isEmpty)
        assert(privilege.canCreateDistributedTable.isEmpty)

        val gravitino = new GravitinoMetadataProvider(new GravitinoClient(GravitinoConfig(
          infrastructure.getGravitinoHost,
          infrastructure.getGravitinoPort.toString,
          "it_test_metalake")))
        val gravitinoSchemas = gravitino.listSchemas("doris")
        assert(gravitinoSchemas.map(_.name).toSet.subsetOf(directSchemas.map(_.name).toSet))
        val gravitinoTables = gravitino.listTables("doris", "test")
        assert(gravitinoTables.map(_.name).toSet.subsetOf(directTables.map(_.name).toSet))
        val directScalar = direct.loadTable("direct_catalog", "test", tables.head._1)
        val gravitinoScalar = gravitino.loadTable("doris", "test", tables.head._1)
        assert(gravitinoScalar.tableType == directScalar.tableType)
        assert(gravitinoScalar.columns.map(_.name) == directScalar.columns.map(_.name))
        gravitinoScalar.columns.zip(directScalar.columns).foreach { case (primary, fallback) =>
          assert(primary.dataType == fallback.dataType)
          assert(primary.nullable == fallback.nullable)
          assert(primary.comment == fallback.comment)
          assert(primary.ordinalPosition == fallback.ordinalPosition)
        }
      } finally {
        extraTables.foreach(name => execute(connection, s"DROP TABLE IF EXISTS $name"))
        dropTables(connection)
      }
    }
  }

  test("Doris metadata works after precise information_schema revocation", Tag("integration"), DorisCompatibility) {
    val infrastructure = UQContainers.getInstance()
    val password = Option(System.getenv("UQ_DORIS_METADATA_IT_PASSWORD"))
      .filter(_.nonEmpty)
      .getOrElse(s"UQ_DORIS_METADATA_${UUID.randomUUID().toString.replace("-", "")}")
    assert(password.matches("[A-Za-z0-9_-]{12,128}"),
      "UQ_DORIS_METADATA_IT_PASSWORD must be a 12-128 character safe fixture secret")
    val admin = connectionPools.getOrCreateDataSource(DorisEngine).getConnection
    val restrictedPools = new ConnectionPools
    try {
      cleanupRestrictedFixture(admin)
      execute(admin, s"CREATE DATABASE internal.$MetadataDatabase")
      execute(admin,
        s"""CREATE TABLE internal.$MetadataDatabase.events (
           |  id BIGINT NOT NULL COMMENT 'identifier', value VARCHAR(32) NULL DEFAULT 'x'
           |) DUPLICATE KEY(id) COMMENT 'people'
           |DISTRIBUTED BY HASH(id) BUCKETS 1
           |PROPERTIES ('replication_num'='1')""".stripMargin)
      execute(admin, s"CREATE USER '$MetadataUser'@'%' IDENTIFIED BY '$password'")
      execute(admin,
        s"GRANT SELECT_PRIV, LOAD_PRIV ON internal.$MetadataDatabase.* TO '$MetadataUser'@'%'")
      execute(admin,
        s"REVOKE SELECT_PRIV ON internal.information_schema.* FROM '$MetadataUser'@'%'")

      restrictedPools.register(DorisEngine, DorisConfig(
        infrastructure.getDorisHost,
        infrastructure.getDorisPort.toString,
        MetadataUser,
        password,
        MetadataDatabase))
      val defaultProvider = new JdbcMetadataProvider(
        restrictedPools,
        DorisEngine,
        "restricted_default",
        physicalCatalog = Some(MetadataDatabase),
        defaultSchema = Some(MetadataDatabase))
      val instanceProvider = new DorisInstanceMetadataProvider(
        restrictedPools, "restricted_instance")

      val restrictedConnection = restrictedPools.getOrCreateDataSource(DorisEngine).getConnection
      try {
        assert(!restrictedConnection.getMetaData.getClass.getName
          .contains("DatabaseMetaDataUsingInfoSchema"))
        assert(defaultProvider.listSchemas("restricted_default").map(_.name) == Seq(MetadataDatabase))
        val loaded = defaultProvider.loadTable(
          "restricted_default", MetadataDatabase, "events")
        assert(loaded.columns.map(_.name) == Seq("id", "value"))
        assert(loaded.columns.forall(!_.isPrimaryKey))
        Using.resource(restrictedConnection.prepareStatement(
          s"SELECT value FROM $MetadataDatabase.events WHERE id = ?")) { statement =>
          statement.setLong(1, -1L)
          Using.resource(statement.executeQuery())(resultSet => assert(!resultSet.next()))
        }
        val privilege = instanceProvider.listDatabasePrivileges("restricted_instance")
          .find(_.name == MetadataDatabase).get
        assert(privilege.canSelect.contains(true))
        assert(privilege.canInsert.contains(true))
        assert(privilege.canUpdate.contains(true))
        assert(privilege.canDelete.contains(true))
        assert(privilege.canCreateTable.isEmpty)
        assert(privilege.canCreateDistributedTable.isEmpty)
      } finally restrictedConnection.close()
    } finally {
      restrictedPools.closeAllPools()
      cleanupRestrictedFixture(admin)
      admin.close()
    }
  }

  test("Doris metadata keeps a visible view when its definition is restricted",
    Tag("integration"), DorisCompatibility) {
    val uq = UQContainers.getInstance()
    val suffix = UUID.randomUUID().toString.replace("-", "").take(12)
    val user = s"uq_scala_view_user_$suffix"
    val table = s"uq_scala_view_source_$suffix"
    val view = s"uq_scala_restricted_view_$suffix"
    val password = s"UQ_DORIS_VIEW_${UUID.randomUUID().toString.replace("-", "")}"
    val restrictedPools = new ConnectionPools

    Using.resource(connectionPools.getOrCreateDataSource(DorisEngine).getConnection) { admin =>
      try {
        execute(admin, s"CREATE TABLE test.$table (id BIGINT) DUPLICATE KEY(id) " +
          "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')")
        execute(admin, s"CREATE VIEW test.$view AS SELECT id FROM test.$table")
        execute(admin, s"CREATE USER '$user'@'%' IDENTIFIED BY '$password'")
        execute(admin, s"GRANT SELECT_PRIV ON internal.test.$view TO '$user'@'%'")
        restrictedPools.register(DorisEngine, DorisConfig(
          uq.getDorisHost, uq.getDorisPort.toString, user, password, "test"))
        Using.resource(restrictedPools.getOrCreateDataSource(DorisEngine).getConnection) { restricted =>
          intercept[SQLException] {
            execute(restricted, s"SHOW CREATE VIEW internal.test.$view")
          }
        }

        val provider = new DorisInstanceMetadataProvider(restrictedPools, "restricted")
        val visible = provider.listTables("restricted", "test").find(_.name == view)
        assert(visible.exists(table => table.tableType == "VIEW" && table.comment.isEmpty))
      } finally {
        restrictedPools.closeAllPools()
        execute(admin, s"DROP USER IF EXISTS '$user'@'%'")
        execute(admin, s"DROP VIEW IF EXISTS test.$view")
        execute(admin, s"DROP TABLE IF EXISTS test.$table")
      }
    }
  }

  private def prepareTables(connection: Connection): Unit = {
    dropTables(connection)
    Using.resource(connection.createStatement()) { statement =>
      tables.foreach { case (_, ddl) => statement.execute(ddl) }
    }
  }

  private def dropTables(connection: Connection): Unit =
    Using.resource(connection.createStatement()) { statement =>
      tables.foreach { case (name, _) => statement.execute(s"DROP TABLE IF EXISTS test.$name") }
    }

  private def execute(connection: Connection, sql: String): Unit =
    Using.resource(connection.createStatement())(_.execute(sql))

  private def cleanupRestrictedFixture(connection: Connection): Unit = {
    try execute(connection, s"DROP USER IF EXISTS '$MetadataUser'@'%'")
    catch { case _: Throwable => () }
    try execute(connection, s"DROP DATABASE IF EXISTS internal.$MetadataDatabase")
    catch { case _: Throwable => () }
  }

  private def queryRows(connection: Connection, sql: String, column: String): Seq[String] =
    Using.resource(connection.createStatement()) { statement =>
      Using.resource(statement.executeQuery(sql))(readColumn(_, column))
    }

  private def readColumn(resultSet: ResultSet, column: String): Seq[String] = {
    val result = ListBuffer.empty[String]
    while (resultSet.next()) result += Option(resultSet.getString(column)).getOrElse("")
    result.toSeq
  }

  private def renderTable(table: TableMetadata): String = {
    val columns = table.columns.map { column =>
      s"${column.name}:${column.dataType}:${column.nullable}:${column.comment}:" +
        s"${column.ordinalPosition}:${column.defaultValue}:${column.isPrimaryKey}:" +
        column.properties.toSeq.sortBy(_._1).mkString("{", ",", "}")
    }.mkString("[", ",", "]")
    s"type=${table.tableType};comment=${table.comment};storage=${table.storageFormat};" +
      s"columns=$columns;properties=${table.properties.toSeq.sortBy(_._1).mkString("{", ",", "}")}"
  }
}
