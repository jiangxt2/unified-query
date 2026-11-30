package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.UQHiveContainer
import com.portofino.unifiedquery.config.{HiveConfig, HiveConnectionOptions}
import com.portofino.unifiedquery.connector.{ConnectionPools, GravitinoClient, HiveEngine}
import com.portofino.unifiedquery.operations.TableOperations
import org.scalatest.{BeforeAndAfterAll, DoNotDiscover, Tag}
import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.util.Using

@DoNotDiscover
class HiveServer2MetadataIT extends AnyFunSuite with BeforeAndAfterAll {
  private val infrastructure = UQHiveContainer.getInstance()
  private val pools = new ConnectionPools()
  private val adminPools = new ConnectionPools()
  private val restrictedPools = new ConnectionPools()
  private val database = s"uq_hs2_metadata_${System.nanoTime()}"
  private val otherDatabase = s"${database}_other"
  private val authorizationDatabase = s"${database}_authz"
  private val operationTimeout = 120.seconds
  private lazy val hiveConfig = HiveConfig(
    host = infrastructure.getHost,
    port = infrastructure.getHiveServer2Port.toString,
    username = Option(System.getenv("UQ_HIVE_USERNAME")).getOrElse("root"),
    password = Option(System.getenv("UQ_HIVE_PASSWORD")).getOrElse("hive"),
    database = "default",
    queryTimeoutSeconds = operationTimeout.toSeconds.toInt,
    driverClassName = Option(System.getenv("UQ_HIVE_JDBC_DRIVER_CLASS"))
      .getOrElse("org.apache.hive.jdbc.HiveDriver"))

  override def beforeAll(): Unit = {
    infrastructure.start()
    assert(infrastructure.hasLdapEndpoint,
      "LDAP + TLS HiveServer2 endpoint is required for the authorization IT")
    pools.register(HiveEngine, hiveConfig)
    adminPools.register(HiveEngine, ldapConfig(
      UQHiveContainer.LDAP_ADMIN_USER, UQHiveContainer.LDAP_ADMIN_PASSWORD))
    restrictedPools.register(HiveEngine, ldapConfig(
      UQHiveContainer.LDAP_USER, UQHiveContainer.LDAP_PASSWORD))
    Await.result(TableOperations.executeUpdate(
      pools, HiveEngine, s"CREATE DATABASE IF NOT EXISTS `$database`"), operationTimeout)
    Await.result(TableOperations.executeUpdate(
      pools, HiveEngine, s"CREATE DATABASE IF NOT EXISTS `$otherDatabase`"), operationTimeout)
    Await.result(TableOperations.executeUpdate(
      pools,
      HiveEngine,
      s"CREATE TABLE `$database`.`items_2026` (" +
        "id INT COMMENT 'identifier', amount DECIMAL(18,2), bare_decimal DECIMAL, tags ARRAY<STRING>, " +
        "attributes MAP<STRING,INT>, payload STRUCT<label:STRING,score:INT>, " +
        "nested_payload ARRAY<STRUCT<name:STRING,metrics:MAP<STRING,INT>>>, " +
        "choice UNIONTYPE<INT,STRING>, empty_comment STRING) " +
        "COMMENT 'items table' PARTITIONED BY (region STRING COMMENT 'partition region') " +
        "STORED AS TEXTFILE"), operationTimeout)
    Await.result(TableOperations.executeUpdate(
      pools,
      HiveEngine,
      s"ALTER TABLE `$database`.`items_2026` ADD IF NOT EXISTS PARTITION (`region`='cn')"),
      operationTimeout)
    Await.result(TableOperations.executeUpdate(
      pools, HiveEngine,
      s"CREATE EXTERNAL TABLE `$database`.`external_items` (id INT) COMMENT 'external table' " +
        s"STORED AS TEXTFILE LOCATION 'file:///tmp/$database-external'"), operationTimeout)
    Await.result(TableOperations.executeUpdate(
      pools, HiveEngine,
      s"CREATE VIEW `$database`.`items_view` COMMENT 'items view' AS " +
        s"SELECT id, region FROM `$database`.`items_2026`"), operationTimeout)
    Await.result(TableOperations.executeUpdate(
      pools, HiveEngine, s"CREATE TABLE `$database`.`itemsx2026` (id INT) STORED AS TEXTFILE"),
      operationTimeout)
    Await.result(TableOperations.executeUpdate(
      pools, HiveEngine, s"CREATE TABLE `$otherDatabase`.`other_items` (id INT) STORED AS TEXTFILE"),
      operationTimeout)
    withAdminStatement { statement =>
      statement.execute("SET ROLE admin")
      statement.execute(
        s"CREATE DATABASE IF NOT EXISTS `$authorizationDatabase` " +
          s"LOCATION 'file:///tmp/$authorizationDatabase.db'")
      statement.execute(
        s"CREATE TABLE `$authorizationDatabase`.`readable_table` (id INT COMMENT 'readable') " +
          "STORED AS TEXTFILE")
      statement.execute(
        s"CREATE TABLE `$authorizationDatabase`.`denied_table` (id INT COMMENT 'denied') " +
          "STORED AS TEXTFILE")
      statement.execute(
        s"GRANT SELECT ON TABLE `$authorizationDatabase`.`readable_table` " +
          s"TO USER ${UQHiveContainer.LDAP_USER}")
    }
    infrastructure.startGravitino()
  }

  override def afterAll(): Unit = {
    try {
      withAdminStatement { statement =>
        statement.execute("SET ROLE admin")
        statement.execute(s"DROP DATABASE IF EXISTS `$authorizationDatabase` CASCADE")
      }
      Await.result(TableOperations.executeUpdate(
        pools, HiveEngine, s"DROP DATABASE IF EXISTS `$database` CASCADE"), operationTimeout)
      Await.result(TableOperations.executeUpdate(
        pools, HiveEngine, s"DROP DATABASE IF EXISTS `$otherDatabase` CASCADE"), operationTimeout)
    }
    finally {
      restrictedPools.closeAllPools()
      adminPools.closeAllPools()
      pools.closeAllPools()
      infrastructure.close()
    }
  }

  test("real HiveServer2 structured operations map complete basic metadata and fallback",
    Tag("integration")) {
    val provider = new HiveServer2MetadataProvider(pools, "hive_catalog", "default")
    assert(provider.source == JdbcMetadataSource)
    assert(provider.listCatalogs() == Seq(CatalogMetadata(
      "hive_catalog", "RELATIONAL", "hive",
      Map("engine" -> "hive", "database" -> "default", "metadataTransport" -> "hiveserver2"))))
    val schemas = provider.listSchemas("hive_catalog")
    assert(Set(database, otherDatabase).subsetOf(schemas.map(_.name).toSet))
    val withoutSystemSchemas = provider.listSchemas(
      "hive_catalog", includeSystemSchemas = false)
    assert(Set(database, otherDatabase).subsetOf(withoutSystemSchemas.map(_.name).toSet))
    assert(!withoutSystemSchemas.exists(schema =>
      Set("sys", "information_schema").contains(
        schema.name.toLowerCase(java.util.Locale.ROOT))))
    val tables = provider.listTables("hive_catalog", database)
    assert(Set("items_2026", "itemsx2026", "external_items", "items_view")
      .subsetOf(tables.map(_.name).toSet))
    assert(tables.forall(_.tableType.nonEmpty))
    val table = provider.loadTable("hive_catalog", database, "items_2026")
    assert(table.comment == "items table")
    assert(table.columns.map(_.name) == Seq(
      "id", "amount", "bare_decimal", "tags", "attributes", "payload", "nested_payload",
      "choice", "empty_comment", "region"))
    assert(table.columns.map(_.dataType) == Seq(
      "INT", "DECIMAL(18,2)", "DECIMAL(10,0)", "array<string>", "map<string,int>",
      "struct<label:string,score:int>",
      "array<struct<name:string,metrics:map<string,int>>>", "uniontype<int,string>",
      "STRING", "STRING"))
    assert(table.columns.map(_.ordinalPosition) == (1 to 10))
    assert(table.columns.forall(_.defaultValue.isEmpty))
    assert(table.columns.head.comment == "identifier")
    assert(table.columns(8).comment.isEmpty)
    assert(table.columns.last.comment == "partition region")
    assert(table.partitionKeys.isEmpty && table.partitions.isEmpty)
    assert(provider.loadTable("hive_catalog", database, "external_items").comment == "external table")
    assert(provider.loadTable("hive_catalog", database, "items_view").comment == "items view")

    val unavailable = intercept[MetadataProviderException] {
      provider.listPartitions("hive_catalog", database, "items_2026", 10)
    }
    assert(unavailable.errorClass == MetadataUnavailableError)
    val privileges = provider.listDatabasePrivileges("hive_catalog")
      .filter(value => Set(database, otherDatabase).contains(value.name))
    assert(privileges.size == 2)
    assert(privileges.forall(value => Seq(
      value.canSelect, value.canInsert, value.canUpdate, value.canDelete,
      value.canCreateTable, value.canCreateDistributedTable).forall(_.isEmpty)))

    val missing = intercept[MetadataProviderException] {
      provider.loadTable("hive_catalog", database, "missing")
    }
    assert(missing.errorClass == MetadataNotFoundError)

    val directConfig = DirectMetadataConfig(
      "hive",
      infrastructure.getHost,
      infrastructure.getHiveServer2Port,
      hiveConfig.username,
      hiveConfig.password,
      Some(hiveConfig.database),
      Some("hive_catalog"))
    val resolver = MetadataResolverFactory.newResolver(MetadataResolverConfig(
      GravitinoThenDirect,
      Some(directConfig),
      Some(GravitinoMetadataConfig(
        GravitinoConnection("127.0.0.1", 1),
        "unavailable"))))
    val fallbackCatalogs = resolver.listCatalogs()
    assert(fallbackCatalogs.source == JdbcMetadataSource)
    assert(fallbackCatalogs.fallback)
    assert(fallbackCatalogs.data.map(_.name) == Seq("hive_catalog"))
    val fallback = resolver.listSchemas("hive_catalog")
    assert(fallback.source == JdbcMetadataSource)
    assert(fallback.fallback)
    assert(fallback.data.exists(_.name == database))

    val directResolver = MetadataResolverFactory.newResolver(
      MetadataResolverConfig(DirectOnly, Some(directConfig)))
    val directCatalogs = directResolver.listCatalogs()
    assert(directCatalogs.source == JdbcMetadataSource)
    assert(!directCatalogs.fallback)
    assert(directCatalogs.data.map(_.name) == Seq("hive_catalog"))
    val direct = directResolver.listSchemas("hive_catalog")
    assert(direct.source == JdbcMetadataSource)
    assert(!direct.fallback)
    assert(direct.data.exists(_.name == database))
    resolver.close()
    directResolver.close()
    assert(pools.getPoolStats(HiveEngine).exists(_("activeConnections") == 0))
  }

  test("real Gravitino Hive table detail maps structured types and nullable columns",
    Tag("integration")) {
    val provider = new GravitinoMetadataProvider(new GravitinoClient(
      s"http://${infrastructure.getGravitinoHost}:${infrastructure.getGravitinoPort}",
      UQHiveContainer.GRAVITINO_METALAKE))

    val tables = provider.listTables(UQHiveContainer.GRAVITINO_CATALOG, database)
    assert(tables.exists(_.name == "items_2026"))

    val table = provider.loadTable(
      UQHiveContainer.GRAVITINO_CATALOG, database, "items_2026")
    val columns = provider.listColumns(
      UQHiveContainer.GRAVITINO_CATALOG, database, "items_2026")
    assert(table.columns.map(_.name) == Seq(
      "id", "amount", "bare_decimal", "tags", "attributes", "payload", "nested_payload",
      "choice", "empty_comment", "region"))
    assert(table.columns.map(_.dataType) == Seq(
      "integer", "decimal(18,2)", "decimal(10,0)", "list<string>",
      "map<string,integer>", "struct<label:string NULL,score:integer NULL>",
      "list<struct<name:string NULL,metrics:map<string,integer> NULL>>",
      "union<integer,string>", "string", "string"))
    assert(table.columns.forall(_.nullable))
    assert(columns == table.columns)
    assert(table.partitionKeys.map(_.name) == Seq("region"))
    assert(table.partitionKeys.head.isPartitionKey)
  }

  test("real SQL-standard authorization denies GetColumns until SELECT is granted",
    Tag("integration")) {
    val provider = new HiveServer2MetadataProvider(restrictedPools, "hive_catalog", "default")
    val listed = provider.listTables("hive_catalog", authorizationDatabase)
    assert(Set("readable_table", "denied_table").subsetOf(listed.map(_.name).toSet))
    assert(provider.loadTable("hive_catalog", authorizationDatabase, "readable_table")
      .columns.map(_.name) == Seq("id"))

    val denied = intercept[MetadataProviderException] {
      provider.loadTable("hive_catalog", authorizationDatabase, "denied_table")
    }
    assert(denied.errorClass == MetadataPermissionError)
    assert(!denied.errorClass.allowsFallback)
    val privilege = provider.listDatabasePrivileges("hive_catalog")
      .find(_.name == authorizationDatabase).get
    assert(Seq(privilege.canSelect, privilege.canInsert, privilege.canUpdate,
      privilege.canDelete, privilege.canCreateTable,
      privilege.canCreateDistributedTable).forall(_.isEmpty))

    withAdminStatement { statement =>
      statement.execute("SET ROLE admin")
      statement.execute(
        s"GRANT SELECT ON TABLE `$authorizationDatabase`.`denied_table` " +
          s"TO USER ${UQHiveContainer.LDAP_USER}")
    }
    assert(provider.loadTable("hive_catalog", authorizationDatabase, "denied_table")
      .columns.map(_.name) == Seq("id"))
    assert(restrictedPools.getPoolStats(HiveEngine).exists(_("activeConnections") == 0))
  }

  private def ldapConfig(username: String, password: String): HiveConfig =
    HiveConfig.withConnectionOptions(HiveConfig(
      host = infrastructure.getHost,
      port = infrastructure.getLdapHiveServer2Port.toString,
      username = username,
      password = password,
      database = "default",
      queryTimeoutSeconds = operationTimeout.toSeconds.toInt,
      driverClassName = Option(System.getenv("UQ_HIVE_JDBC_DRIVER_CLASS"))
        .getOrElse("org.apache.hive.jdbc.HiveDriver")), HiveConnectionOptions(
      authMechanism = "PLAIN",
      sslEnabled = true,
      sslTrustStore = Some(infrastructure.getLdapTrustStore.toString),
      sslTrustStorePassword = Some(infrastructure.getLdapTrustStorePassword)))

  private def withAdminStatement(operation: java.sql.Statement => Unit): Unit =
    Using.resource(adminPools.getOrCreateDataSource(HiveEngine).getConnection) { connection =>
      Using.resource(connection.createStatement())(operation)
    }
}
