package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.UQHiveContainer
import com.portofino.unifiedquery.config.{HiveConfig, HiveConnectionOptions}
import com.portofino.unifiedquery.connector.{ConnectionPools, HiveEngine}
import org.scalatest.{BeforeAndAfterAll, DoNotDiscover, Tag}
import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

@DoNotDiscover
class HiveServer2IT extends AnyFunSuite with BeforeAndAfterAll {
  private val infrastructure = UQHiveContainer.getInstance()
  private val pools = new ConnectionPools()
  private val ldapPools = new ConnectionPools()
  private val operationTimeout = 180.seconds

  override def beforeAll(): Unit = {
    infrastructure.start()
    pools.register(HiveEngine, HiveConfig(
      host = infrastructure.getHost,
      port = infrastructure.getHiveServer2Port.toString,
      // The dedicated container's warehouse is owned by root. Authentication is
      // NONE, so this test identity exercises DDL without changing HDFS globally.
      username = Option(System.getenv("UQ_HIVE_USERNAME")).getOrElse("root"),
      password = Option(System.getenv("UQ_HIVE_PASSWORD")).getOrElse("hive"),
      database = Option(System.getenv("UQ_HIVE_DATABASE")).getOrElse("default"),
      fetchSize = 64,
      queryTimeoutSeconds = operationTimeout.toSeconds.toInt,
      driverClassName = Option(System.getenv("UQ_HIVE_JDBC_DRIVER_CLASS"))
        .getOrElse("org.apache.hive.jdbc.HiveDriver")))
    if (infrastructure.hasLdapEndpoint) {
      ldapPools.register(HiveEngine, HiveConfig.withConnectionOptions(HiveConfig(
        host = infrastructure.getHost,
        port = infrastructure.getLdapHiveServer2Port.toString,
        username = UQHiveContainer.LDAP_USER,
        password = UQHiveContainer.LDAP_PASSWORD,
        database = "default",
        queryTimeoutSeconds = operationTimeout.toSeconds.toInt,
        driverClassName = Option(System.getenv("UQ_HIVE_JDBC_DRIVER_CLASS"))
          .getOrElse("org.apache.hive.jdbc.HiveDriver")), HiveConnectionOptions(
        authMechanism = "PLAIN",
        sslEnabled = true,
        sslTrustStore = Some(infrastructure.getLdapTrustStore.toString),
        sslTrustStorePassword = Some(infrastructure.getLdapTrustStorePassword))))
    }
  }

  override def afterAll(): Unit = {
    ldapPools.closeAllPools()
    pools.closeAllPools()
    infrastructure.close()
  }

  test("HiveServer2 PLAIN delegates credential validation to real LDAP over TLS",
    Tag("integration")) {
    assert(infrastructure.hasLdapEndpoint,
      "LDAP HiveServer2 endpoint is required for the authenticated Hive IT")
    val identity = Await.result(QueryOperations.queryAsync(
      ldapPools, HiveEngine, "SELECT current_user(), 1 AS authenticated"), operationTimeout)
    assert(identity.nonEmpty)
    assert(identity.head("authenticated").asInstanceOf[java.lang.Number].intValue() == 1)

    assertLdapConnectionFails("wrong-password", trustedCertificate = true)
    assertLdapConnectionFails("", trustedCertificate = true, username = "")
    assertLdapConnectionFails(UQHiveContainer.LDAP_PASSWORD, trustedCertificate = false)
  }

  private def assertLdapConnectionFails(
    password: String,
    trustedCertificate: Boolean,
    username: String = UQHiveContainer.LDAP_USER
  ): Unit = {
    val failingPools = new ConnectionPools()
    try {
      failingPools.register(HiveEngine, HiveConfig.withConnectionOptions(HiveConfig(
        host = infrastructure.getHost,
        port = infrastructure.getLdapHiveServer2Port.toString,
        username = username,
        password = password,
        database = "default",
        queryTimeoutSeconds = 10,
        driverClassName = Option(System.getenv("UQ_HIVE_JDBC_DRIVER_CLASS"))
          .getOrElse("org.apache.hive.jdbc.HiveDriver")), HiveConnectionOptions(
        authMechanism = "PLAIN",
        sslEnabled = true,
        sslTrustStore = Option.when(trustedCertificate)(infrastructure.getLdapTrustStore.toString),
        sslTrustStorePassword = Option.when(trustedCertificate)(
          infrastructure.getLdapTrustStorePassword))))
      val error = intercept[Throwable] {
        Await.result(QueryOperations.queryAsync(
          failingPools, HiveEngine, "SELECT 1"), 30.seconds)
      }
      val message = Option(error.getMessage).getOrElse("")
      assert(!message.contains(UQHiveContainer.LDAP_PASSWORD))
      assert(!message.contains(infrastructure.getLdapTrustStorePassword))
    } finally failingPools.closeAllPools()
  }

  test("HiveServer2 real workflow covers HiveQL, query, parameters, paging, explain and resources",
    Tag("integration")) {
    val database = s"uq_hive_${System.nanoTime()}"
    val table = "items"
    val selectedTable = "selected_items"
    var testFailure: Throwable = null
    try {
      Await.result(TableOperations.executeUpdate(
        pools, HiveEngine, s"CREATE DATABASE IF NOT EXISTS `$database`"), operationTimeout)
      Await.result(TableOperations.executeUpdate(
        pools,
        HiveEngine,
        s"CREATE TABLE `$database`.`userXevents` (id INT) STORED AS TEXTFILE"), operationTimeout)
      assert(!Await.result(
        TableOperations.tableExistsAsync(pools, HiveEngine, database, "user_events"),
        operationTimeout))
      Await.result(TableOperations.executeUpdate(
        pools,
        HiveEngine,
          s"CREATE TABLE `$database`.`$table` (id INT COMMENT 'identifier', name STRING) " +
          "STORED AS TEXTFILE TBLPROPERTIES ('uq.test'='hive-it')"), operationTimeout)
      assert(Await.result(
        TableOperations.tableExistsAsync(pools, HiveEngine, database, table), operationTimeout))

      Await.result(TableOperations.executeUpdate(
        pools,
        HiveEngine,
        s"INSERT INTO `$database`.`$table` VALUES " +
          "(1, 'alpha'), (2, 'beta'), (3, 'gamma'), (4, 'delta')"), operationTimeout)
      Await.result(TableOperations.executeUpdate(
        pools,
        HiveEngine,
        s"CREATE TABLE `$database`.`$selectedTable` (id INT, name STRING) " +
          "STORED AS TEXTFILE"), operationTimeout)
      Await.result(TableOperations.executeUpdate(
        pools,
        HiveEngine,
        s"INSERT INTO `$database`.`$selectedTable` " +
          s"SELECT id, name FROM `$database`.`$table` WHERE id >= 3"), operationTimeout)
      val selectedRows = Await.result(QueryOperations.queryAsync(
        pools,
        HiveEngine,
        s"SELECT id, name FROM `$database`.`$selectedTable` ORDER BY id"), operationTimeout)
      assert(selectedRows.map(_("name")) == List("gamma", "delta"))

      val rows = Await.result(QueryOperations.queryAsync(
        pools, HiveEngine, s"SELECT id, name FROM `$database`.`$table` ORDER BY id"), operationTimeout)
      assert(rows.map(_("name")) == List("alpha", "beta", "gamma", "delta"))

      val parameterized = Await.result(QueryOperations.queryFirst(
        pools,
        HiveEngine,
        s"SELECT name FROM `$database`.`$table` WHERE id = ?",
        Seq(2)), operationTimeout)
      assert(parameterized.exists(_("name") == "beta"))

      val page = Await.result(QueryOperations.queryPage(
        pools,
        HiveEngine,
        s"SELECT id FROM `$database`.`$table` ORDER BY id",
        offset = 2,
        limit = 1), operationTimeout)
      assert(page.size == 1)
      assert(page.head("id").asInstanceOf[java.lang.Number].intValue() == 3)

      val iterator = QueryOperations.queryIterator(
        pools, HiveEngine, s"SELECT id FROM `$database`.`$table` ORDER BY id", fetchSize = 1)
      try assert(iterator.next()("id").asInstanceOf[java.lang.Number].intValue() == 1)
      finally iterator.close()

      val plan = Await.result(QueryOperations.explainQueryAsync(
        pools, HiveEngine, s"SELECT * FROM `$database`.`$table` WHERE id = 1"), operationTimeout)
      assert(plan.nonEmpty)
      val description = Await.result(TableOperations.describeTableAsync(
        pools, HiveEngine, database, table), operationTimeout)
      assert(description.exists(_.values.exists(_ == "id")))

      val stats = pools.getPoolStats(HiveEngine)
      assert(stats.exists(_("activeConnections") == 0))
    } catch {
      case error: Throwable =>
        testFailure = error
        throw error
    } finally {
      try Await.result(TableOperations.executeUpdate(
        pools, HiveEngine, s"DROP DATABASE IF EXISTS `$database` CASCADE"), operationTimeout)
      catch {
        case cleanupError: Throwable if testFailure != null =>
          testFailure.addSuppressed(cleanupError)
      }
    }
  }
}
