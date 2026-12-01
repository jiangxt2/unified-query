package com.portofino.unifiedquery

import com.portofino.unifiedquery.config.{ClickHouseConfig, DorisConfig, MySQLConfig, PostgreSQLConfig}
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine, MySQLEngine, PostgreSQLEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll
import org.slf4j.LoggerFactory

object DorisCompatibility extends Tag("doris-compatibility")

/**
 * Base class for integration tests.
 * - Start UQContainers and obtain dynamically assigned ports.
 * - Register engine configuration in shared EngineUtils pools.
 * - Testcontainers wait strategies handle readiness.
 * - A JVM shutdown hook cleans up containers.
 * - Subclasses tag integration tests for the Maven integration profile.
 */
abstract class BaseIT extends AnyFunSuite with BeforeAndAfterAll {

  protected val connectionPools = EngineUtils.getSharedPools
  private val logger = LoggerFactory.getLogger(getClass)

  override def beforeAll(): Unit = {
    val uq = UQContainers.getInstance()
    val dorisOnly = sys.env.get("UQ_DORIS_IT_ONLY").contains("1")
    uq.start(dorisOnly)

    EngineUtils.registerEngine(DorisEngine, DorisConfig(
      host = uq.getDorisHost,
      port = uq.getDorisPort.toString,
      username = UQContainers.DORIS_USER,
      password = UQContainers.DORIS_PASSWORD,
      database = UQContainers.DORIS_DATABASE
    ))
    if (dorisOnly) {
      logger.info(s"IT ready — Doris=${uq.getDorisHost}:${uq.getDorisPort}")
    } else {
      EngineUtils.registerEngine(ClickHouseEngine, ClickHouseConfig(
        host = uq.getClickHouseHost,
        port = uq.getClickHousePort.toString,
        username = UQContainers.CLICKHOUSE_USER,
        password = UQContainers.CLICKHOUSE_PASSWORD,
        protocol = "clickhouse"
      ))
      EngineUtils.registerEngine(MySQLEngine, MySQLConfig(
        host = uq.getMySQLHost,
        port = uq.getMySQLPort.toString,
        username = UQContainers.MYSQL_USER,
        password = UQContainers.MYSQL_PASSWORD,
        database = UQContainers.MYSQL_DATABASE,
        sslMode = "DISABLED",
        extraProperties = Map("allowPublicKeyRetrieval" -> "true")
      ))
      EngineUtils.registerEngine(PostgreSQLEngine, PostgreSQLConfig(
        host = uq.getPostgreSQLHost,
        port = uq.getPostgreSQLPort.toString,
        username = UQContainers.POSTGRESQL_USER,
        password = UQContainers.POSTGRESQL_PASSWORD,
        database = UQContainers.POSTGRESQL_DATABASE,
        schema = "public",
        sslMode = "disable"
      ))
      logger.info(s"IT ready — Doris=${uq.getDorisHost}:${uq.getDorisPort}, " +
        s"ClickHouse=${uq.getClickHouseHost}:${uq.getClickHousePort}, " +
        s"MySQL=${uq.getMySQLHost}:${uq.getMySQLPort}, " +
        s"PostgreSQL=${uq.getPostgreSQLHost}:${uq.getPostgreSQLPort}")
    }
  }

  override def afterAll(): Unit = {
    // Container cleanup is handled by UQContainers JVM shutdown hook.
    // Shared connection pools remain open for other suites.
    logger.info("Suite completed")
  }
}
