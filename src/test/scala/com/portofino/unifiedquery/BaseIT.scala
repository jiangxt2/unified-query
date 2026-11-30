package com.portofino.unifiedquery

import com.portofino.unifiedquery.config.{ClickHouseConfig, DorisConfig, MySQLConfig, PostgreSQLConfig}
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine, MySQLEngine, PostgreSQLEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll
import org.slf4j.LoggerFactory

/**
 * IT 测试抽象基类。
 * - 通过 UQContainers (Testcontainers) 启动 Docker 容器并获得动态端口
 * - 引擎配置注册到 EngineUtils 共享连接池，确保所有操作使用同一实例
 * - 容器就绪性由 Testcontainers wait 策略保证，不再需要手动 healthCheckWithRetry
 * - 容器由 JVM shutdown hook 清理
 * - 子类测试方法使用 Tag("integration") 标记，由 Maven integration profile 筛选
 */
abstract class BaseIT extends AnyFunSuite with BeforeAndAfterAll {

  protected val connectionPools = EngineUtils.getSharedPools
  private val logger = LoggerFactory.getLogger(getClass)

  override def beforeAll(): Unit = {
    val uq = UQContainers.getInstance()
    uq.start()

    EngineUtils.registerEngine(DorisEngine, DorisConfig(
      host = uq.getDorisHost,
      port = uq.getDorisPort.toString,
      username = UQContainers.DORIS_USER,
      password = UQContainers.DORIS_PASSWORD,
      database = UQContainers.DORIS_DATABASE
    ))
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

  override def afterAll(): Unit = {
    // Container cleanup is handled by UQContainers JVM shutdown hook.
    // Shared connection pools remain open for other suites.
    logger.info("Suite completed")
  }
}
