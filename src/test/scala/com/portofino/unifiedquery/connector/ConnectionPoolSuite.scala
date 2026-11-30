package com.portofino.unifiedquery.connector

import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.config.ClickHouseConfig
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.DoNotDiscover
import org.scalatest.BeforeAndAfterAll
import org.scalatest.Tag

@DoNotDiscover
class ConnectionPoolSuite extends AnyFunSuite with BeforeAndAfterAll {

  override def beforeAll(): Unit = {
    println("========== Starting Connection Pool Test Suite ==========")
    UQContainers.getInstance().start()
  }

  override def afterAll(): Unit = {
    println("========== Connection Pool Test Suite Completed ==========")
  }

  test("连接池 - 创建和关闭", Tag("integration")) {
    println("Testing connection pool creation and close")
    val uq = UQContainers.getInstance()
    val pools = new ConnectionPools()
    val config = ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse"
    )

    pools.register(ClickHouseEngine, config)
    println("ClickHouse engine registered")

    val stats = pools.getPoolStats(ClickHouseEngine)
    println(s"Pool stats: $stats")

    pools.closeAllPools()
    println("Connection pool closed")
  }

  test("连接池 - 多次获取连接", Tag("integration")) {
    println("Testing multiple connection acquisitions")
    val uq = UQContainers.getInstance()
    val pools = new ConnectionPools()
    val config = ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse"
    )

    pools.register(ClickHouseEngine, config)

    val conn1 = pools.getOrCreateDataSource(ClickHouseEngine).getConnection
    val conn2 = pools.getOrCreateDataSource(ClickHouseEngine).getConnection
    println("Two connections acquired")

    conn1.close()
    conn2.close()
    println("Connections returned")

    pools.closeAllPools()
  }

  test("连接池 - 获取统计信息", Tag("integration")) {
    println("Testing pool statistics")
    val uq = UQContainers.getInstance()
    val pools = new ConnectionPools()
    val config = ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse"
    )

    pools.register(ClickHouseEngine, config)

    val conn = pools.getOrCreateDataSource(ClickHouseEngine).getConnection
    conn.close()

    val stats = pools.getPoolStats(ClickHouseEngine)
    println(s"Pool stats: $stats")
    assert(stats.isDefined, "Pool stats should be available")

    val allStats = pools.getAllPoolStats
    println(s"All pool stats: $allStats")

    pools.closeAllPools()
  }

  test("连接池 - 未注册引擎必须显式拒绝") {
    val pools = new ConnectionPools()

    val error = intercept[IllegalStateException] {
      pools.getOrCreateDataSource(ClickHouseEngine)
    }
    assert(error.getMessage.contains("No config registered"))

    pools.closeAllPools()
  }

  test("连接池 - 显式注册后再次获取复用同一池") {
    val uq = UQContainers.getInstance()
    val pools = new ConnectionPools()
    pools.register(
      ClickHouseEngine,
      ClickHouseConfig(
        host = uq.getClickHouseHost,
        port = uq.getClickHousePort.toString,
        username = UQContainers.CLICKHOUSE_USER,
        password = UQContainers.CLICKHOUSE_PASSWORD,
        protocol = "clickhouse"))

    val ds1 = pools.getOrCreateDataSource(ClickHouseEngine)
    val ds2 = pools.getOrCreateDataSource(ClickHouseEngine)
    assert(ds1 eq ds2, "Second call should reuse the registered pool")

    pools.closeAllPools()
  }
}
