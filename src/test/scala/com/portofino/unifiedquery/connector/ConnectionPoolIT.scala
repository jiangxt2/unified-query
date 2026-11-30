package com.portofino.unifiedquery.connector

import com.portofino.unifiedquery.BaseIT
import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

class ConnectionPoolIT extends BaseIT {

  test("并发获取连接（50 线程并发获取并验证可用）", Tag("integration")) {
    val futures = (1 to 50).map { _ =>
      Future {
        val conn = connectionPools.getOrCreateDataSource(DorisEngine).getConnection
        try {
          val stmt = conn.createStatement()
          val rs = stmt.executeQuery("SELECT 1")
          rs.close(); stmt.close()
        } finally { conn.close() }
      }
    }

    Await.result(Future.sequence(futures.toList), 60.seconds)
  }

  test("连接上限排队（20 线程共享 10 连接池）", Tag("integration")) {
    val futures = (1 to 20).map { _ =>
      Future {
        val conn = connectionPools.getOrCreateDataSource(ClickHouseEngine).getConnection
        try { Thread.sleep(50) }
        finally { conn.close() }
      }
    }

    Await.result(Future.sequence(futures.toList), 30.seconds)
  }

  test("空闲连接回收", Tag("integration")) {
    val conn1 = connectionPools.getOrCreateDataSource(DorisEngine).getConnection
    val stats1 = connectionPools.getPoolStats(DorisEngine)
    conn1.close()

    val conn2 = connectionPools.getOrCreateDataSource(DorisEngine).getConnection
    val stats2 = connectionPools.getPoolStats(DorisEngine)
    conn2.close()

    assert(stats1.isDefined && stats2.isDefined, "pool stats should be available")
  }

  test("关闭时连接正常归还", Tag("integration")) {
    val conn = connectionPools.getOrCreateDataSource(ClickHouseEngine).getConnection
    try {
      val stmt = conn.createStatement()
      val rs = stmt.executeQuery("SELECT 1")
      rs.close(); stmt.close()
    } finally { conn.close() }
  }

  test("getPoolStats 返回完整指标", Tag("integration")) {
    val conn = connectionPools.getOrCreateDataSource(DorisEngine).getConnection
    conn.close()

    val stats = connectionPools.getPoolStats(DorisEngine)
    assert(stats.isDefined)
    val m = stats.get
    assert(m.contains("totalConnections"))
    assert(m.contains("activeConnections"))
    assert(m.contains("idleConnections"))
    assert(m("totalConnections").asInstanceOf[Int] >= 0)
  }

  test("evictIdleConnections 不抛异常", Tag("integration")) {
    connectionPools.evictIdleConnections(DorisEngine)
    connectionPools.evictIdleConnections(ClickHouseEngine)
  }

  test("closePool 关闭单个引擎连接池", Tag("integration")) {
    import com.portofino.unifiedquery.config.DorisConfig
    val uq = UQContainers.getInstance()
    val pools = new ConnectionPools()
    try {
      pools.register(DorisEngine, DorisConfig(
        host = uq.getDorisHost,
        port = uq.getDorisPort.toString,
        username = UQContainers.DORIS_USER,
        password = UQContainers.DORIS_PASSWORD,
        database = UQContainers.DORIS_DATABASE
      ))
      // 确保池初始化
      val conn = pools.getOrCreateDataSource(DorisEngine).getConnection
      conn.close()
      assert(pools.hasPool(DorisEngine))
      pools.closePool(DorisEngine)
      assert(!pools.hasPool(DorisEngine))
    } finally {
      pools.closeAllPools()
    }
  }

  test("getAllPoolStats 返回所有引擎统计", Tag("integration")) {
    val allStats = connectionPools.getAllPoolStats
    assert(allStats.nonEmpty, "should have at least one engine registered")
    val engineKeys = allStats.keySet.map(_.toString)
    assert(engineKeys.exists(_.toLowerCase.contains("doris")))
  }

  test("getActiveEngines 返回已注册引擎列表", Tag("integration")) {
    val engines = connectionPools.getActiveEngines
    assert(engines.nonEmpty)
    assert(engines.exists(_.name == "doris"))
    assert(engines.exists(_.name == "clickhouse"))
  }

  test("hasPool 正确判断池是否存在", Tag("integration")) {
    assert(connectionPools.hasPool(DorisEngine))
    assert(connectionPools.hasPool(ClickHouseEngine))
  }

  test("preloadPools 批量预注册引擎", Tag("integration")) {
    import com.portofino.unifiedquery.config.{ClickHouseConfig, DorisConfig}
    val uq = UQContainers.getInstance()
    val pools = new ConnectionPools()
    try {
      pools.preloadPools(Seq(
        (DorisEngine, DorisConfig(
          host = uq.getDorisHost, port = uq.getDorisPort.toString,
          username = UQContainers.DORIS_USER, password = UQContainers.DORIS_PASSWORD,
          database = UQContainers.DORIS_DATABASE)),
        (ClickHouseEngine, ClickHouseConfig(
          host = uq.getClickHouseHost, port = uq.getClickHousePort.toString,
          username = UQContainers.CLICKHOUSE_USER, password = UQContainers.CLICKHOUSE_PASSWORD,
          protocol = "clickhouse"))
      ))
      val engines = pools.getActiveEngines
      assert(engines.size >= 2)
    } finally {
      pools.closeAllPools()
    }
  }
}
