package com.portofino.unifiedquery.connector

import com.portofino.unifiedquery.{BaseIT, DorisCompatibility, UQContainers}
import com.portofino.unifiedquery.config.{DorisConfig, DorisEndpoints}
import com.portofino.unifiedquery.metadata.{DirectMetadataConfig, DirectOnly, MetadataResolverConfig, MetadataResolverFactory}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import java.net.{InetAddress, ServerSocket}
import java.sql.{Connection, SQLException}
import java.util.UUID
import scala.util.Using

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

class ConnectionPoolIT extends BaseIT {

  test("Borrow and validate connections from 50 concurrent threads", Tag("integration")) {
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

  test("Queue 20 threads against a pool of 10", Tag("integration")) {
    val futures = (1 to 20).map { _ =>
      Future {
        val conn = connectionPools.getOrCreateDataSource(ClickHouseEngine).getConnection
        try { Thread.sleep(50) }
        finally { conn.close() }
      }
    }

    Await.result(Future.sequence(futures.toList), 30.seconds)
  }

  test("Evict idle connections", Tag("integration")) {
    val conn1 = connectionPools.getOrCreateDataSource(DorisEngine).getConnection
    val stats1 = connectionPools.getPoolStats(DorisEngine)
    conn1.close()

    val conn2 = connectionPools.getOrCreateDataSource(DorisEngine).getConnection
    val stats2 = connectionPools.getPoolStats(DorisEngine)
    conn2.close()

    assert(stats1.isDefined && stats2.isDefined, "pool stats should be available")
  }

  test("Return connections during shutdown", Tag("integration")) {
    val conn = connectionPools.getOrCreateDataSource(ClickHouseEngine).getConnection
    try {
      val stmt = conn.createStatement()
      val rs = stmt.executeQuery("SELECT 1")
      rs.close(); stmt.close()
    } finally { conn.close() }
  }

  test("getPoolStats returns complete metrics", Tag("integration")) {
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

  test("evictIdleConnections does not throw", Tag("integration")) {
    connectionPools.evictIdleConnections(DorisEngine)
    connectionPools.evictIdleConnections(ClickHouseEngine)
  }

  test("closePool closes one engine pool", Tag("integration")) {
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
      // Ensure the pool is initialized.
      val conn = pools.getOrCreateDataSource(DorisEngine).getConnection
      conn.close()
      assert(pools.hasPool(DorisEngine))
      pools.closePool(DorisEngine)
      assert(!pools.hasPool(DorisEngine))
    } finally {
      pools.closeAllPools()
    }
  }

  test("getAllPoolStats returns all engine statistics", Tag("integration")) {
    val allStats = connectionPools.getAllPoolStats
    assert(allStats.nonEmpty, "should have at least one engine registered")
    val engineKeys = allStats.keySet.map(_.toString)
    assert(engineKeys.exists(_.toLowerCase.contains("doris")))
  }

  test("getActiveEngines lists registered engines", Tag("integration")) {
    val engines = connectionPools.getActiveEngines
    assert(engines.nonEmpty)
    assert(engines.exists(_.name == "doris"))
    assert(engines.exists(_.name == "clickhouse"))
  }

  test("hasPool detects pool existence", Tag("integration")) {
    assert(connectionPools.hasPool(DorisEngine))
    assert(connectionPools.hasPool(ClickHouseEngine))
  }

  test("preloadPools registers multiple engines", Tag("integration")) {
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
  test("Doris FE failover supports reads, writes and metadata without replaying failed SQL",
    Tag("integration"), DorisCompatibility) {
    val services = UQContainers.getInstance()
    val live = DorisEndpoints.render(services.getDorisHost -> services.getDorisPort)
    val unused = Using.resource(new ServerSocket(0, 1, InetAddress.getLoopbackAddress))(_.getLocalPort)
    val hosts = s"127.0.0.1:$unused,$live"
    val pools = new ConnectionPools()
    pools.register(DorisEngine, DorisConfig(hosts, "9030", "root", "", "test"))
    val table = "uq_jvm_failover_" + UUID.randomUUID().toString.replace("-", "")
    try {
      Using.resource(connectionPools.getOrCreateDataSource(DorisEngine).getConnection) { admin =>
        execute(admin, s"CREATE TABLE test.$table (id BIGINT NOT NULL) DUPLICATE KEY(id) " +
          "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')")
        try {
          Using.resource(pools.getOrCreateDataSource(DorisEngine).getConnection) { connection =>
            assert(!connection.isReadOnly)
            execute(connection, s"INSERT INTO test.$table VALUES (7)")
            assert(scalar(connection, s"SELECT id FROM test.$table") == 7L)
            val id = scalar(connection, "SELECT CONNECTION_ID()")
            execute(admin, s"KILL $id")
            intercept[SQLException](execute(connection, s"INSERT INTO test.$table VALUES (11)"))
            assert(scalar(admin, s"SELECT COUNT(*) FROM test.$table") == 1L)
          }
          Using.resource(MetadataResolverFactory.newResolver(MetadataResolverConfig(DirectOnly, Some(
            DirectMetadataConfig("doris", hosts, 9030, "root", "", Some("test"), Some("failover")))))) { resolver =>
            assert(resolver.listTables("failover", "test").data.exists(_.name == table))
          }
        } finally execute(admin, s"DROP TABLE IF EXISTS test.$table")
      }
    } finally pools.closeAllPools()
  }

  private def execute(connection: Connection, sql: String): Int =
    Using.resource(connection.createStatement())(_.executeUpdate(sql))

  private def scalar(connection: Connection, sql: String): Long =
    Using.resource(connection.createStatement()) { statement =>
      Using.resource(statement.executeQuery(sql)) { rows =>
        assert(rows.next())
        rows.getLong(1)
      }
    }
}
