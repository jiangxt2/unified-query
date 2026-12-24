package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.{BaseIT, DorisCompatibility}
import com.portofino.unifiedquery.connector.DorisEngine
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.control.NonFatal

class DorisQueryResourceEstimateIT extends BaseIT {

  import QueryResourceEstimate._

  implicit val executionContext: scala.concurrent.ExecutionContext =
    scala.concurrent.ExecutionContext.global

  private def waitForStatisticsStorage(): Unit = {
    val deadline = System.nanoTime() + 90.seconds.toNanos
    var ready = false
    var lastError: Throwable = null
    while (!ready && System.nanoTime() < deadline) {
      var connection: java.sql.Connection = null
      var statement: java.sql.Statement = null
      var resultSet: java.sql.ResultSet = null
      try {
        connection = connectionPools.getOrCreateDataSource(DorisEngine).getConnection
        statement = connection.createStatement()
        resultSet = statement.executeQuery(
          "SELECT COUNT(*) FROM __internal_schema.column_statistics")
        ready = resultSet.next()
      } catch {
        case NonFatal(error) =>
          lastError = error
          Thread.sleep(1000)
      } finally {
        EngineHelper.closeQuietly(resultSet)
        EngineHelper.closeQuietly(statement)
        EngineHelper.closeQuietly(connection)
      }
    }
    if (!ready)
      throw new IllegalStateException(
        "Doris statistics storage did not become ready", lastError)
  }

  test("Doris estimates distinguish pruning, plan cardinality and incomplete statistics",
    Tag("integration"), DorisCompatibility) {
    waitForStatisticsStorage()
    val table = "it_resource_doris_" + System.currentTimeMillis()
    try {
      Await.result(EngineUtils.executeUpdateAsync(
        DorisEngine,
        "CREATE TABLE test." + table + " (" +
          "id INT NOT NULL, event_date DATE NOT NULL, bucket_key INT NOT NULL, " +
          "payload VARCHAR(64)) DUPLICATE KEY(id) " +
          "PARTITION BY RANGE(event_date) (" +
          "PARTITION p202401 VALUES [('2024-01-01'), ('2024-02-01')), " +
          "PARTITION p202402 VALUES [('2024-02-01'), ('2024-03-01')), " +
          "PARTITION p202403 VALUES [('2024-03-01'), ('2024-04-01'))) " +
          "DISTRIBUTED BY HASH(bucket_key) BUCKETS 3 " +
          "PROPERTIES (\"replication_num\"=\"1\")"), 30.seconds)

      val data = (0 until 9000).iterator.map { index =>
        val month = 1 + index % 3
        val day = 1 + index % 27
        Seq[Any](
          index,
          f"2024-$month%02d-$day%02d",
          index % 9,
          "payload-" + index % 100)
      }
      val inserted = Await.result(EngineUtils.insertBatchAsync(
        DorisEngine, "test", table,
        Seq("id", "event_date", "bucket_key", "payload"),
        data, batchSize = 1000, parallelism = 1), 90.seconds)
      assert(inserted == 9000L)
      val visible = Await.result(EngineUtils.queryFirst(
        DorisEngine, "SELECT count(*) AS count FROM test." + table), 30.seconds)
      assert(visible.exists(_("count").toString.toLong == 9000L))

      val beforeAnalyze = Await.result(EngineUtils.estimateQueryAsync(
        DorisEngine,
        "SELECT count(*) FROM test." + table +
          " WHERE event_date='2024-02-02' AND bucket_key=1"), 30.seconds)
      assert(beforeAnalyze.scans.size == 1)
      assert(beforeAnalyze.scans.head.pruning.exists(item =>
        item.unit == PartitionsUnit && item.before == 3 && item.after == 1))
      assert(beforeAnalyze.scans.head.pruning.exists(item =>
        item.unit == TabletsUnit && item.before == 3 && item.after == 1))
      assert(beforeAnalyze.planCardinality.isEmpty)
      assert(beforeAnalyze.scans.head.planCardinality.isEmpty)
      assert(beforeAnalyze.limitations.contains(DorisStatisticsIncomplete))

      val analyzeConnection =
        connectionPools.getOrCreateDataSource(DorisEngine).getConnection
      try {
        val analyzeStatement = analyzeConnection.createStatement()
        try analyzeStatement.execute(
          "ANALYZE TABLE test." + table + " WITH SYNC")
        finally analyzeStatement.close()
      } finally analyzeConnection.close()
      val afterAnalyze = Await.result(EngineUtils.estimateQueryAsync(
        DorisEngine,
        "SELECT count(*) FROM test." + table +
          " WHERE event_date='2024-02-02' AND bucket_key=1"), 30.seconds)
      assert(!afterAnalyze.limitations.contains(DorisStatisticsIncomplete))
      assert(afterAnalyze.scans.head.planCardinality.nonEmpty)
      val actual = Await.result(EngineUtils.queryFirst(
        DorisEngine,
        "SELECT count(*) AS count FROM test." + table +
          " WHERE event_date='2024-02-02' AND bucket_key=1"), 30.seconds)
      val actualRows = actual.map(_("count").toString.toLong).getOrElse(-1L)
      assert(actualRows == 334L)
      assert(afterAnalyze.scans.head.planCardinality.exists(_ != actualRows))

      val selfJoin = Await.result(EngineUtils.estimateQueryAsync(
        DorisEngine,
        "SELECT count(*) FROM test." + table + " a JOIN test." + table +
          " b ON a.id=b.id WHERE a.event_date='2024-02-02'"), 30.seconds)
      assert(selfJoin.scans.size == 2)
      assert(selfJoin.scans.map(_.scanId).distinct.size == 2)
    } finally {
      Await.result(EngineUtils.executeUpdateAsync(
        DorisEngine, "DROP TABLE IF EXISTS test." + table), 30.seconds)
    }
  }
}
