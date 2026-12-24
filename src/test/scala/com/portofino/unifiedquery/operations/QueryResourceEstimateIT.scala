package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.{BaseIT, DorisCompatibility, ITVersions}
import com.portofino.unifiedquery.config.ClickHouseConfig
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine}
import com.portofino.unifiedquery.utils.{EngineUtils, EngineUtilsJava}
import org.scalatest.{BeforeAndAfterAll, Tag}
import org.scalatest.funsuite.AnyFunSuite
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.{DockerImageName, MountableFile}

import java.time.Duration

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.control.NonFatal

class ClickHouseQueryResourceEstimateIT extends AnyFunSuite with BeforeAndAfterAll {

  private class EstimateContainer(image: DockerImageName)
    extends GenericContainer[EstimateContainer](image)

  private var clickhouse: EstimateContainer = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    clickhouse = new EstimateContainer(DockerImageName.parse(ITVersions.getInstance().image("clickhouse_26_8")))
      .withExposedPorts(8123, 9000)
      .withEnv("CLICKHOUSE_USER", "default")
      .withEnv("CLICKHOUSE_PASSWORD", "clickhouse")
      .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
      .withCopyFileToContainer(MountableFile.forClasspathResource("clickhouse/cluster.xml"),
        "/etc/clickhouse-server/config.d/uq-test-cluster.xml")
      .waitingFor(Wait.forHttp("/ping").forPort(8123).forStatusCode(200))
      .withStartupTimeout(Duration.ofSeconds(60))
    try {
      clickhouse.start()
      val config = new ClickHouseConfig(
        host = clickhouse.getHost, port = clickhouse.getMappedPort(8123).toString,
        username = "default", password = "clickhouse", protocol = "clickhouse") {
        // The pinned HTTP JDBC driver cannot decode compressed responses from ClickHouse 26.8.
        override def dataSourceProperties: Map[String, String] = Map("compress" -> "false")
      }
      EngineUtils.registerEngine(ClickHouseEngine, config)
    } catch {
      case error: Throwable =>
        clickhouse.stop()
        throw error
    }
  }

  override def afterAll(): Unit = {
    try EngineUtils.closePool(ClickHouseEngine)
    finally {
      if (clickhouse != null) clickhouse.stop()
      super.afterAll()
    }
  }

  import QueryResourceEstimate._

  implicit val executionContext: scala.concurrent.ExecutionContext =
    scala.concurrent.ExecutionContext.global

  test("ClickHouse structured estimates preserve safety and scan correlation",
    Tag("integration")) {
    val suffix = System.currentTimeMillis()
    val local = "it_resource_ch_" + suffix
    val distributed = local + "_all"
    try {
      Await.result(EngineUtils.executeUpdateAsync(
        ClickHouseEngine,
        "CREATE TABLE default." + local +
          " (id UInt32, part UInt32, payload String, " +
          "INDEX payload_idx payload TYPE bloom_filter GRANULARITY 1) " +
          "ENGINE=MergeTree PARTITION BY part ORDER BY id " +
          "SETTINGS index_granularity=256"), 30.seconds)
      val rows = (0 until 10000).iterator.map(index =>
        Seq[Any](index, index / 1000, "payload-" + index % 100))
      val inserted = Await.result(EngineUtils.insertBatchAsync(
        ClickHouseEngine, "default", local, Seq("id", "part", "payload"), rows,
        batchSize = 1000, parallelism = 1), 60.seconds)
      assert(inserted == 10000L)

      val single = Await.result(EngineUtils.estimateQueryAsync(
        ClickHouseEngine,
        "SELECT count() FROM default." + local + " WHERE id = ?",
        Seq(2)), 30.seconds)
      assert(single.scans.size == 1)
      assert(single.scans.head.estimatedReadRows.nonEmpty)
      assert(single.scans.head.pruning.exists(item =>
        item.name.contains("PrimaryKey") && item.after < item.before))

      val full = Await.result(EngineUtils.estimateQueryAsync(
        ClickHouseEngine,
        "SELECT sum(id) FROM default." + local), 30.seconds)
      val partitioned = Await.result(EngineUtils.estimateQueryAsync(
        ClickHouseEngine,
        "SELECT sum(id) FROM default." + local + " WHERE part = 1"),
        30.seconds)
      assert(full.scans.head.estimatedReadRows.nonEmpty)
      assert(partitioned.scans.head.estimatedReadRows.nonEmpty)
      assert(partitioned.scans.head.estimatedReadRows.get <
        full.scans.head.estimatedReadRows.get)

      val skipped = Await.result(EngineUtils.estimateQueryAsync(
        ClickHouseEngine,
        "SELECT count() FROM default." + local +
          " WHERE payload = 'definitely-missing'"), 30.seconds)
      assert(skipped.scans.head.pruning.exists(item =>
        item.name.contains("payload_idx") && item.after < item.before))

      val repeatedCte = Await.result(EngineUtils.estimateQueryAsync(
        ClickHouseEngine,
        "WITH c AS (SELECT id FROM default." + local +
          " WHERE id < 3) SELECT count() FROM c a JOIN c b ON a.id = b.id"),
        30.seconds)
      assert(repeatedCte.scans.size == 2)
      assert(repeatedCte.scans.forall(_.estimatedReadRows.isEmpty))
      assert(repeatedCte.scans.forall(
        _.limitations.contains(ScanCorrelationUnavailable)))

      val started = System.nanoTime()
      val unsafe = Await.result(EngineUtils.estimateQueryAsync(
        ClickHouseEngine,
        "SELECT count() FROM default." + local +
          " WHERE id IN (SELECT number FROM numbers(3) " +
          "WHERE sleepEachRow(2) = 0)"), 30.seconds)
      val elapsed = (System.nanoTime() - started).nanos
      assert(unsafe.limitations.contains(ExecutableSubquerySkipped))
      assert(elapsed < 2.seconds)

      val scalarWithStarted = System.nanoTime()
      val scalarWith = Await.result(EngineUtils.estimateQueryAsync(
        ClickHouseEngine,
        "WITH (SELECT max(number) + sleepEachRow(2) FROM numbers(3)) AS target " +
          "SELECT count() FROM default." + local + " WHERE id = target"), 30.seconds)
      val scalarWithElapsed = (System.nanoTime() - scalarWithStarted).nanos
      assert(scalarWith.limitations.contains(ExecutableSubquerySkipped))
      assert(scalarWithElapsed < 2.seconds)

      Await.result(EngineUtils.executeUpdateAsync(
        ClickHouseEngine,
        "CREATE TABLE default." + distributed +
          " AS default." + local +
          " ENGINE=Distributed('uq_test_cluster', 'default', '" + local + "', rand())"),
        30.seconds)
      val distributedResult = Await.result(EngineUtils.estimateQueryAsync(
        ClickHouseEngine,
        "SELECT count() FROM default." + distributed + " WHERE id = 2"),
        30.seconds)
      // The repository fixture has one local shard, so there is no remote
      // branch and the complete local estimate must not be marked partial.
      assert(distributedResult.scans.nonEmpty)
      assert(!distributedResult.limitations.contains(DistributedEstimatePartial))

      val javaJson = EngineUtilsJava.estimateQuery(
        ClickHouseEngine,
        "SELECT count() FROM default." + local + " WHERE id = ?",
        Array[Any](2))
      assert(javaJson.contains("\"scans\""))
      assert(javaJson.contains("\"estimatedReadRows\""))
      assert(!javaJson.contains("code"))
    } finally {
      Await.result(EngineUtils.executeUpdateAsync(
        ClickHouseEngine,
        "DROP TABLE IF EXISTS default." + distributed), 30.seconds)
      Await.result(EngineUtils.executeUpdateAsync(
        ClickHouseEngine,
        "DROP TABLE IF EXISTS default." + local), 30.seconds)
    }
  }
}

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
