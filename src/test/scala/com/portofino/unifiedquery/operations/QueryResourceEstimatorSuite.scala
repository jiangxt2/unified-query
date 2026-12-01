package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.config.ClickHouseConfig
import com.portofino.unifiedquery.connector.{ClickHouseEngine, ConnectionPools, MySQLEngine}
import com.portofino.unifiedquery.utils.JsonUtils
import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}

class QueryResourceEstimatorSuite extends AnyFunSuite {

  import QueryResourceEstimate._

  private val clickHousePlan =
    """
      |[
      |  {
      |    "Plan": {
      |      "Node Type": "ReadFromMergeTree",
      |      "Node Id": "ReadFromMergeTree_0",
      |      "Description": "analytics.events",
      |      "Indexes": [
      |        {
      |          "Type": "MinMax",
      |          "Initial Parts": 2,
      |          "Selected Parts": 1,
      |          "Initial Granules": 407,
      |          "Selected Granules": 20
      |        },
      |        {
      |          "Type": "PrimaryKey",
      |          "Keys": ["uid"],
      |          "Initial Parts": 1,
      |          "Selected Parts": 1,
      |          "Initial Granules": 20,
      |          "Selected Granules": 1
      |        }
      |      ]
      |    }
      |  }
      |]
      |""".stripMargin

  test("ClickHouse JSON plan maps scans and pruning") {
    val parsed = QueryResourceEstimator.parseClickHousePlan(clickHousePlan)
    assert(!parsed.containsRemoteRead)
    assert(parsed.scans.size == 1)
    val scan = parsed.scans.head
    assert(scan.scanId == "ReadFromMergeTree_0")
    assert(scan.database.contains("analytics"))
    assert(scan.table.contains("events"))
    assert(scan.pruning.count(_.name.contains("MinMax")) == 2)
    assert(scan.pruning.count(_.name.contains("PrimaryKey")) == 2)
    assert(scan.pruning.exists(item =>
      item.name.contains("MinMax") && item.unit == PartsUnit &&
        (item.before, item.after) == (2L, 1L)))
    assert(scan.pruning.exists(item =>
      item.name.contains("PrimaryKey") && item.unit == GranulesUnit &&
        item.keys == Seq("uid") &&
        (item.before, item.after) == (20L, 1L)))
  }

  test("ClickHouse repeated table scans do not reuse one aggregate estimate") {
    val repeatedPlan =
      """
        |[
        |  {
        |    "Plan": {
        |      "Node Type": "Join",
        |      "Plans": [
        |        {
        |          "Node Type": "ReadFromMergeTree",
        |          "Node Id": "ReadFromMergeTree_0",
        |          "Description": "analytics.events",
        |          "Indexes": []
        |        },
        |        {
        |          "Node Type": "ReadFromMergeTree",
        |          "Node Id": "ReadFromMergeTree_6",
        |          "Description": "analytics.events",
        |          "Indexes": []
        |        }
        |      ]
        |    }
        |  }
        |]
        |""".stripMargin

    val scans = QueryResourceEstimator.parseClickHousePlan(repeatedPlan).scans
    val estimates = QueryResourceEstimator.parseClickHouseEstimate(Vector(
      Map("database" -> "analytics", "table" -> "events", "rows" -> 16384L)))
    val correlated =
      QueryResourceEstimator.correlateClickHouseEstimates(scans, estimates)
    assert(correlated.size == 2)
    assert(correlated.forall(_.estimatedReadRows.isEmpty))
    assert(correlated.forall(_.limitations.contains(ScanCorrelationUnavailable)))
  }

  test("ClickHouse expression subqueries are classified before resource EXPLAIN") {
    val tree =
      """
        |QUERY id: 0
        |  PROJECTION
        |    LIST id: 1
        |  JOIN TREE
        |    IDENTIFIER id: 3, identifier: analytics.events
        |  WHERE
        |    FUNCTION id: 4, function_name: in
        |      ARGUMENTS
        |        QUERY id: 7, is_subquery: 1
        |          JOIN TREE
        |            TABLE_FUNCTION id: 10, table_function_name: numbers
        |""".stripMargin
    assert(QueryResourceEstimator.containsExecutableExpressionSubquery(tree))
    val scans = QueryResourceEstimator.queryTreeScans(tree)
    assert(scans.map(_.scanId) == Seq("query-tree-3", "query-tree-10"))
    assert(scans.last.limitations.contains(ReadRowsUnavailable))
  }

  test("ClickHouse FROM subquery remains eligible for resource EXPLAIN") {
    val tree =
      """
        |QUERY id: 0
        |  PROJECTION
        |    LIST id: 1
        |  JOIN TREE
        |    QUERY id: 2, is_subquery: 1
        |      PROJECTION
        |        LIST id: 3
        |      JOIN TREE
        |        IDENTIFIER id: 4, identifier: analytics.events
        |""".stripMargin
    assert(!QueryResourceEstimator.containsExecutableExpressionSubquery(tree))
  }

  test("ClickHouse CTE definitions remain eligible for resource EXPLAIN") {
    val tree =
      """
        |QUERY id: 0
        |  WITH
        |    LIST id: 1
        |      QUERY id: 2, is_subquery: 1, is_cte: 1, cte_name: c
        |        JOIN TREE
        |          IDENTIFIER id: 5, identifier: analytics.events
        |  PROJECTION
        |    LIST id: 10
        |  JOIN TREE
        |    IDENTIFIER id: 13, alias: a, identifier: c
        |""".stripMargin
    assert(!QueryResourceEstimator.containsExecutableExpressionSubquery(tree))
  }

  test("ClickHouse scalar WITH and expression CTE references are unsafe") {
    val scalarWith =
      """
        |QUERY id: 0
        |  WITH
        |    LIST id: 1
        |      QUERY id: 2, is_subquery: 1
        |        JOIN TREE
        |          TABLE_FUNCTION id: 3, table_function_name: numbers
        |  JOIN TREE
        |    IDENTIFIER id: 4, identifier: analytics.events
        |""".stripMargin
    assert(QueryResourceEstimator.containsExecutableExpressionSubquery(scalarWith))

    val expressionCte =
      """
        |QUERY id: 0
        |  WITH
        |    LIST id: 1
        |      QUERY id: 2, is_subquery: 1, is_cte: 1, cte_name: c
        |        JOIN TREE
        |          IDENTIFIER id: 3, identifier: analytics.lookup
        |  JOIN TREE
        |    IDENTIFIER id: 4, identifier: analytics.events
        |  WHERE
        |    FUNCTION id: 5, function_name: in
        |      ARGUMENTS
        |        IDENTIFIER id: 6, identifier: c
        |""".stripMargin
    assert(QueryResourceEstimator.containsExecutableExpressionSubquery(expressionCte))
  }

  test("ClickHouse QUERY TREE attributes are order independent") {
    val tree =
      """
        |QUERY id: 0
        |  JOIN TREE
        |    IDENTIFIER id: 13, alias: e, identifier: analytics.events
        |""".stripMargin
    val scan = QueryResourceEstimator.queryTreeScans(tree).head
    assert(scan.table.contains("events"))
    assert(scan.alias.contains("e"))
  }

  test("ClickHouse Distributed partial requires an explicit remote branch") {
    assert(QueryResourceEstimator.containsDistributedRemote(
      "ReadFromRemote (Read from remote replica)"))
    assert(!QueryResourceEstimator.containsDistributedRemote(
      "ReadFromMergeTree (default.events)"))
  }

  test("ClickHouse index entries with missing counts fail closed") {
    val invalid =
      """
        |[
        |  {
        |    "Plan": {
        |      "Node Type": "ReadFromMergeTree",
        |      "Node Id": "ReadFromMergeTree_0",
        |      "Description": "analytics.events",
        |      "Indexes": [{"Type": "MinMax"}]
        |    }
        |  }
        |]
        |""".stripMargin
    val error = intercept[IllegalStateException] {
      QueryResourceEstimator.parseClickHousePlan(invalid)
    }
    assert(error.getMessage.contains("before/after counts"))
  }

  test("ClickHouse non-array Indexes fail closed") {
    val invalid =
      """
        |[{
        |  "Plan": {
        |    "Node Type": "ReadFromMergeTree",
        |    "Node Id": "ReadFromMergeTree_0",
        |    "Description": "analytics.events",
        |    "Indexes": {}
        |  }
        |}]
        |""".stripMargin
    val error = intercept[IllegalStateException] {
      QueryResourceEstimator.parseClickHousePlan(invalid)
    }
    assert(error.getMessage.contains("Indexes must be an array"))
  }

  test("ClickHouse Partition Skip and unknown indexes preserve explicit values") {
    val plan =
      """
        |[{
        |  "Plan": {
        |    "Node Type": "ReadFromMergeTree",
        |    "Node Id": "ReadFromMergeTree_0",
        |    "Description": "analytics.events",
        |    "Indexes": [
        |      {
        |        "Type": "Partition",
        |        "Initial Parts": 10,
        |        "Selected Parts": 2,
        |        "Initial Granules": 100,
        |        "Selected Granules": 20
        |      },
        |      {
        |        "Type": "Skip",
        |        "Name": "payload_idx",
        |        "Keys": ["payload"],
        |        "Initial Granules": 20,
        |        "Selected Granules": 1
        |      },
        |      {
        |        "Type": "FutureIndex",
        |        "Initial Parts": 2,
        |        "Selected Parts": 1
        |      }
        |    ]
        |  }
        |}]
        |""".stripMargin
    val pruning = QueryResourceEstimator.parseClickHousePlan(plan).scans.head.pruning
    assert(pruning.exists(item =>
      item.kind == PartitionKind && item.unit == PartsUnit &&
        (item.before, item.after) == (10L, 2L)))
    assert(pruning.exists(item =>
      item.name.contains("payload_idx") && item.keys == Seq("payload") &&
        (item.before, item.after) == (20L, 1L)))
    assert(pruning.exists(item =>
      item.kind == IndexKind && item.name.contains("FutureIndex")))
  }

  test("ClickHouse quoted identities and table functions map without guessing") {
    val quoted =
      """
        |[{"Plan": {
        |  "Node Type": "ReadFromMergeTree",
        |  "Node Id": "ReadFromMergeTree_0",
        |  "Description": "`analytics db`.`events.with.dot`",
        |  "Indexes": []
        |}}]
        |""".stripMargin
    val quotedScan = QueryResourceEstimator.parseClickHousePlan(quoted).scans.head
    assert(quotedScan.database.contains("analytics db"))
    assert(quotedScan.table.contains("events.with.dot"))

    val function =
      """
        |[{"Plan": {
        |  "Node Type": "ReadFromSystemNumbers",
        |  "Node Id": "ReadFromSystemNumbers_0",
        |  "Description": "numbers(10)"
        |}}]
        |""".stripMargin
    val functionScan = QueryResourceEstimator.parseClickHousePlan(function).scans.head
    assert(functionScan.database.isEmpty)
    assert(functionScan.table.isEmpty)
    assert(functionScan.limitations.contains(ReadRowsUnavailable))
  }

  test("ClickHouse invalid and overflowing row estimates fail closed") {
    Seq[Any]("-1", "9223372036854775808", "1.5", 1.0).foreach { value =>
      val error = intercept[IllegalStateException] {
        QueryResourceEstimator.parseClickHouseEstimate(Vector(
          Map("database" -> "analytics", "table" -> "events", "rows" -> value)))
      }
      assert(error.getMessage.contains("Invalid integer value"))
    }
  }

  test("ClickHouse empty plans and duplicate node ids remain deterministic") {
    val empty =
      """
        |[{"Plan": {"Node Type": "Expression", "Node Id": "Expression_0"}}]
        |""".stripMargin
    assert(QueryResourceEstimator.parseClickHousePlan(empty).scans.isEmpty)

    val duplicate =
      """
        |[{"Plan": {
        |  "Node Type": "Join",
        |  "Plans": [
        |    {
        |      "Node Type": "ReadFromMergeTree",
        |      "Node Id": "ReadFromMergeTree_0",
        |      "Description": "analytics.events",
        |      "Indexes": []
        |    },
        |    {
        |      "Node Type": "ReadFromMergeTree",
        |      "Node Id": "ReadFromMergeTree_0",
        |      "Description": "analytics.users",
        |      "Indexes": []
        |    }
        |  ]
        |}}]
        |""".stripMargin
    assert(QueryResourceEstimator.parseClickHousePlan(duplicate).scans.map(_.scanId) ==
      Seq("ReadFromMergeTree_0", "ReadFromMergeTree_0-1"))
  }

  test("Doris global incomplete statistics invalidates every cardinality") {
    val plan =
      """
        |3:VAGGREGATE
        ||  cardinality=1
        |2:VOlapScanNode(393)
        |   TABLE: test.events(events), PREAGGREGATION: ON
        |   partitions=3/3
        |   tablets=9/9
        |   cardinality=9000, avgRowSize=11.4
        |0:VOlapScanNode(399)
        |   TABLE: test.events(events), PREAGGREGATION: ON
        |   partitions=1/3
        |   tablets=1/3
        |   cardinality=3000, avgRowSize=4.8
        |========== STATISTICS ==========
        |planed with unknown column statistics
        |""".stripMargin
    Seq(plan, plan.replace("planed", "planned")).foreach { versionPlan =>
      val result = QueryResourceEstimator.parseDorisPlan(versionPlan)
      assert(result.scans.size == 2)
      assert(result.planCardinality.isEmpty)
      assert(result.scans.forall(_.planCardinality.isEmpty))
      assert(result.limitations == Seq(DorisStatisticsIncomplete))
      assert(result.scans.last.pruning.map(item =>
        item.unit -> (item.before, item.after)) ==
        Seq(PartitionsUnit -> (3L, 1L), TabletsUnit -> (3L, 1L)))
    }
  }

  test("Doris complete statistics maps scan and root plan cardinality") {
    val plan =
      """
        |PLAN FRAGMENT 0
        |3:VAGGREGATE
        ||  cardinality=1
        |0:VOlapScanNode(206)
        |   TABLE: test.events(events), PREAGGREGATION: ON
        |   partitions=1/3
        |   tablets=1/3
        |   cardinality=3000, avgRowSize=4.8
        |========== STATISTICS ==========
        |""".stripMargin
    val result = QueryResourceEstimator.parseDorisPlan(plan)
    assert(result.planCardinality.contains(1L))
    assert(result.scans.head.planCardinality.contains(3000L))
    assert(result.limitations.isEmpty)
  }

  test("Doris root cardinality requires a Fragment 0 root node") {
    val ambiguous =
      """
        |7:VHASH JOIN
        ||  cardinality=111
        |0:VOlapScanNode(206)
        |   TABLE: test.events(events), PREAGGREGATION: ON
        |   cardinality=3000, avgRowSize=4.8
        |""".stripMargin
    val result = QueryResourceEstimator.parseDorisPlan(ambiguous)
    assert(result.planCardinality.isEmpty)
    assert(result.scans.head.planCardinality.contains(3000L))
  }

  test("Doris quoted table identities preserve spaces and dots") {
    val plan =
      """
        |PLAN FRAGMENT 0
        |0:VOlapScanNode(206)
        |   TABLE: `sales db`.`event.table`(event.table), PREAGGREGATION: ON
        |   cardinality=10, avgRowSize=4.8
        |""".stripMargin
    val scan = QueryResourceEstimator.parseDorisPlan(plan).scans.head
    assert(scan.database.contains("sales db"))
    assert(scan.table.contains("event.table"))
  }

  test("Doris negative cardinality is unavailable instead of a mapping error") {
    val plan =
      """
        |PLAN FRAGMENT 0
        |3:VAGGREGATE
        ||  cardinality=1
        |0:VOlapScanNode(206)
        |   TABLE: test.events(events), PREAGGREGATION: ON
        |   cardinality=-1, avgRowSize=4.8
        |""".stripMargin
    val result = QueryResourceEstimator.parseDorisPlan(plan)
    assert(result.planCardinality.contains(1L))
    assert(result.scans.head.planCardinality.isEmpty)
  }

  test("Doris overflowing pruning counts fail closed") {
    val plan =
      """
        |PLAN FRAGMENT 0
        |0:VOlapScanNode(206)
        |   TABLE: test.events(events), PREAGGREGATION: ON
        |   partitions=1/9223372036854775808
        |""".stripMargin
    val error = intercept[IllegalStateException] {
      QueryResourceEstimator.parseDorisPlan(plan)
    }
    assert(error.getMessage.contains("Invalid integer value for 'partitions before'"))
  }

  test("Java JSON form serializes Options as values or null") {
    val result = QueryResourceEstimate(Seq(ScanEstimate(
      scanId = "scan-0",
      database = Some("analytics"),
      table = Some("events"),
      estimatedReadRows = Some(8192L))))
    val node = JsonUtils.mapper.readTree(JsonUtils.toJson(result))
    assert(node.path("scans").get(0).path("estimatedReadRows").asLong() == 8192L)
    assert(node.path("planCardinality").isNull)
  }

  test("unsupported engines fail before acquiring a connection") {
    implicit val executionContext: ExecutionContext = ExecutionContext.global
    val error = intercept[UnsupportedOperationException] {
      Await.result(QueryOperations.estimateQueryAsync(
        new ConnectionPools(), MySQLEngine, "SELECT 1"), 5.seconds)
    }
    assert(error.getMessage.contains("does not support SQL resource estimates"))
  }

  test("JVM ClickHouse MySQL wire fails before opening an incompatible pool") {
    implicit val executionContext: ExecutionContext = ExecutionContext.global
    val pools = new ConnectionPools()
    pools.register(ClickHouseEngine, ClickHouseConfig(
      host = "clickhouse.invalid",
      port = "9004",
      username = "default",
      password = "",
      protocol = "mysql"))
    val error = intercept[UnsupportedOperationException] {
      Await.result(QueryOperations.estimateQueryAsync(
        pools, ClickHouseEngine, "SELECT 1"), 5.seconds)
    }
    assert(error.getMessage.contains("MySQL wire"))
  }
}
