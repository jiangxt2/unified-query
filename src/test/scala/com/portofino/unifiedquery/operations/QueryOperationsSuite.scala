package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.config.{ClickHouseConfig, Column}
import com.portofino.unifiedquery.connector.ClickHouseEngine
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.DoNotDiscover
import org.scalatest.BeforeAndAfterAll
import org.scalatest.Tag

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}

@DoNotDiscover
class QueryOperationsSuite extends AnyFunSuite with BeforeAndAfterAll {

  implicit val ec: ExecutionContext = ExecutionContext.global

  override def beforeAll(): Unit = {
    println("========== Starting Query Operations Test Suite ==========")
    val uq = UQContainers.getInstance()
    uq.start()
    EngineUtils.register(ClickHouseEngine, ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse"
    ))
    // Create test table with data
    Await.result(
      EngineUtils.createTableAsync(ClickHouseEngine, "test", "query_test_table",
        Seq(Column("id", "UInt32", "test ID"))),
      30.seconds
    )
    Await.result(
      EngineUtils.insertIdsAsync(ClickHouseEngine, "test", "query_test_table", 1 to 10),
      60.seconds
    )
  }

  override def afterAll(): Unit = {
    Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "test", "query_test_table"), 30.seconds)
    println("========== Query Operations Test Suite Completed ==========")
  }

  test("queryAsync - 查询全部", Tag("integration")) {
    println("Testing queryAsync")
    val results = Await.result(
      EngineUtils.queryAsync(ClickHouseEngine, "SELECT * FROM test.query_test_table LIMIT 5"),
      10.seconds
    )
    println(s"Query returned ${results.size} rows")
    assert(results.nonEmpty, "Query should return results")
  }

  test("queryFirst - 查询第一行", Tag("integration")) {
    println("Testing queryFirst")
    val result = Await.result(
      EngineUtils.queryFirst(ClickHouseEngine, "SELECT * FROM test.query_test_table ORDER BY id LIMIT 1"),
      10.seconds
    )
    println(s"queryFirst result: $result")
    assert(result.isDefined, "Should return a result")
  }

  test("queryPage - 分页查询", Tag("integration")) {
    println("Testing queryPage")
    val results = Await.result(
      EngineUtils.queryPage(ClickHouseEngine, "SELECT * FROM test.query_test_table ORDER BY id", offset = 0, limit = 5),
      10.seconds
    )
    println(s"Page query returned ${results.size} rows")
    assert(results.size <= 5, "Should return at most 5 rows")
  }

  test("explainQueryAsync - 获取执行计划", Tag("integration")) {
    println("Testing explainQueryAsync")
    val plan = Await.result(
      EngineUtils.explainQueryAsync(ClickHouseEngine, "SELECT * FROM test.query_test_table"),
      10.seconds
    )
    println(s"Execution plan: ${plan.take(100)}...")
    assert(plan.nonEmpty, "Execution plan should not be empty")
  }
}
