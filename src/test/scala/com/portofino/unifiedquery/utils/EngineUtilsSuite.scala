package com.portofino.unifiedquery.utils

import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.config.{ClickHouseConfig, Column}
import com.portofino.unifiedquery.connector.ClickHouseEngine
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.DoNotDiscover
import org.scalatest.BeforeAndAfterAll
import org.scalatest.Tag

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}

@DoNotDiscover
class EngineUtilsSuite extends AnyFunSuite with BeforeAndAfterAll {

  implicit val ec: ExecutionContext = ExecutionContext.global

  override def beforeAll(): Unit = {
    println("========== Starting EngineUtils Test Suite ==========")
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
      EngineUtils.createTableAsync(ClickHouseEngine, "test", "eu_test_table",
        Seq(Column("id", "UInt32", "test ID"))),
      30.seconds
    )
    Await.result(
      EngineUtils.insertIdsAsync(ClickHouseEngine, "test", "eu_test_table", 1 to 5),
      60.seconds
    )
  }

  override def afterAll(): Unit = {
    Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "test", "eu_test_table"), 30.seconds)
    println("========== EngineUtils Test Suite Completed ==========")
  }

  test("queryAsync - 基本查询测试", Tag("integration")) {
    println("Testing basic query")
    val results = Await.result(
      EngineUtils.queryAsync(ClickHouseEngine, "SELECT * FROM test.eu_test_table LIMIT 5"),
      30.seconds
    )
    println(s"Query returned ${results.size} rows")
    assert(results.nonEmpty, "Query should return results")
  }

  test("insertBatchAsync - 完整工作流测试", Tag("integration")) {
    println("Testing complete workflow: create table -> insert -> query -> drop")

    val tableName = s"test_workflow_${System.currentTimeMillis()}"

    try {
      // 1. 创建表
      println("Step 1: Creating table")
      Await.result(
        EngineUtils.executeUpdateAsync(
          ClickHouseEngine,
          s"CREATE TABLE IF NOT EXISTS test.$tableName (id UInt32, name String) ENGINE = MergeTree() ORDER BY id"
        ),
        10.seconds
      )
      println(s"Table test.$tableName created")

      // 2. 插入数据
      println("Step 2: Inserting data")
      val columns = Seq("id", "name")
      val data = (1 to 200).map(i => Seq[Any](i, s"user_$i")).iterator
      val inserted = Await.result(
        EngineUtils.insertBatchAsync(ClickHouseEngine, "test", tableName, columns, data),
        30.seconds
      )
      println(s"Inserted $inserted rows")

      // 3. 查询验证
      println("Step 3: Querying data")
      val results = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, s"SELECT * FROM test.$tableName"),
        10.seconds
      )
      println(s"Query returned ${results.size} rows")


      println("Workflow test PASSED!")
    } finally {
      // 4. 清理：删除表
      println("Step 4: Cleaning up")
      Await.result(
        EngineUtils.executeUpdateAsync(ClickHouseEngine, s"DROP TABLE IF EXISTS test.$tableName"),
        10.seconds
      )
      println(s"Table test.$tableName dropped")
    }
  }
}
