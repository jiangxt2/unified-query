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
class TableOperationsSuite extends AnyFunSuite with BeforeAndAfterAll {

  implicit val ec: ExecutionContext = ExecutionContext.global

  override def beforeAll(): Unit = {
    println("========== Starting Table Operations Test Suite ==========")
    val uq = UQContainers.getInstance()
    uq.start()
    EngineUtils.register(ClickHouseEngine, ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse"
    ))
    // Create test table for existence checks
    Await.result(
      EngineUtils.createTableAsync(ClickHouseEngine, "test", "test_table",
        Seq(Column("id", "UInt32", "test ID"))),
      30.seconds
    )
  }

  override def afterAll(): Unit = {
    Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "test", "test_table"), 30.seconds)
    Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "test", "test_scala_table"), 30.seconds)
    println("========== Table Operations Test Suite Completed ==========")
  }

  test("tableExistsAsync - 检查表是否存在", Tag("integration")) {
    println("Testing tableExistsAsync")
    val exists = Await.result(
      EngineUtils.tableExistsAsync(ClickHouseEngine, "test", "test_table"),
      10.seconds
    )
    println(s"test.test_table exists: $exists")
    assert(exists, "test_table should exist")
  }

  test("createTableAsync - 创建自定义字段表", Tag("integration")) {
    println("Testing createTableAsync with custom columns")
    val columns = Seq(
      Column("id", "UInt32", "用户ID"),
      Column("name", "String", "用户名"),
      Column("age", "UInt32", "年龄")
    )
    val (db, table) = Await.result(
      EngineUtils.createTableAsync(ClickHouseEngine, "test", "test_scala_table", columns),
      10.seconds
    )
    println(s"Table created: $db.$table")

    val exists = Await.result(
      EngineUtils.tableExistsAsync(ClickHouseEngine, "test", "test_scala_table"),
      10.seconds
    )
    assert(exists, "test_scala_table should exist after creation")
  }

  test("describeTableAsync - 查看表结构", Tag("integration")) {
    println("Testing describeTableAsync")
    val schema = Await.result(
      EngineUtils.describeTableAsync(ClickHouseEngine, "test", "test_table"),
      10.seconds
    )
    println(s"Table schema: $schema")
    assert(schema.nonEmpty, "Table schema should not be empty")
  }
}
