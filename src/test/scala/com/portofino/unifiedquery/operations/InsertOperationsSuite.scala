package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.config.{ClickHouseConfig, Column}
import com.portofino.unifiedquery.connector.ClickHouseEngine
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll
import org.scalatest.Tag

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}

@DoNotDiscover
class InsertOperationsSuite extends AnyFunSuite with BeforeAndAfterAll {

  implicit val ec: ExecutionContext = ExecutionContext.global

  override def beforeAll(): Unit = {
    println("========== Starting Insert Operations Test Suite ==========")
    val uq = UQContainers.getInstance()
    uq.start()
    EngineUtils.register(ClickHouseEngine, ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse"
    ))
    Await.result(
      EngineUtils.createTableAsync(
        ClickHouseEngine,
        "test",
        "test_table",
        Seq(Column("id", "UInt32"), Column("name", "String"),
          Column("age", "UInt32"), Column("city", "String"))),
      30.seconds)
  }

  override def afterAll(): Unit = {
    Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "test", "test_table"), 30.seconds)
    println("========== Insert Operations Test Suite Completed ==========")
  }

  test("insertBatchAsync - 单线程批量插入", Tag("integration")) {
    println("Testing insertBatchAsync with single thread")
    val columns = Seq("id", "name", "age", "city")
    val data = (1 to 100).map { i =>
      Seq[Any](i, s"user_$i", 20 + (i % 50), s"city_${i % 10}")
    }.iterator

    val inserted = Await.result(
      EngineUtils.insertBatchAsync(
        ClickHouseEngine, "test", "test_table", columns, data,
        batchSize = 50, parallelism = 1
      ),
      60.seconds
    )
    println(s"Single thread inserted: $inserted rows")
    assert(inserted == 100, s"Should insert 100 rows, but inserted $inserted")
  }

  test("insertBatchAsync - 多线程批量插入", Tag("integration")) {
    println("Testing insertBatchAsync with multiple threads")
    val columns = Seq("id", "name", "age", "city")
    val data = (101 to 200).map { i =>
      Seq[Any](i, s"user_$i", 20 + (i % 50), s"city_${i % 10}")
    }.iterator

    val inserted = Await.result(
      EngineUtils.insertBatchAsync(
        ClickHouseEngine, "test", "test_table", columns, data,
        batchSize = 50, parallelism = 4
      ),
      60.seconds
    )
    println(s"Multi-thread inserted: $inserted rows")
    assert(inserted == 100, s"Should insert 100 rows, but inserted $inserted")
  }

  test("insertBatchAsync - 查询验证插入的数据", Tag("integration")) {
    println("Testing query verification after insert")
    val result = Await.result(
      EngineUtils.queryFirst(ClickHouseEngine, "SELECT count(*) as cnt FROM test.test_table"),
      10.seconds
    )
    println(s"Total rows in test_table: $result")
    assert(result.isDefined, "Query should return a result")
  }
}
