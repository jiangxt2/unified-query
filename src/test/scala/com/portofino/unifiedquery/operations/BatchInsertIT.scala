package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.BaseIT
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import scala.concurrent.Await
import scala.concurrent.duration._

class BatchInsertIT extends BaseIT {

  implicit val ec: scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global

  test("insertBatchAsync 多列批量插入（Doris）", Tag("integration")) {
    val tableName = s"it_bi_${System.currentTimeMillis()}"
    try {
      // 建自定义表
      import com.portofino.unifiedquery.config.Column
      Await.result(
        EngineUtils.createTableAsync(DorisEngine, "test", tableName, Seq(
          Column("id", "INT"), Column("name", "VARCHAR(50)"), Column("age", "INT")
        )), 30.seconds)

      // 多列数据
      val data = Iterator(
        Seq[Any](1, "张三", 25),
        Seq[Any](2, "李四", 30),
        Seq[Any](3, "王五", 28)
      )
      val count = Await.result(
        EngineUtils.insertBatchAsync(
          DorisEngine, "test", tableName,
          Seq("id", "name", "age"), data, batchSize = 10, parallelism = 1),
        60.seconds)
      assert(count == 3)

      val rows = Await.result(
        EngineUtils.queryAsync(DorisEngine, s"SELECT * FROM test.$tableName ORDER BY id"), 30.seconds)
      assert(rows.size == 3)
      assert(rows(0)("name") == "张三")
    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }

  test("insertBatchAsync 多列批量插入 + 并行（ClickHouse）", Tag("integration")) {
    val tableName = s"it_bi_${System.currentTimeMillis()}"
    try {
      import com.portofino.unifiedquery.config.Column
      Await.result(
        EngineUtils.createTableAsync(ClickHouseEngine, "default", tableName, Seq(
          Column("id", "UInt32"), Column("name", "String"), Column("score", "UInt32")
        )), 30.seconds)

      val data = (1 to 200).map(i => Seq[Any](i, s"user_$i", i * 10)).iterator
      val count = Await.result(
        EngineUtils.insertBatchAsync(
          ClickHouseEngine, "default", tableName,
          Seq("id", "name", "score"), data, batchSize = 50, parallelism = 2),
        60.seconds)
      assert(count == 200)

      val rows = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, s"SELECT COUNT(*) AS cnt FROM default.$tableName"), 30.seconds)
      assert(rows.head("cnt").toString.toInt == 200)
    } finally {
      Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "default", tableName), 30.seconds)
    }
  }
}
