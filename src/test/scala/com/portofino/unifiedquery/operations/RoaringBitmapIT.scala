package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.BaseIT
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.roaringbitmap.RoaringBitmap
import org.scalatest.Tag

import scala.concurrent.Await
import scala.concurrent.duration._

class RoaringBitmapIT extends BaseIT {

  implicit val ec: scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global

  test("小数据集（10 条）串行插入", Tag("integration")) {
    val tableName = s"it_rb_${System.currentTimeMillis()}"
    val bitmap = new RoaringBitmap()
    (1 to 10).foreach(bitmap.add)

    try {
      val (_, _, count) = Await.result(
        EngineUtils.insertRoaringBitmapAsync(DorisEngine, "test", tableName, bitmap, batchSize = 100, parallelism = 1),
        60.seconds)
      assert(count == 10, s"expected 10, got $count")

      val all = Await.result(
        EngineUtils.queryAsync(DorisEngine, s"SELECT COUNT(*) AS cnt FROM test.$tableName"), 30.seconds)
      assert(all.head("cnt").toString.toInt == 10)
    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }

  test("大数据集（1000 条）并行插入（parallelism=2）", Tag("integration")) {
    val tableName = s"it_rb_${System.currentTimeMillis()}"
    val bitmap = new RoaringBitmap()
    (1 to 1000).foreach(bitmap.add)

    try {
      val (_, _, count) = Await.result(
        EngineUtils.insertRoaringBitmapAsync(ClickHouseEngine, "default", tableName, bitmap, batchSize = 100, parallelism = 2),
        120.seconds)
      assert(count == 1000, s"expected 1000, got $count")

      val all = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, s"SELECT COUNT(*) AS cnt FROM default.$tableName"), 30.seconds)
      assert(all.head("cnt").toString.toInt == 1000)
    } finally {
      Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "default", tableName), 30.seconds)
    }
  }
}
