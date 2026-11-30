package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.BaseIT
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Await
import scala.concurrent.duration._

class StreamingIT extends BaseIT {

  implicit val ec: scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global

  test("queryIterator 逐行消费，不一次性加载全部", Tag("integration")) {
    val tableName = s"it_si_${System.currentTimeMillis()}"
    try {
      val ids = 1 to 100
      Await.result(EngineUtils.insertIdsAsync(DorisEngine, "test", tableName, ids), 60.seconds)

      // queryIterator 返回 AutoCloseable Iterator
      val iter = EngineUtils.queryIterator(
        DorisEngine, s"SELECT * FROM test.$tableName ORDER BY id")
      try {
        var rowCount = 0
        iter.foreach { row =>
          rowCount += 1
          if (rowCount <= 3) assert(row.contains("id"))
        }
        assert(rowCount == 100)
      } finally { iter.close() }

    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }

  test("queryConsumeAsync 回调消费，不返回到内存", Tag("integration")) {
    val tableName = s"it_sc_${System.currentTimeMillis()}"
    try {
      val ids = 1 to 50
      Await.result(EngineUtils.insertIdsAsync(ClickHouseEngine, "default", tableName, ids), 60.seconds)

      val counter = new AtomicInteger(0)
      Await.result(
        EngineUtils.queryConsumeAsync(
          ClickHouseEngine, s"SELECT * FROM default.$tableName ORDER BY id"
        ) { row =>
          counter.incrementAndGet()
          // 验证第一行
          if (counter.get() == 1) assert(row.contains("id"))
        }, 30.seconds)

      assert(counter.get() == 50)
    } finally {
      Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "default", tableName), 30.seconds)
    }
  }
}
