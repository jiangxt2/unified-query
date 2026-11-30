package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.connector.{ClickHouseEngine, HiveEngine}
import org.roaringbitmap.RoaringBitmap
import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.ExecutionContext

class InsertOperationsValidationSuite extends AnyFunSuite {

  implicit private val ec: ExecutionContext = ExecutionContext.global

  private val expectedMessage = "batchSize must be positive"

  test("insertBatch rejects a non-positive batch size") {
    val exception = intercept[IllegalArgumentException] {
      InsertOperations.insertBatch(
        null,
        ClickHouseEngine,
        "test",
        "table",
        Seq("id"),
        Iterator.empty[Seq[Any]],
        batchSize = 0,
        parallelism = 1
      )
    }

    assert(exception.getMessage.contains(expectedMessage))
  }

  test("insertBatch rejects non-positive parallelism") {
    val exception = intercept[IllegalArgumentException] {
      InsertOperations.insertBatch(
        null,
        ClickHouseEngine,
        "test",
        "table",
        Seq("id"),
        Iterator.empty[Seq[Any]],
        batchSize = 1,
        parallelism = 0
      )
    }

    assert(exception.getMessage.contains("parallelism must be positive"))
  }

  test("insertRoaringBitmapAsync rejects a non-positive batch size") {
    val exception = intercept[IllegalArgumentException] {
      InsertOperations.insertRoaringBitmapAsync(
        null,
        ClickHouseEngine,
        "test.table",
        new RoaringBitmap(),
        batchSize = 0,
        parallelism = 1
      )
    }

    assert(exception.getMessage.contains(expectedMessage))
  }

  test("insertRoaringBitmapAsync rejects non-positive parallelism") {
    val exception = intercept[IllegalArgumentException] {
      InsertOperations.insertRoaringBitmapAsync(
        null,
        ClickHouseEngine,
        "test.table",
        new RoaringBitmap(),
        batchSize = 1,
        parallelism = 0
      )
    }

    assert(exception.getMessage.contains("parallelism must be positive"))
  }

  test("insertIdsAsync fails for a non-positive batch size") {
    val exception = intercept[IllegalArgumentException] {
      InsertOperations.insertIdsAsync(
        null,
        ClickHouseEngine,
        "test.table",
        Seq.empty,
        batchSize = 0
      )
    }

    assert(exception.getMessage.contains(expectedMessage))
  }

  test("Hive batch APIs fail before acquiring a connection") {
    val insertBatchError = intercept[UnsupportedOperationException] {
      InsertOperations.insertBatch(
        null,
        HiveEngine,
        "default",
        "table_name",
        Seq("id"),
        Iterator(Seq[Any](1)),
        batchSize = 1,
        parallelism = 1
      )
    }

    val roaringError = intercept[UnsupportedOperationException] {
      InsertOperations.insertRoaringBitmapAsync(
        null,
        HiveEngine,
        "default.table_name",
        new RoaringBitmap(),
        batchSize = 1,
        parallelism = 1
      )
    }

    val idsError = intercept[UnsupportedOperationException] {
      InsertOperations.insertIdsAsync(
        null,
        HiveEngine,
        "default.table_name",
        Seq(1),
        batchSize = 1
      )
    }

    Seq(insertBatchError, roaringError, idsError).foreach { error =>
      assert(error.getMessage ==
        "Engine 'hive' does not support batch insert")
    }
  }
}
