package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.{BaseIT, DorisCompatibility}
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import scala.concurrent.Await
import scala.concurrent.duration._

class WorkflowIT extends BaseIT {

  implicit val ec: scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global

  test("Doris workflow: insert, query, paginate, fetch first row, and drop table",
    Tag("integration"), DorisCompatibility) {
    val tableName = s"it_wf_${System.currentTimeMillis()}"
    try {
      val ids = 1 to 100
      val (_, _, count) = Await.result(
        EngineUtils.insertIdsAsync(DorisEngine, "test", tableName, ids), 60.seconds)
      assert(count == 100, s"expected 100 rows, got $count")

      val all = Await.result(
        EngineUtils.queryAsync(DorisEngine, s"SELECT * FROM test.$tableName"), 30.seconds)
      assert(all.size == 100)

      val page = Await.result(
        EngineUtils.queryPage(DorisEngine, s"SELECT * FROM test.$tableName ORDER BY id", 0, 10), 30.seconds)
      assert(page.size == 10)

      val first = Await.result(
        EngineUtils.queryFirst(DorisEngine, s"SELECT * FROM test.$tableName ORDER BY id"), 30.seconds)
      assert(first.isDefined)
      assert(first.get("id").toString == "1")

    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }

  test("ClickHouse workflow: insert, query, paginate, fetch first row, and drop table", Tag("integration")) {
    val tableName = s"it_wf_${System.currentTimeMillis()}"
    try {
      val ids = 1 to 100
      val (_, _, count) = Await.result(
        EngineUtils.insertIdsAsync(ClickHouseEngine, "default", tableName, ids), 60.seconds)
      assert(count == 100)

      val all = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, s"SELECT * FROM default.$tableName"), 30.seconds)
      assert(all.size == 100)

      val page = Await.result(
        EngineUtils.queryPage(ClickHouseEngine, s"SELECT * FROM default.$tableName ORDER BY id", 0, 10), 30.seconds)
      assert(page.size == 10)

      val first = Await.result(
        EngineUtils.queryFirst(ClickHouseEngine, s"SELECT * FROM default.$tableName ORDER BY id"), 30.seconds)
      assert(first.isDefined)
      assert(first.get("id").toString == "1")

    } finally {
      Await.result(EngineUtils.dropTableAsync(ClickHouseEngine, "default", tableName), 30.seconds)
    }
  }


  test("Doris and ClickHouse execute INSERT INTO SELECT within the same engine",
    Tag("integration")) {
    Seq(
      (DorisEngine, "test", (table: String) =>
        s"CREATE TABLE test.$table (id INT) DUPLICATE KEY(id) " +
          "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"),
      (ClickHouseEngine, "default", (table: String) =>
        s"CREATE TABLE default.$table (id UInt32) ENGINE = MergeTree ORDER BY id")
    ).foreach { case (engine, database, createSql) =>
      val suffix = System.nanoTime()
      val source = s"uq_insert_select_source_$suffix"
      val target = s"uq_insert_select_target_$suffix"
      try {
        Await.result(EngineUtils.executeUpdateAsync(engine, createSql(source)), 60.seconds)
        Await.result(EngineUtils.executeUpdateAsync(engine, createSql(target)), 60.seconds)
        Await.result(EngineUtils.executeUpdateAsync(
          engine, s"INSERT INTO $database.$source VALUES (1), (2), (3)"), 60.seconds)
        Await.result(EngineUtils.executeUpdateAsync(
          engine,
          s"INSERT INTO $database.$target SELECT id FROM $database.$source WHERE id >= 2"),
          60.seconds)
        val rows = Await.result(EngineUtils.queryAsync(
          engine, s"SELECT id FROM $database.$target ORDER BY id"), 30.seconds)
        assert(rows.map(_("id").toString.toLong) == List(2L, 3L), engine.name)
      } finally {
        Seq(target, source).foreach { table =>
          Await.result(EngineUtils.executeUpdateAsync(
            engine, s"DROP TABLE IF EXISTS $database.$table"), 60.seconds)
        }
      }
    }
  }
}
