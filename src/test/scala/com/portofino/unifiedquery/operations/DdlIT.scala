package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.BaseIT
import com.portofino.unifiedquery.config.Column
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import scala.concurrent.Await
import scala.concurrent.duration._

class DdlIT extends BaseIT {

  implicit val ec: scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global

  test("explainQueryAsync 返回执行计划（Doris）", Tag("integration")) {
    val plan = Await.result(
      EngineUtils.explainQueryAsync(DorisEngine, "SELECT 1"), 30.seconds)
    assert(plan.nonEmpty)
    // Doris EXPLAIN 包含 OLAP 或 AGG 等关键字
    assert(plan.toLowerCase.contains("result") || plan.toLowerCase.contains("select"))
  }

  test("explainQueryAsync 返回执行计划（ClickHouse）", Tag("integration")) {
    val plan = Await.result(
      EngineUtils.explainQueryAsync(ClickHouseEngine, "SELECT 1 AS test"), 30.seconds)
    assert(plan.nonEmpty)
    assert(plan.toLowerCase.contains("expression") || plan.toLowerCase.contains("header"))
  }

  test("describeTableAsync 返回列定义", Tag("integration")) {
    val tableName = s"it_ddl_${System.currentTimeMillis()}"
    try {
      Await.result(EngineUtils.insertIdsAsync(DorisEngine, "test", tableName, Seq(1)), 60.seconds)

      val columns = Await.result(
        EngineUtils.describeTableAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(columns.nonEmpty)
      // 应包含 id 列
      val idCol = columns.find(_.getOrElse("Field", "").toString == "id")
      assert(idCol.isDefined, s"id column not found in ${columns.map(_.get("Field"))}")
    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }

  test("tableExistsAsync 正确判断表存在性", Tag("integration")) {
    val tableName = s"it_te_${System.currentTimeMillis()}"
    try {
      // 不存在
      val before = Await.result(
        EngineUtils.tableExistsAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(!before)

      // 建表
      Await.result(EngineUtils.insertIdsAsync(DorisEngine, "test", tableName, Seq(1)), 60.seconds)

      // 现在存在
      val after = Await.result(
        EngineUtils.tableExistsAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(after)
    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }

  test("executeUpdateAsync DDL 创建和删除表", Tag("integration")) {
    val tableName = s"it_eu_${System.currentTimeMillis()}"
    try {
      // CREATE TABLE 通过 executeUpdate
      val createResult = Await.result(
        EngineUtils.executeUpdateAsync(ClickHouseEngine,
          s"CREATE TABLE IF NOT EXISTS default.$tableName (id UInt32) ENGINE = MergeTree() ORDER BY id"),
        30.seconds)
      assert(createResult == 0) // DDL 返回 0 affected rows

      // 验证表存在
      val exists = Await.result(
        EngineUtils.tableExistsAsync(ClickHouseEngine, "default", tableName), 30.seconds)
      assert(exists)
    } finally {
      // DROP TABLE
      Await.result(
        EngineUtils.executeUpdateAsync(ClickHouseEngine,
          s"DROP TABLE IF EXISTS default.$tableName"), 30.seconds)
    }
  }

  test("createTableAsync 自定义列", Tag("integration")) {
    val tableName = s"it_ct_${System.currentTimeMillis()}"
    try {
      val columns = Seq(
        Column("id", "INT", "用户ID"),
        Column("name", "VARCHAR(100)", "用户名"),
        Column("age", "INT", "年龄")
      )
      Await.result(
        EngineUtils.createTableAsync(DorisEngine, "test", tableName, columns), 30.seconds)

      val exists = Await.result(
        EngineUtils.tableExistsAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(exists)

      val desc = Await.result(
        EngineUtils.describeTableAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(desc.size >= 3)
    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }
}
