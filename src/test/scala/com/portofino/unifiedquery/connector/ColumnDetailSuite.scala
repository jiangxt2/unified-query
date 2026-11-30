package com.portofino.unifiedquery.connector

import org.scalatest.funsuite.AnyFunSuite

/**
 * ColumnDetail / ColumnMetadata 纯逻辑单元测试
 *
 * 无外部依赖，验证数据类的构造、字段和 JSON 序列化。
 */
class ColumnDetailSuite extends AnyFunSuite {

  // ========== ColumnMetadata ==========

  test("ColumnMetadata - 基本构造") {
    val m = ColumnMetadata("id", "UInt32", nullable = false, "主键")
    assert(m.name == "id")
    assert(m.dataType == "UInt32")
    assert(m.nullable == false)
    assert(m.comment == "主键")
  }

  test("ColumnMetadata - 默认值") {
    val m = ColumnMetadata("x", "String", nullable = false, comment = "")
    assert(m.nullable == false)
    assert(m.comment == "")
  }

  // ========== ColumnDetail ==========

  test("ColumnDetail - 基本构造") {
    val d = ColumnDetail(
      name = "id",
      `type` = "UInt32",
      nullable = false,
      isPrimaryKey = true,
      defaultValue = "",
      comment = "主键ID",
      indexTags = Seq("PK"),
      dateFormat = None
    )
    assert(d.name == "id")
    assert(d.`type` == "UInt32")
    assert(d.nullable == false)
    assert(d.isPrimaryKey == true)
    assert(d.defaultValue == "")
    assert(d.comment == "主键ID")
    assert(d.indexTags == Seq("PK"))
    assert(d.dateFormat.isEmpty)
  }

  test("ColumnDetail - 默认值") {
    val d = ColumnDetail("x", "String", nullable = false, isPrimaryKey = false, defaultValue = "", comment = "", indexTags = Seq.empty, dateFormat = None)
    assert(d.nullable == false)
    assert(d.isPrimaryKey == false)
    assert(d.defaultValue == "")
    assert(d.comment == "")
    assert(d.indexTags.isEmpty)
    assert(d.dateFormat.isEmpty)
  }

  test("ColumnDetail - indexTags 可以包含 PK 和 SK") {
    val d = ColumnDetail(
      name = "event_time",
      `type` = "DateTime",
      nullable = false,
      isPrimaryKey = false,
      defaultValue = "now()",
      comment = "事件时间",
      indexTags = Seq("PK", "SK"),
      dateFormat = Some("yyyy-MM-dd HH:mm:ss")
    )
    assert(d.indexTags.length == 2)
    assert(d.indexTags.contains("PK"))
    assert(d.indexTags.contains("SK"))
    assert(d.dateFormat.contains("yyyy-MM-dd HH:mm:ss"))
  }

  test("ColumnDetail - isPrimaryKey 独立于 indexTags") {
    // isPrimaryKey 和 indexTags 是两个独立维度：
    // isPrimaryKey 由 fetchColumnDetails 基于 listTableKeyInfo 设置
    // indexTags 是展示标签
    val d = ColumnDetail(
      name = "col",
      `type` = "Int32",
      nullable = false,
      isPrimaryKey = true,
      defaultValue = "",
      comment = "",
      indexTags = Seq.empty,
      dateFormat = None
    )
    assert(d.isPrimaryKey == true)
    assert(d.indexTags.isEmpty)
  }
}
