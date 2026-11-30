package com.portofino.unifiedquery.utils

import org.scalatest.funsuite.AnyFunSuite

class SQLIdentifierSuite extends AnyFunSuite {

  // ==================== validateIdentifier ====================

  test("validateIdentifier - 合法的标识符应原样返回") {
    assert(SQLIdentifier.validateIdentifier("users", "table") == "users")
    assert(SQLIdentifier.validateIdentifier("my_table_123", "table") == "my_table_123")
    assert(SQLIdentifier.validateIdentifier("_private", "column") == "_private")
  }

  test("validateIdentifier - null 应抛出异常") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateIdentifier(null, "table")
    }
    assert(ex.getMessage.contains("table is null"))
  }

  test("validateIdentifier - 空字符串应抛出异常") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateIdentifier("", "table")
    }
    assert(ex.getMessage.contains("empty"))
  }

  test("validateIdentifier - 首尾空格应抛出异常") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateIdentifier(" users ", "table")
    }
    assert(ex.getMessage.contains("whitespace"))
  }

  test("validateIdentifier - 超长标识符应抛出异常") {
    val long = "a" * 129
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateIdentifier(long, "table")
    }
    assert(ex.getMessage.contains("too long"))
  }

  test("validateIdentifier - 含特殊字符应抛出异常") {
    Seq("a-b", "a.b", "1abc", "a b", "db;table").foreach { v =>
      intercept[IllegalArgumentException] {
        SQLIdentifier.validateIdentifier(v, "table")
      }
    }
  }

  // ==================== validateSqlType ====================

  test("validateSqlType - 合法类型应通过") {
    SQLIdentifier.validateSqlType("UInt32")
    SQLIdentifier.validateSqlType("Decimal(10, 2)")
    SQLIdentifier.validateSqlType("Array(Nullable(Int32))")
    SQLIdentifier.validateSqlType("String")
  }

  test("validateSqlType - 含 SQL 注入令牌应抛出异常") {
    Seq("UInt32;", "Int--", "String/*comment", "*/").foreach { v =>
      intercept[IllegalArgumentException] {
        SQLIdentifier.validateSqlType(v)
      }
    }
  }

  // ==================== validateQualifiedName ====================

  test("validateQualifiedName - db.table 格式应通过") {
    assert(SQLIdentifier.validateQualifiedName("example_db.users", "table") == "example_db.users")
  }

  test("validateQualifiedName - 单段标识符应通过") {
    assert(SQLIdentifier.validateQualifiedName("users", "table") == "users")
  }

  test("validateQualifiedName - 超过最大段数应抛出异常") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateQualifiedName("a.b.c", "table")
    }
    assert(ex.getMessage.contains("Expected 1 to 2"))
  }

  test("validateQualifiedName - 空段应抛出异常") {
    Seq(".users", "users.", "users..table").foreach { v =>
      intercept[IllegalArgumentException] {
        SQLIdentifier.validateQualifiedName(v, "table")
      }
    }
  }

  test("validateQualifiedName - 段中非法标识符应抛出异常") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateQualifiedName("example_catalog.invalid-name", "table")
    }
    assert(ex.getMessage.contains("Invalid"))
  }
}
