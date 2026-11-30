package com.portofino.unifiedquery.connector

import org.scalatest.funsuite.AnyFunSuite

class EnginesSuite extends AnyFunSuite {

  test("fromString parses existing and new engines case-insensitively") {
    assert(Engines.fromString("CLICKHOUSE") == ClickHouseEngine)
    assert(Engines.fromString("Doris") == DorisEngine)
    assert(Engines.fromString("MYSQL") == MySQLEngine)
    assert(Engines.fromString("PostgreSQL") == PostgreSQLEngine)
    assert(Engines.fromString("HIVE") == HiveEngine)
  }

  test("supportedEngines keeps existing order and appends new engines") {
    assert(Engines.supportedEngines == Seq(
      "clickhouse",
      "doris",
      "mysql",
      "postgresql",
      "hive"
    ))
  }

  test("fromString reports the complete supported engine list") {
    val error = intercept[IllegalArgumentException] {
      Engines.fromString("oracle")
    }

    assert(error.getMessage ==
      "Unknown engine: oracle. Supported engines: clickhouse, doris, mysql, postgresql, hive")
  }

  test("Doris, MySQL and PostgreSQL expose full transactional capabilities") {
    Seq(DorisEngine, MySQLEngine, PostgreSQLEngine).foreach { engine =>
      val capabilities = EngineCapabilities.forEngine(engine)
      assert(capabilities.canQuery)
      assert(capabilities.canExplain)
      assert(capabilities.canPaginate)
      assert(capabilities.canCheckTableExists)
      assert(capabilities.canDescribeTable)
      assert(capabilities.canDropTable)
      assert(capabilities.canCreateGenericTable)
      assert(capabilities.canBatchInsert)
      assert(capabilities.canExecuteUpdate)
      assert(capabilities.supportsTransactions)
    }
  }

  test("ClickHouse preserves non-transactional query, DDL and batch capabilities") {
    val capabilities = EngineCapabilities.forEngine(ClickHouseEngine)
    assert(capabilities.canQuery)
    assert(capabilities.canCreateGenericTable)
    assert(capabilities.canBatchInsert)
    assert(!capabilities.supportsTransactions)
  }

  test("Hive rejects generic create-table and batch insertion capabilities") {
    val capabilities = EngineCapabilities.forEngine(HiveEngine)
    assert(capabilities.canQuery)
    assert(capabilities.canExplain)
    assert(capabilities.canPaginate)
    assert(capabilities.canCheckTableExists)
    assert(capabilities.canDescribeTable)
    assert(capabilities.canDropTable)
    assert(!capabilities.canCreateGenericTable)
    assert(!capabilities.canBatchInsert)
    assert(capabilities.canExecuteUpdate)
    assert(!capabilities.supportsTransactions)
  }

  test("GenericEngine preserves common query and insert behavior without table DDL") {
    val capabilities = EngineCapabilities.forEngine(GenericEngine("custom"))
    assert(capabilities.canQuery)
    assert(capabilities.canPaginate)
    assert(capabilities.canBatchInsert)
    assert(capabilities.supportsTransactions)
    assert(!capabilities.canCheckTableExists)
    assert(!capabilities.canDescribeTable)
    assert(!capabilities.canDropTable)
    assert(!capabilities.canCreateGenericTable)
  }
}
