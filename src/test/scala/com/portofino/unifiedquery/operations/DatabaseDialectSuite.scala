package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.connector._
import org.scalatest.funsuite.AnyFunSuite

class DatabaseDialectSuite extends AnyFunSuite {

  test("ClickHouse dialect preserves behavior and uses exact table matching") {
    val dialect = DatabaseDialects.forEngine(ClickHouseEngine)
    assert(dialect.paginate("SELECT * FROM t", 2, 1) ==
      "SELECT * FROM t LIMIT 1 OFFSET 2")
    assert(dialect.explain("SELECT 1") == "EXPLAIN SELECT 1")
    assert(dialect.dropTableSql("db", "t", throwIfNotExists = false) ==
      "DROP TABLE IF EXISTS db.t")
    assert(dialect.dropTableSql("db", "t", throwIfNotExists = true) ==
      "DROP TABLE db.t")
    assert(dialect.tableExistsSql("db", "t") ==
      "SELECT 1 FROM system.tables WHERE database = 'db' AND name = 't'")
    assert(dialect.describeTableSql("db", "t") == "DESCRIBE TABLE db.t")
    assert(dialect.defaultColumnType == "UInt32")
    assert(dialect.createTableSql("db", "t", Seq("id UInt32"), "id") ==
      "CREATE TABLE IF NOT EXISTS db.t (id UInt32) ENGINE = MergeTree() ORDER BY id")
  }

  test("Doris dialect preserves existing SQL exactly") {
    val dialect = DatabaseDialects.forEngine(DorisEngine)
    assert(dialect.dropTableSql("db", "t", throwIfNotExists = false) ==
      "DROP TABLE IF EXISTS db.t")
    assert(dialect.tableExistsSql("db", "t") ==
      "SELECT 1 FROM information_schema.tables " +
        "WHERE table_schema = 'db' AND table_name = 't'")
    assert(dialect.describeTableSql("db", "t") == "DESCRIBE db.t")
    assert(dialect.defaultColumnType == "INT")
    assert(dialect.createTableSql("db", "t", Seq("id INT"), "id") ==
      "CREATE TABLE IF NOT EXISTS db.t (id INT) ENGINE = OLAP DUPLICATE KEY(id) " +
        "DISTRIBUTED BY HASH(id) BUCKETS 10 PROPERTIES ('replication_num' = '1')")
  }

  test("MySQL dialect quotes identifiers and generates relational SQL") {
    val dialect = DatabaseDialects.forEngine(MySQLEngine)
    assert(dialect.quoteIdentifier("Order") == "`Order`")
    assert(dialect.qualifiedName("db", "Order") == "`db`.`Order`")
    assert(dialect.qualifiedName("db.Order") == "`db`.`Order`")
    assert(dialect.tableExistsSql("db", "Order") ==
      "SELECT 1 FROM information_schema.tables " +
        "WHERE table_schema = 'db' AND table_name = 'Order'")
    assert(dialect.describeTableSql("db", "Order") ==
      "DESCRIBE `db`.`Order`")
    assert(dialect.createTableSql("db", "Order", Seq("`id` INT"), "id") ==
      "CREATE TABLE IF NOT EXISTS `db`.`Order` (`id` INT)")
    assert(dialect.renderColumnDefinition("name", "VARCHAR(64)", "owner's name") ==
      "`name` VARCHAR(64) COMMENT 'owner''s name'")
    assert(dialect.columnCommentSql("db", "Order", "name", "comment").isEmpty)
  }

  test("PostgreSQL dialect quotes identifiers and uses schema metadata") {
    val dialect = DatabaseDialects.forEngine(PostgreSQLEngine)
    assert(dialect.quoteIdentifier("Order") == "\"Order\"")
    assert(dialect.qualifiedName("public", "Order") ==
      "\"public\".\"Order\"")
    assert(dialect.qualifiedName("reporting.Order") ==
      "\"reporting\".\"Order\"")
    assert(dialect.tableExistsSql("public", "Order") ==
      "SELECT 1 FROM information_schema.tables " +
        "WHERE table_schema = 'public' AND table_name = 'Order'")
    assert(dialect.describeTableSql("public", "Order") ==
      "SELECT column_name, data_type, is_nullable, column_default " +
        "FROM information_schema.columns WHERE table_schema = 'public' " +
        "AND table_name = 'Order' ORDER BY ordinal_position")
    assert(dialect.createTableSql(
      "public", "Order", Seq("\"id\" INTEGER"), "id") ==
      "CREATE TABLE IF NOT EXISTS \"public\".\"Order\" (\"id\" INTEGER)")
    assert(dialect.renderColumnDefinition("name", "VARCHAR(64)", "owner's name") ==
      "\"name\" VARCHAR(64)")
    assert(dialect.columnCommentSql(
      "public", "Order", "name", "owner's name").contains(
      "COMMENT ON COLUMN \"public\".\"Order\".\"name\" IS 'owner''s name'"))
    assert(dialect.columnCommentSql("public", "Order", "name", "").isEmpty)
  }

  test("Hive dialect uses verified offset ordering and bounded generic DDL") {
    val dialect = DatabaseDialects.forEngine(HiveEngine)
    assert(dialect.paginate("SELECT * FROM t", offset = 2, limit = 1) ==
      "SELECT * FROM t LIMIT 1 OFFSET 2")
    assert(dialect.quoteIdentifier("table_name") == "`table_name`")
    assert(dialect.tableExistsSql("default", "table_name") ==
      "SHOW TABLES IN `default` LIKE 'table_name'")
    assert(dialect.describeTableSql("default", "table_name") ==
      "DESCRIBE `default`.`table_name`")

    val error = intercept[UnsupportedOperationException] {
      dialect.createTableSql("default", "t", Seq("`id` INT"), "id")
    }
    assert(error.getMessage ==
      "Engine 'hive' does not support generic CREATE TABLE; use Hive table options")
  }

  test("GenericEngine keeps pagination and EXPLAIN but preserves table error") {
    val engine = GenericEngine("custom")
    val dialect = DatabaseDialects.forEngine(engine)
    assert(dialect.paginate("SELECT * FROM t", 3, 4) ==
      "SELECT * FROM t LIMIT 4 OFFSET 3")
    assert(dialect.explain("SELECT 1") == "EXPLAIN SELECT 1")

    val error = intercept[IllegalArgumentException] {
      dialect.dropTableSql("db", "t", throwIfNotExists = false)
    }
    assert(error.getMessage == "Unsupported engine: GenericEngine(custom)")
  }

  test("all new dialects keep offset and limit parameter order") {
    Seq(MySQLEngine, PostgreSQLEngine, HiveEngine).foreach { engine =>
      assert(DatabaseDialects.forEngine(engine)
        .paginate("SELECT id FROM t", offset = 2, limit = 1) ==
        "SELECT id FROM t LIMIT 1 OFFSET 2")
    }
  }

  test("fetch size validation keeps the MySQL-compatible streaming sentinel") {
    assert(QueryOperations.validateFetchSize(MySQLEngine, Integer.MIN_VALUE) == Integer.MIN_VALUE)
    assert(QueryOperations.validateFetchSize(DorisEngine, Integer.MIN_VALUE) == Integer.MIN_VALUE)
    assert(QueryOperations.validateFetchSize(PostgreSQLEngine, 0) == 0)
    assert(QueryOperations.validateFetchSize(HiveEngine, 64) == 64)
    intercept[IllegalArgumentException] {
      QueryOperations.validateFetchSize(PostgreSQLEngine, -1)
    }
    intercept[IllegalArgumentException] {
      QueryOperations.validateFetchSize(MySQLEngine, -1)
    }
  }
}
