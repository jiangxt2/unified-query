package com.portofino.unifiedquery.connector

import com.clickhouse.data.value.UnsignedByte
import org.scalatest.funsuite.AnyFunSuite

import java.sql.SQLException

class ClickHouseMetadataLogicSuite extends AnyFunSuite {

  test("legacy CHECK GRANT detection does not swallow unrelated failures") {
    assert(ClickHouseMetadataClient.isUnsupportedCheckGrant(
      new SQLException("Code: 62. Syntax error: failed at GRANT. Expected TABLE")))
    Seq("Code: 62. Syntax error: invalid expression", "Code: 497. Not enough privileges", "timeout")
      .foreach(message => assert(!ClickHouseMetadataClient.isUnsupportedCheckGrant(new SQLException(message))))
  }

  test("24.8 CHECK GRANT syntax preserves unrelated error boundaries") {
    val syntax = "Syntax error: failed at position 7 ('GRANT'): GRANT SELECT ON `timeout_events`.*. " +
      "Expected one of: ALL TABLES, TABLE"
    assert(ClickHouseMetadataClient.isUnsupportedCheckGrant(new SQLException(syntax, null, 62)))
    assert(ClickHouseMetadataClient.isUnsupportedCheckGrant(
      new SQLException("wrapper", null, 0, new SQLException(syntax, null, 62))))
    assert(!ClickHouseMetadataClient.isUnsupportedCheckGrant(new SQLException(syntax, null, 497)))
    assert(!ClickHouseMetadataClient.isUnsupportedCheckGrant(new SQLException(
      "Syntax error: failed at position 7 ('SELECT'): SELECT 1. Expected one of: ALL TABLES, TABLE", null, 62)))
    assert(!ClickHouseMetadataClient.isUnsupportedCheckGrant(new SQLException(
      "Syntax error: failed at position 15 ('SELECT'): SELECT `syntax error: failed at position 7 ('GRANT'): " +
        "expected one of: ALL TABLES, TABLE`. Expected IDENTIFIER", null, 62)))
    assert(!ClickHouseMetadataClient.isUnsupportedCheckGrant(new SQLException(
      "Syntax error: failed at position 7 ('GRANT'): GRANT `expected one of: ALL TABLES, TABLE`. " +
        "Expected one of: SELECT, USE", null, 62)))
    val timeout = new java.sql.SQLTimeoutException("timeout")
    timeout.initCause(new SQLException(syntax, null, 62))
    assert(!ClickHouseMetadataClient.isUnsupportedCheckGrant(timeout))
    val denied = new SQLException("permission denied", null, 497, new SQLException(syntax, null, 62))
    assert(!ClickHouseMetadataClient.isUnsupportedCheckGrant(denied))
  }

  test("legacy SHOW COLUMNS detection and result validation fail closed") {
    assert(ClickHouseMetadataClient.isUnsupportedShowColumns(
      new SQLException("Code: 62. Syntax error: COLUMNS. Expected one of: DATABASES, TABLES")))
    assert(ClickHouseMetadataClient.isUnsupportedShowColumns(new SQLException("wrapper", null, 0,
      new SQLException("Syntax error: COLUMNS. Expected one of: DATABASES", null, 62))))
    assert(!ClickHouseMetadataClient.isUnsupportedShowColumns(new SQLException("Code: 497. Access denied")))
    val syntax = new SQLException("Syntax error: COLUMNS. Expected one of: DATABASES", null, 62)
    val timeout = new java.sql.SQLTimeoutException("timeout")
    timeout.initCause(syntax)
    assert(!ClickHouseMetadataClient.isUnsupportedShowColumns(timeout))
    val canceled = new java.util.concurrent.CancellationException("canceled")
    canceled.initCause(syntax)
    assert(!ClickHouseMetadataClient.isUnsupportedShowColumns(canceled))
    assert(!ClickHouseMetadataClient.isUnsupportedShowColumns(
      new SQLException("permission denied", null, 497, syntax)))
    val row: Map[String, AnyRef] = Map("field" -> "ts", "type" -> "DateTime",
      "null" -> java.lang.Integer.valueOf(0), "key" -> "PRI SOR", "default" -> null, "comment" -> "time")
    ClickHouseMetadataClient.validateLegacyColumns(Seq(row))
    intercept[java.sql.SQLDataException](ClickHouseMetadataClient.validateLegacyColumns(Seq(row - "key")))
    intercept[java.sql.SQLDataException](ClickHouseMetadataClient.validateLegacyColumns(Seq.empty))
  }

  test("legacy syntax detection ignores keywords in identifiers") {
    val columns = new SQLException(
      "Syntax error: COLUMNS FROM `uq_timeout_authentication`.`timeout_events`. Expected one of: DATABASES",
      null, 62)
    val grants = new SQLException(
      "Syntax error: GRANT SELECT ON `uq_timeout_authentication`.*. Expected TABLE", null, 62)
    assert(ClickHouseMetadataClient.isUnsupportedShowColumns(columns))
    assert(ClickHouseMetadataClient.isUnsupportedCheckGrant(grants))
  }

  test("ClickHouse metadata SQL uses SHOW and database-wide CHECK GRANT") {
    val statements = Seq(
      ClickHouseMetadataClient.DatabaseSql,
      ClickHouseMetadataClient.tableSql("analytics"),
      ClickHouseMetadataClient.columnsSql("analytics", "events"),
      ClickHouseMetadataClient.describeTableSql("analytics", "events"),
      ClickHouseMetadataClient.showCreateTableSql("analytics", "events"),
      ClickHouseMetadataClient.checkGrantSql("SELECT", "analytics"),
      ClickHouseMetadataClient.checkGrantSql("ALTER UPDATE", "analytics"),
      ClickHouseMetadataClient.DistributedEngineGrantSql,
      ClickHouseMetadataClient.RemoteGrantSql
    )

    assert(statements == Seq(
      "SHOW DATABASES",
      "SHOW TABLES FROM `analytics`",
      "SHOW FULL COLUMNS FROM `analytics`.`events`",
      "DESCRIBE TABLE `analytics`.`events`",
      "SHOW CREATE TABLE `analytics`.`events`",
      "CHECK GRANT SELECT ON `analytics`.*",
      "CHECK GRANT ALTER UPDATE ON `analytics`.*",
      "CHECK GRANT TABLE ENGINE ON Distributed",
      "CHECK GRANT REMOTE ON *.*"
    ))
    assert(!statements.exists(_.toLowerCase(java.util.Locale.ROOT).contains("system.")))
  }

  test("SHOW metadata excludes materialized-view backing tables and restores DDL column order") {
    assert(ClickHouseMetadataClient.isInternalTable(".inner.events_mv"))
    assert(ClickHouseMetadataClient.isInternalTable(".inner_id.3b199389-b21f-4e72-ad7b-dc473e99fcbe"))
    assert(!ClickHouseMetadataClient.isInternalTable("events_mv"))

    val rows = Seq("id", "payload", "status", "tags").map(name =>
      Map("field" -> name.asInstanceOf[AnyRef]))
    val ordered = ClickHouseMetadataClient.orderColumnRows(
      rows, Seq("id", "status", "tags", "payload"))
    assert(ordered.map(ClickHouseMetadataClient.stringValue(_, "field")) ==
      Seq("id", "status", "tags", "payload"))
  }

  test("ClickHouse not-found variants preserve legacy empty-list behavior") {
    assert(ClickHouseMetadataClient.isNotFoundFailure(
      new java.sql.SQLException("Database analytics does not exist")))
    assert(ClickHouseMetadataClient.isNotFoundFailure(
      new java.sql.SQLException("Database analytics doesn't exist")))
  }

  test("optional CHECK GRANT errors preserve unknown without swallowing connection failures") {
    assert(ClickHouseMetadataClient.isOptionalMetadataFailure(
      new java.sql.SQLException("Syntax error while checking TABLE ENGINE")))
    assert(!ClickHouseMetadataClient.isOptionalMetadataFailure(
      new java.sql.SQLNonTransientConnectionException("Connection refused")))
  }

  test("SHOW identifiers are validated before interpolation") {
    intercept[IllegalArgumentException] {
      ClickHouseMetadataClient.tableSql("analytics; DROP TABLE users")
    }
    intercept[IllegalArgumentException] {
      ClickHouseMetadataClient.columnsSql("analytics", "events --")
    }
  }

  test("SHOW key tokens and boolean values normalize across protocols") {
    assert(ClickHouseMetadataClient.keyTokens("").isEmpty)
    assert(ClickHouseMetadataClient.keyTokens("PRI SOR") == Set("PRI", "SOR"))
    assert(ClickHouseMetadataClient.keyTokens(" PRI,  sor unknown ") == Set("PRI", "SOR", "UNKNOWN"))
    assert(ClickHouseMetadataClient.booleanValue("YES"))
    assert(ClickHouseMetadataClient.booleanValue("1"))
    assert(ClickHouseMetadataClient.booleanValue(UnsignedByte.ONE))
    assert(!ClickHouseMetadataClient.booleanValue(UnsignedByte.ZERO))
    assert(!ClickHouseMetadataClient.booleanValue("NO"))
  }

  test("empty CHECK GRANT result is not interpreted as denied") {
    assert(ClickHouseMetadataClient.requiredCheckGrantResult(Some(UnsignedByte.ONE)))
    assert(!ClickHouseMetadataClient.requiredCheckGrantResult(Some(UnsignedByte.ZERO)))
    val error = intercept[SQLException] {
      ClickHouseMetadataClient.requiredCheckGrantResult(None)
    }
    assert(error.getMessage == "CHECK GRANT returned no result row")
    val invalid = intercept[SQLException] {
      ClickHouseMetadataClient.requiredCheckGrantResult(Some("unexpected"))
    }
    assert(invalid.getMessage == "CHECK GRANT returned an invalid result value")
  }

  test("Distributed table capability preserves true false and unknown") {
    assert(ClickHouseMetadataClient.distributedCapability(false, None, None, None).contains(false))
    assert(ClickHouseMetadataClient.distributedCapability(true, Some(false), Some(true), Some(true)).contains(false))
    assert(ClickHouseMetadataClient.distributedCapability(true, Some(true), Some(true), Some(true)).contains(true))
    assert(ClickHouseMetadataClient.distributedCapability(true, Some(true), Some(false), Some(true)).isEmpty)
    assert(ClickHouseMetadataClient.distributedCapability(true, None, Some(true), Some(true)).isEmpty)
    assert(ClickHouseMetadataClient.distributedCapability(true, Some(true), Some(true), Some(false)).contains(false))
  }

  test("table comment lexer returns only the last top-level COMMENT literal") {
    val values = Seq(
      "CREATE TABLE t (x String COMMENT 'column') ENGINE=MergeTree ORDER BY x" -> None,
      "CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENT 'table'" -> Some("table"),
      "CREATE TABLE t (x String) ENGINE=URL('COMMENT inside') COMMENT 'real'" -> Some("real"),
      "CREATE TABLE t (x String, ts DateTime) ENGINE=MergeTree ORDER BY x " +
        "TTL ts + INTERVAL 1 DAY DELETE WHERE x = 'COMMENT fake' COMMENT 'ttl'" -> Some("ttl"),
      "CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x /* COMMENT 'fake' */ COMMENT 'real'" -> Some("real"),
      "CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x -- COMMENT 'fake'\nCOMMENT 'real'" -> Some("real"),
      "CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENT 'it''s real' SETTINGS x=1" -> Some("it's real"),
      "CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENT 'a\\'b'" -> Some("a'b"),
      "CREATE TABLE t (x String) ENGINE=MergeTree ORDER BY x COMMENTED 'not a token'" -> None
    )

    values.foreach { case (ddl, expected) =>
      assert(ClickHouseMetadataClient.extractTableComment(ddl) == expected, ddl)
    }
  }
}
