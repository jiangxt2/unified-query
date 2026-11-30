package com.portofino.unifiedquery.connector

import com.zaxxer.hikari.pool.HikariPool.PoolInitializationException
import org.scalatest.funsuite.AnyFunSuite

import java.sql.SQLException

class ConnectionPoolsSanitizationSuite extends AnyFunSuite {

  test("sanitized SQL failures preserve JDBC classification without retaining secrets") {
    val original = new SQLException(
      "jdbc:hive2://host/default;trustStorePassword=secret", "28000", 1045)

    val sanitized = ConnectionPools.sanitizeInitializationFailure(original)

    assert(sanitized.isInstanceOf[SQLException])
    val sql = sanitized.asInstanceOf[SQLException]
    assert(sql.getSQLState == "28000")
    assert(sql.getErrorCode == 1045)
    assert(sql.getMessage.contains("trustStorePassword=***"))
    assert(!sql.getMessage.contains("secret"))
    assert(sql.getCause == null)
  }

  test("sanitized Hikari failures preserve the public exception family and safe SQL metadata") {
    val original = new PoolInitializationException(new SQLException(
      "connection failed;password=secret", "08001", 9001))

    val sanitized = ConnectionPools.sanitizeInitializationFailure(original)

    assert(sanitized.isInstanceOf[PoolInitializationException])
    val cause = sanitized.getCause.asInstanceOf[SQLException]
    assert(cause.getSQLState == "08001")
    assert(cause.getErrorCode == 9001)
    assert(cause.getMessage.contains("password=***"))
    assert(!cause.getMessage.contains("secret"))
  }

  test("safe failures retain their original instance") {
    val original = new IllegalStateException("driver is unavailable")
    assert(ConnectionPools.sanitizeInitializationFailure(original) eq original)
  }
}
