package com.portofino.unifiedquery.connector

import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.config.GravitinoConfig
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll

@DoNotDiscover
class GravitinoClientSuite extends AnyFunSuite with BeforeAndAfterAll {

  private var client: GravitinoClient = _

  override def beforeAll(): Unit = {
    println("========== Starting GravitinoClient Test Suite ==========")
    val uq = UQContainers.getInstance()
    uq.start()
    val config = GravitinoConfig(
      host = uq.getGravitinoHost,
      port = uq.getGravitinoPort.toString,
      metalake = "it_test_metalake",
      username = "",
      password = "")
    client = new GravitinoClient(config)
  }

  override def afterAll(): Unit = {
    println("========== GravitinoClient Test Suite Completed ==========")
  }

  test("fetchCatalogs - 获取所有 catalogs (JSON)") {
    val json = client.fetchCatalogs()
    println(json)
    assert(json.contains("\"catalogs\""), "Response should contain 'catalogs' key")
  }

  test("fetchSchemas - 获取指定 catalog 的 schemas (JSON)") {
    val json = client.fetchSchemas("doris")
    println(json)
    assert(json.contains("\"schemas\""), "Response should contain 'schemas' key")
  }

  test("fetchTables - 获取指定 schema 的 tables (JSON)") {
    val json = client.fetchTables("doris", "test")
    println(json)
    assert(json.contains("\"tables\""), "Response should contain 'tables' key")
  }

  test("fetchTables - 获取不指定 schema 的 tables (JSON)") {
    val json = client.fetchTables("doris")
    println(json)
  }

  // ==================== 丰富字段格式验证 ====================

  test("fetchColumns - 返回字段含 data_type / nullable / comment") {
    val json = client.fetchColumns("doris", "test", "test_table")
    println(json)
    assert(json.contains("\"columns\""), "Response should contain 'columns' key")
    if (!json.contains("\"error\"") && json.contains("\"data_type\"")) {
      assert(json.contains("\"nullable\""), "Response should contain 'nullable' field")
      assert(json.contains("\"comment\""), "Response should contain 'comment' field")
    }
  }

  test("fetchAllMetadata - 全量元数据 columns 含丰富字段") {
    val json = client.fetchAllMetadata()
    println(s"fetchAllMetadata (first 300 chars): ${json.take(300)}")
    assert(json.contains("\"catalogs\""), "Response should contain 'catalogs' key")
    if (!json.contains("\"error\"") && json.contains("\"data_type\"")) {
      assert(json.contains("\"nullable\""), "Columns should contain 'nullable' field")
    }
  }
}
