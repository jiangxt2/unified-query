package com.portofino.unifiedquery.service

import com.portofino.unifiedquery.config.ClickHouseConfig
import com.portofino.unifiedquery.connector.{CatalogPrivilegeClient, ClickHouseMetadataClient}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.{BeforeAndAfterAll, Tag}

/**
 * PrivilegeCatalogService 集成测试
 *
 * 需要外部 Catalog API + ClickHouse 服务。Catalog URL/token 可通过
 * CATALOG_PRIVILEGE_URL / CATALOG_PRIVILEGE_ACCESS_TOKEN 注入。
 * 覆盖 privilegeFetchTables 的 table_name_en 字段、
 * privilegeFetchColumns 的 fetchColumnDetails 集成、
 * listTableComments try-catch 容错。
 */
class PrivilegeCatalogServiceSuite extends AnyFunSuite with BeforeAndAfterAll {

  private var service: PrivilegeCatalogService = _
  private var metadataClient: ClickHouseMetadataClient = _

  override def beforeAll(): Unit = {
    println("========== Starting PrivilegeCatalogService Test Suite ==========")
    val privilegeUrl = sys.env.get("CATALOG_PRIVILEGE_URL")
      .filter(_.nonEmpty)
      .getOrElse("http://localhost:10086/api/v1/catalog/privileges")
    val privilegeToken = sys.env.getOrElse("CATALOG_PRIVILEGE_ACCESS_TOKEN", "")
    val privilegeClient = new CatalogPrivilegeClient(privilegeUrl, privilegeToken)
    val chConfig = ClickHouseConfig("/application.yml")
    metadataClient = new ClickHouseMetadataClient(chConfig)
    service = new PrivilegeCatalogService(privilegeClient, metadataClient)
  }

  override def afterAll(): Unit = {
    metadataClient.close()
    println("========== PrivilegeCatalogService Test Suite Completed ==========")
  }

  test("privilegeFetchSchemas - 获取当前身份可访问的数据库", Tag("integration")) {
    val json = service.privilegeFetchSchemas()
    println(json)
    assert(json.contains("\"schemas\""), "Response should contain 'schemas'")
    assert(!json.contains("\"error\":"), "Expected a successful privilege response")
  }

  test("privilegeFetchTables - table_name 存注释, table_name_en 存英文表名（鉴权用）", Tag("integration")) {
    val dbName = "test_db"
    val json = service.privilegeFetchTables(dbName)
    println(json)
    assert(json.contains("\"tables\""), "Response should contain 'tables' key")
    assert(!json.contains("\"error\":"), "Expected a successful privilege response")
    assert(json.contains("\"table_name\""), "Response should contain 'table_name' field")
    assert(json.contains("\"table_name_en\""), "Response should contain 'table_name_en' field")
  }

  test("privilegeFetchTables - 无权限数据库返回空 tables", Tag("integration")) {
    val json = service.privilegeFetchTables("___no_access_db___")
    println(json)
    assert(json.contains("\"tables\":[]"), "Response should contain an empty table list")
  }

  test("privilegeFetchColumns - 返回 fetchColumnDetails 丰富字段", Tag("integration")) {
    val dbName = "test_db"
    val tableNameEn = "cohort_assets"
    val json = service.privilegeFetchColumns(dbName, tableNameEn)
    println(json)
    assert(json.contains("\"columns\""), "Response should contain 'columns' key")
    assert(!json.contains("\"error\":"), "Expected a successful privilege response")
    assert(json.contains("\"type\""), "Response should contain 'type' field (from fetchColumnDetails)")
    assert(json.contains("\"isPrimaryKey\""), "Response should contain 'isPrimaryKey' field")
    assert(json.contains("\"indexTags\""), "Response should contain 'indexTags' field")
    assert(json.contains("\"defaultValue\""), "Response should contain 'defaultValue' field")
  }

  test("privilegeFetchColumns - 无权限表返回空 columns 和 error", Tag("integration")) {
    val json = service.privilegeFetchColumns("test_db", "___no_access_table___")
    println(json)
    assert(json.contains("\"error\""), "Response should contain 'error' for unauthorized access")
  }

  test("clearCache - 清除缓存后重新加载", Tag("integration")) {
    service.clearCache()
    val json = service.privilegeFetchSchemas()
    println(json)
    assert(json.contains("\"schemas\""), "Should still work after cache clear")
    assert(!json.contains("\"error\":"), "Expected a successful privilege response after cache clear")
  }
}
