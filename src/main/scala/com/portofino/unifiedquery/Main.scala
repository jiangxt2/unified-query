package com.portofino.unifiedquery

import com.portofino.unifiedquery.config.{CatalogPrivilegeConfig, ClickHouseConfig, Column, GravitinoConfig}
import com.portofino.unifiedquery.connector.{CatalogPrivilegeClient, ClickHouseEngine, ClickHouseMetadataClient, GravitinoClient}
import com.portofino.unifiedquery.service.PrivilegeCatalogService
import com.portofino.unifiedquery.utils.{EngineUtils, EngineUtilsJava}

import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._
import scala.concurrent.ExecutionContext.Implicits.global

object Main extends App {

  // 1. 测试配置读取
  def testConfig(): ClickHouseConfig = {

    val config = ClickHouseConfig("/application.yml")

    println(s"ClickHouse 配置:")
    println(s"  host: ${config.host}")
    println(s"  port: ${config.port}")


    println("\n[1] 配置读取测试 PASSED!")
    println()

    EngineUtils.register(ClickHouseEngine, config)
    config
  }

  // 2. 测试查询操作
  def testQueryOperations(): Unit = {
    println("=" * 60)
    println("[2] 测试查询操作")
    println("=" * 60)

    try {
      // 2.1 查询全部
      println("[2.1] queryAsync - SELECT count(*)")
      val countResult = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, "SELECT count(*) as count_num FROM example_db.test_table"),
        10.seconds
      )
      println(s"  结果: $countResult")

      // 2.2 查询单条
      println("\n[2.2] queryFirst - SELECT * LIMIT 1")
      val firstResult = Await.result(
        EngineUtils.queryFirst(ClickHouseEngine, "SELECT * FROM example_db.test_table"),
        10.seconds
      )
      println(s"  结果: $firstResult")

      // 2.3 分页查询
      println("\n[2.3] queryPage - LIMIT 5 OFFSET 0")
      val pageResult = Await.result(
        EngineUtils.queryPage(ClickHouseEngine, "SELECT * FROM example_db.test_table", offset = 0, limit = 5),
        10.seconds
      )
      println(s"  结果: $pageResult")

      // 2.4 执行计划
      println("\n[2.4] explainQueryAsync")
      val plan = Await.result(
        EngineUtils.explainQueryAsync(ClickHouseEngine, "SELECT * FROM example_db.test_table"),
        10.seconds
      )
      println(s"  执行计划: ${plan}")

      println("\n[2] 查询操作测试 PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[2] 查询操作测试 FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 3. 测试表操作
  def testTableOperations(): Unit = {
    println("\n" + "=" * 60)
    println("[3] 测试表操作")
    println("=" * 60)

    try {
      // 3.1 检查表是否存在
      println("[3.1] tableExistsAsync - 检查表是否存在")
      val exists = Await.result(
        EngineUtils.tableExistsAsync(ClickHouseEngine, "example_db", "test_scala_table"),
        10.seconds
      )
      println(s"  example_db.test_scala_table 存在: $exists")

      // 3.2 创建表
      println("\n[3.2] createTableAsync - 创建自定义字段表")
      val columns = Seq(
        Column("id", "UInt32", "用户ID"),
        Column("name", "String", "用户名"),
        Column("age", "UInt32", "年龄"),
        Column("city", "String", "城市")
      )
      val (db, table) = Await.result(
        EngineUtils.createTableAsync(ClickHouseEngine, "example_db", "test_scala_table", columns),
        10.seconds
      )
      println(s"  表已创建: $db.$table")

      // 3.3 查看表结构
      println("\n[3.3] describeTableAsync - 查看表结构")
      val schema = Await.result(
        EngineUtils.describeTableAsync(ClickHouseEngine, "example_db", "test_scala_table"),
        10.seconds
      )
      println(s"  表结构: $schema")
      println("\n[3] 表操作测试 PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[3] 表操作测试 FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 4. 测试插入操作
  def testInsertOperations(): Unit = {
    println("\n" + "=" * 60)
    println("[4] 测试插入操作")
    println("=" * 60)

    try {
      // 4.1 单线程插入
      println("[4.1] insertBatchAsync - 单线程批量插入")
      val columns = Seq("id", "name", "age", "city")
      val data = (1 to 200).map { i =>
        Seq(i, s"user_$i", 20 + (i % 50), s"city_${i % 10}")
      }.iterator

      val inserted1 = Await.result(
        EngineUtils.insertBatchAsync(
          ClickHouseEngine, "example_db", "test_scala_table", columns, data,
          batchSize = 50, parallelism = 1
        ),
        60.seconds
      )
      println(s"  单线程插入 $inserted1 条数据")

      // 4.2 多线程插入
      println("\n[4.2] insertBatchAsync - 多线程批量插入")
      val dataParallel = (2000 to 4000).map { i =>
        Seq(i, s"user_$i", 20 + (i % 50), s"city_${i % 10}")
      }.iterator

      val inserted2 = Await.result(
        EngineUtils.insertBatchAsync(
          ClickHouseEngine, "example_db", "test_scala_table", columns, dataParallel,
          batchSize = 200, parallelism = 4),
        60.seconds
      )
      println(s"  多线程插入 $inserted2 条数据")

      // 4.3 查询验证
      println("\n[4.3] 查询验证 - SELECT count(*)")
      val countResult = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, "SELECT count(*) as cnt FROM example_db.test_scala_table"),
        10.seconds
      )
      println(s"  总行数: $countResult")

      // 4.4 查询样本数据
      println("\n[4.4] 查询样本数据 - SELECT * LIMIT 5")
      val sampleData = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, "SELECT * FROM example_db.test_scala_table LIMIT 5"),
        10.seconds
      )
      sampleData.foreach(row => println(s"  $row"))

      // 3.4 删除表
      println("\n[4.5] dropTableAsync - 删除表")
      val results = Await.result(
        EngineUtils.dropTableAsync(ClickHouseEngine, "example_db", "test_scala_table"),
        10.seconds
      )
      println(s"  表已删除: $results")

      println("\n[4] 插入操作测试 PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[4] 插入操作测试 FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 5. 测试元数据查询（直连 ClickHouse）
  def testMetadataClient(): Unit = {
    println("\n" + "=" * 60)
    println("[5] 测试 ClickHouseMetadataClient")
    println("=" * 60)
    val config = ClickHouseConfig("/application.yml")
    val client = new ClickHouseMetadataClient(config)
    try {

      // 5.1 获取所有 schema
      println("[5.1] fetchSchemas - 获取所有 schema")
      val schemasJson = client.fetchSchemas()
      println(s"  $schemasJson")

      // 5.2 获取 tables
      println("\n[5.2] fetchTables - 获取 tables")
      val tablesJson = client.fetchTables("example_db")
      println(s"  $tablesJson")
      println("\n[5.2.1] fetchTables - 获取 tables")
      val tablesJson2 = client.fetchTables()
      println(s"  $tablesJson2")

      // 5.3 获取 columns
      println("\n[5.3] fetchColumns - 获取 columns")
      val columnsJson = client.fetchColumns("example_db", "test_table")
      println(s"  $columnsJson")

      // 5.3.1 获取 columns 详细信息（含主键、排序键等）
      println("\n[5.3.1] fetchColumnDetails - 获取 columns 详细信息")
      val detailsJson = client.fetchColumnDetails("example_db", "test_table")
      println(s"  $detailsJson")

//      // 5.4 获取全量元数据
      println("\n[5.4] fetchAllMetadata - 获取全量元数据")
      val allJson = client.fetchAllMetadata()
      println(s"  $allJson")

      println("\n[5] ClickHouseMetadataClient 测试 PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[5] ClickHouseMetadataClient 测试 FAILED: ${e.getMessage}")
        e.printStackTrace()
    } finally {
        client.close()
    }
  }


  // 加载 GravitinoConfig，支持 JVM 系统属性覆盖 application.yml 默认值。
  // 6. 测试 Gravitino 元数据查询
  def testGravitinoClient(): Unit = {
    println("\n" + "=" * 60)
    println("[6] 测试 GravitinoClient")
    println("=" * 60)

    try {
      val config = GravitinoConfig("/application.yml")
      val client = new GravitinoClient(config)

      // 也可以直接传参
      // val client = new GravitinoClient("http://127.0.0.1:8090", "metalake_demo", Some("admin"), Some("DEMO_123456"))

      // 6.1 获取 catalogs
      println("[6.1] fetchCatalogs - 获取所有 catalogs")
      val catalogsJson = client.fetchCatalogs()
      println(s"  $catalogsJson")

      // 6.2 获取 schemas
      println("\n[6.2] fetchSchemas - 获取 schemas")
      val schemasJson = client.fetchSchemas("clickhouse")
      println(s"  $schemasJson")

      // 6.3 获取 tables
      println("\n[6.3] fetchTables - 获取 tables")
      val tablesJson = client.fetchTables("clickhouse", "example_db")
      println(s"  $tablesJson")

      // 6.4 获取 columns
      println("\n[6.4] fetchColumns - 获取 columns")
      val columnsJson = client.fetchColumns("clickhouse", "example_db", "test_table")
      println(s"  $columnsJson")

      // 6.5 获取全量元数据
      println("\n[6.5] fetchAllMetadata - 获取全量元数据")
      val allJson = client.fetchAllMetadata()
      println(s"  ${allJson}")

      println("\n[6] GravitinoClient 测试 PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[6] GravitinoClient 测试 FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 7. 测试 CatalogService 权限查询
  def testCatalogService(): Unit = {
    println("\n" + "=" * 60)
    println("[7] 测试 CatalogService")
    println("=" * 60)

    try {
      val privilegeConfig = CatalogPrivilegeConfig("/application.yml")
      val privilegeClient = new CatalogPrivilegeClient(privilegeConfig)

      val chConfig = ClickHouseConfig("/application.yml")
      val metadataClient = new ClickHouseMetadataClient(chConfig)

      val catalogService = new PrivilegeCatalogService(privilegeClient, metadataClient)

      println("[7.1] listDatabases - 获取当前身份可访问的数据库")
      val databasesJson = catalogService.privilegeFetchSchemas()
      println(s"  $databasesJson")

      println(s"\n[7.2] listTables - 获取 example_catalog 库下的表")
      val tablesJson = catalogService.privilegeFetchTables("test_db")
      println(s"  $tablesJson")

      println(s"\n[7.3] describeTable - 查询表字段")
      val columnsJson = catalogService.privilegeFetchColumns("test_db", "cohort_assets")
      println(s"  $columnsJson")

      println("\n[7] CatalogService 测试 PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[7] CatalogService 测试 FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 8. 测试 EngineUtilsJava（Java 友好封装）
  def testEngineUtilsJava(): Unit = {
    println("\n" + "=" * 60)
    println("[8] 测试 EngineUtilsJava")
    println("=" * 60)

    try {
      println("[8.1] query - 无参数查询")
      val t0 = System.currentTimeMillis()
      val json = EngineUtilsJava.query(ClickHouseEngine, "SELECT 1 AS num")
      println(s"[${System.currentTimeMillis() - t0}ms] $json")

      println("\n[8.2] query - 带参数查询")
      val json2 = EngineUtilsJava.query(ClickHouseEngine, "SELECT ? AS a, ? AS b", Array[Any](42, "hello"))
      println(json2)

      println("\n[8.3] execute - 建临时表并删除")
      EngineUtilsJava.execute(ClickHouseEngine, "DROP TABLE IF EXISTS example_db.engine_utils_java_test")
      val affected = EngineUtilsJava.execute(ClickHouseEngine,
        "CREATE TABLE IF NOT EXISTS example_db.engine_utils_java_test (id UInt32) ENGINE = MergeTree() ORDER BY id")
      println(s"CREATE TABLE affected: $affected")

      println("\n[8.4] insert - 批量插入 10000 行")
      val data = (0 until 10000).map(i => Array[Any](i + 1)).toArray
      val t1 = System.currentTimeMillis()
      val count = EngineUtilsJava.insert(ClickHouseEngine, "example_db", "engine_utils_java_test",
        Array("id"), data, 2000, 4)
      println(s"[${System.currentTimeMillis() - t1}ms] Inserted: $count")

      println("\n[8.5] query - 验证插入结果")
      val verify = EngineUtilsJava.query(ClickHouseEngine, "SELECT * FROM example_db.engine_utils_java_test limit 5")
      println(verify)

      EngineUtilsJava.execute(ClickHouseEngine, "DROP TABLE IF EXISTS example_db.engine_utils_java_test")

      println("\n[8] EngineUtilsJava 测试 PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[8] EngineUtilsJava 测试 FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 主函数
  println("=" * 60)
  println("unified-query Scala 版本功能测试")
  println("=" * 60)
  println()

  val config = testConfig()
//  testQueryOperations()
//  testTableOperations()
//  testInsertOperations()
  testMetadataClient()
  testGravitinoClient()
  testCatalogService()
//  testEngineUtilsJava()

  println()
  println("=" * 60)
  println("所有测试完成！")
  println("=" * 60)
}
