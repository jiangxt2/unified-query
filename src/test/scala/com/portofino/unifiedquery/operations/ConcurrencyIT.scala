package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.{BaseIT, UQContainers}
import com.portofino.unifiedquery.config.{ClickHouseConfig, Column}
import com.portofino.unifiedquery.connector.{ClickHouseEngine, ConnectionPools, DorisEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag
import org.slf4j.LoggerFactory

import java.util.concurrent.Executors
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.control.NonFatal

/**
 * 多并发场景集成测试
 *
 * 覆盖：
 * - 50 并发混合操作（查询/DDL 在两个引擎上同时执行）
 * - 并行批量插入（parallelism=8，验证数据完整性）
 * - 并发建表（同一表名多线程创建）
 * - 连接池并发注册/获取/关闭竞争
 */
class ConcurrencyIT extends BaseIT {

  private val logger = LoggerFactory.getLogger(getClass)

  // 内层查询/DDL 使用全局 EC
  private implicit val queryEc: ExecutionContext = ExecutionContext.global

  // 外层并发任务使用独立线程池，避免 50 个阻塞任务占满全局 EC 导致内层 Future 无法调度
  private val taskEc: ExecutionContext = ExecutionContext.fromExecutor(
    Executors.newFixedThreadPool(64))

  test("并发查询：50 并发混合操作跨双引擎", Tag("integration")) {
    val tableName = s"it_conc_query_${System.currentTimeMillis()}"
    try {
      // 准备数据
      val ids = 1 to 100
      Await.result(EngineUtils.insertIdsAsync(DorisEngine, "test", tableName, ids), 60.seconds)
      Await.result(EngineUtils.insertIdsAsync(ClickHouseEngine, "default", tableName, ids), 60.seconds)

      val tasks = (1 to 50).map { i =>
        Future {
          val engine = if (i % 2 == 0) DorisEngine else ClickHouseEngine
          val db = if (engine == DorisEngine) "test" else "default"
          i % 5 match {
            case 0 => // 全量查询
              val rows = Await.result(
                EngineUtils.queryAsync(engine, s"SELECT COUNT(*) AS cnt FROM $db.$tableName"), 30.seconds)
              assert(rows.head("cnt").toString.toInt == 100, s"task $i: 应查得 100 行")
            case 1 => // 分页查询
              val rows = Await.result(
                EngineUtils.queryPage(engine, s"SELECT * FROM $db.$tableName ORDER BY id", 0, 10), 30.seconds)
              assert(rows.size == 10, s"task $i: 分页应返回 10 行")
            case 2 => // 首行查询
              val first = Await.result(
                EngineUtils.queryFirst(engine, s"SELECT * FROM $db.$tableName ORDER BY id"), 30.seconds)
              assert(first.isDefined && first.get("id").toString == "1", s"task $i: 首行 id 应为 1")
            case 3 => // 表存在检查
              val exists = Await.result(
                EngineUtils.tableExistsAsync(engine, db, tableName), 30.seconds)
              assert(exists, s"task $i: 表应存在")
            case 4 => // 表结构描述
              val cols = Await.result(
                EngineUtils.describeTableAsync(engine, db, tableName), 30.seconds)
              assert(cols.nonEmpty, s"task $i: 表应有列")
          }
        }(taskEc)
      }

      Await.result(Future.sequence(tasks.toList), 60.seconds)
    } finally {
      dropQuietly(EngineUtils.dropTableAsync(DorisEngine, "test", tableName))
      dropQuietly(EngineUtils.dropTableAsync(ClickHouseEngine, "default", tableName))
    }
  }

  test("并行插入：parallelism=8 插入 10000 行数据完整", Tag("integration")) {
    val tableName = s"it_conc_insert_${System.currentTimeMillis()}"
    try {
      val columns = Seq("id", "name", "age")
      // insertBatchAsync 不自动建表，需先显式建表
      Await.result(
        EngineUtils.createTableAsync(DorisEngine, "test", tableName,
          Seq(Column("id", "INT"), Column("name", "VARCHAR(50)"), Column("age", "INT"))),
        60.seconds
      )
      val data = (1 to 10000).map { i =>
        Seq[Any](i, s"user_$i", 20 + (i % 50))
      }.iterator

      val inserted = Await.result(
        EngineUtils.insertBatchAsync(
          DorisEngine, "test", tableName, columns, data,
          batchSize = 500, parallelism = 8
        ),
        120.seconds
      )
      assert(inserted == 10000, s"应插入 10000 行, 实际 $inserted")

      val count = Await.result(
        EngineUtils.queryAsync(DorisEngine, s"SELECT COUNT(*) AS cnt FROM test.$tableName"), 60.seconds)
      assert(count.head("cnt").toString.toInt == 10000, s"COUNT 应为 10000, 实际 ${count.head("cnt")}")

      // 验证无重复：DISTINCT 计数应等于总数
      val distinct = Await.result(
        EngineUtils.queryAsync(DorisEngine, s"SELECT COUNT(DISTINCT id) AS cnt FROM test.$tableName"), 60.seconds)
      assert(distinct.head("cnt").toString.toInt == 10000, "并行插入不应产生重复 id")
    } finally {
      dropQuietly(EngineUtils.dropTableAsync(DorisEngine, "test", tableName))
    }
  }

  test("并发建表：20 并发 createTableAsync 同一表名", Tag("integration")) {
    val tableName = s"it_conc_create_${System.currentTimeMillis()}"
    try {
      val tasks = (1 to 20).map { _ =>
        EngineUtils.createTableAsync(DorisEngine, "test", tableName)(queryEc)
      }
      // Future.sequence 成功即所有任务无异常（createTableAsync 内部先查后建，
      // 并发下依赖 CREATE TABLE IF NOT EXISTS 幂等；个别实现可能报 already exists，
      // 以最终表存在为准，不要求每个任务都返回成功）
      Await.result(Future.sequence(tasks.toList), 120.seconds)

      val exists = Await.result(
        EngineUtils.tableExistsAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(exists, "并发建表后表应存在")
    } finally {
      dropQuietly(EngineUtils.dropTableAsync(DorisEngine, "test", tableName))
    }
  }

  test("连接池竞争：并发 register/getOrCreateDataSource/closePool 不崩溃", Tag("integration")) {
    val pools = new ConnectionPools()
    val uq = UQContainers.getInstance()
    val config = ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse"
    )

    // 先注册并验证池可真实获取连接
    pools.register(ClickHouseEngine, config)
    val probe = pools.getOrCreateDataSource(ClickHouseEngine).getConnection
    probe.close()

    val tasks = (1 to 40).map { i =>
      Future {
        i % 4 match {
          case 0 => pools.register(ClickHouseEngine, config) // 替换池
          case 1 => // 获取连接：closePool 并发移除 config 时获取被拒是生产预期
            try pools.getOrCreateDataSource(ClickHouseEngine).getConnection.close()
            catch {
              case _: IllegalStateException => () // config 被并发 closePool 移除
              case _: java.sql.SQLException => () // 连接获取恰逢池关闭
            }
          case 2 => pools.closePool(ClickHouseEngine)
          case 3 => pools.hasPool(ClickHouseEngine)
        }
      }(taskEc)
    }
    // 除 case 1 显式容忍外，任何未预期异常（状态损坏、死锁等）都会使测试失败
    Await.result(Future.sequence(tasks.toList), 60.seconds)

    // 最终验证：重新注册后池仍可用
    pools.register(ClickHouseEngine, config)
    val finalConn = pools.getOrCreateDataSource(ClickHouseEngine).getConnection
    finalConn.close()
    pools.closeAllPools()
  }

  /** finally 中清理表：失败只记日志，不掩盖测试主体结果 */
  private def dropQuietly(f: => Future[Unit]): Unit =
    try Await.result(f, 30.seconds)
    catch {
      case NonFatal(e) => logger.warn(s"Failed to drop table during cleanup: ${e.getMessage}")
    }
}
