package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.connector.{ConnectionPools, Engine, EngineCapabilities}
import com.portofino.unifiedquery.utils.SQLIdentifier
import org.slf4j.LoggerFactory

import java.sql.{Connection, PreparedStatement}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/**
 * Insert operations (DML) for database engines.
 * Provides batch insert capabilities for various data types.
 *
 */
object InsertOperations {

  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * ClickHouse does not support standard JDBC transactions.
   * Disabling auto-commit and calling commit()/rollback() only produces warnings and has no effect.
   */
  private def supportsTransactions(engine: Engine): Boolean =
    EngineCapabilities.forEngine(engine).supportsTransactions

  private def requireBatchInsert(engine: Engine): Unit =
    if (!EngineCapabilities.forEngine(engine).canBatchInsert) {
      throw new UnsupportedOperationException(
        s"Engine '${engine.name}' does not support batch insert")
    }
  /**
   * 异步批量插入多列数据（支持大数据量，流式处理 + 多线程并行）
   *
   * @param connectionPools Connection pool manager
   * @param engine          数据库引擎
   * @param database        数据库名
   * @param tableName       表名
   * @param columns         列名列表
   * @param data            数据迭代器（流式读取，不占大量内存）
   * @param batchSize       每个批次的大小，默认 1000
   * @param parallelism     并行度（线程数），默认 4
   * @param ec              执行上下文
   * @return 插入成功的记录数
   */
  def insertBatch(
                   connectionPools: ConnectionPools,
                   engine: Engine,
                   database: String,
                   tableName: String,
                   columns: Seq[String],
                   data: Iterator[Seq[Any]],
                   batchSize: Int = 1000,
                   parallelism: Int = 4
                 )(implicit ec: ExecutionContext): Future[Long] = {
    val safeDatabase = SQLIdentifier.validateIdentifier(database, "database")
    val safeTable = SQLIdentifier.validateIdentifier(tableName, "table")
    val safeColumns = columns.map(c => SQLIdentifier.validateIdentifier(c, "column"))
    require(batchSize > 0, "batchSize must be positive")
    require(parallelism > 0, "parallelism must be positive")
    require(safeColumns.nonEmpty, "columns must not be empty")
    requireBatchInsert(engine)
    val dialect = DatabaseDialects.forEngine(engine)

    logger.info(s"Starting batch insert into '$safeDatabase.$safeTable' on ${engine.name}. " +
      s"Columns: ${safeColumns.mkString(", ")}, Batch size: $batchSize, Parallelism: $parallelism")

    val startTime = System.currentTimeMillis()
    val iteratorLock = new Object

    // 批量读取以减少 synchronized 竞争
    def nextBatch(): Seq[Seq[Any]] = iteratorLock.synchronized {
      val buffer = scala.collection.mutable.ArrayBuffer.empty[Seq[Any]]
      var i = 0
      while (i < batchSize && data.hasNext) {
        buffer += data.next()
        i += 1
      }
      buffer.toSeq
    }

    val placeholders = safeColumns.map(_ => "?").mkString(", ")
    val target = dialect.qualifiedName(safeDatabase, safeTable)
    val quotedColumns = safeColumns.map(dialect.quoteIdentifier)
    val insertSql = s"INSERT INTO $target (${quotedColumns.mkString(", ")}) VALUES ($placeholders)"
    logger.debug(s"Insert SQL: $insertSql")

    // 创建多个并行任务
    val tasks = (0 until parallelism).map { threadId =>
      Future {
        var conn: Connection = null
        var pstmt: PreparedStatement = null
        var threadInserted = 0L
        var batchCount = 0

        try {
          conn = connectionPools.getOrCreateDataSource(engine).getConnection
          val transactional = supportsTransactions(engine)
          if (transactional) {
            conn.setAutoCommit(false)
            logger.debug(s"Thread-$threadId: Connection obtained, auto-commit disabled")
          } else {
            logger.debug(s"Thread-$threadId: Connection obtained (non-transactional engine: ${engine.name})")
          }

          pstmt = conn.prepareStatement(insertSql)

          var continueProcessing = true

          while (continueProcessing) {
            val batch = nextBatch()
            if (batch.isEmpty) {
              continueProcessing = false
            } else {
              batch.foreach { row =>
                row.zipWithIndex.foreach { case (value, colIndex) =>
                  pstmt.setObject(colIndex + 1, value)
                }
                pstmt.addBatch()
              }

              val batchStartTime = System.currentTimeMillis()
              // rewriteBatchedStatements=true 时 MySQL Connector/J 将批合并为
              // multi-value INSERT，executeBatch 返回 SUCCESS_NO_INFO(-2) 数组，
              // 返回值不可计数，实际行数以批大小为准
              pstmt.executeBatch()
              val inserted = batch.size
              threadInserted += inserted
              batchCount += 1
              pstmt.clearBatch()
              if (transactional) conn.commit()

              val batchDuration = System.currentTimeMillis() - batchStartTime
              logger.debug(s"Thread-$threadId: Batch $batchCount completed, inserted $inserted rows in ${batchDuration}ms")
            }
          }

          val threadDuration = System.currentTimeMillis() - startTime
          logger.info(s"Thread-$threadId completed: inserted $threadInserted rows in ${threadDuration}ms, batches: $batchCount")
          threadInserted

        } catch {
          case NonFatal(e) =>
            logger.error(s"Thread-$threadId: Insert failed after inserting $threadInserted rows", e)
            try {
              if (conn != null && supportsTransactions(engine) && !conn.getAutoCommit) {
                conn.rollback()
                logger.warn(s"Thread-$threadId: Transaction rolled back")
              }
            } catch {
              case NonFatal(rollbackEx) =>
                logger.error(s"Thread-$threadId: Failed to rollback transaction", rollbackEx)
            }
            throw e
        } finally {
          EngineHelper.closeQuietly(pstmt)
          EngineHelper.closeQuietly(conn)
        }
      }
    }

    // 等待所有任务完成并汇总结果
    Future.sequence(tasks).map { results =>
      val totalInserted = results.sum
      val duration = System.currentTimeMillis() - startTime
      val throughput = if (duration > 0) (totalInserted * 1000.0 / duration).toLong else 0L

      logger.info(s"Batch insert completed into '$safeDatabase.$safeTable' on ${engine.name}. " +
        s"Total inserted: $totalInserted, Duration: ${duration}ms, Throughput: $throughput rows/sec")

      totalInserted
    }.recoverWith {
      case NonFatal(e) =>
        val duration = System.currentTimeMillis() - startTime
        logger.error(s"Batch insert failed into '$safeDatabase.$safeTable' on ${engine.name} after ${duration}ms", e)
        Future.failed(e)
    }
  }

  /**
   * 异步批量插入RoaringBitmap中的整型ID
   * 针对大数据量（如10亿整型）场景优化，使用流式处理和多线程并行插入
   *
   * @param connectionPools Connection pool manager
   * @param engine          数据库引擎
   * @param tableName       表名
   * @param bitmap          RoaringBitmap对象
   * @param batchSize       每个批次的大小，默认1000
   * @param parallelism     并行度（线程数），默认4
   * @param ec              执行上下文
   * @return 插入成功的记录数
   */
  def insertRoaringBitmapAsync(
                                connectionPools: ConnectionPools,
                                engine: Engine,
                                tableName: String,
                                bitmap: org.roaringbitmap.RoaringBitmap,
                                batchSize: Int = 1000,
                                parallelism: Int = 4
                              )(implicit ec: ExecutionContext): Future[Long] = {
    val safeTableName = SQLIdentifier.validateQualifiedName(tableName, "table")
    require(batchSize > 0, "batchSize must be positive")
    require(parallelism > 0, "parallelism must be positive")
    requireBatchInsert(engine)
    val dialect = DatabaseDialects.forEngine(engine)
    val quotedTableName = dialect.qualifiedName(safeTableName)
    val idColumn = dialect.quoteIdentifier("id")
    val cardinality = bitmap.getLongCardinality
    logger.info(s"Starting RoaringBitmap insert into '$safeTableName' on ${engine.name}. " +
      s"Cardinality: $cardinality, Batch size: $batchSize, Parallelism: $parallelism")

    if (cardinality == 0) {
      logger.warn("RoaringBitmap is empty, skipping insert")
      return Future.successful(0L)
    }

    val startTime = System.currentTimeMillis()

    // 计算每个线程处理的数据量
    val chunkSize = Math.max(batchSize, Math.ceil(cardinality.toDouble / parallelism).toInt)
    logger.debug(s"Chunk size per thread: $chunkSize")

    // 将 bitmap 转换为迭代器（流式处理，不占用大量内存）
    val iterator = bitmap.iterator()
    val iteratorLock = new Object

    // 批量读取以减少 synchronized 竞争
    def nextBatch(): Array[Int] = iteratorLock.synchronized {
      if (!iterator.hasNext) return Array.emptyIntArray
      val buffer = scala.collection.mutable.ArrayBuffer.empty[Int]
      var i = 0
      while (i < batchSize && iterator.hasNext) {
        buffer += iterator.next()
        i += 1
      }
      buffer.toArray
    }

    // 创建多个并行任务
    val tasks = (0 until parallelism).map { threadId =>
      Future {
        var conn: Connection = null
        var pstmt: PreparedStatement = null
        var threadInserted = 0L
        var batchCount = 0

        try {
          conn = connectionPools.getOrCreateDataSource(engine).getConnection
          val transactional = supportsTransactions(engine)
          if (transactional) {
            conn.setAutoCommit(false)
            logger.debug(s"Thread-$threadId: Connection obtained, auto-commit disabled")
          } else {
            logger.debug(s"Thread-$threadId: Connection obtained (non-transactional engine: ${engine.name})")
          }

          val insertSql = s"INSERT INTO $quotedTableName ($idColumn) VALUES (?)"
          pstmt = conn.prepareStatement(insertSql)

          var processedInThread = 0

          while (processedInThread < chunkSize) {
            val batch = nextBatch()
            if (batch.isEmpty) {
              processedInThread = chunkSize
            } else {
              batch.foreach { id =>
                pstmt.setInt(1, id)
                pstmt.addBatch()
              }
              processedInThread += batch.length

              val batchStartTime = System.currentTimeMillis()
              // rewriteBatchedStatements=true 时 MySQL Connector/J 将批合并为
              // multi-value INSERT，executeBatch 返回 SUCCESS_NO_INFO(-2) 数组，
              // 返回值不可计数，实际行数以批大小为准
              pstmt.executeBatch()
              val inserted = batch.length
              threadInserted += inserted
              batchCount += 1
              pstmt.clearBatch()
              if (transactional) conn.commit()

              val batchDuration = System.currentTimeMillis() - batchStartTime
              logger.debug(s"Thread-$threadId: Batch $batchCount completed, inserted $inserted rows in ${batchDuration}ms")
            }
          }

          val threadDuration = System.currentTimeMillis() - startTime
          logger.info(s"Thread-$threadId completed: inserted $threadInserted rows in ${threadDuration}ms, batches: $batchCount")
          threadInserted

        } catch {
          case NonFatal(e) =>
            logger.error(s"Thread-$threadId: Insert failed after inserting $threadInserted rows", e)
            try {
              if (conn != null && supportsTransactions(engine) && !conn.getAutoCommit) {
                conn.rollback()
                logger.warn(s"Thread-$threadId: Transaction rolled back")
              }
            } catch {
              case NonFatal(rollbackEx) =>
                logger.error(s"Thread-$threadId: Failed to rollback transaction", rollbackEx)
            }
            throw e
        } finally {
          EngineHelper.closeQuietly(pstmt)
          EngineHelper.closeQuietly(conn)
        }
      }
    }

    // 等待所有任务完成并汇总结果
    Future.sequence(tasks).map { results =>
      val totalInserted = results.sum
      val duration = System.currentTimeMillis() - startTime
      val throughput = if (duration > 0) (totalInserted * 1000.0 / duration).toLong else 0L

      logger.info(s"RoaringBitmap insert completed into '$safeTableName' on ${engine.name}. " +
        s"Total inserted: $totalInserted/$cardinality, Duration: ${duration}ms, Throughput: $throughput rows/sec")

      totalInserted
    }.recoverWith {
      case NonFatal(e) =>
        val duration = System.currentTimeMillis() - startTime
        logger.error(s"RoaringBitmap insert failed into '$safeTableName' on ${engine.name} after ${duration}ms", e)
        Future.failed(e)
    }
  }

  /**
   * 异步批量插入整型ID数组
   *
   * @param connectionPools Connection pool manager
   * @param engine          数据库引擎
   * @param tableName       表名
   * @param ids             整型ID数组
   * @param batchSize       批量大小，默认1000
   * @param ec              执行上下文
   * @return 插入成功的记录数
   */
  def insertIdsAsync(
                      connectionPools: ConnectionPools,
                      engine: Engine,
                      tableName: String,
                      ids: Seq[Int],
                      batchSize: Int = 1000
                    )(implicit ec: ExecutionContext): Future[Long] = {
    val safeTableName = SQLIdentifier.validateQualifiedName(tableName, "table")
    require(batchSize > 0, "batchSize must be positive")
    requireBatchInsert(engine)
    val dialect = DatabaseDialects.forEngine(engine)
    val quotedTableName = dialect.qualifiedName(safeTableName)
    val idColumn = dialect.quoteIdentifier("id")
    Future {
      val totalRecords = ids.length
      logger.info(s"Starting batch insert into '$safeTableName' on ${engine.name}. Total records: $totalRecords, Batch size: $batchSize")
      val startTime = System.currentTimeMillis()

      var conn: Connection = null
      var pstmt: PreparedStatement = null
      var totalInserted = 0L
      var batchCount = 0

      try {
        conn = connectionPools.getOrCreateDataSource(engine).getConnection
        val transactional = supportsTransactions(engine)
        if (transactional) {
          conn.setAutoCommit(false) // 关闭自动提交，提高批量插入性能
          logger.debug("Auto-commit disabled for batch insert")
        } else {
          logger.debug(s"Non-transactional engine: ${engine.name}, skipping transaction management")
        }

        val insertSql = s"INSERT INTO $quotedTableName ($idColumn) VALUES (?)"
        pstmt = conn.prepareStatement(insertSql)

        // 批量插入处理，使用 zipWithIndex 避免 O(n²) 复杂度
        ids.zipWithIndex.foreach { case (id, index) =>
          pstmt.setInt(1, id)
          pstmt.addBatch()

          // 达到批量大小或最后一条记录时执行批处理
          if ((index + 1) % batchSize == 0 || index == ids.length - 1) {
            val batchStartTime = System.currentTimeMillis()
            // rewriteBatchedStatements=true 时 MySQL Connector/J 将批合并为
            // multi-value INSERT，executeBatch 返回 SUCCESS_NO_INFO(-2) 数组，
            // 返回值不可计数，实际行数以批大小为准
            pstmt.executeBatch()
            val inserted = if ((index + 1) % batchSize == 0) batchSize else ids.length % batchSize
            totalInserted += inserted
            batchCount += 1
            pstmt.clearBatch()
            if (transactional) conn.commit()

            val batchDuration = System.currentTimeMillis() - batchStartTime
            val progress = (index + 1) * 100.0 / totalRecords
            logger.debug(f"Batch $batchCount completed: inserted $inserted rows in ${batchDuration}ms. Progress: $progress%.1f%% ($index/$totalRecords)")
          }
        }

        val duration = System.currentTimeMillis() - startTime
        val throughput = if (duration > 0) (totalInserted * 1000.0 / duration).toLong else 0L
        logger.info(s"Successfully inserted $totalInserted records into '$safeTableName' on ${engine.name}. " +
          s"Duration: ${duration}ms, Throughput: $throughput rows/sec, Batches: $batchCount")
        totalInserted
      } catch {
        case NonFatal(e) =>
          val duration = System.currentTimeMillis() - startTime
          logger.error(s"Batch insert failed into '$safeTableName' on ${engine.name} after ${duration}ms. " +
            s"Inserted: $totalInserted/$totalRecords, Batches completed: $batchCount", e)
          // Attempt rollback
          try {
            if (conn != null && supportsTransactions(engine) && !conn.getAutoCommit) {
              conn.rollback()
              logger.warn("Transaction rolled back due to error")
            }
          } catch {
            case NonFatal(rollbackEx) =>
              logger.error("Failed to rollback transaction", rollbackEx)
          }
          throw e
      } finally {
        EngineHelper.closeQuietly(pstmt)
        EngineHelper.closeQuietly(conn)
      }
    }
  }


}
