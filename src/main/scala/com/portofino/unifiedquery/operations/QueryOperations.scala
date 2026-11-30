package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.connector.{ConnectionPools, DorisEngine, Engine, HiveEngine, MySQLEngine, PostgreSQLEngine}
import org.slf4j.LoggerFactory

import java.sql.{Connection, PreparedStatement, ResultSet, Statement}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/**
 * Query operations for database engines.
 * Provides various query execution methods including async, streaming, pagination, etc.
 *
 */
object QueryOperations {

  private val logger = LoggerFactory.getLogger(getClass)
  private val cleaner: java.lang.ref.Cleaner = java.lang.ref.Cleaner.create()

  private[operations] def validateFetchSize(engine: Engine, value: Int): Int = {
    require(value >= 0 || (Set[Engine](MySQLEngine, DorisEngine).contains(engine) && value == Integer.MIN_VALUE),
      s"fetchSize must be non-negative for ${engine.name}, except Integer.MIN_VALUE for MySQL-compatible streaming")
    value
  }

  private def effectiveFetchSize(
    connectionPools: ConnectionPools,
    engine: Engine,
    requestedFetchSize: Int
  ): Int = {
    val config = connectionPools.registeredConfig(engine)
    val value = if (requestedFetchSize != 0) requestedFetchSize
    else config.map(_.defaultFetchSize).getOrElse(0)
    validateFetchSize(engine, value)
  }

  private def configureStatement(
    connectionPools: ConnectionPools,
    engine: Engine,
    statement: Statement,
    fetchSize: Int
  ): Unit = {
    if (fetchSize != 0) statement.setFetchSize(fetchSize)
    val config = connectionPools.registeredConfig(engine)
    config.map(_.queryTimeoutSeconds).filter(_ > 0)
      .foreach(statement.setQueryTimeout)
  }

  private def prepareStreamingConnection(
    connection: Connection,
    engine: Engine,
    fetchSize: Int
  ): Boolean =
    if (engine == PostgreSQLEngine && fetchSize > 0 && connection.getAutoCommit) {
      connection.setAutoCommit(false)
      true
    } else false

  private def resetStreamingConnection(connection: Connection, resetAutoCommit: Boolean): Unit =
    if (connection != null && resetAutoCommit)
      try {
        connection.rollback()
        connection.setAutoCommit(true)
      } catch {
        case NonFatal(error) =>
          logger.warn("Failed to reset PostgreSQL streaming connection before return", error)
      }

  private final class IteratorState(
    @volatile var rs: ResultSet,
    @volatile var pstmt: PreparedStatement,
    @volatile var stmt: Statement,
    @volatile var conn: Connection,
    resetAutoCommit: Boolean
  ) extends Runnable {
    override def run(): Unit = close()

    def close(): Unit = {
      EngineHelper.closeQuietly(rs)
      EngineHelper.closeQuietly(pstmt)
      EngineHelper.closeQuietly(stmt)
      resetStreamingConnection(conn, resetAutoCommit)
      EngineHelper.closeQuietly(conn)
      rs = null
      pstmt = null
      stmt = null
      conn = null
    }
  }

  // ==================== Core Query Execution ====================

  /**
   * Core query execution method with parameterized query support.
   * This is the foundation for all query methods.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Engine to query
   * @param sql             SQL query string
   * @param params          Query parameters for PreparedStatement
   * @param fetchSize       Number of rows to fetch at a time. Zero uses the registered
   *                        engine default; if that is also zero, the JDBC driver default applies.
   * @param processor       Function to process the ResultSet
   * @tparam T Return type
   * @return Future containing the processed result
   */
  private def executeQuery[T](
                               connectionPools: ConnectionPools,
                               engine: Engine,
                               sql: String,
                               params: Seq[Any] = Seq.empty,
                               fetchSize: Int = 0
                             )(processor: (ResultSet, IndexedSeq[String]) => T)(implicit ec: ExecutionContext): Future[T] =
    Future {
      logger.info(s"Executing query on engine: ${engine.name}")
      logger.debug(s"executeQuery SQL: $sql")

      val startTime = System.currentTimeMillis()
      var conn: Connection = null
      var stmt: Statement = null
      var pstmt: PreparedStatement = null
      var rs: ResultSet = null
      var resetAutoCommit = false

      try {
        conn = connectionPools.getOrCreateDataSource(engine).getConnection
        logger.debug(s"Obtained connection for engine: ${engine.name}")
        val fetchSizeToUse = effectiveFetchSize(connectionPools, engine, fetchSize)
        resetAutoCommit = prepareStreamingConnection(conn, engine, fetchSizeToUse)

        // Use PreparedStatement if parameters provided, otherwise Statement
        if (params.nonEmpty) {
          pstmt = conn.prepareStatement(sql)
          configureStatement(connectionPools, engine, pstmt, fetchSizeToUse)
          EngineHelper.setParameters(pstmt, params)
          rs = pstmt.executeQuery()
        } else {
          stmt = conn.createStatement()
          configureStatement(connectionPools, engine, stmt, fetchSizeToUse)
          logger.debug(s"SQL is $sql")
          rs = stmt.executeQuery(sql)
        }

        val md = rs.getMetaData
        val columnCount = md.getColumnCount
        val columnNames = (1 to columnCount).map(md.getColumnLabel)
        logger.debug(s"Query returned $columnCount columns: ${columnNames.mkString(", ")}")

        val result = processor(rs, columnNames)

        val duration = System.currentTimeMillis() - startTime
        logger.info(s"Query completed on ${engine.name}. Duration: ${duration}ms")
        result
      } catch {
        case NonFatal(e) =>
          val duration = System.currentTimeMillis() - startTime
          logger.error(s"Query failed on ${engine.name} after ${duration}ms. SQL: $sql", e)
          throw e
      } finally {
        EngineHelper.closeQuietly(rs)
        EngineHelper.closeQuietly(pstmt)
        EngineHelper.closeQuietly(stmt)
        resetStreamingConnection(conn, resetAutoCommit)
        EngineHelper.closeQuietly(conn)
      }
    }

  // ==================== Public Query APIs ====================

  /**
   * Execute query and return all results as a List.
   * Suitable for small to medium result sets.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Engine to query
   * @param sql             SQL query string
   * @param params          Query parameters (optional)
   * @return Future containing list of rows as Map[String, Any]
   */
  def queryAsync(
                  connectionPools: ConnectionPools,
                  engine: Engine,
                  sql: String,
                  params: Seq[Any] = Seq.empty
                )(implicit ec: ExecutionContext): Future[List[Map[String, Any]]] =
    executeQuery(connectionPools, engine, sql, params) { (rs, columnNames) =>
      val buffer = scala.collection.mutable.ListBuffer.empty[Map[String, Any]]
      var rowCount = 0
      while (rs.next()) {
        buffer += EngineHelper.extractRow(rs, columnNames)
        rowCount += 1
        if (rowCount % 10000 == 0)
          logger.debug(s"Processed $rowCount rows...")
      }
      logger.info(s"Loaded $rowCount rows into memory")
      buffer.toList
    }

  /**
   * Execute query and consume rows one by one without loading all into memory.
   * Suitable for large result sets or ETL operations.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Engine to query
   * @param sql             SQL query string
   * @param params          Query parameters (optional)
   * @param consumeRow      Function to process each row
   * @return Future[Unit] when processing completes
   */
  def queryConsumeAsync(
                         connectionPools: ConnectionPools,
                         engine: Engine,
                         sql: String,
                         params: Seq[Any] = Seq.empty
                       )(consumeRow: Map[String, Any] => Unit)(implicit ec: ExecutionContext): Future[Unit] =
    executeQuery(connectionPools, engine, sql, params) { (rs, columnNames) =>
      var rowCount = 0
      while (rs.next()) {
        try {
          consumeRow(EngineHelper.extractRow(rs, columnNames))
          rowCount += 1
          if (rowCount % 10000 == 0)
            logger.debug(s"Consumed $rowCount rows...")
        } catch {
          case NonFatal(e) =>
            logger.error(s"Error consuming row $rowCount", e)
            throw e
        }
      }
      logger.info(s"Consumed $rowCount rows")
    }

  /**
   * Execute query and return an Iterator for lazy evaluation.
   * More Scala-idiomatic than queryConsumeAsync.
   * WARNING: The connection remains open until the iterator is exhausted or closed.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Engine to query
   * @param sql             SQL query string
   * @param params          Query parameters (optional)
   * @param fetchSize       Number of rows to fetch at a time (default 1000)
   * @return Iterator of rows as Map[String, Any]
   */
  def queryIterator(
                     connectionPools: ConnectionPools,
                     engine: Engine,
                     sql: String,
                     params: Seq[Any] = Seq.empty,
                     fetchSize: Int = 1000
                   ): Iterator[Map[String, Any]] with AutoCloseable = {
    logger.info(s"Creating iterator for query on engine: ${engine.name}")
    logger.debug(s"SQL: $sql, FetchSize: $fetchSize")

    var conn: Connection = null
    var stmt: Statement = null
    var pstmt: PreparedStatement = null
    var rs: ResultSet = null
    var resetAutoCommit = false

    try {
      conn = connectionPools.getOrCreateDataSource(engine).getConnection
      val fetchSizeToUse = effectiveFetchSize(connectionPools, engine, fetchSize)
      resetAutoCommit = prepareStreamingConnection(conn, engine, fetchSizeToUse)

      if (params.nonEmpty) {
        pstmt = conn.prepareStatement(sql)
        configureStatement(connectionPools, engine, pstmt, fetchSizeToUse)
        EngineHelper.setParameters(pstmt, params)
        rs = pstmt.executeQuery()
      } else {
        stmt = conn.createStatement()
        configureStatement(connectionPools, engine, stmt, fetchSizeToUse)
        rs = stmt.executeQuery(sql)
      }

      val md = rs.getMetaData
      val columnNames = (1 to md.getColumnCount).map(md.getColumnLabel)
      logger.debug(s"Iterator created with ${columnNames.size} columns")

      val state = new IteratorState(rs, pstmt, stmt, conn, resetAutoCommit)

      new Iterator[Map[String, Any]] with AutoCloseable {
        private var nextRow: Option[Map[String, Any]] = None
        private var closed = false
        private var rowCount = 0
        private val cleanable = cleaner.register(this, state)

        override def hasNext: Boolean =
          if (closed) false
          else {
            if (nextRow.isEmpty)
              try {
                if (rs.next()) {
                  nextRow = Some(EngineHelper.extractRow(rs, columnNames))
                  rowCount += 1
                  if (rowCount % 10000 == 0)
                    logger.debug(s"Iterator processed $rowCount rows...")
                  true
                } else {
                  close()
                  false
                }
              } catch {
                case NonFatal(e) =>
                  logger.error(s"Error reading next row at position $rowCount", e)
                  close()
                  throw e
              }
            else
              true
          }

        override def next(): Map[String, Any] =
          if (hasNext) {
            val row = nextRow.get
            nextRow = None
            row
          } else
            throw new NoSuchElementException("No more rows")

        override def close(): Unit =
          if (!closed) {
            closed = true
            logger.info(s"Closing iterator after processing $rowCount rows")
            cleanable.clean()
            state.close()
          }
      }
    } catch {
      case NonFatal(e) =>
        logger.error(s"Failed to create iterator for query on ${engine.name}", e)
        EngineHelper.closeQuietly(rs)
        EngineHelper.closeQuietly(pstmt)
        EngineHelper.closeQuietly(stmt)
        resetStreamingConnection(conn, resetAutoCommit)
        EngineHelper.closeQuietly(conn)
        throw e
    }
  }

  /**
   * Execute paginated query.
   * Automatically adds LIMIT and OFFSET to the SQL.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Engine to query
   * @param sql             Base SQL query (without LIMIT/OFFSET)
   * @param offset          Starting row offset (0-based)
   * @param limit           Maximum number of rows to return
   * @param params          Query parameters (optional)
   * @return Future containing list of rows
   */
  def queryPage(
                 connectionPools: ConnectionPools,
                 engine: Engine,
                 sql: String,
                 offset: Int,
                 limit: Int,
                 params: Seq[Any] = Seq.empty
               )(implicit ec: ExecutionContext): Future[List[Map[String, Any]]] = {
    require(offset >= 0, "Offset must be non-negative")
    require(limit > 0, "Limit must be positive")
    require(offset <= Int.MaxValue - limit, "Offset plus limit is too large")

    logger.debug(s"Paginated query: offset=$offset, limit=$limit")
    if (engine == HiveEngine) {
      // Hive 3.1.x native LIMIT offset execution is affected by HIVE-23265.
      // Fetching the bounded prefix and slicing it preserves the API's zero-based
      // semantics without changing the SQL path for other engines.
      queryAsync(connectionPools, engine, s"$sql LIMIT ${offset + limit}", params)
        .map(_.drop(offset))
    } else {
      val paginatedSql =
        DatabaseDialects.forEngine(engine).paginate(sql, offset, limit)
      queryAsync(connectionPools, engine, paginatedSql, params)
    }
  }

  /**
   * Execute query and return only the first row.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Engine to query
   * @param sql             SQL query string
   * @param params          Query parameters (optional)
   * @return Future containing optional first row
   */
  def queryFirst(
                  connectionPools: ConnectionPools,
                  engine: Engine,
                  sql: String,
                  params: Seq[Any] = Seq.empty
                )(implicit ec: ExecutionContext): Future[Option[Map[String, Any]]] =
    executeQuery(connectionPools, engine, sql, params, fetchSize = 1) { (rs, columnNames) =>
      if (rs.next()) Some(EngineHelper.extractRow(rs, columnNames))
      else None
    }

  /**
   * Execute EXPLAIN on a query and return the execution plan.
   * Useful for performance tuning and troubleshooting.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Engine to query
   * @param sql             SQL query string to explain
   * @param params          Query parameters (optional)
   * @return Future containing the execution plan as a formatted string
   */
  def explainQueryAsync(
                         connectionPools: ConnectionPools,
                         engine: Engine,
                         sql: String,
                         params: Seq[Any] = Seq.empty
                       )(implicit ec: ExecutionContext): Future[String] = {
    val explainSql = DatabaseDialects.forEngine(engine).explain(sql)
    logger.info(s"Executing EXPLAIN on engine: ${engine.name}")
    logger.debug(s"EXPLAIN SQL: $explainSql")

    queryAsync(connectionPools, engine, explainSql, params).map { rows =>
      if (rows.isEmpty) {
        "No execution plan returned"
      } else {
        // Format the execution plan based on engine type
        val formatted = rows.map { row =>
          // Different engines return EXPLAIN results in different formats
          // Try to extract the most relevant column
          row.values.mkString(" | ")
        }.mkString("\n")

        logger.debug(s"Execution plan retrieved: ${formatted.take(200)}...")
        formatted
      }
    }
  }

  /**
   * Return a structured, plan-level resource and pruning estimate.
   * Only ClickHouse and Doris are supported.
   */
  def estimateQueryAsync(
                          connectionPools: ConnectionPools,
                          engine: Engine,
                          sql: String,
                          params: Seq[Any] = Seq.empty
                        )(implicit ec: ExecutionContext): Future[QueryResourceEstimate] =
    Future(QueryResourceEstimator.estimate(connectionPools, engine, sql, params))
}
