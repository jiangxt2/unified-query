package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.config.Column
import com.portofino.unifiedquery.connector.{ConnectionPools, Engine, HiveEngine}
import com.portofino.unifiedquery.utils.SQLIdentifier
import org.slf4j.LoggerFactory

import java.sql.{Connection, ResultSet, Statement}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/**
 * Table operations (DDL) for database engines.
 * Provides table creation, deletion and other DDL operations.
 *
 */
object TableOperations {

  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * Delete a table asynchronously.
   *
   * @param connectionPools   Connection pool manager
   * @param engine            Database engine
   * @param database          Database name
   * @param tableName         Table name
   * @param throwIfNotExists  Whether to throw if the table does not exist (default false)
   * @param ec                Execution context
   * @return Execution result
   */
  private[unifiedquery] def dropTableAsync(
                      connectionPools: ConnectionPools,
                      engine: Engine,
                      database: String,
                      tableName: String,
                      throwIfNotExists: Boolean = false
                    )(implicit ec: ExecutionContext): Future[Unit] = {
    val safeDatabase = SQLIdentifier.validateIdentifier(database, "database")
    val safeTable = SQLIdentifier.validateIdentifier(tableName, "table")
    val dropSql = DatabaseDialects.forEngine(engine)
      .dropTableSql(safeDatabase, safeTable, throwIfNotExists)
    logger.info(s"Dropping table '$safeDatabase.$safeTable' on engine: ${engine.name} (throwIfNotExists: $throwIfNotExists)")
    executeUpdate(connectionPools, engine, dropSql).map(_ => ())
  }

  /**
   * Check whether the table exists.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Database engine
   * @param database        Database name
   * @param tableName       Table name
   * @param ec              Execution context
   * @return Whether the table exists
   */
  private[unifiedquery] def tableExistsAsync(
                       connectionPools: ConnectionPools,
                       engine: Engine,
                       database: String,
                       tableName: String
                     )(implicit ec: ExecutionContext): Future[Boolean] = Future {
    val safeDatabase = SQLIdentifier.validateIdentifier(database, "database")
    val safeTable = SQLIdentifier.validateIdentifier(tableName, "table")
    logger.debug(s"Checking if table '$safeDatabase.$safeTable' exists on engine: ${engine.name}")

    var conn: Connection = null
    var stmt: Statement = null
    var rs: java.sql.ResultSet = null

    try {
      conn = connectionPools.getOrCreateDataSource(engine).getConnection
      stmt = conn.createStatement()

      val checkSql =
        DatabaseDialects.forEngine(engine).tableExistsSql(safeDatabase, safeTable)

      rs = stmt.executeQuery(checkSql)
      val exists = if (engine == HiveEngine) hiveTableExists(rs, safeTable) else rs.next()

      logger.debug(s"Table '$safeDatabase.$safeTable' exists: $exists")
      exists
    } catch {
      case NonFatal(e) =>
        logger.error(s"Failed to check table existence for '$database.$tableName'", e)
        throw e
    } finally {
      EngineHelper.closeQuietly(rs)
      EngineHelper.closeQuietly(stmt)
      EngineHelper.closeQuietly(conn)
    }
  }

  private[operations] def hiveTableExists(rows: ResultSet, tableName: String): Boolean = {
    while (rows.next()) {
      if (Option(rows.getString(1)).exists(_.equalsIgnoreCase(tableName))) return true
    }
    false
  }

  /**
   * Get table schema information.
   * Returns column definitions, including names, types, and comments.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Database engine
   * @param database        Database name
   * @param tableName       Table name
   * @param ec              Execution context
   * @return Table schema information
   */
  private[unifiedquery] def describeTableAsync(
                              connectionPools: ConnectionPools,
                              engine: Engine,
                              database: String,
                              tableName: String
                            )(implicit ec: ExecutionContext): Future[List[Map[String, Any]]] = Future {
    val safeDatabase = SQLIdentifier.validateIdentifier(database, "database")
    val safeTable = SQLIdentifier.validateIdentifier(tableName, "table")
    logger.info(s"Describing table '$safeDatabase.$safeTable' on engine: ${engine.name}")

    var conn: Connection = null
    var stmt: Statement = null
    var rs: java.sql.ResultSet = null

    try {
      conn = connectionPools.getOrCreateDataSource(engine).getConnection
      stmt = conn.createStatement()

      val describeSql =
        DatabaseDialects.forEngine(engine).describeTableSql(safeDatabase, safeTable)

      logger.debug(s"Executing DESCRIBE SQL: $describeSql")
      rs = stmt.executeQuery(describeSql)

      val md = rs.getMetaData
      val columnCount = md.getColumnCount
      val columnNames = (1 to columnCount).map(md.getColumnLabel)

      val buffer = scala.collection.mutable.ListBuffer.empty[Map[String, Any]]
      while (rs.next()) {
        buffer += EngineHelper.extractRow(rs, columnNames)
      }

      val result = buffer.toList
      logger.info(s"Table '$safeDatabase.$safeTable' has ${result.size} columns")
      result
    } catch {
      case NonFatal(e) =>
        logger.error(s"Failed to describe table '$database.$tableName' on ${engine.name}", e)
        throw e
    } finally {
      EngineHelper.closeQuietly(rs)
      EngineHelper.closeQuietly(stmt)
      EngineHelper.closeQuietly(conn)
    }
  }

  /**
   * Get or create a table.
   * Reuse an existing table or create a new one.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Database engine
   * @param database        Database name
   * @param tableName       Table name
   * @param ec              Execution context
   * @return (database, table)
   */
  private[unifiedquery] def createTableAsync(
                             connectionPools: ConnectionPools,
                             engine: Engine,
                             database: String,
                             tableName: String,
                             columns: Seq[Column] = Seq.empty,  // Optional, empty by default
                             orderBy: String = "id"                        // Optional, default "id"
                             )(implicit ec: ExecutionContext): Future[(String, String)] = {
    val safeDatabase = SQLIdentifier.validateIdentifier(database, "database")
    val safeTable = SQLIdentifier.validateIdentifier(tableName, "table")

    logger.info(s"Getting or creating table: $safeDatabase.$safeTable")

    for {
      exists <- tableExistsAsync(connectionPools, engine, safeDatabase, safeTable)
      _ <- if (exists) {
        logger.info(s"Table '$safeDatabase.$safeTable' already exists, reusing it")
        Future.successful(())
      } else {
        logger.info(s"Table '$safeDatabase.$safeTable' does not exist, creating it")
        createTableWithDatabase(connectionPools, engine, safeDatabase, safeTable, columns, orderBy)
      }
    } yield {
      logger.info(s"Table ready: $safeDatabase.$safeTable (existed: $exists)")
      (safeDatabase, safeTable)
    }
  }

  /**
   * Create a table with an integer ID column asynchronously in the specified database.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Database engine
   * @param database        Database name
   * @param tableName       Table name
   * @param columns         Column definitions
   * @param orderBy         Ordering/bucketing column
   * @param ec              Execution context
   * @return Creation result
   */
  private[unifiedquery] def createTableWithDatabase(
                                connectionPools: ConnectionPools,
                                engine: Engine,
                                database: String,
                                tableName: String,
                                columns: Seq[Column] = Seq.empty,
                                orderBy: String = "id"
                              )(implicit ec: ExecutionContext): Future[Unit] = {
    val safeDatabase = SQLIdentifier.validateIdentifier(database, "database")
    val safeTable = SQLIdentifier.validateIdentifier(tableName, "table")
    val safeOrderBy = SQLIdentifier.validateIdentifier(orderBy, "orderBy")

    val dialect = DatabaseDialects.forEngine(engine)
    val defaultColumnType = dialect.defaultColumnType
    val effectiveColumns = if (columns.isEmpty) Seq(Column("id", defaultColumnType, "")) else columns
    val columnDefs = effectiveColumns.map { col =>
      val safeName = SQLIdentifier.validateIdentifier(col.name, "column")
      val safeType = SQLIdentifier.validateSqlType(col.dataType, "column type")
      dialect.renderColumnDefinition(safeName, safeType, col.comment)
    }

    val createSql = dialect.createTableSql(
      safeDatabase, safeTable, columnDefs, safeOrderBy)
    val commentSql = effectiveColumns.flatMap { col =>
      val safeName = SQLIdentifier.validateIdentifier(col.name, "column")
      dialect.columnCommentSql(
        safeDatabase, safeTable, safeName, col.comment)
    }
    logger.info(s"Creating table '$safeDatabase.$safeTable' on engine: ${engine.name}")
    if (commentSql.isEmpty)
      executeUpdate(connectionPools, engine, createSql).map(_ => ())
    else
      executeStatementsAtomically(connectionPools, engine, createSql +: commentSql)
  }

  private def executeStatementsAtomically(
    connectionPools: ConnectionPools,
    engine: Engine,
    statements: Seq[String]
  )(implicit ec: ExecutionContext): Future[Unit] = Future {
    var conn: Connection = null
    var stmt: Statement = null
    var originalAutoCommit = true

    try {
      conn = connectionPools.getOrCreateDataSource(engine).getConnection
      originalAutoCommit = conn.getAutoCommit
      conn.setAutoCommit(false)
      stmt = conn.createStatement()
      statements.foreach(stmt.executeUpdate)
      conn.commit()
    } catch {
      case NonFatal(e) =>
        if (conn != null)
          try conn.rollback()
          catch {
            case NonFatal(rollbackError) =>
              logger.error(
                s"Failed to roll back DDL transaction on ${engine.name}", rollbackError)
          }
        throw e
    } finally {
      EngineHelper.closeQuietly(stmt)
      if (conn != null)
        try conn.setAutoCommit(originalAutoCommit)
        catch {
          case NonFatal(resetError) =>
            logger.warn(
              s"Failed to restore auto-commit on ${engine.name}; closing connection",
              resetError)
        }
      EngineHelper.closeQuietly(conn)
    }
  }

  /**
   * Core update execution method for non-query statements (DDL/DML).
   *
   * @param connectionPools Connection pool manager
   * @param engine          Engine to execute on
   * @param sql             SQL statement
   * @param params          Parameters for PreparedStatement
   * @return Future containing number of affected rows
   */
  private[unifiedquery] def executeUpdate(
                             connectionPools: ConnectionPools,
                             engine: Engine,
                             sql: String,
                             params: Seq[Any] = Seq.empty
                           )(implicit ec: ExecutionContext): Future[Int] =
    Future {
      logger.info(s"Executing update on engine: ${engine.name}")
      logger.debug(s"executeUpdate SQL: $sql")

      val startTime = System.currentTimeMillis()
      var conn: Connection = null
      var stmt: Statement = null
      var pstmt: java.sql.PreparedStatement = null
      var affectedRows = 0

      try {
        conn = connectionPools.getOrCreateDataSource(engine).getConnection
        logger.debug(s"Obtained connection for engine: ${engine.name}")

        // Use PreparedStatement if parameters provided, otherwise Statement
        if (params.nonEmpty) {
          pstmt = conn.prepareStatement(sql)
          connectionPools.registeredConfig(engine).map(_.queryTimeoutSeconds)
            .filter(_ > 0).foreach(pstmt.setQueryTimeout)
          EngineHelper.setParameters(pstmt, params)
          affectedRows = pstmt.executeUpdate()
        } else {
          stmt = conn.createStatement()
          connectionPools.registeredConfig(engine).map(_.queryTimeoutSeconds)
            .filter(_ > 0).foreach(stmt.setQueryTimeout)
          logger.debug(s"SQL is $sql")
          affectedRows = stmt.executeUpdate(sql)
        }

        val duration = System.currentTimeMillis() - startTime
        logger.info(s"Update completed on ${engine.name}. Affected rows: $affectedRows, Duration: ${duration}ms")
        affectedRows
      } catch {
        case NonFatal(e) =>
          val duration = System.currentTimeMillis() - startTime
          logger.error(s"Update failed on ${engine.name} after ${duration}ms. SQL: $sql", e)
          throw e
      } finally {
        EngineHelper.closeQuietly(pstmt)
        EngineHelper.closeQuietly(stmt)
        EngineHelper.closeQuietly(conn)
      }
    }
}
