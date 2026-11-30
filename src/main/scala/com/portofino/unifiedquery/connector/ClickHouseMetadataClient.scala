package com.portofino.unifiedquery.connector

import com.portofino.unifiedquery.config.ClickHouseConfig
import com.portofino.unifiedquery.utils.{JsonUtils, SQLIdentifier}
import com.clickhouse.client.ClickHouseException
import com.clickhouse.jdbc.ClickHouseStatement
import org.slf4j.LoggerFactory

import java.sql.{Connection, ResultSet, SQLException, SQLNonTransientConnectionException, SQLTimeoutException, SQLTransientConnectionException}
import scala.collection.mutable.ListBuffer
import scala.util.control.NonFatal
import scala.util.Using

/**
 * ClickHouse 元数据客户端，直连 ClickHouse 获取 catalog → schema → table → column 信息
 * 返回嵌套 JSON 结构
 */
class ClickHouseMetadataClient(val config: ClickHouseConfig, sharedPools: Option[ConnectionPools] = None) {

  private val logger = LoggerFactory.getLogger(getClass)
  private val connectionPools = sharedPools.getOrElse {
    val pools = new ConnectionPools()
    pools.register(ClickHouseEngine, config)
    pools
  }
  sharedPools.foreach(_ => connectionPools.registerIfAbsent(ClickHouseEngine, config))

  def close(): Unit = sharedPools match {
    case None => connectionPools.closeAllPools()
    case _ => // shared pools are managed by the caller
  }

  /**
   * 获取全量元数据，返回嵌套 JSON 字符串
   * 结构：{"schemas": [{"schema": "...", "tables": [{"table": "...", "columns": [...]}]}]}
   */
  def fetchAllMetadata(): String = {
    val schemas = listDatabases().map { db =>
      val tables = listTables(db).map { table =>
        Map(
          "table" -> table,
          "columns" -> listColumns(db, table).map(c => Map(
            "name" -> c.name,
            "data_type" -> c.dataType,
            "nullable" -> c.nullable,
            "comment" -> c.comment
          ))
        )
      }
      Map("schema" -> db, "tables" -> tables)
    }
    JsonUtils.toJson(Map("schemas" -> schemas))
  }

  /**
   * 获取所有 schema 列表（不包含 tables 和 columns）
   */
  def fetchSchemas(): String = {
    JsonUtils.toJson(Map("schemas" -> listDatabases().map(db => Map("name" -> db))))
  }

  /**
   * 获取 Tables，返回 JSON
   * 如果指定 schema，返回该 schema 下的 tables
   * 如果不指定 schema，返回所有 schema 的 tables
   */
  def fetchTables(schema: String = ""): String = {
    if (schema.nonEmpty) {
      JsonUtils.toJson(Map(
        "schema" -> schema,
        "tables" -> listTables(schema).map(t => Map("name" -> t))
      ))
    } else {
      val schemas = listDatabases().map { db =>
        Map(
          "schema" -> db,
          "tables" -> listTables(db).map(t => Map("name" -> t))
        )
      }
      JsonUtils.toJson(Map("schemas" -> schemas))
    }
  }

  /**
   * 获取指定 schema.table 的字段信息，返回嵌套 JSON 字符串
   */
  def fetchColumns(schema: String, table: String): String = {
    JsonUtils.toJson(Map(
      "schema" -> schema,
      "table" -> table,
      "columns" -> listColumns(schema, table).map(c => Map(
        "name" -> c.name,
        "data_type" -> c.dataType,
        "nullable" -> c.nullable,
        "comment" -> c.comment
      ))
    ))
  }

  /**
   * 获取指定表字段详细信息（含主键、排序键、默认值等）
   */
  def fetchColumnDetails(schema: String, table: String): String = {
    val keyInfo = listTableKeyInfo(schema, table)
    val pkColumns = keyInfo._1.toSet
    val skColumns = keyInfo._2.toSet

    val columns = listColumnDetails(schema, table).map { col =>
      val tags = scala.collection.mutable.ListBuffer[String]()
      if (pkColumns.contains(col.name)) tags += "PK"
      if (skColumns.contains(col.name)) tags += "SK"

      Map(
        "name" -> col.name,
        "type" -> col.`type`,
        "nullable" -> col.nullable,
        "isPrimaryKey" -> pkColumns.contains(col.name),
        "defaultValue" -> col.defaultValue,
        "comment" -> col.comment,
        "indexTags" -> tags.toSeq,
        "dateFormat" -> None.orNull
      )
    }

    JsonUtils.toJson(Map(
      "schema" -> schema,
      "table" -> table,
      "columns" -> columns
    ))
  }

  /** 查询所有数据库（排除系统库） 返回数组形式*/
  def listDatabases(): Seq[String] = listDatabases(includeSystemDatabases = false)

  private[unifiedquery] def listDatabases(includeSystemDatabases: Boolean): Seq[String] =
    executeQuery(ClickHouseMetadataClient.DatabaseSql)(_.getString(1))
      .filter(name => includeSystemDatabases || !ClickHouseMetadataClient.InternalDatabases(name))
      .sorted

  /** 查询指定数据库下的所有表 返回数组形式*/
  def listTables(database: String): Seq[String] = {
    try {
      executeQuery(ClickHouseMetadataClient.tableSql(database))(_.getString(1))
        .filterNot(ClickHouseMetadataClient.isInternalTable)
        .sorted
    } catch {
      case NonFatal(error) if ClickHouseMetadataClient.isNotFoundFailure(error) => Seq.empty
    }
  }

  /**
   * 获取指定数据库下所有表的注释（表名 → 注释映射）
   */
  def listTableComments(database: String): Map[String, String] = {
    listTables(database).map { table =>
      val sql = ClickHouseMetadataClient.showCreateTableSql(database, table)
      val comment = try {
        executeQuery(sql)(rs => Option(rs.getString(1)).getOrElse(""))
          .headOption.flatMap(ClickHouseMetadataClient.extractTableComment).getOrElse("")
      } catch {
        case NonFatal(error) if ClickHouseMetadataClient.isOptionalMetadataFailure(error) => ""
      }
      table -> comment
    }.toMap
  }

  /** 查询指定表的所有字段 返回数组形式*/
  def listColumns(database: String, table: String): Seq[ColumnMetadata] = {
    orderedColumnRows(database, table).map { row =>
      ColumnMetadata(
        name = ClickHouseMetadataClient.stringValue(row, "field"),
        dataType = ClickHouseMetadataClient.stringValue(row, "type"),
        nullable = ClickHouseMetadataClient.booleanValue(row.getOrElse("null", null)),
        comment = ClickHouseMetadataClient.stringValue(row, "comment")
      )
    }
  }


  private[unifiedquery] def listColumnDetails(database: String, table: String): Seq[ColumnDetail] = {
    orderedColumnRows(database, table).map { row =>
      val keyTokens = ClickHouseMetadataClient.keyTokens(ClickHouseMetadataClient.stringValue(row, "key"))
      ColumnDetail(
        name = ClickHouseMetadataClient.stringValue(row, "field"),
        `type` = ClickHouseMetadataClient.stringValue(row, "type"),
        nullable = ClickHouseMetadataClient.booleanValue(row.getOrElse("null", null)),
        isPrimaryKey = keyTokens.contains("PRI"),
        defaultValue = ClickHouseMetadataClient.stringValue(row, "default"),
        comment = ClickHouseMetadataClient.stringValue(row, "comment"),
        indexTags = Seq("PRI" -> "PK", "SOR" -> "SK").collect {
          case (token, tag) if keyTokens.contains(token) => tag
        },
        dateFormat = None
      )
    }
  }

  private[unifiedquery] def listTableKeyInfo(database: String, table: String): (Seq[String], Seq[String]) = {
    val rows = orderedColumnRows(database, table).map { row =>
      val tokens = ClickHouseMetadataClient.keyTokens(ClickHouseMetadataClient.stringValue(row, "key"))
      (ClickHouseMetadataClient.stringValue(row, "field"), tokens.contains("PRI"), tokens.contains("SOR"))
    }
    val pk = rows.filter(_._2).map(_._1)
    val sk = rows.filter(_._3).map(_._1)
    (pk, sk)
  }

  private[unifiedquery] def listDatabasePrivileges(): Seq[ClickHouseDatabasePrivilege] = {
    val databases = listDatabases()
    val clusters = optionalBoolean("SHOW CLUSTERS")(_.nonEmpty)
    val distributedEngineGrant = optionalCheckGrant(ClickHouseMetadataClient.DistributedEngineGrantSql)
    val remoteGrant = optionalCheckGrant(ClickHouseMetadataClient.RemoteGrantSql)

    databases.map { database =>
      val canSelect = try Some(checkGrant(ClickHouseMetadataClient.checkGrantSql("SELECT", database)))
      catch {
        case NonFatal(error) if ClickHouseMetadataClient.isUnsupportedCheckGrant(error) => None
      }
      if (canSelect.isEmpty) {
        ClickHouseDatabasePrivilege(database, None, None, None, None, None, None)
      } else {
        val canInsert = checkGrant(ClickHouseMetadataClient.checkGrantSql("INSERT", database))
        val canUpdate = checkGrant(ClickHouseMetadataClient.checkGrantSql("ALTER UPDATE", database))
        val canDelete = checkGrant(ClickHouseMetadataClient.checkGrantSql("ALTER DELETE", database))
        val canCreateTable = checkGrant(ClickHouseMetadataClient.checkGrantSql("CREATE TABLE", database))
        val canCreateDistributedTable = ClickHouseMetadataClient.distributedCapability(
          canCreateTable, clusters, distributedEngineGrant, remoteGrant)
        ClickHouseDatabasePrivilege(
          database,
          canSelect,
          Some(canInsert),
          Some(canUpdate),
          Some(canDelete),
          Some(canCreateTable),
          canCreateDistributedTable)
      }
    }
  }

  private def checkGrant(sql: String): Boolean = {
    Using.resource(getConnection()) { connection =>
      Using.resource(connection.createStatement()) { statement =>
        if (statement.isWrapperFor(classOf[ClickHouseStatement])) {
          val clickHouseStatement = statement.unwrap(classOf[ClickHouseStatement])
          val request = clickHouseStatement.getRequest
          request.query(sql)
          try {
            Using.resource(request.executeAndWait()) { response =>
              ClickHouseMetadataClient.requiredCheckGrantResult(
                Option(response.firstRecord().getValue(0).asObject()))
            }
          } catch {
            case error: ClickHouseException => throw new SQLException(error.getMessage, error)
          }
        } else {
          Using.resource(statement.executeQuery(sql)) { resultSet =>
            val value = if (resultSet.next()) Option(resultSet.getObject(1)) else None
            ClickHouseMetadataClient.requiredCheckGrantResult(value)
          }
        }
      }
    }
  }

  private def optionalCheckGrant(sql: String): Option[Boolean] = {
    try Some(checkGrant(sql))
    catch {
      case NonFatal(error) if ClickHouseMetadataClient.isOptionalMetadataFailure(error) => None
    }
  }

  private def orderedColumnRows(database: String, table: String): Seq[Map[String, AnyRef]] = {
    val rows = try {
      executeQuery(ClickHouseMetadataClient.columnsSql(database, table))(
        ClickHouseMetadataClient.normalizedRow)
    } catch {
      case NonFatal(error) if ClickHouseMetadataClient.isUnsupportedShowColumns(error) =>
        val legacyRows = executeQuery(ClickHouseMetadataClient.LegacyColumnsSql, Seq(database, table))(
          ClickHouseMetadataClient.normalizedRow)
        ClickHouseMetadataClient.validateLegacyColumns(legacyRows)
        legacyRows
    }
    val columnOrder = try {
      executeQuery(ClickHouseMetadataClient.describeTableSql(database, table))(_.getString(1))
    } catch {
      case NonFatal(error) if ClickHouseMetadataClient.isOptionalMetadataFailure(error) => Seq.empty
    }
    ClickHouseMetadataClient.orderColumnRows(rows, columnOrder)
  }

  private def optionalBoolean(sql: String)(value: Seq[AnyRef] => Boolean): Option[Boolean] = {
    try {
      val rows = executeQuery(sql)(_.getObject(1))
      Some(value(rows))
    } catch {
      case NonFatal(error) if ClickHouseMetadataClient.isOptionalMetadataFailure(error) => None
    }
  }

  private def executeQuery[T](sql: String, params: Seq[Any] = Seq.empty)(mapper: ResultSet => T): Seq[T] = {
    Using.resource(getConnection()) { conn =>
      if (params.isEmpty) {
        Using.resource(conn.createStatement()) { stmt =>
          Using.resource(stmt.executeQuery(sql)) { rs =>
            val buffer = ListBuffer[T]()
            while (rs.next()) {
              buffer += mapper(rs)
            }
            buffer.toSeq
          }
        }
      } else {
        Using.resource(conn.prepareStatement(sql)) { pstmt =>
          params.zipWithIndex.foreach { case (param, idx) =>
            pstmt.setObject(idx + 1, param)
          }
          Using.resource(pstmt.executeQuery()) { rs =>
            val buffer = ListBuffer[T]()
            while (rs.next()) {
              buffer += mapper(rs)
            }
            buffer.toSeq
          }
        }
      }
    }
  }

  private def getConnection(): Connection = {
    connectionPools.getOrCreateDataSource(ClickHouseEngine).getConnection
  }
}

private[unifiedquery] case class ClickHouseDatabasePrivilege(
  database: String,
  canSelect: Option[Boolean],
  canInsert: Option[Boolean],
  canUpdate: Option[Boolean],
  canDelete: Option[Boolean],
  canCreateTable: Option[Boolean],
  canCreateDistributedTable: Option[Boolean]
)

private[unifiedquery] object ClickHouseMetadataClient {
  val InternalDatabases: Set[String] = Set(
    "system", "information_schema", "INFORMATION_SCHEMA", "_temporary_and_external_tables")
  val DatabaseSql: String = "SHOW DATABASES"
  val LegacyColumnsSql: String =
    "SELECT name AS field, type, startsWith(type, 'Nullable') AS `null`, " +
      "trim(concatWithSeparator(' ', if(is_in_primary_key, 'PRI', ''), " +
      "if(is_in_sorting_key, 'SOR', ''))) AS `key`, " +
      "if(default_kind IN ('ALIAS', 'DEFAULT', 'MATERIALIZED'), default_expression, NULL) AS `default`, comment " +
      "FROM system.columns WHERE database = ? AND table = ? ORDER BY position"
  val DistributedEngineGrantSql: String = "CHECK GRANT TABLE ENGINE ON Distributed"
  val RemoteGrantSql: String = "CHECK GRANT REMOTE ON *.*"

  def quoteIdentifier(value: String, field: String): String =
    s"`${SQLIdentifier.validateIdentifier(value, field)}`"

  def qualifiedName(database: String, table: String): String =
    s"${quoteIdentifier(database, "database")}.${quoteIdentifier(table, "table")}"

  def tableSql(database: String): String = s"SHOW TABLES FROM ${quoteIdentifier(database, "database")}"

  def columnsSql(database: String, table: String): String = s"SHOW FULL COLUMNS FROM ${qualifiedName(database, table)}"

  def describeTableSql(database: String, table: String): String = s"DESCRIBE TABLE ${qualifiedName(database, table)}"

  def showCreateTableSql(database: String, table: String): String =
    s"SHOW CREATE TABLE ${qualifiedName(database, table)}"

  def checkGrantSql(permission: String, database: String): String = {
    val allowed = Set("SELECT", "INSERT", "ALTER UPDATE", "ALTER DELETE", "CREATE TABLE")
    require(allowed(permission), s"Unsupported database privilege: $permission")
    s"CHECK GRANT $permission ON ${quoteIdentifier(database, "database")}.*"
  }

  def distributedCapability(
    canCreateTable: Boolean,
    clusters: Option[Boolean],
    engineGrant: Option[Boolean],
    remoteGrant: Option[Boolean]
  ): Option[Boolean] = (canCreateTable, clusters, engineGrant, remoteGrant) match {
    case (false, _, _, _) | (_, Some(false), _, _) | (_, _, _, Some(false)) => Some(false)
    case (true, Some(true), Some(true), Some(true)) => Some(true)
    case _ => None
  }

  def normalizedRow(rs: ResultSet): Map[String, AnyRef] = {
    val metadata = rs.getMetaData
    (1 to metadata.getColumnCount).map { index =>
      metadata.getColumnLabel(index).toLowerCase(java.util.Locale.ROOT) -> rs.getObject(index)
    }.toMap
  }

  def stringValue(row: Map[String, AnyRef], key: String): String =
    Option(row.getOrElse(key, null)).map(_.toString).getOrElse("")

  def requiredCheckGrantResult(value: Option[AnyRef]): Boolean = value match {
    case None => throw new SQLException("CHECK GRANT returned no result row")
    case Some(number: java.lang.Number) if number.doubleValue() == 1d => true
    case Some(number: java.lang.Number) if number.doubleValue() == 0d => false
    case Some(other) => other.toString.trim.toLowerCase(java.util.Locale.ROOT) match {
      case "1" | "true" | "yes" => true
      case "0" | "false" | "no" => false
      case _ => throw new SQLException("CHECK GRANT returned an invalid result value")
    }
  }

  def booleanValue(value: AnyRef): Boolean = value match {
    case number: java.lang.Number => number.intValue() != 0
    case other => Option(other).exists { value =>
      val text = value.toString
      text == "1" || text.equalsIgnoreCase("true") || text.equalsIgnoreCase("yes")
    }
  }

  def keyTokens(value: String): Set[String] = value
    .split("[,\\s]+")
    .iterator
    .map(_.trim.toUpperCase(java.util.Locale.ROOT))
    .filter(_.nonEmpty)
    .toSet

  def isInternalTable(name: String): Boolean =
    name.startsWith(".inner.") || name.startsWith(".inner_id.")

  def orderColumnRows(
    rows: Seq[Map[String, AnyRef]],
    orderedNames: Seq[String]
  ): Seq[Map[String, AnyRef]] = {
    val positions = orderedNames.zipWithIndex.toMap
    rows.zipWithIndex.sortBy { case (row, originalIndex) =>
      (positions.getOrElse(stringValue(row, "field"), Int.MaxValue), originalIndex)
    }.map(_._1)
  }

  def isOptionalMetadataFailure(error: Throwable): Boolean = error match {
    case _: SQLTimeoutException | _: SQLTransientConnectionException | _: SQLNonTransientConnectionException => false
    case sql: SQLException =>
      val message = Option(sql.getMessage).getOrElse("").toLowerCase(java.util.Locale.ROOT)
      Seq("access denied", "not enough privileges", "syntax error", "unknown query", "doesn't exist",
        "does not exist", "not found")
        .exists(message.contains)
    case _ => false
  }

  def isNotFoundFailure(error: Throwable): Boolean = error match {
    case sql: SQLException =>
      val message = Option(sql.getMessage).getOrElse("").toLowerCase(java.util.Locale.ROOT)
      message.contains("doesn't exist") || message.contains("does not exist") ||
        message.contains("not found") || message.contains("unknown database")
    case _ => false
  }

  def isUnsupportedCheckGrant(error: Throwable): Boolean = {
    isLegacySyntax(error, Seq("syntax error", "expected table")) ||
      isLegacySyntax(error, Seq("syntax error"), is24GrantSyntax)
  }

  def isUnsupportedShowColumns(error: Throwable): Boolean = {
    isLegacySyntax(error, Seq("syntax error", "columns", "expected one of: databases"))
  }

  private def is24GrantSyntax(message: String): Boolean = {
    val start = message.indexOf("syntax error:")
    val expected = message.lastIndexOf("expected one of:")
    val alternatives = "expected one of: all tables, table"
    val end = expected + alternatives.length
    start >= 0 && expected > start &&
      message.substring(start).startsWith("syntax error: failed at position 7 ('grant'):") &&
      message.substring(expected).startsWith(alternatives) &&
      (end == message.length || ". \t\r\n(".contains(message.charAt(end)))
  }

  private def isLegacySyntax(
    error: Throwable,
    fragments: Seq[String],
    messagePredicate: String => Boolean = _ => true
  ): Boolean = {
    val seen = java.util.Collections.newSetFromMap[Throwable](
      new java.util.IdentityHashMap[Throwable, java.lang.Boolean]())
    var current = error
    val graph = ListBuffer.empty[Throwable]
    while (current != null && seen.add(current)) {
      graph += current
      current = current.getCause
    }
    val hasBlockingError = graph.exists {
      case _: SQLTimeoutException | _: SQLNonTransientConnectionException | _: SQLTransientConnectionException |
           _: java.net.SocketTimeoutException | _: java.net.ConnectException | _: java.net.UnknownHostException |
           _: java.sql.SQLInvalidAuthorizationSpecException | _: javax.net.ssl.SSLException |
           _: java.util.concurrent.CancellationException => true
      case sql: SQLException =>
        val state = Option(sql.getSQLState).getOrElse("")
        state.startsWith("08") || state.startsWith("28") || state == "42501" ||
          Set(497, 516, 1044, 1045, 1142, 1227).contains(sql.getErrorCode)
      case _ => false
    }
    !hasBlockingError && graph.exists { current =>
      val message = Option(current.getMessage).getOrElse("").toLowerCase(java.util.Locale.ROOT)
      val syntaxCode = current match {
        case sql: SQLException => sql.getErrorCode == 62 || message.contains("code: 62")
        case _ => message.contains("code: 62")
      }
      syntaxCode && fragments.forall(message.contains) && messagePredicate(message)
    }
  }

  def validateLegacyColumns(rows: Seq[Map[String, AnyRef]]): Unit = {
    val required = Set("field", "type", "null", "key", "default", "comment")
    if (rows.isEmpty) throw new java.sql.SQLDataException("system.columns returned no visible columns")
    rows.foreach { row =>
      if (!required.subsetOf(row.keySet) || (required - "default").exists(name => row(name) == null))
        throw new java.sql.SQLDataException("system.columns returned invalid column metadata")
      if (stringValue(row, "field").isEmpty || stringValue(row, "type").isEmpty)
        throw new java.sql.SQLDataException("system.columns returned an empty column name or type")
    }
  }

  /**
   * Extracts the last top-level COMMENT string literal from SHOW CREATE DDL.
   * The scanner is intentionally dialect-neutral and is also reused by Doris metadata.
   */
  def extractTableComment(ddl: String): Option[String] = {
    var index = 0
    var depth = 0
    var candidate: Option[String] = None
    while (index < ddl.length) {
      ddl.charAt(index) match {
        case '\'' | '"' | '`' => index = skipQuoted(ddl, index, ddl.charAt(index))
        case '-' if index + 1 < ddl.length && ddl.charAt(index + 1) == '-' =>
          index = skipLineComment(ddl, index + 2)
        case '/' if index + 1 < ddl.length && ddl.charAt(index + 1) == '*' =>
          index = skipBlockComment(ddl, index + 2)
        case '(' => depth += 1; index += 1
        case ')' => depth = math.max(0, depth - 1); index += 1
        case _ if depth == 0 && tokenAt(ddl, index, "COMMENT") =>
          val literalStart = skipWhitespaceAndComments(ddl, index + "COMMENT".length)
          if (literalStart < ddl.length && ddl.charAt(literalStart) == '\'') {
            val (value, next) = parseSingleQuoted(ddl, literalStart)
            candidate = Some(value)
            index = next
          } else index += "COMMENT".length
        case _ => index += 1
      }
    }
    candidate
  }

  private def tokenAt(text: String, index: Int, token: String): Boolean = {
    val end = index + token.length
    end <= text.length && text.regionMatches(true, index, token, 0, token.length) &&
      (index == 0 || !isIdentifierPart(text.charAt(index - 1))) &&
      (end == text.length || !isIdentifierPart(text.charAt(end)))
  }

  private def isIdentifierPart(char: Char): Boolean = char.isLetterOrDigit || char == '_'

  private def skipQuoted(text: String, start: Int, quote: Char): Int = {
    var index = start + 1
    while (index < text.length) {
      if (text.charAt(index) == '\\') index = math.min(text.length, index + 2)
      else if (text.charAt(index) == quote) {
        if (index + 1 < text.length && text.charAt(index + 1) == quote) index += 2
        else return index + 1
      } else index += 1
    }
    text.length
  }

  private def skipLineComment(text: String, start: Int): Int = {
    val newline = text.indexOf('\n', start)
    if (newline < 0) text.length else newline + 1
  }

  private def skipBlockComment(text: String, start: Int): Int = {
    val end = text.indexOf("*/", start)
    if (end < 0) text.length else end + 2
  }

  private def skipWhitespaceAndComments(text: String, start: Int): Int = {
    var index = start
    var continue = true
    while (continue && index < text.length) {
      while (index < text.length && text.charAt(index).isWhitespace) index += 1
      if (index + 1 < text.length && text.charAt(index) == '-' && text.charAt(index + 1) == '-')
        index = skipLineComment(text, index + 2)
      else if (index + 1 < text.length && text.charAt(index) == '/' && text.charAt(index + 1) == '*')
        index = skipBlockComment(text, index + 2)
      else continue = false
    }
    index
  }

  private def parseSingleQuoted(text: String, start: Int): (String, Int) = {
    val value = new StringBuilder
    var index = start + 1
    while (index < text.length) {
      text.charAt(index) match {
        case '\\' if index + 1 < text.length =>
          val escaped = text.charAt(index + 1) match {
            case 'n' => '\n'
            case 'r' => '\r'
            case 't' => '\t'
            case '0' => '\u0000'
            case other => other
          }
          value += escaped
          index += 2
        case '\'' if index + 1 < text.length && text.charAt(index + 1) == '\'' =>
          value += '\''
          index += 2
        case '\'' => return value.result() -> (index + 1)
        case char => value += char; index += 1
      }
    }
    value.result() -> text.length
  }
}

case class ColumnMetadata(name: String, dataType: String, nullable: Boolean, comment: String)

case class ColumnDetail(
  name: String,
  `type`: String,
  nullable: Boolean,
  isPrimaryKey: Boolean,
  defaultValue: String,
  comment: String,
  indexTags: Seq[String],
  dateFormat: Option[String]
)
