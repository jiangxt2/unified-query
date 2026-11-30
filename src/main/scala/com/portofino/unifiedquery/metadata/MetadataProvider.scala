package com.portofino.unifiedquery.metadata

import java.net.{ConnectException, SocketTimeoutException, UnknownHostException}
import java.net.http.HttpTimeoutException
import java.sql.{
  SQLDataException,
  SQLInvalidAuthorizationSpecException,
  SQLNonTransientConnectionException,
  SQLTimeoutException,
  SQLTransientConnectionException,
  SQLException
}

trait MetadataProvider extends AutoCloseable {
  def source: MetadataSource
  def engine: String
  def listCatalogs(): Seq[CatalogMetadata]
  def listSchemas(catalog: String): Seq[SchemaMetadata] =
    listSchemas(catalog, includeSystemSchemas = true)
  def listSchemas(catalog: String, includeSystemSchemas: Boolean): Seq[SchemaMetadata]
  def listTables(catalog: String, schema: String): Seq[TableMetadata]
  def loadTable(catalog: String, schema: String, table: String): TableMetadata
  def listColumns(catalog: String, schema: String, table: String): Seq[ColumnMetadata] =
    loadTable(catalog, schema, table).columns
  def listPartitions(
    catalog: String,
    schema: String,
    table: String,
    maxPartitions: Int
  ): Seq[PartitionMetadata] = throw new MetadataProviderException(
    MetadataUnavailableError,
    s"Metadata provider '$engine' does not expose table partitions")
  def getCatalogProperties(catalog: String): Map[String, String] = Map.empty
  def listDatabasePrivileges(catalog: String): Seq[DatabasePrivilegeMetadata] =
    listSchemas(catalog, includeSystemSchemas = false)
      .map(schema => DatabasePrivilegeMetadata(catalog, schema.name))
  override def close(): Unit = ()
}

private[metadata] object DirectCatalogMetadata {
  val catalogType: String = "RELATIONAL"

  def properties(engine: String, database: String, transport: String): Map[String, String] = Map(
    "engine" -> engine,
    "database" -> database,
    "metadataTransport" -> transport)
}

private[metadata] object SystemSchemaRules {
  def isSystem(engine: String, name: String): Boolean = {
    val normalizedEngine = MetadataEngines.canonical(engine)
    val normalizedName = Option(name).getOrElse("").toLowerCase(java.util.Locale.ROOT)
    normalizedEngine match {
      case "clickhouse" =>
        Set("system", "information_schema", "_temporary_and_external_tables")
          .contains(normalizedName)
      case "doris" => Set("information_schema", "mysql", "__internal_schema")
        .contains(normalizedName)
      case "mysql" => Set("information_schema", "mysql", "performance_schema", "sys")
        .contains(normalizedName)
      case "postgresql" =>
        normalizedName == "information_schema" || normalizedName.startsWith("pg_")
      case "hive" => Set("sys", "information_schema").contains(normalizedName)
      case _ => false
    }
  }
}

object MetadataErrors {
  def classify(error: Throwable): MetadataProviderException = {
    val graph = throwableGraph(error)
    graph.collectFirst { case existing: MetadataProviderException => existing }.getOrElse {
      val errorClass = if (graph.exists(isAuthentication)) MetadataAuthenticationError
      else if (graph.exists(isPermission)) MetadataPermissionError
      else if (graph.exists(isNotFound)) MetadataNotFoundError
      else if (graph.exists(isMapping)) MetadataMappingError
      else if (graph.exists {
        case _: SQLTimeoutException | _: SocketTimeoutException | _: HttpTimeoutException => true
        case _ => false
      }) MetadataTimeoutError
      else if (graph.exists {
        case _: ConnectException | _: UnknownHostException => true
        case sql: SQLException => Set("08S01", "08001").contains(Option(sql.getSQLState).getOrElse(""))
        case _ => false
      }) MetadataNetworkError
      else if (graph.exists {
        case _: SQLNonTransientConnectionException | _: SQLTransientConnectionException => true
        case sql: SQLException => Option(sql.getSQLState).exists(_.startsWith("08"))
        case _ => false
      }) MetadataUnavailableError
      else if (graph.exists(_.isInstanceOf[IllegalArgumentException])) MetadataInvalidRequestError
      else MetadataUnknownError
      new MetadataProviderException(errorClass, safeMessage(error), error)
    }
  }

  private def isAuthentication(error: Throwable): Boolean = error match {
    case _: SQLInvalidAuthorizationSpecException => true
    case sql: SQLException =>
      Option(sql.getSQLState).exists(_.startsWith("28")) || sql.getErrorCode == 1045
    case _ =>
      Option(error.getMessage).exists { message =>
        val normalized = message.toLowerCase(java.util.Locale.ROOT)
        normalized.contains("authentication") || normalized.contains("access denied for user")
      }
  }

  private def isPermission(error: Throwable): Boolean = error match {
    case sql: SQLException =>
      Option(sql.getSQLState).contains("42501") ||
        Set(1044, 1142, 1227).contains(sql.getErrorCode)
    case _ =>
      Option(error.getMessage).exists { message =>
        val normalized = message.toLowerCase(java.util.Locale.ROOT)
        normalized.contains("permission denied") || normalized.contains("command denied") ||
          normalized.contains("not enough privilege") || normalized.contains("insufficient privilege")
      }
  }

  private def isNotFound(error: Throwable): Boolean = error match {
    case sql: SQLException =>
      Option(sql.getSQLState).exists(state => Set("42S02", "3D000").contains(state)) ||
        Set(1049, 1146).contains(sql.getErrorCode)
    case _ => false
  }

  private def isMapping(error: Throwable): Boolean = error match {
    case _: SQLDataException => true
    case sql: SQLException => Option(sql.getSQLState).exists(_.startsWith("22"))
    case _ => false
  }

  private def throwableGraph(error: Throwable): Seq[Throwable] = {
    val result = scala.collection.mutable.ListBuffer.empty[Throwable]
    val visited = java.util.Collections.newSetFromMap[
      Throwable](new java.util.IdentityHashMap[Throwable, java.lang.Boolean]())
    val pending = scala.collection.mutable.Queue[Throwable](error)
    while (pending.nonEmpty) {
      val current = pending.dequeue()
      if (current != null && visited.add(current)) {
        result += current
        current match {
          case sql: SQLException => Option(sql.getNextException).foreach(pending.enqueue(_))
          case _ =>
        }
        Option(current.getCause).foreach(pending.enqueue(_))
      }
    }
    result.toSeq
  }

  private[metadata] def safeMessage(error: Throwable): String = {
    val graph = throwableGraph(error)
    val message = graph.flatMap(value => Option(value.getMessage).filter(_.nonEmpty))
      .map(sanitizeMessage).sortBy(-_.length).headOption.getOrElse(error.getClass.getSimpleName)
    val clickHouseCode = graph.collect {
      case sql: SQLException if sql.getClass.getName.startsWith("com.github.housepower.") &&
        sql.getErrorCode != 0 => sql.getErrorCode
    }.lastOption
    clickHouseCode match {
      case Some(code) if !message.toLowerCase(java.util.Locale.ROOT).contains(s"code: $code") =>
        s"Code: $code. $message"
      case _ => message
    }
  }

  private def sanitizeMessage(value: String): String =
    SensitiveAssignmentPattern.replaceAllIn(
      SensitiveQuotedPattern.replaceAllIn(
        AuthorizationPattern.replaceAllIn(
          DsnUserInfoPattern.replaceAllIn(
            UriCredentialsPattern.replaceAllIn(
              HttpQueryPattern.replaceAllIn(JdbcUrlPattern.replaceAllIn(value, "jdbc:***"), "$1***"),
              "$1***@"),
            "$1:***@$3"),
          "$1***"),
        "$1***"),
      matched => s"${matched.group(1)}***")

  private val JdbcUrlPattern = "(?i)jdbc:[^\\r\\n]*".r
  private val UriCredentialsPattern = "(?i)([a-z][a-z0-9+.-]*://)[^/@\\s]+@".r
  private val HttpQueryPattern = "(?i)([a-z][a-z0-9+.-]*://[^?\\s]+\\?)[^\\s]*".r
  private val DsnUserInfoPattern = "(?i)([^\\s:@/]+):([^\\s]+)@((?:tcp|unix)\\()".r
  private val AuthorizationPattern = "(?i)(authorization\\s*[:=]\\s*(?:bearer|basic)\\s+)[^\\s,;]+".r
  private val SensitiveQuotedPattern = (
    "(?i)((?:password|passwd|pwd|token|secret|credential|apikey|accesskey)[^:=\\s]*\\s*[:=]\\s*)" +
      "('(?:[^'\\\\]|\\\\.|'')*'|\"(?:[^\"\\\\]|\\\\.)*\")").r
  private val SensitiveAssignmentPattern =
    "(?i)((?:password|passwd|pwd|token|secret|credential|apikey|accesskey)[^:=\\s]*\\s*[:=]\\s*)[^\\s,;&]+".r
}
