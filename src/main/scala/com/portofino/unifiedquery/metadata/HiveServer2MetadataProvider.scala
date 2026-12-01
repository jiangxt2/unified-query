package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.connector.{ConnectionPools, HiveEngine}
import com.portofino.unifiedquery.utils.SQLIdentifier

import java.net.{ConnectException, SocketTimeoutException, UnknownHostException}
import java.sql.{Connection, DatabaseMetaData, ResultSet, SQLDataException, SQLInvalidAuthorizationSpecException, SQLNonTransientConnectionException, SQLException, SQLTimeoutException, SQLTransientConnectionException}
import java.util.Locale
import scala.collection.mutable.ListBuffer
import scala.util.Using
import scala.util.control.NonFatal

/**
 * Read-only Hive metadata provider backed by HiveServer2 JDBC metadata operations.
 * It intentionally does not use the generic JDBC provider because Hive's driver
 * does not implement every DatabaseMetaData method used there.
 */
class HiveServer2MetadataProvider(
  connectionPools: ConnectionPools,
  logicalCatalog: String,
  initialDatabase: String = ""
) extends MetadataProvider {

  MetadataEngines.validateCatalog(logicalCatalog)

  override val source: MetadataSource = JdbcMetadataSource
  override val engine: String = HiveEngine.name

  override def listCatalogs(): Seq[CatalogMetadata] = Seq(CatalogMetadata(
    name = logicalCatalog,
    catalogType = DirectCatalogMetadata.catalogType,
    provider = HiveEngine.name,
    properties = getCatalogProperties(logicalCatalog)))

  override def listSchemas(
    catalog: String,
    includeSystemSchemas: Boolean
  ): Seq[SchemaMetadata] = {
    requireCatalog(catalog)
    withConnection { connection =>
      readSchemas(connection.getMetaData, "%")
        .filter(name => includeSystemSchemas || !SystemSchemaRules.isSystem(engine, name))
        .distinct.sorted.map(SchemaMetadata(logicalCatalog, _))
    }
  }

  override def listTables(catalog: String, schema: String): Seq[TableMetadata] = {
    requireCatalog(catalog)
    val safeSchema = validateIdentifier(schema, "schema")
    withConnection { connection =>
      val metadata = connection.getMetaData
      requireSchema(metadata, safeSchema)
      readTables(metadata, safeSchema)
    }
  }

  override def loadTable(catalog: String, schema: String, table: String): TableMetadata = {
    requireCatalog(catalog)
    val safeSchema = validateIdentifier(schema, "schema")
    val safeTable = validateIdentifier(table, "table")
    withConnection { connection =>
      val metadata = connection.getMetaData
      requireSchema(metadata, safeSchema)
      val exactTables = readTables(metadata, safeSchema, Some(safeTable))
      if (exactTables.size > 1) mapping(
        s"Duplicate Hive table metadata for '$safeSchema.$safeTable'")
      val tableMetadata = exactTables.headOption.getOrElse(throw new MetadataProviderException(
        MetadataNotFoundError, s"Table '$safeSchema.$safeTable' does not exist"))
      tableMetadata.copy(columns = readColumns(metadata, safeSchema, safeTable))
    }
  }

  override def listDatabasePrivileges(catalog: String): Seq[DatabasePrivilegeMetadata] =
    listSchemas(catalog, includeSystemSchemas = false)
      .map(schema => DatabasePrivilegeMetadata(catalog, schema.name))

  override def getCatalogProperties(catalog: String): Map[String, String] = {
    requireCatalog(catalog)
    DirectCatalogMetadata.properties(HiveEngine.name, initialDatabase, "hiveserver2")
  }

  private def readSchemas(metadata: DatabaseMetaData, pattern: String): Seq[String] =
    Using.resource(metadata.getSchemas(null, pattern)) { resultSet =>
      val rows = rowsWithRequiredColumns(resultSet, Set("TABLE_SCHEM"))
      rows.map(row => requiredString(row, "TABLE_SCHEM", "schema name"))
    }

  private def requireSchema(metadata: DatabaseMetaData, schema: String): Unit = {
    val pattern = escapeMetadataPattern(metadata, schema)
    val exists = readSchemas(metadata, pattern).contains(schema)
    if (!exists) throw new MetadataProviderException(
      MetadataNotFoundError, s"Schema '$schema' does not exist")
  }

  private def readTables(
    metadata: DatabaseMetaData,
    schema: String,
    table: Option[String] = None
  ): Seq[TableMetadata] = {
    val schemaPattern = escapeMetadataPattern(metadata, schema)
    val tablePattern = table.map(escapeMetadataPattern(metadata, _)).getOrElse("%")
    Using.resource(metadata.getTables(
      null, schemaPattern, tablePattern, null)) { resultSet =>
      val rows = rowsWithRequiredColumns(
        resultSet, Set("TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE"))
      rows.flatMap { row =>
        val actualSchema = requiredString(row, "TABLE_SCHEM", "table schema")
        val actualTable = requiredString(row, "TABLE_NAME", "table name")
        val exact = actualSchema == schema && table.forall(_ == actualTable)
        Option.when(exact)(TableMetadata(
          catalog = logicalCatalog,
          schema = actualSchema,
          name = actualTable,
          tableType = requiredString(row, "TABLE_TYPE", "table type"),
          comment = optionalString(row, "REMARKS")))
      }.sortBy(_.name)
    }
  }

  private def readColumns(
    metadata: DatabaseMetaData,
    schema: String,
    table: String
  ): Seq[ColumnMetadata] = try {
    val schemaPattern = escapeMetadataPattern(metadata, schema)
    val tablePattern = escapeMetadataPattern(metadata, table)
    Using.resource(metadata.getColumns(null, schemaPattern, tablePattern, "%")) { resultSet =>
      val rows = rowsWithRequiredColumns(resultSet, Set(
        "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "TYPE_NAME", "NULLABLE", "ORDINAL_POSITION"))
      val columns = rows.flatMap { row =>
        val actualSchema = requiredString(row, "TABLE_SCHEM", "column schema")
        val actualTable = requiredString(row, "TABLE_NAME", "column table")
        Option.when(actualSchema == schema && actualTable == table) {
          val nullableValue = optionalInt(row, "NULLABLE", "column nullable")
          val (nullable, properties) = nullableValue match {
            case Some(DatabaseMetaData.columnNoNulls) => false -> Map.empty[String, String]
            case Some(DatabaseMetaData.columnNullable) => true -> Map.empty[String, String]
            case Some(DatabaseMetaData.columnNullableUnknown) | None =>
              true -> Map("hiveNullable" -> "unknown")
            case Some(other) => mapping(s"Invalid Hive NULLABLE value '$other' for '$schema.$table'")
          }
          val ordinal = requiredInt(row, "ORDINAL_POSITION", "column ordinal")
          if (ordinal <= 0) mapping(
            s"Invalid Hive ORDINAL_POSITION '$ordinal' for '$schema.$table'")
          ColumnMetadata(
            name = requiredString(row, "COLUMN_NAME", "column name"),
            dataType = columnDataType(row, schema, table),
            nullable = nullable,
            comment = optionalString(row, "REMARKS"),
            ordinalPosition = ordinal,
            defaultValue = None,
            properties = properties)
        }
      }.sortBy(column => (column.ordinalPosition, column.name))
      val duplicateOrdinal = columns.groupBy(_.ordinalPosition)
        .collectFirst { case (ordinal, values) if values.size > 1 => ordinal }
      duplicateOrdinal.foreach { ordinal =>
        mapping(s"Duplicate Hive ORDINAL_POSITION '$ordinal' for '$schema.$table'")
      }
      columns
    }
  } catch {
    // Hive 3.1.3 may omit SQLState when GetColumnsOperation wraps an
    // authorization failure. The JDBC driver reconstructs the exact remote
    // HiveAccessControlException from TStatus.infoMessages. When that server
    // class is absent from the standalone JDBC classpath, HiveSQLException
    // reconstructs an exact RuntimeException class-name marker instead.
    case sql: SQLException if isSqlStandardPermission(sql) || isHive42ColumnsPermission(sql) =>
      throw new MetadataProviderException(MetadataPermissionError, externalMessage(sql), sql)
  }

  private def isHive42ColumnsPermission(error: SQLException): Boolean =
    throwableGraph(error).exists {
      case sql: SQLException => Option(sql.getMessage).exists { message =>
        message.startsWith("org.apache.hive.service.cli.HiveSQLException: Permission denied: Principal [") &&
          message.contains("] does not have following privileges for operation GET_COLUMNS [")
      }
      case _ => false
    }

  private def isSqlStandardPermission(error: SQLException): Boolean =
    throwableGraph(error).exists(isSqlStandardPermissionNode)

  private def isSqlStandardPermissionNode(error: Throwable): Boolean = error match {
    case value if value.getClass.getName == HiveAccessControlExceptionClass => true
    case value: RuntimeException if Option(value.getMessage)
      .exists(_.startsWith(HiveAccessControlExceptionClass + ":")) => true
    case _ => false
  }

  private case class JdbcRow(values: Map[String, JdbcValue])
  private case class JdbcValue(value: AnyRef, sqlNull: Boolean)

  private def rowsWithRequiredColumns(
    resultSet: ResultSet,
    required: Set[String]
  ): Seq[JdbcRow] = {
    val resultMetadata = resultSet.getMetaData
    if (resultMetadata == null) mapping("Hive metadata result has no result schema")
    val columns = (1 to resultMetadata.getColumnCount).map { index =>
      val label = Option(resultMetadata.getColumnLabel(index))
        .orElse(Option(resultMetadata.getColumnName(index)))
        .map(_.trim.toUpperCase(Locale.ROOT)).filter(_.nonEmpty)
        .getOrElse(mapping(s"Hive metadata result column $index has no label"))
      label -> index
    }
    val duplicate = columns.groupBy(_._1).collectFirst {
      case (label, matches) if matches.size > 1 => label
    }
    duplicate.foreach(label => mapping(s"Hive metadata result has duplicate column '$label'"))
    val byLabel = columns.toMap
    val missing = required.diff(byLabel.keySet).toSeq.sorted
    if (missing.nonEmpty) mapping(
      s"Hive metadata result is missing required columns: ${missing.mkString(", ")}")

    val rows = ListBuffer.empty[JdbcRow]
    while (resultSet.next()) {
      val values = byLabel.map { case (label, index) =>
        try {
          val value = resultSet.getObject(index)
          label -> JdbcValue(value, resultSet.wasNull())
        } catch {
          case sql: SQLException if isDataMappingFailure(sql) =>
            mapping(s"Hive metadata column '$label' contains an invalid JDBC value", sql)
        }
      }
      rows += JdbcRow(values)
    }
    rows.toSeq
  }

  private def requiredString(row: JdbcRow, label: String, field: String): String = {
    val cell = row.values(label)
    if (cell.sqlNull || cell.value == null) mapping(s"Hive metadata $field is SQL NULL")
    val value = cell.value match {
      case text: String => text
      case other => mapping(
        s"Hive metadata $field has unsupported value type '${other.getClass.getName}'")
    }
    if (value.isEmpty) mapping(s"Hive metadata $field is empty")
    value
  }

  private def optionalString(row: JdbcRow, label: String): String = row.values.get(label) match {
    case None => ""
    case Some(cell) if cell.sqlNull || cell.value == null => ""
    case Some(JdbcValue(text: String, _)) => text
    case Some(cell) => mapping(
      s"Hive metadata optional column '$label' has unsupported value type " +
        s"'${cell.value.getClass.getName}'")
  }

  private def requiredInt(row: JdbcRow, label: String, field: String): Int = {
    val cell = row.values(label)
    if (cell.sqlNull || cell.value == null) mapping(s"Hive metadata $field is SQL NULL")
    cell.value match {
      case value: java.lang.Byte => value.intValue()
      case value: java.lang.Short => value.intValue()
      case value: java.lang.Integer => value.intValue()
      case value: java.lang.Long if value.longValue() >= Int.MinValue &&
        value.longValue() <= Int.MaxValue => value.intValue()
      case other => mapping(
        s"Hive metadata $field has unsupported value type '${other.getClass.getName}'")
    }
  }

  private def optionalInt(row: JdbcRow, label: String, field: String): Option[Int] = {
    val cell = row.values(label)
    if (cell.sqlNull || cell.value == null) None
    else Some(requiredInt(row, label, field))
  }

  private def columnDataType(row: JdbcRow, schema: String, table: String): String = {
    val typeName = requiredString(row, "TYPE_NAME", "column type")
    if (!typeName.equalsIgnoreCase("DECIMAL") || typeName.contains("(")) typeName
    else {
      val precision = optionalQualifierInt(row, "COLUMN_SIZE", "decimal precision")
      val scale = optionalQualifierInt(row, "DECIMAL_DIGITS", "decimal scale")
      (precision, scale) match {
        case (Some(valuePrecision), Some(valueScale))
          if valuePrecision > 0 && valueScale >= 0 && valueScale <= valuePrecision =>
          s"$typeName($valuePrecision,$valueScale)"
        case _ => mapping(
          s"Invalid Hive decimal qualifiers for '$schema.$table': precision=$precision, scale=$scale")
      }
    }
  }

  private def optionalQualifierInt(row: JdbcRow, label: String, field: String): Option[Int] =
    row.values.get(label) match {
      case None => None
      case Some(cell) if cell.sqlNull || cell.value == null => None
      case Some(_) => Some(requiredInt(row, label, field))
    }

  private def escapeMetadataPattern(metadata: DatabaseMetaData, value: String): String = {
    val escape = Option(metadata.getSearchStringEscape).filter(_.nonEmpty).getOrElse("\\")
    value.replace(escape, escape + escape)
      .replace("%", escape + "%")
      .replace("_", escape + "_")
  }

  private def validateIdentifier(value: String, field: String): String =
    try SQLIdentifier.validateIdentifier(value, field)
    catch {
      case error: IllegalArgumentException => throw new MetadataProviderException(
        MetadataInvalidRequestError, error.getMessage, error)
    }

  private def requireCatalog(catalog: String): Unit =
    if (catalog != logicalCatalog) throw new MetadataProviderException(
      MetadataNotFoundError,
      s"Catalog '$catalog' is not bound to HiveServer2 provider '$logicalCatalog'")

  private def withConnection[T](operation: Connection => T): T =
    try Using.resource(connectionPools.getOrCreateDataSource(HiveEngine).getConnection)(operation)
    catch {
      case error: MetadataProviderException => throw error
      case NonFatal(error) => throw classifyFailure(error)
    }

  private def classifyFailure(error: Throwable): MetadataProviderException = {
    val graph = throwableGraph(error)
    val errorClass = if (graph.exists {
      case _: SQLInvalidAuthorizationSpecException => true
      case sql: SQLException =>
        Option(sql.getSQLState).exists(_.startsWith("28")) ||
          Option(sql.getMessage).exists(_.contains("Error validating the login"))
      case _ => false
    }) MetadataAuthenticationError
    else if (graph.exists(isSqlStandardPermissionNode)) MetadataPermissionError
    else if (graph.exists {
      case sql: SQLException => Option(sql.getSQLState).contains("42S02")
      case _ => false
    }) MetadataNotFoundError
    else if (graph.exists {
      case _: SQLDataException => true
      case sql: SQLException => Option(sql.getSQLState).exists(_.startsWith("22"))
      case _ => false
    }) MetadataMappingError
    // Hive uses 42000 for many unrelated server failures. It is not permission
    // evidence, but it must remain fail closed even when a JDBC/Hikari wrapper
    // adds a broad transport SQLState such as 08S01.
    else if (graph.exists {
      case sql: SQLException => Option(sql.getSQLState).exists(_.startsWith("42"))
      case _ => false
    }) MetadataUnknownError
    else if (graph.exists {
      case _: SQLTimeoutException | _: SocketTimeoutException => true
      case _ => false
    }) MetadataTimeoutError
    else if (graph.exists {
      case _: ConnectException | _: UnknownHostException => true
      case sql: SQLException => Option(sql.getSQLState)
        .exists(state => state == "08S01" || state == "08001")
      case _ => false
    }) MetadataNetworkError
    else if (graph.exists {
      case _: SQLNonTransientConnectionException | _: SQLTransientConnectionException => true
      case sql: SQLException => Option(sql.getSQLState).exists(_.startsWith("08"))
      case _ => false
    }) MetadataUnavailableError
    else MetadataUnknownError
    new MetadataProviderException(errorClass, externalMessage(error), error)
  }

  private def throwableGraph(error: Throwable): Seq[Throwable] = {
    val result = ListBuffer.empty[Throwable]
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

  private def isDataMappingFailure(error: SQLException): Boolean =
    error.isInstanceOf[SQLDataException] || Option(error.getSQLState).exists(_.startsWith("22"))

  private def mapping[T](message: String, cause: Throwable = null): T =
    throw new MetadataProviderException(MetadataMappingError, message, cause)

  private def externalMessage(error: Throwable): String = {
    val message = Option(error.getMessage).filter(_.nonEmpty)
      .getOrElse(error.getClass.getSimpleName)
    JdbcUrlPattern.replaceAllIn(message, "jdbc:***")
  }

  private val HiveAccessControlExceptionClass =
    "org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAccessControlException"
  // Once a JDBC URI is present, redact the rest of that line. JDBC property
  // values are driver-specific and may contain whitespace, so token-based
  // redaction can expose a suffix containing credentials.
  private val JdbcUrlPattern = "(?i)jdbc:[^\\r\\n]*".r
}
