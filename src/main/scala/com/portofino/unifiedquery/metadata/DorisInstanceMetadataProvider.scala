package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.connector.{ClickHouseMetadataClient, ConnectionPools, DorisEngine}

import java.sql.{Connection, ResultSet, SQLException}
import java.util.{Arrays, Locale}
import scala.collection.mutable.ListBuffer
import scala.util.Using
import scala.util.control.NonFatal

/** Opt-in Doris instance metadata backed only by user-facing SHOW statements. */
class DorisInstanceMetadataProvider(
  connectionPools: ConnectionPools,
  logicalCatalog: String,
  initialDatabase: String = ""
) extends MetadataProvider {

  import DorisInstanceMetadataProvider._

  MetadataEngines.validateCatalog(logicalCatalog)

  override val source: MetadataSource = JdbcMetadataSource
  override val engine: String = DorisEngine.name

  override def listCatalogs(): Seq[CatalogMetadata] = Seq(CatalogMetadata(
    name = logicalCatalog,
    catalogType = DirectCatalogMetadata.catalogType,
    provider = engine,
    properties = getCatalogProperties(logicalCatalog)))

  private[metadata] def listDorisCatalogs(): Seq[DorisCatalogMetadata] =
    query("SHOW CATALOGS").map { row =>
      DorisCatalogMetadata(
        validateSegment(requiredString(row.get("catalogname"), "SHOW CATALOGS CatalogName"), "catalog"),
        requiredString(row.get("type"), "SHOW CATALOGS Type"))
    }.sortBy(_.name)

  private[metadata] def listDorisDatabases(catalog: String): Seq[SchemaMetadata] =
    query(s"SHOW DATABASES FROM ${quoteSegment(catalog, "catalog")}").map { row =>
      SchemaMetadata(catalog, validateSegment(requiredString(row.first, "SHOW DATABASES name"), "database"))
    }.sortWith { (left, right) =>
      // Use the same database order as Python and Go before applying a lookup limit.
      Arrays.compare(left.name.codePoints().toArray, right.name.codePoints().toArray) < 0
    }

  private[metadata] def listDorisTables(catalog: String, database: String): Seq[DorisTableReference] = {
    val qualifiedDatabase = s"${quoteSegment(catalog, "catalog")}.${quoteSegment(database, "database")}"
    query(s"SHOW TABLES FROM $qualifiedDatabase").map { row =>
      val name = requiredString(row.first, "SHOW TABLES name")
      DorisTableReference(catalog, database, name, s"$qualifiedDatabase.${quoteSegment(name, "table")}")
    }.sortBy(_.name)
  }

  private[metadata] def findDorisTables(
    catalog: String,
    table: String,
    database: Option[String],
    maxResults: Int
  ): DorisTableLookup = {
    validateSegment(table, "table")
    if (maxResults < 0)
      throw new MetadataProviderException(MetadataInvalidRequestError, "maxResults must be nonnegative")
    val databases = database.fold(listDorisDatabases(catalog).map(_.name))(Seq(_))
    val matches = databases.iterator.flatMap(db => listDorisTables(catalog, db)).filter(_.name == table)
    val result = if (maxResults == 0) matches.toVector else matches.take(maxResults).toVector
    DorisTableLookup(result, matches.hasNext)
  }

  override def listSchemas(
    catalog: String,
    includeSystemSchemas: Boolean
  ): Seq[SchemaMetadata] = {
    requireCatalog(catalog)
    query("SHOW DATABASES FROM `internal`").map { row =>
      val name = requiredString(row.first, "SHOW DATABASES name")
      validateSegment(name, "database")
      SchemaMetadata(logicalCatalog, name)
    }.filter(schema => includeSystemSchemas || !SystemSchemaRules.isSystem(engine, schema.name))
      .sortBy(_.name)
  }

  override def listTables(catalog: String, schema: String): Seq[TableMetadata] = {
    requireCatalog(catalog)
    val tables = rawTables(catalog, schema)
    tables.map(table => table.copy(comment = loadComment(table)))
  }

  override def loadTable(catalog: String, schema: String, table: String): TableMetadata = {
    requireCatalog(catalog)
    val safeSchema = validateSegment(schema, "database")
    val safeTable = validateSegment(table, "table")
    val tableInfo = rawTables(catalog, safeSchema).find(_.name == safeTable).getOrElse(
      throw new MetadataProviderException(MetadataNotFoundError,
        s"Table '$safeSchema.$safeTable' does not exist"))
    val columnRows = query(
      s"SHOW FULL COLUMNS FROM ${qualifiedName(safeSchema, safeTable)}")
    if (columnRows.isEmpty)
      throw mapping(s"SHOW FULL COLUMNS returned no columns for '$safeSchema.$safeTable'")
    val columns = columnRows.zipWithIndex.map { case (row, index) => mapColumn(row, index + 1) }
    tableInfo.copy(comment = loadComment(tableInfo), columns = columns)
  }

  override def listDatabasePrivileges(catalog: String): Seq[DatabasePrivilegeMetadata] = {
    requireCatalog(catalog)
    val databases = listSchemas(catalog, includeSystemSchemas = false).map(_.name)
    val rows = query("SHOW GRANTS")
    if (rows.size != 1)
      throw mapping(s"SHOW GRANTS returned ${rows.size} rows; expected exactly one")
    DorisInstanceMetadataProvider.databasePrivileges(catalog, databases, rows.head)
  }

  override def getCatalogProperties(catalog: String): Map[String, String] = {
    requireCatalog(catalog)
    DirectCatalogMetadata.properties(engine, initialDatabase, "sql")
  }

  private def rawTables(catalog: String, schema: String): Seq[TableMetadata] = {
    val safeSchema = validateSegment(schema, "database")
    query(s"SHOW FULL TABLES FROM ${qualifiedDatabase(safeSchema)}").map { row =>
      val name = validateSegment(requiredString(row.first, "SHOW FULL TABLES name"), "table")
      val nativeType = requiredString(row.get("table_type"), "SHOW FULL TABLES Table_type")
      val properties = Seq(
        "dorisNativeTableType" -> Some(nativeType),
        "dorisInvertedIndexStorageFormat" -> optionalString(row.get("inverted_index_storage_format"))
      ).collect { case (key, Some(value)) if value.nonEmpty => key -> value }.toMap
      TableMetadata(
        catalog = catalog,
        schema = safeSchema,
        name = name,
        tableType = normalizedTableType(nativeType),
        storageFormat = optionalString(row.get("storage_format")).filter(_.nonEmpty),
        properties = properties)
    }.sortBy(_.name)
  }

  private def mapColumn(row: DorisRow, ordinal: Int): ColumnMetadata = {
    val name = validateSegment(requiredString(row.get("field"), "SHOW FULL COLUMNS Field"), "column")
    val nativeType = requiredString(row.get("type"), "SHOW FULL COLUMNS Type")
    val nullable = requiredString(row.get("null"), "SHOW FULL COLUMNS Null").toUpperCase(Locale.ROOT) match {
      case "YES" => true
      case "NO" => false
      case other => throw mapping(s"Unsupported Doris nullable value '$other' for column '$name'")
    }
    val properties = Seq(
      "dorisNativeType" -> Some(nativeType),
      "dorisColumnKey" -> optionalString(row.get("key")),
      "extra" -> optionalString(row.get("extra"))
    ).collect { case (key, Some(value)) if value.nonEmpty => key -> value }.toMap
    ColumnMetadata(
      name = name,
      dataType = normalizeType(nativeType),
      nullable = nullable,
      comment = optionalString(row.get("comment")).getOrElse(""),
      ordinalPosition = ordinal,
      defaultValue = row.get("default").flatMap(value => Option(value).map(_.toString)),
      isPrimaryKey = false,
      properties = properties)
  }

  private def loadComment(table: TableMetadata): String = {
    val isView = table.tableType.equalsIgnoreCase("VIEW")
    val operation = if (isView) "VIEW" else "TABLE"
    val column = if (isView) "create view" else "create table"
    val rows = try query(s"SHOW CREATE $operation ${qualifiedName(table.schema, table.name)}")
    catch {
      case error: MetadataProviderException
          if isView && isViewCommentPermissionFailure(error) => return ""
    }
    if (rows.size != 1)
      throw mapping(s"SHOW CREATE $operation returned ${rows.size} rows; expected exactly one")
    val ddl = requiredString(rows.head.get(column), s"SHOW CREATE $operation $column")
    ClickHouseMetadataClient.extractTableComment(ddl).getOrElse("")
  }

  private def query(sql: String): Seq[DorisRow] = withConnection { connection =>
    Using.resource(connection.createStatement()) { statement =>
      Using.resource(statement.executeQuery(sql)) { resultSet =>
        val result = ListBuffer.empty[DorisRow]
        while (resultSet.next()) result += DorisRow.from(resultSet)
        result.toSeq
      }
    }
  }

  private def withConnection[T](operation: Connection => T): T =
    try Using.resource(connectionPools.getOrCreateDataSource(DorisEngine).getConnection)(operation)
    catch {
      case error: MetadataProviderException => throw error
      case NonFatal(error) => throw classifyDorisError(error)
    }

  private def classifyDorisError(error: Throwable): MetadataProviderException =
    sqlException(error) match {
      case Some(sql) if sql.getErrorCode == 1045 =>
        new MetadataProviderException(MetadataAuthenticationError, safeMessage(sql), error)
      case Some(sql) if Set(1044, 1142, 1227).contains(sql.getErrorCode) =>
        new MetadataProviderException(MetadataPermissionError, safeMessage(sql), error)
      case Some(sql) if Set(1049, 1146).contains(sql.getErrorCode) =>
        new MetadataProviderException(MetadataNotFoundError, safeMessage(sql), error)
      case _ => MetadataErrors.classify(error)
    }

  private def isViewCommentPermissionFailure(error: Throwable): Boolean =
    sqlException(error).exists { sql =>
      val accessDenied = sql.getErrorCode == 1142 && sql.getSQLState == "42000"
      val wrappedAccessDenied = sql.getErrorCode == 1105 && sql.getSQLState == "HY000" &&
        Option(sql.getMessage).exists(_.startsWith(
          "errCode = 2, detailMessage = SHOW CREATE TABLE command denied to user '"))
      accessDenied || wrappedAccessDenied
    }

  private def sqlException(error: Throwable): Option[SQLException] = {
    var current: Throwable = error
    while (current != null) {
      current match {
        case sql: SQLException => return Some(sql)
        case _ => current = current.getCause
      }
    }
    None
  }

  private def requireCatalog(catalog: String): Unit =
    if (catalog != logicalCatalog)
      throw new MetadataProviderException(MetadataNotFoundError,
        s"Catalog '$catalog' is not bound to Doris provider '$logicalCatalog'")

  private def safeMessage(error: Throwable): String =
    Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)

  override def close(): Unit = ()
}

private[metadata] case class DorisRow private (values: Vector[(String, AnyRef)]) {
  def get(name: String): Option[AnyRef] =
    values.collectFirst { case (key, value) if key == name.toLowerCase(Locale.ROOT) => value }
  def first: Option[AnyRef] = values.headOption.map(_._2)
}

private[metadata] object DorisRow {
  def from(resultSet: ResultSet): DorisRow = {
    val metadata = resultSet.getMetaData
    val values = (1 to metadata.getColumnCount).map { index =>
      metadata.getColumnLabel(index).toLowerCase(Locale.ROOT) -> resultSet.getObject(index)
    }.toVector
    DorisRow(values)
  }

  def apply(values: (String, AnyRef)*): DorisRow =
    new DorisRow(values.map { case (key, value) => key.toLowerCase(Locale.ROOT) -> value }.toVector)
}

private[metadata] object DorisInstanceMetadataProvider {
  private val Decimal = "(?i)^decimal(?:v3)?\\s*\\((\\d+)\\s*,\\s*(\\d+)\\)$".r
  private val DateTime = "(?i)^datetime(?:v2)?(?:\\((\\d+)\\))?$".r
  private val CharType = "(?i)^(char|varchar)\\s*\\((\\d+)\\)$".r
  private val IntegerType = "(?i)^(tinyint|smallint|int|integer|bigint)(?:\\(\\d+\\))?$".r

  def canonicalEngine(value: String): String = MetadataEngines.canonical(value)

  def quoteSegment(value: String, field: String): String =
    s"`${validateSegment(value, field).replace("`", "``")}`"

  def qualifiedDatabase(database: String): String =
    s"${quoteSegment("internal", "catalog")}.${quoteSegment(database, "database")}"

  def qualifiedName(database: String, table: String): String =
    s"${qualifiedDatabase(database)}.${quoteSegment(table, "table")}"

  def validateSegment(value: String, field: String): String = {
    if (value == null || value.isEmpty)
      throw new MetadataProviderException(MetadataInvalidRequestError, s"$field must not be empty")
    if (value.exists(char => char == '\u0000' || Character.isISOControl(char)))
      throw new MetadataProviderException(MetadataInvalidRequestError,
        s"invalid control character in Doris $field")
    value
  }

  def normalizeType(value: String): String = value.trim match {
    case text if text.equalsIgnoreCase("boolean") => "boolean"
    case text if text.equalsIgnoreCase("tinyint(1)") => "boolean"
    case IntegerType(kind) => kind.toLowerCase(Locale.ROOT) match {
      case "tinyint" => "byte"
      case "smallint" => "short"
      case "int" | "integer" => "integer"
      case "bigint" => "long"
    }
    case text if text.equalsIgnoreCase("float") => "float"
    case text if text.equalsIgnoreCase("double") => "double"
    case Decimal(precision, scale) => s"decimal($precision,$scale)"
    case text if text.equalsIgnoreCase("date") => "date"
    case DateTime(null) => "timestamp(0)"
    case DateTime(precision) => s"timestamp($precision)"
    case CharType(kind, length) => s"${kind.toLowerCase(Locale.ROOT)}($length)"
    case text if text.equalsIgnoreCase("string") || text.equalsIgnoreCase("text") => "string"
    case other => other
  }

  def normalizedTableType(value: String): String = value.trim.toUpperCase(Locale.ROOT) match {
    case "BASE TABLE" => "TABLE"
    case other => other
  }

  def databasePrivileges(
    catalog: String,
    databases: Seq[String],
    row: DorisRow
  ): Seq[DatabasePrivilegeMetadata] = {
    val global = privilegeTokens(requiredGrantColumn(row, "globalprivs"), "GlobalPrivs")
    val catalogGrants = scopedPrivileges(requiredGrantColumn(row, "catalogprivs"), "CatalogPrivs")
    val databaseGrants = scopedPrivileges(requiredGrantColumn(row, "databaseprivs"), "DatabasePrivs")
    val globalSelect = global.contains("SELECT_PRIV") || global.contains("ADMIN_PRIV")
    val globalLoad = global.contains("LOAD_PRIV") || global.contains("ADMIN_PRIV")
    val catalogByScope = catalogGrants.groupMapReduce(_._1.toLowerCase(Locale.ROOT))(_._2)(_ ++ _)
    val internal = catalogByScope.getOrElse("internal", Set.empty)
    val byDatabase = databaseGrants.groupMapReduce(_._1)(_._2)(_ ++ _)

    databases.sorted.map { database =>
      val scoped = byDatabase.getOrElse(s"internal.$database", Set.empty)
      val canSelect = globalSelect || internal.contains("SELECT_PRIV") || scoped.contains("SELECT_PRIV")
      val canLoad = globalLoad || internal.contains("LOAD_PRIV") || scoped.contains("LOAD_PRIV")
      DatabasePrivilegeMetadata(
        catalog = catalog,
        name = database,
        canSelect = Some(canSelect),
        canInsert = Some(canLoad),
        canUpdate = Some(canSelect && canLoad),
        canDelete = Some(canLoad),
        canCreateTable = None,
        canCreateDistributedTable = None)
    }
  }

  private def requiredGrantColumn(row: DorisRow, name: String): Option[AnyRef] = {
    if (!row.values.exists(_._1 == name)) throw mapping(s"SHOW GRANTS is missing required column '$name'")
    row.get(name)
  }

  private def privilegeTokens(value: Option[AnyRef], field: String): Set[String] =
    grantText(value) match {
      case None => Set.empty
      case Some(text) => splitTokens(text, field)
    }

  private def scopedPrivileges(value: Option[AnyRef], field: String): Seq[(String, Set[String])] =
    grantText(value) match {
      case None => Seq.empty
      case Some(text) => text.split(";", -1).toSeq.map { entry =>
        val trimmed = entry.trim
        val separator = trimmed.lastIndexOf(": ")
        if (separator <= 0 || separator + 2 >= trimmed.length)
          throw mapping(s"Malformed $field scope entry")
        val scope = trimmed.substring(0, separator).trim
        if (scope.isEmpty) throw mapping(s"Malformed $field scope entry")
        scope -> splitTokens(trimmed.substring(separator + 2), field)
      }
    }

  private def splitTokens(value: String, field: String): Set[String] = {
    val tokens = value.split(",", -1).toSeq.map(_.trim)
    if (tokens.exists(_.isEmpty)) throw mapping(s"Malformed $field privilege token")
    tokens.map(_.toUpperCase(Locale.ROOT)).toSet
  }

  private def grantText(value: Option[AnyRef]): Option[String] = value.flatMap(Option(_))
    .map(_.toString.trim).filter(text => text.nonEmpty && !text.equalsIgnoreCase("NULL"))

  private[metadata] def requiredString(value: Option[AnyRef], field: String): String =
    value.flatMap(Option(_)).map(_.toString).filter(_.nonEmpty)
      .getOrElse(throw mapping(s"$field is missing or empty"))

  private[metadata] def optionalString(value: Option[AnyRef]): Option[String] =
    value.flatMap(Option(_)).map(_.toString)

  private[metadata] def mapping(message: String): MetadataProviderException =
    new MetadataProviderException(MetadataMappingError, message)
}
