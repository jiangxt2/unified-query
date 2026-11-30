package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.connector.{ConnectionPools, DorisEngine, Engine, MySQLEngine}
import com.portofino.unifiedquery.utils.SQLIdentifier

import java.sql.{Connection, DatabaseMetaData, ResultSet, ResultSetMetaData, SQLException, SQLDataException, Types}
import scala.collection.mutable.ListBuffer
import scala.util.control.NonFatal
import scala.util.Using

/**
 * Read-only JDBC metadata provider. It deliberately uses DatabaseMetaData instead
 * of accepting caller supplied SQL and reuses the project's ConnectionPools.
 */
class JdbcMetadataProvider(
  connectionPools: ConnectionPools,
  jdbcEngine: Engine,
  logicalCatalog: String,
  physicalCatalog: Option[String] = None,
  defaultSchema: Option[String] = None,
  closePoolsOnClose: Boolean = false,
  metadataScope: JdbcMetadataScope = JdbcMetadataScope.Legacy
) extends MetadataProvider {

  MetadataEngines.validateCatalog(logicalCatalog)

  override val source: MetadataSource = JdbcMetadataSource
  override val engine: String = jdbcEngine.name
  private val usesCatalogAsSchema = jdbcEngine == MySQLEngine || jdbcEngine == DorisEngine
  private val effectiveMetadataScope = metadataScope match {
    case JdbcMetadataScope.Legacy if jdbcEngine == MySQLEngine => JdbcMetadataScope.MySqlInstance
    case JdbcMetadataScope.Legacy if jdbcEngine.name == "postgresql" =>
      JdbcMetadataScope.PostgreSqlDatabase
    case value => value
  }
  private val expandedScope = effectiveMetadataScope != JdbcMetadataScope.Legacy

  override def listCatalogs(): Seq[CatalogMetadata] = Seq(CatalogMetadata(
    name = logicalCatalog,
    catalogType = DirectCatalogMetadata.catalogType,
    provider = jdbcEngine.name,
    properties = getCatalogProperties(logicalCatalog)
  ))

  override def listSchemas(
    catalog: String,
    includeSystemSchemas: Boolean
  ): Seq[SchemaMetadata] = {
    requireCatalog(catalog)
    if (effectiveMetadataScope == JdbcMetadataScope.MySqlInstance) {
      withConnection { connection =>
        readMySqlSchemaNames(connection, includeSystemSchemas)
          .map(SchemaMetadata(logicalCatalog, _))
      }
    } else if (effectiveMetadataScope == JdbcMetadataScope.PostgreSqlDatabase) {
      withConnection { connection =>
        readPostgreSqlSchemaNames(connection, includeSystemSchemas)
          .map(SchemaMetadata(logicalCatalog, _))
      }
    } else defaultSchema match {
      case Some(schema) => Seq(SchemaMetadata(logicalCatalog, schema))
      case None => withConnection { connection =>
        val metadata = connection.getMetaData
        val names = if (usesCatalogAsSchema) {
          Seq(requireMySqlSchema(connection))
        } else {
          readStrings(metadata.getSchemas(physicalCatalog.orNull, null), "TABLE_SCHEM")
        }
        names.filter(schema => includeSystemSchemas || !SystemSchemaRules.isSystem(engine, schema))
          .distinct.sorted.map(SchemaMetadata(logicalCatalog, _))
      }
    }
  }

  override def listTables(catalog: String, schema: String): Seq[TableMetadata] = {
    requireCatalog(catalog)
    require(schema.nonEmpty, "schema must not be empty")
    if (expandedScope) {
      val safeSchema = metadataName(schema, "schema")
      return withConnection { connection => readExpandedTables(connection, safeSchema) }
    }
    withConnection { connection =>
      requireMySqlSchema(connection, schema)
      val metadata = connection.getMetaData
      val (jdbcCatalog, jdbcSchema) = jdbcScope(schema)
      Using.resource(metadata.getTables(jdbcCatalog, jdbcSchema, "%", Array("TABLE", "VIEW"))) { resultSet =>
        val tables = ListBuffer.empty[TableMetadata]
        while (resultSet.next()) {
          tables += TableMetadata(
            catalog = logicalCatalog,
            schema = schema,
            name = resultSet.getString("TABLE_NAME"),
            tableType = Option(resultSet.getString("TABLE_TYPE")).getOrElse("TABLE"),
            comment = Option(resultSet.getString("REMARKS")).getOrElse("")
          )
        }
        tables.toSeq.sortBy(_.name)
      }
    }
  }

  override def loadTable(catalog: String, schema: String, table: String): TableMetadata = {
    requireCatalog(catalog)
    if (expandedScope) {
      return loadExpandedTable(metadataName(schema, "schema"), metadataName(table, "table"))
    }
    val safeSchema = SQLIdentifier.validateIdentifier(schema, "schema")
    val safeTable = SQLIdentifier.validateIdentifier(table, "table")
    withConnection { connection =>
      requireMySqlSchema(connection, safeSchema)
      val metadata = connection.getMetaData
      val (jdbcCatalog, jdbcSchema) = jdbcScope(safeSchema)
      val tablePattern = escapeMetadataPattern(metadata, safeTable)
      val tableInfo = Using.resource(metadata.getTables(
        jdbcCatalog, jdbcSchema, tablePattern, Array("TABLE", "VIEW"))) { rs =>
        var result: Option[(String, String)] = None
        while (rs.next() && result.isEmpty) {
          if (matchesExactTable(rs, safeSchema, safeTable))
            result = Some(
              Option(rs.getString("TABLE_TYPE")).getOrElse("TABLE") ->
                Option(rs.getString("REMARKS")).getOrElse(""))
        }
        result.getOrElse(throw new MetadataProviderException(MetadataNotFoundError,
          s"Table '$safeSchema.$safeTable' does not exist"))
      }

      val primaryKeys = Using.resource(metadata.getPrimaryKeys(
        jdbcCatalog, jdbcSchema, safeTable)) { rs =>
        val result = scala.collection.mutable.Set.empty[String]
        while (rs.next()) {
          Option(rs.getString("COLUMN_NAME")).foreach(result += _)
        }
        result.toSet
      }

      val columns = Using.resource(metadata.getColumns(
        jdbcCatalog, jdbcSchema, tablePattern, "%")) { rs =>
        val result = ListBuffer.empty[ColumnMetadata]
        while (rs.next()) {
          if (matchesExactTable(rs, safeSchema, safeTable)) {
            val columnName = rs.getString("COLUMN_NAME")
            val typeCode = rs.getInt("DATA_TYPE")
            val properties = Map(
              "jdbcType" -> typeCode.toString,
              "typeName" -> Option(rs.getString("TYPE_NAME")).getOrElse(""),
              "columnSize" -> safeInt(rs, "COLUMN_SIZE").toString,
              "decimalDigits" -> safeInt(rs, "DECIMAL_DIGITS").toString,
              "autoIncrement" -> safeString(rs, "IS_AUTOINCREMENT"),
              "generated" -> safeString(rs, "IS_GENERATEDCOLUMN")
            )

            result += ColumnMetadata(
              name = columnName,
              dataType = Option(rs.getString("TYPE_NAME")).filter(_.nonEmpty)
                .getOrElse(jdbcTypeName(typeCode)),
              nullable = rs.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls,
              comment = Option(rs.getString("REMARKS")).getOrElse(""),
              ordinalPosition = rs.getInt("ORDINAL_POSITION"),
              defaultValue = Option(rs.getString("COLUMN_DEF")),
              isPrimaryKey = primaryKeys.contains(columnName),
              properties = properties
            )
          }
        }
        result.toSeq.sortBy(column => (column.ordinalPosition, column.name))
      }

      TableMetadata(
        catalog = logicalCatalog,
        schema = safeSchema,
        name = safeTable,
        tableType = tableInfo._1,
        comment = tableInfo._2,
        columns = columns,
        properties = databaseProperties(metadata)
      )
    }
  }

  override def getCatalogProperties(catalog: String): Map[String, String] = {
    requireCatalog(catalog)
    DirectCatalogMetadata.properties(
      jdbcEngine.name,
      physicalCatalog.orElse(defaultSchema).getOrElse(""),
      "sql")
  }

  override def listDatabasePrivileges(catalog: String): Seq[DatabasePrivilegeMetadata] = {
    requireCatalog(catalog)
    effectiveMetadataScope match {
      case JdbcMetadataScope.MySqlInstance => withConnection { connection =>
        val schemas = readMySqlSchemaNames(connection)
        val roles = readEnabledRoles(connection)
        val grants = readMySqlGrants(connection, roles)
        schemas.map { schema =>
          val effective = grants.effective(schema)
          DatabasePrivilegeMetadata(
            logicalCatalog,
            schema,
            canSelect = Some(effective.contains("SELECT")),
            canInsert = Some(effective.contains("INSERT")),
            canUpdate = Some(effective.contains("UPDATE")),
            canDelete = Some(effective.contains("DELETE")),
            canCreateTable = Some(effective.contains("CREATE")),
            canCreateDistributedTable = None
          )
        }
      }
      case JdbcMetadataScope.PostgreSqlDatabase => withConnection { connection =>
        readPostgreSqlPrivileges(connection).map { case (schema, canCreate) =>
          DatabasePrivilegeMetadata(
            logicalCatalog,
            schema,
            canCreateTable = Some(canCreate),
            canCreateDistributedTable = None
          )
        }
      }
      case JdbcMetadataScope.Legacy => listSchemas(catalog, includeSystemSchemas = false).map(schema =>
        DatabasePrivilegeMetadata(logicalCatalog, schema.name))
    }
  }

  private def jdbcScope(schema: String): (String, String) = {
    if (usesCatalogAsSchema) (schema, null)
    else (physicalCatalog.orNull, schema)
  }

  private def requireMySqlSchema(connection: Connection, requested: String = ""): String = {
    if (!usesCatalogAsSchema) return requested
    val configured = defaultSchema.orElse(physicalCatalog)
      .orElse(Option(connection.getCatalog).filter(_.nonEmpty))
    JdbcMetadataProvider.requireMySqlSchema(logicalCatalog, configured, requested)
  }

  private def escapeMetadataPattern(metadata: DatabaseMetaData, value: String): String =
    Option(metadata.getSearchStringEscape).filter(_.nonEmpty) match {
      case Some(escape) => value.replace(escape, escape + escape)
        .replace("%", escape + "%").replace("_", escape + "_")
      case None => value
    }

  private def matchesExactTable(resultSet: ResultSet, schema: String, table: String): Boolean = {
    val tableMatches = Option(resultSet.getString("TABLE_NAME")).contains(table)
    val schemaColumn = if (usesCatalogAsSchema) "TABLE_CAT" else "TABLE_SCHEM"
    tableMatches && Option(resultSet.getString(schemaColumn)).contains(schema)
  }

  private def databaseProperties(metadata: DatabaseMetaData): Map[String, String] = Map(
    "databaseProductName" -> metadata.getDatabaseProductName,
    "databaseProductVersion" -> metadata.getDatabaseProductVersion,
    "driverName" -> metadata.getDriverName,
    "driverVersion" -> metadata.getDriverVersion,
    "readOnly" -> metadata.isReadOnly.toString
  )

  private def readStrings(resultSet: ResultSet, column: String): Seq[String] =
    Using.resource(resultSet) { rs =>
      val result = ListBuffer.empty[String]
      while (rs.next()) Option(rs.getString(column)).filter(_.nonEmpty).foreach(result += _)
      result.toSeq
    }

  private def readMySqlSchemaNames(
    connection: Connection,
    includeSystemSchemas: Boolean = false
  ): Seq[String] =
    executeQuery(connection,
      "SHOW DATABASES",
      "MySQL SHOW DATABASES", Seq.empty) { rs =>
      val result = ListBuffer.empty[String]
      if (rs.getMetaData.getColumnCount < 1)
        throw mapping("MySQL SHOW DATABASES returned no columns")
      while (rs.next()) {
        val name = metadataName(
          Option(rs.getString(1)).filter(_.nonEmpty).getOrElse(
            throw mapping("MySQL SHOW DATABASES returned an empty schema name")),
          "MySQL schema name")
        if (includeSystemSchemas || !isSystemMySqlSchema(name)) result += name
      }
      result.toSeq.distinct.sorted
    }

  private def readPostgreSqlSchemaNames(
    connection: Connection,
    includeSystemSchemas: Boolean = false
  ): Seq[String] =
    executeQuery(connection,
      "SELECT schema_name AS schema_name FROM information_schema.schemata ORDER BY schema_name",
      "PostgreSQL schemata", Seq("schema_name")) { rs =>
      val result = ListBuffer.empty[String]
      while (rs.next()) {
        val name = metadataName(
          requiredString(rs, "schema_name", "PostgreSQL schema name"), "PostgreSQL schema name")
        if (includeSystemSchemas || !isSystemPostgreSqlSchema(name)) result += name
      }
      result.toSeq.distinct.sorted
    }

  private def readExpandedTables(
    connection: Connection,
    schema: String,
    table: Option[String] = None
  ): Seq[TableMetadata] = {
    if (effectiveMetadataScope == JdbcMetadataScope.MySqlInstance)
      return readMySqlExpandedTables(connection, schema, table)
    val (sql, parameter) = effectiveMetadataScope match {
      case JdbcMetadataScope.MySqlInstance => throw mapping("MySQL SHOW metadata path was not selected")
      case JdbcMetadataScope.PostgreSqlDatabase =>
        "SELECT t.table_name AS table_name, t.table_type AS table_type, " +
          "COALESCE(pg_catalog.obj_description(c.oid), '') AS table_comment, " +
          "'' AS table_engine, '' AS table_collation " +
          "FROM information_schema.tables t " +
          "LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = t.table_schema " +
          "LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.table_name " +
          "WHERE t.table_schema = ?" + table.map(_ => " AND t.table_name = ?").getOrElse("") +
          " ORDER BY t.table_name" -> (Seq(schema) ++ table.toSeq)
      case JdbcMetadataScope.Legacy => throw mapping("expanded metadata scope is not enabled")
    }
    executeQuery(connection, sql, "metadata tables",
      Seq("table_name", "table_type", "table_comment", "table_engine", "table_collation"), parameter) { rs =>
      val result = ListBuffer.empty[TableMetadata]
      while (rs.next()) {
        val name = metadataName(requiredString(rs, "table_name", "table name"), "table name")
        val rawType = requiredString(rs, "table_type", "table type").trim
        normalizedTableType(rawType).foreach { tableType =>
          val properties = Map("nativeTableType" -> rawType) ++
            Seq("engine" -> optionalString(rs, "table_engine"),
              "collation" -> optionalString(rs, "table_collation"))
              .filter(_._2.nonEmpty)
          result += TableMetadata(logicalCatalog, schema, name, tableType,
            optionalString(rs, "table_comment"), properties = properties)
        }
      }
      result.toSeq.sortBy(_.name)
    }
  }

  private def loadExpandedTable(schema: String, table: String): TableMetadata = withConnection { connection =>
    if (effectiveMetadataScope == JdbcMetadataScope.MySqlInstance) {
      val tableInfo = readMySqlExpandedTables(connection, schema, Some(table)).headOption
        .getOrElse(throw new MetadataProviderException(MetadataNotFoundError,
          s"Table '$schema.$table' does not exist"))
      tableInfo.copy(columns = readMySqlExpandedColumns(connection, schema, table))
    } else {
    val tableInfo = readExpandedTables(connection, schema, Some(table)).headOption
      .getOrElse(throw new MetadataProviderException(MetadataNotFoundError,
        s"Table '$schema.$table' does not exist"))
    val columns = readExpandedColumns(connection, schema, table)
    tableInfo.copy(columns = columns)
    }
  }

  private def readExpandedColumns(connection: Connection, schema: String, table: String): Seq[ColumnMetadata] = {
    if (effectiveMetadataScope == JdbcMetadataScope.MySqlInstance)
      return readMySqlExpandedColumns(connection, schema, table)
    val (sql, parameters) = effectiveMetadataScope match {
      case JdbcMetadataScope.MySqlInstance => throw mapping("MySQL SHOW metadata path was not selected")
      case JdbcMetadataScope.PostgreSqlDatabase =>
        ("SELECT c.column_name AS column_name, c.data_type AS data_type, " +
          "c.udt_schema AS udt_schema, c.udt_name AS udt_name, " +
          "c.domain_schema AS domain_schema, c.domain_name AS domain_name, " +
          "c.is_nullable AS is_nullable, c.column_default AS column_default, " +
          "c.ordinal_position AS ordinal_position, " +
          "COALESCE(pg_catalog.col_description(pc.oid, pca.attnum), '') AS comment, " +
          "'' AS extra, c.character_maximum_length AS character_maximum_length, " +
          "c.numeric_precision AS numeric_precision, c.numeric_scale AS numeric_scale, " +
          "c.datetime_precision AS datetime_precision, " +
          "EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con " +
          "JOIN pg_catalog.pg_attribute pa ON pa.attrelid = con.conrelid " +
          "AND pa.attnum = ANY(con.conkey) " +
          "WHERE con.contype = 'p' AND con.conrelid = pc.oid " +
          "AND pa.attnum = c.ordinal_position) AS is_primary_key " +
          "FROM information_schema.columns c " +
          "JOIN pg_catalog.pg_namespace pn ON pn.nspname = c.table_schema " +
          "JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.oid " +
          "AND pc.relname = c.table_name " +
          "LEFT JOIN pg_catalog.pg_attribute pca ON pca.attrelid = pc.oid " +
          "AND pca.attnum = c.ordinal_position AND NOT pca.attisdropped " +
          "WHERE c.table_schema = ? AND c.table_name = ? ORDER BY c.ordinal_position", Seq(schema, table))
      case JdbcMetadataScope.Legacy => throw mapping("expanded metadata scope is not enabled")
    }
    executeQuery(connection, sql, "metadata columns", requiredColumnLabels(effectiveMetadataScope), parameters) { rs =>
      val result = ListBuffer.empty[ColumnMetadata]
      while (rs.next()) {
        val name = metadataName(requiredString(rs, "column_name", "column name"), "column name")
        val nativeType = effectiveMetadataScope match {
          case JdbcMetadataScope.MySqlInstance => requiredString(rs, "native_type", "MySQL column type")
          case JdbcMetadataScope.PostgreSqlDatabase =>
            requiredString(rs, "udt_name", "PostgreSQL column type")
          case JdbcMetadataScope.Legacy => ""
        }
        val dataType = requiredString(rs, "data_type", "column type")
        val nullable = parseNullable(rs, "is_nullable")
        val ordinal = requiredInt(rs, "ordinal_position", "column ordinal")
        if (ordinal <= 0) throw mapping("column ordinal must be positive")
        val properties = metadataProperties(rs)
        result += ColumnMetadata(
          name = name,
          dataType = canonicalType(dataType, nativeType, rs),
          nullable = nullable,
          comment = optionalString(rs, "comment"),
          ordinalPosition = ordinal,
          defaultValue = optionalStringValue(rs, "column_default"),
          isPrimaryKey = requiredBoolean(rs, "is_primary_key", "primary key marker"),
          properties = properties
        )
      }
      result.toSeq.sortBy(column => (column.ordinalPosition, column.name))
    }
  }

  private def readMySqlExpandedTables(
    connection: Connection,
    schema: String,
    table: Option[String] = None
  ): Seq[TableMetadata] = {
    val quotedSchema = mysqlIdentifier(schema, "MySQL schema name")
    val statuses = executeQuery(connection,
      s"SHOW TABLE STATUS FROM $quotedSchema",
      "MySQL SHOW TABLE STATUS", Seq("name", "engine", "collation", "comment")) { rs =>
      val result = ListBuffer.empty[MySqlTableStatus]
      while (rs.next()) {
        val name = metadataName(requiredString(rs, "name", "MySQL table status name"), "table name")
        if (result.exists(_.name == name))
          throw mapping(s"MySQL SHOW TABLE STATUS returned duplicate table '$name'")
        result += MySqlTableStatus(
          name,
          optionalString(rs, "engine"),
          optionalString(rs, "collation"),
          optionalString(rs, "comment"))
      }
      result.toSeq
    }.map(status => status.name -> status).toMap

    executeQuery(connection,
      s"SHOW FULL TABLES FROM $quotedSchema",
      "MySQL SHOW FULL TABLES", Seq("table_type")) { rs =>
      val labels = resultColumnLabels(rs.getMetaData)
      val nameColumn = labels.find(_ != "table_type")
        .getOrElse(throw mapping("MySQL SHOW FULL TABLES returned no table-name column"))
      val result = ListBuffer.empty[TableMetadata]
      while (rs.next()) {
        val name = metadataName(requiredString(rs, nameColumn, "MySQL table name"), "table name")
        if (table.forall(_ == name)) {
          val rawType = requiredString(rs, "table_type", "MySQL table type").trim
          normalizedTableType(rawType).foreach { tableType =>
            val status = statuses.get(name)
            val properties = Map("nativeTableType" -> rawType) ++
              Seq(
                "engine" -> status.map(_.engine).getOrElse(""),
                "collation" -> status.map(_.collation).getOrElse("")
              ).filter(_._2.nonEmpty)
            result += TableMetadata(
              logicalCatalog,
              schema,
              name,
              tableType,
              status.map(_.comment).getOrElse(""),
              properties = properties)
          }
        }
      }
      result.toSeq.sortBy(_.name)
    }
  }

  private def readMySqlExpandedColumns(
    connection: Connection,
    schema: String,
    table: String
  ): Seq[ColumnMetadata] = {
    val quotedSchema = mysqlIdentifier(schema, "MySQL schema name")
    val quotedTable = mysqlIdentifier(table, "MySQL table name")
    executeQuery(connection,
      s"SHOW FULL COLUMNS FROM $quotedTable FROM $quotedSchema",
      "MySQL SHOW FULL COLUMNS",
      Seq("field", "type", "collation", "null", "key", "default", "extra", "comment")) { rs =>
      val result = ListBuffer.empty[ColumnMetadata]
      var ordinal = 0
      while (rs.next()) {
        ordinal += 1
        val name = metadataName(requiredString(rs, "field", "MySQL column name"), "column name")
        val nativeType = requiredString(rs, "type", "MySQL column type")
        val typeInfo = mysqlTypeMetadata(nativeType)
        val nullable = parseNullableValue(requiredString(rs, "null", "column nullable marker"))
        val collation = optionalString(rs, "collation")
        val characterSet = if (collation.isEmpty) "" else collation.takeWhile(_ != '_')
        val properties = Map(
          "nativeType" -> nativeType,
          "extra" -> optionalString(rs, "extra"),
          "characterSet" -> characterSet,
          "collation" -> collation
        ).filter(_._2.nonEmpty)
        result += ColumnMetadata(
          name = name,
          dataType = canonicalType(
            typeInfo.dataType,
            nativeType,
            typeInfo.numericPrecision,
            typeInfo.numericScale,
            typeInfo.timePrecision,
            typeInfo.characterLength),
          nullable = nullable,
          comment = optionalString(rs, "comment"),
          ordinalPosition = ordinal,
          defaultValue = optionalStringValue(rs, "default"),
          isPrimaryKey = optionalString(rs, "key").trim.equalsIgnoreCase("PRI"),
          properties = properties)
      }
      result.toSeq.sortBy(column => (column.ordinalPosition, column.name))
    }
  }

  private def withConnection[T](operation: Connection => T): T =
    try Using.resource(connectionPools.getOrCreateDataSource(jdbcEngine).getConnection)(operation)
    catch { case error: MetadataProviderException => throw error
      case NonFatal(error) =>
        throw (if (expandedScope) classifyJdbcFailure(error) else MetadataErrors.classify(error)) }

  private def classifyJdbcFailure(error: Throwable): MetadataProviderException = {
    val graph = scala.collection.mutable.ListBuffer.empty[Throwable]
    var current: Throwable = error
    while (current != null && !graph.contains(current)) {
      graph += current
      current match {
        case sql: SQLException => Option(sql.getNextException).foreach(graph += _)
        case _ =>
      }
      current = current.getCause
    }
    val messages = graph.iterator.flatMap(item => Option(item.getMessage)).map(_.toLowerCase(java.util.Locale.ROOT))
    val permissionMessage = messages.exists(message =>
      message.contains("permission denied") || message.contains("access denied") ||
        message.contains("command denied") || message.contains("not enough privilege"))
    if (graph.exists {
      case sql: SQLException => Option(sql.getSQLState).exists(_.startsWith("28"))
      case _ => false
    }) new MetadataProviderException(MetadataAuthenticationError, error.getMessage, error)
    else if (permissionMessage || graph.exists {
      case sql: SQLException => Option(sql.getSQLState).contains("42501")
      case _ => false
    }) new MetadataProviderException(MetadataPermissionError, error.getMessage, error)
    else if (graph.exists {
      case _: SQLDataException => true
      case sql: SQLException => Option(sql.getSQLState).exists(_.startsWith("22"))
      case _ => false
    }) new MetadataProviderException(MetadataMappingError, error.getMessage, error)
    else MetadataErrors.classify(error)
  }

  private def executeQuery[T](
    connection: Connection,
    sql: String,
    operation: String,
    requiredColumns: Seq[String],
    parameters: Seq[String] = Seq.empty
  )(reader: ResultSet => T): T = {
    Using.resource(connection.prepareStatement(sql)) { statement =>
      parameters.zipWithIndex.foreach { case (value, index) => statement.setString(index + 1, value) }
      Using.resource(statement.executeQuery()) { resultSet =>
        validateColumns(resultSet.getMetaData, requiredColumns, operation)
        reader(resultSet)
      }
    }
  }

  private def validateColumns(
    metadata: ResultSetMetaData,
    requiredColumns: Seq[String],
    operation: String
  ): Unit = {
    val labels = try {
      (1 to metadata.getColumnCount).map { index =>
        val label = Option(metadata.getColumnLabel(index)).map(_.trim).filter(_.nonEmpty)
          .orElse(Option(metadata.getColumnName(index)).map(_.trim).filter(_.nonEmpty))
          .map(_.toLowerCase(java.util.Locale.ROOT))
          .getOrElse(throw mapping(s"$operation returned an empty column label at position $index"))
        label
      }
    } catch {
      case error: MetadataProviderException => throw error
      case NonFatal(error) => throw mapping(s"$operation returned invalid column metadata", error)
    }
    val duplicates = labels.groupBy(identity).collect { case (label, values) if values.size > 1 => label }
    if (duplicates.nonEmpty)
      throw mapping(s"$operation returned duplicate columns: ${duplicates.toSeq.sorted.mkString(", ")}")
    val missing = requiredColumns.map(_.toLowerCase(java.util.Locale.ROOT)).distinct.filterNot(labels.contains)
    if (missing.nonEmpty)
      throw mapping(s"$operation is missing required columns: ${missing.mkString(", ")}")
  }

  private def resultColumnLabels(metadata: ResultSetMetaData): Seq[String] =
    (1 to metadata.getColumnCount).map { index =>
      Option(metadata.getColumnLabel(index)).map(_.trim).filter(_.nonEmpty)
        .orElse(Option(metadata.getColumnName(index)).map(_.trim).filter(_.nonEmpty))
        .map(_.toLowerCase(java.util.Locale.ROOT))
        .getOrElse(throw mapping(s"metadata returned an empty column label at position $index"))
    }

  private def requiredColumnLabels(scope: JdbcMetadataScope): Seq[String] = scope match {
    case JdbcMetadataScope.MySqlInstance => Seq(
      "column_name", "data_type", "native_type", "is_nullable", "column_default",
      "ordinal_position", "comment", "extra", "character_set_name", "collation_name",
      "character_maximum_length", "numeric_precision", "numeric_scale", "datetime_precision",
      "is_primary_key")
    case JdbcMetadataScope.PostgreSqlDatabase => Seq(
      "column_name", "data_type", "udt_schema", "udt_name", "domain_schema", "domain_name",
      "is_nullable", "column_default", "ordinal_position", "comment", "extra",
      "character_maximum_length", "numeric_precision", "numeric_scale", "datetime_precision",
      "is_primary_key")
    case JdbcMetadataScope.Legacy => Seq.empty
  }

  private def requireCatalog(catalog: String): Unit =
    if (catalog != logicalCatalog)
      throw new MetadataProviderException(MetadataNotFoundError,
        s"Catalog '$catalog' is not bound to JDBC provider '$logicalCatalog'")

  private def safeInt(resultSet: ResultSet, column: String): Int =
    try resultSet.getInt(column) catch { case NonFatal(_) => 0 }

  private def safeString(resultSet: ResultSet, column: String): String =
    try Option(resultSet.getString(column)).getOrElse("") catch { case NonFatal(_) => "" }

  private def requiredString(resultSet: ResultSet, column: String, field: String): String =
    try Option(resultSet.getString(column)).filter(_.nonEmpty).getOrElse(
      throw mapping(s"$field is null or empty"))
    catch {
      case error: MetadataProviderException => throw error
      case NonFatal(error) => throw mapping(s"$field is missing or invalid", error)
    }

  private def optionalString(resultSet: ResultSet, column: String): String =
    try Option(resultSet.getString(column)).getOrElse("")
    catch { case NonFatal(error) => throw mapping(s"metadata field '$column' is invalid", error) }

  private def optionalStringValue(resultSet: ResultSet, column: String): Option[String] =
    try Option(resultSet.getString(column))
    catch { case NonFatal(error) => throw mapping(s"metadata field '$column' is invalid", error) }

  private def requiredInt(resultSet: ResultSet, column: String, field: String): Int =
    try {
      if (resultSet.getObject(column) == null) throw mapping(s"$field is null")
      val value = resultSet.getInt(column)
      if (resultSet.wasNull()) throw mapping(s"$field is null")
      value
    } catch {
      case error: MetadataProviderException => throw error
      case NonFatal(error) => throw mapping(s"$field is missing or invalid", error)
    }

  private def requiredBoolean(resultSet: ResultSet, column: String, field: String): Boolean =
    try {
      resultSet.getObject(column) match {
        case value: java.lang.Boolean => value.booleanValue()
        case value: java.lang.Number if value.intValue() == 0 => false
        case value: java.lang.Number if value.intValue() == 1 => true
        case value: String => value.trim.toLowerCase(java.util.Locale.ROOT) match {
          case "0" | "false" | "no" => false
          case "1" | "true" | "yes" => true
          case _ => throw mapping(s"$field has an invalid boolean value")
        }
        case _ => throw mapping(s"$field has an invalid boolean value")
      }
    } catch {
      case error: MetadataProviderException => throw error
      case NonFatal(error) => throw mapping(s"$field is missing or invalid", error)
    }

  private def parseNullable(resultSet: ResultSet, column: String): Boolean = {
    val value = requiredString(resultSet, column, "column nullable marker")
    parseNullableValue(value)
  }

  private def parseNullableValue(value: String): Boolean = {
    value.trim.toUpperCase(java.util.Locale.ROOT) match {
      case "YES" => true
      case "NO" => false
      case _ => throw mapping("column nullable marker is invalid")
    }
  }

  private def metadataProperties(resultSet: ResultSet): Map[String, String] = {
    val keys = effectiveMetadataScope match {
      case JdbcMetadataScope.MySqlInstance => Seq(
        "native_type" -> "nativeType", "extra" -> "extra",
        "character_set_name" -> "characterSet", "collation_name" -> "collation")
      case JdbcMetadataScope.PostgreSqlDatabase => Seq(
        "udt_schema" -> "udtSchema", "udt_name" -> "udtName",
        "domain_schema" -> "domainSchema", "domain_name" -> "domainName", "extra" -> "extra")
      case JdbcMetadataScope.Legacy => Seq.empty
    }
    keys.flatMap { case (source, target) =>
      val value = optionalString(resultSet, source)
      if (value.nonEmpty) Some(target -> value) else None
    }.toMap
  }

  private def canonicalType(dataType: String, nativeType: String, resultSet: ResultSet): String = {
    canonicalType(
      dataType,
      nativeType,
      optionalInt(resultSet, "numeric_precision"),
      optionalInt(resultSet, "numeric_scale"),
      optionalInt(resultSet, "datetime_precision"),
      optionalInt(resultSet, "character_maximum_length"))
  }

  private def canonicalType(
    dataType: String,
    nativeType: String,
    precision: Option[Int],
    scale: Option[Int],
    timePrecision: Option[Int],
    characterLength: Option[Int]
  ): String = {
    val base = dataType.trim.toLowerCase(java.util.Locale.ROOT)
    val native = nativeType.trim.toLowerCase(java.util.Locale.ROOT)
    effectiveMetadataScope match {
      case JdbcMetadataScope.MySqlInstance =>
        base match {
          case "bit" if native.matches("bit\\(1\\)") => "boolean"
          case "bit" => "binary"
          case "tinyint" => "byte"
          case "smallint" => "short"
          case "int" | "integer" | "mediumint" => "integer"
          case "bigint" => "long"
          case "float" => "float"
          case "double" | "real" => "double"
          case "decimal" | "numeric" => decimalType(precision, scale)
          case "date" => "date"
          case "time" => timeType("time", timePrecision)
          case "datetime" => timeType("timestamp", timePrecision)
          case "timestamp" => timeType("timestamp_tz", timePrecision)
          case "char" => sizedType("char", native, characterLength)
          case "varchar" => sizedType("varchar", native, characterLength)
          case "text" => "string"
          case "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => "binary"
          case _ => nativeType
        }
      case JdbcMetadataScope.PostgreSqlDatabase =>
        base match {
          case "boolean" | "bool" => "boolean"
          case "smallint" | "int2" => "short"
          case "integer" | "int4" => "integer"
          case "bigint" | "int8" => "long"
          case "real" | "float4" => "float"
          case "double precision" | "float8" => "double"
          case "numeric" | "decimal" => decimalType(precision, scale)
          case "date" => "date"
          case "time without time zone" | "time" => timeType("time", timePrecision)
          case "timestamp without time zone" | "timestamp" => timeType("timestamp", timePrecision)
          case "timestamp with time zone" | "timestamptz" => timeType("timestamp_tz", timePrecision)
          case "character varying" | "varchar" => sizedType("varchar", native, characterLength)
          case "character" | "bpchar" => sizedType("char", native, characterLength)
          case "text" => "string"
          case "bytea" => "binary"
          case "array" => nativeType
          case _ => nativeType
        }
      case JdbcMetadataScope.Legacy => dataType
    }
  }

  private def optionalInt(resultSet: ResultSet, column: String): Option[Int] =
    try {
      val value = resultSet.getObject(column)
      if (value == null) None
      else {
        val integer = resultSet.getInt(column)
        if (resultSet.wasNull()) None else Some(integer)
      }
    } catch {
      case error: MetadataProviderException => throw error
      case NonFatal(error) => throw mapping(s"metadata field '$column' is invalid", error)
    }

  private def decimalType(precision: Option[Int], scale: Option[Int]): String =
    (precision, scale) match {
      case (Some(p), Some(s)) if p > 0 && s >= 0 && s <= p => s"decimal($p,$s)"
      case (None, None) => "decimal"
      case _ => throw mapping("decimal precision or scale is invalid")
    }

  private def timeType(name: String, precision: Option[Int]): String =
    precision match {
      case None => name
      case Some(value) if value >= 0 && value <= 6 => s"$name($value)"
      case Some(_) => throw mapping("time precision is invalid")
    }

  private def sizedType(name: String, native: String, length: Option[Int]): String =
    length match {
      case Some(value) if value > 0 => s"$name($value)"
      case Some(_) => throw mapping(s"$name length is invalid")
      case None =>
      val pattern = ("^" + name + "\\((\\d+)\\).*$").r
      native match {
        case pattern(value) => s"$name($value)"
        case value if value.startsWith(name + "(") => throw mapping(s"$name length is invalid")
        case _ => name
      }
    }

  private def metadataName(value: String, field: String): String = {
    val name = Option(value).getOrElse("")
    if (name.isEmpty)
      throw new MetadataProviderException(MetadataInvalidRequestError, s"$field must not be empty")
    if (name.exists(character => character == '\u0000' || Character.isISOControl(character)))
      throw new MetadataProviderException(MetadataInvalidRequestError,
        s"$field contains a control character")
    name
  }

  private def mysqlIdentifier(value: String, field: String): String =
    "`" + metadataName(value, field).replace("`", "``") + "`"

  private[metadata] def mysqlTypeMetadata(nativeType: String): MySqlTypeMetadata = {
    val text = Option(nativeType).map(_.trim).getOrElse("")
    if (text.isEmpty) throw mapping("MySQL column type is empty")
    val lowered = text.toLowerCase(java.util.Locale.ROOT)
    val base = lowered.takeWhile(character => character != '(' && !character.isWhitespace)
    var numericPrecision: Option[Int] = None
    var numericScale: Option[Int] = None
    var timePrecision: Option[Int] = None
    var characterLength: Option[Int] = None
    val opening = lowered.indexOf('(')
    if (opening >= 0) {
      val closing = lowered.indexOf(')', opening + 1)
      if (closing < 0) throw mapping("MySQL column type has an unterminated argument list")
      val arguments = lowered.substring(opening + 1, closing).split(",", -1).map(_.trim).toSeq
      def parseArgument(value: String): Int =
        try {
          if (!value.matches("\\d+")) throw new NumberFormatException(value)
          value.toInt
        } catch { case NonFatal(error) => throw mapping("MySQL column type has an invalid numeric argument", error) }
      base match {
        case "decimal" | "numeric" =>
          if (arguments.size != 2) throw mapping("MySQL decimal type must contain precision and scale")
          numericPrecision = Some(parseArgument(arguments.head))
          numericScale = Some(parseArgument(arguments(1)))
        case "time" | "datetime" | "timestamp" =>
          if (arguments.size != 1) throw mapping("MySQL temporal type must contain one precision argument")
          timePrecision = Some(parseArgument(arguments.head))
        case "char" | "varchar" =>
          if (arguments.size != 1) throw mapping("MySQL character type must contain one length argument")
          characterLength = Some(parseArgument(arguments.head))
        case _ =>
      }
    }
    MySqlTypeMetadata(base, numericPrecision, numericScale, timePrecision, characterLength)
  }

  private def isSystemMySqlSchema(name: String): Boolean =
    SystemSchemaRules.isSystem("mysql", name)

  private def isSystemPostgreSqlSchema(name: String): Boolean =
    SystemSchemaRules.isSystem("postgresql", name)

  private def normalizedTableType(rawType: String): Option[String] =
    rawType.toUpperCase(java.util.Locale.ROOT) match {
      case "BASE TABLE" | "TABLE" | "PARTITIONED TABLE" | "FOREIGN" | "FOREIGN TABLE" => Some("TABLE")
      case "VIEW" | "MATERIALIZED VIEW" => Some("VIEW")
      case "SYSTEM VIEW" | "LOCAL TEMPORARY" | "GLOBAL TEMPORARY" => None
      case _ => throw mapping(s"unsupported table type '$rawType'")
  }

  private def readPostgreSqlPrivileges(connection: Connection): Seq[(String, Boolean)] =
    executeQuery(connection,
      "SELECT schema_name AS schema_name, " +
        "has_schema_privilege(current_user, schema_name, 'CREATE') AS can_create " +
        "FROM information_schema.schemata " +
        "WHERE schema_name NOT IN ('information_schema', 'pg_catalog', 'pg_toast') " +
        "ORDER BY schema_name",
      "PostgreSQL schema privileges", Seq("schema_name", "can_create")) { rs =>
      val result = ListBuffer.empty[(String, Boolean)]
      while (rs.next()) {
        val schema = requiredString(rs, "schema_name", "PostgreSQL schema name")
        if (!isSystemPostgreSqlSchema(schema))
          result += schema -> requiredBoolean(rs, "can_create", "schema CREATE privilege")
      }
      result.toSeq
    }

  private def readEnabledRoles(connection: Connection): Seq[(String, String)] =
    executeQuery(connection,
      "SELECT CURRENT_ROLE() AS current_role",
      "MySQL CURRENT_ROLE", Seq("current_role")) { rs =>
      if (!rs.next()) throw mapping("MySQL CURRENT_ROLE returned no rows")
      val value = requiredString(rs, "current_role", "MySQL current role")
      if (value.trim.equalsIgnoreCase("NONE")) Seq.empty
      else parseMySqlActiveRoles(value)
    }

  private[metadata] def parseMySqlActiveRoles(value: String): Seq[(String, String)] =
    if (value.trim.equalsIgnoreCase("NONE")) Seq.empty
    else splitMySqlAccounts(value).map { account =>
      val separator = mysqlAccountSeparator(account)
      mysqlAccountPart(account.substring(0, separator), "MySQL role name") ->
        mysqlAccountPart(account.substring(separator + 1), "MySQL role host")
    }

  private def splitMySqlAccounts(value: String): Seq[String] = {
    val result = ListBuffer.empty[String]
    var start = 0
    var quote = '\u0000'
    var index = 0
    while (index < value.length) {
      val character = value.charAt(index)
      if (quote != '\u0000') {
        if (character == quote) {
          if (index + 1 < value.length && value.charAt(index + 1) == quote) index += 1
          else quote = '\u0000'
        }
      } else if (character == '`' || character == '\'') quote = character
      else if (character == ',') {
        val part = value.substring(start, index).trim
        if (part.isEmpty) throw mapping("MySQL CURRENT_ROLE returned an empty role")
        result += part
        start = index + 1
      }
      index += 1
    }
    if (quote != '\u0000') throw mapping("MySQL CURRENT_ROLE returned an unterminated role")
    val part = value.substring(start).trim
    if (part.isEmpty) throw mapping("MySQL CURRENT_ROLE returned an empty role")
    result += part
    result.toSeq
  }

  private def mysqlAccountSeparator(value: String): Int = {
    var quote = '\u0000'
    var separator = -1
    var index = 0
    while (index < value.length) {
      val character = value.charAt(index)
      if (quote != '\u0000') {
        if (character == quote) {
          if (index + 1 < value.length && value.charAt(index + 1) == quote) index += 1
          else quote = '\u0000'
        }
      } else if (character == '`' || character == '\'') quote = character
      else if (character == '@') {
        if (separator >= 0) throw mapping("MySQL CURRENT_ROLE returned an invalid account")
        separator = index
      }
      index += 1
    }
    if (quote != '\u0000' || separator <= 0 || separator + 1 >= value.length)
      throw mapping("MySQL CURRENT_ROLE returned an invalid account")
    separator
  }

  private def mysqlAccountPart(value: String, field: String): String = {
    var text = value.trim
    if (text.length >= 2 && (text.head == '`' || text.head == '\'') && text.last == text.head) {
      val quote = text.head.toString
      text = text.substring(1, text.length - 1).replace(quote + quote, quote)
    } else if (text.exists(character => character == '`' || character == '\'')) {
      throw mapping("MySQL CURRENT_ROLE returned an invalid account part")
    }
    metadataName(text, field)
  }

  private def readMySqlGrants(
    connection: Connection,
    roles: Seq[(String, String)]
  ): MySqlGrantSnapshot = {
    val using = roles.map { case (role, host) =>
      s"'${escapeMysqlString(role)}'@'${escapeMysqlString(host)}'"
    }
    val sql = if (using.isEmpty) "SHOW GRANTS" else
      s"SHOW GRANTS FOR CURRENT_USER USING ${using.mkString(", ")}"
    val lines = executeQuery(connection, sql, "MySQL SHOW GRANTS", Seq.empty) { rs =>
      val result = ListBuffer.empty[String]
      while (rs.next()) {
        val line = Option(rs.getString(1)).filter(_.nonEmpty)
          .getOrElse(throw mapping("MySQL SHOW GRANTS returned an empty grant row"))
        result += line
      }
      result.toSeq
    }
    MySqlGrantSnapshot.parse(lines)
  }

  private def escapeMysqlString(value: String): String =
    value.replace("\\", "\\\\").replace("'", "''")

  private def mapping(message: String, cause: Throwable = null): MetadataProviderException =
    new MetadataProviderException(MetadataMappingError, message, cause)

  private def jdbcTypeName(code: Int): String = code match {
    case Types.BOOLEAN | Types.BIT => "BOOLEAN"
    case Types.INTEGER => "INTEGER"
    case Types.BIGINT => "BIGINT"
    case Types.DECIMAL | Types.NUMERIC => "DECIMAL"
    case Types.DATE => "DATE"
    case Types.TIMESTAMP | Types.TIMESTAMP_WITH_TIMEZONE => "TIMESTAMP"
    case Types.BINARY | Types.VARBINARY | Types.LONGVARBINARY => "BINARY"
    case _ => "VARCHAR"
  }

  override def close(): Unit = if (closePoolsOnClose) connectionPools.closePool(jdbcEngine)
}

private[metadata] sealed trait JdbcMetadataScope

private[metadata] object JdbcMetadataScope {
  case object Legacy extends JdbcMetadataScope
  case object MySqlInstance extends JdbcMetadataScope
  case object PostgreSqlDatabase extends JdbcMetadataScope
}

private[metadata] final case class MySqlTableStatus(
  name: String,
  engine: String,
  collation: String,
  comment: String
)

private[metadata] final case class MySqlTypeMetadata(
  dataType: String,
  numericPrecision: Option[Int],
  numericScale: Option[Int],
  timePrecision: Option[Int],
  characterLength: Option[Int]
)

private[metadata] final case class MySqlGrantSnapshot(
  global: Set[String],
  database: Map[String, Set[String]],
  revoked: Map[String, Set[String]]
) {
  def effective(schema: String): Set[String] =
    (global -- revoked.getOrElse(schema, Set.empty)) ++ database.getOrElse(schema, Set.empty)
}

private[metadata] object MySqlGrantSnapshot {
  private val ModelPrivileges = Set("SELECT", "INSERT", "UPDATE", "DELETE", "CREATE")

  def parse(lines: Seq[String]): MySqlGrantSnapshot =
    lines.foldLeft(MySqlGrantSnapshot(Set.empty, Map.empty, Map.empty))(parseLine)

  private def parseLine(snapshot: MySqlGrantSnapshot, line: String): MySqlGrantSnapshot = {
    val grant = "(?is)^\\s*GRANT\\s+(.+?)\\s+ON\\s+(.+?)\\s+TO\\s+.+$".r
    val revoke = "(?is)^\\s*REVOKE\\s+(.+?)\\s+ON\\s+(.+?)\\s+FROM\\s+.+$".r
    val parsed = line match {
      case grant(privileges, target) => Some((false, privileges, target))
      case revoke(privileges, target) => Some((true, privileges, target))
      case _ => None
    }
    parsed.flatMap { case (isRevoke, privileges, target) =>
      grantScope(target).map(scope => isRevoke -> (privilegeSet(privileges), scope))
    } match {
      case None => snapshot
      case Some((isRevoke, (privileges, Left(_)))) =>
        if (isRevoke) snapshot.copy(global = snapshot.global -- privileges)
        else snapshot.copy(global = snapshot.global ++ privileges)
      case Some((isRevoke, (privileges, Right(schema)))) =>
        if (isRevoke) snapshot.copy(
          revoked = snapshot.revoked.updated(schema,
            snapshot.revoked.getOrElse(schema, Set.empty) ++ privileges))
        else snapshot.copy(
          database = snapshot.database.updated(schema,
            snapshot.database.getOrElse(schema, Set.empty) ++ privileges))
    }
  }

  private def privilegeSet(value: String): Set[String] = {
    val normalized = value.trim.toUpperCase(java.util.Locale.ROOT)
    if (normalized == "ALL" || normalized == "ALL PRIVILEGES") ModelPrivileges
    else normalized.split(",").iterator.map(_.trim).filter(ModelPrivileges.contains).toSet
  }

  private def grantScope(value: String): Option[Either[Unit, String]] = {
    val target = value.trim
    if (target == "*.*") Some(Left(()))
    else {
      val dot = unquotedDot(target)
      if (dot < 0 || target.substring(dot + 1).trim != "*") None
      else {
        val rawDatabase = target.substring(0, dot).trim
        val quoted = rawDatabase.startsWith("`") && rawDatabase.endsWith("`")
        val database = unquoteIdentifier(rawDatabase)
        if (database.isEmpty) throw mapping("MySQL grant returned an empty database scope")
        if (!quoted && database.exists(character => character == '%' || character == '_'))
          throw mapping("MySQL wildcard database grant cannot be mapped safely")
        Some(Right(database))
      }
    }
  }

  private def unquotedDot(value: String): Int = {
    var index = 0
    var quoted = false
    while (index < value.length) {
      value.charAt(index) match {
        case '`' =>
          if (quoted && index + 1 < value.length && value.charAt(index + 1) == '`') index += 1
          else quoted = !quoted
        case '.' if !quoted => return index
        case _ =>
      }
      index += 1
    }
    -1
  }

  private def unquoteIdentifier(value: String): String = {
    val trimmed = value.trim
    if (trimmed.startsWith("`") && trimmed.endsWith("`") && trimmed.length >= 2)
      trimmed.substring(1, trimmed.length - 1).replace("``", "`")
    else trimmed
  }

  private def mapping(message: String): MetadataProviderException =
    new MetadataProviderException(MetadataMappingError, message)
}

private[metadata] object JdbcMetadataProvider {
  private[metadata] def requireMySqlSchema(
    logicalCatalog: String,
    configured: Option[String],
    requested: String = ""
  ): String = {
    val schema = configured.getOrElse(throw new MetadataProviderException(MetadataInvalidConfigError,
      s"JDBC provider '$logicalCatalog' has no configured MySQL database"))
    if (requested.nonEmpty && requested != schema)
      throw new MetadataProviderException(MetadataNotFoundError,
        s"Schema '$requested' is not bound to JDBC provider '$logicalCatalog'")
    schema
  }
}
