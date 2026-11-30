package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.connector.{ClickHouseMetadataClient, GravitinoClient}
import com.portofino.unifiedquery.utils.SQLIdentifier

class GravitinoMetadataProvider(client: GravitinoClient) extends MetadataProvider {
  override val source: MetadataSource = GravitinoMetadataSource
  override val engine: String = "gravitino"

  override def listCatalogs(): Seq[CatalogMetadata] =
    client.listCatalogsTyped().map(toCatalogMetadata).sortBy(_.name)

  private[metadata] def listBoundCatalog(catalog: String): Seq[CatalogMetadata] =
    client.listCatalogsTypedRaw().find(_.name == catalog)
      .map(toCatalogMetadata)
      .map(value => Seq(value))
      .getOrElse(throw new MetadataProviderException(
        MetadataNotFoundError, s"Gravitino catalog '$catalog' does not exist"))

  private def toCatalogMetadata(catalog: com.portofino.unifiedquery.connector.CatalogInfo): CatalogMetadata = {
    val completed = if (catalog.catalogType.nonEmpty && catalog.provider.nonEmpty) catalog
    else client.loadCatalogTyped(catalog.name)
    if (completed.name != catalog.name)
      throw new MetadataProviderException(
        MetadataMappingError,
        s"Gravitino catalog detail name '${completed.name}' does not match listed catalog '${catalog.name}'")
    CatalogMetadata(completed.name, completed.catalogType, completed.provider)
  }

  override def listSchemas(
    catalog: String,
    includeSystemSchemas: Boolean
  ): Seq[SchemaMetadata] = {
    val mappedEngine = if (includeSystemSchemas) None else {
      val loaded = client.loadCatalogTyped(catalog)
      if (!loaded.catalogType.trim.equalsIgnoreCase("RELATIONAL"))
        throw new MetadataProviderException(
          MetadataMappingError,
          s"Gravitino catalog '$catalog' type '${loaded.catalogType}' is not relational")
      val provider = loaded.provider.trim.toLowerCase(java.util.Locale.ROOT)
        .stripPrefix("jdbc-").stripPrefix("jdbc_")
      provider match {
        case "lakehouse-generic" | "lakehouse-iceberg" => None
        case "clickhouse" | "doris" | "mysql" | "postgresql" | "hive" => Some(provider)
        case "postgres" => Some("postgresql")
        case other => throw new MetadataProviderException(
          MetadataMappingError,
          s"Gravitino catalog '$catalog' provider '$other' cannot be mapped to a supported metadata engine")
      }
    }
    client.listSchemasTyped(catalog)
      .filter(schema => mappedEngine.forall(engine => !SystemSchemaRules.isSystem(engine, schema.name)))
      .map(schema => SchemaMetadata(catalog, schema.name))
      .sortBy(_.name)
  }

  override def listTables(catalog: String, schema: String): Seq[TableMetadata] =
    client.listTablesTyped(catalog, schema).map(table =>
      TableMetadata(catalog, schema, table.name)).sortBy(_.name)

  override def loadTable(catalog: String, schema: String, table: String): TableMetadata = {
    val detail = client.loadTableWithPartitionFieldsTyped(catalog, schema, table)
    if (detail.name != table)
      throw new MetadataProviderException(
        MetadataMappingError,
        s"Gravitino table detail name '${detail.name}' does not match requested table '$table'")
    val columns = detail.columns.zipWithIndex.map { case (column, index) =>
      ColumnMetadata(
        name = column.name,
        dataType = column.dataType,
        nullable = column.nullable,
        comment = column.comment,
        ordinalPosition = index + 1
      )
    }
    val partitionColumnNames = detail.partitionFields.map(_.head).toSet
    val missingPartitionColumns = partitionColumnNames -- columns.map(_.name)
    if (missingPartitionColumns.nonEmpty)
      throw new MetadataProviderException(
        MetadataMappingError,
        s"Gravitino table '$table' partitioning references unknown top-level columns: " +
          missingPartitionColumns.toSeq.sorted.mkString(", "))
    val markedColumns = columns.map { column =>
      if (partitionColumnNames.contains(column.name)) column.copy(isPartitionKey = true)
      else column
    }
    val properties = client.filterCatalogProperties(detail.properties)
    TableMetadata(
      catalog,
      schema,
      table,
      comment = detail.comment,
      location = properties.get("location"),
      storageFormat = properties.get("format"),
      columns = markedColumns,
      partitionKeys = markedColumns.filter(_.isPartitionKey),
      properties = properties)
  }

  override def listPartitions(
    catalog: String,
    schema: String,
    table: String,
    maxPartitions: Int
  ): Seq[PartitionMetadata] = {
    if (maxPartitions <= 0)
      throw new MetadataProviderException(
        MetadataInvalidRequestError, "maxPartitions must be greater than zero")
    client.listPartitionsTyped(catalog, schema, table)
      .map(partition => PartitionMetadata(
        partition.name, partition.values, partition.location, partition.properties))
      .sortBy(_.name)
      .take(maxPartitions)
  }

  override def getCatalogProperties(catalog: String): Map[String, String] =
    client.getCatalogPropertiesTyped(catalog)
}

/** Thin typed adapter over the existing ClickHouse metadata client. */
class ClickHouseMetadataProvider(
  client: ClickHouseMetadataClient,
  logicalCatalog: String
) extends MetadataProvider {

  MetadataEngines.validateCatalog(logicalCatalog)

  override val source: MetadataSource = JdbcMetadataSource
  override val engine: String = "clickhouse"

  override def listCatalogs(): Seq[CatalogMetadata] = Seq(CatalogMetadata(
    name = logicalCatalog,
    catalogType = DirectCatalogMetadata.catalogType,
    provider = engine,
    properties = getCatalogProperties(logicalCatalog)))

  override def listSchemas(
    catalog: String,
    includeSystemSchemas: Boolean
  ): Seq[SchemaMetadata] = {
    requireCatalog(catalog)
    client.listDatabases(includeSystemSchemas).map(SchemaMetadata(catalog, _))
  }

  override def listTables(catalog: String, schema: String): Seq[TableMetadata] = {
    requireCatalog(catalog)
    val safeSchema = SQLIdentifier.validateIdentifier(schema, "schema")
    val comments = client.listTableComments(safeSchema)
    client.listTables(safeSchema).map { table =>
      TableMetadata(catalog, safeSchema, table, comment = comments.getOrElse(table, ""))
    }
  }

  override def loadTable(catalog: String, schema: String, table: String): TableMetadata = {
    requireCatalog(catalog)
    val safeSchema = SQLIdentifier.validateIdentifier(schema, "schema")
    val safeTable = SQLIdentifier.validateIdentifier(table, "table")
    val listed = listTables(catalog, safeSchema).find(_.name == safeTable).getOrElse {
      throw new MetadataProviderException(MetadataNotFoundError,
        s"Table '$safeSchema.$safeTable' does not exist")
    }
    val primaryKeys = client.listTableKeyInfo(safeSchema, safeTable)._1.toSet
    val columns = client.listColumnDetails(safeSchema, safeTable).zipWithIndex.map {
      case (column, index) => ColumnMetadata(
        name = column.name,
        dataType = column.`type`,
        nullable = column.nullable,
        comment = column.comment,
        ordinalPosition = index + 1,
        defaultValue = Option(column.defaultValue).filter(_.nonEmpty),
        isPrimaryKey = primaryKeys.contains(column.name))
    }
    listed.copy(columns = columns)
  }

  override def getCatalogProperties(catalog: String): Map[String, String] = {
    requireCatalog(catalog)
    DirectCatalogMetadata.properties(engine, client.config.database, "sql")
  }

  override def listDatabasePrivileges(catalog: String): Seq[DatabasePrivilegeMetadata] = {
    requireCatalog(catalog)
    client.listDatabasePrivileges().map { privilege =>
      DatabasePrivilegeMetadata(
        catalog,
        privilege.database,
        privilege.canSelect,
        privilege.canInsert,
        privilege.canUpdate,
        privilege.canDelete,
        privilege.canCreateTable,
        privilege.canCreateDistributedTable)
    }
  }

  private def requireCatalog(catalog: String): Unit =
    if (catalog != logicalCatalog)
      throw new MetadataProviderException(MetadataNotFoundError,
        s"Catalog '$catalog' is not bound to ClickHouse provider '$logicalCatalog'")

  override def close(): Unit = client.close()
}
