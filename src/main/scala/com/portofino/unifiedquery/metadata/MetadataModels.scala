package com.portofino.unifiedquery.metadata

sealed trait MetadataSource { def name: String }
case object GravitinoMetadataSource extends MetadataSource { override val name: String = "GRAVITINO" }
case object JdbcMetadataSource extends MetadataSource { override val name: String = "JDBC" }

sealed trait MetadataErrorClass {
  def name: String
  def allowsFallback: Boolean
}
case object MetadataNetworkError extends MetadataErrorClass {
  override val name: String = "NETWORK"
  override val allowsFallback: Boolean = true
}
case object MetadataTimeoutError extends MetadataErrorClass {
  override val name: String = "TIMEOUT"
  override val allowsFallback: Boolean = true
}
case object MetadataUnavailableError extends MetadataErrorClass {
  override val name: String = "UNAVAILABLE"
  override val allowsFallback: Boolean = true
}
case object MetadataOverloadedError extends MetadataErrorClass {
  override val name: String = "OVERLOADED"
  override val allowsFallback: Boolean = true
}
case object MetadataAuthenticationError extends MetadataErrorClass {
  override val name: String = "AUTHENTICATION"
  override val allowsFallback: Boolean = false
}
case object MetadataPermissionError extends MetadataErrorClass {
  override val name: String = "PERMISSION"
  override val allowsFallback: Boolean = false
}
case object MetadataNotFoundError extends MetadataErrorClass {
  override val name: String = "NOT_FOUND"
  override val allowsFallback: Boolean = false
}
case object MetadataInvalidRequestError extends MetadataErrorClass {
  override val name: String = "INVALID_REQUEST"
  override val allowsFallback: Boolean = false
}
case object MetadataInvalidConfigError extends MetadataErrorClass {
  override val name: String = "INVALID_CONFIG"
  override val allowsFallback: Boolean = false
}
case object MetadataMappingError extends MetadataErrorClass {
  override val name: String = "MAPPING"
  override val allowsFallback: Boolean = false
}
case object MetadataUnknownError extends MetadataErrorClass {
  override val name: String = "UNKNOWN"
  override val allowsFallback: Boolean = false
}

final class MetadataProviderException(
  val errorClass: MetadataErrorClass,
  message: String,
  cause: Throwable = null
) extends RuntimeException(message, cause)

case class CatalogMetadata(
  name: String,
  catalogType: String = "",
  provider: String = "",
  properties: Map[String, String] = Map.empty
)

/** Native name and type returned by Doris SHOW CATALOGS. */
case class DorisCatalogMetadata(name: String, catalogType: String)

/** Visible Doris table or view and its quoted SQL reference. */
case class DorisTableReference(catalog: String, database: String, name: String, qualifiedName: String)

/** Exact matches in database order, with evidence that a result limit was exceeded. */
case class DorisTableLookup(matches: Seq[DorisTableReference], truncated: Boolean)

case class SchemaMetadata(
  catalog: String,
  name: String,
  comment: String = "",
  properties: Map[String, String] = Map.empty,
  tables: Seq[TableMetadata] = Seq.empty
)

case class DatabasePrivilegeMetadata(
  catalog: String,
  name: String,
  canSelect: Option[Boolean] = None,
  canInsert: Option[Boolean] = None,
  canUpdate: Option[Boolean] = None,
  canDelete: Option[Boolean] = None,
  canCreateTable: Option[Boolean] = None,
  canCreateDistributedTable: Option[Boolean] = None
)

case class ColumnMetadata(
  name: String,
  dataType: String,
  nullable: Boolean,
  comment: String = "",
  ordinalPosition: Int = 0,
  defaultValue: Option[String] = None,
  isPrimaryKey: Boolean = false,
  isPartitionKey: Boolean = false,
  properties: Map[String, String] = Map.empty
)

case class PartitionMetadata(
  name: String,
  values: Map[String, String] = Map.empty,
  location: Option[String] = None,
  properties: Map[String, String] = Map.empty
)

case class TableMetadata(
  catalog: String,
  schema: String,
  name: String,
  tableType: String = "TABLE",
  comment: String = "",
  owner: Option[String] = None,
  location: Option[String] = None,
  storageFormat: Option[String] = None,
  serde: Option[String] = None,
  columns: Seq[ColumnMetadata] = Seq.empty,
  partitionKeys: Seq[ColumnMetadata] = Seq.empty,
  partitions: Seq[PartitionMetadata] = Seq.empty,
  properties: Map[String, String] = Map.empty
)

case class MetadataResult[+T](
  data: T,
  source: MetadataSource,
  fallback: Boolean,
  fallbackReason: Option[String] = None
)
