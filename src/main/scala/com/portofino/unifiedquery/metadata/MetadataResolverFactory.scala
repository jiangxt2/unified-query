package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.config.{
  ClickHouseConfig,
  DorisConfig,
  EngineConfig,
  GravitinoConfig,
  HiveConnectionOptions,
  HiveConfig,
  MySQLConfig,
  PostgreSQLConfig
}
import com.portofino.unifiedquery.connector.{
  ClickHouseEngine,
  ClickHouseMetadataClient,
  ConnectionPools,
  DorisEngine,
  Engine,
  GravitinoClient,
  HiveEngine,
  MySQLEngine,
  PostgreSQLEngine
}

import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal

/** Creates one unified resolver and owns every direct connection pool it opens. */
object MetadataResolverFactory {

  def newResolver(config: MetadataResolverConfig): MetadataResolver = {
    MetadataResolverConfig.validate(config)

    var gravitino: Option[MetadataProvider] = None
    var direct: Option[MetadataProvider] = None
    try {
      gravitino = if (config.mode == DirectOnly) None else config.gravitino.map { value =>
        val connection = value.connection
        val client = connection.uri match {
          case Some(uri) => new GravitinoClient(
            uri.trim,
            value.metalake.trim,
            Option(connection.username).filter(_.nonEmpty),
            Option(connection.password).filter(_ => connection.username.nonEmpty),
            connection.httpTimeoutSeconds)
          case None =>
            val clientConfig = GravitinoConfig(
              connection.host,
              connection.port.toString,
              value.metalake.trim,
              connection.username,
              connection.password,
              connection.httpTimeoutSeconds)
            new GravitinoClient(clientConfig)
        }
        new GravitinoMetadataProvider(client): MetadataProvider
      }

      direct = if (config.mode == GravitinoOnly) None else config.direct.map(createDirectProvider)
      new MetadataResolver(config, gravitino, direct)
    }
    catch {
      case NonFatal(error) =>
        (direct.toSeq ++ gravitino.toSeq).distinct.foreach { provider =>
          try provider.close() catch { case NonFatal(_) => () }
        }
        throw error
    }
  }

  private[metadata] def assemble(
    config: MetadataResolverConfig,
    gravitinoProvider: Option[MetadataProvider],
    directProvider: Option[MetadataProvider]
  ): MetadataResolver = {
    MetadataResolverConfig.validate(config)
    new MetadataResolver(config, gravitinoProvider, directProvider)
  }

  private def createDirectProvider(config: DirectMetadataConfig): MetadataProvider = {
    val normalized = normalizeDirect(config)
    val engine = engineFor(normalized.engine)
    val engineConfig = connectionConfig(normalized)
    val pools = new ConnectionPools()
    try {
      pools.register(engine, engineConfig)
      val delegate: MetadataProvider = engine match {
        case ClickHouseEngine =>
          val clickHouse = engineConfig.asInstanceOf[ClickHouseConfig]
          new ClickHouseMetadataProvider(
            new ClickHouseMetadataClient(clickHouse, Some(pools)), normalized.catalog.get)
        case DorisEngine =>
          new DorisInstanceMetadataProvider(pools, normalized.catalog.get, normalized.database.get)
        case MySQLEngine =>
          val mysql = engineConfig.asInstanceOf[MySQLConfig]
          new JdbcMetadataProvider(
            pools,
            MySQLEngine,
            normalized.catalog.get,
            physicalCatalog = Some(mysql.database),
            defaultSchema = None,
            metadataScope = JdbcMetadataScope.MySqlInstance)
        case PostgreSQLEngine =>
          val postgresql = engineConfig.asInstanceOf[PostgreSQLConfig]
          new JdbcMetadataProvider(
            pools,
            PostgreSQLEngine,
            normalized.catalog.get,
            physicalCatalog = Some(postgresql.database),
            defaultSchema = None,
            metadataScope = JdbcMetadataScope.PostgreSqlDatabase)
        case HiveEngine =>
          new HiveServer2MetadataProvider(pools, normalized.catalog.get, normalized.database.get)
        case other => throw new MetadataProviderException(
          MetadataInvalidConfigError, s"Unsupported direct metadata engine '${other.name}'")
      }
      new OwnedMetadataProvider(delegate, pools)
    } catch {
      case NonFatal(error) =>
        pools.closeAllPools()
        throw MetadataErrors.classify(error)
    }
  }

  private def normalizeDirect(config: DirectMetadataConfig): DirectMetadataConfig = {
    val engine = MetadataEngines.canonical(config.engine)
    val port = if (config.port != 0) config.port else engine match {
      case "clickhouse" => 9000
      case "doris" => 9030
      case "mysql" => 3306
      case "postgresql" => 5432
      case "hive" => 10000
    }
    val database = config.database.map(_.trim).filter(_.nonEmpty).orElse(engine match {
      case "clickhouse" => Some("default")
      case "doris" | "mysql" => Some("information_schema")
      case "postgresql" => Some("postgres")
      case "hive" => Some("default")
    })
    config.copy(
      engine = engine,
      host = config.host.trim,
      port = port,
      database = database,
      catalog = Some(MetadataEngines.defaultCatalog(config)))
  }

  private def connectionConfig(config: DirectMetadataConfig): EngineConfig =
    config.engine match {
      case "clickhouse" => ClickHouseConfig(
        config.host,
        config.port.toString,
        config.username,
        config.password,
        protocol = "native",
        database = config.database.get)
      case "doris" => DorisConfig(
        config.host, config.port.toString, config.username, config.password, config.database.get)
      case "mysql" => MySQLConfig(
        config.host, config.port.toString, config.username, config.password, config.database.get)
      case "postgresql" => PostgreSQLConfig(
        config.host,
        config.port.toString,
        config.username,
        config.password,
        config.database.get,
        schema = "public")
      case "hive" => {
        val base = HiveConfig(
          config.host,
          config.port.toString,
          config.username,
          config.password,
          config.database.get,
          queryTimeoutSeconds = config.effectiveOperationTimeoutSeconds.getOrElse(0))
        val withOptions = HiveConfig.withConnectionOptions(
          base,
          HiveConnectionOptions(
            authMechanism = config.authMechanism.getOrElse(
              if (config.username.nonEmpty) "PLAIN" else "NOSASL"),
            transportMode = config.transportMode.getOrElse("binary"),
            httpPath = config.httpPath.getOrElse("cliservice")))
        HiveConfig.withMetadataConnectionTimeout(withOptions, config.connectTimeoutSeconds)
      }
    }

  private def engineFor(value: String): Engine = MetadataEngines.canonical(value) match {
    case "clickhouse" => ClickHouseEngine
    case "doris" => DorisEngine
    case "mysql" => MySQLEngine
    case "postgresql" => PostgreSQLEngine
    case "hive" => HiveEngine
    case other => throw new MetadataProviderException(
      MetadataInvalidConfigError, s"Unsupported direct metadata engine '$other'")
  }
}

private[metadata] class OwnedMetadataProvider(
  private[metadata] val delegate: MetadataProvider,
  pools: ConnectionPools
) extends MetadataProvider {
  private val closed = new AtomicBoolean(false)

  override def source: MetadataSource = delegate.source
  override def engine: String = delegate.engine
  override def listCatalogs(): Seq[CatalogMetadata] = delegate.listCatalogs()
  override def listSchemas(
    catalog: String,
    includeSystemSchemas: Boolean
  ): Seq[SchemaMetadata] = delegate.listSchemas(catalog, includeSystemSchemas)
  override def listTables(catalog: String, schema: String): Seq[TableMetadata] =
    delegate.listTables(catalog, schema)
  override def loadTable(catalog: String, schema: String, table: String): TableMetadata =
    delegate.loadTable(catalog, schema, table)
  override def listColumns(catalog: String, schema: String, table: String): Seq[ColumnMetadata] =
    delegate.listColumns(catalog, schema, table)
  override def listPartitions(
    catalog: String,
    schema: String,
    table: String,
    maxPartitions: Int
  ): Seq[PartitionMetadata] = delegate.listPartitions(catalog, schema, table, maxPartitions)
  override def getCatalogProperties(catalog: String): Map[String, String] =
    delegate.getCatalogProperties(catalog)
  override def listDatabasePrivileges(catalog: String): Seq[DatabasePrivilegeMetadata] =
    delegate.listDatabasePrivileges(catalog)

  override def close(): Unit = if (closed.compareAndSet(false, true)) {
    var first: Throwable = null
    try delegate.close()
    catch { case NonFatal(error) => first = error }
    try pools.closeAllPools()
    catch { case NonFatal(error) if first == null => first = error }
    if (first != null) throw first
  }
}
