package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.config.{ConfigStreamResolver, DorisEndpoints, HiveConnectionOptions}
import org.yaml.snakeyaml.Yaml

import java.net.URI
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters._
import scala.util.Using
import scala.util.control.NonFatal

sealed trait FallbackStrategy { def name: String }
case object GravitinoOnly extends FallbackStrategy { override val name: String = "GRAVITINO_ONLY" }
case object DirectOnly extends FallbackStrategy { override val name: String = "DIRECT_ONLY" }
case object GravitinoThenDirect extends FallbackStrategy {
  override val name: String = "GRAVITINO_THEN_DIRECT"
}

object FallbackStrategy {
  def fromString(value: String): FallbackStrategy =
    Option(value).getOrElse("").trim.toUpperCase(java.util.Locale.ROOT) match {
      case GravitinoOnly.name => GravitinoOnly
      case DirectOnly.name => DirectOnly
      case GravitinoThenDirect.name => GravitinoThenDirect
      case other => throw new MetadataProviderException(
        MetadataInvalidConfigError, s"Unsupported metadata mode: $other")
    }
}

case class DirectMetadataConfig(
  engine: String,
  host: String,
  port: Int = 0,
  username: String = "",
  password: String = "",
  database: Option[String] = None,
  catalog: Option[String] = None,
  authMechanism: Option[String] = None,
  transportMode: Option[String] = None,
  httpPath: Option[String] = None,
  queryTimeoutSeconds: Option[Int] = None,
  connectTimeoutSeconds: Option[Int] = None,
  operationTimeoutSeconds: Option[Int] = None
) {
  /** Legacy Java constructor convenience; the case-class model is versioned with this API. */
  def this(
    engine: String,
    host: String,
    port: Int,
    username: String,
    password: String,
    database: Option[String],
    catalog: Option[String]
  ) = this(
    engine,
    host,
    port,
    username,
    password,
    database,
    catalog,
    None,
    None,
    None,
    None,
    None,
    None)

  /** Legacy Java constructor convenience for the pre-timeout-options shape. */
  def this(
    engine: String,
    host: String,
    port: Int,
    username: String,
    password: String,
    database: Option[String],
    catalog: Option[String],
    authMechanism: Option[String],
    transportMode: Option[String],
    httpPath: Option[String],
    queryTimeoutSeconds: Option[Int]
  ) = this(
    engine,
    host,
    port,
    username,
    password,
    database,
    catalog,
    authMechanism,
    transportMode,
    httpPath,
    queryTimeoutSeconds,
    None,
    None)

  def effectiveOperationTimeoutSeconds: Option[Int] =
    operationTimeoutSeconds.orElse(queryTimeoutSeconds)

  override def toString: String =
    s"DirectMetadataConfig(engine=$engine,host=$host,port=$port,username=$username," +
      s"password=[REDACTED],database=$database,catalog=$catalog," +
      s"authMechanism=$authMechanism,transportMode=$transportMode,httpPath=$httpPath," +
      s"queryTimeoutSeconds=$queryTimeoutSeconds,connectTimeoutSeconds=$connectTimeoutSeconds," +
      s"operationTimeoutSeconds=$operationTimeoutSeconds)"
}

case class GravitinoConnection(
  host: String,
  port: Int,
  username: String = "",
  password: String = "",
  httpTimeoutSeconds: Int = 10,
  uri: Option[String] = None
) {
  /** Preserve the previous Java constructor shape. */
  def this(host: String, port: Int, username: String, password: String, httpTimeoutSeconds: Int) =
    this(host, port, username, password, httpTimeoutSeconds, None)

  /** URI overload for deployments that need HTTPS or a Gravitino path prefix. */
  def this(uri: String, username: String, password: String, httpTimeoutSeconds: Int) =
    this("", 0, username, password, httpTimeoutSeconds, Option(uri))

  override def toString: String =
    s"GravitinoConnection(host=$host,port=$port,username=$username," +
      s"password=[REDACTED],httpTimeoutSeconds=$httpTimeoutSeconds," +
      s"uri=${uri.map(_ => "[CONFIGURED]").getOrElse("")})"
}

object GravitinoConnection {
  def fromUri(
    uri: String,
    username: String = "",
    password: String = "",
    httpTimeoutSeconds: Int = 10
  ): GravitinoConnection =
    new GravitinoConnection(uri, username, password, httpTimeoutSeconds)
}

case class GravitinoMetadataConfig(
  connection: GravitinoConnection,
  metalake: String
)

case class MetadataResolverConfig(
  mode: FallbackStrategy,
  direct: Option[DirectMetadataConfig] = None,
  gravitino: Option[GravitinoMetadataConfig] = None
)

object MetadataResolverConfig {
  private val MetadataKeys = Set("mode", "direct", "gravitino")
  private val DirectMetadataKeys = Set(
    "engine", "host", "port", "username", "password", "database", "catalog",
    "authMechanism", "transportMode", "httpPath", "queryTimeoutSeconds",
    "connectTimeout", "operationTimeout", "connectTimeoutSeconds", "operationTimeoutSeconds")
  private val GravitinoMetadataKeys = Set("connection", "metalake")
  private val GravitinoConnectionKeys = Set(
    "host", "port", "uri", "username", "password", "httpTimeoutSeconds")

  def fromYaml(configPath: String, sectionName: String = "metadata"): MetadataResolverConfig = {
    val section = Using(ConfigStreamResolver.resolve(configPath)) { input =>
      val root = asMap(new Yaml().load[AnyRef](input), "configuration root")
      asMap(required(root, sectionName, "configuration root"), s"'$sectionName' section")
    }.get
    fromMap(section)
  }

  /** Parse a resolver-only document; a metadata envelope may not contain other root sections. */
  def fromResolverMap(document: Map[String, AnyRef]): MetadataResolverConfig = {
    val section = document.get("metadata") match {
      case Some(value) if document.keySet == Set("metadata") =>
        asMap(value, "metadata section")
      case Some(_) =>
        invalid("resolver configuration envelope must contain only the metadata section")
      case None => document
    }
    fromMap(section)
  }

  /** Parse a full application document and ignore sections unrelated to metadata. */
  def fromApplicationMap(document: Map[String, AnyRef], sectionName: String = "metadata"):
    MetadataResolverConfig =
    fromMap(asMap(required(document, sectionName, "configuration root"), s"'$sectionName' section"))

  private[metadata] def fromMap(section: Map[String, AnyRef]): MetadataResolverConfig = {
    rejectUnknown(section, MetadataKeys, "metadata")
    val mode = FallbackStrategy.fromString(string(required(section, "mode", "metadata section")))
    val direct = section.get("direct").map(value => parseDirect(asMap(value, "metadata.direct")))
    val gravitino = section.get("gravitino")
      .map(value => parseGravitino(asMap(value, "metadata.gravitino")))
    val config = MetadataResolverConfig(mode, direct, gravitino)
    validate(config)
    config
  }

  private[metadata] def validate(config: MetadataResolverConfig): Unit = {
    config.mode match {
      case DirectOnly if config.direct.isEmpty =>
        invalid("DIRECT_ONLY requires direct metadata configuration")
      case GravitinoOnly if config.gravitino.isEmpty =>
        invalid("GRAVITINO_ONLY requires Gravitino metadata configuration")
      case GravitinoThenDirect if config.direct.isEmpty || config.gravitino.isEmpty =>
        invalid("GRAVITINO_THEN_DIRECT requires both direct and Gravitino metadata configuration")
      case _ => ()
    }
    config.direct.foreach { direct =>
      val engine = MetadataEngines.canonical(direct.engine)
      if (!Set("clickhouse", "doris", "mysql", "postgresql", "hive").contains(engine))
        invalid(s"Unsupported direct metadata engine '${direct.engine}'")
      if (direct.host.trim.isEmpty) invalid("Direct metadata host must not be empty")
      if (direct.port < 0 || direct.port > 65535)
        invalid("Direct metadata port must be between 1 and 65535 when provided")
      if (direct.catalog.exists(_.trim.isEmpty))
        invalid("Direct metadata catalog must not be blank")
      direct.catalog.foreach(value => MetadataEngines.validateCatalog(value.trim))
      if (engine == "doris") {
        try DorisEndpoints.parse(direct.host, (if (direct.port == 0) 9030 else direct.port).toString)
        catch { case error: IllegalArgumentException => invalid(error.getMessage) }
      }
      if (engine == "hive") validateHive(direct)
    }
    config.gravitino.foreach { gravitino =>
      val connection = gravitino.connection
      connection.uri match {
        case Some(value) => validateEndpoint(value)
        case None =>
          if (connection.host.trim.isEmpty) invalid("Gravitino host must not be empty")
          if (connection.port < 1 || connection.port > 65535)
            invalid("Gravitino port must be between 1 and 65535")
      }
      if (connection.httpTimeoutSeconds < 0)
        invalid("Gravitino HTTP timeout must not be negative")
      if (gravitino.metalake.trim.isEmpty) invalid("Gravitino metalake must not be empty")
    }
  }

  private def parseDirect(values: Map[String, AnyRef]): DirectMetadataConfig = {
    rejectUnknown(values, DirectMetadataKeys, "metadata.direct")
    DirectMetadataConfig(
      engine = string(required(values, "engine", "metadata.direct")),
      host = string(required(values, "host", "metadata.direct")),
      port = optionalInt(values, "port").getOrElse(0),
      username = optionalString(values, "username").getOrElse(""),
      password = optionalString(values, "password").getOrElse(""),
      database = optionalString(values, "database"),
      catalog = optionalString(values, "catalog"),
      authMechanism = optionalString(values, "authMechanism"),
      transportMode = optionalString(values, "transportMode"),
      httpPath = optionalString(values, "httpPath"),
      queryTimeoutSeconds = optionalInt(values, "queryTimeoutSeconds"),
      connectTimeoutSeconds = optionalTimeout(values, "connectTimeoutSeconds", "connectTimeout"),
      operationTimeoutSeconds = optionalTimeout(values, "operationTimeoutSeconds", "operationTimeout"))
  }

  private def validateHive(config: DirectMetadataConfig): Unit = {
    val auth = config.authMechanism.getOrElse("PLAIN")
    val transport = config.transportMode.getOrElse("binary")
    if (!Set("PLAIN", "NOSASL").contains(auth.trim.toUpperCase(java.util.Locale.ROOT)))
      invalid("Hive authMechanism must be PLAIN or NOSASL")
    if (!Set("binary", "http").contains(transport.trim.toLowerCase(java.util.Locale.ROOT)))
      invalid("Hive transportMode must be binary or http")
    if (transport.equalsIgnoreCase("http") && config.httpPath.exists(_.trim.isEmpty))
      invalid("Hive httpPath must not be blank")
    if (config.queryTimeoutSeconds.exists(_ < 0))
      invalid("Hive queryTimeoutSeconds must not be negative")
    if (config.connectTimeoutSeconds.exists(_ < 0))
      invalid("Hive connectTimeoutSeconds must not be negative")
    if (config.operationTimeoutSeconds.exists(_ < 0))
      invalid("Hive operationTimeoutSeconds must not be negative")
    if (config.queryTimeoutSeconds.zip(config.operationTimeoutSeconds).exists {
      case (legacy, canonical) => legacy != canonical
    })
      invalid("Hive queryTimeoutSeconds and operationTimeoutSeconds must match")
  }

  private def parseGravitino(values: Map[String, AnyRef]): GravitinoMetadataConfig = {
    rejectUnknown(values, GravitinoMetadataKeys, "metadata.gravitino")
    val connection = asMap(required(values, "connection", "metadata.gravitino"),
      "metadata.gravitino.connection")
    rejectUnknown(connection, GravitinoConnectionKeys, "metadata.gravitino.connection")
    GravitinoMetadataConfig(
      GravitinoConnection(
        host = optionalString(connection, "host").getOrElse(""),
        port = optionalInt(connection, "port").getOrElse(0),
        username = optionalString(connection, "username").getOrElse(""),
        password = optionalString(connection, "password").getOrElse(""),
        httpTimeoutSeconds = optionalInt(connection, "httpTimeoutSeconds").getOrElse(10),
        uri = optionalString(connection, "uri")),
      string(required(values, "metalake", "metadata.gravitino")))
  }

  private def required(values: Map[String, AnyRef], key: String, path: String): AnyRef =
    values.getOrElse(key, invalid(s"Missing '$key' in $path"))

  private def rejectUnknown(
    values: Map[String, AnyRef],
    allowed: Set[String],
    path: String
  ): Unit = {
    val unknown = values.keySet.diff(allowed).toSeq.sorted
    if (unknown.nonEmpty)
      invalid(s"$path contains unknown fields: ${unknown.mkString(", ")}")
  }

  private def asMap(value: AnyRef, path: String): Map[String, AnyRef] = value match {
    case map: java.util.Map[_, _] => map.asScala.iterator.map { case (key, item) =>
      key.toString -> item.asInstanceOf[AnyRef]
    }.toMap
    case _ => invalid(s"$path must be a mapping")
  }

  private def string(value: AnyRef): String = Option(value).map(_.toString.trim).getOrElse("")

  private def optionalString(values: Map[String, AnyRef], key: String): Option[String] =
    values.get(key).map(string).filter(_.nonEmpty)

  private def optionalInt(values: Map[String, AnyRef], key: String): Option[Int] =
    values.get(key).map(integer(_, s"metadata.direct.$key"))

  private def optionalTimeout(values: Map[String, AnyRef], primary: String, alias: String): Option[Int] = {
    val primaryValue = optionalInt(values, primary)
    val aliasValue = optionalInt(values, alias)
    (primaryValue, aliasValue) match {
      case (Some(left), Some(right)) if left != right =>
        invalid(s"metadata.direct.$primary and metadata.direct.$alias must match")
      case (Some(value), _) => Some(value)
      case (_, Some(value)) => Some(value)
      case _ => None
    }
  }

  private def integer(value: AnyRef, path: String): Int =
    try string(value).toInt
    catch {
      case error: NumberFormatException =>
        throw new MetadataProviderException(
          MetadataInvalidConfigError, s"$path must be an integer", error)
    }

  private def invalid[T](message: String): T =
    throw new MetadataProviderException(MetadataInvalidConfigError, message)

  private def validateEndpoint(value: String): Unit = {
    val uri = try new URI(value.trim)
    catch { case error: IllegalArgumentException => invalid(s"Invalid endpoint URI: ${error.getMessage}") }
    if (!Set("http", "https").contains(Option(uri.getScheme).map(_.toLowerCase(java.util.Locale.ROOT)).getOrElse("")) ||
        uri.getHost == null || Option(uri.getRawAuthority).exists(_.endsWith(":")) ||
        uri.getUserInfo != null || uri.getQuery != null || uri.getFragment != null)
      invalid("Endpoint URI must be an absolute HTTP(S) URI without userinfo, query or fragment")
    if (uri.getPort == 0 || uri.getPort > 65535)
      invalid("Endpoint URI port must be between 1 and 65535")
  }
}

private[metadata] object MetadataEngines {
  def canonical(value: String): String =
    Option(value).map(_.trim.toLowerCase(java.util.Locale.ROOT)).getOrElse("") match {
      case "doris-instance" => "doris"
      case "mysql-instance" => "mysql"
      case "postgresql-database" => "postgresql"
      case other => other
    }

  def defaultCatalog(config: DirectMetadataConfig): String =
    config.catalog.map(_.trim).filter(_.nonEmpty).getOrElse(canonical(config.engine))

  def validateCatalog(value: String): Unit = {
    val routeCharacters = Set('.', '_', '-', '$')
    if (value.isEmpty || value.exists { character =>
      character.isWhitespace || Character.isISOControl(character) ||
        !(character <= 127 && (Character.isLetterOrDigit(character) || routeCharacters.contains(character)))
    }) {
      throw new MetadataProviderException(
        MetadataInvalidConfigError, s"Invalid direct metadata catalog '$value'")
    }
  }
}

class MetadataResolver private[metadata] (
  val config: MetadataResolverConfig,
  gravitinoProvider: Option[MetadataProvider],
  directProvider: Option[MetadataProvider]
) extends AutoCloseable {

  MetadataResolverConfig.validate(config)

  private val closed = new AtomicBoolean(false)
  private val logicalCatalog = config.direct.map(MetadataEngines.defaultCatalog).getOrElse("")

  if (config.mode != DirectOnly && gravitinoProvider.isEmpty)
    invalid("Configured mode requires a Gravitino metadata provider")
  if (config.mode != GravitinoOnly && directProvider.isEmpty)
    invalid("Configured mode requires a direct metadata provider")
  for {
    directConfig <- config.direct
    provider <- directProvider
    if MetadataEngines.canonical(directConfig.engine) != MetadataEngines.canonical(provider.engine)
  } invalid(
    s"Direct provider engine '${provider.engine}' does not match configured engine '${directConfig.engine}'")

  def listCatalogs(): MetadataResult[Seq[CatalogMetadata]] = config.mode match {
    case DirectOnly => executeDirectCatalogs(fallback = false, None, None)
    case GravitinoOnly =>
      execute(gravitinoProvider.get, "", fallback = false, None) { (provider, _) =>
        provider.listCatalogs().sortBy(_.name)
      }
    case GravitinoThenDirect =>
      val primaryError = try {
        return execute(gravitinoProvider.get, logicalCatalog, fallback = false, None) {
          (provider, catalog) => provider match {
            case gravitino: GravitinoMetadataProvider =>
              gravitino.listBoundCatalog(catalog).map(_.copy(name = logicalCatalog))
            case other =>
              other.listCatalogs().find(_.name == catalog)
                .map(value => Seq(value.copy(name = logicalCatalog)))
                .getOrElse(throw new MetadataProviderException(
                  MetadataNotFoundError, s"Gravitino catalog '$catalog' does not exist"))
          }
        }
      } catch {
        case NonFatal(error) => MetadataErrors.classify(error)
      }
      if (!primaryError.errorClass.allowsFallback) throw primaryError
      executeDirectCatalogs(
        fallback = true,
        Some(s"${primaryError.errorClass.name}: Gravitino metadata request failed"),
        Some(primaryError))
  }

  /** Lists native Doris catalogs using the identity of a DIRECT_ONLY Doris resolver. */
  def listDorisCatalogs(): MetadataResult[Seq[DorisCatalogMetadata]] =
    executeDoris(_.listDorisCatalogs())

  /** Lists visible databases in the given native Doris catalog. */
  def listDorisDatabases(catalog: String): MetadataResult[Seq[SchemaMetadata]] =
    executeDoris(_.listDorisDatabases(catalog))

  /** Lists visible table references in the given native Doris catalog and database. */
  def listDorisTables(catalog: String, database: String): MetadataResult[Seq[DorisTableReference]] =
    executeDoris(_.listDorisTables(catalog, database))

  /** Looks up a literal table name across the visible databases of one native Doris catalog. */
  def findDorisTables(catalog: String, table: String): MetadataResult[DorisTableLookup] =
    findDorisTables(catalog, table, None, 0)

  /** Looks up a literal table name with an optional database and a limit (zero means unlimited). */
  def findDorisTables(
    catalog: String,
    table: String,
    database: Option[String],
    maxResults: Int = 0
  ): MetadataResult[DorisTableLookup] =
    executeDoris(_.findDorisTables(catalog, table, database, maxResults))

  def listSchemas(catalog: String): MetadataResult[Seq[SchemaMetadata]] =
    listSchemas(catalog, includeSystemSchemas = true)

  def listSchemas(
    catalog: String,
    includeSystemSchemas: Boolean
  ): MetadataResult[Seq[SchemaMetadata]] =
    resolve(catalog) { (provider, effectiveCatalog) =>
      provider.listSchemas(effectiveCatalog, includeSystemSchemas).sortBy(_.name)
    }

  def listDatabasePrivileges(catalog: String): MetadataResult[Seq[DatabasePrivilegeMetadata]] =
    resolve(catalog) { (provider, effectiveCatalog) =>
      provider.listDatabasePrivileges(effectiveCatalog)
        .map(_.copy(catalog = catalog)).sortBy(_.name)
    }

  def listTables(catalog: String, schema: String): MetadataResult[Seq[TableMetadata]] =
    resolve(catalog) { (provider, effectiveCatalog) =>
      provider.listTables(effectiveCatalog, schema).sortBy(_.name)
    }

  def loadTable(catalog: String, schema: String, table: String): MetadataResult[TableMetadata] =
    resolve(catalog) { (provider, effectiveCatalog) =>
      provider.loadTable(effectiveCatalog, schema, table)
    }

  def listColumns(
    catalog: String,
    schema: String,
    table: String
  ): MetadataResult[Seq[ColumnMetadata]] =
    resolve(catalog) { (provider, effectiveCatalog) =>
      provider.listColumns(effectiveCatalog, schema, table)
        .sortBy(column => (column.ordinalPosition, column.name))
    }

  def getCatalogProperties(catalog: String): MetadataResult[Map[String, String]] =
    resolve(catalog) { (provider, effectiveCatalog) =>
      provider.getCatalogProperties(effectiveCatalog)
    }

  def listPartitions(
    catalog: String,
    schema: String,
    table: String,
    maxPartitions: Int
  ): MetadataResult[Seq[PartitionMetadata]] = {
    if (maxPartitions <= 0)
      throw new MetadataProviderException(
        MetadataInvalidRequestError, "maxPartitions must be greater than zero")
    if (config.mode != GravitinoOnly && catalog != logicalCatalog)
      throw new MetadataProviderException(
        MetadataNotFoundError,
        s"Catalog '$catalog' is not bound to resolver catalog '$logicalCatalog'")

    val (provider, effectiveCatalog) = config.mode match {
      case DirectOnly => directProvider.get -> logicalCatalog
      case GravitinoOnly | GravitinoThenDirect => gravitinoProvider.get -> catalog
    }
    execute(provider, effectiveCatalog, fallback = false, None) { (selected, selectedCatalog) =>
      selected.listPartitions(selectedCatalog, schema, table, maxPartitions).sortBy(_.name)
    }
  }

  private def executeDoris[T](call: DorisInstanceMetadataProvider => T): MetadataResult[T] = {
    val direct = directProvider.map {
      case owned: OwnedMetadataProvider => owned.delegate
      case provider => provider
    }
    direct match {
      case Some(doris: DorisInstanceMetadataProvider) if config.mode == DirectOnly =>
        execute(doris, "", fallback = false, None) { (_, _) => call(doris) }
      case _ => throw new MetadataProviderException(MetadataUnavailableError,
        "Native Doris metadata requires a DIRECT_ONLY Doris resolver")
    }
  }

  private def resolve[T](
    catalog: String
  )(call: (MetadataProvider, String) => T): MetadataResult[T] = {
    if (config.mode != GravitinoOnly && catalog != logicalCatalog)
      throw new MetadataProviderException(
        MetadataNotFoundError,
        s"Catalog '$catalog' is not bound to resolver catalog '$logicalCatalog'")

    config.mode match {
      case DirectOnly =>
        execute(directProvider.get, logicalCatalog, fallback = false, None)(call)
      case GravitinoOnly =>
        execute(gravitinoProvider.get, catalog, fallback = false, None)(call)
      case GravitinoThenDirect =>
        val primaryError = try {
          return execute(gravitinoProvider.get, catalog, fallback = false, None)(call)
        } catch {
          case NonFatal(error) => MetadataErrors.classify(error)
        }
        if (!primaryError.errorClass.allowsFallback) throw primaryError
        try {
          execute(directProvider.get, logicalCatalog, fallback = true,
            Some(s"${primaryError.errorClass.name}: Gravitino metadata request failed"))(call)
        } catch {
          case NonFatal(directError) =>
            throw combinedFailure(primaryError, MetadataErrors.classify(directError))
        }
    }
  }

  private def executeDirectCatalogs(
    fallback: Boolean,
    reason: Option[String],
    primary: Option[MetadataProviderException]
  ): MetadataResult[Seq[CatalogMetadata]] = try {
    execute(directProvider.get, logicalCatalog, fallback, reason) { (provider, catalog) =>
      provider.listCatalogs() match {
        case Seq(value) if value.name == catalog => Seq(value.copy(name = logicalCatalog))
        case _ => throw new MetadataProviderException(
          MetadataMappingError,
          s"Direct provider must return exactly logical catalog '$catalog'")
      }
    }
  } catch {
    case NonFatal(error) if primary.isDefined =>
      throw combinedFailure(primary.get, MetadataErrors.classify(error))
  }

  private def execute[T](
    provider: MetadataProvider,
    catalog: String,
    fallback: Boolean,
    fallbackReason: Option[String]
  )(call: (MetadataProvider, String) => T): MetadataResult[T] = {
    val value = try call(provider, catalog)
    catch { case NonFatal(error) => throw MetadataErrors.classify(error) }
    MetadataResult(value, provider.source, fallback, fallbackReason)
  }

  private def combinedFailure(
    primary: MetadataProviderException,
    direct: MetadataProviderException
  ): MetadataProviderException = {
    val combined = new MetadataProviderException(
      direct.errorClass,
      s"Gravitino metadata failed (${primary.errorClass.name}): ${MetadataErrors.safeMessage(primary)}; " +
        s"direct metadata failed (${direct.errorClass.name}): ${MetadataErrors.safeMessage(direct)}",
      direct)
    combined.addSuppressed(primary)
    combined
  }

  private def invalid[T](message: String): T =
    throw new MetadataProviderException(MetadataInvalidConfigError, message)

  override def close(): Unit = if (closed.compareAndSet(false, true)) {
    var first: Throwable = null
    (gravitinoProvider.toSeq ++ directProvider.toSeq).distinct.foreach { provider =>
      try provider.close()
      catch {
        case NonFatal(error) if first == null => first = error
        case NonFatal(_) => ()
      }
    }
    if (first != null) throw first
  }
}
