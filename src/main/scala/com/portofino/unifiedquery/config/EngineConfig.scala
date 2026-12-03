package com.portofino.unifiedquery.config

import com.zaxxer.hikari.HikariConfig
import org.slf4j.{Logger, LoggerFactory}
import org.yaml.snakeyaml.Yaml

import java.util.Properties
import java.io.{File, FileInputStream, InputStream}
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import scala.language.implicitConversions
import scala.util.Using
import scala.jdk.CollectionConverters._

/**
 * Resolve configuration from the filesystem first, then the classpath.
 *
 * An application.yml in the project root takes precedence;
 * otherwise the SDK uses the classpath resource bundled in the JAR.
 */
private[unifiedquery] object ConfigStreamResolver {
  def resolve(path: String): InputStream = {
    val file = new File(path)
    if (file.exists()) {
      new FileInputStream(file)
    } else {
      Option(getClass.getResourceAsStream(path))
        .getOrElse(throw new IllegalArgumentException(
          s"$path not found on filesystem or classpath"
        ))
    }
  }
}

/**
 * Column definition
 *
 * @param name     Column name
 * @param dataType Data type
 * @param comment  Comment
 */
case class Column(
  name: String,
  dataType: String,
  comment: String = ""
)

/**
 * Configuration trait for different OLAP engines.
 *
 * Handles loading connection parameters from properties files.
 *
 */
sealed trait EngineConfig {

  protected val logger: Logger = LoggerFactory.getLogger(getClass)

  def host: String
  def port: String
  def username: String
  def password: String
  def jdbcUrl: String
  def driverClass: String
  def readOnly: Boolean = false
  def defaultFetchSize: Int = 0
  def queryTimeoutSeconds: Int = 0
  def connectionInitSql: Option[String] = None
  def dataSourceProperties: Map[String, String] = Map.empty
  private[unifiedquery] def safeJdbcUrl: String = EngineConfig.redactSensitive(jdbcUrl)

  // HikariCP configuration parameters (loaded from hikari.properties)
  def hikariConfig: Properties = EngineConfig.hikariProperties
  /** Optional per-config connection acquisition timeout override in milliseconds. */
  def hikariConnectionTimeoutMs: Option[Long] = None

  override def toString: String =
    s"${getClass.getSimpleName}(host=$host, port=$port, username=$username, password=***, " +
      s"jdbcUrl=$safeJdbcUrl, driverClass=$driverClass)"
}

object EngineConfig {
  private val logger = LoggerFactory.getLogger(getClass)
  private val SensitiveJdbcProperty =
    "(?i)((?:^|[;?&])[^;?&=]*(?:password|secret|token|credential)[^;?&=]*=)[^;?&\\s]*".r
  private val JdbcUserInfo = "(?i)(jdbc:[^:]+://)[^/@\\s]+@".r

  private[unifiedquery] def redactSensitive(value: String): String = {
    val propertiesRedacted = SensitiveJdbcProperty.replaceAllIn(
      Option(value).getOrElse(""), matched => s"${matched.group(1)}***")
    JdbcUserInfo.replaceAllIn(propertiesRedacted, matched => s"${matched.group(1)}***@")
  }

  // Load HikariCP configuration once and share across all engine configs
  lazy val hikariProperties: Properties = {
    logger.info("Loading HikariCP configuration from /hikari.properties")
    val props = new Properties()
    Option(getClass.getResourceAsStream("/hikari.properties")) match {
      case Some(stream) =>
        Using(stream) { is =>
          props.load(is)
          logger.info("HikariCP configuration loaded successfully")
        }.recover { case exp =>
          logger.error("Failed to load HikariCP configuration", exp)
        }
      case None =>
        logger.warn("HikariCP configuration file not found, using default values")
    }
    props
  }
}

private[config] object JdbcUrlBuilder {
  private val logger = LoggerFactory.getLogger(getClass)
  private val SensitiveKeyParts = Seq("password", "secret", "token", "credential")

  def build(
    baseUrl: String,
    requiredProperties: Map[String, String],
    extraProperties: Map[String, String]
  ): String = {
    val sensitiveKeys = extraProperties.keys.filter { key =>
      val normalized = key.toLowerCase(java.util.Locale.ROOT)
      SensitiveKeyParts.exists(normalized.contains)
    }.toSeq.sorted
    require(sensitiveKeys.isEmpty,
      s"Sensitive JDBC URL properties are not allowed: ${sensitiveKeys.mkString(", ")}. " +
        "Use dataSourceProperties instead")

    val requiredKeysIgnoreCase = requiredProperties.keySet
      .map(_.toLowerCase(java.util.Locale.ROOT))
    val conflictingKeys = extraProperties.keys.filter { key =>
      requiredKeysIgnoreCase.contains(key.toLowerCase(java.util.Locale.ROOT))
    }.toSeq.sorted
    if (conflictingKeys.nonEmpty) {
      logger.warn(
        "Ignoring extra JDBC URL properties overridden by required settings: {}",
        conflictingKeys.mkString(", "))
    }
    val properties = (extraProperties -- conflictingKeys) ++ requiredProperties
    if (properties.isEmpty) baseUrl
    else {
      val query = properties.toSeq.sortBy(_._1).map { case (key, value) =>
        s"${encode(key)}=${encode(value)}"
      }.mkString("&")
      s"$baseUrl?$query"
    }
  }

  private def encode(value: String): String =
    URLEncoder.encode(value, StandardCharsets.UTF_8.name()).replace("+", "%20")
}

private[config] object YamlConfigSection {
  def load(configPath: String, sectionName: String): Map[String, AnyRef] = {
    val yaml = new Yaml()
    Using(ConfigStreamResolver.resolve(configPath)) { input =>
      val root = yaml.load(input).asInstanceOf[java.util.Map[String, AnyRef]].asScala
      root.getOrElse(sectionName,
        throw new IllegalArgumentException(s"Missing '$sectionName' configuration in $configPath"))
        .asInstanceOf[java.util.Map[String, AnyRef]].asScala.toMap
    }.get
  }

  def string(config: Map[String, AnyRef], key: String): String =
    config.getOrElse(key, throw new IllegalArgumentException(s"Missing $key")).toString

  def optionalString(config: Map[String, AnyRef], key: String): Option[String] =
    config.get(key).map(_.toString).filter(_.nonEmpty)

  def boolean(config: Map[String, AnyRef], key: String, default: Boolean): Boolean =
    config.get(key).map {
      case value: java.lang.Boolean => value.booleanValue()
      case value: java.lang.Number if value.toString == "1" => true
      case value: java.lang.Number if value.toString == "0" => false
      case value: String => value.trim.toLowerCase(java.util.Locale.ROOT) match {
        case "true" | "1" | "yes" | "on" => true
        case "false" | "0" | "no" | "off" => false
        case _ => throw new IllegalArgumentException(
          s"Invalid boolean value for '$key': '$value'")
      }
      case value => throw new IllegalArgumentException(
        s"Invalid boolean value for '$key': '$value'")
    }.getOrElse(default)

  def int(config: Map[String, AnyRef], key: String, default: Int): Int =
    config.get(key).map { value =>
      try value.toString.toInt
      catch {
        case error: NumberFormatException =>
          throw new IllegalArgumentException(
            s"Invalid integer value for '$key': '$value'", error)
      }
    }.getOrElse(default)

  def stringMap(config: Map[String, AnyRef], key: String): Map[String, String] =
    config.get(key).map {
      _.asInstanceOf[java.util.Map[String, AnyRef]].asScala
        .iterator.map { case (property, value) => property -> value.toString }.toMap
    }.getOrElse(Map.empty)
}

case class ClickHouseConfig(
  host: String,
  port: String,
  username: String,
  password: String,
  protocol: String,
  database: String = "default"
) extends EngineConfig {

  logger.info("Initializing ClickHouse configuration")

  private val effectiveProtocol: String = protocol.trim.toLowerCase

  require(database.nonEmpty, "ClickHouse database must not be empty")

  private val httpUrl: String = s"jdbc:clickhouse://$host:$port/$database"
  private val httpDriverClass: String = "com.clickhouse.jdbc.ClickHouseDriver"
  private val jdbcUrlConfig: String = s"jdbc:mysql://$host:$port/$database"
  private val jdbcDriverClassConfig: String = "com.mysql.cj.jdbc.Driver"

  // Reject unknown protocols instead of silently selecting MySQL.
  // native/tcp uses the clickhouse-native-jdbc TCP driver, default port 9000.
  private val supportedProtocols = Set("http", "clickhouse", "mysql", "native", "tcp")
  if (!supportedProtocols.contains(effectiveProtocol)) {
    throw new IllegalArgumentException(
      s"Unsupported ClickHouse protocol: '$protocol'. Options: http/clickhouse (HTTP, 8123), " +
        "mysql (9004), native/tcp (native TCP, 9000)")
  }

  override val jdbcUrl: String = effectiveProtocol match {
    case "clickhouse" | "http" => httpUrl
    case "native" | "tcp" => s"jdbc:clickhouse://$host:$port/$database"
    case "mysql" => jdbcUrlConfig
  }

  override val driverClass: String = effectiveProtocol match {
    case "clickhouse" | "http" => httpDriverClass
    case "native" | "tcp" => "com.github.housepower.jdbc.ClickHouseDriver"
    case "mysql" => jdbcDriverClassConfig
  }

  logger.info(s"ClickHouse config loaded - Protocol: $effectiveProtocol, JDBC URL: $safeJdbcUrl, Driver: $driverClass, Username: $username")
}

object ClickHouseConfig {

  /**
   * Load configuration from application.yml.
   */
  def apply(configPath: String): ClickHouseConfig = loadFromYaml(configPath)

  /**
   * Construct with values supplied by the caller or external configuration.
   * Only host/port/username/password/protocol are needed; URL and driver are derived.
   */
  def apply(
    host: String,
    port: String,
    username: String,
    password: String,
    protocol: String = "clickhouse",
    database: String = "default"
  ): ClickHouseConfig = {
    new ClickHouseConfig(
      host = host,
      port = port,
      username = username,
      password = password,
      protocol = protocol.toLowerCase,
      database = database
    )
  }

  private def loadFromYaml(configPath: String): ClickHouseConfig = {
    val yaml = new Yaml()
    Using(ConfigStreamResolver.resolve(configPath)) { input =>
      val root = yaml.load(input).asInstanceOf[java.util.Map[String, AnyRef]].asScala
      val ck = root("clickhouse").asInstanceOf[java.util.Map[String, AnyRef]].asScala
      new ClickHouseConfig(
        host = ck("host").toString,
        port = ck("port").toString,
        username = ck("username").toString,
        password = ck.getOrElse("password", "").toString,
        protocol = ck.getOrElse("protocol", "clickhouse").toString.toLowerCase,
        database = ck.getOrElse("database", "default").toString
      )
    }.get
  }
}

case class DorisConfig(
  host: String,
  port: String,
  username: String,
  password: String,
  database: String = "test"
) extends EngineConfig {

  logger.info("Initializing Doris configuration")

  private[config] val endpoints: Seq[(String, Int)] = DorisEndpoints.parse(host, port)

  private val dorisUrlParams = Map(
    "useServerPrepStmts" -> "false",
    "cachePrepStmts" -> "true",
    "useSSL" -> "false",
    "useEncryption" -> "false",
    // MySQL Connector/J sends executeBatch entries individually by default;
    // multi-value INSERT improves Doris throughput (recommended by Doris).
    "rewriteBatchedStatements" -> "true"
  ) ++ (if (endpoints.size > 1) Map(
    "connectTimeout" -> "10000",
    "failOverReadOnly" -> "false") else Map.empty[String, String])

  private val urlQuery = dorisUrlParams.map { case (key, value) => s"$key=$value" }.mkString("&")

  private[config] def endpointJdbcUrls: Seq[String] = endpoints.map { endpoint =>
    s"jdbc:mysql://${DorisEndpoints.render(endpoint)}/$database?$urlQuery"
  }

  override val jdbcUrl: String =
    s"jdbc:mysql://${endpoints.map(DorisEndpoints.render).mkString(",")}/$database?$urlQuery"
  override val driverClass: String = "com.mysql.cj.jdbc.Driver"

  logger.info(s"Doris config loaded - Host: $host:$port, Database: $database, Username: $username, Driver: $driverClass")
  logger.debug(s"Doris JDBC URL: $safeJdbcUrl")
  logger.debug(s"Doris URL parameters: ${dorisUrlParams.mkString(", ")}")
}

object DorisConfig {

  /**
   * Load configuration from application.yml.
   */
  def apply(configPath: String): DorisConfig = loadFromYaml(configPath)

  /**
   * Construct with values supplied by the caller or external configuration.
   * Only host/port/username/password/database are needed; URL and driver are derived.
   */
  def apply(
    host: String,
    port: String,
    username: String,
    password: String,
    database: String = "test"
  ): DorisConfig = {
    new DorisConfig(
      host = host,
      port = port,
      username = username,
      password = password,
      database = database
    )
  }

  private def loadFromYaml(configPath: String): DorisConfig = {
    val yaml = new Yaml()
    Using(ConfigStreamResolver.resolve(configPath)) { input =>
      val root = yaml.load(input).asInstanceOf[java.util.Map[String, AnyRef]].asScala
      val doris = root("doris").asInstanceOf[java.util.Map[String, AnyRef]].asScala
      new DorisConfig(
        host = doris("host").toString,
        port = doris("port").toString,
        username = doris("username").toString,
        password = doris.getOrElse("password", "").toString,
        database = doris.getOrElse("database", "test").toString
      )
    }.get
  }
}

case class MySQLConfig(
  host: String,
  port: String,
  username: String,
  password: String,
  database: String,
  sslMode: String = "PREFERRED",
  connectTimeoutMs: Int = 10000,
  socketTimeoutMs: Int = 0,
  override val readOnly: Boolean = false,
  override val connectionInitSql: Option[String] = None,
  extraProperties: Map[String, String] = Map.empty,
  override val dataSourceProperties: Map[String, String] = Map.empty
) extends EngineConfig {

  private val supportedSslModes =
    Set("DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY")
  val effectiveSslMode: String = sslMode.trim.toUpperCase(java.util.Locale.ROOT)

  require(host.nonEmpty, "MySQL host must not be empty")
  require(port.nonEmpty, "MySQL port must not be empty")
  require(database.nonEmpty, "MySQL database must not be empty")
  require(supportedSslModes.contains(effectiveSslMode),
    s"Unsupported MySQL sslMode: $sslMode")
  require(connectTimeoutMs >= 0, "MySQL connectTimeoutMs must be non-negative")
  require(socketTimeoutMs >= 0, "MySQL socketTimeoutMs must be non-negative")

  override val driverClass: String = "com.mysql.cj.jdbc.Driver"
  override val jdbcUrl: String = JdbcUrlBuilder.build(
    s"jdbc:mysql://$host:$port/$database",
    Map(
      "connectTimeout" -> connectTimeoutMs.toString,
      "rewriteBatchedStatements" -> "true",
      "socketTimeout" -> socketTimeoutMs.toString,
      "sslMode" -> effectiveSslMode
    ),
    extraProperties
  )
}

object MySQLConfig {
  def apply(configPath: String): MySQLConfig = {
    val config = YamlConfigSection.load(configPath, "mysql")
    new MySQLConfig(
      host = YamlConfigSection.string(config, "host"),
      port = YamlConfigSection.string(config, "port"),
      username = YamlConfigSection.string(config, "username"),
      password = config.getOrElse("password", "").toString,
      database = YamlConfigSection.string(config, "database"),
      sslMode = config.getOrElse("sslMode", "PREFERRED").toString,
      connectTimeoutMs = YamlConfigSection.int(config, "connectTimeoutMs", 10000),
      socketTimeoutMs = YamlConfigSection.int(config, "socketTimeoutMs", 0),
      readOnly = YamlConfigSection.boolean(config, "readOnly", default = false),
      connectionInitSql = YamlConfigSection.optionalString(config, "connectionInitSql"),
      extraProperties = YamlConfigSection.stringMap(config, "extraProperties"),
      dataSourceProperties = YamlConfigSection.stringMap(config, "dataSourceProperties")
    )
  }
}

case class PostgreSQLConfig(
  host: String,
  port: String,
  username: String,
  password: String,
  database: String,
  schema: String = "public",
  sslMode: String = "disable",
  connectTimeoutSeconds: Int = 10,
  socketTimeoutSeconds: Int = 0,
  override val queryTimeoutSeconds: Int = 0,
  applicationName: String = "unified-query",
  sslRootCert: Option[String] = None,
  sslCert: Option[String] = None,
  sslKey: Option[String] = None,
  override val readOnly: Boolean = false,
  override val connectionInitSql: Option[String] = None,
  extraProperties: Map[String, String] = Map.empty,
  override val dataSourceProperties: Map[String, String] = Map.empty
) extends EngineConfig {

  private val supportedSslModes =
    Set("disable", "allow", "prefer", "require", "verify-ca", "verify-full")
  val effectiveSslMode: String = sslMode.trim.toLowerCase(java.util.Locale.ROOT)

  require(host.nonEmpty, "PostgreSQL host must not be empty")
  require(port.nonEmpty, "PostgreSQL port must not be empty")
  require(database.nonEmpty, "PostgreSQL database must not be empty")
  require(schema.nonEmpty, "PostgreSQL schema must not be empty")
  require(supportedSslModes.contains(effectiveSslMode),
    s"Unsupported PostgreSQL sslMode: $sslMode")
  require(connectTimeoutSeconds >= 0,
    "PostgreSQL connectTimeoutSeconds must be non-negative")
  require(socketTimeoutSeconds >= 0,
    "PostgreSQL socketTimeoutSeconds must be non-negative")
  require(queryTimeoutSeconds >= 0,
    "PostgreSQL queryTimeoutSeconds must be non-negative")

  override val driverClass: String = "org.postgresql.Driver"
  override val jdbcUrl: String = JdbcUrlBuilder.build(
    s"jdbc:postgresql://$host:$port/$database",
    Map(
      "ApplicationName" -> applicationName,
      "connectTimeout" -> connectTimeoutSeconds.toString,
      "currentSchema" -> schema,
      "socketTimeout" -> socketTimeoutSeconds.toString,
      "sslmode" -> effectiveSslMode
    ) ++ sslRootCert.map("sslrootcert" -> _)
      ++ sslCert.map("sslcert" -> _)
      ++ sslKey.map("sslkey" -> _),
    extraProperties
  )
}

object PostgreSQLConfig {
  def apply(configPath: String): PostgreSQLConfig = {
    val config = YamlConfigSection.load(configPath, "postgresql")
    new PostgreSQLConfig(
      host = YamlConfigSection.string(config, "host"),
      port = YamlConfigSection.string(config, "port"),
      username = YamlConfigSection.string(config, "username"),
      password = config.getOrElse("password", "").toString,
      database = YamlConfigSection.string(config, "database"),
      schema = config.getOrElse("schema", "public").toString,
      sslMode = config.getOrElse("sslMode", "disable").toString,
      connectTimeoutSeconds = YamlConfigSection.int(config, "connectTimeoutSeconds", 10),
      socketTimeoutSeconds = YamlConfigSection.int(config, "socketTimeoutSeconds", 0),
      queryTimeoutSeconds = YamlConfigSection.int(config, "queryTimeoutSeconds", 0),
      applicationName = config.getOrElse("applicationName", "unified-query").toString,
      sslRootCert = YamlConfigSection.optionalString(config, "sslRootCert"),
      sslCert = YamlConfigSection.optionalString(config, "sslCert"),
      sslKey = YamlConfigSection.optionalString(config, "sslKey"),
      readOnly = YamlConfigSection.boolean(config, "readOnly", default = false),
      connectionInitSql = YamlConfigSection.optionalString(config, "connectionInitSql"),
      extraProperties = YamlConfigSection.stringMap(config, "extraProperties"),
      dataSourceProperties = YamlConfigSection.stringMap(config, "dataSourceProperties")
    )
  }
}

/** Additive HiveServer2 connection options kept outside HiveConfig's public product shape. */
case class HiveConnectionOptions(
  authMechanism: String = "PLAIN",
  transportMode: String = "binary",
  httpPath: String = "cliservice",
  sslEnabled: Boolean = false,
  sslTrustStore: Option[String] = None,
  sslTrustStorePassword: Option[String] = None
) {
  private[config] val normalizedAuthMechanism =
    authMechanism.trim.toUpperCase(java.util.Locale.ROOT)
  private[config] val normalizedTransportMode =
    transportMode.trim.toLowerCase(java.util.Locale.ROOT)

  require(Set("PLAIN", "NOSASL").contains(normalizedAuthMechanism),
    s"Unsupported Hive authMechanism: $authMechanism")
  require(Set("binary", "http").contains(normalizedTransportMode),
    s"Unsupported Hive transportMode: $transportMode")
  require(normalizedTransportMode != "http" || httpPath.trim.nonEmpty,
    "Hive httpPath must not be empty in HTTP transport mode")
  require(sslTrustStore.isDefined == sslTrustStorePassword.isDefined,
    "Hive sslTrustStore and sslTrustStorePassword must be configured together")
  require(sslEnabled || sslTrustStore.isEmpty,
    "Hive sslTrustStore requires sslEnabled=true")
  require(!sslTrustStore.exists(_.trim.isEmpty), "Hive sslTrustStore must not be empty")
}

/** HiveServer2 JDBC configuration. Keep the original 13-field case-class ABI. */
case class HiveConfig(
  host: String,
  port: String,
  username: String,
  password: String,
  database: String = "default",
  fetchSize: Int = 1000,
  override val queryTimeoutSeconds: Int = 0,
  jdbcUrlOverride: Option[String] = None,
  sessionVariables: Map[String, String] = Map.empty,
  override val readOnly: Boolean = false,
  override val connectionInitSql: Option[String] = None,
  override val dataSourceProperties: Map[String, String] = Map.empty,
  driverClassName: String = "org.apache.hive.jdbc.HiveDriver"
) extends EngineConfig {

  require(host.nonEmpty || jdbcUrlOverride.exists(_.nonEmpty),
    "HiveServer2 host or jdbcUrlOverride must be provided")
  require(port.nonEmpty || jdbcUrlOverride.exists(_.nonEmpty),
    "HiveServer2 port or jdbcUrlOverride must be provided")
  require(database.nonEmpty, "Hive database must not be empty")
  require(fetchSize >= 0, "Hive fetchSize must be non-negative")
  require(queryTimeoutSeconds >= 0, "Hive queryTimeoutSeconds must be non-negative")
  require(driverClassName.nonEmpty, "Hive driverClassName must not be empty")
  require(!sessionVariables.keys.exists { key =>
    val normalized = key.toLowerCase(java.util.Locale.ROOT)
    Seq("password", "secret", "token", "credential").exists(normalized.contains)
  }, "Hive sessionVariables must not contain sensitive properties")
  private val JdbcUrlDelimiters = Set(';', '=', '?', '#')
  private val invalidSessionVariableKeys = sessionVariables.keys.filter { key =>
    key.isEmpty || key.exists(JdbcUrlDelimiters.contains)
  }.toSeq.sorted
  private val invalidSessionVariableValues = sessionVariables.collect {
    case (key, value) if value.exists(JdbcUrlDelimiters.contains) => key
  }.toSeq.sorted
  require(invalidSessionVariableKeys.isEmpty,
    s"Hive sessionVariables contain invalid keys: ${invalidSessionVariableKeys.mkString(", ")}")
  require(invalidSessionVariableValues.isEmpty,
    s"Hive sessionVariables values contain JDBC URL delimiters for keys: " +
      invalidSessionVariableValues.mkString(", "))
  jdbcUrlOverride.foreach { value =>
    require(value.startsWith("jdbc:hive2://"),
      "Hive jdbcUrlOverride must start with jdbc:hive2://")
    val normalized = value.toLowerCase(java.util.Locale.ROOT)
    require(!normalized.matches(".*(password|token|secret|credential)=[^;?&]+.*"),
      "Hive jdbcUrlOverride must not contain sensitive properties")
    val authority = value.stripPrefix("jdbc:hive2://")
      .takeWhile(char => char != '/' && char != ';' && char != '?' && char != '#')
    require(!authority.contains("@"),
      "Hive jdbcUrlOverride must not contain userinfo credentials")
  }

  override val driverClass: String = driverClassName
  override val defaultFetchSize: Int = fetchSize
  override val jdbcUrl: String = jdbcUrlOverride.getOrElse {
    val protectedOptions = dataSourceProperties.get(HiveConfig.TrustStorePasswordProperty)
      .map("trustStorePassword" -> _).toMap
    val connectionOptions = sessionVariables ++ protectedOptions
    val session = if (connectionOptions.isEmpty) "" else connectionOptions.toSeq.sortBy(_._1)
      .map { case (key, value) => s"$key=$value" }.mkString(";", ";", "")
    s"jdbc:hive2://$host:$port/$database$session"
  }
}

object HiveConfig {
  private[config] val TrustStorePasswordProperty =
    "unifiedquery.hive.jdbc.trustStorePassword"
  private val ManagedSessionYamlFields = Map(
    "auth" -> "authMechanism",
    "transportmode" -> "transportMode",
    "httppath" -> "httpPath",
    "ssl" -> "sslEnabled",
    "ssltruststore" -> "sslTrustStore")
  private val ManagedSessionKeys = ManagedSessionYamlFields.keySet + "truststorepassword"

  /** Applies new connection options without changing HiveConfig's original case-class ABI. */
  def withConnectionOptions(
    config: HiveConfig,
    options: HiveConnectionOptions
  ): HiveConfig = {
    val retainedSessionVariables = config.sessionVariables.filterNot { case (key, _) =>
      ManagedSessionKeys.contains(key.toLowerCase(java.util.Locale.ROOT))
    }
    val authOptions = if (options.normalizedAuthMechanism == "NOSASL") {
      Map("auth" -> "noSasl")
    } else Map.empty[String, String]
    val transportOptions = if (options.normalizedTransportMode == "http") {
      Map("transportMode" -> "http", "httpPath" -> options.httpPath.trim)
    } else Map.empty[String, String]
    val sslOptions = if (options.sslEnabled) {
      Map("ssl" -> "true") ++ options.sslTrustStore.map("sslTrustStore" -> _.trim)
    } else Map.empty[String, String]
    val protectedProperties = config.dataSourceProperties - TrustStorePasswordProperty ++
      options.sslTrustStorePassword.map(TrustStorePasswordProperty -> _)

    config.copy(
      sessionVariables = retainedSessionVariables ++ authOptions ++ transportOptions ++ sslOptions,
      dataSourceProperties = protectedProperties)
  }

  /** Applies the metadata resolver connection timeout to the Hive pool configuration. */
  def withMetadataConnectionTimeout(
    config: HiveConfig,
    connectTimeoutSeconds: Option[Int]
  ): HiveConfig = connectTimeoutSeconds match {
    case Some(seconds) if seconds > 0 =>
      new HiveConfig(
        host = config.host,
        port = config.port,
        username = config.username,
        password = config.password,
        database = config.database,
        fetchSize = config.fetchSize,
        queryTimeoutSeconds = config.queryTimeoutSeconds,
        jdbcUrlOverride = config.jdbcUrlOverride,
        sessionVariables = config.sessionVariables,
        readOnly = config.readOnly,
        connectionInitSql = config.connectionInitSql,
        dataSourceProperties = config.dataSourceProperties,
        driverClassName = config.driverClassName
      ) {
        override val hikariConnectionTimeoutMs: Option[Long] = Some(seconds.toLong * 1000L)
      }
    case _ => config
  }

  private[config] def driverDataSourceProperties(config: HiveConfig): Map[String, String] =
    config.dataSourceProperties - TrustStorePasswordProperty

  private def withYamlConnectionOptions(
    base: HiveConfig,
    options: HiveConnectionOptions,
    yaml: Map[String, Any]
  ): HiveConfig = {
    val applied = withConnectionOptions(base, options)
    val legacyToPreserve = base.sessionVariables.filter { case (key, _) =>
      ManagedSessionYamlFields.get(key.toLowerCase(java.util.Locale.ROOT))
        .exists(field => !yaml.contains(field))
    }
    val preservedKeys = legacyToPreserve.keySet.map(_.toLowerCase(java.util.Locale.ROOT))
    var mergedSession = applied.sessionVariables.filterNot { case (key, _) =>
      preservedKeys.contains(key.toLowerCase(java.util.Locale.ROOT))
    } ++ legacyToPreserve

    val effectiveTransportMode = mergedSession.collectFirst {
      case (key, value) if key.equalsIgnoreCase("transportMode") => value
    }.getOrElse("binary")
    if (yaml.contains("httpPath") && effectiveTransportMode.equalsIgnoreCase("http")) {
      mergedSession = mergedSession.filterNot { case (key, _) =>
        key.equalsIgnoreCase("httpPath")
      } + ("httpPath" -> options.httpPath.trim)
    }

    val mergedProperties = if (yaml.contains("sslTrustStorePassword")) {
      applied.dataSourceProperties
    } else {
      applied.dataSourceProperties - TrustStorePasswordProperty ++
        base.dataSourceProperties.get(TrustStorePasswordProperty)
          .map(TrustStorePasswordProperty -> _)
    }
    applied.copy(sessionVariables = mergedSession, dataSourceProperties = mergedProperties)
  }

  def apply(configPath: String): HiveConfig = {
    val config = YamlConfigSection.load(configPath, "hive")
    val base = new HiveConfig(
      host = YamlConfigSection.optionalString(config, "host").getOrElse(""),
      port = YamlConfigSection.optionalString(config, "port").getOrElse(""),
      username = YamlConfigSection.optionalString(config, "username").getOrElse(""),
      password = YamlConfigSection.optionalString(config, "password").getOrElse(""),
      database = YamlConfigSection.optionalString(config, "database").getOrElse("default"),
      fetchSize = YamlConfigSection.int(config, "fetchSize", 1000),
      queryTimeoutSeconds = YamlConfigSection.int(config, "queryTimeoutSeconds", 0),
      jdbcUrlOverride = YamlConfigSection.optionalString(config, "jdbcUrl"),
      sessionVariables = YamlConfigSection.stringMap(config, "sessionVariables"),
      readOnly = YamlConfigSection.boolean(config, "readOnly", default = false),
      connectionInitSql = YamlConfigSection.optionalString(config, "connectionInitSql"),
      dataSourceProperties = YamlConfigSection.stringMap(config, "dataSourceProperties"),
      driverClassName = YamlConfigSection.optionalString(config, "driverClass")
        .getOrElse("org.apache.hive.jdbc.HiveDriver")
    )
    val connectionOptionKeys = Set(
      "authMechanism", "transportMode", "httpPath", "sslEnabled",
      "sslTrustStore", "sslTrustStorePassword")
    if (connectionOptionKeys.exists(config.contains)) {
      val options = HiveConnectionOptions(
        authMechanism = YamlConfigSection.optionalString(config, "authMechanism").getOrElse("PLAIN"),
        transportMode = YamlConfigSection.optionalString(config, "transportMode").getOrElse("binary"),
        httpPath = YamlConfigSection.optionalString(config, "httpPath").getOrElse("cliservice"),
        sslEnabled = YamlConfigSection.boolean(config, "sslEnabled", default = false),
        sslTrustStore = YamlConfigSection.optionalString(config, "sslTrustStore"),
        sslTrustStorePassword = YamlConfigSection.optionalString(config, "sslTrustStorePassword"))
      withYamlConnectionOptions(base, options, config)
    } else base
  }
}

/**
 * Dynamic engine config created from Gravitino catalog properties.
 * No properties file needed - all connection info comes from Gravitino metadata.
 */
case class DynamicEngineConfig(
  override val jdbcUrl: String,
  override val username: String,
  override val password: String,
  override val driverClass: String,
  override val host: String = "",
  override val port: String = ""
) extends EngineConfig {
  logger.info(s"Created dynamic engine config for $jdbcUrl")
}

object DBConfigImplicits {

  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * Read HikariCP configuration parameters from Properties with default values
   */
  private def getIntProperty(props: Properties, key: String, defaultValue: Int): Int = {
    Option(props.getProperty(key))
      .filter(_.nonEmpty)
      .flatMap(v => scala.util.Try(v.toInt).toOption)
      .getOrElse(defaultValue)
  }

  private def getLongProperty(props: Properties, key: String, defaultValue: Long): Long = {
    Option(props.getProperty(key))
      .filter(_.nonEmpty)
      .flatMap(v => scala.util.Try(v.toLong).toOption)
      .getOrElse(defaultValue)
  }

  private def getStringProperty(props: Properties, key: String, defaultValue: String): String = {
    Option(props.getProperty(key))
      .filter(_.nonEmpty)
      .getOrElse(defaultValue)
  }

  /**
   * Create and configure HikariConfig from EngineConfig
   *
   * @param config Engine configuration containing database connection info
   * @return Configured HikariConfig instance
   */
  def createHikariConfig(config: EngineConfig): HikariConfig = {
    val hc = new HikariConfig()

    // Set basic connection parameters
    config match {
      case doris: DorisConfig if doris.endpoints.size > 1 =>
        hc.setDataSource(new DorisFailoverDataSource(doris))
      case _ =>
        hc.setJdbcUrl(config.jdbcUrl)
        hc.setDriverClassName(config.driverClass)
    }
    Option(config.username).filter(_.nonEmpty).foreach(hc.setUsername)
    Option(config.password).filter(_.nonEmpty).foreach(hc.setPassword)
    hc.setReadOnly(config.readOnly)
    config.connectionInitSql.filter(_.nonEmpty).foreach(hc.setConnectionInitSql)
    val driverProperties = config match {
      case hive: HiveConfig => HiveConfig.driverDataSourceProperties(hive)
      case doris: DorisConfig => doris.dataSourceProperties + ("useInformationSchema" -> "false")
      case _ => config.dataSourceProperties
    }
    driverProperties.foreach { case (key, value) =>
      hc.addDataSourceProperty(key, value)
    }

    val props = config.hikariConfig

    // Pool size configuration (read from properties with default values)
    val maximumPoolSize = getIntProperty(props, "hikari.maximumPoolSize", 10)
    val minimumIdle = getIntProperty(props, "hikari.minimumIdle", 2)
    hc.setMaximumPoolSize(maximumPoolSize)
    hc.setMinimumIdle(minimumIdle)

    // Timeout configuration (in milliseconds)
    val connectionTimeout = config.hikariConnectionTimeoutMs
      .getOrElse(getLongProperty(props, "hikari.connectionTimeout", 30000))
    val idleTimeout = getLongProperty(props, "hikari.idleTimeout", 600000)
    val maxLifetime = getLongProperty(props, "hikari.maxLifetime", 1800000)
    hc.setConnectionTimeout(connectionTimeout)
    hc.setIdleTimeout(idleTimeout)
    hc.setMaxLifetime(maxLifetime)

    // Connection leak detection (0 to disable)
    val leakDetectionThreshold = getLongProperty(props, "hikari.leakDetectionThreshold", 60000)
    if (leakDetectionThreshold > 0) {
      hc.setLeakDetectionThreshold(leakDetectionThreshold)
    }

    // Connection test query (optional)
    val connectionTestQuery = getStringProperty(props, "hikari.connectionTestQuery", "")
    if (connectionTestQuery.nonEmpty) {
      hc.setConnectionTestQuery(connectionTestQuery)
    }

    // Connection pool name
    hc.setPoolName(s"HikariPool-${config.getClass.getSimpleName}")

    // Log loaded configuration
    logger.info(s"HikariCP configuration loaded for ${config.getClass.getSimpleName}:")
    logger.info(s"  - maximumPoolSize: $maximumPoolSize")
    logger.info(s"  - minimumIdle: $minimumIdle")
    logger.info(s"  - connectionTimeout: ${connectionTimeout}ms")
    logger.info(s"  - idleTimeout: ${idleTimeout}ms")
    logger.info(s"  - maxLifetime: ${maxLifetime}ms")
    logger.info(s"  - leakDetectionThreshold: ${leakDetectionThreshold}ms")
    logger.info(s"  - readOnly: ${config.readOnly}")
    logger.info(s"  - connectionInitSql configured: ${config.connectionInitSql.exists(_.nonEmpty)}")
    if (connectionTestQuery.nonEmpty) {
      logger.info(s"  - connectionTestQuery: $connectionTestQuery")
    }

    hc
  }

  /**
   * Implicit conversion from EngineConfig to HikariConfig
   */
  implicit def dbConfigToHikari(config: EngineConfig): HikariConfig = createHikariConfig(config)

  /**
   * Explicit helper for Java callers
   */
  def toHikari(config: EngineConfig): HikariConfig = createHikariConfig(config)
}

/**
 * Gravitino service configuration.
 *
 * Load from application.yml or supply values explicitly.
 */
case class GravitinoConfig(
  host: String,
  port: String,
  metalake: String,
  username: String = "",
  password: String = "",
  httpTimeoutSeconds: Int = 10
) {
  private val logger = LoggerFactory.getLogger(getClass)

  val serverUri: String = s"http://$host:$port"

  logger.info(s"GravitinoConfig initialized: $serverUri")

  override def toString: String =
    s"GravitinoConfig(host=$host,port=$port,metalake=$metalake," +
      s"username=$username,password=[REDACTED],httpTimeoutSeconds=$httpTimeoutSeconds)"
}

object GravitinoConfig {
  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * Construct explicitly, including dynamically allocated test ports.
   * Matches the explicit DorisConfig and ClickHouseConfig constructors.
   */
  def apply(
    host: String,
    port: String,
    metalake: String,
    username: String = "",
    password: String = "",
    httpTimeoutSeconds: Int = 10
  ): GravitinoConfig = {
    new GravitinoConfig(
      host = host,
      port = port,
      metalake = metalake,
      username = username,
      password = password,
      httpTimeoutSeconds = httpTimeoutSeconds
    )
  }

  /**
   * Load configuration from application.yml.
   *
    * Requires gravitino.host, gravitino.port, and gravitino.metalake.
    */
  def apply(configPath: String): GravitinoConfig = {
    val yaml = new Yaml()
    Using(ConfigStreamResolver.resolve(configPath)) { input =>
      val root = yaml.load(input).asInstanceOf[java.util.Map[String, AnyRef]].asScala
      if (!root.contains("gravitino")) {
        throw new IllegalArgumentException(s"Missing 'gravitino' configuration in $configPath")
      }
      val gravitino = root("gravitino").asInstanceOf[java.util.Map[String, AnyRef]].asScala
      val host = gravitino.getOrElse("host", throw new IllegalArgumentException("Missing gravitino.host")).toString
      val port = gravitino.getOrElse("port", throw new IllegalArgumentException("Missing gravitino.port")).toString
      val metalake = gravitino.getOrElse("metalake", throw new IllegalArgumentException("Missing gravitino.metalake")).toString
      val username = gravitino.getOrElse("username", "").toString
      val password = gravitino.getOrElse("password", "").toString
      val httpTimeoutSeconds = gravitino.getOrElse("httpTimeoutSeconds", 10).toString.toInt
      GravitinoConfig(host, port, metalake, username, password, httpTimeoutSeconds)
    }.get
  }
}

case class CatalogPrivilegeConfig(
  url: String,
  accessToken: String = ""
) {
  private val logger = LoggerFactory.getLogger(getClass)
  logger.info(s"CatalogPrivilegeConfig initialized: $url")
}

object CatalogPrivilegeConfig {
  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * Load configuration from application.yml.
   */
  def apply(configPath: String): CatalogPrivilegeConfig = {
    val yaml = new Yaml()
    Using(ConfigStreamResolver.resolve(configPath)) { input =>
      val root = yaml.load(input).asInstanceOf[java.util.Map[String, AnyRef]].asScala
      if (!root.contains("catalog")) {
        throw new IllegalArgumentException(s"Missing 'catalog' configuration in $configPath")
      }
      val catalog = root("catalog").asInstanceOf[java.util.Map[String, AnyRef]].asScala
      val url = catalog.getOrElse("url", throw new IllegalArgumentException("Missing catalog.url")).toString
      val accessToken = catalog.getOrElse("access_token", "").toString
      CatalogPrivilegeConfig(url, accessToken)
    }.get
  }

  /**
   * Construct with caller-supplied parameters.
   */
  def apply(url: String, accessToken: String = ""): CatalogPrivilegeConfig = {
    new CatalogPrivilegeConfig(url, accessToken)
  }
}
