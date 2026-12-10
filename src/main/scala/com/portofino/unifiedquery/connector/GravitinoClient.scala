package com.portofino.unifiedquery.connector

import com.fasterxml.jackson.databind.JsonNode
import com.portofino.unifiedquery.config.GravitinoConfig
import com.portofino.unifiedquery.utils.JsonUtils

import java.net.{URI, URLEncoder}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.{Base64, Locale}
import org.slf4j.LoggerFactory
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

case class CatalogInfo(name: String, catalogType: String, provider: String)
case class SchemaInfo(name: String, catalog: String)
case class TableInfo(name: String, schema: String, catalog: String)
case class ColumnInfo(name: String, dataType: String, nullable: Boolean, comment: String)
private[unifiedquery] case class TableDetailInfo(
  name: String,
  comment: String,
  columns: Seq[ColumnInfo],
  partitionFields: Seq[Seq[String]] = Seq.empty,
  properties: Map[String, String] = Map.empty
)
private[unifiedquery] case class PartitionInfo(
  name: String,
  values: Map[String, String] = Map.empty,
  location: Option[String] = None,
  properties: Map[String, String] = Map.empty
)

private[unifiedquery] final case class GravitinoHttpException(
  statusCode: Int
) extends RuntimeException(s"HTTP $statusCode")

private[unifiedquery] final case class GravitinoMappingException(
  message: String
) extends RuntimeException(message)

private[unifiedquery] object GravitinoClient {
  val MaxResponseBytes: Int = 10 << 20
  val MaxTypeNesting: Int = 64
}

/**
 * Gravitino metadata client.
 *
 * Initialization options:
 * 1. Use GravitinoConfig (recommended)
 * 2. Pass arguments directly
 *
 * Example:
 *   // Option 1: use configuration
 *   val config = GravitinoConfig("/application.yml")
 *   val client = new GravitinoClient(config)
 *
 *   // Option 2: pass arguments directly
 *   val client = new GravitinoClient("http://localhost:8090", "metalake_demo")
 *   val client = new GravitinoClient("http://localhost:8090", "metalake_demo", Some("admin"), Some("DEMO_123456"))
 */
class GravitinoClient(
  serverUri: String,
  metalake: String,
  username: Option[String] = None,
  password: Option[String] = None,
  httpTimeoutSeconds: Int = 10
) {
  private val logger = LoggerFactory.getLogger(getClass)
  private val maxResponseBytes = GravitinoClient.MaxResponseBytes
  private val maxTypeNesting = GravitinoClient.MaxTypeNesting
  require(httpTimeoutSeconds >= 0, "Gravitino HTTP timeout must not be negative")
  private val effectiveHttpTimeoutSeconds = if (httpTimeoutSeconds == 0) 10 else httpTimeoutSeconds
  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(effectiveHttpTimeoutSeconds.toLong))
    .build()

  /**
   * Initialize with GravitinoConfig.
   */
  def this(config: GravitinoConfig) = {
    this(
      serverUri = config.serverUri,
      metalake = config.metalake,
      username = if (config.username.nonEmpty) Some(config.username) else None,
      password = if (config.password.nonEmpty) Some(config.password) else None,
      httpTimeoutSeconds = config.httpTimeoutSeconds
    )
  }

  private def get(path: String): Try[String] = Try {
    val requestBuilder = HttpRequest.newBuilder()
      .uri(URI.create(s"$serverUri$path"))
      .header("Accept", "application/vnd.gravitino.v1+json")
      .timeout(Duration.ofSeconds(effectiveHttpTimeoutSeconds.toLong))
      .GET()

    username.foreach { user =>
      val credentials = Base64.getEncoder.encodeToString(
        s"$user:${password.getOrElse("")}".getBytes(StandardCharsets.UTF_8)
      )
      requestBuilder.header("Authorization", s"Basic $credentials")
    }

    val request = requestBuilder.build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofInputStream())
    if (response.statusCode() != 200) {
      response.body().close()
      throw GravitinoHttpException(response.statusCode())
    }
    Using.resource(response.body()) { input =>
      val payload = input.readNBytes(maxResponseBytes + 1)
      if (payload.length > maxResponseBytes)
        throw GravitinoMappingException("Gravitino response exceeds 10 MiB limit")
      new String(payload, StandardCharsets.UTF_8)
    }
  }

  /** Safely read a JSON string field. */
  private def asText(node: JsonNode, field: String): String =
    if (node == null || !node.has(field)) "" else node.get(field).asText("")

  /** Safely read a boolean field. */
  private def asBool(node: JsonNode, field: String): Boolean =
    if (node == null || !node.has(field)) false else node.get(field).asBoolean(false)

  /** Construct response JSON with the error field last. */
  private def buildResponse(data: (String, Any)*)(errors: Seq[String]): String = {
    val validErrors = errors.filter(e => e != null && e.nonEmpty)
    val errorPart = if (validErrors.nonEmpty) Seq("error" -> validErrors.mkString("; ")) else Seq.empty
    JsonUtils.toJson(scala.collection.immutable.ListMap[String, Any](data: _*) ++ errorPart)
  }

  /** Percent-encode a URL path segment. */
  private def encode(segment: String): String =
    URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20")

  /** Construct an encoded API path. */
  private def path(segments: String*): String =
    "/" + segments.map(encode).mkString("/")

  private val sensitiveCatalogPropertyFragments = Seq(
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "credential",
    "accesskey",
    "privatekey",
    "apikey",
    "accountkey",
    "clientkey"
  )
  private val uriUserInfoPattern = """://[^/?#\s]*@""".r
  private val propertyAssignmentPattern = """[?&;#]([^?&;#=]+)=""".r

  private def isSensitiveCatalogProperty(key: String): Boolean = {
    val normalized = key.toLowerCase(Locale.ROOT).filter(_.isLetterOrDigit)
    normalized.endsWith("user") ||
      normalized.endsWith("username") ||
      sensitiveCatalogPropertyFragments.exists(normalized.contains)
  }

  private def containsEmbeddedCredential(value: String): Boolean =
    uriUserInfoPattern.findFirstIn(value).nonEmpty ||
      propertyAssignmentPattern.findAllMatchIn(value)
        .exists(entry => isSensitiveCatalogProperty(entry.group(1)))

  private[unifiedquery] def filterCatalogProperties(
    properties: Map[String, String]
  ): Map[String, String] =
    properties.filterNot { case (key, value) =>
      isSensitiveCatalogProperty(key) || containsEmbeddedCredential(value)
    }

  /** Lists the caller's visible catalog names in sorted order with one request. */
  def listCatalogNames(): Seq[String] = listCatalogsTypedRaw().map(_.name).sorted

  /** Type-safe catalog entry used by MetadataResolver without changing legacy JSON APIs. */
  def listCatalogsTyped(): Seq[CatalogInfo] =
    listCatalogsTypedRaw
      .map { catalog =>
        if (catalog.catalogType.nonEmpty && catalog.provider.nonEmpty) catalog
        else {
          val completed = loadCatalogTyped(catalog.name)
          if (completed.name != catalog.name)
            throw new com.portofino.unifiedquery.metadata.MetadataProviderException(
              com.portofino.unifiedquery.metadata.MetadataMappingError,
              s"Gravitino catalog detail name '${completed.name}' does not match listed catalog '${catalog.name}'")
          completed
        }
      }

  /** List catalog identifiers without loading unrelated catalog details. */
  private[unifiedquery] def listCatalogsTypedRaw(): Seq[CatalogInfo] =
    typed(get(path("api", "metalakes", metalake, "catalogs")), parseCatalogsStrict)

  /** Loads one catalog so metadata providers can identify its concrete engine. */
  def loadCatalogTyped(catalog: String): CatalogInfo = {
    val json = get(path("api", "metalakes", metalake, "catalogs", catalog))
      .fold(error => throw classifyTypedError(error), identity)
    val root = JsonUtils.mapper.readTree(json)
    val value = if (root.has("catalog") && root.get("catalog").isObject) root.get("catalog") else root
    val info = CatalogInfo(
      asText(value, "name"),
      asText(value, "type"),
      asText(value, "provider"))
    if (info.name.isEmpty || info.catalogType.isEmpty || info.provider.isEmpty)
      throw new com.portofino.unifiedquery.metadata.MetadataProviderException(
        com.portofino.unifiedquery.metadata.MetadataMappingError,
        "Gravitino catalog metadata is missing name, type, or provider")
    info
  }

  /** Type-safe schema entry used by MetadataResolver. */
  def listSchemasTyped(catalog: String): Seq[SchemaInfo] =
    typed(get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas")), parseSchemasStrict)
      .map(name => SchemaInfo(name, catalog))

  /** Type-safe table entry used by MetadataResolver. */
  def listTablesTyped(catalog: String, schema: String): Seq[TableInfo] =
    typed(get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables")), parseTablesStrict)
      .map(name => TableInfo(name, schema, catalog))

  /** Type-safe columns entry used by MetadataResolver. */
  private[unifiedquery] def loadTableTyped(
    catalog: String,
    schema: String,
    table: String
  ): TableDetailInfo =
    typedValue(
      get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables", table)),
      parseTableDetailStrict)

  /** Type-safe table detail used by the metadata provider, including partition source fields. */
  private[unifiedquery] def loadTableWithPartitionFieldsTyped(
    catalog: String,
    schema: String,
    table: String
  ): TableDetailInfo =
    typedValue(
      get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables", table)),
      parseTableDetailWithPartitionFieldsStrict)

  /** Type-safe partition entries used by MetadataResolver. */
  private[unifiedquery] def listPartitionsTyped(
    catalog: String,
    schema: String,
    table: String
  ): Seq[PartitionInfo] = {
    val response = get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema,
      "tables", table, "partitions") + "?details=true")
    response match {
      case scala.util.Failure(error: GravitinoHttpException) if error.statusCode == 405 =>
        throw new com.portofino.unifiedquery.metadata.MetadataProviderException(
          com.portofino.unifiedquery.metadata.MetadataUnavailableError,
          "Gravitino table does not support partition operations", error)
      case _ => typed(response, parsePartitionsStrict)
    }
  }

  /** Type-safe columns entry used by MetadataResolver. */
  def listColumnsTyped(catalog: String, schema: String, table: String): Seq[ColumnInfo] =
    loadTableTyped(catalog, schema, table).columns

  /** Non-sensitive catalog properties; connection fallback never depends on them. */
  def getCatalogPropertiesTyped(catalog: String): Map[String, String] = {
    val json = get(path("api", "metalakes", metalake, "catalogs", catalog))
      .fold(error => throw classifyTypedError(error), identity)
    val root = JsonUtils.mapper.readTree(json)
    val properties = if (root.has("properties")) root.get("properties")
    else if (root.has("catalog") && root.get("catalog").has("properties"))
      root.get("catalog").get("properties")
    else JsonUtils.mapper.createObjectNode()
    if (!properties.isObject) Map.empty
    else filterCatalogProperties(
      properties.fields().asScala.map(entry => entry.getKey -> entry.getValue.asText("")).toMap)
  }

  private def typed[T](
    response: Try[String],
    parser: String => Either[String, Seq[T]]
  ): Seq[T] = response match {
    case scala.util.Failure(error) => throw classifyTypedError(error)
    case scala.util.Success(json) => parser(json) match {
      case Left(error) => throw new com.portofino.unifiedquery.metadata.MetadataProviderException(
        com.portofino.unifiedquery.metadata.MetadataMappingError, error,
        new IllegalArgumentException(error))
      case Right(value) => value
    }
  }

  private def typedValue[T](
    response: Try[String],
    parser: String => Either[String, T]
  ): T = response match {
    case scala.util.Failure(error) => throw classifyTypedError(error)
    case scala.util.Success(json) => parser(json) match {
      case Left(error) => throw new com.portofino.unifiedquery.metadata.MetadataProviderException(
        com.portofino.unifiedquery.metadata.MetadataMappingError, error,
        new IllegalArgumentException(error))
      case Right(value) => value
    }
  }

  private[unifiedquery] def classifyTypedError(error: Throwable): Throwable = {
    val message = Option(error.getMessage).getOrElse("")
    val errorClass = error match {
      case http: GravitinoHttpException => http.statusCode match {
        case 401 => com.portofino.unifiedquery.metadata.MetadataAuthenticationError
        case 403 => com.portofino.unifiedquery.metadata.MetadataPermissionError
        case 404 => com.portofino.unifiedquery.metadata.MetadataNotFoundError
        case 429 => com.portofino.unifiedquery.metadata.MetadataOverloadedError
        case status if status >= 400 && status < 500 =>
          com.portofino.unifiedquery.metadata.MetadataInvalidRequestError
        case status if status >= 500 && status < 600 =>
          com.portofino.unifiedquery.metadata.MetadataUnavailableError
        case _ => com.portofino.unifiedquery.metadata.MetadataUnknownError
      }
      case _: GravitinoMappingException =>
        com.portofino.unifiedquery.metadata.MetadataMappingError
      case _ => com.portofino.unifiedquery.metadata.MetadataErrors.classify(error).errorClass
    }
    new com.portofino.unifiedquery.metadata.MetadataProviderException(errorClass, message, error)
  }

  /** Get all catalogs as JSON. */
  def fetchCatalogs(): String = {
    get(path("api", "metalakes", metalake, "catalogs")) match {
      case scala.util.Failure(e) =>
        buildResponse("catalogs" -> Seq.empty[Any])(Seq(e.getMessage))
      case scala.util.Success(json) =>
        parseCatalogs(json) match {
          case Left(error) =>
            buildResponse("catalogs" -> Seq.empty[Any])(Seq(error))
          case Right(catalogs) =>
            buildResponse("catalogs" -> catalogs.map(c => Map("name" -> c.name)))(Seq.empty)
        }
    }
  }

  /** Get schemas in a catalog as JSON. */
  def fetchSchemas(catalog: String): String = {
    get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas")) match {
      case scala.util.Failure(e) =>
        buildResponse("catalog" -> catalog, "schemas" -> Seq.empty[Any])(Seq(e.getMessage))
      case scala.util.Success(json) =>
        parseSchemas(json) match {
          case Left(error) =>
            buildResponse("catalog" -> catalog, "schemas" -> Seq.empty[Any])(Seq(error))
          case Right(schemas) =>
            buildResponse("catalog" -> catalog, "schemas" -> schemas.map(s => Map("name" -> s)))(Seq.empty)
        }
    }
  }

  /** Get tables as JSON. */
  def fetchTables(catalog: String, schema: String = ""): String = {
    if (schema.nonEmpty) {
      get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables")) match {
        case scala.util.Failure(e) =>
          buildResponse("schema" -> schema, "tables" -> Seq.empty[Any])(Seq(e.getMessage))
        case scala.util.Success(json) =>
          parseTables(json) match {
            case Left(error) =>
              buildResponse("schema" -> schema, "tables" -> Seq.empty[Any])(Seq(error))
            case Right(tables) =>
              buildResponse("schema" -> schema, "tables" -> tables.map(t => Map("name" -> t)))(Seq.empty)
          }
      }
    } else {
      val errors = scala.collection.mutable.ListBuffer.empty[String]
      val schemasResult = get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas")) match {
        case scala.util.Failure(e) =>
          errors += e.getMessage
          Right(Seq.empty[String])
        case scala.util.Success(json) => parseSchemas(json)
      }
      val schemas = schemasResult match {
        case Left(error) =>
          errors += error
          Seq.empty[String]
        case Right(s) => s
      }
      val schemaList = schemas.map { s =>
        val tablesResult = get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas", s, "tables")) match {
          case scala.util.Failure(e) =>
            errors += e.getMessage
            Right(Seq.empty[String])
          case scala.util.Success(json) => parseTables(json)
        }
        val tables = tablesResult match {
          case Left(error) =>
            errors += error
            Seq.empty[String]
          case Right(t) => t
        }
        Map(
          "schema" -> s,
          "tables" -> tables.map(t => Map("name" -> t))
        )
      }
      buildResponse("schemas" -> schemaList)(errors.toSeq)
    }
  }

  /** Get table columns as JSON. */
  def fetchColumns(catalog: String, schema: String, table: String): String = {
    get(path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables", table)) match {
      case scala.util.Failure(e) =>
        buildResponse(
          "catalog" -> catalog,
          "schema" -> schema,
          "table" -> table,
          "columns" -> Seq.empty[Any]
        )(Seq(e.getMessage))
      case scala.util.Success(json) =>
        parseColumns(json) match {
          case Left(error) =>
            buildResponse(
              "catalog" -> catalog,
              "schema" -> schema,
              "table" -> table,
              "columns" -> Seq.empty[Any]
            )(Seq(error))
          case Right(columns) =>
            buildResponse(
              "catalog" -> catalog,
              "schema" -> schema,
              "table" -> table,
              "columns" -> columns.map(c => Map(
                "name" -> c.name,
                "data_type" -> c.dataType,
                "nullable" -> c.nullable,
                "comment" -> c.comment
              ))
            )(Seq.empty)
        }
    }
  }

  /** Fetch all metadata; the compatibility entry remains lenient. */
  def fetchAllMetadata(): String = fetchAllMetadataLenient()

  /** Fetch all metadata and fail on the first request or mapping error. */
  def fetchAllMetadataStrict(): String = fetchAllMetadataInternal(strict = true)

  /** Fetch all metadata, retaining partial results and recording errors in JSON. */
  def fetchAllMetadataLenient(): String = fetchAllMetadataInternal(strict = false)

  private def fetchAllMetadataInternal(strict: Boolean): String = {
    val errors = scala.collection.mutable.ListBuffer.empty[String]

    def record(error: String): Unit = {
      if (strict) throw new IllegalStateException(error)
      errors += error
    }

    def response(requestPath: String): Option[String] = get(requestPath) match {
      case scala.util.Failure(error) =>
        record(Option(error.getMessage).getOrElse(error.getClass.getSimpleName))
        None
      case scala.util.Success(json) => Some(json)
    }

    def parse[T](json: String, parsed: Either[String, T]): Option[T] = parsed match {
      case Left(error) =>
        record(error)
        None
      case Right(value) => Some(value)
    }

    val catalogs = response(path("api", "metalakes", metalake, "catalogs"))
      .flatMap(json => parse(json, parseCatalogs(json)))
      .getOrElse(Seq.empty[CatalogInfo])
    val catalogList = catalogs.map { catalog =>
      val schemas = response(path("api", "metalakes", metalake, "catalogs", catalog.name, "schemas"))
        .flatMap(json => parse(json, parseSchemas(json)))
        .getOrElse(Seq.empty[String])
      val schemaList = schemas.map { schema =>
        val tables = response(path(
          "api", "metalakes", metalake, "catalogs", catalog.name, "schemas", schema, "tables"))
          .flatMap(json => parse(json, parseTables(json)))
          .getOrElse(Seq.empty[String])
        val tableList = tables.map { table =>
          val columns = response(path(
            "api", "metalakes", metalake, "catalogs", catalog.name, "schemas", schema, "tables", table))
            .flatMap(json => parse(json, parseColumns(json)))
            .getOrElse(Seq.empty[ColumnInfo])
          Map(
            "table" -> table,
            "columns" -> columns.map(c => Map(
              "name" -> c.name,
              "data_type" -> c.dataType,
              "nullable" -> c.nullable,
              "comment" -> c.comment
            ))
          )
        }
        Map(
          "schema" -> schema,
          "tables" -> tableList
        )
      }
      Map(
        "catalog" -> catalog.name,
        "schemas" -> schemaList
      )
    }
    buildResponse("catalogs" -> catalogList)(errors.toSeq)
  }

  // ==================== JSON parsing with Jackson ====================

  private def readRootArray(json: String, field: String): Either[String, Seq[JsonNode]] = {
    Try(JsonUtils.mapper.readTree(json)) match {
      case scala.util.Success(root) if root.has(field) && root.get(field).isArray =>
        val buffer = scala.collection.mutable.ListBuffer.empty[JsonNode]
        root.get(field).elements().forEachRemaining(buffer += _)
        Right(buffer.toSeq)
      case scala.util.Success(_) =>
        Right(Seq.empty)
      case scala.util.Failure(e) =>
        val msg = s"Failed to parse JSON response for field '$field': ${e.getMessage}"
        logger.error(msg)
        Left(msg)
    }
  }

  private def parseNamesFromIdentifiers(json: String): Seq[String] =
    readRootArray(json, "identifiers").getOrElse(Seq.empty).map(node => asText(node, "name")).filter(_.nonEmpty)

  private def parseCatalogs(json: String): Either[String, Seq[CatalogInfo]] = {
    val names = parseNamesFromIdentifiers(json)
    if (names.nonEmpty) {
      Right(names.map(name => CatalogInfo(name, "", "")))
    } else {
      readRootArray(json, "catalogs").map { nodes =>
        nodes.map { node =>
          CatalogInfo(
            name = asText(node, "name"),
            catalogType = asText(node, "type"),
            provider = asText(node, "provider")
          )
        }
      }
    }
  }

  private def parseSchemas(json: String): Either[String, Seq[String]] = {
    val names = parseNamesFromIdentifiers(json)
    if (names.nonEmpty) {
      Right(names)
    } else {
      readRootArray(json, "schemas").map(_.map(node => asText(node, "name")))
    }
  }

  private def parseTables(json: String): Either[String, Seq[String]] = {
    val names = parseNamesFromIdentifiers(json)
    if (names.nonEmpty) {
      Right(names)
    } else {
      readRootArray(json, "tables").map(_.map(node => asText(node, "name")))
    }
  }

  private def parseColumns(json: String): Either[String, Seq[ColumnInfo]] = {
    Try(JsonUtils.mapper.readTree(json)) match {
      case scala.util.Success(root) if root != null && root.isObject => apiCheck(root, "table detail").flatMap { _ =>
        val columnsNode = if (root.has("table") && root.get("table").isObject &&
            root.get("table").has("columns") && root.get("table").get("columns").isArray)
          root.get("table").get("columns")
        else if (root.has("columns") && root.get("columns").isArray) root.get("columns")
        else JsonUtils.mapper.createArrayNode()
        val buffer = scala.collection.mutable.ListBuffer.empty[JsonNode]
        columnsNode.elements().forEachRemaining(buffer += _)
        sequence(buffer.toSeq.zipWithIndex.map { case (node, index) =>
          columnTypeFrom(node, Seq("type", "dataType", "data_type"), s"column entry $index").map { dataType =>
            ColumnInfo(
              name = asText(node, "name"),
              dataType = dataType,
              nullable = asBool(node, "nullable"),
              comment = asText(node, "comment")
            )
          }
        })
      }
      case scala.util.Success(_) => Left("Gravitino table detail response must be a JSON object")
      case scala.util.Failure(error) => Left(Option(error.getMessage)
        .getOrElse(error.getClass.getSimpleName))
    }
  }

  private def apiCheck(root: JsonNode, context: String): Either[String, Unit] = {
    if (!root.has("code")) Right(())
    else if (!root.get("code").isInt && !root.get("code").isLong)
      Left(s"Gravitino $context response code must be an integer")
    else {
      val code = root.get("code").asLong()
      if (code == 0L) Right(())
      else {
        val responseType = if (root.has("type") && root.get("type").isTextual)
          root.get("type").asText().trim else ""
        val message = if (root.has("message") && root.get("message").isTextual)
          root.get("message").asText().trim else ""
        val detail = Seq(responseType, message).filter(_.nonEmpty) match {
          case values if values.nonEmpty => s"${values.mkString(": ")} (Gravitino code $code)"
          case _ => s"Gravitino $context API returned code $code"
        }
        Left(com.portofino.unifiedquery.metadata.MetadataErrors
          .classify(new RuntimeException(detail)).getMessage)
      }
    }
  }

  private def parseCatalogsStrict(json: String): Either[String, Seq[CatalogInfo]] =
    strictRoot(json).flatMap { root =>
      apiCheck(root, "catalogs").flatMap { _ =>
        val field = if (root.has("identifiers")) "identifiers" else "catalogs"
        strictArray(root, field, "catalogs").flatMap { nodes =>
          sequence(nodes.zipWithIndex.map { case (node, index) =>
            for {
              name <- requiredText(node, "name", s"catalog entry $index")
              catalogType <- optionalText(node, Seq("type", "catalogType"), s"catalog entry $index")
              provider <- optionalText(node, Seq("provider"), s"catalog entry $index")
            } yield CatalogInfo(name, catalogType, provider)
          })
        }
      }
    }

  private def parseSchemasStrict(json: String): Either[String, Seq[String]] =
    parseNamesStrict(json, "schemas", "schema")

  private def parseTablesStrict(json: String): Either[String, Seq[String]] =
    parseNamesStrict(json, "tables", "table")

  private def parseNamesStrict(
    json: String,
    fallbackField: String,
    context: String
  ): Either[String, Seq[String]] =
    strictRoot(json).flatMap { root =>
      apiCheck(root, context).flatMap { _ =>
        val field = if (root.has("identifiers")) "identifiers" else fallbackField
        strictArray(root, field, s"$context metadata").flatMap { nodes =>
          sequence(nodes.zipWithIndex.map { case (node, index) =>
            requiredText(node, "name", s"$context entry $index")
          })
        }
      }
    }

  private def parseTableDetailStrict(json: String): Either[String, TableDetailInfo] =
    parseTableDetail(json, includePartitionFields = false)

  private def parseTableDetailWithPartitionFieldsStrict(json: String): Either[String, TableDetailInfo] =
    parseTableDetail(json, includePartitionFields = true)

  private def parseTableDetail(
    json: String,
    includePartitionFields: Boolean
  ): Either[String, TableDetailInfo] =
    strictRoot(json).flatMap { root =>
      apiCheck(root, "table detail").flatMap { _ =>
        val tableNode = if (root.has("table")) {
          if (root.get("table").isObject) Right(root.get("table"))
          else Left("Gravitino table field must be an object")
        } else Right(root)
        for {
          value <- tableNode
          name <- requiredText(value, "name", "table metadata")
          comment <- optionalText(value, Seq("comment"), "table metadata")
          columns <- {
            val columnsNode = if (value.has("columns")) Some(value.get("columns")) else None
            columnsNode match {
              case Some(columnsValue) if columnsValue.isArray =>
                sequence(columnsValue.elements().asScala.toSeq.zipWithIndex.map { case (node, index) =>
                  for {
                    columnName <- requiredText(node, "name", s"column entry $index")
                    dataType <- requiredColumnType(node, Seq("type", "dataType", "data_type"),
                      s"column entry $index")
                    nullable <- strictBoolean(node, "nullable", s"column entry $index")
                    columnComment <- optionalText(node, Seq("comment"), s"column entry $index")
                  } yield ColumnInfo(columnName, dataType, nullable, columnComment)
                })
              case Some(_) => Left("Gravitino columns field must be an array")
              case None => Left("Gravitino response is missing a columns array")
            }
          }
          properties <- strictStringMap(value, "properties", "table metadata")
          partitionFields <- if (includePartitionFields) parsePartitionFields(value)
            else Right(Seq.empty)
        } yield TableDetailInfo(name, comment, columns, partitionFields, properties)
      }
    }

  private def parsePartitionFields(table: JsonNode): Either[String, Seq[Seq[String]]] =
    if (!table.has("partitioning") || table.get("partitioning").isNull) Right(Seq.empty)
    else if (!table.get("partitioning").isArray)
      Left("Gravitino table metadata field 'partitioning' must be an array")
    else sequence(table.get("partitioning").elements().asScala.toSeq.zipWithIndex.map {
      case (node, index) => parsePartitionTransform(node, s"partitioning entry $index")
    }).map(_.flatten)

  private def parsePartitionTransform(
    node: JsonNode,
    context: String
  ): Either[String, Seq[Seq[String]]] =
    requiredText(node, "strategy", context).flatMap {
      case "identity" | "year" | "month" | "day" | "hour" | "truncate" | "range" =>
        strictFieldName(node, "fieldName", context).map(Seq(_))
      case "bucket" | "list" => strictFieldNames(node, "fieldNames", context)
      case "function" =>
        strictArray(node, "funcArgs", context).flatMap { arguments =>
          sequence(arguments.zipWithIndex.map { case (argument, index) =>
            parseFunctionArgument(argument, s"$context function argument $index")
          }).map(_.flatten)
        }
      case _ => Right(Seq.empty)
    }

  private def parseFunctionArgument(
    node: JsonNode,
    context: String
  ): Either[String, Seq[Seq[String]]] =
    requiredText(node, "type", context).flatMap {
      case "field" => strictFieldName(node, "fieldName", context).map(Seq(_))
      case "function" =>
        strictArray(node, "funcArgs", context).flatMap { arguments =>
          sequence(arguments.zipWithIndex.map { case (argument, index) =>
            parseFunctionArgument(argument, s"$context nested argument $index")
          }).map(_.flatten)
        }
      case "literal" => Right(Seq.empty)
      case _ => Right(Seq.empty)
    }

  private def parsePartitionsStrict(json: String): Either[String, Seq[PartitionInfo]] =
    strictRoot(json).flatMap { root =>
      strictArray(root, "partitions", "partitions").flatMap { nodes =>
        sequence(nodes.zipWithIndex.map { case (node, index) =>
          parsePartition(node, s"partition entry $index")
        })
      }
    }

  private def parsePartition(
    node: JsonNode,
    context: String
  ): Either[String, PartitionInfo] =
    for {
      partitionType <- requiredText(node, "type", context)
      name <- requiredText(node, "name", context)
      properties <- strictStringMap(node, "properties", context)
      locationText <- optionalText(node, Seq("location"), context)
      values <- partitionType match {
        case "identity" => parseIdentityPartitionValues(node, context)
        case "range" | "list" => Right(Map.empty[String, String])
        case other => Left(s"Gravitino $context has unsupported partition type '$other'")
      }
    } yield PartitionInfo(name, values, Option(locationText).filter(_.nonEmpty), properties)

  private def parseIdentityPartitionValues(
    node: JsonNode,
    context: String
  ): Either[String, Map[String, String]] =
    for {
      fieldNames <- strictFieldNames(node, "fieldNames", context)
      valueNodes <- strictArray(node, "values", context)
      _ <- if (fieldNames.size == valueNodes.size) Right(())
        else Left(s"Gravitino $context fieldNames and values must have the same length")
      values <- sequence(valueNodes.zipWithIndex.map { case (value, index) =>
        for {
          valueType <- requiredText(value, "type", s"$context value $index")
          _ <- if (valueType == "literal") Right(())
            else Left(s"Gravitino $context value $index must be a literal")
          literal <- if (value.has("value") && value.get("value").isTextual)
            Right(value.get("value").asText())
          else Left(s"Gravitino $context value $index field 'value' must be a string")
        } yield fieldNames(index).mkString(".") -> literal
      })
      _ <- if (values.map(_._1).distinct.size == values.size) Right(())
        else Left(s"Gravitino $context contains duplicate field names")
    } yield values.toMap

  private def strictFieldNames(
    node: JsonNode,
    field: String,
    context: String
  ): Either[String, Seq[Seq[String]]] =
    strictArray(node, field, context).flatMap { values =>
      if (values.isEmpty) Left(s"Gravitino $context field '$field' must not be empty")
      else sequence(values.zipWithIndex.map { case (value, index) =>
        strictFieldPath(value, s"$context field '$field' entry $index")
      })
    }

  private def strictFieldName(
    node: JsonNode,
    field: String,
    context: String
  ): Either[String, Seq[String]] =
    if (!node.has(field)) Left(s"Gravitino $context is missing '$field'")
    else strictFieldPath(node.get(field), s"$context field '$field'")

  private def strictFieldPath(node: JsonNode, context: String): Either[String, Seq[String]] =
    if (node == null || !node.isArray || node.size() == 0)
      Left(s"Gravitino $context must be a non-empty string array")
    else sequence(node.elements().asScala.toSeq.zipWithIndex.map { case (value, index) =>
      if (value.isTextual && value.asText().trim.nonEmpty) Right(value.asText())
      else Left(s"Gravitino $context entry $index must be a non-empty string")
    })

  private def strictStringMap(
    node: JsonNode,
    field: String,
    context: String
  ): Either[String, Map[String, String]] =
    if (!node.has(field) || node.get(field).isNull) Right(Map.empty)
    else if (!node.get(field).isObject) Left(s"Gravitino $context field '$field' must be an object")
    else sequence(node.get(field).fields().asScala.toSeq.map { entry =>
      if (entry.getValue.isTextual) Right(entry.getKey -> entry.getValue.asText())
      else Left(s"Gravitino $context property '${entry.getKey}' must be a string")
    }).map(_.toMap)

  private def strictRoot(json: String): Either[String, JsonNode] =
    Try(JsonUtils.mapper.readTree(json)) match {
      case scala.util.Success(root) if root != null && root.isObject => Right(root)
      case scala.util.Success(_) => Left("Gravitino response must be a JSON object")
      case scala.util.Failure(error) =>
        Left(s"Failed to parse Gravitino metadata response: ${Option(error.getMessage)
          .getOrElse(error.getClass.getSimpleName)}")
    }

  private def strictArray(root: JsonNode, field: String, context: String): Either[String, Seq[JsonNode]] =
    if (!root.has(field)) Left(s"Gravitino $context response is missing '$field'")
    else if (!root.get(field).isArray) Left(s"Gravitino $context field '$field' must be an array")
    else Right(root.get(field).elements().asScala.toSeq)

  private def requiredText(node: JsonNode, field: String, context: String): Either[String, String] =
    optionalText(node, Seq(field), context).flatMap { value =>
      if (value.trim.nonEmpty) Right(value)
      else Left(s"Gravitino $context is missing a non-empty '$field'")
    }

  private def requiredTextFrom(
    node: JsonNode,
    fields: Seq[String],
    context: String
  ): Either[String, String] = {
    fields.collectFirst { case field if node != null && node.has(field) => field } match {
      case Some(field) => requiredText(node, field, context)
      case None => Left(s"Gravitino $context is missing one of: ${fields.mkString(", ")}")
    }
  }

  private def requiredColumnType(
    node: JsonNode,
    fields: Seq[String],
    context: String
  ): Either[String, String] =
    columnTypeFrom(node, fields, context).flatMap { value =>
      if (value.trim.nonEmpty) Right(value)
      else Left(s"Gravitino $context is missing a non-empty type")
    }

  private def columnTypeFrom(
    node: JsonNode,
    fields: Seq[String],
    context: String
  ): Either[String, String] = {
    if (node == null || !node.isObject) {
      Left(s"Gravitino $context must be an object")
    } else {
      fields.find(field => node.has(field) && !node.get(field).isNull) match {
        case None => Right("")
        case Some(field) =>
          gravitinoTypeString(node.get(field), s"$context field '$field'")
      }
    }
  }

  private def gravitinoTypeString(
    value: JsonNode,
    context: String,
    depth: Int = 0
  ): Either[String, String] = {
    if (depth > maxTypeNesting)
      Left(s"Gravitino $context exceeds maximum nesting depth $maxTypeNesting")
    else if (value == null || value.isNull)
      Left(s"Gravitino $context must be a non-empty string or object")
    else if (value.isTextual) {
      val text = value.asText()
      if (text.trim.nonEmpty) Right(text)
      else Left(s"Gravitino $context must not be empty")
    } else if (!value.isObject)
      Left(s"Gravitino $context must be a non-empty string or object")
    else requiredText(value, "type", context).flatMap(_.toLowerCase(Locale.ROOT) match {
      case "external" => requiredText(value, "catalogString", context)
      case "unparsed" => requiredText(value, "unparsedType", context)
        .map(unparsed => s"unparsed($unparsed)")
      case "list" =>
        if (!value.has("elementType")) Left(s"Gravitino $context is missing 'elementType'")
        else for {
          elementType <- gravitinoTypeString(
            value.get("elementType"), s"$context elementType", depth + 1)
          containsNull <- strictBoolean(value, "containsNull", context, defaultValue = true)
        } yield if (containsNull) s"list<$elementType>" else s"list<$elementType, NOT NULL>"
      case "map" =>
        if (!value.has("keyType") || !value.has("valueType"))
          Left(s"Gravitino $context is missing 'keyType' or 'valueType'")
        else for {
          keyType <- gravitinoTypeString(value.get("keyType"), s"$context keyType", depth + 1)
          valueType <- gravitinoTypeString(
            value.get("valueType"), s"$context valueType", depth + 1)
          valueContainsNull <- strictBoolean(
            value, "valueContainsNull", context, defaultValue = true)
        } yield if (valueContainsNull) s"map<$keyType,$valueType>"
        else s"map<$keyType,$valueType, NOT NULL>"
      case "struct" => strictArray(value, "fields", context).flatMap { fields =>
        if (fields.isEmpty) Left(s"Gravitino $context field 'fields' must be a non-empty array")
        else sequence(fields.zipWithIndex.map { case (field, index) =>
          val fieldContext = s"$context field $index"
          for {
            name <- requiredText(field, "name", fieldContext)
            _ <- if (field.has("type")) Right(())
            else Left(s"Gravitino $fieldContext is missing 'type'")
            fieldType <- gravitinoTypeString(
              field.get("type"), s"$fieldContext type", depth + 1)
            nullable <- strictBoolean(field, "nullable", fieldContext, defaultValue = true)
          } yield s"$name:$fieldType${if (nullable) " NULL" else " NOT NULL"}"
        }).map(rendered => s"struct<${rendered.mkString(",")}>")
      }
      case "union" => strictArray(value, "types", context).flatMap { types =>
        if (types.isEmpty) Left(s"Gravitino $context field 'types' must be a non-empty array")
        else sequence(types.zipWithIndex.map { case (unionType, index) =>
          gravitinoTypeString(unionType, s"$context type $index", depth + 1)
        }).map(rendered => s"union<${rendered.mkString(",")}>")
      }
      case other => Left(s"Gravitino $context has unsupported type '$other'")
    })
  }

  private def optionalText(
    node: JsonNode,
    fields: Seq[String],
    context: String
  ): Either[String, String] = {
    if (node == null || !node.isObject)
      Left(s"Gravitino $context must be an object")
    else fields.collectFirst { case field if node.has(field) => field } match {
      case None => Right("")
      case Some(field) if node.get(field).isNull => Right("")
      case Some(field) if node.get(field).isTextual => Right(node.get(field).asText())
      case Some(field) => Left(s"Gravitino $context field '$field' must be a string")
    }
  }

  private def strictBoolean(
    node: JsonNode,
    field: String,
    context: String,
    defaultValue: Boolean = false
  ): Either[String, Boolean] =
    if (node == null || !node.isObject || !node.has(field) || node.get(field).isNull) Right(defaultValue)
    else if (node.get(field).isBoolean) Right(node.get(field).asBoolean())
    else if (node.get(field).isTextual) node.get(field).asText().trim.toLowerCase(java.util.Locale.ROOT) match {
      case "true" => Right(true)
      case "false" => Right(false)
      case _ => Left(s"Gravitino $context field '$field' must be boolean")
    }
    else Left(s"Gravitino $context field '$field' must be boolean")

  private def sequence[T](values: Seq[Either[String, T]]): Either[String, Seq[T]] =
    values.foldLeft(Right(Vector.empty[T]): Either[String, Vector[T]]) { (acc, value) =>
      for {
        items <- acc
        item <- value
      } yield items :+ item
    }.map(_.toSeq)
}
