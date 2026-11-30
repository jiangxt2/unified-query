package com.portofino.unifiedquery.submission

import com.portofino.unifiedquery.utils.JsonUtils

import java.net.{URI, URLEncoder}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.Base64
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

/** Connection settings shared by the Kyuubi REST clients. */
case class KyuubiConfig(
  serverUri: String,
  username: Option[String] = None,
  password: Option[String] = None,
  requestTimeoutSeconds: Int = 30
) {
  require(serverUri != null && serverUri.trim.nonEmpty, "Kyuubi server URI must not be empty")
  private val parsedUri = Try(URI.create(serverUri)).getOrElse(
    throw new IllegalArgumentException("Kyuubi server URI is invalid"))
  private val scheme = Option(parsedUri.getScheme).map(_.toLowerCase(java.util.Locale.ROOT))
  private val authority = Option(parsedUri.getRawAuthority).filter(_.nonEmpty)
  private val host = Option(parsedUri.getHost).filter(_.nonEmpty)

  require(scheme.exists(value => value == "http" || value == "https"),
    "Kyuubi server URI must use http or https")
  require(authority.isDefined, "Kyuubi server URI must include a host")
  require(host.isDefined, "Kyuubi server URI must include a valid host")
  require(parsedUri.getRawUserInfo == null, "Kyuubi server URI must not contain userinfo")
  require(parsedUri.getRawQuery == null && parsedUri.getRawFragment == null,
    "Kyuubi server URI must not contain query or fragment")
  require(requestTimeoutSeconds > 0, "Kyuubi request timeout must be positive")
}

object KyuubiConfig {
  /** Java-friendly constructor accepting nullable username and password values. */
  def apply(
    serverUri: String,
    username: String,
    password: String,
    requestTimeoutSeconds: Int
  ): KyuubiConfig =
    new KyuubiConfig(
      serverUri,
      Option(username).filter(_.nonEmpty),
      Option(password),
      requestTimeoutSeconds)
}

/** Generic request accepted by the Kyuubi Batch REST API. */
case class KyuubiBatchRequest(
  resource: String,
  className: String,
  name: String = "",
  conf: Map[String, String] = Map.empty,
  args: Seq[String] = Seq.empty,
  batchType: String = "SPARK"
) {
  require(resource.trim.nonEmpty, "Kyuubi batch resource must not be empty")
  require(className.trim.nonEmpty, "Kyuubi batch className must not be empty")
  require(batchType.trim.nonEmpty, "Kyuubi batchType must not be empty")
  require(conf.forall { case (key, value) => key != null && value != null },
    "Kyuubi batch conf must not contain null keys or values")
  require(args.forall(_ != null), "Kyuubi batch args must not contain null values")
}

/** Kyuubi Batch object returned by submission and status endpoints. */
case class KyuubiBatch(
  id: String,
  user: Option[String] = None,
  batchType: Option[String] = None,
  name: Option[String] = None,
  appStartTime: Option[Long] = None,
  appId: Option[String] = None,
  appUrl: Option[String] = None,
  appState: Option[String] = None,
  appDiagnostic: Option[String] = None,
  kyuubiInstance: Option[String] = None,
  state: Option[String] = None,
  createTime: Option[Long] = None,
  endTime: Option[Long] = None
)

/** Kyuubi local log response. */
case class KyuubiBatchLog(logRowSet: Seq[String], rowCount: Int)

/** Kyuubi batch cancellation response. */
case class KyuubiCancelResult(success: Boolean, msg: Option[String] = None)

/** Non-successful HTTP response from Kyuubi. */
final case class KyuubiHttpException(statusCode: Int)
  extends RuntimeException(s"Kyuubi request failed with HTTP status $statusCode")

/** Malformed or incomplete JSON response from Kyuubi. */
final case class KyuubiProtocolException(detail: String)
  extends RuntimeException(s"Invalid Kyuubi response: $detail")

/** Network or timeout failure while communicating with Kyuubi. */
final class KyuubiTransportException(message: String, cause: Throwable)
  extends RuntimeException(message, cause)

/**
 * Minimal asynchronous Kyuubi Batch REST client.
 *
 * The client submits a generic Spark application. It does not depend on Spark
 * or on any particular application runtime.
 */
class KyuubiBatchClient(val config: KyuubiConfig) {
  private val maxResponseBytes = 10 << 20
  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(config.requestTimeoutSeconds.toLong))
    .followRedirects(HttpClient.Redirect.NEVER)
    .build()

  /** Submit a Spark batch and return the created Batch object. */
  def submit(request: KyuubiBatchRequest)(implicit ec: ExecutionContext): Future[KyuubiBatch] =
    Future(blocking(parseBatch(send("POST", "/batches", Some(encodeRequest(request))))))

  /** Load the current status of a previously submitted batch. */
  def getBatch(batchId: String)(implicit ec: ExecutionContext): Future[KyuubiBatch] =
    Future(blocking(parseBatch(send("GET", batchPath(batchId), None))))

  /** Load Kyuubi-side local log lines for a batch. */
  def getLocalLog(batchId: String, from: Int = 0, size: Int = 100)
                 (implicit ec: ExecutionContext): Future[KyuubiBatchLog] = {
    require(from >= 0, "Kyuubi log offset must not be negative")
    require(size > 0, "Kyuubi log size must be positive")
    Future(blocking(parseLog(send("GET", s"${batchPath(batchId)}/localLog?from=$from&size=$size", None))))
  }

  /** Request cancellation of a batch that is still running. */
  def cancel(batchId: String)(implicit ec: ExecutionContext): Future[KyuubiCancelResult] =
    Future(blocking(parseCancel(send("DELETE", batchPath(batchId), None))))

  private def batchPath(batchId: String): String = {
    require(batchId.trim.nonEmpty, "Kyuubi batch ID must not be empty")
    s"/batches/${encodePathSegment(batchId)}"
  }

  private def send(method: String, path: String, body: Option[String]): String = {
    val requestBuilder = HttpRequest.newBuilder()
      .uri(URI.create(s"${config.serverUri.stripSuffix("/")}/api/v1$path"))
      .header("Accept", "application/json")
      .timeout(Duration.ofSeconds(config.requestTimeoutSeconds.toLong))

    body.foreach(_ => requestBuilder.header("Content-Type", "application/json"))
    config.username.filter(_.nonEmpty).foreach { user =>
      val credentials = Base64.getEncoder.encodeToString(
        s"$user:${config.password.getOrElse("")}".getBytes(StandardCharsets.UTF_8))
      requestBuilder.header("Authorization", s"Basic $credentials")
    }

    val publisher = body
      .map(value => HttpRequest.BodyPublishers.ofString(value, StandardCharsets.UTF_8))
      .getOrElse(HttpRequest.BodyPublishers.noBody())
    val request = requestBuilder.method(method, publisher).build()

    try {
      val response = client.send(request, HttpResponse.BodyHandlers.ofInputStream())
      if (response.statusCode() < 200 || response.statusCode() >= 300) {
        response.body().close()
        throw KyuubiHttpException(response.statusCode())
      }
      Using.resource(response.body()) { input =>
        val payload = input.readNBytes(maxResponseBytes + 1)
        if (payload.length > maxResponseBytes)
          throw KyuubiProtocolException("response exceeds 10 MiB")
        new String(payload, StandardCharsets.UTF_8)
      }
    } catch {
      case error: KyuubiHttpException => throw error
      case error: KyuubiProtocolException => throw error
      case error: java.io.IOException =>
        throw new KyuubiTransportException("Kyuubi request failed", error)
      case error: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new KyuubiTransportException("Kyuubi request was interrupted", error)
    }
  }

  private def encodeRequest(request: KyuubiBatchRequest): String = {
    val required = Map[String, Any](
      "batchType" -> request.batchType,
      "resource" -> request.resource,
      "className" -> request.className,
      "conf" -> request.conf,
      "args" -> request.args)
    val payload = if (request.name.nonEmpty) required + ("name" -> request.name) else required
    JsonUtils.mapper.writeValueAsString(payload)
  }

  private def parseBatch(payload: String): KyuubiBatch = {
    val root = parseObject(payload)
    KyuubiBatch(
      id = requiredText(root, "id"),
      user = optionalText(root, "user"),
      batchType = optionalText(root, "batchType"),
      name = optionalText(root, "name"),
      appStartTime = optionalLong(root, "appStartTime"),
      appId = optionalText(root, "appId"),
      appUrl = optionalText(root, "appUrl"),
      appState = optionalText(root, "appState"),
      appDiagnostic = optionalText(root, "appDiagnostic"),
      kyuubiInstance = optionalText(root, "kyuubiInstance"),
      state = optionalText(root, "state"),
      createTime = optionalLong(root, "createTime"),
      endTime = optionalLong(root, "endTime"))
  }

  private def parseLog(payload: String): KyuubiBatchLog = {
    val root = parseObject(payload)
    val rows = root.get("logRowSet")
    if (rows == null || !rows.isArray)
      throw KyuubiProtocolException("missing logRowSet array")
    val rowCount = root.get("rowCount")
    if (rowCount == null || !rowCount.isIntegralNumber || !rowCount.canConvertToInt)
      throw KyuubiProtocolException("missing integer rowCount")
    KyuubiBatchLog(rows.elements().asScala.map { node =>
      if (!node.isTextual) throw KyuubiProtocolException("logRowSet must contain strings")
      node.asText()
    }.toSeq, rowCount.asInt())
  }

  private def parseCancel(payload: String): KyuubiCancelResult = {
    val root = parseObject(payload)
    val success = root.get("success")
    if (success == null || !success.isBoolean)
      throw KyuubiProtocolException("missing boolean success")
    KyuubiCancelResult(success.asBoolean(), optionalText(root, "msg"))
  }

  private def parseObject(payload: String): com.fasterxml.jackson.databind.JsonNode = {
    val root = Try(JsonUtils.mapper.readTree(payload)).getOrElse(
      throw KyuubiProtocolException("response is not valid JSON"))
    if (root == null || !root.isObject)
      throw KyuubiProtocolException("response is not a JSON object")
    root
  }

  private def requiredText(root: com.fasterxml.jackson.databind.JsonNode, field: String): String =
    optionalText(root, field).getOrElse(throw KyuubiProtocolException(s"missing non-empty $field"))

  private def optionalText(root: com.fasterxml.jackson.databind.JsonNode, field: String): Option[String] =
    Option(root.get(field)).filterNot(_.isNull).map { node =>
      if (!node.isTextual) throw KyuubiProtocolException(s"$field is not a string")
      node.asText()
    }.filter(_.nonEmpty)

  private def optionalLong(root: com.fasterxml.jackson.databind.JsonNode, field: String): Option[Long] = {
    Option(root.get(field)).filterNot(_.isNull).map { node =>
      if (!node.isIntegralNumber) throw KyuubiProtocolException(s"$field is not an integer")
      node.asLong()
    }
  }

  private def encodePathSegment(value: String): String =
    URLEncoder.encode(value, StandardCharsets.UTF_8.name()).replace("+", "%20")
}
