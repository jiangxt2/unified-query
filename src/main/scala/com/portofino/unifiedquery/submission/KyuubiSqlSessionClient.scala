package com.portofino.unifiedquery.submission

import com.fasterxml.jackson.databind.JsonNode
import com.portofino.unifiedquery.utils.JsonUtils

import java.io.{ByteArrayOutputStream, InputStream}
import java.net.{URI, URLEncoder}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.Base64
import java.util.concurrent.{CompletableFuture, CompletionStage, Flow}
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters._
import scala.util.Try

/** A reusable Kyuubi SQL session. Credentials are deliberately not part of the handle. */
final case class KyuubiSqlSessionHandle(sessionId: String, kyuubiInstance: String) {
  require(sessionId != null && sessionId.trim.nonEmpty, "Kyuubi session ID must not be empty")
  require(kyuubiInstance != null && kyuubiInstance.trim.nonEmpty,
    "Kyuubi instance must not be empty")
}

/** Identifies one SQL operation within its creating session and Kyuubi instance. */
final case class KyuubiSqlOperationHandle(
  session: KyuubiSqlSessionHandle,
  operationId: String
) {
  require(session != null, "Kyuubi session handle must not be null")
  require(operationId != null && operationId.trim.nonEmpty, "Kyuubi operation ID must not be empty")
}

/** One Kyuubi result column. */
final case class KyuubiSqlColumn(
  name: String,
  dataType: String,
  position: Int,
  precision: Int,
  scale: Int,
  comment: Option[String]
)

/** Fully materialized result returned by a completed SQL operation. */
final case class KyuubiSqlResult(
  columns: Seq[KyuubiSqlColumn],
  rows: Seq[Seq[Any]]
)

/** Current Kyuubi operation state. State is retained exactly as returned by Kyuubi. */
final case class KyuubiSqlOperationStatus(
  state: String,
  statement: Option[String],
  diagnostic: Option[String],
  createTime: Option[Long],
  startTime: Option[Long],
  completeTime: Option[Long]
) {
  def isTerminal: Boolean =
    Set("FINISHED", "ERROR", "CANCELED", "CLOSED", "TIMEDOUT")
      .contains(state.stripSuffix("_STATE").toUpperCase(java.util.Locale.ROOT))

  def isSuccessful: Boolean =
    state.stripSuffix("_STATE").equalsIgnoreCase("FINISHED")
}

/** Result of a submit or result lookup. Pending retains a handle and never cancels the SQL. */
sealed trait KyuubiSqlExecutionResult {
  def handle: KyuubiSqlOperationHandle
  def status: KyuubiSqlOperationStatus
}
final case class KyuubiSqlCompleted(
  handle: KyuubiSqlOperationHandle,
  status: KyuubiSqlOperationStatus,
  result: KyuubiSqlResult
) extends KyuubiSqlExecutionResult
final case class KyuubiSqlPending(
  handle: KyuubiSqlOperationHandle,
  status: KyuubiSqlOperationStatus
) extends KyuubiSqlExecutionResult
final case class KyuubiSqlFailed(
  handle: KyuubiSqlOperationHandle,
  status: KyuubiSqlOperationStatus
) extends KyuubiSqlExecutionResult

/** Follow-up REST failure after Kyuubi accepted the SQL; the handle remains queryable. */
final class KyuubiSqlOperationRequestException(
  val operationHandle: KyuubiSqlOperationHandle,
  cause: Throwable
) extends RuntimeException(
  "Kyuubi accepted the SQL, but a follow-up status/result request failed; use the operation handle to query it",
  cause) {
  def getOperationHandle: KyuubiSqlOperationHandle = operationHandle
}

private[submission] final class KyuubiWaitWindowExpiredException extends RuntimeException

/**
 * Kyuubi REST SQL Session client. Each executeSql call submits exactly one SQL
 * statement. The client wait window is separate from Kyuubi queryTimeout.
 */
final class KyuubiSqlSessionClient(val config: KyuubiConfig) {
  private val maxResponseBytes = 10 << 20
  private val pageSize = 100
  private val pollIntervalMillis = 200L
  private final class BoundedBody(val bytes: Array[Byte], val exceedsLimit: Boolean)
  private type ResponseBody = Either[InputStream, BoundedBody]

  private final class BoundedBodySubscriber(limit: Int)
    extends HttpResponse.BodySubscriber[BoundedBody] {
    private val buffer = new ByteArrayOutputStream(math.min(limit, 8192))
    private val body = new CompletableFuture[BoundedBody]()
    private var subscription: Flow.Subscription = _
    private var size = 0

    override def getBody: CompletionStage[BoundedBody] = body

    override def onSubscribe(value: Flow.Subscription): Unit = {
      subscription = value
      value.request(1)
    }

    override def onNext(buffers: java.util.List[ByteBuffer]): Unit = {
      val iterator = buffers.iterator()
      var exceedsLimit = false
      while (iterator.hasNext && !exceedsLimit) {
        val current = iterator.next()
        val chunkSize = current.remaining()
        if (chunkSize > limit - size) {
          exceedsLimit = true
        } else {
          val chunk = new Array[Byte](chunkSize)
          current.get(chunk)
          buffer.write(chunk, 0, chunk.length)
          size += chunkSize
        }
      }

      if (exceedsLimit) {
        subscription.cancel()
        body.complete(new BoundedBody(Array.empty[Byte], exceedsLimit = true))
      } else {
        subscription.request(1)
      }
    }

    override def onError(error: Throwable): Unit = body.completeExceptionally(error)

    override def onComplete(): Unit =
      body.complete(new BoundedBody(buffer.toByteArray, exceedsLimit = false))
  }

  private val responseBodyHandler: HttpResponse.BodyHandler[ResponseBody] =
    (info: HttpResponse.ResponseInfo) => {
      if (info.statusCode() < 200 || info.statusCode() >= 300) {
        HttpResponse.BodySubscribers.mapping[InputStream, ResponseBody](
          HttpResponse.BodySubscribers.ofInputStream(),
          (stream: InputStream) => Left(stream))
      } else {
        HttpResponse.BodySubscribers.mapping[BoundedBody, ResponseBody](
          new BoundedBodySubscriber(maxResponseBytes),
          (body: BoundedBody) => Right(body))
      }
    }

  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(config.requestTimeoutSeconds.toLong))
    .followRedirects(HttpClient.Redirect.NEVER)
    .build()

  /** Create a session. Reuse the returned handle for sequential statements. */
  def openSession(configs: Map[String, String] = Map.empty)
                 (implicit ec: ExecutionContext): Future[KyuubiSqlSessionHandle] =
    Future(blocking {
      require(configs.forall { case (key, value) => key != null && value != null },
        "Kyuubi session configs must not contain null keys or values")
      val payload = JsonUtils.mapper.writeValueAsString(Map("configs" -> configs))
      val root = parseObject(send("POST", "/sessions", Some(payload), None, None))
      KyuubiSqlSessionHandle(
        requiredText(root, "identifier"),
        requiredText(root, "kyuubiInstance"))
    })

  /** Submit one SQL statement and wait up to syncWaitTimeoutSeconds for execution and result fetch. */
  def executeSql(
    session: KyuubiSqlSessionHandle,
    statement: String,
    syncWaitTimeoutSeconds: Int = 300
  )(implicit ec: ExecutionContext): Future[KyuubiSqlExecutionResult] =
    Future(blocking {
      require(session != null, "Kyuubi session handle must not be null")
      require(statement != null && statement.trim.nonEmpty, "SQL statement must not be empty")
      require(syncWaitTimeoutSeconds > 0, "Kyuubi synchronous wait timeout must be positive")

      val deadline = System.nanoTime() + Duration.ofSeconds(syncWaitTimeoutSeconds.toLong).toNanos
      val previousOperationIds = try {
        listOperations(session, Some(deadline)).map(_._1.operationId).toSet
      } catch {
        case _: KyuubiWaitWindowExpiredException =>
          throw new KyuubiTransportException(
            "Kyuubi SQL wait window expired before statement submission",
            new java.util.concurrent.TimeoutException("client wait window expired"))
        case transport: KyuubiTransportException if System.nanoTime() >= deadline =>
          throw new KyuubiTransportException(
            "Kyuubi SQL wait window expired before statement submission",
            transport)
      }
      val requestBody = JsonUtils.mapper.writeValueAsString(
        Map("statement" -> statement, "runAsync" -> true))
      val submission = try {
        val root = parseObject(send(
          "POST",
          sessionPath(session) + "/operations/statement",
          Some(requestBody),
          Some(session),
          Some(deadline)))
        Right(KyuubiSqlOperationHandle(session, requiredText(root, "identifier")))
      } catch {
        case transport: KyuubiTransportException =>
          Right(recoverSubmittedOperation(session, statement, previousOperationIds, transport))
        case protocol: KyuubiProtocolException =>
          Right(recoverSubmittedOperation(
            session,
            statement,
            previousOperationIds,
            new KyuubiTransportException("Kyuubi SQL submission response was invalid", protocol)))
        case http: KyuubiHttpException if http.statusCode >= 500 =>
          Right(recoverSubmittedOperation(
            session,
            statement,
            previousOperationIds,
            new KyuubiTransportException("Kyuubi SQL submission returned a server error", http)))
        case _: KyuubiWaitWindowExpiredException =>
          val recovered = recoverSubmittedOperation(
            session,
            statement,
            previousOperationIds,
            new KyuubiTransportException(
              "Kyuubi SQL submission outcome is unknown; check session operations before resubmitting",
              new java.util.concurrent.TimeoutException("client wait window expired during submission")))
          Left(KyuubiSqlPending(
            recovered,
            KyuubiSqlOperationStatus(
              "UNKNOWN",
              Some(statement),
              None,
              None,
              None,
              None)))
      }

      submission match {
        case Left(pending) => pending
        case Right(operation) =>
          try awaitOperation(operation, deadline)
          catch {
            case scala.util.control.NonFatal(error) =>
              throw new KyuubiSqlOperationRequestException(operation, error)
          }
      }
    })

  /** Read the current status of a known operation. */
  def getOperationStatus(handle: KyuubiSqlOperationHandle)
                        (implicit ec: ExecutionContext): Future[KyuubiSqlOperationStatus] =
    Future(blocking(readOperationStatus(handle)))

  /** Close an operation after its result is no longer needed. */
  def closeOperation(handle: KyuubiSqlOperationHandle)
                    (implicit ec: ExecutionContext): Future[Unit] =
    Future(blocking {
      require(handle != null, "Kyuubi operation handle must not be null")
      val body = JsonUtils.mapper.writeValueAsString(Map("action" -> "close"))
      send("PUT", operationPath(handle), Some(body), Some(handle.session), None)
      ()
    })

  /** Read status and, once finished, fetch the result set within the supplied wait window. */
  def getResult(
    handle: KyuubiSqlOperationHandle,
    syncWaitTimeoutSeconds: Int = 300
  )(implicit ec: ExecutionContext): Future[KyuubiSqlExecutionResult] =
    Future(blocking {
      require(handle != null, "Kyuubi operation handle must not be null")
      require(syncWaitTimeoutSeconds > 0, "Kyuubi synchronous wait timeout must be positive")
      awaitOperation(handle, System.nanoTime() + Duration.ofSeconds(syncWaitTimeoutSeconds.toLong).toNanos)
    })

  /** Close a session explicitly. Operations in it will no longer be queryable. */
  def closeSession(session: KyuubiSqlSessionHandle)
                  (implicit ec: ExecutionContext): Future[Unit] =
    Future(blocking {
      require(session != null, "Kyuubi session handle must not be null")
      send("DELETE", sessionPath(session), None, Some(session), None)
      ()
    })

  private def awaitOperation(
    handle: KyuubiSqlOperationHandle,
    deadline: Long
  ): KyuubiSqlExecutionResult = {
    var latest = KyuubiSqlOperationStatus(
      state = "UNKNOWN",
      statement = None,
      diagnostic = None,
      createTime = None,
      startTime = None,
      completeTime = None)

    while (System.nanoTime() < deadline) {
      try {
        latest = readOperationStatus(handle, Some(deadline))
      } catch {
        case _: KyuubiWaitWindowExpiredException => return KyuubiSqlPending(handle, latest)
        case transport: KyuubiTransportException if System.nanoTime() >= deadline =>
          return KyuubiSqlPending(handle, latest)
        case transport: KyuubiTransportException => throw transport
      }

      if (latest.isTerminal) {
        if (!latest.isSuccessful) return KyuubiSqlFailed(handle, latest)
        try {
          val result = readResult(handle, deadline)
          return KyuubiSqlCompleted(handle, latest, result)
        } catch {
          case _: KyuubiWaitWindowExpiredException => return KyuubiSqlPending(handle, latest)
          case transport: KyuubiTransportException if System.nanoTime() >= deadline =>
            return KyuubiSqlPending(handle, latest)
          case transport: KyuubiTransportException => throw transport
        }
      }

      val remaining = deadline - System.nanoTime()
      if (remaining > 0) {
        try Thread.sleep(math.min(pollIntervalMillis, math.max(1L, remaining / 1000000L)))
        catch {
          case interrupted: InterruptedException =>
            Thread.currentThread().interrupt()
            throw new KyuubiTransportException("Kyuubi SQL wait was interrupted", interrupted)
        }
      }
    }
    KyuubiSqlPending(handle, latest)
  }

  private def recoverSubmittedOperation(
    session: KyuubiSqlSessionHandle,
    statement: String,
    previousOperationIds: Set[String],
    originalError: KyuubiTransportException
  ): KyuubiSqlOperationHandle = {
    val unknownOutcome =
      "Kyuubi SQL submission outcome is unknown; check session operations before resubmitting"
    val matches = try {
      listOperations(session).filter { case (operation, operationStatement) =>
        !previousOperationIds.contains(operation.operationId) && operationStatement.contains(statement)
      }
    } catch {
      case scala.util.control.NonFatal(recoveryError) =>
        throw new KyuubiTransportException(unknownOutcome, recoveryError)
    }
    matches match {
      case Seq((single, _)) => single
      case _ => throw new KyuubiTransportException(unknownOutcome, originalError)
    }
  }

  private def listOperations(
    session: KyuubiSqlSessionHandle,
    deadline: Option[Long] = None
  ): Seq[(KyuubiSqlOperationHandle, Option[String])] = {
    val payload = send("GET", sessionPath(session) + "/operations", None, Some(session), deadline)
    val root = Try(JsonUtils.mapper.readTree(payload)).getOrElse(
      throw KyuubiProtocolException("operations response is not valid JSON"))
    if (root == null || !root.isArray) throw KyuubiProtocolException("operations response is not an array")
    root.elements().asScala.map { node =>
      val operationId = requiredText(node, "identifier")
      KyuubiSqlOperationHandle(session, operationId) ->
        optionalText(node, "statement")
    }.toSeq
  }

  private def readOperationStatus(
    handle: KyuubiSqlOperationHandle,
    deadline: Option[Long] = None
  ): KyuubiSqlOperationStatus = {
    val path = operationPath(handle) + "/event"
    val root = parseObject(send("GET", path, None, Some(handle.session), deadline))
    KyuubiSqlOperationStatus(
      state = requiredText(root, "state"),
      statement = optionalText(root, "statement"),
      diagnostic = optionalDiagnostic(root.get("exception")),
      createTime = optionalLong(root, "createTime"),
      startTime = optionalLong(root, "startTime"),
      completeTime = optionalLong(root, "completeTime"))
  }

  private def readResult(handle: KyuubiSqlOperationHandle, deadline: Long): KyuubiSqlResult = {
    val metadataPath = operationPath(handle) + "/resultsetmetadata"
    val metadataPayload = send("GET", metadataPath, None, Some(handle.session), Some(deadline))
    val metadata = parseObject(metadataPayload)
    val columnsNode = metadata.get("columns")
    if (columnsNode == null || !columnsNode.isArray)
      throw KyuubiProtocolException("missing columns array")
    val columns = columnsNode.elements().asScala.map { column =>
      KyuubiSqlColumn(
        name = requiredText(column, "columnName"),
        dataType = requiredText(column, "dataType"),
        position = optionalInt(column, "columnIndex").orElse(optionalInt(column, "position")).getOrElse(0),
        precision = optionalInt(column, "precision").getOrElse(0),
        scale = optionalInt(column, "scale").getOrElse(0),
        comment = optionalText(column, "comment"))
    }.toSeq

    val rows = scala.collection.mutable.ArrayBuffer.empty[Seq[Any]]
    var orientation = "FETCH_FIRST"
    var moreRows = true
    while (moreRows) {
      if (System.nanoTime() >= deadline) throw new KyuubiWaitWindowExpiredException
      val query = "?fetchorientation=" + orientation + "&maxrows=" + pageSize
      val page = parseObject(send(
        "GET",
        operationPath(handle) + "/rowset" + query,
        None,
        Some(handle.session),
        Some(deadline)))
      val rowsNode = page.get("rows")
      if (rowsNode == null || !rowsNode.isArray) throw KyuubiProtocolException("missing rows array")
      val pageRows = rowsNode.elements().asScala.map(parseRow).toSeq
      if (pageRows.exists(_.size != columns.size))
        throw KyuubiProtocolException("row field count does not match result metadata")
      rows ++= pageRows
      moreRows = pageRows.nonEmpty
      orientation = "FETCH_NEXT"
    }
    KyuubiSqlResult(columns, rows.toSeq)
  }

  private def parseRow(row: JsonNode): Seq[Any] = {
    val fields = row.get("fields")
    if (fields == null || !fields.isArray) throw KyuubiProtocolException("row is missing fields array")
    fields.elements().asScala.map { field =>
      if (field == null || !field.isObject) throw KyuubiProtocolException("row field is not an object")
      jsonValue(field.get("value"))
    }.toSeq
  }

  private def jsonValue(node: JsonNode): Any = {
    if (node == null || node.isNull) null
    else if (node.isTextual) node.asText()
    else if (node.isBoolean) node.asBoolean()
    else if (node.isIntegralNumber) {
      if (node.canConvertToLong) node.asLong() else BigInt(node.bigIntegerValue())
    } else if (node.isFloatingPointNumber) BigDecimal(node.decimalValue())
    else if (node.isArray) node.elements().asScala.map(jsonValue).toSeq
    else if (node.isObject) node.fields().asScala.map(entry => entry.getKey -> jsonValue(entry.getValue)).toMap
    else node.asText()
  }

  private def sessionPath(session: KyuubiSqlSessionHandle): String =
    "/sessions/" + encodePathSegment(session.sessionId)

  private def operationPath(handle: KyuubiSqlOperationHandle): String =
    "/operations/" + encodePathSegment(handle.operationId)

  private def send(
    method: String,
    path: String,
    body: Option[String],
    session: Option[KyuubiSqlSessionHandle],
    deadline: Option[Long]
  ): String = {
    val timeout = deadline match {
      case Some(end) =>
        val remaining = end - System.nanoTime()
        if (remaining <= 0L) throw new KyuubiWaitWindowExpiredException
        Duration.ofNanos(math.min(
          Duration.ofSeconds(config.requestTimeoutSeconds.toLong).toNanos,
          remaining))
      case None => Duration.ofSeconds(config.requestTimeoutSeconds.toLong)
    }
    val baseUri = session.map(routeUri).getOrElse(config.serverUri.stripSuffix("/"))
    val requestBuilder = HttpRequest.newBuilder()
      .uri(URI.create(baseUri + "/api/v1" + path))
      .header("Accept", "application/json")
      .timeout(timeout)
    body.foreach(_ => requestBuilder.header("Content-Type", "application/json"))
    config.username.filter(_.nonEmpty).foreach { user =>
      val credentials = Base64.getEncoder.encodeToString(
        (user + ":" + config.password.getOrElse("")).getBytes(StandardCharsets.UTF_8))
      requestBuilder.header("Authorization", "Basic " + credentials)
    }
    val publisher = body
      .map(value => HttpRequest.BodyPublishers.ofString(value, StandardCharsets.UTF_8))
      .getOrElse(HttpRequest.BodyPublishers.noBody())
    val request = requestBuilder.method(method, publisher).build()

    try {
      val response = client.send(request, responseBodyHandler)
      response.body() match {
        case Left(input) =>
          try input.close()
          catch { case _: java.io.IOException => () }
          throw KyuubiHttpException(response.statusCode())
        case Right(body) =>
          if (body.exceedsLimit) throw KyuubiProtocolException("response exceeds 10 MiB")
          val payload = body.bytes
          if (deadline.exists(end => System.nanoTime() >= end))
            throw new KyuubiWaitWindowExpiredException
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

  private def routeUri(session: KyuubiSqlSessionHandle): String = {
    val configured = URI.create(config.serverUri)
    val instance = session.kyuubiInstance.trim
    val instanceUri = Try {
      if (instance.contains("://")) URI.create(instance)
      else URI.create(configured.getScheme + "://" + instance)
    }.getOrElse(throw KyuubiProtocolException("kyuubiInstance is not a valid host:port"))
    val host = Option(instanceUri.getHost).filter(_.nonEmpty).getOrElse(
      throw KyuubiProtocolException("kyuubiInstance has no host"))
    val wildcardHost = Set("0.0.0.0", "::", "0:0:0:0:0:0:0:0")
      .contains(host.toLowerCase(java.util.Locale.ROOT))
    if (wildcardHost) return config.serverUri.stripSuffix("/")
    val port = instanceUri.getPort
    if (port < 1 || port > 65535) throw KyuubiProtocolException("kyuubiInstance has no valid port")
    val path = Option(configured.getRawPath).filter(_.nonEmpty).getOrElse("").stripSuffix("/")
    new URI(configured.getScheme, null, host, port, path, null, null).toASCIIString.stripSuffix("/")
  }

  private def encodePathSegment(value: String): String =
    URLEncoder.encode(value, StandardCharsets.UTF_8.name()).replace("+", "%20")

  private def parseObject(payload: String): JsonNode = {
    val root = Try(JsonUtils.mapper.readTree(payload)).getOrElse(
      throw KyuubiProtocolException("response is not valid JSON"))
    if (root == null || !root.isObject) throw KyuubiProtocolException("response is not a JSON object")
    root
  }

  private def requiredText(root: JsonNode, field: String): String =
    optionalText(root, field).getOrElse(throw KyuubiProtocolException("missing non-empty " + field))

  private def optionalText(root: JsonNode, field: String): Option[String] =
    Option(root.get(field)).filterNot(_.isNull).map { node =>
      if (!node.isTextual) throw KyuubiProtocolException(field + " is not a string")
      node.asText()
    }.filter(_.nonEmpty)

  private def optionalLong(root: JsonNode, field: String): Option[Long] =
    Option(root.get(field)).filterNot(_.isNull).map { node =>
      if (!node.isIntegralNumber) throw KyuubiProtocolException(field + " is not an integer")
      node.asLong()
    }

  private def optionalInt(root: JsonNode, field: String): Option[Int] =
    Option(root.get(field)).filterNot(_.isNull).map { node =>
      if (!node.isIntegralNumber || !node.canConvertToInt)
        throw KyuubiProtocolException(field + " is not an integer")
      node.asInt()
    }

  private def optionalDiagnostic(node: JsonNode): Option[String] =
    Option(node).filterNot(_.isNull).map { value =>
      if (value.isTextual) value.asText()
      else Option(value.get("message")).filter(_.isTextual).map(_.asText()).getOrElse(value.toString)
    }.filter(_.nonEmpty)
}
