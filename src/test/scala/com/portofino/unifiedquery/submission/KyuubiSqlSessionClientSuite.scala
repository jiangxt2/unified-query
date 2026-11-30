package com.portofino.unifiedquery.submission

import com.fasterxml.jackson.databind.JsonNode
import com.portofino.unifiedquery.utils.JsonUtils
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.scalatest.funsuite.AnyFunSuite

import java.io.IOException
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}
import scala.jdk.CollectionConverters._

class KyuubiSqlSessionClientSuite extends AnyFunSuite {
  private implicit val ec: ExecutionContext = ExecutionContext.global

  test("open session, submit one async SQL, and materialize null values from a result page") {
    val requests = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val submittedBody = new AtomicReference[String]("")
    val authorization = new AtomicReference[String]("")

    withServer { exchange =>
      val path = exchange.getRequestURI.getPath
      requests.add(exchange.getRequestMethod + " " + exchange.getRequestURI)
      (exchange.getRequestMethod, path) match {
        case ("POST", "/gateway/api/v1/sessions") =>
          val port = exchange.getLocalAddress.getPort
          authorization.set(exchange.getRequestHeaders.getFirst("Authorization"))
          respondJson(exchange, 200, Map(
            "identifier" -> "session-1",
            "kyuubiInstance" -> ("127.0.0.1:" + port)))
        case ("GET", "/gateway/api/v1/sessions/session-1/operations") =>
          respondJson(exchange, 200, Seq.empty[Any])
        case ("POST", "/gateway/api/v1/sessions/session-1/operations/statement") =>
          submittedBody.set(readBody(exchange))
          respondJson(exchange, 200, Map("identifier" -> "operation-1"))
        case ("GET", "/gateway/api/v1/operations/operation-1/event") =>
          respondJson(exchange, 200, Map(
            "statementId" -> "operation-1",
            "statement" -> "SELECT NULL, 7",
            "state" -> "FINISHED_STATE",
            "createTime" -> 10L,
            "startTime" -> 11L,
            "completeTime" -> 12L))
        case ("GET", "/gateway/api/v1/operations/operation-1/resultsetmetadata") =>
          respondJson(exchange, 200, Map("columns" -> Seq(
            Map("columnName" -> "nothing", "dataType" -> "STRING", "columnIndex" -> 0),
            Map("columnName" -> "answer", "dataType" -> "INT", "columnIndex" -> 1))))
        case ("GET", "/gateway/api/v1/operations/operation-1/rowset") =>
          val query = exchange.getRequestURI.getQuery
          val rows = if (query.contains("FETCH_FIRST")) {
            (0 until 100).map { index =>
              Map("fields" -> Seq(
                Map("dataType" -> "STRING", "value" -> (if (index == 0) null else "v" + index)),
                Map("dataType" -> "INT", "value" -> (index + 7))))
            }
          } else if (requests.asScala.count(_.contains("FETCH_NEXT")) == 1) {
            Seq(Map("fields" -> Seq(
              Map("dataType" -> "STRING", "value" -> "last"),
              Map("dataType" -> "INT", "value" -> 107))))
          } else Seq.empty[Any]
          respondJson(exchange, 200, Map("rowCount" -> rows.size, "rows" -> rows))
        case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
      }
    } { baseUri =>
      val client = new KyuubiSqlSessionClient(KyuubiConfig(
        baseUri + "/gateway",
        Some("user"),
        Some("password")))
      val session = Await.result(
        client.openSession(Map("kyuubi.session.engine.type" -> "SPARK_SQL")), 5.seconds)
      val result = Await.result(client.executeSql(session, "SELECT NULL, 7"), 5.seconds)

      assert(session.sessionId == "session-1")
      assert(result.isInstanceOf[KyuubiSqlCompleted])
      val completed = result.asInstanceOf[KyuubiSqlCompleted]
      assert(completed.result.columns.map(_.name) == Seq("nothing", "answer"))
      assert(completed.result.rows.size == 101)
      assert(completed.result.rows.head == Seq(null, 7L))
      assert(completed.result.rows.last == Seq("last", 107L))
      val request = JsonUtils.mapper.readTree(submittedBody.get())
      assert(request.get("statement").asText() == "SELECT NULL, 7")
      assert(request.get("runAsync").asBoolean())
      assert(request.get("queryTimeout") == null)
      assert(request.get("confOverlay") == null)
      assert(authorization.get() == "Basic dXNlcjpwYXNzd29yZA==")
      assert(requests.asScala.exists(_.contains("FETCH_FIRST")))
      assert(requests.asScala.count(_.contains("FETCH_NEXT")) == 2)
    }
  }

  test("wait timeout returns a reusable handle without canceling or closing the operation") {
    val state = new AtomicReference[String]("RUNNING_STATE")
    val requests = new java.util.concurrent.ConcurrentLinkedQueue[String]()

    withServer { exchange =>
      val path = exchange.getRequestURI.getPath
      requests.add(exchange.getRequestMethod + " " + path)
      (exchange.getRequestMethod, path) match {
        case ("POST", "/api/v1/sessions") =>
          respondJson(exchange, 200, Map("identifier" -> "session-2", "kyuubiInstance" ->
            ("0.0.0.0:" + exchange.getLocalAddress.getPort)))
        case ("GET", "/api/v1/sessions/session-2/operations") =>
          respondJson(exchange, 200, Seq.empty[Any])
        case ("POST", "/api/v1/sessions/session-2/operations/statement") =>
          readBody(exchange)
          respondJson(exchange, 200, Map("identifier" -> "operation-2"))
        case ("GET", "/api/v1/operations/operation-2/event") =>
          respondJson(exchange, 200, Map(
            "statementId" -> "operation-2",
            "statement" -> "CREATE TEMPORARY VIEW uq_pending AS SELECT 1",
            "state" -> state.get()))
        case ("GET", "/api/v1/operations/operation-2/resultsetmetadata") =>
          respondJson(exchange, 200, Map("columns" -> Seq.empty[Any]))
        case ("GET", "/api/v1/operations/operation-2/rowset") =>
          respondJson(exchange, 200, Map("rowCount" -> 0, "rows" -> Seq.empty[Any]))
        case ("PUT", "/api/v1/operations/operation-2") =>
          assert(JsonUtils.mapper.readTree(readBody(exchange)).get("action").asText() == "close")
          respondJson(exchange, 200, Map.empty[String, String])
        case ("DELETE", "/api/v1/sessions/session-2") =>
          respondJson(exchange, 200, Map.empty[String, String])
        case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
      }
    } { baseUri =>
      val client = new KyuubiSqlSessionClient(KyuubiConfig(baseUri, requestTimeoutSeconds = 3))
      val session = Await.result(client.openSession(), 5.seconds)
      val pending = Await.result(
        client.executeSql(session, "CREATE TEMPORARY VIEW uq_pending AS SELECT 1", 1),
        5.seconds)
      assert(pending.isInstanceOf[KyuubiSqlPending])
      val handle = pending.handle
      assert(handle.operationId == "operation-2")
      assert(Await.result(client.getOperationStatus(handle), 2.seconds).state == "RUNNING_STATE")
      assert(!requests.asScala.exists(_.startsWith("PUT ")))
      assert(!requests.asScala.exists(_.startsWith("DELETE ")))

      state.set("FINISHED_STATE")
      val completed = Await.result(client.getResult(handle, 2), 5.seconds)
      assert(completed.isInstanceOf[KyuubiSqlCompleted])
      assert(requests.asScala.count(_.startsWith("POST /api/v1/sessions/session-2/operations/statement")) == 1)
      Await.result(client.closeOperation(handle), 5.seconds)
      Await.result(client.closeSession(session), 5.seconds)
    }
  }

  test("wait timeout bounds a delayed response body after SQL acceptance") {
    val requests = new java.util.concurrent.ConcurrentLinkedQueue[String]()

    withServer { exchange =>
      val path = exchange.getRequestURI.getPath
      requests.add(exchange.getRequestMethod + " " + path)
      (exchange.getRequestMethod, path) match {
        case ("POST", "/api/v1/sessions") =>
          respondJson(exchange, 200, Map("identifier" -> "session-body-timeout", "kyuubiInstance" ->
            ("0.0.0.0:" + exchange.getLocalAddress.getPort)))
        case ("GET", "/api/v1/sessions/session-body-timeout/operations") =>
          respondJson(exchange, 200, Seq.empty[Any])
        case ("POST", "/api/v1/sessions/session-body-timeout/operations/statement") =>
          readBody(exchange)
          respondJson(exchange, 200, Map("identifier" -> "operation-body-timeout"))
        case ("GET", "/api/v1/operations/operation-body-timeout/event") =>
          val payload = JsonUtils.mapper.writeValueAsBytes(Map("state" -> "RUNNING_STATE"))
          exchange.getResponseHeaders.add("Content-Type", "application/json")
          try {
            exchange.sendResponseHeaders(200, payload.length)
            Thread.sleep(1500L)
            exchange.getResponseBody.write(payload)
          } catch {
            case _: IOException => ()
            case interrupted: InterruptedException => Thread.currentThread().interrupt()
          } finally {
            exchange.close()
          }
        case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
      }
    } { baseUri =>
      val client = new KyuubiSqlSessionClient(KyuubiConfig(baseUri, requestTimeoutSeconds = 5))
      val session = Await.result(client.openSession(), 5.seconds)
      val pending = Await.result(client.executeSql(session, "SELECT 1", 1), 4.seconds)

      assert(pending.isInstanceOf[KyuubiSqlPending])
      assert(pending.handle.operationId == "operation-body-timeout")
      assert(!requests.asScala.exists(_.startsWith("PUT ")))
      assert(!requests.asScala.exists(_.startsWith("DELETE ")))
    }
  }

  test("zero-row SELECT keeps its schema and the next same-session SQL follows terminal completion") {
    val requests = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val submitCount = new AtomicInteger()
    val firstSql = "SELECT 1 AS value WHERE 1 = 0"
    val secondSql = "CREATE TEMPORARY VIEW uq_sequential AS SELECT 1 AS value"

    withServer { exchange =>
      val path = exchange.getRequestURI.getPath
      val method = exchange.getRequestMethod
      if (method == "POST" && path == "/api/v1/sessions/sequential/operations/statement") {
        val sql = JsonUtils.mapper.readTree(readBody(exchange)).get("statement").asText()
        requests.add("POST SQL " + sql)
        val operationId = if (sql == firstSql) "operation-empty" else "operation-ddl"
        submitCount.incrementAndGet()
        respondJson(exchange, 200, Map("identifier" -> operationId))
      } else {
        requests.add(method + " " + exchange.getRequestURI)
        (method, path) match {
        case ("POST", "/api/v1/sessions") =>
          readBody(exchange)
          respondJson(exchange, 200, Map(
              "identifier" -> "sequential",
              "kyuubiInstance" -> ("0.0.0.0:" + exchange.getLocalAddress.getPort)))
          case ("GET", "/api/v1/sessions/sequential/operations") =>
            val prior = if (submitCount.get() == 0) Seq.empty[Any] else Seq(Map(
              "identifier" -> "operation-empty",
              "statement" -> firstSql,
              "state" -> "FINISHED_STATE"))
            respondJson(exchange, 200, prior)
          case ("GET", "/api/v1/operations/operation-empty/event") =>
            respondJson(exchange, 200, Map("statementId" -> "operation-empty", "state" -> "FINISHED_STATE"))
          case ("GET", "/api/v1/operations/operation-ddl/event") =>
            respondJson(exchange, 200, Map("statementId" -> "operation-ddl", "state" -> "FINISHED_STATE"))
          case ("GET", "/api/v1/operations/operation-empty/resultsetmetadata") =>
            respondJson(exchange, 200, Map("columns" -> Seq(
              Map("columnName" -> "value", "dataType" -> "INT", "columnIndex" -> 0))))
          case ("GET", "/api/v1/operations/operation-ddl/resultsetmetadata") =>
            respondJson(exchange, 200, Map("columns" -> Seq.empty[Any]))
          case ("GET", "/api/v1/operations/operation-empty/rowset") |
              ("GET", "/api/v1/operations/operation-ddl/rowset") =>
            respondJson(exchange, 200, Map("rowCount" -> 0, "rows" -> Seq.empty[Any]))
          case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
        }
      }
    } { baseUri =>
      val client = new KyuubiSqlSessionClient(KyuubiConfig(baseUri))
      val session = Await.result(client.openSession(), 5.seconds)
      val emptySelect = Await.result(client.executeSql(session, firstSql, 3), 5.seconds)
      assert(emptySelect.isInstanceOf[KyuubiSqlCompleted])
      assert(emptySelect.asInstanceOf[KyuubiSqlCompleted].result.columns.map(_.name) == Seq("value"))
      assert(emptySelect.asInstanceOf[KyuubiSqlCompleted].result.rows.isEmpty)

      val ddl = Await.result(client.executeSql(session, secondSql, 3), 5.seconds)
      assert(ddl.isInstanceOf[KyuubiSqlCompleted])
      val observed = requests.asScala.toSeq
      val firstTerminal = observed.indexOf("GET /api/v1/operations/operation-empty/event")
      val secondSubmit = observed.indexOf("POST SQL " + secondSql)
      assert(firstTerminal >= 0 && secondSubmit > firstTerminal)
    }
  }

  test("metadata HTTP 404 after SQL acceptance preserves the operation handle") {
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/v1/sessions" =>
          respondJson(exchange, 200, Map("identifier" -> "session-metadata-error", "kyuubiInstance" ->
            ("0.0.0.0:" + exchange.getLocalAddress.getPort)))
        case "/api/v1/sessions/session-metadata-error/operations" =>
          respondJson(exchange, 200, Seq.empty[Any])
        case "/api/v1/sessions/session-metadata-error/operations/statement" =>
          readBody(exchange)
          respondJson(exchange, 200, Map("identifier" -> "operation-metadata-error"))
        case "/api/v1/operations/operation-metadata-error/event" =>
          respondJson(exchange, 200, Map(
            "statementId" -> "operation-metadata-error",
            "state" -> "FINISHED_STATE"))
        case "/api/v1/operations/operation-metadata-error/resultsetmetadata" =>
          respondJson(exchange, 404, Map("message" -> "metadata conversion failed"))
        case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
      }
    } { baseUri =>
      val client = new KyuubiSqlSessionClient(KyuubiConfig(baseUri))
      val session = Await.result(client.openSession(), 5.seconds)
      val failure = intercept[KyuubiSqlOperationRequestException] {
        Await.result(client.executeSql(session, "SELECT unsupported_type", 3), 5.seconds)
      }
      assert(failure.operationHandle.operationId == "operation-metadata-error")
      assert(failure.getCause.isInstanceOf[KyuubiHttpException])
    }
  }

  test("Kyuubi terminal timeout is returned as failed status with its operation handle") {
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/v1/sessions" =>
          respondJson(exchange, 200, Map("identifier" -> "session-3", "kyuubiInstance" ->
            ("0.0.0.0:" + exchange.getLocalAddress.getPort)))
        case "/api/v1/sessions/session-3/operations" => respondJson(exchange, 200, Seq.empty[Any])
        case "/api/v1/sessions/session-3/operations/statement" =>
          readBody(exchange)
          respondJson(exchange, 200, Map("identifier" -> "operation-3"))
        case "/api/v1/operations/operation-3/event" =>
          respondJson(exchange, 200, Map(
            "statementId" -> "operation-3",
            "statement" -> "SELECT 1",
            "state" -> "TIMEDOUT_STATE",
            "exception" -> Map("message" -> "server queryTimeout elapsed")))
        case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
      }
    } { baseUri =>
      val client = new KyuubiSqlSessionClient(KyuubiConfig(baseUri))
      val session = Await.result(client.openSession(), 5.seconds)
      val failed = Await.result(client.executeSql(session, "SELECT 1", 3), 5.seconds)
      assert(failed.isInstanceOf[KyuubiSqlFailed])
      assert(failed.handle.operationId == "operation-3")
      assert(failed.status.state == "TIMEDOUT_STATE")
      assert(failed.status.diagnostic.contains("server queryTimeout elapsed"))
    }
  }

  test("lost SQL POST response is reconciled against session operations without resubmission") {
    val submitCount = new AtomicInteger()
    val status = new AtomicReference[String]("FINISHED_STATE")

    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/v1/sessions" =>
          respondJson(exchange, 200, Map("identifier" -> "session-4", "kyuubiInstance" ->
            ("0.0.0.0:" + exchange.getLocalAddress.getPort)))
        case "/api/v1/sessions/session-4/operations" =>
          val operations = if (submitCount.get() == 0) Seq.empty[Any] else Seq(Map(
            "identifier" -> "operation-4",
            "statement" -> "CREATE TABLE t (id INT)",
            "state" -> "FINISHED_STATE"))
          respondJson(exchange, 200, operations)
        case "/api/v1/sessions/session-4/operations/statement" =>
          readBody(exchange)
          submitCount.incrementAndGet()
          exchange.close()
        case "/api/v1/operations/operation-4/event" =>
          respondJson(exchange, 200, Map("statementId" -> "operation-4", "state" -> status.get()))
        case "/api/v1/operations/operation-4/resultsetmetadata" =>
          respondJson(exchange, 200, Map("columns" -> Seq.empty[Any]))
        case "/api/v1/operations/operation-4/rowset" =>
          respondJson(exchange, 200, Map("rowCount" -> 0, "rows" -> Seq.empty[Any]))
        case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
      }
    } { baseUri =>
      val client = new KyuubiSqlSessionClient(KyuubiConfig(baseUri, requestTimeoutSeconds = 2))
      val session = Await.result(client.openSession(), 5.seconds)
      val result = Await.result(client.executeSql(session, "CREATE TABLE t (id INT)", 3), 5.seconds)
      assert(result.isInstanceOf[KyuubiSqlCompleted])
      assert(result.handle.operationId == "operation-4")
      assert(submitCount.get() == 1)
    }
  }

  test("Java facade exposes a synchronous SQL result") {
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/v1/sessions" =>
          respondJson(exchange, 200, Map("identifier" -> "session-java", "kyuubiInstance" ->
            ("0.0.0.0:" + exchange.getLocalAddress.getPort)))
        case "/api/v1/sessions/session-java/operations" => respondJson(exchange, 200, Seq.empty[Any])
        case "/api/v1/sessions/session-java/operations/statement" =>
          readBody(exchange)
          respondJson(exchange, 200, Map("identifier" -> "operation-java"))
        case "/api/v1/operations/operation-java/event" =>
          respondJson(exchange, 200, Map("statementId" -> "operation-java", "state" -> "FINISHED_STATE"))
        case "/api/v1/operations/operation-java/resultsetmetadata" =>
          respondJson(exchange, 200, Map("columns" -> Seq(
            Map("columnName" -> "value", "dataType" -> "INT", "columnIndex" -> 0),
            Map("columnName" -> "decimal", "dataType" -> "DECIMAL", "columnIndex" -> 1))))
        case "/api/v1/operations/operation-java/rowset" =>
          if (exchange.getRequestURI.getQuery.contains("FETCH_FIRST"))
            respondJson(exchange, 200, Map("rows" -> Seq(Map("fields" ->
              Seq(
                Map("dataType" -> "INT", "value" -> 5),
                Map("dataType" -> "DECIMAL", "value" -> 1.5))))))
          else respondJson(exchange, 200, Map("rows" -> Seq.empty[Any]))
        case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
      }
    } { baseUri =>
      val client = new KyuubiSqlSessionClientJava(baseUri)
      val session = client.openSession()
      val result = client.executeSql(session, "SELECT 5")
      assert(result.getKind == "COMPLETED")
      assert(result.getHandle.getOperationId == "operation-java")
      assert(result.getRows.get(0).get(0) == 5L)
      assert(result.getRows.get(0).get(1) == new java.math.BigDecimal("1.5"))
      val returnedSession = result.getHandle.getSession
      val restoredHandle = new KyuubiSqlOperationHandleJava(
        returnedSession.getSessionId,
        returnedSession.getKyuubiInstance,
        result.getHandle.getOperationId)
      assert(client.getOperationStatus(restoredHandle).getState == "FINISHED_STATE")
    }
  }

  test("session operations and later requests route to the session Kyuubi instance") {
    val routedHost = new AtomicReference[String]("")

    withServer { exchange =>
      routedHost.set(exchange.getRequestHeaders.getFirst("Host"))
      exchange.getRequestURI.getPath match {
        case "/gateway/api/v1/sessions/session-routed/operations" => respondJson(exchange, 200, Seq.empty[Any])
        case "/gateway/api/v1/sessions/session-routed/operations/statement" =>
          readBody(exchange)
          respondJson(exchange, 200, Map("identifier" -> "operation-routed"))
        case "/gateway/api/v1/operations/operation-routed/event" =>
          respondJson(exchange, 200, Map("state" -> "ERROR_STATE", "exception" -> "expected"))
        case _ => respondJson(exchange, 404, Map("error" -> "unexpected endpoint"))
      }
    } { routedUri =>
      withServer { exchange =>
        val parsed = java.net.URI.create(routedUri)
        exchange.getRequestURI.getPath match {
          case "/gateway/api/v1/sessions" =>
            respondJson(exchange, 200, Map("identifier" -> "session-routed",
              "kyuubiInstance" -> parsed.getRawAuthority))
          case _ => respondJson(exchange, 404, Map("error" -> "unexpected initial endpoint"))
        }
      } { initialUri =>
        val client = new KyuubiSqlSessionClient(KyuubiConfig(initialUri + "/gateway"))
        val session = Await.result(client.openSession(), 5.seconds)
        val result = Await.result(client.executeSql(session, "SELECT 1", 3), 5.seconds)
        assert(result.isInstanceOf[KyuubiSqlFailed])
        assert(routedHost.get() == java.net.URI.create(routedUri).getRawAuthority)
      }
    }
  }

  private def withServer(handler: HttpExchange => Unit)(test: String => Unit): Unit = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = handler(exchange)
    })
    server.start()
    try test("http://127.0.0.1:" + server.getAddress.getPort)
    finally server.stop(0)
  }

  private def readBody(exchange: HttpExchange): String =
    new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)

  private def respondJson(exchange: HttpExchange, status: Int, value: Any): Unit = {
    val payload = JsonUtils.mapper.writeValueAsBytes(value)
    exchange.getResponseHeaders.add("Content-Type", "application/json")
    try {
      exchange.sendResponseHeaders(status, payload.length)
      val output = exchange.getResponseBody
      try output.write(payload)
      finally output.close()
    } catch {
      case _: IOException => exchange.close()
    }
  }
}
