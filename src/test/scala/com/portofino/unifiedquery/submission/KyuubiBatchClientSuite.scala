package com.portofino.unifiedquery.submission

import com.fasterxml.jackson.databind.JsonNode
import com.portofino.unifiedquery.utils.JsonUtils
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.scalatest.funsuite.AnyFunSuite

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}
import scala.jdk.CollectionConverters._
import scala.util.Using

class KyuubiBatchClientSuite extends AnyFunSuite {
  private implicit val ec: ExecutionContext = ExecutionContext.global

  test("submit sends the canonical JSON request and Basic Auth") {
    val contract = readContract()
    val request = requestFromContract(contract)
    val requestBody = new AtomicReference[String]("")
    val authorization = new AtomicReference[String]("")

    withServer { exchange =>
      requestBody.set(new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8))
      authorization.set(exchange.getRequestHeaders.getFirst("Authorization"))
      respond(exchange, 201,
        contract.get("batch").toString)
    } { baseUri =>
      val client = new KyuubiBatchClient(KyuubiConfig(
        baseUri,
        Some("user"),
        Some("password"),
        requestTimeoutSeconds = 5))
      val result = Await.result(client.submit(request), 5.seconds)

      val json = JsonUtils.mapper.readTree(requestBody.get())
      assert(result.id == "batch-1")
      assert(json == contract.get("request"))
      assert(authorization.get().startsWith("Basic "))
    }
  }

  test("status, local log, and cancel use the Kyuubi batch endpoints") {
    val contract = readContract()
    val paths = new AtomicReference[Seq[String]](Seq.empty)

    withServer { exchange =>
      paths.updateAndGet(existing => existing :+ s"${exchange.getRequestMethod} ${exchange.getRequestURI}")
      (exchange.getRequestMethod, exchange.getRequestURI.getPath) match {
        case ("GET", "/api/v1/batches/batch-1") =>
          respond(exchange, 200, contract.get("batch").toString)
        case ("GET", "/api/v1/batches/batch-1/localLog") =>
          respond(exchange, 200, contract.get("log").toString)
        case _ => respond(exchange, 200, contract.get("cancel").toString)
      }
    } { baseUri =>
      val client = new KyuubiBatchClient(KyuubiConfig(baseUri))
      val batch = Await.result(client.getBatch("batch-1"), 5.seconds)
      val log = Await.result(client.getLocalLog("batch-1", from = 2, size = 10), 5.seconds)
      val canceled = Await.result(client.cancel("batch-1"), 5.seconds)

      assert(batch.id == contract.get("batch").get("id").asText())
      assert(log.logRowSet == Seq("line-1", "line-2"))
      assert(log.rowCount == 2)
      assert(canceled.success)
      assert(paths.get().exists(_.startsWith("GET /api/v1/batches/batch-1?")) == false)
      assert(paths.get().exists(_.startsWith("GET /api/v1/batches/batch-1/localLog?from=2&size=10")))
      assert(paths.get().contains("DELETE /api/v1/batches/batch-1"))
    }
  }

  test("non-success status and malformed responses fail without exposing response content") {
    withServer { exchange =>
      respond(exchange, 503, "password=do-not-expose")
    } { baseUri =>
      val client = new KyuubiBatchClient(KyuubiConfig(baseUri))
      val error = intercept[KyuubiHttpException](Await.result(
        client.getBatch("batch-1"), 5.seconds))
      assert(!error.getMessage.contains("do-not-expose"))
    }

    withServer { exchange =>
      respond(exchange, 200, "{}")
    } { baseUri =>
      val client = new KyuubiBatchClient(KyuubiConfig(baseUri))
      intercept[KyuubiProtocolException](Await.result(client.getBatch("batch-1"), 5.seconds))
    }
  }

  test("Java facade delegates to the Scala client") {
    withServer { exchange =>
      respond(exchange, 201, """{"id":"batch-java","state":"PENDING"}""")
    } { baseUri =>
      val conf = new java.util.HashMap[String, String]()
      conf.put("spark.master", "yarn")
      val args = java.util.Arrays.asList("--dry-run")
      val client = new KyuubiBatchClientJava(baseUri)
      val result = client.submit("hdfs:///jobs/example.jar", "example.Main", "java", conf, args)
      assert(result.getId == "batch-java")
    }
  }

  test("configuration rejects unsupported schemes and embedded URI credentials") {
    assertThrows[IllegalArgumentException](KyuubiConfig("ftp://kyuubi.example.internal"))
    assertThrows[IllegalArgumentException](KyuubiConfig("http://user:password@kyuubi.example.internal"))
    assertThrows[IllegalArgumentException](KyuubiConfig("http://kyuubi.example.internal?token=secret"))
  }

  private def withServer(handler: HttpExchange => Unit)(test: String => Unit): Unit = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = handler(exchange)
    })
    server.start()
    try test(s"http://127.0.0.1:${server.getAddress.getPort}")
    finally server.stop(0)
  }

  private def respond(exchange: HttpExchange, status: Int, body: String): Unit = {
    val payload = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.add("Content-Type", "application/json")
    exchange.sendResponseHeaders(status, payload.length)
    val output = exchange.getResponseBody
    try output.write(payload)
    finally output.close()
  }

  private def readContract(): JsonNode = {
    val stream = Option(getClass.getResourceAsStream("/kyuubi/contract.json"))
      .getOrElse(fail("missing shared Kyuubi contract fixture"))
    Using.resource(stream)(JsonUtils.mapper.readTree)
  }

  private def requestFromContract(contract: JsonNode): KyuubiBatchRequest = {
    val request = contract.get("request")
    KyuubiBatchRequest(
      resource = request.get("resource").asText(),
      className = request.get("className").asText(),
      name = request.get("name").asText(),
      conf = request.get("conf").fields().asScala.map(entry =>
        entry.getKey -> entry.getValue.asText()).toMap,
      args = request.get("args").elements().asScala.map(_.asText()).toSeq,
      batchType = request.get("batchType").asText())
  }
}
