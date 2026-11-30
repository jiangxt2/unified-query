package com.portofino.unifiedquery.service

import com.portofino.unifiedquery.config.ClickHouseConfig
import com.portofino.unifiedquery.connector.{
  CatalogPrivilegeClient,
  CatalogTableInfo,
  ClickHouseMetadataClient,
  ConnectionPools
}
import com.portofino.unifiedquery.utils.JsonUtils
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.scalatest.funsuite.AnyFunSuite

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import scala.collection.mutable.ArrayBuffer
import scala.util.{Success, Try}

class PrivilegeCatalogIdentitySuite extends AnyFunSuite {
  private val tables = Seq(
    CatalogTableInfo("analytics", "events"),
    CatalogTableInfo("other", "ignored"))

  private class RecordingPrivilegeClient(result: Seq[CatalogTableInfo] = tables)
    extends CatalogPrivilegeClient("http://127.0.0.1:1") {
    var calls = 0

    override def fetchTablePrivileges(): Try[Seq[CatalogTableInfo]] = {
      calls += 1
      Success(result)
    }
  }

  private def withMetadataClient(assertion: ClickHouseMetadataClient => Unit): Unit = {
    val pools = new ConnectionPools()
    val client = new ClickHouseMetadataClient(
      ClickHouseConfig("127.0.0.1", "8123", "default", ""),
      Some(pools)) {
      override def listTableComments(database: String): Map[String, String] =
        Map("events" -> "Event table")

      override def fetchColumnDetails(schema: String, table: String): String =
        s"""{"schema":"$schema","table":"$table","columns":[{"name":"id"}]}"""
    }
    try assertion(client)
    finally {
      client.close()
      pools.closeAllPools()
    }
  }

  private def withHttpResponse(
    response: String
  )(assertion: (CatalogPrivilegeClient, ArrayBuffer[Option[String]]) => Unit): Unit = {
    val queries = ArrayBuffer.empty[Option[String]]
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/privileges",
      (exchange: HttpExchange) => {
        queries.synchronized(queries += Option(exchange.getRequestURI.getRawQuery))
        val payload = response.getBytes(StandardCharsets.UTF_8)
        exchange.getResponseHeaders.set("Content-Type", "application/json")
        exchange.sendResponseHeaders(200, payload.length)
        try exchange.getResponseBody.write(payload)
        finally exchange.close()
      })
    server.start()
    try assertion(
      new CatalogPrivilegeClient(
        s"http://127.0.0.1:${server.getAddress.getPort}/privileges"),
      queries)
    finally server.stop(0)
  }

  test("privilege client resolves the current identity without query parameters") {
    withHttpResponse("""{"code":200,"data":{"tables":[]}}""") { (client, queries) =>
      assert(client.fetchTablePrivileges().isSuccess)
      assert(queries == Seq(None))
    }
  }

  test("privilege client maps tables and keeps neutral empty-data errors") {
    withHttpResponse(
      """{"code":200,"data":{"tables":[{"db_name":"analytics","table_name_en":"events"}]}}""") {
      (client, _) =>
        assert(client.fetchTablePrivileges().get == Seq(CatalogTableInfo("analytics", "events")))
    }
    withHttpResponse("""{"code":200,"data":null}""") { (client, _) =>
      assert(client.fetchTablePrivileges().failed.get.getMessage == "Empty data in response")
    }
  }

  test("service reuses one current-identity cache entry and clearCache reloads it") {
    withMetadataClient { metadataClient =>
      val privilegeClient = new RecordingPrivilegeClient()
      val service = new PrivilegeCatalogService(privilegeClient, metadataClient)

      assert(JsonUtils.mapper.readTree(service.privilegeFetchSchemas())
        .path("schemas").size() == 2)
      service.privilegeFetchSchemas()
      assert(privilegeClient.calls == 1)
      service.clearCache()
      service.privilegeFetchSchemas()
      assert(privilegeClient.calls == 2)
    }
  }

  test("service filters tables and preserves the column response shape") {
    withMetadataClient { metadataClient =>
      val service = new PrivilegeCatalogService(
        new RecordingPrivilegeClient(), metadataClient)
      val response = JsonUtils.mapper.readTree(service.privilegeFetchTables("analytics"))
      assert(response.path("tables").size() == 1)
      assert(response.path("tables").get(0).path("table_name").asText() == "Event table")
      assert(response.path("tables").get(0).path("table_name_en").asText() == "events")
      assert(service.privilegeFetchColumns("analytics", "events") ==
        """{"schema":"analytics","table":"events","columns":[{"name":"id"}]}""")
    }
  }

  test("service rejects a table outside the current identity privilege set") {
    withMetadataClient { metadataClient =>
      val privilegeClient = new RecordingPrivilegeClient(Seq.empty)
      val service = new PrivilegeCatalogService(privilegeClient, metadataClient)
      val response = JsonUtils.mapper.readTree(
        service.privilegeFetchColumns("analytics", "events"))

      assert(privilegeClient.calls == 1)
      assert(response.path("error").asText() ==
        "Permission denied: no access to analytics.events")
    }
  }
}
