package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.config.GravitinoConfig
import com.portofino.unifiedquery.connector.GravitinoClient
import com.portofino.unifiedquery.utils.JsonUtils
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.scalatest.funsuite.AnyFunSuite

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters._

class GravitinoMetadataProviderSuite extends AnyFunSuite {

  private val sharedFixtures = Paths.get("testdata", "gravitino", "hive-table")
  private lazy val fixtureManifest = JsonUtils.mapper.readTree(fixture("manifest.json"))

  private def fixture(name: String): String =
    Files.readString(sharedFixtures.resolve(name), StandardCharsets.UTF_8)

  private def respond(exchange: HttpExchange, body: String): Unit = {
    val payload = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.set("Content-Type", "application/json")
    exchange.sendResponseHeaders(200, payload.length)
    try exchange.getResponseBody.write(payload)
    finally exchange.close()
  }

  private def withServer(handler: HttpExchange => Unit)(assertion: Int => Unit): Unit = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = handler(exchange)
    })
    server.start()
    try assertion(server.getAddress.getPort)
    finally server.stop(0)
  }

  test("system schema filtering loads catalog only for explicit false") {
    val catalogRequests = new AtomicInteger()
    val schemaRequests = new AtomicInteger()
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/metalakes/lake/catalogs/catalog" =>
          catalogRequests.incrementAndGet()
          respond(exchange,
            """{"catalog":{"name":"catalog","type":"RELATIONAL","provider":"jdbc-clickhouse"}}""")
        case "/api/metalakes/lake/catalogs/catalog/schemas" =>
          schemaRequests.incrementAndGet()
          respond(exchange,
            """{"identifiers":[{"name":"default"},{"name":"system"},{"name":"_temporary_and_external_tables"}]}""")
        case _ =>
          exchange.sendResponseHeaders(404, -1)
          exchange.close()
      }
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      assert(provider.listSchemas("catalog").map(_.name) ==
        Seq("_temporary_and_external_tables", "default", "system"))
      assert(catalogRequests.get() == 0)
      assert(schemaRequests.get() == 1)

      assert(provider.listSchemas("catalog", includeSystemSchemas = false).map(_.name) ==
        Seq("default"))
      assert(catalogRequests.get() == 1)
      assert(schemaRequests.get() == 2)
    }
  }

  test("system schema filtering rejects a non-relational catalog") {
    withServer { exchange =>
      respond(exchange,
        """{"catalog":{"name":"catalog","type":"FILESET","provider":"hive"}}""")
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))
      val error = intercept[MetadataProviderException](
        provider.listSchemas("catalog", includeSystemSchemas = false))
      assert(error.errorClass == MetadataMappingError)
    }
  }

  test("lakehouse providers pass through namespaces and preserve unknown privileges") {
    Seq("lakehouse-generic", "lakehouse-iceberg").foreach { catalogProvider =>
      withServer { exchange =>
        exchange.getRequestURI.getPath match {
          case "/api/metalakes/lake/catalogs/catalog" =>
            respond(exchange,
              s"""{"catalog":{"name":"catalog","type":"RELATIONAL","provider":"$catalogProvider"}}""")
          case "/api/metalakes/lake/catalogs/catalog/schemas" =>
            respond(exchange, """{"identifiers":[{"name":"sales"},{"name":"analytics"}]}""")
          case _ =>
            exchange.sendResponseHeaders(404, -1)
            exchange.close()
        }
      } { port =>
        val provider = new GravitinoMetadataProvider(new GravitinoClient(
          GravitinoConfig("127.0.0.1", port.toString, "lake")))

        assert(provider.listSchemas("catalog", includeSystemSchemas = false).map(_.name) ==
          Seq("analytics", "sales"))
        val privileges = provider.listDatabasePrivileges("catalog")
        assert(privileges.map(_.name) == Seq("analytics", "sales"))
        assert(privileges.forall(privilege =>
          privilege.canSelect.isEmpty && privilege.canInsert.isEmpty && privilege.canUpdate.isEmpty &&
            privilege.canDelete.isEmpty && privilege.canCreateTable.isEmpty &&
            privilege.canCreateDistributedTable.isEmpty))
      }
    }
  }

  test("catalog names use one GET and catalog details are loaded on demand") {
    val requests = new ConcurrentLinkedQueue[String]()
    withServer { exchange =>
      requests.add(s"${exchange.getRequestMethod} ${exchange.getRequestURI}")
      exchange.getRequestURI.getPath match {
        case "/api/metalakes/lake/catalogs" =>
          respond(exchange, """{"code":0,"identifiers":[{"name":"target"},{"name":"broken"}]}""")
        case "/api/metalakes/lake/catalogs/target" =>
          respond(exchange, """{"catalog":{"name":"target","type":"RELATIONAL","provider":"jdbc-mysql"}}""")
        case _ =>
          exchange.sendResponseHeaders(503, -1)
          exchange.close()
      }
    } { port =>
      val client = new GravitinoClient(GravitinoConfig("127.0.0.1", port.toString, "lake"))
      assert(client.listCatalogNames() == Seq("broken", "target"))
      assert(requests.asScala.toList == List("GET /api/metalakes/lake/catalogs"))

      val selected = client.loadCatalogTyped("target")
      assert(selected.catalogType == "RELATIONAL")
      assert(selected.provider == "jdbc-mysql")
      assert(requests.asScala.toList == List(
        "GET /api/metalakes/lake/catalogs",
        "GET /api/metalakes/lake/catalogs/target"))
      assert(intercept[MetadataProviderException](client.loadCatalogTyped("broken"))
        .errorClass == MetadataUnavailableError)
    }
  }

  test("catalog names preserve authentication, permission, and mapping errors") {
    val cases = Seq(
      (401, "", MetadataAuthenticationError),
      (403, "", MetadataPermissionError),
      (200, """{"identifiers":[{"name":""}]}""", MetadataMappingError))
    cases.foreach { case (status, body, expected) =>
      withServer { exchange =>
        if (status == 200) respond(exchange, body)
        else {
          exchange.sendResponseHeaders(status, -1)
          exchange.close()
        }
      } { port =>
        val client = new GravitinoClient(GravitinoConfig("127.0.0.1", port.toString, "lake"))
        assert(intercept[MetadataProviderException](client.listCatalogNames()).errorClass == expected)
      }
    }
  }

  test("catalog list completes identity when identifiers contain only names") {
    val detailRequests = new AtomicInteger()
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/metalakes/lake/catalogs" =>
          respond(exchange, """{"identifiers":[{"name":"mysql"}]}""")
        case "/api/metalakes/lake/catalogs/mysql" =>
          detailRequests.incrementAndGet()
          respond(exchange,
            """{"catalog":{"name":"mysql","type":"RELATIONAL","provider":"jdbc-mysql"}}""")
        case _ =>
          exchange.sendResponseHeaders(404, -1)
          exchange.close()
      }
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      assert(provider.listCatalogs() == Seq(CatalogMetadata("mysql", "RELATIONAL", "jdbc-mysql")))
      assert(detailRequests.get() == 1)
    }
  }

  test("bound catalog lookup does not load unrelated catalog details") {
    val unrelatedDetailRequests = new AtomicInteger()
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/metalakes/lake/catalogs" =>
          respond(exchange, """{"identifiers":[{"name":"target"},{"name":"unrelated"}]}""")
        case "/api/metalakes/lake/catalogs/target" =>
          respond(exchange,
            """{"catalog":{"name":"target","type":"RELATIONAL","provider":"jdbc-mysql"}}""")
        case "/api/metalakes/lake/catalogs/unrelated" =>
          unrelatedDetailRequests.incrementAndGet()
          exchange.sendResponseHeaders(500, -1)
          exchange.close()
        case _ =>
          exchange.sendResponseHeaders(404, -1)
          exchange.close()
      }
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      assert(provider.listBoundCatalog("target") ==
        Seq(CatalogMetadata("target", "RELATIONAL", "jdbc-mysql")))
      assert(unrelatedDetailRequests.get() == 0)
    }
  }

  test("loadTable preserves the Gravitino table comment") {
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/metalakes/lake/catalogs/catalog/schemas/schema/tables/events" =>
          respond(exchange,
            """{"table":{"name":"events","comment":"event table","properties":{"format":"lance","format-version":"1","location":"s3://bucket/events","safe":"value","s3-secret-access-key":"do-not-return"},"columns":[{"name":"id","type":"integer","nullable":false}]}}""")
        case _ =>
          exchange.sendResponseHeaders(404, -1)
          exchange.close()
      }
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val table = provider.loadTable("catalog", "schema", "events")
      assert(table.comment == "event table")
      assert(table.columns.map(_.name) == Seq("id"))
      assert(table.storageFormat.contains("lance"))
      assert(table.location.contains("s3://bucket/events"))
      assert(table.properties("format-version") == "1")
      assert(table.properties("safe") == "value")
      assert(!table.properties.contains("s3-secret-access-key"))
      assert(table.partitionKeys.isEmpty)
      assert(table.columns.forall(!_.isPartitionKey))
    }
  }

  test("legacy listColumnsTyped ignores malformed optional partitioning") {
    withServer { exchange =>
      respond(exchange,
        """{"table":{"name":"events","columns":[
          |{"name":"event_time","type":"timestamp(6)","nullable":false}],
          |"partitioning":[{"strategy":"day","fieldName":"event_time"}]}}""".stripMargin)
    } { port =>
      val client = new GravitinoClient(GravitinoConfig("127.0.0.1", port.toString, "lake"))
      assert(client.listColumnsTyped("catalog", "schema", "events").map(_.name) == Seq("event_time"))
    }
  }

  test("loadTable accepts a root detail and rejects a non-zero API code") {
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/metalakes/lake/catalogs/catalog/schemas/schema/tables/root" =>
          respond(exchange, """{"name":"root","comment":"root table","columns":[]}""")
        case "/api/metalakes/lake/catalogs/catalog/schemas/schema/tables/error" =>
          respond(exchange, """{"code":1002,"table":{"name":"error","columns":[]}}""")
        case "/api/metalakes/lake/catalogs/catalog/schemas/schema/tables/null-code" =>
          respond(exchange, """{"code":null,"name":"null-code","columns":[]}""")
        case "/api/metalakes/lake/catalogs/catalog/schemas/schema/tables/null-table" =>
          respond(exchange, """{"table":null,"name":"null-table","columns":[]}""")
        case _ =>
          exchange.sendResponseHeaders(404, -1)
          exchange.close()
      }
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      assert(provider.loadTable("catalog", "schema", "root").comment == "root table")
      val error = intercept[MetadataProviderException] {
        provider.loadTable("catalog", "schema", "error")
      }
      assert(error.errorClass == MetadataMappingError)
      Seq("null-code", "null-table").foreach { table =>
        val malformed = intercept[MetadataProviderException] {
          provider.loadTable("catalog", "schema", table)
        }
        assert(malformed.errorClass == MetadataMappingError)
      }
    }
  }

  test("loadTable accepts external Gravitino column types") {
    withServer { exchange =>
      respond(exchange,
        """{"table":{"name":"events","comment":"","columns":[{"name":"value","type":{"type":"external","catalogString":"LowCardinality(String)"},"nullable":true}]}}""")
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val table = provider.loadTable("catalog", "schema", "events")
      assert(table.columns.map(_.dataType) == Seq("LowCardinality(String)"))
    }
  }

  test("Gravitino provider parses shared complex types") {
    val definition = fixtureManifest.get("cases").get("complex")
    val body = fixture(definition.get("response").asText())
    val expected = JsonUtils.mapper.readTree(fixture(definition.get("expected").asText()))
    assert(fixtureManifest.get("limits").get("maxResponseBytes").asInt() ==
      GravitinoClient.MaxResponseBytes)
    assert(fixtureManifest.get("limits").get("maxTypeNesting").asInt() ==
      GravitinoClient.MaxTypeNesting)
    val requiredCoverage = fixtureManifest.get("requiredCoverage").elements().asScala
      .map(_.asText()).toSeq
    val coverage = fixtureManifest.get("coverage").fields().asScala
      .map(entry => entry.getKey -> entry.getValue.asText()).toMap
    assert(requiredCoverage.size == 35)
    assert(requiredCoverage.toSet == coverage.keySet)
    assert(coverage.values.forall(_.nonEmpty))
    val expectedColumns = expected.get("columns").elements().asScala.toSeq.map { column =>
      (column.get("name").asText(), column.get("dataType").asText(), column.get("nullable").asBoolean())
    }
    withServer(exchange => respond(exchange, body)) { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val table = provider.loadTable("catalog", "schema", expected.get("table").asText())
      val columns = provider.listColumns("catalog", "schema", expected.get("table").asText())

      assert(table.columns.map(column => (column.name, column.dataType, column.nullable)) == expectedColumns)
      assert(columns == table.columns)
      assert(table.partitionKeys.map(_.name) ==
        expected.get("partitionKeys").elements().asScala.toSeq.map(_.asText()))
    }
  }

  test("legacy fetchColumns renders complex types as strings") {
    val body = fixture(fixtureManifest.get("cases").get("complex").get("response").asText())
    withServer(exchange => respond(exchange, body)) { port =>
      val client = new GravitinoClient(GravitinoConfig("127.0.0.1", port.toString, "lake"))

      val response = JsonUtils.mapper.readTree(client.fetchColumns("catalog", "schema", "events"))
      val dataTypes = response.get("columns").elements().asScala.toSeq.map(_.get("data_type"))

      assert(dataTypes.forall(_.isTextual))
      assert(dataTypes.map(_.asText()).contains("list<string>"))
      assert(dataTypes.map(_.asText()).contains(
        "struct<label:string NULL,score:integer NOT NULL,nested:list<string> NULL>"))
      assert(!response.has("error"))
    }
  }

  test("Gravitino provider returns the specific complex type error") {
    val definition = fixtureManifest.get("cases").get("invalidType")
    withServer(exchange => respond(exchange, fixture(definition.get("response").asText()))) { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val error = intercept[MetadataProviderException] {
        provider.loadTable("catalog", "schema", "events")
      }
      assert(error.errorClass == MetadataMappingError)
      assert(error.getMessage.contains(definition.get("errorContains").asText()))
      assert(error.getMessage.contains(
        "Gravitino column entry 0 field 'type' has unsupported type 'future_type'"))
      assert(!error.getMessage.contains("must-not-appear"))
      assert(error.getCause.isInstanceOf[IllegalArgumentException])
    }
  }

  test("Gravitino table detail preserves the sanitized server error") {
    withServer { exchange =>
      respond(exchange,
        """{"code":1002,"type":"RuntimeException",
          |"message":"backend down password=secret"}""".stripMargin)
    } { port =>
      val client = new GravitinoClient(GravitinoConfig("127.0.0.1", port.toString, "lake"))
      val provider = new GravitinoMetadataProvider(client)

      val error = intercept[MetadataProviderException] {
        provider.loadTable("catalog", "schema", "events")
      }
      val legacy = JsonUtils.mapper.readTree(client.fetchColumns("catalog", "schema", "events"))

      assert(error.errorClass == MetadataMappingError)
      Seq(error.getMessage, legacy.get("error").asText()).foreach { message =>
        assert(message.contains("RuntimeException: backend down"))
        assert(message.contains("Gravitino code 1002"))
        assert(!message.contains("secret"))
      }
    }
  }

  test("Gravitino ListTables preserves the sanitized server error") {
    withServer { exchange =>
      respond(exchange,
        """{"code":1002,"type":"RuntimeException",
          |"message":"backend down password=secret","identifiers":[]}""".stripMargin)
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val error = intercept[MetadataProviderException] {
        provider.listTables("catalog", "schema")
      }

      assert(error.errorClass == MetadataMappingError)
      assert(error.getMessage.contains("RuntimeException: backend down"))
      assert(error.getMessage.contains("Gravitino code 1002"))
      assert(!error.getMessage.contains("secret"))
    }
  }

  test("Gravitino structured types enforce the shared nesting limit") {
    val nested = (0 to 64).foldLeft("\"integer\"") { (value, _) =>
      s"""{"type":"list","containsNull":true,"elementType":$value}"""
    }
    val response = s"""{"table":{"name":"events","columns":[
      |{"name":"payload","type":$nested,"nullable":true}]}}""".stripMargin
    withServer(exchange => respond(exchange, response)) { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val error = intercept[MetadataProviderException] {
        provider.loadTable("catalog", "schema", "events")
      }

      assert(error.errorClass == MetadataMappingError)
      assert(error.getMessage.contains("exceeds maximum nesting depth 64"))
    }
  }

  test("Gravitino responses enforce the shared size limit") {
    val oversized = "x" * (GravitinoClient.MaxResponseBytes + 1)
    withServer(exchange => respond(exchange, oversized)) { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val error = intercept[MetadataProviderException] {
        provider.listTables("catalog", "schema")
      }

      assert(error.errorClass == MetadataMappingError)
      assert(error.getMessage.contains("exceeds 10 MiB limit"))
    }
  }

  test("Gravitino provider normalizes type aliases and nullable compatibility") {
    withServer { exchange =>
      respond(exchange,
        """{"table":{"name":"events","columns":[
          |{"name":"id","dataType":"integer","nullable":"true"},
          |{"name":"name","data_type":"string","nullable":null}]}}""".stripMargin)
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      assert(provider.listColumns("catalog", "schema", "events")
        .map(column => column.dataType -> column.nullable) == Seq(
        "integer" -> true,
        "string" -> false))
    }
  }

  test("loadTable projects Gravitino partition transforms onto source columns") {
    withServer { exchange =>
      respond(exchange,
        """{"table":{"name":"events","comment":"","columns":[
          |{"name":"event_time","type":"timestamp(6)","nullable":false,"comment":"event time"},
          |{"name":"user_id","type":"long","nullable":false},
          |{"name":"payload","type":"string","nullable":true},
          |{"name":"ordinary","type":"integer","nullable":true}],
          |"partitioning":[
          |{"strategy":"bucket","numBuckets":16,"fieldNames":[["user_id"]]},
          |{"strategy":"day","fieldName":["event_time"]},
          |{"strategy":"function","funcName":"custom","funcArgs":[
          |{"type":"function","funcName":"nested","funcArgs":[
          |{"type":"field","fieldName":["payload","region"]},
          |{"type":"literal","dataType":"integer","value":"1"}]}]},
          |{"strategy":"future_transform","fieldName":["ordinary"]},
          |{"strategy":"identity","fieldName":["event_time"]}]}}""".stripMargin)
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val table = provider.loadTable("catalog", "schema", "events")
      assert(table.partitionKeys.map(column => column.name -> column.dataType) == Seq(
        "event_time" -> "timestamp(6)",
        "user_id" -> "long",
        "payload" -> "string"))
      assert(table.columns.map(column => column.name -> column.isPartitionKey) == Seq(
        "event_time" -> true,
        "user_id" -> true,
        "payload" -> true,
        "ordinary" -> false))
      assert(table.partitionKeys.head.comment == "event time")
    }
  }

  test("loadTable rejects malformed or missing partition source columns") {
    Seq(
      """{"table":{"name":"events","columns":[{"name":"id","type":"integer","nullable":false}],
        |"partitioning":[{"strategy":"day","fieldName":"id"}]}}""".stripMargin,
      """{"table":{"name":"events","columns":[{"name":"id","type":"integer","nullable":false}],
        |"partitioning":[{"strategy":"day","fieldName":["missing"]}]}}""".stripMargin
    ).foreach { response =>
      withServer(exchange => respond(exchange, response)) { port =>
        val provider = new GravitinoMetadataProvider(new GravitinoClient(
          GravitinoConfig("127.0.0.1", port.toString, "lake")))
        val error = intercept[MetadataProviderException] {
          provider.loadTable("catalog", "schema", "events")
        }
        assert(error.errorClass == MetadataMappingError)
      }
    }
  }

  test("ListPartitions maps representable details and applies the sorted maximum") {
    withServer { exchange =>
      assert(exchange.getRequestURI.getRawQuery == "details=true")
      respond(exchange,
        """{"partitions":[
          |{"type":"identity","name":"p2","fieldNames":[["region"],["day"]],
          |"values":[{"type":"literal","dataType":"string","value":"us"},
          |{"type":"literal","dataType":"string","value":""}],
          |"location":"/warehouse/p2","properties":{"key":"value"}},
          |{"type":"list","name":"p3","lists":[],"properties":{"kind":"list"}},
          |{"type":"range","name":"p1","upper":{"type":"literal","dataType":"integer","value":"10"},
          |"properties":{"kind":"range"}}]}""".stripMargin)
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val partitions = provider.listPartitions("catalog", "schema", "events", 2)
      assert(partitions.map(_.name) == Seq("p1", "p2"))
      assert(partitions.head.values.isEmpty)
      assert(partitions.head.properties == Map("kind" -> "range"))
      assert(partitions(1).values == Map("region" -> "us", "day" -> ""))
      assert(partitions(1).location.contains("/warehouse/p2"))
      assert(partitions(1).properties == Map("key" -> "value"))
    }
  }

  test("ListPartitions validates the maximum before making a request") {
    val requests = new AtomicInteger()
    withServer { exchange =>
      requests.incrementAndGet()
      respond(exchange, """{"partitions":[]}""")
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))
      val error = intercept[MetadataProviderException] {
        provider.listPartitions("catalog", "schema", "events", 0)
      }
      assert(error.errorClass == MetadataInvalidRequestError)
      assert(requests.get() == 0)
    }
  }

  test("ListPartitions maps Gravitino unsupported partition operations to unavailable") {
    withServer { exchange =>
      exchange.sendResponseHeaders(405, -1)
      exchange.close()
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))
      val error = intercept[MetadataProviderException] {
        provider.listPartitions("catalog", "schema", "events", 10)
      }
      assert(error.errorClass == MetadataUnavailableError)
    }
  }

  test("fetchAllMetadata exposes explicit strict and lenient modes") {
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/metalakes/lake/catalogs" =>
          respond(exchange, """{"identifiers":[{"name":"catalog"}]}""")
        case "/api/metalakes/lake/catalogs/catalog/schemas" =>
          exchange.sendResponseHeaders(503, -1)
          exchange.close()
        case _ =>
          exchange.sendResponseHeaders(404, -1)
          exchange.close()
      }
    } { port =>
      val client = new GravitinoClient(GravitinoConfig("127.0.0.1", port.toString, "lake"))
      val lenient = client.fetchAllMetadataLenient()
      assert(lenient.contains("\"error\""))
      assert(client.fetchAllMetadata() == lenient)
      intercept[IllegalStateException](client.fetchAllMetadataStrict())
    }
  }

  test("loadTable rejects a mismatched Gravitino table name") {
    withServer { exchange =>
      respond(exchange,
        """{"table":{"name":"other","comment":"event table","columns":[]}}""")
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val error = intercept[MetadataProviderException] {
        provider.loadTable("catalog", "schema", "events")
      }
      assert(error.errorClass == MetadataMappingError)
    }
  }

  test("malformed typed metadata fails closed as mapping") {
    withServer { exchange =>
      exchange.getRequestURI.getPath match {
        case "/api/metalakes/lake/catalogs/catalog/schemas" =>
          respond(exchange, """{"identifiers":[{}]}""")
        case "/api/metalakes/lake/catalogs/catalog/schemas/schema/tables/items" =>
          respond(exchange, """{"table":{"columns":[{"name":"id"}]}}""")
        case _ =>
          exchange.sendResponseHeaders(404, -1)
          exchange.close()
      }
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))

      val schemaError = intercept[MetadataProviderException](provider.listSchemas("catalog"))
      assert(schemaError.errorClass == MetadataMappingError)
      val columnError = intercept[MetadataProviderException] {
        provider.loadTable("catalog", "schema", "items")
      }
      assert(columnError.errorClass == MetadataMappingError)
    }
  }

  test("HTTP error responses do not expose response bodies") {
    withServer { exchange =>
      val payload = """{"password":"secret","token":"query-secret"}""".getBytes(StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(500, payload.length)
      try exchange.getResponseBody.write(payload)
      finally exchange.close()
    } { port =>
      val provider = new GravitinoMetadataProvider(new GravitinoClient(
        GravitinoConfig("127.0.0.1", port.toString, "lake")))
      val error = intercept[MetadataProviderException](provider.listSchemas("catalog"))
      assert(error.errorClass == MetadataUnavailableError)
      assert(!error.getMessage.contains("secret"))
      assert(!error.getMessage.contains("query-secret"))
    }
  }
}
