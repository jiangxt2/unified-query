package com.portofino.unifiedquery.connector

import com.fasterxml.jackson.databind.JsonNode
import com.portofino.unifiedquery.config.CatalogPrivilegeConfig
import com.portofino.unifiedquery.utils.JsonUtils

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import org.slf4j.LoggerFactory
import scala.jdk.CollectionConverters._
import scala.util.Try

case class CatalogTableInfo(
  dbName: String,
  tableNameEn: String
)

class CatalogPrivilegeClient(
  serverUrl: String,
  accessToken: String = ""
) {
  private val logger = LoggerFactory.getLogger(getClass)
  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .build()

  def this(config: CatalogPrivilegeConfig) = {
    this(config.url, config.accessToken)
  }

  private def get(path: String): Try[String] = Try {
    val requestBuilder = HttpRequest.newBuilder()
      .uri(URI.create(s"$serverUrl$path"))
      .header("Accept", "application/json")
      .timeout(Duration.ofSeconds(30))
      .GET()

    if (accessToken.nonEmpty) {
      requestBuilder.header("Authorization", s"Bearer $accessToken")
    }

    val request = requestBuilder.build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())
    if (response.statusCode() == 200) {
      response.body()
    } else {
      val body = response.body()
      val conciseError = extractErrorMessage(body)
        .map(msg => s"HTTP ${response.statusCode()}: $msg")
        .getOrElse(s"HTTP ${response.statusCode()}: ${body.take(500)}")
      throw new RuntimeException(conciseError)
    }
  }

  def fetchTablePrivileges(): Try[Seq[CatalogTableInfo]] = {
    get("").map { json =>
      val root = JsonUtils.mapper.readTree(json)
      val code = root.path("code").asInt()

      if (code != 200) {
        val message = root.path("message").asText("unknown error")
        throw new RuntimeException(s"API error: code=$code, message=$message")
      }

      val data = root.path("data")
      if (data.isMissingNode || data.isNull) {
        throw new RuntimeException("Empty data in response")
      }

      val tablesNode = data.path("tables")
      if (tablesNode.isMissingNode || !tablesNode.isArray) {
        Seq.empty[CatalogTableInfo]
      } else {
        tablesNode.elements().asScala.map { table =>
          CatalogTableInfo(
            dbName = safeText(table, "db_name"),
            tableNameEn = safeText(table, "table_name_en")
          )
        }.toSeq
      }
    }
  }

  /**
   * 从错误响应 JSON 中提取简短 message，丢弃堆栈等冗余信息。
   */
  private def extractErrorMessage(body: String): Option[String] = {
    Try(JsonUtils.mapper.readTree(body)).toOption.flatMap { root =>
      if (root.has("message")) {
        val msg = root.get("message").asText("")
        if (msg.nonEmpty) Some(msg) else None
      } else {
        None
      }
    }
  }

  private def safeText(node: JsonNode, field: String): String =
    if (node == null || !node.has(field)) "" else node.get(field).asText("")
}
