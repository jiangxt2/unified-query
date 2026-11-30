package com.portofino.unifiedquery.service

import com.portofino.unifiedquery.connector.{CatalogPrivilegeClient, CatalogTableInfo, ClickHouseMetadataClient}
import com.portofino.unifiedquery.utils.JsonUtils
import org.slf4j.LoggerFactory

import scala.collection.immutable.ListMap
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

class PrivilegeCatalogService(
  privilegeClient: CatalogPrivilegeClient,
  metadataClient: ClickHouseMetadataClient,
  cacheTtlMs: Long = 10 * 60 * 1000
) {
  private val logger = LoggerFactory.getLogger(getClass)

  def close(): Unit = metadataClient.close()

  @volatile private var privilegesCache = Option.empty[(Seq[CatalogTableInfo], Long)]

  private def getPrivileges(): Try[Seq[CatalogTableInfo]] = synchronized {
    val now = System.currentTimeMillis()
    privilegesCache match {
      case Some((tables, expireAt)) if expireAt > now =>
        logger.debug("Privilege cache hit")
        Success(tables)
      case _ =>
        logger.info("Privilege cache miss/expired, fetching from remote")
        privilegeClient.fetchTablePrivileges() match {
          case success @ Success(tables) =>
            privilegesCache = Some(tables -> (now + cacheTtlMs))
            success
          case failure @ Failure(_) =>
            privilegesCache = None
            failure
        }
    }
  }

  def privilegeFetchSchemas(): String = {
    logger.info("Listing databases")

    getPrivileges() match {
      case Failure(e) =>
        buildResponse("schemas" -> Seq.empty[String])(Seq(e.getMessage))
      case Success(tables) =>
        val schemas = tables.map(_.dbName).distinct.sorted
        buildResponse("schemas" -> schemas)(Seq.empty)
    }
  }

  def privilegeFetchTables(dbName: String): String = {
    logger.info(s"Listing tables for db: $dbName")

    getPrivileges() match {
      case Failure(e) =>
        buildResponse("schema" -> dbName, "tables" -> Seq.empty[Any])(Seq(e.getMessage))
      case Success(tables) =>
        val tableComments = try { metadataClient.listTableComments(dbName) } catch { case _: Exception => Map.empty[String, String] }
        val filtered = tables.filter(_.dbName == dbName).map(t =>
          ListMap(
            "table_name" -> tableComments.getOrElse(t.tableNameEn, ""),
            "table_name_en" -> t.tableNameEn
          )
        )
        buildResponse("schema" -> dbName, "tables" -> filtered)(Seq.empty)
    }
  }

  def privilegeFetchColumns(dbName: String, tableName: String): String = {
    logger.info(s"Describing table: $dbName.$tableName")

    getPrivileges() match {
      case Failure(e) =>
        buildResponse(
          "schema" -> dbName, "table" -> tableName,
          "columns" -> Seq.empty[Any]
        )(Seq(e.getMessage))
      case Success(tables) =>
        if (!tables.exists(t => t.dbName == dbName && t.tableNameEn == tableName)) {
          val error = s"Permission denied: no access to $dbName.$tableName"
          buildResponse(
            "schema" -> dbName, "table" -> tableName,
            "columns" -> Seq.empty[Any]
          )(Seq(error))
        } else {
          try {
            metadataClient.fetchColumnDetails(dbName, tableName)
          } catch {
            case NonFatal(e) =>
              buildResponse(
                "schema" -> dbName,
                "table" -> tableName, "columns" -> Seq.empty[Any]
              )(Seq(e.getMessage))
          }
        }
    }
  }

  def clearCache(): Unit = synchronized {
    privilegesCache = None
    logger.info("Privilege cache cleared")
  }

  private def buildResponse(data: (String, Any)*)(errors: Seq[String]): String = {
    val validErrors = errors.filter(e => e != null && e.nonEmpty)
    val errorPart = if (validErrors.nonEmpty) Seq("error" -> validErrors.mkString("; ")) else Seq.empty
    JsonUtils.toJson(ListMap(data: _*) ++ errorPart)
  }
}
