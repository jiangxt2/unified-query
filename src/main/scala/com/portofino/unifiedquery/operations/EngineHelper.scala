package com.portofino.unifiedquery.operations

import org.slf4j.LoggerFactory

import java.sql.{PreparedStatement, ResultSet}
import scala.util.control.NonFatal

/**
 * Helper utilities for database operations.
 * Provides common helper methods for resource management and data extraction.
 *
 */
object EngineHelper {

  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * Helper method to safely close resources
   */
  def closeQuietly(resource: AutoCloseable): Unit =
    Option(resource).foreach { r =>
      try {
        r.close()
        logger.trace(s"Successfully closed resource: ${r.getClass.getSimpleName}")
      } catch {
        case NonFatal(e) =>
          logger.warn(s"Failed to close resource: ${r.getClass.getSimpleName}", e)
      }
    }

  /**
   * Helper method to extract row from ResultSet
   */
  def extractRow(rs: ResultSet, columnNames: IndexedSeq[String]): Map[String, Any] =
    columnNames.map(col => col -> rs.getObject(col)).toMap

  /**
   * Helper method to set parameters on PreparedStatement
   */
  def setParameters(pstmt: PreparedStatement, params: Seq[Any]): Unit =
    params.zipWithIndex.foreach { case (param, index) =>
      pstmt.setObject(index + 1, param)
    }
}
