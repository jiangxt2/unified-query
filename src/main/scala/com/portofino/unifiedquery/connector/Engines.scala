package com.portofino.unifiedquery.connector

import org.slf4j.LoggerFactory

import java.util.Locale

/**
 * Engine type definitions for different OLAP databases.
 *
 */
sealed trait Engine {
  def name: String
}

case object ClickHouseEngine extends Engine {
  val name: String = "clickhouse"
}

case object DorisEngine extends Engine {
  val name: String = "doris"
}

case object MySQLEngine extends Engine {
  val name: String = "mysql"
}

case object PostgreSQLEngine extends Engine {
  val name: String = "postgresql"
}

case object HiveEngine extends Engine {
  val name: String = "hive"
}

case class GenericEngine(name: String) extends Engine

object Engines {
  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * Parse engine type from string.
   *
   * @param engine Engine name (case-insensitive)
   * @return Engine instance
   * @throws IllegalArgumentException if engine type is unknown
   */
  def fromString(engine: String): Engine = {
    logger.debug(s"Parsing engine type from string: '$engine'")
    val normalized = engine.toLowerCase(Locale.ROOT)

    normalized match {
      case ClickHouseEngine.name => ClickHouseEngine
      case DorisEngine.name => DorisEngine
      case MySQLEngine.name => MySQLEngine
      case PostgreSQLEngine.name => PostgreSQLEngine
      case HiveEngine.name => HiveEngine
      case _ =>
        throw new IllegalArgumentException(
          s"Unknown engine: $engine. Supported engines: ${supportedEngines.mkString(", ")}")
    }
  }

  /**
   * Get all supported engine names.
   */
  def supportedEngines: Seq[String] =
    Seq(ClickHouseEngine.name, DorisEngine.name, MySQLEngine.name, PostgreSQLEngine.name, HiveEngine.name)
}
