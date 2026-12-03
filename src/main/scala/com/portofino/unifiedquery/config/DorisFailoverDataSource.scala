package com.portofino.unifiedquery.config

import com.mysql.cj.jdbc.{MysqlDataSource, NonRegisteringDriver}

import java.net.URI
import java.sql.{Connection, SQLException}
import java.util.Properties
import scala.util.Try

/** Doris FE addresses share credentials and the initial database. */
private[unifiedquery] object DorisEndpoints {
  def parse(hosts: String, defaultPort: String): Seq[(String, Int)] = {
    val fallback = parsePort(defaultPort, "Doris port")
    Option(hosts).getOrElse("").split(",", -1).toSeq.zipWithIndex.map { case (raw, index) =>
      val address = raw.trim
      val context = s"Doris FE address ${index + 1}"
      require(address.nonEmpty, s"$context must not be empty")
      val (host, port) = if (address.startsWith("[")) {
        val closing = address.indexOf(']')
        require(closing > 1, s"$context has invalid IPv6 brackets")
        val value = address.substring(1, closing)
        val suffix = address.substring(closing + 1)
        require(value.contains(":"), s"$context brackets require an IPv6 address")
        require(suffix.isEmpty || suffix.startsWith(":"), s"$context has an invalid port")
        value -> (if (suffix.isEmpty) fallback else parsePort(suffix.substring(1), context))
      } else if (address.count(_ == ':') == 1) {
        val separator = address.indexOf(':')
        address.substring(0, separator) -> parsePort(address.substring(separator + 1), context)
      } else address -> fallback

      require(host.nonEmpty && !host.exists { character =>
        character.isWhitespace || character.isControl || "/\\@?#;=()[]\"'".contains(character)
      }, s"$context must contain a host without a URL or credentials")
      if (host.contains(":")) {
        require(Try(new URI(s"mysql://[$host]")).toOption.exists(_.getHost != null),
          s"$context has an invalid IPv6 address")
      } else require(host.matches("[A-Za-z0-9._-]+"), s"$context has an invalid host")
      host -> port
    }
  }

  def render(endpoint: (String, Int)): String = {
    val (host, port) = endpoint
    s"${if (host.contains(":")) s"[$host]" else host}:$port"
  }

  private def parsePort(value: String, context: String): Int = {
    val port = Option(value).filter(_.matches("[0-9]+")).flatMap(text => Try(text.toInt).toOption)
    require(port.exists(number => number >= 1 && number <= 65535),
      s"$context port must be between 1 and 65535")
    port.get
  }
}

/** Tries another FE only while opening a physical connection. */
private[config] class DorisFailoverDataSource(config: DorisConfig) extends MysqlDataSource {
  private val driver = new NonRegisteringDriver()
  private val urls = config.endpointJdbcUrls
  setUser(config.username)
  setPassword(config.password)

  override protected def getConnection(properties: Properties): Connection = {
    val driverProperties = properties.clone().asInstanceOf[Properties]
    config.dataSourceProperties.foreach { case (key, value) => driverProperties.setProperty(key, value) }
    driverProperties.setProperty("useInformationSchema", "false")
    var lastFailure: SQLException = null
    urls.foreach { url =>
      try return connect(url, driverProperties.clone().asInstanceOf[Properties])
      catch {
        case error: SQLException if Option(error.getSQLState).exists(_.startsWith("08")) =>
          lastFailure = error
      }
    }
    throw lastFailure
  }

  protected def connect(url: String, properties: Properties): Connection =
    driver.connect(url, properties)
}
