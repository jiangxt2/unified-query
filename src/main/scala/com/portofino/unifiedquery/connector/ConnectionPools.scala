package com.portofino.unifiedquery.connector

import com.portofino.unifiedquery.config.EngineConfig
import com.portofino.unifiedquery.config.DBConfigImplicits._
import com.zaxxer.hikari.{HikariDataSource, HikariPoolMXBean}
import com.zaxxer.hikari.pool.HikariPool.PoolInitializationException
import org.slf4j.LoggerFactory

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.sql.SQLException
import scala.jdk.CollectionConverters._

/**
 * Connection pool manager for managing database connections across different engines.
 * Thread-safe implementation using ConcurrentHashMap and atomic operations.
 *
 */
class ConnectionPools {

  private val logger = LoggerFactory.getLogger(getClass)
  private val engineConfigs = new ConcurrentHashMap[Engine, EngineConfig]()
  private val connectionPools = new ConcurrentHashMap[Engine, HikariDataSource]()
  private val closed = new AtomicBoolean(false)
  private val poolLock = new Object

  /**
   * Gets an existing datasource for a registered engine.
   * Throws IllegalStateException if the engine has not been registered via register() or EngineUtils.registerEngine().
   */
  def getOrCreateDataSource(engine: Engine): HikariDataSource = poolLock.synchronized {
    ensureNotClosed()
    Option(connectionPools.get(engine)).getOrElse {
      Option(engineConfigs.get(engine)) match {
        case Some(config) =>
          val ds = createDataSource(config)
          val prev = connectionPools.putIfAbsent(engine, ds)
          if (prev != null) {
            safeClose(ds, engine.name)
            prev
          } else {
            logger.info(s"Lazily created pool for engine: ${engine.name}")
            ds
          }
        case None =>
          throw new IllegalStateException(
            s"No config registered for engine: ${engine.name}. Call register() or EngineUtils.registerEngine() first.")
      }
    }
  }

  /**
   * Register a dynamic engine with explicit config (from Gravitino metadata or application.yml).
   * Thread-safe. The actual connection pool is created lazily on first use.
   */
  def register(engine: Engine, config: EngineConfig): Unit = poolLock.synchronized {
    ensureNotClosed()
    Option(connectionPools.remove(engine)).foreach { ds =>
      logger.info(s"Replacing existing pool for engine: ${engine.name}")
      safeClose(ds, engine.name)
    }
    engineConfigs.put(engine, config)
    logger.info(s"Registered engine: ${engine.name} -> ${config.safeJdbcUrl}")
  }

  /**
   * Register config without closing an existing pool.
   * Used when the caller wants to ensure a config is available
   * but should not disrupt an already-active pool.
   */
  def registerIfAbsent(engine: Engine, config: EngineConfig): Unit = poolLock.synchronized {
    ensureNotClosed()
    val existed = engineConfigs.putIfAbsent(engine, config) != null
    if (existed)
      logger.debug(s"Engine config already present: ${engine.name}, skipping")
    else
      logger.info(s"Registered engine: ${engine.name} -> ${config.safeJdbcUrl}")
  }

  private def createDataSource(config: EngineConfig): HikariDataSource = {
    try {
      val ds = new HikariDataSource(config)
      logger.info(s"Successfully created DataSource: ${config.safeJdbcUrl}")
      ds
    } catch {
      case e: Exception =>
        val safe = ConnectionPools.sanitizeInitializationFailure(e)
        if (safe eq e) {
          logger.error(s"Failed to create DataSource for config: ${config.safeJdbcUrl}", e)
          throw e
        } else {
          logger.error(s"Failed to create DataSource for config: ${config.safeJdbcUrl}. ${safe.getMessage}")
          throw safe
        }
    }
  }

  /**
   * Pre-register a list of engine configs. Pools are created lazily on first use.
   */
  def preloadPools(entries: Seq[(Engine, EngineConfig)]): Unit = poolLock.synchronized {
    ensureNotClosed()
    entries.foreach { case (e, cfg) =>
      engineConfigs.put(e, cfg)
      logger.info(s"Pre-registered engine: ${e.name} -> ${cfg.safeJdbcUrl}")
    }
  }

  /**
   * Close a specific connection pool for the given engine and remove its registration.
   */
  def closePool(engine: Engine): Unit = poolLock.synchronized {
    Option(connectionPools.remove(engine)).foreach { ds =>
      logger.info(s"Closing connection pool for engine: ${engine.name}")
      safeClose(ds, engine.name)
    }
    engineConfigs.remove(engine)
  }

  /**
   * Close all connection pools and mark this manager as closed.
   * Subsequent operations will throw IllegalStateException.
   */
  def closeAllPools(): Unit = poolLock.synchronized {
    if (closed.compareAndSet(false, true)) {
      logger.info("Closing all connection pools")
      connectionPools.keySet().asScala.foreach { engine =>
        Option(connectionPools.remove(engine)).foreach(safeClose(_, engine.name))
      }
      engineConfigs.clear()
      logger.info("All connection pools closed")
    } else
      logger.warn("Connection pools already closed")
  }

  private def safeClose(ds: HikariDataSource, engineName: String): Unit =
    try ds.close()
    catch {
      case e: Throwable =>
        logger.error(s"Failed to close DataSource for engine: $engineName", e)
    }

  private def ensureNotClosed(): Unit =
    if (closed.get())
      throw new IllegalStateException("ConnectionPools has been closed")

  /**
   * 获取指定引擎的连接池统计信息
   *
   * @param engine 数据库引擎
   * @return 连接池统计信息的 Map，如果连接池不存在则返回 None
   */
  def getPoolStats(engine: Engine): Option[Map[String, Any]] = {
    ensureNotClosed()
    Option(connectionPools.get(engine)).flatMap { ds =>
      try {
        val poolBean: HikariPoolMXBean = ds.getHikariPoolMXBean
        Some(Map(
          "engine" -> engine.name,
          "poolName" -> ds.getPoolName,
          "totalConnections" -> poolBean.getTotalConnections,
          "activeConnections" -> poolBean.getActiveConnections,
          "idleConnections" -> poolBean.getIdleConnections,
          "threadsAwaitingConnection" -> poolBean.getThreadsAwaitingConnection,
          "maxPoolSize" -> ds.getMaximumPoolSize,
          "minIdle" -> ds.getMinimumIdle,
          "connectionTimeout" -> ds.getConnectionTimeout,
          "idleTimeout" -> ds.getIdleTimeout,
          "maxLifetime" -> ds.getMaxLifetime
        ))
      } catch {
        case e: Exception =>
          logger.warn(s"Failed to get pool stats for engine: ${engine.name} (pool may not be initialized)", e)
          None
      }
    }
  }

  /**
   * 获取所有连接池的统计信息
   *
   * @return 引擎名称到统计信息的 Map
   */
  def getAllPoolStats: Map[String, Map[String, Any]] = {
    ensureNotClosed()
    connectionPools.keySet().asScala.flatMap { engine =>
      getPoolStats(engine).map(engine.name -> _)
    }.toMap
  }

  /**
   * 获取所有已注册的引擎列表
   *
   * @return 引擎列表
   */
  def getActiveEngines: Seq[Engine] = {
    ensureNotClosed()
    engineConfigs.keySet().asScala.toSeq
  }

  /**
   * 检查指定引擎是否已注册（不一定已创建连接池）
   *
   * @param engine 数据库引擎
   * @return 如果已注册返回 true，否则返回 false
   */
  def hasPool(engine: Engine): Boolean = {
    ensureNotClosed()
    engineConfigs.containsKey(engine) || connectionPools.containsKey(engine)
  }

  /** Operation-level defaults for the registered engine, without creating a pool. */
  private[unifiedquery] def registeredConfig(engine: Engine): Option[EngineConfig] = {
    ensureNotClosed()
    Option(engineConfigs.get(engine))
  }

  /**
   * 清除指定引擎的空闲连接
   *
   * @param engine 数据库引擎
   */
  def evictIdleConnections(engine: Engine): Unit = {
    ensureNotClosed()
    Option(connectionPools.get(engine)).foreach { ds =>
      logger.info(s"Evicting idle connections for engine: ${engine.name}")
      ds.getHikariPoolMXBean.softEvictConnections()
    }
  }
}

private[connector] object ConnectionPools {
  def sanitizeInitializationFailure(error: Exception): Exception = {
    val originalMessage = Option(error.getMessage).getOrElse(error.getClass.getSimpleName)
    val safeMessage = EngineConfig.redactSensitive(originalMessage)
    if (safeMessage == originalMessage) error
    else {
      val sanitized = error match {
        case pool: PoolInitializationException =>
          val sql = sqlCause(pool).getOrElse(new SQLException(safeMessage))
          new PoolInitializationException(new SQLException(
            safeMessage, sql.getSQLState, sql.getErrorCode))
        case sql: SQLException =>
          new SQLException(safeMessage, sql.getSQLState, sql.getErrorCode)
        case _: IllegalArgumentException => new IllegalArgumentException(safeMessage)
        case _: IllegalStateException => new IllegalStateException(safeMessage)
        case _: RuntimeException => new RuntimeException(safeMessage)
        case _ => new Exception(safeMessage)
      }
      sanitized.setStackTrace(error.getStackTrace)
      sanitized
    }
  }

  private def sqlCause(error: Throwable): Option[SQLException] = {
    var current = Option(error.getCause)
    while (current.nonEmpty) {
      current.get match {
        case sql: SQLException => return Some(sql)
        case other => current = Option(other.getCause)
      }
    }
    None
  }
}
