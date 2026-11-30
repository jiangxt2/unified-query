package com.portofino.unifiedquery.utils

import com.portofino.unifiedquery.config.EngineConfig
import com.portofino.unifiedquery.connector.Engine

import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._
import java.util.{Iterator => JIterator}

object EngineUtilsJava {
  private implicit val ec: ExecutionContext = ExecutionContext.global

  def register(engine: Engine, config: EngineConfig): Unit =
    EngineUtils.register(engine, config)

  def query(engine: Engine, sql: String): String = {
    val result = Await.result(EngineUtils.queryAsync(engine, sql), 30.seconds)
    JsonUtils.toJson(result)
  }

  def query(engine: Engine, sql: String, params: Array[Any]): String = {
    val result = Await.result(EngineUtils.queryAsync(engine, sql, params.toSeq), 30.seconds)
    JsonUtils.toJson(result)
  }

  def estimateQuery(engine: Engine, sql: String): String = {
    val result = Await.result(EngineUtils.estimateQueryAsync(engine, sql), 30.seconds)
    JsonUtils.toJson(result)
  }

  def estimateQuery(engine: Engine, sql: String, params: Array[Any]): String = {
    val result = Await.result(
      EngineUtils.estimateQueryAsync(engine, sql, params.toSeq), 30.seconds)
    JsonUtils.toJson(result)
  }

  def insert(engine: Engine, database: String, tableName: String, columns: Array[String], data: Array[Array[Any]]): Long =
    insert(engine, database, tableName, columns, data.iterator.map(_.toSeq), 1000, 4)

  def insert(engine: Engine, database: String, tableName: String, columns: Array[String], data: Array[Array[Any]], batchSize: Int, parallelism: Int): Long =
    insert(engine, database, tableName, columns, data.iterator.map(_.toSeq), batchSize, parallelism)

  private def insert(engine: Engine, database: String, tableName: String, columns: Array[String], rows: Iterator[Seq[Any]], batchSize: Int, parallelism: Int): Long = {
    Await.result(EngineUtils.insertBatchAsync(engine, database, tableName, columns.toSeq, rows, batchSize, parallelism), 300.seconds)
  }

  def insert(engine: Engine, database: String, tableName: String, columns: Array[String], data: JIterator[Array[Any]], batchSize: Int, parallelism: Int): Long = {
    val rows = new Iterator[Seq[Any]] {
      def hasNext: Boolean = data.hasNext
      def next(): Seq[Any] = data.next().toSeq
    }
    insert(engine, database, tableName, columns, rows, batchSize, parallelism)
  }

  def insert(engine: Engine, database: String, tableName: String, columns: Array[String], data: JIterator[Array[Any]]): Long =
    insert(engine, database, tableName, columns, data, 1000, 4)

  def execute(engine: Engine, sql: String): Int =
    Await.result(EngineUtils.executeUpdateAsync(engine, sql), 30.seconds)

  def execute(engine: Engine, sql: String, params: Array[Any]): Int =
    Await.result(EngineUtils.executeUpdateAsync(engine, sql, params.toSeq), 30.seconds)
}
