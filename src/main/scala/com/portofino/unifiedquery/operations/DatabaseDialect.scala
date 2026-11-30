package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.connector._

/**
 * Internal SQL-generation contract.
 *
 * A dialect never owns a connection and never executes SQL. It only centralizes
 * the engine branches that previously lived in QueryOperations and
 * TableOperations.
 */
private[unifiedquery] trait DatabaseDialect {

  // Operation-level "database" means the engine namespace: a PostgreSQL schema,
  // and a database/catalog for the other supported engines. It never switches
  // the physical PostgreSQL database selected by PostgreSQLConfig.

  def engine: Engine

  final def capabilities: EngineCapabilities =
    EngineCapabilities.forEngine(engine)

  def quoteIdentifier(identifier: String): String = identifier

  final def qualifiedName(database: String, table: String): String =
    s"${quoteIdentifier(database)}.${quoteIdentifier(table)}"

  final def qualifiedName(value: String): String =
    value.split("\\.", -1).map(quoteIdentifier).mkString(".")

  def paginate(sql: String, offset: Int, limit: Int): String = {
    ensureSupported(capabilities.canPaginate, "pagination")
    s"$sql LIMIT $limit OFFSET $offset"
  }

  def explain(sql: String): String = {
    ensureSupported(capabilities.canExplain, "EXPLAIN")
    s"EXPLAIN $sql"
  }

  def dropTableSql(
    database: String,
    table: String,
    throwIfNotExists: Boolean
  ): String = {
    ensureSupported(capabilities.canDropTable, "DROP TABLE")
    val target = qualifiedName(database, table)
    if (throwIfNotExists) s"DROP TABLE $target"
    else s"DROP TABLE IF EXISTS $target"
  }

  def tableExistsSql(database: String, table: String): String

  def describeTableSql(database: String, table: String): String

  def defaultColumnType: String

  def renderColumnDefinition(
    name: String,
    dataType: String,
    comment: String
  ): String = {
    val definition = s"${quoteIdentifier(name)} $dataType"
    if (Option(comment).exists(_.nonEmpty))
      s"$definition COMMENT '${escapeLiteral(comment)}'"
    else definition
  }

  def columnCommentSql(
    database: String,
    table: String,
    column: String,
    comment: String
  ): Option[String] = None

  def createTableSql(
    database: String,
    table: String,
    columnDefinitions: Seq[String],
    orderBy: String
  ): String

  protected final def ensureSupported(supported: Boolean, operation: String): Unit =
    if (!supported) unsupportedOperation(operation)

  protected final def escapeLiteral(value: String): String =
    value.replace("'", "''")

  protected def unsupportedOperation(operation: String): Nothing =
    throw new UnsupportedOperationException(
      s"Engine '${engine.name}' does not support $operation")
}

private object ClickHouseDialect extends DatabaseDialect {
  override val engine: Engine = ClickHouseEngine

  override def tableExistsSql(database: String, table: String): String =
    s"SELECT 1 FROM system.tables WHERE database = '$database' AND name = '$table'"

  override def describeTableSql(database: String, table: String): String =
    s"DESCRIBE TABLE $database.$table"

  override val defaultColumnType: String = "UInt32"

  override def createTableSql(
    database: String,
    table: String,
    columnDefinitions: Seq[String],
    orderBy: String
  ): String =
    s"CREATE TABLE IF NOT EXISTS $database.$table " +
      s"(${columnDefinitions.mkString(", ")}) ENGINE = MergeTree() ORDER BY $orderBy"
}

private object DorisDialect extends DatabaseDialect {
  override val engine: Engine = DorisEngine

  override def tableExistsSql(database: String, table: String): String =
    s"SELECT 1 FROM information_schema.tables " +
      s"WHERE table_schema = '$database' AND table_name = '$table'"

  override def describeTableSql(database: String, table: String): String =
    s"DESCRIBE $database.$table"

  override val defaultColumnType: String = "INT"

  override def createTableSql(
    database: String,
    table: String,
    columnDefinitions: Seq[String],
    orderBy: String
  ): String =
    s"CREATE TABLE IF NOT EXISTS $database.$table " +
      s"(${columnDefinitions.mkString(", ")}) ENGINE = OLAP DUPLICATE KEY($orderBy) " +
      s"DISTRIBUTED BY HASH($orderBy) BUCKETS 10 PROPERTIES ('replication_num' = '1')"
}

private object MySQLDialect extends DatabaseDialect {
  override val engine: Engine = MySQLEngine

  override def quoteIdentifier(identifier: String): String = s"`$identifier`"

  override def tableExistsSql(database: String, table: String): String =
    s"SELECT 1 FROM information_schema.tables " +
      s"WHERE table_schema = '$database' AND table_name = '$table'"

  override def describeTableSql(database: String, table: String): String =
    s"DESCRIBE ${qualifiedName(database, table)}"

  override val defaultColumnType: String = "INT"

  override def createTableSql(
    database: String,
    table: String,
    columnDefinitions: Seq[String],
    orderBy: String
  ): String =
    s"CREATE TABLE IF NOT EXISTS ${qualifiedName(database, table)} " +
      s"(${columnDefinitions.mkString(", ")})"
}

private object PostgreSQLDialect extends DatabaseDialect {
  override val engine: Engine = PostgreSQLEngine

  override def quoteIdentifier(identifier: String): String = s"\"$identifier\""

  override def tableExistsSql(database: String, table: String): String =
    s"SELECT 1 FROM information_schema.tables " +
      s"WHERE table_schema = '$database' AND table_name = '$table'"

  override def describeTableSql(database: String, table: String): String =
    s"SELECT column_name, data_type, is_nullable, column_default " +
      s"FROM information_schema.columns WHERE table_schema = '$database' " +
      s"AND table_name = '$table' ORDER BY ordinal_position"

  override val defaultColumnType: String = "INTEGER"

  override def renderColumnDefinition(
    name: String,
    dataType: String,
    comment: String
  ): String = s"${quoteIdentifier(name)} $dataType"

  override def columnCommentSql(
    database: String,
    table: String,
    column: String,
    comment: String
  ): Option[String] =
    Option(comment).filter(_.nonEmpty).map { value =>
      s"COMMENT ON COLUMN ${qualifiedName(database, table)}.${quoteIdentifier(column)} " +
        s"IS '${escapeLiteral(value)}'"
    }

  override def createTableSql(
    database: String,
    table: String,
    columnDefinitions: Seq[String],
    orderBy: String
  ): String =
    s"CREATE TABLE IF NOT EXISTS ${qualifiedName(database, table)} " +
      s"(${columnDefinitions.mkString(", ")})"
}

private object HiveDialect extends DatabaseDialect {
  override val engine: Engine = HiveEngine

  override def quoteIdentifier(identifier: String): String = s"`$identifier`"

  // Hive 2.3.9 treats '_' literally in SHOW TABLES LIKE (unlike SQL LIKE).
  // HiveServer2IT locks this behavior with userXevents versus user_events.
  override def tableExistsSql(database: String, table: String): String =
    s"SHOW TABLES IN ${quoteIdentifier(database)} LIKE '$table'"

  override def describeTableSql(database: String, table: String): String =
    s"DESCRIBE ${qualifiedName(database, table)}"

  override val defaultColumnType: String = "INT"

  override def createTableSql(
    database: String,
    table: String,
    columnDefinitions: Seq[String],
    orderBy: String
  ): String =
    unsupportedOperation("generic CREATE TABLE; use Hive table options")
}

private final case class GenericDatabaseDialect(engine: GenericEngine)
  extends DatabaseDialect {

  override def tableExistsSql(database: String, table: String): String =
    unsupportedOperation("table existence checks")

  override def describeTableSql(database: String, table: String): String =
    unsupportedOperation("DESCRIBE TABLE")

  override def defaultColumnType: String =
    unsupportedOperation("generic CREATE TABLE")

  override def createTableSql(
    database: String,
    table: String,
    columnDefinitions: Seq[String],
    orderBy: String
  ): String =
    unsupportedOperation("generic CREATE TABLE")

  override protected def unsupportedOperation(operation: String): Nothing =
    throw new IllegalArgumentException(s"Unsupported engine: $engine")
}

private[unifiedquery] object DatabaseDialects {
  def forEngine(engine: Engine): DatabaseDialect =
    engine match {
      case ClickHouseEngine => ClickHouseDialect
      case DorisEngine => DorisDialect
      case MySQLEngine => MySQLDialect
      case PostgreSQLEngine => PostgreSQLDialect
      case HiveEngine => HiveDialect
      case generic: GenericEngine => GenericDatabaseDialect(generic)
    }
}
