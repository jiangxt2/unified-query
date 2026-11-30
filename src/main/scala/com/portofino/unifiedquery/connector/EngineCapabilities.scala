package com.portofino.unifiedquery.connector

/**
 * Internal operation capability contract for an engine.
 *
 * The contract describes existing operation-layer behavior. It does not own
 * connections or execute SQL and is not part of the public SDK API.
 */
private[unifiedquery] final case class EngineCapabilities(
  canQuery: Boolean,
  canExplain: Boolean,
  canPaginate: Boolean,
  canCheckTableExists: Boolean,
  canDescribeTable: Boolean,
  canDropTable: Boolean,
  canCreateGenericTable: Boolean,
  canBatchInsert: Boolean,
  canExecuteUpdate: Boolean,
  supportsTransactions: Boolean
)

private[unifiedquery] object EngineCapabilities {

  private val FullTransactional = EngineCapabilities(
    canQuery = true,
    canExplain = true,
    canPaginate = true,
    canCheckTableExists = true,
    canDescribeTable = true,
    canDropTable = true,
    canCreateGenericTable = true,
    canBatchInsert = true,
    canExecuteUpdate = true,
    supportsTransactions = true
  )

  private val ClickHouse = FullTransactional.copy(
    supportsTransactions = false
  )

  private val Hive = FullTransactional.copy(
    canCreateGenericTable = false,
    canBatchInsert = false,
    supportsTransactions = false
  )

  // GenericEngine already supports the common query and insert skeleton.
  // TableOperations has never generated DDL or metadata SQL for it.
  private val GenericJdbc = FullTransactional.copy(
    canCheckTableExists = false,
    canDescribeTable = false,
    canDropTable = false,
    canCreateGenericTable = false
  )

  def forEngine(engine: Engine): EngineCapabilities =
    engine match {
      case ClickHouseEngine => ClickHouse
      case DorisEngine | MySQLEngine | PostgreSQLEngine => FullTransactional
      case HiveEngine => Hive
      case _: GenericEngine => GenericJdbc
    }
}
