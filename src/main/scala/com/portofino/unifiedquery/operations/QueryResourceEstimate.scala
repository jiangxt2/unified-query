package com.portofino.unifiedquery.operations

/** Structured, plan-level resource estimate for one SQL query. */
case class QueryResourceEstimate(
  scans: Seq[ScanEstimate],
  planCardinality: Option[Long] = None,
  limitations: Seq[String] = Seq.empty
)

/** Plan-level estimate for one physical or safely identified logical scan. */
case class ScanEstimate(
  scanId: String,
  database: Option[String] = None,
  table: Option[String] = None,
  alias: Option[String] = None,
  estimatedReadRows: Option[Long] = None,
  planCardinality: Option[Long] = None,
  pruning: Seq[PruningEstimate] = Seq.empty,
  limitations: Seq[String] = Seq.empty
)

/** Before/after pruning reported explicitly by the target engine. */
case class PruningEstimate(
  kind: String,
  name: Option[String],
  unit: String,
  before: Long,
  after: Long,
  keys: Seq[String] = Seq.empty
)

object QueryResourceEstimate {
  val DistributedEstimatePartial = "DISTRIBUTED_ESTIMATE_PARTIAL"
  val ExecutableSubquerySkipped = "RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY"
  val ScanCorrelationUnavailable = "SCAN_ESTIMATE_CORRELATION_UNAVAILABLE"
  val ReadRowsUnavailable = "READ_ROWS_UNAVAILABLE_FOR_STORAGE"
  val DorisStatisticsIncomplete = "DORIS_COLUMN_STATISTICS_INCOMPLETE"

  val IndexKind = "INDEX"
  val PartitionKind = "PARTITION"
  val TabletKind = "TABLET"

  val PartsUnit = "PARTS"
  val GranulesUnit = "GRANULES"
  val PartitionsUnit = "PARTITIONS"
  val TabletsUnit = "TABLETS"
}
