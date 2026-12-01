package com.portofino.unifiedquery.operations

import com.fasterxml.jackson.databind.JsonNode
import com.portofino.unifiedquery.connector.{ClickHouseEngine, ConnectionPools, DorisEngine, Engine}
import com.portofino.unifiedquery.utils.JsonUtils
import org.slf4j.LoggerFactory

import java.sql.{Connection, PreparedStatement, ResultSet, Statement}
import java.util.Locale
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

private[operations] object QueryResourceEstimator {

  import QueryResourceEstimate._

  private val logger = LoggerFactory.getLogger(getClass)
  private val Backtick: Char = '\u0060'

  private final case class QueryRows(columns: Vector[String], rows: Vector[Vector[Any]]) {
    def text: String = rows.map(_.map(valueText).mkString("\t")).mkString("\n")

    def maps: Vector[Map[String, Any]] =
      rows.map(row => columns.zip(row).toMap)
  }

  private[operations] final case class ParsedClickHousePlan(
    scans: Vector[ScanEstimate],
    containsRemoteRead: Boolean
  )

  private[operations] final case class EstimateRow(
    database: String,
    table: String,
    rows: Long
  )

  private val DorisScanStart =
    """^\s*(?:\|[- ]*)?(\d+):V?OlapScanNode(?:\((\d+)\))?.*$""".r
  private val DorisTable =
    """(?i).*TABLE:\s+(.+?)(?:,\s*PREAGGREGATION.*)?$""".r
  private val DorisPlanNode = """^\s*(?:\|[- ]*)?(\d+):[A-Z].*$""".r
  private val Cardinality = """(?i).*\bcardinality\s*=\s*(-?\d+).*$""".r
  private val Partitions = """(?i).*\bpartitions\s*=\s*(\d+)\s*/\s*(\d+).*$""".r
  private val Tablets = """(?i).*\btablets\s*=\s*(\d+)\s*/\s*(\d+).*$""".r

  def estimate(
    connectionPools: ConnectionPools,
    engine: Engine,
    sql: String,
    params: Seq[Any]
  ): QueryResourceEstimate = {
    require(Option(sql).exists(_.trim.nonEmpty), "sql must not be empty")
    if (engine != ClickHouseEngine && engine != DorisEngine)
      throw new UnsupportedOperationException(
        "Engine '" + engine.name + "' does not support SQL resource estimates")
    val registeredConfig = connectionPools.registeredConfig(engine)
    if (engine == ClickHouseEngine &&
        registeredConfig.exists(_.driverClass == "com.mysql.cj.jdbc.Driver"))
      throw new UnsupportedOperationException(
        "ClickHouse MySQL wire does not support SQL resource estimates on the JVM")

    val started = System.currentTimeMillis()
    var connection: Connection = null
    try {
      connection = connectionPools.getOrCreateDataSource(engine).getConnection
      val timeout = registeredConfig.map(_.queryTimeoutSeconds).filter(_ > 0)
      val runExplain = (statement: String) =>
        executeQuery(connection, statement, params, timeout)

      val result = engine match {
        case ClickHouseEngine => estimateClickHouse(sql, runExplain)
        case DorisEngine => parseDorisPlan(runExplain("EXPLAIN VERBOSE " + sql).text)
        case _ => throw new IllegalStateException("unreachable engine dispatch")
      }
      logger.info(
        "SQL resource estimate completed on " + engine.name + " in " +
          (System.currentTimeMillis() - started) + "ms")
      result
    } catch {
      case NonFatal(error) =>
        logger.error(
          "SQL resource estimate failed on " + engine.name + " after " +
            (System.currentTimeMillis() - started) + "ms. Error type: " +
            error.getClass.getSimpleName)
        throw error
    } finally {
      EngineHelper.closeQuietly(connection)
    }
  }

  private def estimateClickHouse(
    sql: String,
    runExplain: String => QueryRows
  ): QueryResourceEstimate = {
    val queryTree = runExplain("EXPLAIN QUERY TREE run_passes=0 " + sql).text
    if (containsExecutableExpressionSubquery(queryTree)) {
      return QueryResourceEstimate(
        scans = queryTreeScans(queryTree),
        limitations = Seq(ExecutableSubquerySkipped))
    }

    val plan = parseClickHousePlan(
      runExplain("EXPLAIN indexes=1, json=1 " + sql).text)
    val estimates = parseClickHouseEstimate(
      runExplain("EXPLAIN ESTIMATE " + sql).maps)
    val correlated = correlateClickHouseEstimates(plan.scans, estimates)

    val distributedPlan = runExplain("EXPLAIN distributed=1 " + sql).text
    val distributed = containsDistributedRemote(distributedPlan)

    QueryResourceEstimate(
      scans = correlated,
      limitations =
        if (plan.containsRemoteRead || distributed) Seq(DistributedEstimatePartial)
        else Seq.empty)
  }

  private def executeQuery(
    connection: Connection,
    sql: String,
    params: Seq[Any],
    timeoutSeconds: Option[Int]
  ): QueryRows = {
    var statement: Statement = null
    var prepared: PreparedStatement = null
    var resultSet: ResultSet = null
    try {
      resultSet =
        if (params.nonEmpty) {
          prepared = connection.prepareStatement(sql)
          timeoutSeconds.foreach(prepared.setQueryTimeout)
          EngineHelper.setParameters(prepared, params)
          prepared.executeQuery()
        } else {
          statement = connection.createStatement()
          timeoutSeconds.foreach(statement.setQueryTimeout)
          statement.executeQuery(sql)
        }

      val metadata = resultSet.getMetaData
      val columns = (1 to metadata.getColumnCount)
        .map(metadata.getColumnLabel).toVector
      val rows = Vector.newBuilder[Vector[Any]]
      while (resultSet.next()) {
        rows += (1 to metadata.getColumnCount)
          .map(resultSet.getObject).toVector
      }
      QueryRows(columns, rows.result())
    } finally {
      EngineHelper.closeQuietly(resultSet)
      EngineHelper.closeQuietly(prepared)
      EngineHelper.closeQuietly(statement)
    }
  }

  private[operations] def containsExecutableExpressionSubquery(
    queryTree: String
  ): Boolean = {
    val stack = mutable.ArrayBuffer.empty[(Int, String)]
    val cteNames = mutable.HashSet.empty[String]
    var unsafe = false
    queryTree.linesIterator.foreach { line =>
      val indent = line.prefixLength(_.isWhitespace)
      val text = line.trim
      while (stack.nonEmpty && stack.last._1 >= indent) stack.remove(stack.size - 1)
      val isSubquery = text.startsWith("QUERY id:") && text.contains("is_subquery: 1")
      if (isSubquery) {
        nearestQuerySection(stack) match {
          case Some("JOIN TREE") =>
          case Some("WITH") if text.contains("is_cte: 1") =>
            queryTreeAttribute(text, "cte_name").foreach(cteNames += _)
          case _ => unsafe = true
        }
      }
      if (text.nonEmpty) stack += indent -> text
    }
    if (unsafe || cteNames.isEmpty) return unsafe

    stack.clear()
    queryTree.linesIterator.foreach { line =>
      val indent = line.prefixLength(_.isWhitespace)
      val text = line.trim
      while (stack.nonEmpty && stack.last._1 >= indent) stack.remove(stack.size - 1)
      queryTreeIdentifier(text).foreach { case (_, identifier, _) =>
        if (cteNames.contains(identifier) &&
            !nearestQuerySection(stack).contains("JOIN TREE"))
          unsafe = true
      }
      if (text.nonEmpty) stack += indent -> text
    }
    unsafe
  }

  private[operations] def containsDistributedRemote(plan: String): Boolean =
    plan.toLowerCase(Locale.ROOT).contains("readfromremote")

  private[operations] def queryTreeScans(queryTree: String): Vector[ScanEstimate] = {
    val tableFunction =
      """^TABLE_FUNCTION id:\s*(\d+),\s*table_function_name:\s*([^,]+).*$""".r
    val stack = mutable.ArrayBuffer.empty[(Int, String)]
    val scans = Vector.newBuilder[ScanEstimate]
    val seen = mutable.HashSet.empty[String]

    queryTree.linesIterator.foreach { line =>
      val indent = line.prefixLength(_.isWhitespace)
      val text = line.trim
      while (stack.nonEmpty && stack.last._1 >= indent) stack.remove(stack.size - 1)
      if (nearestQuerySection(stack).contains("JOIN TREE")) {
        queryTreeIdentifier(text) match {
          case Some((id, value, alias)) =>
            val scanId = "query-tree-" + id
            if (seen.add(scanId)) {
              val (database, table) = parseQualified(value.trim)
              scans += ScanEstimate(
                scanId = scanId,
                database = database,
                table = table,
                alias = alias)
            }
          case None =>
            text match {
              case tableFunction(id, _) =>
                val scanId = "query-tree-" + id
                if (seen.add(scanId))
                  scans += ScanEstimate(
                    scanId = scanId,
                    limitations = Seq(ReadRowsUnavailable))
              case _ =>
            }
        }
      }
      if (text.nonEmpty) stack += indent -> text
    }
    scans.result()
  }

  private def nearestQuerySection(
    stack: mutable.ArrayBuffer[(Int, String)]
  ): Option[String] = {
    val sections = Set(
      "WITH", "PROJECTION", "JOIN TREE", "JOIN EXPRESSION", "WHERE", "PREWHERE",
      "HAVING", "QUALIFY", "GROUP BY", "ORDER BY", "LIMIT BY")
    stack.reverseIterator.map(_._2).find(sections.contains)
  }

  private[operations] def parseClickHousePlan(
    json: String
  ): ParsedClickHousePlan = {
    val root = parseJson(json)
    val scans = Vector.newBuilder[ScanEstimate]
    var ordinal = 0
    var remote = false

    def visit(node: JsonNode): Unit = {
      if (node == null) return
      if (node.isObject) {
        field(node, "Node Type").map(_.asText()).foreach { nodeType =>
          if (nodeType.equalsIgnoreCase("ReadFromRemote")) remote = true
          if (nodeType.toLowerCase(Locale.ROOT).startsWith("readfrom") &&
              !nodeType.equalsIgnoreCase("ReadFromRemote")) {
            val nodeId = field(node, "Node Id").map(_.asText())
              .filter(_.nonEmpty).getOrElse("scan-" + ordinal)
            val description = field(node, "Description").map(_.asText()).getOrElse("")
            val parsedIdentity = parseQualified(description)
            val (database, table) =
              if (nodeType.equalsIgnoreCase("ReadFromMergeTree") ||
                  parsedIdentity._1.nonEmpty) parsedIdentity
              else None -> None
            if (nodeType.equalsIgnoreCase("ReadFromMergeTree") && table.isEmpty)
              mappingError("ClickHouse MergeTree scan is missing its table identity")

            val limitations =
              if (table.isEmpty) Seq(ReadRowsUnavailable) else Seq.empty
            scans += ScanEstimate(
              scanId = nodeId,
              database = database,
              table = table,
              alias = field(node, "Alias").map(_.asText()).filter(_.nonEmpty),
              pruning = parseClickHouseIndexes(field(node, "Indexes")),
              limitations = limitations)
            ordinal += 1
          }
        }
        node.elements().asScala.foreach(visit)
      } else if (node.isArray) node.elements().asScala.foreach(visit)
    }

    visit(root)
    ParsedClickHousePlan(uniqueScanIds(scans.result()), remote)
  }

  private def parseClickHouseIndexes(indexes: Option[JsonNode]): Vector[PruningEstimate] = {
    val entries = indexes match {
      case None => Vector.empty
      case Some(node) if node == null || node.isNull => Vector.empty
      case Some(node) if !node.isArray =>
        mappingError("ClickHouse Indexes must be an array")
      case Some(node) => node.elements().asScala.toVector
    }
    entries.flatMap { index =>
      val indexType = field(index, "Type").map(_.asText()).filter(_.nonEmpty)
        .getOrElse(mappingError("ClickHouse index entry is missing Type"))
      val counts = Vector(
        countPair(index, "Initial Parts", "Selected Parts", PartsUnit),
        countPair(index, "Initial Granules", "Selected Granules", GranulesUnit)
      ).flatten
      if (counts.isEmpty)
        mappingError(
          "ClickHouse index '" + indexType + "' is missing before/after counts")
      val keys = field(index, "Keys").filter(_.isArray)
        .map(_.elements().asScala.map(_.asText()).toVector).getOrElse(Vector.empty)
      counts.map { count =>
        PruningEstimate(
          kind =
            if (indexType.equalsIgnoreCase("Partition")) PartitionKind else IndexKind,
          name = field(index, "Name").map(_.asText()).filter(_.nonEmpty)
            .orElse(Some(indexType)),
          unit = count._3,
          before = count._1,
          after = count._2,
          keys = keys)
      }
    }
  }

  private def countPair(
    node: JsonNode,
    beforeField: String,
    afterField: String,
    unit: String
  ): Option[(Long, Long, String)] =
    for {
      before <- field(node, beforeField).map(longValue(_, beforeField))
      after <- field(node, afterField).map(longValue(_, afterField))
    } yield (before, after, unit)

  private[operations] def parseClickHouseEstimate(
    rows: Vector[Map[String, Any]]
  ): Vector[EstimateRow] =
    rows.map { row =>
      val normalized = row.map { case (key, value) =>
        key.toLowerCase(Locale.ROOT) -> value
      }
      val database = normalized.get("database").map(valueText)
        .filter(_.nonEmpty).getOrElse(mappingError(
          "ClickHouse EXPLAIN ESTIMATE is missing database"))
      val table = normalized.get("table").map(valueText)
        .filter(_.nonEmpty).getOrElse(mappingError(
          "ClickHouse EXPLAIN ESTIMATE is missing table"))
      val rows = normalized.get("rows").map(anyLong(_, "rows"))
        .getOrElse(mappingError("ClickHouse EXPLAIN ESTIMATE is missing rows"))
      EstimateRow(database, table, rows)
    }

  private[operations] def correlateClickHouseEstimates(
    scans: Vector[ScanEstimate],
    estimates: Vector[EstimateRow]
  ): Vector[ScanEstimate] = {
    val scanCounts = scans.flatMap(scanKey).groupMapReduce(identity)(_ => 1)(_ + _)
    val estimateGroups = estimates.groupBy(row =>
      normalizedKey(row.database, row.table))

    scans.map { scan =>
      scanKey(scan) match {
        case Some(key) if scanCounts.getOrElse(key, 0) == 1 &&
            estimateGroups.getOrElse(key, Vector.empty).size == 1 =>
          scan.copy(estimatedReadRows = Some(estimateGroups(key).head.rows))
        case Some(key) if scanCounts.getOrElse(key, 0) > 1 ||
            estimateGroups.getOrElse(key, Vector.empty).size > 1 =>
          scan.copy(limitations = appendLimitation(
            scan.limitations, ScanCorrelationUnavailable))
        case Some(_) =>
          scan.copy(limitations = appendLimitation(
            scan.limitations, ReadRowsUnavailable))
        case None => scan
      }
    }
  }

  private[operations] def parseDorisPlan(plan: String): QueryResourceEstimate = {
    val lines = plan.linesIterator.toVector
    val starts = lines.zipWithIndex.collect {
      case (DorisScanStart(id, _), index) => id -> index
    }
    val normalizedPlan = plan.toLowerCase(Locale.ROOT)
    val statisticsIncomplete = normalizedPlan.contains("planed with unknown column statistics") ||
      normalizedPlan.contains("planned with unknown column statistics")

    val scans = starts.zipWithIndex.map { case ((id, start), ordinal) =>
      val end = starts.lift(ordinal + 1).map(_._2).getOrElse(lines.size)
      val block = lines.slice(start, end)
      val tableMatch = block.collectFirst { case DorisTable(identity) =>
        splitIdentityAndAlias(identity)
      }.getOrElse(mappingError("Doris OLAP scan is missing its table identity"))
      val (database, table) = parseQualified(tableMatch._1)
      if (table.isEmpty) mappingError("Doris OLAP scan is missing its table name")
      val alias = tableMatch._2.filterNot(value =>
        table.exists(_.equalsIgnoreCase(value)))
      val cardinality = if (statisticsIncomplete) None else {
        block.collectFirst { case Cardinality(value) => value }
          .flatMap(cardinalityValue)
      }
      val pruning = Vector.newBuilder[PruningEstimate]
      block.collectFirst { case Partitions(after, before) =>
        pruning += PruningEstimate(
          PartitionKind, None, PartitionsUnit,
          anyLong(before, "partitions before"),
          anyLong(after, "partitions after"))
      }
      block.collectFirst { case Tablets(after, before) =>
        pruning += PruningEstimate(
          TabletKind, None, TabletsUnit,
          anyLong(before, "tablets before"),
          anyLong(after, "tablets after"))
      }
      ScanEstimate(
        scanId = id,
        database = database,
        table = table,
        alias = alias,
        planCardinality = cardinality,
        pruning = pruning.result())
    }.toVector

    val rootCardinality = if (statisticsIncomplete) None else {
      dorisRootCardinality(lines)
    }
    QueryResourceEstimate(
      scans = uniqueScanIds(scans),
      planCardinality = rootCardinality,
      limitations =
        if (statisticsIncomplete) Seq(DorisStatisticsIncomplete) else Seq.empty)
  }

  private def parseJson(value: String): JsonNode = {
    try {
      var node = JsonUtils.mapper.readTree(value.trim)
      if (node != null && node.isTextual)
        node = JsonUtils.mapper.readTree(node.asText())
      if (node == null) mappingError("ClickHouse JSON plan is empty")
      node
    } catch {
      case NonFatal(_) => mappingError("ClickHouse JSON plan is invalid")
    }
  }

  private def field(node: JsonNode, name: String): Option[JsonNode] =
    node.fields().asScala.collectFirst {
      case entry if entry.getKey.equalsIgnoreCase(name) => entry.getValue
    }

  private def parseQualified(value: String): (Option[String], Option[String]) = {
    val parts = identifierParts(splitIdentityAndAlias(value)._1)
    if (parts.length >= 2)
      Some(parts(parts.length - 2)) -> Some(parts.last)
    else if (parts.length == 1 && parts.head.nonEmpty)
      None -> Some(parts.head)
    else None -> None
  }

  private def splitIdentityAndAlias(value: String): (String, Option[String]) = {
    val open = firstUnquoted(value, '(')
    if (open < 0) value.trim -> None
    else {
      val close = firstUnquoted(value, ')', open + 1)
      val alias =
        if (close > open) Option(value.substring(open + 1, close).trim)
          .filter(_.nonEmpty)
        else None
      value.substring(0, open).trim -> alias
    }
  }

  private def identifierParts(value: String): Vector[String] = {
    val parts = mutable.ArrayBuffer.empty[String]
    val current = new StringBuilder
    var quote: Char = 0
    var index = 0
    var done = false
    while (index < value.length && !done) {
      val character = value.charAt(index)
      if (quote != 0) {
        if (character == quote) {
          if (index + 1 < value.length && value.charAt(index + 1) == quote) {
            current += quote
            index += 1
          } else quote = 0
        } else current += character
      } else character match {
        case quoteChar if quoteChar == Backtick || quoteChar == '"' =>
          quote = quoteChar
        case '.' =>
          parts += current.result().trim
          current.clear()
        case ',' => done = true
        case whitespace if whitespace.isWhitespace => done = true
        case other => current += other
      }
      index += 1
    }
    if (current.nonEmpty || parts.nonEmpty) parts += current.result().trim
    parts.toVector.filter(_.nonEmpty)
  }

  private def firstUnquoted(value: String, target: Char, start: Int = 0): Int = {
    var quote: Char = 0
    var index = start
    while (index < value.length) {
      val character = value.charAt(index)
      if (quote != 0) {
        if (character == quote) {
          if (index + 1 < value.length && value.charAt(index + 1) == quote)
            index += 1
          else quote = 0
        }
      } else if (character == Backtick || character == '"') quote = character
      else if (character == target) return index
      index += 1
    }
    -1
  }

  private def queryTreeIdentifier(
    text: String
  ): Option[(String, String, Option[String])] = {
    val prefix = """^IDENTIFIER id:\s*(\d+),\s*(.*)$""".r
    text match {
      case prefix(id, attributes) =>
        queryTreeAttribute(attributes, "identifier")
          .map(value => (id, value, queryTreeAttribute(attributes, "alias")))
      case _ => None
    }
  }

  private def queryTreeAttribute(text: String, name: String): Option[String] = {
    val pattern = ("(?:^|,\\s*)" + java.util.regex.Pattern.quote(name) +
      ":\\s*([^,]+)").r
    pattern.findFirstMatchIn(text).map(_.group(1).trim).filter(_.nonEmpty)
  }

  private def dorisRootCardinality(lines: Vector[String]): Option[Long] = {
    val fragment = lines.indexWhere(_.trim == "PLAN FRAGMENT 0")
    if (fragment < 0) return None
    val root = lines.zipWithIndex.collectFirst {
      case (DorisPlanNode(_), index) if index > fragment => index
    }
    root.flatMap { start =>
      val nextNode = lines.zipWithIndex.collectFirst {
        case (DorisPlanNode(_), index) if index > start => index
        case (line, index) if index > start && line.trim.startsWith("PLAN FRAGMENT") => index
      }.getOrElse(lines.size)
      lines.slice(start, nextNode).collectFirst {
        case Cardinality(value) => value
      }.flatMap(cardinalityValue)
    }
  }

  private def cardinalityValue(value: String): Option[Long] =
    try {
      val parsed = BigInt(value.trim)
      if (parsed < 0) None else Some(checkedLong(parsed, "cardinality"))
    } catch {
      case NonFatal(_) => mappingError("Invalid integer value for 'cardinality'")
    }

  private def uniqueScanIds(scans: Vector[ScanEstimate]): Vector[ScanEstimate] = {
    val counts = mutable.HashMap.empty[String, Int]
    scans.map { scan =>
      val seen = counts.getOrElse(scan.scanId, 0)
      counts.update(scan.scanId, seen + 1)
      if (seen == 0) scan else scan.copy(scanId = scan.scanId + "-" + seen)
    }
  }

  private def scanKey(scan: ScanEstimate): Option[String] =
    for {
      database <- scan.database
      table <- scan.table
    } yield normalizedKey(database, table)

  private def normalizedKey(database: String, table: String): String =
    database.toLowerCase(Locale.ROOT) + "." + table.toLowerCase(Locale.ROOT)

  private def appendLimitation(values: Seq[String], value: String): Seq[String] =
    if (values.contains(value)) values else values :+ value

  private def longValue(node: JsonNode, fieldName: String): Long =
    if (node.isIntegralNumber) checkedLong(BigInt(node.bigIntegerValue()), fieldName)
    else anyLong(node.asText(), fieldName)

  private def anyLong(value: Any, fieldName: String): Long =
    try checkedLong(BigInt(value.toString.trim), fieldName)
    catch {
      case NonFatal(_) => mappingError("Invalid integer value for '" + fieldName + "'")
    }

  private def checkedLong(value: BigInt, fieldName: String): Long =
    if (value.isValidLong && value >= 0) value.longValue
    else mappingError("Invalid integer value for '" + fieldName + "'")

  private def valueText(value: Any): String =
    Option(value).map(_.toString).getOrElse("")

  private def mappingError(message: String): Nothing =
    throw new IllegalStateException(message)
}
