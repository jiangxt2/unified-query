package com.portofino.unifiedquery

import com.portofino.unifiedquery.connector.{ClickHouseMetadataClientSuite, ConnectionPoolIT, ConnectionPoolSuite, GravitinoClientSuite}
import com.portofino.unifiedquery.metadata.{DorisMetadataCompatibilityIT, LakehouseMetadataIT, MetadataFallbackIT}
import com.portofino.unifiedquery.operations.{BatchInsertIT, ClickHouseQueryResourceEstimateIT, ConcurrencyIT, DdlIT, DorisQueryResourceEstimateIT, InsertOperationsSuite, QueryOperationsSuite, RelationalEnginesIT, RoaringBitmapIT, StreamingIT, TableOperationsSuite, WorkflowIT}
import com.portofino.unifiedquery.utils.{EngineUtilsJavaSuite, EngineUtilsSuite}
import org.scalatest.{DoNotDiscover, Suites}

/**
 * Integration test aggregation entry point.
 * Run the aggregate suite with mvn test -Pintegration.
 *
 * Most IT classes reuse the Testcontainers services managed by UQContainers.
 *
 * Register new IT classes in Suites below to prevent silent omission.
 */
@DoNotDiscover
class AllIT extends Suites(
  new WorkflowIT,
  new ConcurrencyIT,
  new RoaringBitmapIT,
  new ConnectionPoolIT,
  new StreamingIT,
  new DdlIT,
  new BatchInsertIT,
  new RelationalEnginesIT,
  new ConnectionPoolSuite,
  new QueryOperationsSuite,
  new ClickHouseQueryResourceEstimateIT,
  new DorisQueryResourceEstimateIT,
  new TableOperationsSuite,
  new InsertOperationsSuite,
  new EngineUtilsSuite,
  new EngineUtilsJavaSuite,
  new ClickHouseMetadataClientSuite,
  new GravitinoClientSuite,
  new LakehouseMetadataIT,
  new DorisMetadataCompatibilityIT,
  new MetadataFallbackIT
)
