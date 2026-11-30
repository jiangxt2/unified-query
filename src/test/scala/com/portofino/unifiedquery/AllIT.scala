package com.portofino.unifiedquery

import com.portofino.unifiedquery.connector.{ClickHouseMetadataClientSuite, ConnectionPoolIT, ConnectionPoolSuite, GravitinoClientSuite}
import com.portofino.unifiedquery.metadata.{DorisMetadataCompatibilityIT, LakehouseMetadataIT, MetadataFallbackIT}
import com.portofino.unifiedquery.operations.{BatchInsertIT, ClickHouseQueryResourceEstimateIT, ConcurrencyIT, DdlIT, DorisQueryResourceEstimateIT, InsertOperationsSuite, QueryOperationsSuite, RelationalEnginesIT, RoaringBitmapIT, StreamingIT, TableOperationsSuite, WorkflowIT}
import com.portofino.unifiedquery.utils.{EngineUtilsJavaSuite, EngineUtilsSuite}
import org.scalatest.{DoNotDiscover, Suites}

/**
 * IT 测试聚合入口。
 * 运行所有集成测试：mvn test -Pintegration
 *
 * 每个 IT 类继承自 BaseIT，并复用 UQContainers 管理的 Testcontainers 服务。
 *
 * ⚠️ 新增 IT 类时必须在下方 Suites 构造参数中注册，否则测试将静默跳过。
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
