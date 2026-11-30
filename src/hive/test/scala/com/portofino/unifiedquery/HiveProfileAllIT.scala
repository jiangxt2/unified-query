package com.portofino.unifiedquery

import com.portofino.unifiedquery.metadata.HiveServer2MetadataIT
import com.portofino.unifiedquery.operations.HiveServer2IT
import org.scalatest.{BeforeAndAfterAll, Suites}

class HiveProfileAllIT extends Suites(new HiveServer2IT, new HiveServer2MetadataIT)
  with BeforeAndAfterAll {
  private val infrastructure = UQHiveContainer.getInstance()

  override def beforeAll(): Unit = {
    infrastructure.start()
    super.beforeAll()
  }

  override def afterAll(): Unit = {
    try super.afterAll()
    finally infrastructure.close()
  }
}
