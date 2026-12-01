package com.portofino.unifiedquery.operations

import java.sql.Types
import javax.sql.rowset.{RowSetMetaDataImpl, RowSetProvider}
import org.scalatest.funsuite.AnyFunSuite

class TableOperationsHiveSuite extends AnyFunSuite {
  test("Hive table lookup ignores pattern matches with different names") {
    def rows(names: Seq[String]) = {
      val result = RowSetProvider.newFactory().createCachedRowSet()
      val metadata = new RowSetMetaDataImpl()
      metadata.setColumnCount(1)
      metadata.setColumnName(1, "tab_name")
      metadata.setColumnType(1, Types.VARCHAR)
      result.setMetaData(metadata)
      names.foreach { name =>
        result.moveToInsertRow()
        result.updateString(1, name)
        result.insertRow()
        result.moveToCurrentRow()
      }
      result.beforeFirst()
      result
    }

    assert(!TableOperations.hiveTableExists(rows(Seq("userXevents")), "user_events"))
    assert(TableOperations.hiveTableExists(rows(Seq("userXevents", "user_events")), "user_events"))
    assert(TableOperations.hiveTableExists(rows(Seq("user_events")), "USER_EVENTS"))
    assert(!TableOperations.hiveTableExists(rows(Seq.empty), "user_events"))
  }
}
