package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.connector.ClickHouseMetadataClientSuite
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite

import java.util.Properties

/** Uses an explicitly supplied isolated ClickHouse compatibility fixture. */
@DoNotDiscover
class ClickHouseLegacyCompatibilityIT extends AnyFunSuite {
  test("direct resolver preserves granted and denied database privileges") {
    val port = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_PORT", cancel("compatibility fixture port not configured")).toInt
    val host = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_HOST", "127.0.0.1")
    val properties = new Properties()
    properties.setProperty("user", sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_ADMIN_USER", "default"))
    properties.setProperty("password", sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_ADMIN_PASSWORD", ""))
    val admin = new com.github.housepower.jdbc.ClickHouseDriver()
      .connect(s"jdbc:clickhouse://$host:$port/default", properties)
    try {
      val supported = ClickHouseMetadataClientSuite.checkGrantSupported(admin)
      assert(supported != sys.env.get("UQ_CLICKHOUSE_COMPAT_LEGACY").contains("1"))
    } finally admin.close()
    val resolver = MetadataResolverFactory.newResolver(MetadataResolverConfig(
      DirectOnly, direct = Some(DirectMetadataConfig("clickhouse", host, port, "uq_metadata_compat_granted", "",
        Some("default"), Some("catalog")))))
    try {
      val privilege = resolver.listDatabasePrivileges("catalog").data.find(_.name == "uq_metadata_compat_probe").get
      if (sys.env.get("UQ_CLICKHOUSE_COMPAT_LEGACY").contains("1")) {
        assert(Seq(privilege.canSelect, privilege.canInsert, privilege.canCreateTable).forall(_.isEmpty))
      } else {
        assert(privilege.canSelect.contains(true))
        assert(privilege.canInsert.contains(false))
        assert(privilege.canCreateTable.contains(true))
      }
    } finally resolver.close()
  }

  test("direct resolver reads metadata with SHOW-only permissions") {
    val port = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_PORT", cancel("compatibility fixture port not configured")).toInt
    val host = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_HOST", "127.0.0.1")
    val user = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_USER", "uq_metadata_compat_show")
    val password = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_PASSWORD", "")
    val resolver = MetadataResolverFactory.newResolver(MetadataResolverConfig(
      DirectOnly, direct = Some(DirectMetadataConfig("clickhouse", host, port, user, password,
        Some("default"), Some("catalog")))))
    val schema = "uq_metadata_compat_probe"
    try {
      assert(resolver.listSchemas("catalog").data.exists(_.name == schema))
      val tables = resolver.listTables("catalog", schema).data.map(table => table.name -> table).toMap
      assert(tables.keySet.contains("events") && tables.keySet.contains("events_view"))
      assert(tables("events").comment == "metadata fixture")
      val columns = resolver.loadTable("catalog", schema, "events").data.columns
      assert(columns.map(_.name) == Seq("ts", "id", "status", "tags"))
      assert(columns.head.isPrimaryKey && !columns(1).isPrimaryKey)
      assert(columns.head.comment == "timestamp")
      assert(columns(2).nullable && columns(2).defaultValue.contains("'new'"))
      assert(resolver.listColumns("catalog", schema, "events").data.size == 4)
      val privilege = resolver.listDatabasePrivileges("catalog").data.find(_.name == schema).get
      val values = Seq(privilege.canSelect, privilege.canInsert, privilege.canUpdate,
        privilege.canDelete, privilege.canCreateTable, privilege.canCreateDistributedTable)
      if (sys.env.get("UQ_CLICKHOUSE_COMPAT_LEGACY").contains("1")) assert(values.forall(_.isEmpty))
      else assert(values.forall(_.contains(false)))
    } finally resolver.close()
  }
}
