package com.portofino.unifiedquery.metadata

import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite

@DoNotDiscover
class ClickHouseKeywordIdentifiersIT extends AnyFunSuite {
  test("keyword database and table names retain direct metadata behavior") {
    val port = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_PORT", cancel("compatibility fixture port not configured")).toInt
    val host = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_HOST", "127.0.0.1")
    val user = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_USER", "uq_metadata_compat_show")
    val password = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_PASSWORD", "")
    val resolver = MetadataResolverFactory.newResolver(MetadataResolverConfig(
      DirectOnly, direct = Some(DirectMetadataConfig("clickhouse", host, port, user, password,
        Some("default"), Some("catalog")))))
    val schema = "uq_timeout_authentication"
    try {
      Seq("timeout_events", "authentication_events").foreach { name =>
        assert(resolver.loadTable("catalog", schema, name).data.columns.map(_.name) == Seq("id"))
      }
      val privilege = resolver.listDatabasePrivileges("catalog").data.find(_.name == schema).get
      if (sys.env.get("UQ_CLICKHOUSE_COMPAT_LEGACY").contains("1")) assert(privilege.canSelect.isEmpty)
      else assert(privilege.canSelect.contains(false))
    } finally resolver.close()
  }
}
