package com.portofino.unifiedquery.metadata

import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite

@DoNotDiscover
class ClickHouseAuthenticationErrorIT extends AnyFunSuite {
  test("direct resolver preserves ClickHouse authentication error details") {
    val port = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_PORT", cancel("compatibility fixture port not configured")).toInt
    val host = sys.env.getOrElse("UQ_CLICKHOUSE_COMPAT_HOST", "127.0.0.1")
    val error = intercept[MetadataProviderException] {
      val resolver = MetadataResolverFactory.newResolver(MetadataResolverConfig(
        DirectOnly, direct = Some(DirectMetadataConfig("clickhouse", host, port, "uq_nonexistent_metadata_user",
          database = Some("default"), catalog = Some("catalog")))))
      try resolver.listSchemas("catalog") finally resolver.close()
    }
    assert(error.getMessage.contains("516"))
    assert(error.getMessage.toLowerCase(java.util.Locale.ROOT).contains("authentication"))
    assert(error.getCause != null)
  }
}
