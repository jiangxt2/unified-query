package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.{BaseIT, UQContainers}
import org.scalatest.{DoNotDiscover, Tag}

@DoNotDiscover
class MetadataFallbackIT extends BaseIT {
  test("real Gravitino outage falls back to every configured direct metadata engine",
    Tag("integration")) {
    val infrastructure = UQContainers.getInstance()
    val gravitino = GravitinoMetadataConfig(
      GravitinoConnection(
        infrastructure.getGravitinoHost,
        infrastructure.getGravitinoPort),
      "it_test_metalake")
    val direct = Seq(
      DirectMetadataConfig(
        "clickhouse",
        infrastructure.getClickHouseHost,
        infrastructure.getClickHouseNativePort,
        UQContainers.CLICKHOUSE_USER,
        UQContainers.CLICKHOUSE_PASSWORD,
        Some("default"),
        Some("doris")) -> "test",
      DirectMetadataConfig(
        "doris",
        infrastructure.getDorisHost,
        infrastructure.getDorisPort,
        UQContainers.DORIS_USER,
        UQContainers.DORIS_PASSWORD,
        Some(UQContainers.DORIS_DATABASE),
        Some("doris")) -> UQContainers.DORIS_DATABASE,
      DirectMetadataConfig(
        "mysql",
        infrastructure.getMySQLHost,
        infrastructure.getMySQLPort,
        UQContainers.MYSQL_USER,
        UQContainers.MYSQL_PASSWORD,
        Some(UQContainers.MYSQL_DATABASE),
        Some("doris")) -> UQContainers.MYSQL_DATABASE,
      DirectMetadataConfig(
        "postgresql",
        infrastructure.getPostgreSQLHost,
        infrastructure.getPostgreSQLPort,
        UQContainers.POSTGRESQL_USER,
        UQContainers.POSTGRESQL_PASSWORD,
        Some(UQContainers.POSTGRESQL_DATABASE),
        Some("doris")) -> "public")

    val resolvers = direct.map { case (connection, expectedSchema) =>
      MetadataResolverFactory.newResolver(MetadataResolverConfig(
        GravitinoThenDirect,
        Some(connection),
        Some(gravitino))) -> expectedSchema
    }
    val directResolvers = direct.map { case (connection, expectedSchema) =>
      (connection.engine, MetadataResolverFactory.newResolver(MetadataResolverConfig(
        DirectOnly,
        Some(connection))), expectedSchema)
    }
    val notFound = MetadataResolverFactory.newResolver(MetadataResolverConfig(
      GravitinoThenDirect,
      Some(direct.head._1.copy(catalog = Some("uq_missing_catalog"))),
      Some(gravitino)))
    try {
      val notFoundError = intercept[MetadataProviderException] {
        notFound.listSchemas("uq_missing_catalog")
      }
      assert(notFoundError.errorClass == MetadataNotFoundError)

      resolvers.foreach { case (resolver, _) =>
        val catalogs = resolver.listCatalogs()
        assert(catalogs.source == GravitinoMetadataSource)
        assert(!catalogs.fallback)
        assert(catalogs.data.map(_.name) == Seq("doris"))
        val healthy = resolver.listSchemas("doris")
        assert(healthy.source == GravitinoMetadataSource)
        assert(!healthy.fallback)
      }
      val gravitinoWithoutSystem = resolvers.head._1
        .listSchemas("doris", includeSystemSchemas = false)
      assert(!gravitinoWithoutSystem.data.exists(schema =>
        isSystemSchema("doris", schema.name)))

      directResolvers.foreach { case (engine, resolver, expectedSchema) =>
        val catalogs = resolver.listCatalogs()
        assert(catalogs.source == JdbcMetadataSource)
        assert(!catalogs.fallback)
        assert(catalogs.data.map(_.name) == Seq("doris"), engine)
        val defaultSchemas = resolver.listSchemas("doris")
        val explicitSystem = resolver.listSchemas("doris", includeSystemSchemas = true)
        assert(defaultSchemas.data == explicitSystem.data, engine)
        assert(defaultSchemas.data.exists(schema => isSystemSchema(engine, schema.name)), engine)
        val withoutSystem = resolver.listSchemas("doris", includeSystemSchemas = false)
        assert(withoutSystem.data.exists(_.name == expectedSchema), engine)
        assert(!withoutSystem.data.exists(schema => isSystemSchema(engine, schema.name)), engine)
      }

      // This suite is deliberately last in AllIT: the upstream image does not
      // support restarting the same Gravitino process.
      infrastructure.stopGravitinoForTest()
      resolvers.foreach { case (resolver, expectedSchema) =>
        val catalogs = resolver.listCatalogs()
        assert(catalogs.source == JdbcMetadataSource)
        assert(catalogs.fallback)
        assert(catalogs.data.map(_.name) == Seq("doris"))
        val fallback = resolver.listSchemas("doris")
        assert(fallback.source == JdbcMetadataSource)
        assert(fallback.fallback)
        assert(fallback.data.exists(_.name == expectedSchema))
        assert(fallback.fallbackReason.nonEmpty)
      }
    } finally {
      notFound.close()
      resolvers.foreach(_._1.close())
      directResolvers.foreach(_._2.close())
    }
  }

  private def isSystemSchema(engine: String, name: String): Boolean = {
    val normalized = name.toLowerCase(java.util.Locale.ROOT)
    engine match {
      case "clickhouse" =>
        Set("system", "information_schema", "_temporary_and_external_tables").contains(normalized)
      case "doris" => Set("information_schema", "mysql", "__internal_schema")
        .contains(normalized)
      case "mysql" => Set("information_schema", "mysql", "performance_schema", "sys")
        .contains(normalized)
      case "postgresql" =>
        normalized == "information_schema" || normalized.startsWith("pg_")
      case "hive" => Set("sys", "information_schema").contains(normalized)
      case _ => false
    }
  }
}
