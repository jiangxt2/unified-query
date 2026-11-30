package com.portofino.unifiedquery.metadata

import com.portofino.unifiedquery.config.GravitinoConfig
import com.portofino.unifiedquery.connector.GravitinoClient
import org.scalatest.{DoNotDiscover, Tag}
import org.scalatest.funsuite.AnyFunSuite

@DoNotDiscover
class LakehouseMetadataIT extends AnyFunSuite {

  test("real Gravitino Lakehouse catalogs satisfy the read-only metadata contract", Tag("integration")) {
    val uri = sys.env.getOrElse("GRAVITINO_URI", "").trim
    val metalake = sys.env.getOrElse("GRAVITINO_METALAKE", "").trim
    val username = sys.env.getOrElse("GRAVITINO_USERNAME", "")
    val password = sys.env.getOrElse("GRAVITINO_PASSWORD", "")
    val targetDefinitions = Seq(
      ("GRAVITINO_LAKEHOUSE_GENERIC_CATALOG", "GRAVITINO_LAKEHOUSE_GENERIC_SCHEMA",
        "GRAVITINO_LAKEHOUSE_GENERIC_TABLE", "lakehouse-generic", "lance"),
      ("GRAVITINO_LAKEHOUSE_ICEBERG_CATALOG", "GRAVITINO_LAKEHOUSE_ICEBERG_SCHEMA",
        "GRAVITINO_LAKEHOUSE_ICEBERG_TABLE", "lakehouse-iceberg", "")
    )
    val targets = targetDefinitions.flatMap { case (catalogEnv, schemaEnv, tableEnv, provider, format) =>
      for {
        catalog <- sys.env.get(catalogEnv)
        schema <- sys.env.get(schemaEnv)
        table <- sys.env.get(tableEnv)
      } yield (catalogEnv, catalog.trim, schema.trim, table.trim, provider, format)
    }
    if (uri.isEmpty || metalake.isEmpty || targets.size != 2 || targets.exists {
      case (_, catalog, schema, table, _, _) => Seq(catalog, schema, table).exists(_.isEmpty)
    }) {
      cancel("set Gravitino URI, metalake, and both Lakehouse catalog/schema/table variables to run this real IT")
    }

    val client = new GravitinoClient(
      uri,
      metalake,
      if (username.nonEmpty) Some(username) else None,
      if (username.nonEmpty) Some(password) else None,
      30
    )
    targets.foreach { case (_, catalog, schema, table, expectedProvider, requiredFormat) =>
      assertCatalog(client, metalake, catalog, schema, table, expectedProvider, requiredFormat)
    }
  }

  private def assertCatalog(
    client: GravitinoClient,
    metalake: String,
    catalog: String,
    schema: String,
    table: String,
    expectedProvider: String,
    requiredFormat: String
  ): Unit = {
    val catalogInfo = client.loadCatalogTyped(catalog)
    assert(catalogInfo.catalogType.equalsIgnoreCase("RELATIONAL"))
    assert(catalogInfo.provider.equalsIgnoreCase(expectedProvider))

    val provider = new GravitinoMetadataProvider(client)
    val allSchemas = provider.listSchemas(catalog, includeSystemSchemas = true)
    val visibleSchemas = provider.listSchemas(catalog, includeSystemSchemas = false)
    assert(allSchemas.map(_.name).toSet == visibleSchemas.map(_.name).toSet)
    assert(visibleSchemas.nonEmpty)

    val privileges = provider.listDatabasePrivileges(catalog)
    assert(privileges.map(_.name).toSet == visibleSchemas.map(_.name).toSet)
    assert(privileges.forall(value =>
      value.canSelect.isEmpty && value.canInsert.isEmpty && value.canUpdate.isEmpty &&
        value.canDelete.isEmpty && value.canCreateTable.isEmpty &&
        value.canCreateDistributedTable.isEmpty))

    assert(visibleSchemas.exists(_.name == schema))
    val tables = provider.listTables(catalog, schema)
    assert(tables.exists(_.name == table))
    val loaded = provider.loadTable(catalog, schema, table)
    if (requiredFormat.nonEmpty) {
      assert(loaded.storageFormat.exists(_.equalsIgnoreCase(requiredFormat)))
      assert(loaded.properties.get("format").exists(_.equalsIgnoreCase(requiredFormat)))
    }
    if (expectedProvider == "lakehouse-iceberg") {
      loaded.properties.get("format").foreach(value => assert(value.toLowerCase.startsWith("iceberg")))
    }
    assert(loaded.columns.nonEmpty)
    assert(!loaded.properties.keys.exists(key =>
      Seq("password", "secret", "token", "accesskey", "credential").exists(key.toLowerCase.contains)))

    try {
      val partitions = provider.listPartitions(catalog, loaded.schema, loaded.name, 10)
      if (requiredFormat.equalsIgnoreCase("lance")) assert(partitions.isEmpty)
    } catch {
      case error: MetadataProviderException =>
        assert(error.errorClass == MetadataUnavailableError)
    }

    val resolver = MetadataResolverFactory.newResolver(MetadataResolverConfig(
      GravitinoOnly,
      gravitino = Some(GravitinoMetadataConfig(
        GravitinoConnection.fromUri(
          sys.env.getOrElse("GRAVITINO_URI", ""),
          username = sys.env.getOrElse("GRAVITINO_USERNAME", ""),
          password = sys.env.getOrElse("GRAVITINO_PASSWORD", ""),
          httpTimeoutSeconds = 30),
        metalake))))
    try {
      val result = resolver.listSchemas(catalog, includeSystemSchemas = false)
      assert(result.source == GravitinoMetadataSource)
      assert(!result.fallback)
      assert(result.data.map(_.name).toSet == visibleSchemas.map(_.name).toSet)
    } finally resolver.close()
  }
}
