package com.portofino.unifiedquery.metadata

import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite

import scala.util.Using

class DorisNativeCatalogIT extends AnyFunSuite {
  test("Doris native catalogs preserve visibility, exact lookup, and logical routing", Tag("integration")) {
    if (!sys.env.contains("UQ_DORIS_CATALOG_IT_PORT") && !sys.env.contains("UQ_DORIS_CATALOG_IT_PASSWORD"))
      cancel("Doris native catalogs use the shared doris_catalog_runner fixture")
    val port = sys.env("UQ_DORIS_CATALOG_IT_PORT").toInt
    val password = sys.env("UQ_DORIS_CATALOG_IT_PASSWORD")
    def resolver(username: String, secret: String): MetadataResolver =
      MetadataResolverFactory.newResolver(MetadataResolverConfig(DirectOnly, Some(
        DirectMetadataConfig("doris", "127.0.0.1", port, username, secret, catalog = Some("logical_doris")))))

    Using.resource(resolver("root", "")) { admin =>
      Using.resource(resolver("uq_catalog_reader", password)) { reader =>
        val table = "customer_profile"
        val catalogs = admin.listDorisCatalogs().data.map(item => item.name -> item.catalogType).toMap
        assert(catalogs("internal") == "internal")
        assert(admin.findDorisTables("internal", table, Some("test")).data.matches.map(_.name) == Seq(table))
        assert(admin.listCatalogs().data.map(_.name) == Seq("logical_doris"))
        assert(admin.listSchemas("logical_doris").data.exists(_.name == "test"))
        assert(admin.listTables("logical_doris", "test").data.map(_.name) == Seq(table))

        Seq(("hive_lake", "hms", "hive"), ("iceberg_lake", "iceberg", "ice")).foreach {
          case (catalog, kind, prefix) =>
            val ads = s"${prefix}_ads"
            val dwd = s"${prefix}_dwd"
            assert(catalogs(catalog) == kind)
            assert(admin.listDorisDatabases(catalog).data.map(_.name).containsSlice(Seq(ads, dwd)))
            assert(admin.listDorisTables(catalog, ads).data.map(_.name) == Seq(table, "customerxprofile"))
            val all = admin.findDorisTables(catalog, table).data
            assert(all.matches == Seq(ads, dwd).map { database =>
              DorisTableReference(catalog, database, table, s"`$catalog`.`$database`.`$table`")
            })
            assert(!all.truncated)
            assert(admin.findDorisTables(catalog, table, Some(ads)).data.matches == all.matches.take(1))
            assert(admin.findDorisTables(catalog, table, None, 1).data ==
              DorisTableLookup(all.matches.take(1), truncated = true))
            assert(reader.findDorisTables(catalog, table).data ==
              DorisTableLookup(all.matches.takeRight(1), truncated = false))
            assert(reader.findDorisTables(catalog, "missing").data == DorisTableLookup(Nil, truncated = false))
        }
        intercept[MetadataProviderException] {
          admin.findDorisTables("unknown_native_catalog", table)
        }
      }
    }
  }
}
