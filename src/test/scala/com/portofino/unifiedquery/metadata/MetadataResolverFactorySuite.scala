package com.portofino.unifiedquery.metadata

import org.scalatest.funsuite.AnyFunSuite
import com.portofino.unifiedquery.config.HiveConfig

import scala.jdk.CollectionConverters._

class MetadataResolverFactorySuite extends AnyFunSuite {

  private final class StubProvider(
    override val source: MetadataSource,
    override val engine: String,
    catalog: String
  ) extends MetadataProvider {
    var closed = false

    override def listCatalogs(): Seq[CatalogMetadata] =
      Seq(CatalogMetadata(catalog, "RELATIONAL", engine))

    override def listSchemas(
      requestedCatalog: String,
      includeSystemSchemas: Boolean
    ): Seq[SchemaMetadata] = Seq(SchemaMetadata(requestedCatalog, "app"))

    override def listTables(
      requestedCatalog: String,
      schema: String
    ): Seq[TableMetadata] = Seq.empty

    override def loadTable(
      requestedCatalog: String,
      schema: String,
      table: String
    ): TableMetadata = TableMetadata(requestedCatalog, schema, table)

    override def close(): Unit = closed = true
  }

  private def direct(engine: String, catalog: Option[String] = None): DirectMetadataConfig =
    DirectMetadataConfig(
      engine,
      "127.0.0.1",
      username = "database-user",
      password = "database-password",
      database = Some(if (engine == "postgresql") "postgres" else "default"),
      catalog = catalog)

  private val gravitino = GravitinoMetadataConfig(
    GravitinoConnection("127.0.0.1", 8090, "api-user", "api-password"),
    "lake")

  test("factory creates and owns every supported direct provider without a caller connection") {
    Seq("clickhouse", "doris", "mysql", "postgresql", "hive").foreach { engine =>
      val resolver = MetadataResolverFactory.newResolver(
        MetadataResolverConfig(DirectOnly, direct = Some(direct(engine))))
      try assert(resolver.config.direct.exists(_.engine == engine))
      finally resolver.close()
    }
  }

  test("factory uses the canonical engine name as the default direct catalog") {
    Seq(
      "doris-instance" -> "doris",
      "mysql-instance" -> "mysql",
      "postgresql-database" -> "postgresql").foreach { case (engine, expectedCatalog) =>
      val provider = new StubProvider(JdbcMetadataSource, expectedCatalog, expectedCatalog)
      val resolver = MetadataResolverFactory.assemble(
        MetadataResolverConfig(DirectOnly, direct = Some(direct(engine))),
        None,
        Some(provider))
      assert(resolver.listCatalogs().data.map(_.name) == Seq(expectedCatalog))
    }
  }

  test("factory assembly preserves an explicitly configured logical catalog") {
    val provider = new StubProvider(JdbcMetadataSource, "mysql", "logical")
    val resolver = MetadataResolverFactory.assemble(
      MetadataResolverConfig(DirectOnly, direct = Some(direct("mysql", Some("logical")))),
      None,
      Some(provider))

    assert(resolver.listCatalogs().data.map(_.name) == Seq("logical"))
    assert(resolver.listSchemas("logical").data.map(_.name) == Seq("app"))
  }

  test("factory rejects incomplete fallback configuration instead of silently downgrading") {
    val missingGravitino = MetadataResolverConfig(
      GravitinoThenDirect,
      direct = Some(direct("mysql")))
    val missingDirect = MetadataResolverConfig(
      GravitinoThenDirect,
      gravitino = Some(gravitino))

    Seq(missingGravitino, missingDirect).foreach { value =>
      val error = intercept[MetadataProviderException](MetadataResolverFactory.newResolver(value))
      assert(error.errorClass == MetadataInvalidConfigError)
    }
  }

  test("factory rejects unsupported engines before opening a pool") {
    val error = intercept[MetadataProviderException](
      MetadataResolverFactory.newResolver(MetadataResolverConfig(
        DirectOnly,
        direct = Some(direct("unsupported")))))

    assert(error.errorClass == MetadataInvalidConfigError)
  }

  test("factory validates direct and Gravitino endpoints") {
    val invalid = Seq(
      MetadataResolverConfig(DirectOnly, direct = Some(direct("mysql").copy(host = ""))),
      MetadataResolverConfig(DirectOnly, direct = Some(direct("mysql").copy(port = 70000))),
      MetadataResolverConfig(DirectOnly, direct = Some(direct("mysql").copy(catalog = Some("invalid catalog")))),
      MetadataResolverConfig(
        GravitinoOnly,
        gravitino = Some(gravitino.copy(connection = gravitino.connection.copy(port = 0)))),
      MetadataResolverConfig(
        GravitinoOnly,
        gravitino = Some(gravitino.copy(connection = GravitinoConnection.fromUri("https://gravitino:0")))),
      MetadataResolverConfig(
        GravitinoOnly,
        gravitino = Some(gravitino.copy(connection = GravitinoConnection.fromUri("https://gravitino:")))),
      MetadataResolverConfig(GravitinoOnly, gravitino = Some(gravitino.copy(metalake = " "))))

    invalid.foreach { value =>
      val error = intercept[MetadataProviderException](MetadataResolverFactory.newResolver(value))
      assert(error.errorClass == MetadataInvalidConfigError)
    }
  }

  test("resolver configuration rejects unknown nested fields") {
    val error = intercept[MetadataProviderException](MetadataResolverConfig.fromMap(Map(
      "mode" -> "DIRECT_ONLY",
      "direct" -> Map[String, AnyRef](
        "engine" -> "mysql",
        "host" -> "database",
        "unknownField" -> "typo").asJava)))
    assert(error.errorClass == MetadataInvalidConfigError)

    val tlsError = intercept[MetadataProviderException](MetadataResolverConfig.fromMap(Map(
      "mode" -> "DIRECT_ONLY",
      "direct" -> Map[String, AnyRef](
        "engine" -> "hive",
        "host" -> "hive",
        "sslTrustStore" -> "/secure/truststore.jks").asJava)))
    assert(tlsError.errorClass == MetadataInvalidConfigError)
  }

  test("resolver-only mapping rejects unrelated root sections") {
    val error = intercept[MetadataProviderException](MetadataResolverConfig.fromResolverMap(Map(
      "metadata" -> Map[String, AnyRef](
        "mode" -> "DIRECT_ONLY",
        "direct" -> Map[String, AnyRef]("engine" -> "mysql", "host" -> "database").asJava).asJava,
      "database" -> Map[String, AnyRef]("host" -> "database").asJava)))
    assert(error.errorClass == MetadataInvalidConfigError)

    val config = MetadataResolverConfig.fromApplicationMap(Map(
      "metadata" -> Map[String, AnyRef](
        "mode" -> "DIRECT_ONLY",
        "direct" -> Map[String, AnyRef]("engine" -> "mysql", "host" -> "database").asJava).asJava,
      "database" -> Map[String, AnyRef]("host" -> "database").asJava))
    assert(config.mode == DirectOnly)
  }

  test("resolver configuration preserves the Gravitino HTTP timeout") {
    val config = MetadataResolverConfig.fromMap(Map(
      "mode" -> "GRAVITINO_ONLY",
      "gravitino" -> Map[String, AnyRef](
        "connection" -> Map[String, AnyRef](
          "host" -> "gravitino",
          "port" -> Int.box(8090),
          "httpTimeoutSeconds" -> Int.box(23)).asJava,
        "metalake" -> "lake").asJava))

    assert(config.gravitino.get.connection.httpTimeoutSeconds == 23)
  }

  test("resolver configuration accepts URI and structured Hive timeout forms") {
    val config = MetadataResolverConfig.fromMap(Map(
      "mode" -> "DIRECT_ONLY",
      "direct" -> Map[String, AnyRef](
        "engine" -> "hive",
        "host" -> "hive",
        "connectTimeoutSeconds" -> Int.box(2),
        "operationTimeoutSeconds" -> Int.box(11)).asJava))
    assert(config.direct.get.connectTimeoutSeconds.contains(2))
    assert(config.direct.get.effectiveOperationTimeoutSeconds.contains(11))

    val uriConfig = MetadataResolverConfig.fromMap(Map(
      "mode" -> "GRAVITINO_ONLY",
      "gravitino" -> Map[String, AnyRef](
        "connection" -> Map[String, AnyRef](
          "uri" -> "https://gravitino.example/prefix",
          "httpTimeoutSeconds" -> Int.box(23)).asJava,
        "metalake" -> "lake").asJava))
    assert(uriConfig.gravitino.get.connection.uri.contains("https://gravitino.example/prefix"))
  }

  test("structured Hive direct configuration preserves explicit transport options") {
    val config = MetadataResolverConfig.fromMap(Map(
      "mode" -> "DIRECT_ONLY",
      "direct" -> Map[String, AnyRef](
        "engine" -> "hive",
        "host" -> "hive",
        "username" -> "hive-user",
        "password" -> "secret",
        "authMechanism" -> "NOSASL",
        "transportMode" -> "http",
        "httpPath" -> "gateway/cliservice",
        "queryTimeoutSeconds" -> Int.box(11)).asJava))

    val direct = config.direct.get
    assert(direct.authMechanism.contains("NOSASL"))
    assert(direct.transportMode.contains("http"))
    assert(direct.httpPath.contains("gateway/cliservice"))
    assert(direct.queryTimeoutSeconds.contains(11))
  }

  test("zero Hive connection timeout keeps the pool default") {
    val base = HiveConfig("hive", "10000", "reader", "secret")
    assert(HiveConfig.withMetadataConnectionTimeout(base, Some(0)) eq base)
  }

  test("assembled fallback resolver uses the same public API as direct and Gravitino modes") {
    val primary = new StubProvider(GravitinoMetadataSource, "gravitino", "logical")
    val fallback = new StubProvider(JdbcMetadataSource, "mysql", "logical")
    val resolver = MetadataResolverFactory.assemble(
      MetadataResolverConfig(
        GravitinoThenDirect,
        direct = Some(direct("mysql", Some("logical"))),
        gravitino = Some(gravitino)),
      Some(primary),
      Some(fallback))

    assert(resolver.listCatalogs().source == GravitinoMetadataSource)
    assert(resolver.listSchemas("logical").source == GravitinoMetadataSource)
    assert(resolver.listTables("logical", "app").source == GravitinoMetadataSource)
    assert(resolver.loadTable("logical", "app", "events").source == GravitinoMetadataSource)
  }
}
