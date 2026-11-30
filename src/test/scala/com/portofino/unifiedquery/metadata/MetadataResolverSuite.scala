package com.portofino.unifiedquery.metadata

import org.scalatest.funsuite.AnyFunSuite

import java.sql.SQLException
import scala.collection.mutable
import scala.jdk.CollectionConverters._

class MetadataResolverSuite extends AnyFunSuite {

  private final class FakeProvider(
    override val source: MetadataSource,
    override val engine: String,
    catalogs: Seq[String] = Seq("cat"),
    schemas: Seq[String] = Seq("system", "analytics")
  ) extends MetadataProvider {
    val calls: mutable.ListBuffer[String] = mutable.ListBuffer.empty
    var failure: Option[MetadataProviderException] = None
    var closeCount = 0

    private def perform[T](name: String)(value: => T): T = {
      calls += name
      failure.foreach(error => throw error)
      value
    }

    override def listCatalogs(): Seq[CatalogMetadata] = perform("catalogs") {
      catalogs.map(CatalogMetadata(_, "RELATIONAL", engine))
    }

    override def listSchemas(
      catalog: String,
      includeSystemSchemas: Boolean
    ): Seq[SchemaMetadata] = perform(s"schemas:$catalog:$includeSystemSchemas") {
      schemas.filter(name => includeSystemSchemas || name != "system")
        .map(SchemaMetadata(catalog, _))
    }

    override def listTables(catalog: String, schema: String): Seq[TableMetadata] =
      perform(s"tables:$catalog:$schema") {
        Seq(TableMetadata(catalog, schema, "z_table"), TableMetadata(catalog, schema, "a_table"))
      }

    override def loadTable(catalog: String, schema: String, table: String): TableMetadata =
      perform(s"table:$catalog:$schema:$table") {
        TableMetadata(
          catalog,
          schema,
          table,
          columns = Seq(
            ColumnMetadata("second", "string", nullable = true, ordinalPosition = 2),
            ColumnMetadata("first", "long", nullable = false, ordinalPosition = 1)))
      }

    override def listPartitions(
      catalog: String,
      schema: String,
      table: String,
      maxPartitions: Int
    ): Seq[PartitionMetadata] = perform(s"partitions:$catalog:$schema:$table:$maxPartitions") {
      Seq(PartitionMetadata("z_partition"), PartitionMetadata("a_partition"))
    }

    override def getCatalogProperties(catalog: String): Map[String, String] =
      perform(s"properties:$catalog") { Map("engine" -> engine) }

    override def listDatabasePrivileges(catalog: String): Seq[DatabasePrivilegeMetadata] =
      perform(s"privileges:$catalog") {
        Seq(DatabasePrivilegeMetadata(catalog, "analytics", canSelect = Some(true)))
      }

    override def close(): Unit = closeCount += 1
  }

  private val directConfig = DirectMetadataConfig(
    engine = "mysql",
    host = "database",
    port = 3306,
    username = "user",
    password = "password",
    database = Some("app"),
    catalog = Some("cat"))

  private val gravitinoConfig = GravitinoMetadataConfig(
    GravitinoConnection("gravitino", 8090, "api-user", "api-password"),
    "metalake")

  private def config(
    mode: FallbackStrategy,
    direct: Option[DirectMetadataConfig] = Some(directConfig),
    gravitino: Option[GravitinoMetadataConfig] = Some(gravitinoConfig)
  ): MetadataResolverConfig = MetadataResolverConfig(mode, direct, gravitino)

  private def resolver(
    mode: FallbackStrategy,
    primary: Option[MetadataProvider],
    direct: Option[MetadataProvider],
    directValue: Option[DirectMetadataConfig] = Some(directConfig)
  ): MetadataResolver = MetadataResolverFactory.assemble(
    config(mode, directValue, if (mode == DirectOnly) None else Some(gravitinoConfig)),
    primary,
    direct)

  test("direct resolver exposes the complete drill-down API and forwards the system flag") {
    val provider = new FakeProvider(JdbcMetadataSource, "mysql")
    val subject = resolver(DirectOnly, None, Some(provider))

    assert(subject.listCatalogs().data.map(_.name) == Seq("cat"))
    assert(subject.listSchemas("cat").data.map(_.name) == Seq("analytics", "system"))
    assert(subject.listSchemas("cat", includeSystemSchemas = false).data.map(_.name) == Seq("analytics"))
    assert(subject.listTables("cat", "analytics").data.map(_.name) == Seq("a_table", "z_table"))
    assert(subject.loadTable("cat", "analytics", "a_table").data.name == "a_table")
    assert(subject.listColumns("cat", "analytics", "a_table").data.map(_.name) == Seq("first", "second"))
    assert(subject.getCatalogProperties("cat").data == Map("engine" -> "mysql"))
    assert(subject.listDatabasePrivileges("cat").data.head.canSelect.contains(true))
    assert(subject.listSchemas("cat").source == JdbcMetadataSource)
    assert(!subject.listSchemas("cat").fallback)
    assert(provider.calls.contains("schemas:cat:true"))
    assert(provider.calls.contains("schemas:cat:false"))
  }

  test("metadata error classification follows structured SQL evidence through wrappers") {
    val permission = MetadataErrors.classify(
      new RuntimeException("wrapped", new SQLException("denied", "42501")))
    assert(permission.errorClass == MetadataPermissionError)

    val notFound = MetadataErrors.classify(
      new RuntimeException("wrapped", new SQLException("missing", "42S02")))
    assert(notFound.errorClass == MetadataNotFoundError)

    val timeout = MetadataErrors.classify(
      new RuntimeException("wrapped", new java.net.SocketTimeoutException("timed out")))
    assert(timeout.errorClass == MetadataTimeoutError)
  }

  test("metadata error messages redact generic sensitive assignments") {
    val error = MetadataErrors.classify(
      new RuntimeException("request failed: password=secret token=query-secret"))
    assert(!error.getMessage.contains("secret"))
    assert(!error.getMessage.contains("query-secret"))
  }

  test("ClickHouse JDBC errors retain nested server code and sanitized detail") {
    val cause = new com.github.housepower.exception.ClickHouseSQLException(62, "Syntax error password=secret")
    val error = MetadataErrors.classify(new RuntimeException("wrapped", cause))
    assert(error.getMessage.contains("Code: 62"))
    assert(error.getMessage.contains("Syntax error"))
    assert(!error.getMessage.contains("secret"))
    assert(error.getCause.getCause eq cause)
  }

  test("direct resolver assigns the canonical engine catalog when catalog is omitted") {
    val provider = new FakeProvider(JdbcMetadataSource, "mysql", catalogs = Seq("mysql"))
    val direct = directConfig.copy(catalog = None)
    val subject = resolver(DirectOnly, None, Some(provider), Some(direct))

    assert(subject.listCatalogs().data.map(_.name) == Seq("mysql"))
    assert(subject.listSchemas("mysql").data.nonEmpty)
    val error = intercept[MetadataProviderException](subject.listSchemas("cat"))
    assert(error.errorClass == MetadataNotFoundError)
  }

  test("Gravitino-only lists all catalogs and routes the requested catalog") {
    val primary = new FakeProvider(
      GravitinoMetadataSource,
      "gravitino",
      catalogs = Seq("z_catalog", "a_catalog"))
    val subject = resolver(GravitinoOnly, Some(primary), None, directValue = None)

    assert(subject.listCatalogs().data.map(_.name) == Seq("a_catalog", "z_catalog"))
    val result = subject.listSchemas("z_catalog", includeSystemSchemas = false)
    assert(result.source == GravitinoMetadataSource)
    assert(result.data.map(_.catalog).distinct == Seq("z_catalog"))
    assert(primary.calls.contains("schemas:z_catalog:false"))
  }

  test("Gravitino-then-direct listCatalogs returns only the bound logical catalog") {
    val primary = new FakeProvider(
      GravitinoMetadataSource,
      "gravitino",
      catalogs = Seq("other", "cat"))
    val direct = new FakeProvider(JdbcMetadataSource, "mysql")
    val subject = resolver(GravitinoThenDirect, Some(primary), Some(direct))

    val result = subject.listCatalogs()
    assert(result.data.map(_.name) == Seq("cat"))
    assert(result.source == GravitinoMetadataSource)
    assert(!result.fallback)
    assert(direct.calls.isEmpty)
  }

  test("transient Gravitino failures fall back for catalogs and drill-down operations") {
    val primary = new FakeProvider(GravitinoMetadataSource, "gravitino")
    primary.failure = Some(new MetadataProviderException(MetadataUnavailableError, "offline"))
    val direct = new FakeProvider(JdbcMetadataSource, "mysql")
    val subject = resolver(GravitinoThenDirect, Some(primary), Some(direct))

    val catalogs = subject.listCatalogs()
    assert(catalogs.data.map(_.name) == Seq("cat"))
    assert(catalogs.source == JdbcMetadataSource && catalogs.fallback)
    assert(catalogs.fallbackReason.exists(_.startsWith("UNAVAILABLE")))

    val schemas = subject.listSchemas("cat", includeSystemSchemas = false)
    assert(schemas.data.map(_.name) == Seq("analytics"))
    assert(schemas.source == JdbcMetadataSource && schemas.fallback)
    assert(direct.calls.contains("schemas:cat:false"))
  }

  test("ListPartitions uses only Gravitino and validates the maximum") {
    val primary = new FakeProvider(GravitinoMetadataSource, "gravitino")
    val direct = new FakeProvider(JdbcMetadataSource, "mysql")
    val subject = resolver(GravitinoThenDirect, Some(primary), Some(direct))

    val result = subject.listPartitions("cat", "analytics", "events", 10)
    assert(result.data.map(_.name) == Seq("a_partition", "z_partition"))
    assert(result.source == GravitinoMetadataSource)
    assert(!result.fallback)
    assert(direct.calls.isEmpty)

    val invalid = intercept[MetadataProviderException] {
      subject.listPartitions("cat", "analytics", "events", 0)
    }
    assert(invalid.errorClass == MetadataInvalidRequestError)
  }

  test("ListPartitions never falls back after a transient Gravitino failure") {
    val primary = new FakeProvider(GravitinoMetadataSource, "gravitino")
    primary.failure = Some(new MetadataProviderException(MetadataUnavailableError, "offline"))
    val direct = new FakeProvider(JdbcMetadataSource, "mysql")
    val subject = resolver(GravitinoThenDirect, Some(primary), Some(direct))

    val error = intercept[MetadataProviderException] {
      subject.listPartitions("cat", "analytics", "events", 10)
    }
    assert(error.errorClass == MetadataUnavailableError)
    assert(primary.calls.contains("partitions:cat:analytics:events:10"))
    assert(direct.calls.isEmpty)
  }

  test("not found and authentication errors never fall back") {
    Seq(MetadataNotFoundError, MetadataAuthenticationError).foreach { errorClass =>
      val primary = new FakeProvider(GravitinoMetadataSource, "gravitino")
      primary.failure = Some(new MetadataProviderException(errorClass, "primary failure"))
      val direct = new FakeProvider(JdbcMetadataSource, "mysql")
      val subject = resolver(GravitinoThenDirect, Some(primary), Some(direct))

      val error = intercept[MetadataProviderException](subject.listSchemas("cat"))
      assert(error.errorClass == errorClass)
      assert(direct.calls.isEmpty)
    }
  }

  test("missing bound Gravitino catalog returns not found instead of falling back") {
    val primary = new FakeProvider(
      GravitinoMetadataSource,
      "gravitino",
      catalogs = Seq("other"))
    val direct = new FakeProvider(JdbcMetadataSource, "mysql")
    val subject = resolver(GravitinoThenDirect, Some(primary), Some(direct))

    val error = intercept[MetadataProviderException](subject.listCatalogs())
    assert(error.errorClass == MetadataNotFoundError)
    assert(direct.calls.isEmpty)
  }

  test("dual failure preserves both classified errors") {
    val primary = new FakeProvider(GravitinoMetadataSource, "gravitino")
    primary.failure = Some(new MetadataProviderException(MetadataUnavailableError, "offline"))
    val direct = new FakeProvider(JdbcMetadataSource, "mysql")
    direct.failure = Some(new MetadataProviderException(MetadataPermissionError, "denied"))
    val subject = resolver(GravitinoThenDirect, Some(primary), Some(direct))

    val error = intercept[MetadataProviderException](subject.listSchemas("cat"))
    assert(error.errorClass == MetadataPermissionError)
    assert(error.getMessage.contains("UNAVAILABLE"))
    assert(error.getMessage.contains("PERMISSION"))
    assert(error.getMessage.contains("offline"))
    assert(error.getMessage.contains("denied"))
    assert(error.getSuppressed.toSeq.exists {
      case value: MetadataProviderException => value.errorClass == MetadataUnavailableError
      case _ => false
    })
  }

  test("dual failure redacts database URLs, DSNs and authorization headers") {
    val cases = Seq(
      "postgres://alice:secret_uri@db.example/test" -> "secret_uri",
      "mysql://alice:secret_mysql@db.example/test" -> "secret_mysql",
      "alice:secret_dsn@tcp(db.example:3306)/test" -> "secret_dsn",
      "password='secret spaced value'" -> "secret spaced value",
      "Authorization: Bearer secret_bearer" -> "secret_bearer")
    cases.foreach { case (message, secret) =>
      val primary = new FakeProvider(GravitinoMetadataSource, "gravitino")
      primary.failure = Some(new MetadataProviderException(MetadataUnavailableError, "primary unavailable"))
      val direct = new FakeProvider(JdbcMetadataSource, "mysql")
      direct.failure = Some(new MetadataProviderException(MetadataUnknownError, message))
      val error = intercept[MetadataProviderException] {
        resolver(GravitinoThenDirect, Some(primary), Some(direct)).listSchemas("cat")
      }
      assert(error.errorClass == MetadataUnknownError)
      assert(!error.getMessage.contains(secret) && error.getMessage.contains("***"))
    }
  }

  test("mode and provider configuration is validated without silent downgrade") {
    val invalid = Seq(
      MetadataResolverConfig(DirectOnly),
      MetadataResolverConfig(GravitinoOnly),
      MetadataResolverConfig(GravitinoThenDirect, Some(directConfig), None),
      MetadataResolverConfig(GravitinoThenDirect, None, Some(gravitinoConfig)))
    invalid.foreach { value =>
      assert(intercept[MetadataProviderException](MetadataResolverConfig.validate(value))
        .errorClass == MetadataInvalidConfigError)
    }

    val mismatch = new FakeProvider(JdbcMetadataSource, "postgresql")
    val mismatchError = intercept[MetadataProviderException](
      resolver(DirectOnly, None, Some(mismatch)))
    assert(mismatchError.errorClass == MetadataInvalidConfigError)
  }

  test("structured mapping carries direct and Gravitino credentials and has no tenant layer") {
    val mapped = MetadataResolverConfig.fromMap(Map(
      "mode" -> "GRAVITINO_THEN_DIRECT",
      "direct" -> Map[String, AnyRef](
        "engine" -> "mysql",
        "host" -> "database",
        "port" -> Int.box(3306),
        "username" -> "db-user",
        "password" -> "db-password",
        "database" -> "app",
        "catalog" -> "logical").asJava,
      "gravitino" -> Map[String, AnyRef](
        "connection" -> Map[String, AnyRef](
          "host" -> "gravitino",
          "port" -> Int.box(8090),
          "username" -> "api-user",
          "password" -> "api-password").asJava,
        "metalake" -> "lake").asJava))

    assert(mapped.direct.exists(_.username == "db-user"))
    assert(mapped.direct.flatMap(_.catalog).contains("logical"))
    assert(mapped.gravitino.exists(_.connection.username == "api-user"))
    assert(mapped.gravitino.exists(_.metalake == "lake"))
    assert(!mapped.toString.contains("db-password"))
    assert(!mapped.toString.contains("api-password"))
  }

  test("system schema rules are aligned for every supported engine") {
    val system = Seq(
      "clickhouse" -> Seq("system", "information_schema", "_temporary_and_external_tables"),
      "doris" -> Seq("information_schema", "mysql", "__internal_schema"),
      "mysql" -> Seq("information_schema", "mysql", "performance_schema", "sys"),
      "postgresql" -> Seq(
        "information_schema", "pg_catalog", "pg_toast", "pg_temp_3", "pg_toast_9", "pg_extension_schema"),
      "hive" -> Seq("sys", "information_schema"))
    system.foreach { case (engine, schemas) =>
      schemas.foreach(name => assert(SystemSchemaRules.isSystem(engine, name), s"$engine:$name"))
      assert(!SystemSchemaRules.isSystem(engine, "analytics"))
    }
  }

  test("resolver close is idempotent and closes both providers once") {
    val primary = new FakeProvider(GravitinoMetadataSource, "gravitino")
    val direct = new FakeProvider(JdbcMetadataSource, "mysql")
    val subject = resolver(GravitinoThenDirect, Some(primary), Some(direct))

    subject.close()
    subject.close()
    assert(primary.closeCount == 1)
    assert(direct.closeCount == 1)
  }
}
