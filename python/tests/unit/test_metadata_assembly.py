from __future__ import annotations

import pytest

from unified_query_api.metadata import (
    CatalogMetadata,
    DirectMetadataConfig,
    ErrorClass,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    HiveServer2MetadataProvider,
    MetadataProvider,
    MetadataProviderError,
    MetadataSource,
    ResolverConfig,
    SchemaMetadata,
    assembly,
    new_resolver,
)


class StubProvider(MetadataProvider):
    def __init__(self, source: MetadataSource, engine: str, catalog: str = "cat") -> None:
        self._source = source
        self._engine = engine
        self.catalog = catalog
        self.closed = 0

    @property
    def source(self) -> MetadataSource:
        return self._source

    @property
    def engine(self) -> str:
        return self._engine

    def list_catalogs(self) -> list[CatalogMetadata]:
        return [CatalogMetadata(self.catalog, provider=self.engine)]

    def list_schemas(
        self,
        catalog: str,
        include_system_schemas: bool = True,
    ) -> list[SchemaMetadata]:
        return [SchemaMetadata(catalog, "application")]

    def list_tables(self, catalog: str, schema: str):
        return []

    def load_table(self, catalog: str, schema: str, table: str):
        raise AssertionError("not used")

    def close(self) -> None:
        self.closed += 1


def test_new_resolver_creates_every_supported_direct_engine_from_structured_config():
    for engine in ("clickhouse", "doris", "mysql", "postgresql", "hive"):
        resolver = new_resolver(
            ResolverConfig(
                FallbackStrategy.DIRECT_ONLY,
                direct=DirectMetadataConfig(
                    engine=engine,
                    host="database",
                    username="reader",
                    password="secret",
                ),
            )
        )
        resolver.close()


@pytest.mark.parametrize(
    ("engine", "port", "database"),
    [
        ("clickhouse", 9000, "default"),
        ("doris", 9030, "information_schema"),
        ("mysql", 3306, "information_schema"),
        ("postgresql", 5432, "postgres"),
        ("hive", 10000, "default"),
    ],
)
def test_normalize_direct_applies_engine_defaults(engine, port, database):
    normalized = assembly._normalize_direct(DirectMetadataConfig(engine, "database"))
    assert normalized.engine == engine
    assert normalized.catalog == engine
    assert normalized.port == port
    assert normalized.database == database


@pytest.mark.parametrize(
    ("alias", "canonical", "port"),
    [
        ("doris-instance", "doris", 9030),
        ("mysql-instance", "mysql", 3306),
        ("postgresql-database", "postgresql", 5432),
    ],
)
def test_normalize_direct_preserves_supported_compatibility_aliases(alias, canonical, port):
    normalized = assembly._normalize_direct(DirectMetadataConfig(alias, "database"))
    assert normalized.engine == canonical
    assert normalized.catalog == canonical
    assert normalized.port == port


def test_normalize_direct_preserves_explicit_connection_values():
    config = DirectMetadataConfig(
        engine="mysql",
        host="10.0.0.8",
        port=13306,
        username="reader",
        password="secret",
        database="application",
        catalog="sales",
    )
    assert assembly._normalize_direct(config) == config


def test_clickhouse_direct_provider_uses_native_default_endpoint():
    provider = assembly._direct_provider(DirectMetadataConfig("clickhouse", "database"))
    try:
        assert provider.delegate.client.config.port == 9000
        assert provider.delegate.client.config.is_native_protocol
    finally:
        provider.close()


def test_hive_direct_provider_is_hiveserver2_and_uses_username():
    provider = assembly._direct_provider(
        DirectMetadataConfig(
            engine="hive",
            host="hive",
            port=10000,
            username="hive-user",
            password="secret",
            database="default",
            catalog="hive_catalog",
        )
    )
    try:
        assert isinstance(provider.delegate, HiveServer2MetadataProvider)
        assert provider.delegate.connector.config.username == "hive-user"
        assert provider.delegate.connector.config.auth_mechanism == "PLAIN"
        assert provider.list_catalogs() == [
            CatalogMetadata(
                "hive_catalog",
                "RELATIONAL",
                "hive",
                {"engine": "hive", "database": "default", "metadataTransport": "hiveserver2"},
            )
        ]
    finally:
        provider.close()


def test_hive_direct_provider_honors_explicit_transport_options():
    provider = assembly._direct_provider(
        DirectMetadataConfig(
            engine="hive",
            host="hive",
            username="hive-user",
            password="secret",
            auth_mechanism="NOSASL",
            transport_mode="http",
            http_path="gateway/cliservice",
            connect_timeout=7,
            query_timeout=11,
        )
    )
    try:
        config = provider.delegate.connector.config
        assert config.auth_mechanism == "NOSASL"
        assert config.transport_mode == "http"
        assert config.http_path == "gateway/cliservice"
        assert config.connect_timeout == 7
        assert config.query_timeout == 11
    finally:
        provider.close()


def test_new_resolver_accepts_gravitino_username(monkeypatch):
    captured = {}

    class FakeClient:
        def __init__(self, config):
            captured["config"] = config

        def close(self):
            return None

    monkeypatch.setattr(assembly, "GravitinoClient", FakeClient)
    monkeypatch.setattr(
        assembly,
        "GravitinoMetadataProvider",
        lambda client: StubProvider(MetadataSource.GRAVITINO, "gravitino"),
    )
    resolver = new_resolver(
        ResolverConfig(
            FallbackStrategy.GRAVITINO_ONLY,
            gravitino=GravitinoMetadataConfig(
                GravitinoConnection("gravitino", 8090, "api-user", "api-secret", 23),
                "lake",
            ),
        )
    )
    try:
        assert captured["config"].username == "api-user"
        assert captured["config"].password == "api-secret"
        assert captured["config"].metalake == "lake"
        assert captured["config"].http_timeout_seconds == 23
    finally:
        resolver.close()


def test_new_resolver_closes_gravitino_provider_when_direct_creation_fails(monkeypatch):
    primary = StubProvider(MetadataSource.GRAVITINO, "gravitino")

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    monkeypatch.setattr(assembly, "GravitinoClient", FakeClient)
    monkeypatch.setattr(assembly, "GravitinoMetadataProvider", lambda client: primary)

    def fail_direct(_config):
        raise RuntimeError("direct construction failed")

    monkeypatch.setattr(assembly, "_direct_provider", fail_direct)

    with pytest.raises(RuntimeError, match="direct construction failed"):
        new_resolver(
            ResolverConfig(
                FallbackStrategy.GRAVITINO_THEN_DIRECT,
                direct=DirectMetadataConfig("mysql", "database"),
                gravitino=GravitinoMetadataConfig(
                    GravitinoConnection("gravitino", 8090),
                    "lake",
                ),
            )
        )

    assert primary.closed == 1


def test_fallback_mode_requires_both_configs():
    with pytest.raises(MetadataProviderError) as direct_only:
        ResolverConfig(
            FallbackStrategy.GRAVITINO_THEN_DIRECT,
            direct=DirectMetadataConfig("mysql", "database"),
        )
    assert direct_only.value.error_class == ErrorClass.INVALID_CONFIG

    with pytest.raises(MetadataProviderError) as gravitino_only:
        ResolverConfig(
            FallbackStrategy.GRAVITINO_THEN_DIRECT,
            gravitino=GravitinoMetadataConfig(
                GravitinoConnection("gravitino", 8090),
                "lake",
            ),
        )
    assert gravitino_only.value.error_class == ErrorClass.INVALID_CONFIG


def test_internal_assembly_seam_routes_and_closes_provider_once():
    direct = StubProvider(MetadataSource.JDBC, "mysql")
    resolver = assembly._assemble(
        ResolverConfig(
            FallbackStrategy.DIRECT_ONLY,
            direct=DirectMetadataConfig("mysql", "database", catalog="cat"),
        ),
        None,
        direct,
    )
    assert resolver.list_schemas("cat").data == [SchemaMetadata("cat", "application")]
    resolver.close()
    resolver.close()
    assert direct.closed == 1
