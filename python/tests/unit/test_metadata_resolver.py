from __future__ import annotations

import json
from dataclasses import asdict, fields

import pytest

from unified_query_api.connectors.gravitino_client import GravitinoClient
from unified_query_api.core.config import GravitinoConfig
from unified_query_api.metadata import (
    CatalogMetadata,
    ColumnMetadata,
    DatabasePrivilegeMetadata,
    DirectMetadataConfig,
    ErrorClass,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    MetadataProvider,
    MetadataProviderError,
    MetadataResolver,
    MetadataSource,
    PartitionMetadata,
    ResolverConfig,
    SchemaMetadata,
    TableMetadata,
)
from unified_query_api.metadata.direct import GravitinoMetadataProvider
from unified_query_api.metadata.provider import is_system_schema


class FakeProvider(MetadataProvider):
    def __init__(
        self,
        source: MetadataSource,
        engine: str,
        *,
        prefix: str = "",
        catalogs: list[CatalogMetadata] | None = None,
    ) -> None:
        self._source = source
        self._engine = engine
        self.prefix = prefix
        self.catalogs = catalogs
        self.failure: MetadataProviderError | None = None
        self.calls = 0
        self.closes = 0
        self.last_catalog: str | None = None
        self.last_include_system: bool | None = None
        self.partitions = [PartitionMetadata("day=2026-08-08")]

    @property
    def source(self) -> MetadataSource:
        return self._source

    @property
    def engine(self) -> str:
        return self._engine

    def _invoke(self, value):
        self.calls += 1
        if self.failure is not None:
            raise self.failure
        return value

    def list_catalogs(self) -> list[CatalogMetadata]:
        values = self.catalogs if self.catalogs is not None else [CatalogMetadata("cat")]
        return self._invoke(list(values))

    def list_schemas(
        self,
        catalog: str,
        include_system_schemas: bool = True,
    ) -> list[SchemaMetadata]:
        self.last_catalog = catalog
        self.last_include_system = include_system_schemas
        return self._invoke(
            [
                SchemaMetadata(catalog, f"{self.prefix}schema_b"),
                SchemaMetadata(catalog, f"{self.prefix}schema_a"),
            ]
        )

    def list_tables(self, catalog: str, schema: str) -> list[TableMetadata]:
        return self._invoke(
            [
                TableMetadata(catalog, schema, "table_b"),
                TableMetadata(catalog, schema, "table_a"),
            ]
        )

    def load_table(self, catalog: str, schema: str, table: str) -> TableMetadata:
        return self._invoke(
            TableMetadata(
                catalog,
                schema,
                table,
                columns=(
                    ColumnMetadata("second", "string", True, ordinal_position=2),
                    ColumnMetadata("first", "integer", False, ordinal_position=1),
                ),
            )
        )

    def list_partitions(
        self,
        catalog: str,
        schema: str,
        table: str,
        max_partitions: int,
    ) -> list[PartitionMetadata]:
        return self._invoke(self.partitions[:max_partitions])

    def get_catalog_properties(self, catalog: str) -> dict[str, str]:
        return self._invoke({"engine": self.engine})

    def list_database_privileges(self, catalog: str) -> list[DatabasePrivilegeMetadata]:
        return self._invoke([DatabasePrivilegeMetadata(catalog, "schema", can_select=True)])

    def close(self) -> None:
        self.closes += 1


def direct_config(
    mode: FallbackStrategy = FallbackStrategy.DIRECT_ONLY,
    *,
    engine: str = "mysql",
    catalog: str = "cat",
) -> ResolverConfig:
    direct = DirectMetadataConfig(
        engine=engine,
        host="database",
        username="reader",
        password="secret",
        database="application",
        catalog=catalog,
    )
    gravitino = GravitinoMetadataConfig(
        GravitinoConnection("gravitino", 8090, "api-user", "api-secret"),
        "lake",
    )
    return ResolverConfig(
        mode,
        direct=None if mode == FallbackStrategy.GRAVITINO_ONLY else direct,
        gravitino=None if mode == FallbackStrategy.DIRECT_ONLY else gravitino,
    )


def test_config_loads_structured_mapping_and_environment(monkeypatch):
    document = {
        "metadata": {
            "mode": "GRAVITINO_THEN_DIRECT",
            "direct": {
                "catalog": "sales",
                "engine": "mysql",
                "host": "database",
                "port": 3306,
                "username": "reader",
                "password": "secret",
                "database": "application",
            },
            "gravitino": {
                "connection": {
                    "host": "gravitino",
                    "port": 8090,
                    "username": "api-user",
                    "password": "api-secret",
                },
                "metalake": "lake",
            },
        }
    }
    config = ResolverConfig.from_mapping(document)
    assert config.mode == FallbackStrategy.GRAVITINO_THEN_DIRECT
    assert config.direct == DirectMetadataConfig("mysql", "database", 3306, "reader", "secret", "application", "sales")
    assert config.gravitino.connection.username == "api-user"

    monkeypatch.setenv("UQ_METADATA_CONFIG", json.dumps(document))
    assert ResolverConfig.from_env() == config


def test_config_parses_gravitino_http_timeout_seconds():
    config = ResolverConfig.from_mapping(
        {
            "metadata": {
                "mode": "GRAVITINO_ONLY",
                "gravitino": {
                    "connection": {
                        "host": "gravitino",
                        "port": 8090,
                        "httpTimeoutSeconds": 23,
                    },
                    "metalake": "lake",
                },
            }
        }
    )

    assert config.gravitino.connection.http_timeout_seconds == 23


def test_config_accepts_gravitino_uri_and_hive_timeout_seconds():
    config = ResolverConfig.from_mapping(
        {
            "metadata": {
                "mode": "GRAVITINO_THEN_DIRECT",
                "direct": {
                    "engine": "hive",
                    "host": "hive",
                    "connectTimeoutSeconds": 2,
                    "operationTimeoutSeconds": 11,
                },
                "gravitino": {
                    "connection": {
                        "uri": "https://gravitino.example/prefix",
                        "httpTimeoutSeconds": 23,
                    },
                    "metalake": "lake",
                },
            }
        }
    )

    assert config.direct.connect_timeout == 2
    assert config.direct.query_timeout == 11
    assert config.gravitino.connection.uri == "https://gravitino.example/prefix"


@pytest.mark.parametrize("uri", ["http://[", "http://host:"])
def test_config_rejects_malformed_gravitino_uri_as_invalid_config(uri):
    with pytest.raises(MetadataProviderError) as captured:
        ResolverConfig.from_mapping(
            {
                "metadata": {
                    "mode": "GRAVITINO_ONLY",
                    "gravitino": {
                        "connection": {"uri": uri},
                        "metalake": "lake",
                    },
                }
            }
        )
    assert captured.value.error_class == ErrorClass.INVALID_CONFIG


@pytest.mark.parametrize(
    "error, expected",
    [
        (ConnectionError("connection reset"), ErrorClass.NETWORK),
        (TimeoutError("timed out"), ErrorClass.TIMEOUT),
    ],
)
def test_error_classification_uses_structured_transport_evidence(error, expected):
    from unified_query_api.metadata.provider import classify_error

    assert classify_error(error).error_class == expected


def test_error_message_redacts_generic_sensitive_assignments():
    from unified_query_api.metadata.provider import classify_error

    error = classify_error(RuntimeError("request failed: password=secret token=query-secret"))
    assert "secret" not in str(error)
    assert "query-secret" not in str(error)


def test_resolver_only_mapping_rejects_unrelated_root_sections():
    document = {
        "metadata": {"mode": "DIRECT_ONLY", "direct": {"engine": "mysql", "host": "db"}},
        "database": {"host": "db"},
    }

    with pytest.raises(MetadataProviderError) as captured:
        ResolverConfig.from_mapping(document)
    assert captured.value.error_class == ErrorClass.INVALID_CONFIG

    config = ResolverConfig.from_application_mapping(document)
    assert config.mode == FallbackStrategy.DIRECT_ONLY


@pytest.mark.parametrize(
    "document",
    [
        {"metadata": {"mode": "DIRECT_ONLY", "direct": {"engine": "mysql", "host": "db", "typo": True}}},
        {"metadata": {"mode": "DIRECT_ONLY", "direct": {"engine": "hive", "host": "hive", "caFile": "ca.pem"}}},
        {"metadata": {"mode": "DIRECT_ONLY", "direct": {"engine": "mysql", "host": "db"}, "typo": True}},
        {
            "metadata": {
                "mode": "GRAVITINO_ONLY",
                "gravitino": {
                    "connection": {"host": "gravitino", "port": 8090, "typo": True},
                    "metalake": "lake",
                },
            }
        },
    ],
)
def test_config_rejects_unknown_fields(document):
    with pytest.raises(MetadataProviderError) as captured:
        ResolverConfig.from_mapping(document)
    assert captured.value.error_class == ErrorClass.INVALID_CONFIG


@pytest.mark.parametrize(
    ("config", "message"),
    [
        (
            lambda: ResolverConfig(FallbackStrategy.DIRECT_ONLY),
            "DIRECT_ONLY requires direct metadata configuration",
        ),
        (
            lambda: ResolverConfig(FallbackStrategy.GRAVITINO_ONLY),
            "GRAVITINO_ONLY requires Gravitino metadata configuration",
        ),
        (
            lambda: ResolverConfig(
                FallbackStrategy.GRAVITINO_THEN_DIRECT,
                direct=DirectMetadataConfig("mysql", "database"),
            ),
            "GRAVITINO_THEN_DIRECT requires both direct and Gravitino metadata configuration",
        ),
        (
            lambda: ResolverConfig(
                FallbackStrategy.DIRECT_ONLY,
                direct=DirectMetadataConfig("unsupported", "database"),
            ),
            "unsupported direct metadata engine",
        ),
        (
            lambda: ResolverConfig(
                FallbackStrategy.DIRECT_ONLY,
                direct=DirectMetadataConfig("mysql", "database", 70000),
            ),
            "direct metadata port",
        ),
        (
            lambda: ResolverConfig(
                FallbackStrategy.DIRECT_ONLY,
                direct=DirectMetadataConfig("mysql", "database", catalog="invalid catalog"),
            ),
            "catalog must not contain whitespace",
        ),
    ],
)
def test_config_validation_fails_fast(config, message):
    with pytest.raises(MetadataProviderError, match=message) as captured:
        config()
    assert captured.value.error_class == ErrorClass.INVALID_CONFIG


def test_list_catalogs_has_mode_specific_semantics():
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    direct_resolver = MetadataResolver(direct_config(), None, direct)
    direct_result = direct_resolver.list_catalogs()
    assert [item.name for item in direct_result.data] == ["cat"]
    assert direct_result.source == MetadataSource.JDBC

    primary = FakeProvider(
        MetadataSource.GRAVITINO,
        "gravitino",
        catalogs=[CatalogMetadata("z"), CatalogMetadata("cat"), CatalogMetadata("a")],
    )
    gravitino_resolver = MetadataResolver(
        direct_config(FallbackStrategy.GRAVITINO_ONLY),
        primary,
        None,
    )
    assert [item.name for item in gravitino_resolver.list_catalogs().data] == ["a", "cat", "z"]

    fallback_resolver = MetadataResolver(
        direct_config(FallbackStrategy.GRAVITINO_THEN_DIRECT),
        primary,
        direct,
    )
    assert [item.name for item in fallback_resolver.list_catalogs().data] == ["cat"]

    primary.failure = MetadataProviderError(ErrorClass.NETWORK, "offline")
    fallback = fallback_resolver.list_catalogs()
    assert fallback.fallback is True
    assert fallback.source == MetadataSource.JDBC
    assert fallback.fallback_reason == "NETWORK: Gravitino metadata request failed"


def test_list_catalogs_missing_bound_catalog_fails_closed():
    primary = FakeProvider(
        MetadataSource.GRAVITINO,
        "gravitino",
        catalogs=[CatalogMetadata("other")],
    )
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    resolver = MetadataResolver(
        direct_config(FallbackStrategy.GRAVITINO_THEN_DIRECT),
        primary,
        direct,
    )

    with pytest.raises(MetadataProviderError) as captured:
        resolver.list_catalogs()
    assert captured.value.error_class == ErrorClass.NOT_FOUND
    assert direct.calls == 0


def test_list_schemas_defaults_to_system_inclusion_and_forwards_false():
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    resolver = MetadataResolver(direct_config(), None, direct)

    default_result = resolver.list_schemas("cat")
    assert [item.name for item in default_result.data] == ["schema_a", "schema_b"]
    assert direct.last_include_system is True

    resolver.list_schemas("cat", False)
    assert direct.last_include_system is False


@pytest.mark.parametrize(
    "error_class",
    [
        ErrorClass.NETWORK,
        ErrorClass.TIMEOUT,
        ErrorClass.UNAVAILABLE,
        ErrorClass.OVERLOADED,
    ],
)
def test_transient_primary_errors_fallback(error_class):
    primary = FakeProvider(MetadataSource.GRAVITINO, "gravitino")
    primary.failure = MetadataProviderError(error_class, "primary unavailable")
    direct = FakeProvider(MetadataSource.JDBC, "mysql", prefix="direct_")
    resolver = MetadataResolver(
        direct_config(FallbackStrategy.GRAVITINO_THEN_DIRECT),
        primary,
        direct,
    )

    result = resolver.list_schemas("cat")
    assert result.fallback is True
    assert result.source == MetadataSource.JDBC
    assert result.data[0].name == "direct_schema_a"


@pytest.mark.parametrize(
    "error_class",
    [
        ErrorClass.AUTHENTICATION,
        ErrorClass.PERMISSION,
        ErrorClass.NOT_FOUND,
        ErrorClass.INVALID_REQUEST,
        ErrorClass.INVALID_CONFIG,
        ErrorClass.MAPPING,
        ErrorClass.UNKNOWN,
    ],
)
def test_non_transient_primary_errors_never_fallback(error_class):
    primary = FakeProvider(MetadataSource.GRAVITINO, "gravitino")
    primary.failure = MetadataProviderError(error_class, "fail closed")
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    resolver = MetadataResolver(
        direct_config(FallbackStrategy.GRAVITINO_THEN_DIRECT),
        primary,
        direct,
    )

    with pytest.raises(MetadataProviderError) as captured:
        resolver.list_schemas("cat")
    assert captured.value.error_class == error_class
    assert direct.calls == 0


def test_combined_failure_preserves_both_errors():
    primary = FakeProvider(MetadataSource.GRAVITINO, "gravitino")
    primary.failure = MetadataProviderError(ErrorClass.NETWORK, "primary offline password=hidden")
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    direct.failure = MetadataProviderError(ErrorClass.PERMISSION, "direct denied token=hidden")
    resolver = MetadataResolver(
        direct_config(FallbackStrategy.GRAVITINO_THEN_DIRECT),
        primary,
        direct,
    )

    with pytest.raises(MetadataProviderError) as captured:
        resolver.list_schemas("cat")
    assert captured.value.error_class == ErrorClass.PERMISSION
    assert str(captured.value) == (
        "Gravitino metadata failed (NETWORK): primary offline password=***; "
        "direct metadata failed (PERMISSION): direct denied token=***"
    )
    assert captured.value.primary_error is primary.failure
    assert captured.value.direct_error is direct.failure


@pytest.mark.parametrize(
    ("message", "secret"),
    [
        ("postgres://alice:secret_uri@db.example/test", "secret_uri"),
        ("mysql://alice:secret_mysql@db.example/test", "secret_mysql"),
        ("alice:secret_dsn@tcp(db.example:3306)/test", "secret_dsn"),
        ("password='secret spaced value'", "secret spaced value"),
        ("Authorization: Bearer secret_bearer", "secret_bearer"),
    ],
)
def test_combined_failure_redacts_credential_formats(message, secret):
    primary = MetadataProviderError(ErrorClass.NETWORK, "primary unavailable")
    direct = MetadataProviderError(ErrorClass.UNKNOWN, message)
    error = MetadataResolver._combined_failure(primary, direct)
    assert secret not in str(error) and "***" in str(error)
    assert error.error_class == ErrorClass.UNKNOWN
    assert error.primary_error is primary and error.direct_error is direct


def test_list_partitions_uses_only_gravitino_and_validates_the_maximum():
    primary = FakeProvider(MetadataSource.GRAVITINO, "gravitino")
    primary.partitions = [PartitionMetadata("z_partition"), PartitionMetadata("a_partition")]
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    resolver = MetadataResolver(
        direct_config(FallbackStrategy.GRAVITINO_THEN_DIRECT),
        primary,
        direct,
    )

    result = resolver.list_partitions("cat", "schema", "events", 10)
    assert [partition.name for partition in result.data] == ["a_partition", "z_partition"]
    assert result.source == MetadataSource.GRAVITINO
    assert result.fallback is False
    assert direct.calls == 0

    with pytest.raises(MetadataProviderError) as invalid:
        resolver.list_partitions("cat", "schema", "events", 0)
    assert invalid.value.error_class == ErrorClass.INVALID_REQUEST


def test_list_partitions_never_falls_back_after_transient_gravitino_failure():
    primary = FakeProvider(MetadataSource.GRAVITINO, "gravitino")
    primary.failure = MetadataProviderError(ErrorClass.UNAVAILABLE, "offline")
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    resolver = MetadataResolver(
        direct_config(FallbackStrategy.GRAVITINO_THEN_DIRECT),
        primary,
        direct,
    )

    with pytest.raises(MetadataProviderError) as captured:
        resolver.list_partitions("cat", "schema", "events", 10)
    assert captured.value.error_class == ErrorClass.UNAVAILABLE
    assert direct.calls == 0


def test_gravitino_provider_projects_partition_fields_and_lists_existing_details(monkeypatch):
    client = GravitinoClient(GravitinoConfig(host="127.0.0.1", port=8090, metalake="lake"))
    requested_paths = []
    table_response = json.dumps(
        {
            "table": {
                "name": "events",
                "columns": [
                    {"name": "event_time", "type": "timestamp(6)", "nullable": False},
                    {"name": "user_id", "type": "long", "nullable": False},
                    {"name": "ordinary", "type": "string", "nullable": True},
                ],
                "partitioning": [
                    {"strategy": "day", "fieldName": ["event_time"]},
                    {"strategy": "bucket", "numBuckets": 16, "fieldNames": [["user_id"]]},
                ],
            }
        }
    )
    partitions_response = json.dumps(
        {
            "partitions": [
                {"type": "list", "name": "p3", "properties": {"kind": "list"}},
                {"type": "range", "name": "p1", "properties": {"kind": "range"}},
                {
                    "type": "identity",
                    "name": "p2",
                    "fieldNames": [["region"]],
                    "values": [{"type": "literal", "dataType": "string", "value": "us"}],
                    "properties": {},
                },
            ]
        }
    )

    def fake_get(path):
        requested_paths.append(path)
        if path.endswith("/partitions?details=true"):
            return partitions_response, None
        return table_response, None

    monkeypatch.setattr(client, "_get", fake_get)
    provider = GravitinoMetadataProvider(client)

    table = provider.load_table("catalog", "schema", "events")
    assert [(column.name, column.data_type) for column in table.partition_keys] == [
        ("event_time", "timestamp(6)"),
        ("user_id", "long"),
    ]
    assert [column.is_partition_key for column in table.columns] == [True, True, False]

    partitions = provider.list_partitions("catalog", "schema", "events", 2)
    assert [partition.name for partition in partitions] == ["p1", "p2"]
    assert partitions[0].values == {}
    assert partitions[1].values == {"region": "us"}
    assert requested_paths[-1].endswith("/partitions?details=true")


def test_gravitino_provider_maps_unsupported_partition_operations_to_unavailable(monkeypatch):
    client = GravitinoClient(GravitinoConfig(host="127.0.0.1", port=8090, metalake="lake"))

    def method_not_allowed(_path):
        from unified_query_api.connectors.gravitino_client import GravitinoRequestError

        return None, GravitinoRequestError("HTTP 405", 405)

    monkeypatch.setattr(client, "_get", method_not_allowed)
    provider = GravitinoMetadataProvider(client)
    with pytest.raises(MetadataProviderError) as captured:
        provider.list_partitions("catalog", "schema", "events", 10)
    assert captured.value.error_class == ErrorClass.UNAVAILABLE


def test_direct_route_exposes_full_api_and_closes_once():
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    resolver = MetadataResolver(direct_config(), None, direct)

    assert [item.name for item in resolver.list_tables("cat", "schema").data] == ["table_a", "table_b"]
    assert resolver.load_table("cat", "schema", "table").data.name == "table"
    assert [item.name for item in resolver.list_columns("cat", "schema", "table").data] == [
        "first",
        "second",
    ]
    assert resolver.get_catalog_properties("cat").data == {"engine": "mysql"}
    assert resolver.list_partitions("cat", "schema", "table", 10).data == [PartitionMetadata("day=2026-08-08")]
    assert resolver.list_database_privileges("cat").data == [
        DatabasePrivilegeMetadata("cat", "schema", can_select=True)
    ]

    resolver.close()
    resolver.close()
    assert direct.closes == 1


def test_missing_catalog_and_provider_engine_mismatch_fail_closed():
    direct = FakeProvider(MetadataSource.JDBC, "mysql")
    resolver = MetadataResolver(direct_config(), None, direct)
    with pytest.raises(MetadataProviderError) as missing:
        resolver.list_schemas("missing")
    assert missing.value.error_class == ErrorClass.NOT_FOUND

    with pytest.raises(MetadataProviderError) as mismatch:
        MetadataResolver(
            direct_config(),
            None,
            FakeProvider(MetadataSource.JDBC, "postgresql"),
        )
    assert mismatch.value.error_class == ErrorClass.INVALID_CONFIG


def test_database_privilege_model_preserves_unknown_values():
    value = DatabasePrivilegeMetadata("catalog", "schema")
    assert value.to_dict() == {
        "catalog": "catalog",
        "name": "schema",
        "canSelect": None,
        "canInsert": None,
        "canUpdate": None,
        "canDelete": None,
        "canCreateTable": None,
        "canCreateDistributedTable": None,
    }
    schema = SchemaMetadata("catalog", "schema")
    assert [field.name for field in fields(SchemaMetadata)] == [
        "catalog",
        "name",
        "comment",
        "properties",
        "tables",
    ]
    assert asdict(schema)["tables"] == ()


@pytest.mark.parametrize(
    ("engine", "name", "expected"),
    [
        ("clickhouse", "system", True),
        ("clickhouse", "INFORMATION_SCHEMA", True),
        ("clickhouse", "_temporary_and_external_tables", True),
        ("doris", "__internal_schema", True),
        ("doris", "mysql", True),
        ("mysql", "performance_schema", True),
        ("mysql", "sys", True),
        ("postgresql", "pg_catalog", True),
        ("postgresql", "pg_temp_7", True),
        ("postgresql", "pg_toast_temp_7", True),
        ("postgresql", "pg_extension_schema", True),
        ("hive", "sys", True),
        ("hive", "information_schema", True),
        ("mysql", "application", False),
        ("hive", "default", False),
    ],
)
def test_system_schema_rules(engine, name, expected):
    assert is_system_schema(engine, name) is expected


def test_resolver_config_repr_redacts_passwords():
    config = ResolverConfig(
        FallbackStrategy.GRAVITINO_THEN_DIRECT,
        direct=DirectMetadataConfig("mysql", "database", username="db-user", password="db-secret"),
        gravitino=GravitinoMetadataConfig(
            GravitinoConnection("gravitino", 8090, "api-user", "api-secret"),
            "lake",
        ),
    )

    assert "db-secret" not in repr(config)
    assert "api-secret" not in repr(config)
