"""Real Gravitino-first metadata routing and SDK-owned direct fallback tests."""

import pytest

from tests.integration.gravitino_container import GravitinoEnvironment
from unified_query_api.core.config import HiveConfig
from unified_query_api.metadata import (
    DirectMetadataConfig,
    ErrorClass,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    MetadataProviderError,
    MetadataSource,
    ResolverConfig,
    new_resolver,
)

pytestmark = pytest.mark.integration


def _direct_config(engine, source, catalog, *, port=None):
    return DirectMetadataConfig(
        engine=engine,
        host=source.host,
        port=source.port if port is None else port,
        username=source.username,
        password=source.password,
        database=source.database,
        catalog=catalog,
    )


def _is_system_schema(engine, name):
    normalized = name.casefold()
    if engine == "clickhouse":
        return normalized in {"system", "information_schema", "_temporary_and_external_tables"}
    if engine == "doris":
        return normalized in {"information_schema", "mysql", "__internal_schema"}
    if engine == "mysql":
        return normalized in {"information_schema", "mysql", "performance_schema", "sys"}
    if engine == "postgresql":
        return normalized == "information_schema" or normalized.startswith("pg_")
    return normalized in {"sys", "information_schema"}


def test_real_gravitino_priority_outage_fallback_and_data_bypass(
    clickhouse_conn,
    native_clickhouse_endpoint,
    doris_conn,
    relational_connectors,
    doris_endpoint,
    hive_endpoint,
):
    connectors = {
        "clickhouse": clickhouse_conn,
        "doris": doris_conn,
        "mysql": relational_connectors["mysql"],
        "postgresql": relational_connectors["postgresql"],
    }
    sources = {engine: connector.config for engine, connector in connectors.items()}
    sources["hive"] = HiveConfig(
        host=hive_endpoint.host,
        port=hive_endpoint.hs2_port,
        username="root",
        password="hive",
        database="default",
        auth_mechanism="PLAIN",
        query_timeout=30,
    )
    expected_schemas = {
        "clickhouse": "default",
        "doris": "test",
        "mysql": sources["mysql"].database,
        "postgresql": "public",
        "hive": "default",
    }
    environment = GravitinoEnvironment()
    resolvers = {}
    direct_resolvers = {}
    not_found_resolver = None
    doris_direct_resolver = None
    try:
        doris_conn.execute_update(
            "CREATE TABLE IF NOT EXISTS test.uq_py_metadata_scalar ("
            "id BIGINT NOT NULL COMMENT 'identifier', amount DECIMAL(18,2) NULL DEFAULT '1.25'"
            ") DUPLICATE KEY(id) COMMENT 'people' DISTRIBUTED BY HASH(id) BUCKETS 1 "
            "PROPERTIES ('replication_num'='1')"
        )
        endpoint = environment.start(doris_endpoint)
        gravitino = GravitinoMetadataConfig(
            GravitinoConnection(endpoint.host, endpoint.port),
            endpoint.metalake,
        )

        for engine, source in sources.items():
            direct = _direct_config(
                engine,
                source,
                "doris",
            )
            resolvers[engine] = new_resolver(
                ResolverConfig(
                    mode=FallbackStrategy.GRAVITINO_THEN_DIRECT,
                    direct=direct,
                    gravitino=gravitino,
                )
            )
            direct_resolvers[engine] = new_resolver(
                ResolverConfig(
                    mode=FallbackStrategy.DIRECT_ONLY,
                    direct=direct,
                )
            )

        not_found_resolver = new_resolver(
            ResolverConfig(
                mode=FallbackStrategy.GRAVITINO_THEN_DIRECT,
                direct=_direct_config("mysql", sources["mysql"], "uq_missing_catalog"),
                gravitino=gravitino,
            )
        )
        with pytest.raises(MetadataProviderError) as not_found:
            not_found_resolver.list_schemas("uq_missing_catalog")
        assert not_found.value.error_class == ErrorClass.NOT_FOUND

        doris_direct_resolver = new_resolver(
            ResolverConfig(
                mode=FallbackStrategy.DIRECT_ONLY,
                direct=_direct_config("doris", sources["doris"], "doris_direct"),
            )
        )
        direct_schemas = {item.name for item in doris_direct_resolver.list_schemas("doris_direct").data}
        gravitino_schemas = {item.name for item in resolvers["doris"].list_schemas("doris").data}
        assert gravitino_schemas <= direct_schemas
        direct_tables = {item.name for item in doris_direct_resolver.list_tables("doris_direct", "test").data}
        gravitino_tables = {item.name for item in resolvers["doris"].list_tables("doris", "test").data}
        assert gravitino_tables <= direct_tables
        direct_table = doris_direct_resolver.load_table("doris_direct", "test", "uq_py_metadata_scalar").data
        gravitino_table = resolvers["doris"].load_table("doris", "test", "uq_py_metadata_scalar").data
        assert gravitino_table.name == direct_table.name
        assert gravitino_table.table_type == direct_table.table_type
        assert direct_table.comment == "people"
        assert [column.name for column in gravitino_table.columns] == [column.name for column in direct_table.columns]
        assert [column.data_type for column in gravitino_table.columns] == [
            column.data_type for column in direct_table.columns
        ]
        assert [column.nullable for column in gravitino_table.columns] == [
            column.nullable for column in direct_table.columns
        ]
        gravitino_privileges = resolvers["doris"].list_database_privileges("doris").data
        assert all(value.can_select is None and value.can_create_table is None for value in gravitino_privileges)

        for resolver in resolvers.values():
            catalogs = resolver.list_catalogs()
            assert catalogs.source == MetadataSource.GRAVITINO
            assert catalogs.fallback is False
            assert [catalog.name for catalog in catalogs.data] == ["doris"]
            result = resolver.list_schemas("doris")
            assert result.source == MetadataSource.GRAVITINO
            assert result.fallback is False
            assert any(schema.name == "test" for schema in result.data)
        gravitino_without_system = resolvers["doris"].list_schemas("doris", include_system_schemas=False)
        assert not any(_is_system_schema("doris", schema.name) for schema in gravitino_without_system.data)

        environment.stop_service()
        for engine, resolver in resolvers.items():
            catalogs = resolver.list_catalogs()
            assert catalogs.source == MetadataSource.JDBC
            assert catalogs.fallback is True
            assert [catalog.name for catalog in catalogs.data] == ["doris"]
            result = resolver.list_schemas("doris")
            assert result.source == MetadataSource.JDBC
            assert result.fallback is True
            assert any(schema.name == expected_schemas[engine] for schema in result.data)
            assert result.fallback_reason

        for engine, resolver in direct_resolvers.items():
            catalogs = resolver.list_catalogs()
            assert catalogs.source == MetadataSource.JDBC
            assert catalogs.fallback is False
            assert [catalog.name for catalog in catalogs.data] == ["doris"]
            result = resolver.list_schemas("doris")
            assert result.source == MetadataSource.JDBC
            assert result.fallback is False
            assert any(schema.name == expected_schemas[engine] for schema in result.data)
            explicit_system = resolver.list_schemas("doris", include_system_schemas=True)
            assert explicit_system.data == result.data
            if engine != "hive":
                assert any(_is_system_schema(engine, schema.name) for schema in result.data)
            without_system = resolver.list_schemas("doris", include_system_schemas=False)
            assert any(schema.name == expected_schemas[engine] for schema in without_system.data)
            assert not any(_is_system_schema(engine, schema.name) for schema in without_system.data)

        for engine, connector in connectors.items():
            row = connector.query_first("SELECT 1 AS value")
            assert int(row["value"]) == 1, engine
    finally:
        for resolver in resolvers.values():
            resolver.close()
        for resolver in direct_resolvers.values():
            resolver.close()
        if doris_direct_resolver is not None:
            doris_direct_resolver.close()
        if not_found_resolver is not None:
            not_found_resolver.close()
        try:
            doris_conn.execute_update("DROP TABLE IF EXISTS test.uq_py_metadata_scalar")
        except Exception:
            pass
        environment.close()
