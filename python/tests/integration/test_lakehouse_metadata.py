"""Real Gravitino Lakehouse metadata contract tests.

The target catalogs are supplied by the caller because Generic Lakehouse and
Iceberg backend configuration is deployment-specific.
"""

from __future__ import annotations

import os

import pytest

from unified_query_api.connectors.gravitino_client import GravitinoClient
from unified_query_api.metadata import (
    ErrorClass,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    GravitinoMetadataProvider,
    MetadataProviderError,
    MetadataSource,
    ResolverConfig,
    new_resolver,
)

pytestmark = pytest.mark.external_integration


@pytest.mark.parametrize(
    ("catalog_env", "schema_env", "table_env", "expected_provider", "required_format"),
    [
        (
            "GRAVITINO_LAKEHOUSE_GENERIC_CATALOG",
            "GRAVITINO_LAKEHOUSE_GENERIC_SCHEMA",
            "GRAVITINO_LAKEHOUSE_GENERIC_TABLE",
            "lakehouse-generic",
            "lance",
        ),
        (
            "GRAVITINO_LAKEHOUSE_ICEBERG_CATALOG",
            "GRAVITINO_LAKEHOUSE_ICEBERG_SCHEMA",
            "GRAVITINO_LAKEHOUSE_ICEBERG_TABLE",
            "lakehouse-iceberg",
            "",
        ),
    ],
)
def test_real_gravitino_lakehouse_catalog(
    catalog_env: str,
    schema_env: str,
    table_env: str,
    expected_provider: str,
    required_format: str,
):
    uri = os.getenv("GRAVITINO_URI", "").strip()
    metalake = os.getenv("GRAVITINO_METALAKE", "").strip()
    catalog = os.getenv(catalog_env, "").strip()
    schema = os.getenv(schema_env, "").strip()
    table = os.getenv(table_env, "").strip()
    if not uri or not metalake or not catalog or not schema or not table:
        pytest.skip(
            f"set GRAVITINO_URI, GRAVITINO_METALAKE, {catalog_env}, {schema_env} and {table_env} "
            "to run this real IT"
        )

    username = os.getenv("GRAVITINO_USERNAME", "")
    password = os.getenv("GRAVITINO_PASSWORD", "")
    client = GravitinoClient(uri, metalake, username, password, http_timeout_seconds=30)
    provider = GravitinoMetadataProvider(client)
    try:
        catalogs = provider.list_catalogs()
        selected = next((value for value in catalogs if value.name == catalog), None)
        assert selected is not None, f"Catalog {catalog!r} was not listed by Gravitino"
        assert selected.catalog_type.casefold() == "relational"
        assert selected.provider.casefold() == expected_provider

        all_schemas = provider.list_schemas(catalog, include_system_schemas=True)
        visible_schemas = provider.list_schemas(catalog, include_system_schemas=False)
        assert {value.name for value in all_schemas} == {value.name for value in visible_schemas}
        assert visible_schemas, f"Catalog {catalog!r} has no visible schemas"

        privileges = provider.list_database_privileges(catalog)
        assert {value.name for value in privileges} == {value.name for value in visible_schemas}
        assert all(
            value.can_select is None
            and value.can_insert is None
            and value.can_update is None
            and value.can_delete is None
            and value.can_create_table is None
            and value.can_create_distributed_table is None
            for value in privileges
        )

        assert schema in {value.name for value in visible_schemas}
        tables = provider.list_tables(catalog, schema)
        assert table in {value.name for value in tables}
        loaded = provider.load_table(catalog, schema, table)
        if required_format:
            assert (loaded.storage_format or "").casefold() == required_format
        if required_format:
            assert loaded.properties.get("format", "").casefold() == required_format
        if "format" in loaded.properties and expected_provider == "lakehouse-iceberg":
            assert loaded.properties["format"].casefold().startswith("iceberg")
        assert loaded.columns
        assert not any(
            any(marker in key.casefold() for marker in ("password", "secret", "token", "accesskey"))
            for key in loaded.properties
        )

        try:
            partitions = provider.list_partitions(catalog, loaded.schema, loaded.name, 10)
        except MetadataProviderError as error:
            assert error.error_class == ErrorClass.UNAVAILABLE
        else:
            if required_format == "lance":
                assert not partitions

        resolver = new_resolver(
            ResolverConfig(
                mode=FallbackStrategy.GRAVITINO_ONLY,
                gravitino=GravitinoMetadataConfig(
                    GravitinoConnection.from_uri(
                        uri,
                        username=username,
                        password=password,
                        http_timeout_seconds=30,
                    ),
                    metalake,
                ),
            )
        )
        try:
            result = resolver.list_schemas(catalog, include_system_schemas=False)
            assert result.source == MetadataSource.GRAVITINO
            assert result.fallback is False
            assert {value.name for value in result.data} == {value.name for value in visible_schemas}
        finally:
            resolver.close()
    finally:
        client.close()
