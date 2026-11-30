"""Integration contract for a pre-provisioned ClickHouse compatibility fixture."""

import os

import clickhouse_driver
import pytest

from tests.integration.test_clickhouse_metadata_permissions import _probe_check_grant
from unified_query_api.metadata import (
    DirectMetadataConfig,
    FallbackStrategy,
    MetadataProviderError,
    ResolverConfig,
    new_resolver,
)


@pytest.mark.integration
def test_clickhouse_direct_metadata_compatibility():
    port = os.environ.get("UQ_CLICKHOUSE_COMPAT_PORT")
    if not port:
        pytest.skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
    host = os.environ.get("UQ_CLICKHOUSE_COMPAT_HOST", "127.0.0.1")
    user = os.environ.get("UQ_CLICKHOUSE_COMPAT_USER", "uq_metadata_compat_show")
    password = os.environ.get("UQ_CLICKHOUSE_COMPAT_PASSWORD", "")
    legacy = os.environ.get("UQ_CLICKHOUSE_COMPAT_LEGACY") == "1"
    database = "uq_metadata_compat_probe"
    resolver = new_resolver(ResolverConfig(
        FallbackStrategy.DIRECT_ONLY,
        direct=DirectMetadataConfig("clickhouse", host, int(port), user, password, "default", "catalog"),
    ))
    try:
        assert database in {item.name for item in resolver.list_schemas("catalog").data}
        tables = {item.name: item for item in resolver.list_tables("catalog", database).data}
        assert {"events", "events_view"}.issubset(tables)
        assert tables["events"].comment == "metadata fixture"
        table = resolver.load_table("catalog", database, "events").data
        assert [column.name for column in table.columns] == ["ts", "id", "status", "tags"]
        assert table.columns[0].is_primary_key and not table.columns[1].is_primary_key
        assert table.columns[0].comment == "timestamp"
        assert table.columns[2].nullable and table.columns[2].default_value == "'new'"
        assert len(resolver.list_columns("catalog", database, "events").data) == 4
        privileges = {value.name: value for value in resolver.list_database_privileges("catalog").data}
        privilege = privileges[database]
        values = (privilege.can_select, privilege.can_insert, privilege.can_update, privilege.can_delete,
                  privilege.can_create_table, privilege.can_create_distributed_table)
        assert all(value is (None if legacy else False) for value in values)
    finally:
        resolver.close()
    conn = clickhouse_driver.Client(host=host, port=int(port), user=user, password=password)
    try:
        with pytest.raises(Exception, match="(?i)(access.denied|not enough privileges)"):
            conn.execute(f"SELECT count() FROM {database}.events")
    finally:
        conn.disconnect()


@pytest.mark.integration
def test_clickhouse_granted_privileges_compatibility():
    port_text = os.environ.get("UQ_CLICKHOUSE_COMPAT_PORT")
    if not port_text:
        pytest.skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
    port = int(port_text)
    host = os.environ.get("UQ_CLICKHOUSE_COMPAT_HOST", "127.0.0.1")
    legacy = os.environ.get("UQ_CLICKHOUSE_COMPAT_LEGACY") == "1"
    admin = clickhouse_driver.Client(
        host=host, port=port, user=os.environ.get("UQ_CLICKHOUSE_COMPAT_ADMIN_USER", "default"),
        password=os.environ.get("UQ_CLICKHOUSE_COMPAT_ADMIN_PASSWORD", ""),
    )
    try:
        assert _probe_check_grant(admin) is not legacy
    finally:
        admin.disconnect()
    resolver = new_resolver(ResolverConfig(
        FallbackStrategy.DIRECT_ONLY,
        direct=DirectMetadataConfig("clickhouse", host, port, "uq_metadata_compat_granted",
                                    database="default", catalog="catalog"),
    ))
    try:
        privilege = next(item for item in resolver.list_database_privileges("catalog").data
                         if item.name == "uq_metadata_compat_probe")
        assert privilege.can_select is (None if legacy else True)
        assert privilege.can_insert is (None if legacy else False)
        assert privilege.can_create_table is (None if legacy else True)
    finally:
        resolver.close()


@pytest.mark.integration
def test_clickhouse_authentication_error_details():
    port = os.environ.get("UQ_CLICKHOUSE_COMPAT_PORT")
    if not port:
        pytest.skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
    host = os.environ.get("UQ_CLICKHOUSE_COMPAT_HOST", "127.0.0.1")
    resolver = new_resolver(ResolverConfig(
        FallbackStrategy.DIRECT_ONLY,
        direct=DirectMetadataConfig("clickhouse", host, int(port), "uq_nonexistent_metadata_user",
                                    database="default", catalog="catalog"),
    ))
    try:
        with pytest.raises(MetadataProviderError) as captured:
            resolver.list_schemas("catalog")
        assert "516" in str(captured.value)
        assert "authentication" in str(captured.value).lower()
        assert captured.value.__cause__ is not None
    finally:
        resolver.close()


@pytest.mark.integration
def test_clickhouse_keyword_identifiers():
    port = os.environ.get("UQ_CLICKHOUSE_COMPAT_PORT")
    if not port:
        pytest.skip("UQ_CLICKHOUSE_COMPAT_PORT is required for the compatibility fixture")
    host = os.environ.get("UQ_CLICKHOUSE_COMPAT_HOST", "127.0.0.1")
    user = os.environ.get("UQ_CLICKHOUSE_COMPAT_USER", "uq_metadata_compat_show")
    password = os.environ.get("UQ_CLICKHOUSE_COMPAT_PASSWORD", "")
    legacy = os.environ.get("UQ_CLICKHOUSE_COMPAT_LEGACY") == "1"
    resolver = new_resolver(ResolverConfig(
        FallbackStrategy.DIRECT_ONLY,
        direct=DirectMetadataConfig("clickhouse", host, int(port), user, password, "default", "catalog"),
    ))
    try:
        schema = "uq_timeout_authentication"
        for name in ("timeout_events", "authentication_events"):
            table = resolver.load_table("catalog", schema, name).data
            assert [column.name for column in table.columns] == ["id"]
        privileges = {value.name: value for value in resolver.list_database_privileges("catalog").data}
        assert privileges[schema].can_select is (None if legacy else False)
    finally:
        resolver.close()
