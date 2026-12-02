"""Doris external catalog contract, run against the shared integration fixture."""

import os
from contextlib import closing
from time import perf_counter

import pytest

from unified_query.metadata import (
    DirectMetadataConfig,
    FallbackStrategy,
    MetadataProviderError,
    ResolverConfig,
    new_resolver,
)

pytestmark = pytest.mark.external_integration


def _resolver(username: str = "root", password: str = ""):
    return new_resolver(
        ResolverConfig(
            FallbackStrategy.DIRECT_ONLY,
            DirectMetadataConfig(
                "doris",
                "127.0.0.1",
                port=int(os.environ["UQ_DORIS_CATALOG_IT_PORT"]),
                username=username,
                password=password,
                catalog="logical_doris",
            ),
        )
    )


def test_native_catalogs_preserve_visibility_exact_lookup_and_logical_routing():
    if "UQ_DORIS_CATALOG_IT_PORT" not in os.environ and "UQ_DORIS_CATALOG_IT_PASSWORD" not in os.environ:
        pytest.skip("Doris native catalogs use the shared doris_catalog_runner fixture")
    with (
        closing(_resolver()) as admin,
        closing(_resolver("uq_catalog_reader", os.environ["UQ_DORIS_CATALOG_IT_PASSWORD"])) as reader,
    ):
        table = "customer_profile"
        catalogs = {item.name: item.catalog_type for item in admin.list_doris_catalogs().data}
        assert catalogs["internal"] == "internal"
        assert [item.name for item in admin.find_doris_tables("internal", table, database="test").data.matches] == [
            table,
        ]
        assert [item.name for item in admin.list_catalogs().data] == ["logical_doris"]
        assert "test" in {item.name for item in admin.list_schemas("logical_doris").data}
        assert [item.name for item in admin.list_tables("logical_doris", "test").data] == [table]

        for catalog, kind, prefix in (("hive_lake", "hms", "hive"), ("iceberg_lake", "iceberg", "ice")):
            ads, dwd = f"{prefix}_ads", f"{prefix}_dwd"
            assert catalogs[catalog] == kind
            started = perf_counter()
            found = admin.find_doris_tables(catalog, table).data
            print(f"First {kind} exact lookup in fixture: {(perf_counter() - started) * 1000:.1f} ms")
            assert [(item.catalog, item.database, item.name, item.qualified_name) for item in found.matches] == [
                (catalog, database, table, f"`{catalog}`.`{database}`.`{table}`") for database in (ads, dwd)
            ]
            assert not found.truncated
            assert {ads, dwd} <= {item.name for item in admin.list_doris_databases(catalog).data}
            assert [item.name for item in admin.list_doris_tables(catalog, ads).data] == [table, "customerxprofile"]
            assert admin.find_doris_tables(catalog, table, database=ads).data.matches == found.matches[:1]
            capped = admin.find_doris_tables(catalog, table, max_results=1).data
            assert capped.matches == found.matches[:1] and capped.truncated
            limited = reader.find_doris_tables(catalog, table).data
            assert limited.matches == found.matches[1:] and not limited.truncated
            missing = reader.find_doris_tables(catalog, "missing").data
            assert missing.matches == () and not missing.truncated

        with pytest.raises(MetadataProviderError):
            admin.find_doris_tables("unknown_native_catalog", table)
