from __future__ import annotations

import time

import clickhouse_driver
import pytest
from clickhouse_driver.errors import ServerException

from unified_query_api.connectors.clickhouse_metadata import ClickHouseMetadataClient
from unified_query_api.core.config import ClickHouseConfig
from unified_query_api.core.connection_pools import ConnectionPools

DATABASE = "uq_metadata_access"
PASSWORD = "uq-metadata-it"


def _admin(endpoint, user="default"):
    return clickhouse_driver.Client(
        host=endpoint.host,
        port=endpoint.port,
        user=user,
        password=endpoint.password if user == "default" else PASSWORD,
        database="default",
    )


def _check_grant_supported(endpoint):
    admin = _admin(endpoint)
    try:
        return _probe_check_grant(admin)
    finally:
        admin.disconnect()


def _probe_check_grant(admin):
    try:
        admin.execute("CHECK GRANT SELECT ON *.*")
        return True
    except ServerException as error:
        message = str(error).lower()
        if error.code == 62 and "syntax error" in message and (
            "expected table" in message or "expected one of: all tables, table" in message
        ):
            return False
        raise


@pytest.fixture(scope="module")
def metadata_environment(native_clickhouse_endpoint):
    admin = _admin(native_clickhouse_endpoint)
    statements = [
        f"DROP DATABASE IF EXISTS {DATABASE}",
        f"CREATE DATABASE {DATABASE}",
        f"CREATE TABLE {DATABASE}.events ("
        "id UInt64 COMMENT 'identifier', status Nullable(String) DEFAULT 'new', "
        "tags Array(String), payload Tuple(code UInt32, message String)) "
        "ENGINE=MergeTree PRIMARY KEY id ORDER BY id COMMENT 'business orders'",
        f"CREATE TABLE {DATABASE}.no_comment (id UInt64) ENGINE=MergeTree ORDER BY id",
        f"CREATE TABLE {DATABASE}.sorting_only (id UInt64) ENGINE=MergeTree PRIMARY KEY tuple() ORDER BY id",
        f"CREATE TABLE {DATABASE}.comment_traps ("
        "id UInt64, note String DEFAULT 'COMMENT fake') "
        "ENGINE=MergeTree ORDER BY id COMMENT 'real ''comment'''",
        f"CREATE VIEW {DATABASE}.events_view AS SELECT id, status FROM {DATABASE}.events",
        f"CREATE MATERIALIZED VIEW {DATABASE}.events_mv ENGINE=Memory AS SELECT id FROM {DATABASE}.events",
        "CREATE USER IF NOT EXISTS uq_py_ordinary IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
        "CREATE USER IF NOT EXISTS uq_py_show_only IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
        "CREATE USER IF NOT EXISTS uq_py_role_user IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
        "CREATE USER IF NOT EXISTS uq_py_table_only IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
        "CREATE USER IF NOT EXISTS uq_py_create_only IDENTIFIED WITH plaintext_password BY 'uq-metadata-it'",
        "CREATE ROLE IF NOT EXISTS uq_py_metadata_role",
        "GRANT SHOW DATABASES ON *.* TO uq_py_show_only, uq_py_role_user, uq_py_table_only, uq_py_create_only",
        f"GRANT SHOW TABLES ON {DATABASE}.* TO uq_py_show_only, uq_py_role_user, uq_py_table_only, uq_py_create_only",
        f"GRANT SHOW COLUMNS ON {DATABASE}.* TO uq_py_show_only, uq_py_role_user, uq_py_table_only, uq_py_create_only",
        f"GRANT SELECT, INSERT, ALTER UPDATE, ALTER DELETE, CREATE TABLE ON {DATABASE}.* TO uq_py_metadata_role",
        "GRANT uq_py_metadata_role TO uq_py_role_user",
        "SET DEFAULT ROLE uq_py_metadata_role TO uq_py_role_user",
        "GRANT TABLE ENGINE ON Distributed TO uq_py_role_user",
        "GRANT SELECT(cluster) ON system.clusters TO uq_py_role_user",
        "GRANT REMOTE ON *.* TO uq_py_role_user",
        f"GRANT SELECT, INSERT ON {DATABASE}.events TO uq_py_table_only",
        f"GRANT CREATE TABLE ON {DATABASE}.* TO uq_py_create_only",
    ]
    try:
        for statement in statements:
            try:
                admin.execute(statement)
            except ServerException as error:
                if (statement == "GRANT TABLE ENGINE ON Distributed TO uq_py_role_user"
                    and error.code == 62
                    and "syntax error: failed at position 20 ('on'):" in str(error).lower()):
                    continue
                raise
        yield native_clickhouse_endpoint
    finally:
        cleanup = (
            [f"DROP DATABASE IF EXISTS {DATABASE}"]
            + [
                f"DROP USER IF EXISTS {user}"
                for user in (
                    "uq_py_ordinary",
                    "uq_py_show_only",
                    "uq_py_role_user",
                    "uq_py_table_only",
                    "uq_py_create_only",
                )
            ]
            + ["DROP ROLE IF EXISTS uq_py_metadata_role"]
        )
        for statement in cleanup:
            admin.execute(statement)
        admin.disconnect()


def _clients(endpoint, user):
    pools = ConnectionPools(min_size=1, max_size=2)
    native = ClickHouseMetadataClient(
        ClickHouseConfig(
            host=endpoint.host,
            port=endpoint.port,
            username=user,
            password=PASSWORD,
            database="default",
            protocol="native",
        ),
        pools,
    )
    http = ClickHouseMetadataClient(
        ClickHouseConfig(
            host=endpoint.host,
            port=endpoint.http_port,
            username=user,
            password=PASSWORD,
            database="default",
            protocol="http",
        ),
        pools,
    )
    return pools, native, http


@pytest.mark.integration
def test_http_and_native_show_metadata_are_identical(metadata_environment):
    pools, native, http = _clients(metadata_environment, "uq_py_show_only")
    try:
        native_columns = [column.to_dict() for column in native.list_columns(DATABASE, "events")]
        http_columns = [column.to_dict() for column in http.list_columns(DATABASE, "events")]
        assert native_columns == http_columns
        assert [column["name"] for column in native_columns] == ["id", "status", "tags", "payload"]
        assert native_columns[1]["nullable"] is True
        assert native.list_table_comments(DATABASE)["events"] == "business orders"
        tables = native.list_tables(DATABASE)
        assert {
            "comment_traps",
            "events",
            "events_mv",
            "events_view",
            "no_comment",
            "sorting_only",
        }.issubset(tables)
        assert not any(table.startswith((".inner.", ".inner_id.")) for table in tables)
        assert native.list_table_comments(DATABASE)["comment_traps"] == "real 'comment'"
        primary_keys, sorting_keys = native.list_table_key_info(DATABASE, "events")
        assert primary_keys == ["id"]
        assert sorting_keys == ["id"]
        sorting_primary, sorting_only = native.list_table_key_info(DATABASE, "sorting_only")
        assert sorting_primary == []
        assert sorting_only == ["id"]

        temporary_owner = _admin(metadata_environment)
        show_only = _admin(metadata_environment, "uq_py_show_only")
        try:
            temporary_owner.execute("CREATE TEMPORARY TABLE uq_py_temporary (id UInt64)")
            assert "uq_py_temporary" not in native.list_tables(DATABASE)
            with pytest.raises(Exception, match="(?i)(access denied|not enough privileges)"):
                show_only.execute(f"SELECT count() FROM {DATABASE}.events")
        finally:
            temporary_owner.disconnect()
            show_only.disconnect()
    finally:
        pools.close_all_pools()


@pytest.mark.integration
def test_database_privilege_matrix_and_serial_query_baseline(metadata_environment):
    grant_supported = _check_grant_supported(metadata_environment)
    expected = {
        "uq_py_role_user": (True, True, True),
        "uq_py_table_only": (False, False, False),
        "uq_py_create_only": (False, True, False),
    }
    for user, (can_select, can_create, can_distributed) in expected.items():
        pools, native, _ = _clients(metadata_environment, user)
        try:
            started = time.monotonic()
            value = next(item for item in native._list_database_privileges() if item["name"] == DATABASE)
            assert value["can_select"] is (can_select if grant_supported else None)
            assert value["can_create_table"] is (can_create if grant_supported else None)
            assert value["can_create_distributed_table"] is (can_distributed if grant_supported else None)
            if user == "uq_py_role_user":
                role_connection = _admin(metadata_environment, user)
                admin = _admin(metadata_environment)
                try:
                    role_connection.execute(
                        f"CREATE TABLE {DATABASE}.role_distributed_probe (id UInt64) "
                        f"ENGINE=Distributed('uq_test_cluster', '{DATABASE}', 'events', rand())"
                    )
                finally:
                    role_connection.disconnect()
                    admin.execute(f"DROP TABLE IF EXISTS {DATABASE}.role_distributed_probe")
                    admin.disconnect()
            assert time.monotonic() - started < 30
        finally:
            pools.close_all_pools()

    pools, ordinary, _ = _clients(metadata_environment, "uq_py_ordinary")
    try:
        assert DATABASE not in ordinary.list_databases()
    finally:
        pools.close_all_pools()
