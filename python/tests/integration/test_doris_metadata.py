"""Real Doris SHOW metadata, RBAC, and compatibility contract tests."""

import re

import pytest

from unified_query.connectors.doris import DorisConnector
from unified_query.core.config import DorisConfig
from unified_query.core.connection_pools import ConnectionPools
from unified_query.metadata.direct import SqlMetadataProvider, _doris_database, _doris_name

pytestmark = pytest.mark.integration

DATABASE = "uq_py_metadata_access"
SPECIAL_DATABASE = "select"
SPECIAL_TABLE = "table"
SPECIAL_COLUMN = "order id.name"
USERS = {
    "select": "uq_py_metadata_select",
    "load": "uq_py_metadata_load",
    "role": "uq_py_metadata_role_user",
    "table": "uq_py_metadata_table",
    "view": "uq_py_metadata_view",
}
ROLE = "uq_py_metadata_role"
AUTO_PARTITION_DATABASE = "uq_py_metadata_autopart"
AUTO_PARTITION_TABLE = "auto_partition_comment"
AUTO_PARTITION_COMMENT = "Daily events 'quoted' (paren)"


def test_real_doris_show_metadata_permissions_and_special_identifiers(
    doris_conn,
    doris_endpoint,
    doris_metadata_it_password,
):
    password = doris_metadata_it_password
    if not re.fullmatch(r"[A-Za-z0-9_-]{12,128}", password):
        pytest.fail("UQ_DORIS_METADATA_IT_PASSWORD must be a 12-128 character safe fixture secret")

    pools = ConnectionPools(min_size=0, max_size=8, pool_timeout=2)
    try:
        _prepare_fixture(doris_conn, password)
        root = SqlMetadataProvider(doris_conn, "doris-instance", "catalog", doris_endpoint.database)

        schemas = {schema.name for schema in root.list_schemas("catalog")}
        assert DATABASE in schemas
        assert SPECIAL_DATABASE in schemas

        duplicate = root.load_table("catalog", DATABASE, "duplicate_table")
        unique = root.load_table("catalog", DATABASE, "unique_table")
        aggregate = root.load_table("catalog", DATABASE, "aggregate_table")
        assert duplicate.comment == "业务 '表' 注释"
        assert duplicate.columns[0].comment == "标识符"
        assert duplicate.columns[1].default_value == "x"
        assert duplicate.columns[1].nullable is True
        assert [column.ordinal_position for column in duplicate.columns] == [1, 2]
        assert not any(column.is_primary_key for table in (duplicate, unique, aggregate) for column in table.columns)
        assert aggregate.columns[1].properties.get("extra", "").upper() == "SUM"

        complex_table = root.load_table("catalog", DATABASE, "complex_table")
        complex_types = [column.data_type.lower() for column in complex_table.columns]
        assert complex_types[0].startswith(("bigint", "long"))
        assert complex_types[1].startswith("array")
        assert complex_types[2].startswith("map")
        assert complex_types[3].startswith("struct")
        assert all(value != "integer" for value in complex_types)

        special = root.load_table("catalog", SPECIAL_DATABASE, SPECIAL_TABLE)
        assert special.name == SPECIAL_TABLE
        assert special.columns[0].name == SPECIAL_COLUMN

        root_privileges = {item.name: item for item in root.list_database_privileges("catalog")}
        assert root_privileges[DATABASE].can_select is True
        assert root_privileges[DATABASE].can_insert is True
        assert root_privileges[DATABASE].can_update is True
        assert root_privileges[DATABASE].can_delete is True
        assert root_privileges[DATABASE].can_create_table is None
        assert root_privileges[DATABASE].can_create_distributed_table is None
        assert root_privileges[DATABASE].to_dict()["canCreateDistributedTable"] is None

        providers = {
            kind: _user_provider(doris_endpoint, pools, username, password) for kind, username in USERS.items()
        }
        select_privilege = _privilege(providers["select"], DATABASE)
        load_privilege = _privilege(providers["load"], DATABASE)
        role_privilege = _privilege(providers["role"], DATABASE)
        table_privilege = _privilege(providers["table"], DATABASE)
        assert _rw(select_privilege) == (True, False, False, False)
        assert _rw(load_privilege) == (False, True, False, True)
        assert _rw(role_privilege) == (True, True, True, True)
        assert _rw(table_privilege) == (False, False, False, False)
        for privilege in (select_privilege, load_privilege, role_privilege, table_privilege):
            assert privilege.can_create_table is None
            assert privilege.can_create_distributed_table is None

        selected = providers["select"].load_table("catalog", DATABASE, "duplicate_table")
        assert selected.comment == "业务 '表' 注释"
        assert all(schema.name != "information_schema" for schema in providers["select"].list_schemas("catalog"))

        view_tables = providers["view"].list_tables("catalog", DATABASE)
        restricted_view = next(table for table in view_tables if table.name == "restricted_view")
        assert restricted_view.table_type == "VIEW"
        assert restricted_view.comment == ""

        select_connector = providers["select"].connector
        assert select_connector.query_first(f"SELECT id FROM {_doris_name(DATABASE, 'duplicate_table')}") is None
        load_connector = providers["load"].connector
        load_connector.execute_update(f"INSERT INTO {_doris_name(DATABASE, 'duplicate_table')} VALUES (7, 'load')")
        load_connector.execute_update(f"DELETE FROM {_doris_name(DATABASE, 'duplicate_table')} WHERE id = 7")
        role_connector = providers["role"].connector
        role_connector.execute_update(f"INSERT INTO {_doris_name(DATABASE, 'unique_table')} VALUES (8, 'before')")
        role_connector.execute_update(
            f"UPDATE {_doris_name(DATABASE, 'unique_table')} SET value = 'after' WHERE id = 8"
        )
        assert (
            role_connector.query_first(f"SELECT value FROM {_doris_name(DATABASE, 'unique_table')} WHERE id = 8")[
                "value"
            ]
            == "after"
        )
    finally:
        pools.close_all_pools()
        _cleanup_fixture(doris_conn)


def test_real_doris_auto_partition_table_comment_is_exact(doris_conn, doris_endpoint):
    provider = SqlMetadataProvider(doris_conn, "doris-instance", "catalog", doris_endpoint.database)
    _cleanup_auto_partition(doris_conn)
    try:
        doris_conn.execute_update(f"CREATE DATABASE {_doris_database(AUTO_PARTITION_DATABASE)}")
        doris_conn.execute_update(
            f"""CREATE TABLE {_doris_name(AUTO_PARTITION_DATABASE, AUTO_PARTITION_TABLE)} (
              dt DATE NOT NULL,
              id BIGINT NOT NULL,
              val VARCHAR(64) NULL
            ) ENGINE=OLAP
            DUPLICATE KEY(dt, id)
            COMMENT 'Daily events \\'quoted\\' (paren)'
            AUTO PARTITION BY RANGE (date_trunc(dt, 'day'))
            (
            )
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ('replication_num'='1')"""
        )
        doris_conn.execute_update(
            f"INSERT INTO {_doris_name(AUTO_PARTITION_DATABASE, AUTO_PARTITION_TABLE)} "
            "(dt, id, val) VALUES ('2024-01-01', 1, 'a')"
        )
        loaded = provider.load_table("catalog", AUTO_PARTITION_DATABASE, AUTO_PARTITION_TABLE)
        assert loaded.comment == AUTO_PARTITION_COMMENT
        listed = {table.name: table for table in provider.list_tables("catalog", AUTO_PARTITION_DATABASE)}
        assert listed[AUTO_PARTITION_TABLE].comment == AUTO_PARTITION_COMMENT
    finally:
        _cleanup_auto_partition(doris_conn)


def _user_provider(endpoint, pools, username: str, password: str) -> SqlMetadataProvider:
    config = DorisConfig(
        host=endpoint.host,
        port=endpoint.port,
        username=username,
        password=password,
        database=DATABASE,
    )
    return SqlMetadataProvider(DorisConnector(config, pools), "doris-instance", "catalog", DATABASE)


def _privilege(provider: SqlMetadataProvider, database: str):
    return next(value for value in provider.list_database_privileges("catalog") if value.name == database)


def _rw(value) -> tuple[bool | None, bool | None, bool | None, bool | None]:
    return value.can_select, value.can_insert, value.can_update, value.can_delete


def _prepare_fixture(admin, password: str) -> None:
    _cleanup_fixture(admin)
    statements = [
        f"CREATE DATABASE {_doris_database(DATABASE)}",
        f"CREATE DATABASE {_doris_database(SPECIAL_DATABASE)}",
        f"""CREATE TABLE {_doris_name(DATABASE, "duplicate_table")} (
          id BIGINT NOT NULL COMMENT '标识符',
          value VARCHAR(64) NULL DEFAULT 'x' COMMENT '值 COMMENT 内部'
        ) DUPLICATE KEY(id) COMMENT '业务 \\'表\\' 注释'
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')""",
        f"""CREATE TABLE {_doris_name(DATABASE, "unique_table")} (
          id BIGINT NOT NULL, value VARCHAR(64) NULL
        ) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num'='1')""",
        f"""CREATE TABLE {_doris_name(DATABASE, "aggregate_table")} (
          id BIGINT NOT NULL, value BIGINT SUM NULL DEFAULT '0'
        ) AGGREGATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num'='1')""",
        f"""CREATE TABLE {_doris_name(DATABASE, "complex_table")} (
          id BIGINT NOT NULL, values_array ARRAY<INT>, values_map MAP<STRING, INT>,
          value_struct STRUCT<a:INT>
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num'='1')""",
        f"""CREATE TABLE {_doris_name(SPECIAL_DATABASE, SPECIAL_TABLE)} (
          `order id.name` BIGINT NOT NULL
        ) DUPLICATE KEY(`order id.name`) DISTRIBUTED BY HASH(`order id.name`) BUCKETS 1
        PROPERTIES ('replication_num'='1')""",
        f"CREATE VIEW {_doris_name(DATABASE, 'restricted_view')} AS "
        f"SELECT id, value FROM {_doris_name(DATABASE, 'duplicate_table')}",
    ]
    for username in USERS.values():
        statements.append(f"CREATE USER '{username}'@'%' IDENTIFIED BY '{password}'")
    statements.extend(
        [
            f"CREATE ROLE {ROLE}",
            f"GRANT SELECT_PRIV ON internal.{DATABASE}.* TO '{USERS['select']}'@'%'",
            f"GRANT LOAD_PRIV ON internal.{DATABASE}.* TO '{USERS['load']}'@'%'",
            f"GRANT SELECT_PRIV, LOAD_PRIV ON internal.{DATABASE}.* TO ROLE '{ROLE}'",
            f"GRANT '{ROLE}' TO '{USERS['role']}'@'%'",
            f"GRANT SELECT_PRIV ON internal.{DATABASE}.duplicate_table TO '{USERS['table']}'@'%'",
            f"GRANT SELECT_PRIV ON internal.{DATABASE}.restricted_view TO '{USERS['view']}'@'%'",
            f"REVOKE SELECT_PRIV ON internal.information_schema.* FROM '{USERS['select']}'@'%'",
        ]
    )
    for statement in statements:
        admin.execute_update(statement)


def _cleanup_fixture(admin) -> None:
    statements = [
        *(f"DROP USER IF EXISTS '{username}'@'%'" for username in USERS.values()),
        f"DROP ROLE IF EXISTS {ROLE}",
        f"DROP DATABASE IF EXISTS {_doris_database(DATABASE)}",
        f"DROP DATABASE IF EXISTS {_doris_database(SPECIAL_DATABASE)}",
    ]
    for statement in statements:
        try:
            admin.execute_update(statement)
        except Exception:
            pass


def _cleanup_auto_partition(admin) -> None:
    try:
        admin.execute_update(f"DROP DATABASE IF EXISTS {_doris_database(AUTO_PARTITION_DATABASE)}")
    except Exception:
        pass
