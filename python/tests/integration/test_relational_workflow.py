"""Real MySQL/PostgreSQL query, DDL, DML and pool integration tests."""

import time
from datetime import date, datetime
from decimal import Decimal

import mysql.connector
import pytest

from unified_query_api.core.connection_pools import EngineType
from unified_query_api.core.exceptions import ConnectionPoolExhaustedError
from unified_query_api.metadata import (
    DirectMetadataConfig,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    MetadataSource,
    ResolverConfig,
    SqlMetadataProvider,
    new_resolver,
)


def _cases(connectors):
    return [
        (
            "mysql",
            connectors["mysql"],
            EngineType.MYSQL,
            connectors["mysql"].config.database,
            "VARBINARY(16)",
        ),
        (
            "postgresql",
            connectors["postgresql"],
            EngineType.POSTGRESQL,
            "public",
            "BYTEA",
        ),
    ]


@pytest.mark.integration
@pytest.mark.parametrize("engine_name", ["mysql", "postgresql"])
def test_relational_complete_workflow(relational_connectors, engine_name):
    connector = relational_connectors[engine_name]
    engine, namespace, binary_type = {
        name: (eng, ns, binary) for name, _, eng, ns, binary in _cases(relational_connectors)
    }[engine_name]
    table = f"uq_py_rel_{engine_name}_{time.time_ns()}"
    selected_table = f"{table}_selected"
    qualified = f"{namespace}.{table}"
    selected_qualified = f"{namespace}.{selected_table}"
    columns = [
        {"name": "id", "type": "INTEGER PRIMARY KEY"},
        {"name": "name", "type": "VARCHAR(64)", "comment": "display name"},
        {"name": "amount", "type": "DECIMAL(10,2)"},
        {"name": "active", "type": "BOOLEAN"},
        {"name": "event_date", "type": "DATE"},
        {"name": "created_at", "type": "TIMESTAMP"},
        {"name": "payload", "type": binary_type},
        {"name": "note", "type": "VARCHAR(128)"},
    ]
    try:
        assert connector.table_exists(namespace, table) is False
        connector.create_table(namespace, table, columns)
        assert connector.table_exists(namespace, table) is True

        count, _ = connector.insert_batch(
            namespace,
            table,
            [column["name"] for column in columns],
            [
                [
                    1,
                    "alpha",
                    Decimal("10.25"),
                    True,
                    date(2026, 8, 1),
                    datetime(2026, 8, 1, 10, 11, 12),
                    b"\x01\x02\x03",
                    None,
                ],
                [
                    2,
                    "beta",
                    Decimal("20.50"),
                    False,
                    date(2026, 8, 2),
                    datetime(2026, 8, 2, 10, 11, 12),
                    b"\x04\x05",
                    "before update",
                ],
                [
                    3,
                    "gamma",
                    Decimal("30.75"),
                    True,
                    date(2026, 8, 3),
                    datetime(2026, 8, 3, 10, 11, 12),
                    b"\x06",
                    "last row",
                ],
            ],
            batch_size=2,
        )
        assert count == 3

        rows, columns_returned, _ = connector.execute_query(
            f"SELECT * FROM {qualified} WHERE id >= %s ORDER BY id",
            params=(1,),
        )
        assert len(rows) == 3
        assert "name" in columns_returned
        assert rows[0]["name"] == "alpha"
        assert rows[0]["amount"] == Decimal("10.25")
        assert bool(rows[0]["active"]) is True
        assert rows[0]["event_date"] == date(2026, 8, 1)
        assert rows[0]["created_at"] == datetime(2026, 8, 1, 10, 11, 12)
        assert bytes(rows[0]["payload"]) == b"\x01\x02\x03"
        assert rows[0]["note"] is None

        page, _, _ = connector.query_page(f"SELECT id FROM {qualified} ORDER BY id", offset=2, limit=1)
        assert page == [{"id": 3}]
        assert connector.query_first(f"SELECT name FROM {qualified} WHERE id = %s", params=(2,)) == {"name": "beta"}

        iterator = connector.query_iterator(f"SELECT id FROM {qualified} ORDER BY id", fetch_size=1)
        assert next(iterator) == {"id": 1}
        iterator.close()
        stats = connector.pool_manager.get_pool_stats(
            engine, connector.config.host, connector.config.port, connector.config.database
        )
        assert stats is not None and stats.active_connections == 0

        affected, _ = connector.execute_update(
            f"UPDATE {qualified} SET note = %s WHERE id = %s",
            params=("updated", 2),
        )
        assert affected == 1
        assert connector.query_first(f"SELECT note FROM {qualified} WHERE id = 2") == {"note": "updated"}
        assert connector.explain_query(f"SELECT * FROM {qualified} WHERE id = 1")
        assert len(connector.describe_table(namespace, table)) == len(columns)

        if engine_name == "mysql":
            comment = connector.query_first(
                "SELECT column_comment AS comment FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s AND column_name = %s",
                params=(namespace, table, "name"),
            )
        else:
            comment = connector.query_first(
                "SELECT col_description(c.oid, a.attnum) AS comment "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "JOIN pg_attribute a ON a.attrelid = c.oid "
                "WHERE n.nspname = %s AND c.relname = %s AND a.attname = %s",
                params=(namespace, table, "name"),
            )
        assert comment == {"comment": "display name"}

        provider = SqlMetadataProvider(connector, engine_name, "logical", namespace)
        metadata = provider.load_table("logical", namespace, table)
        assert [column.name for column in metadata.columns] == [column["name"] for column in columns]
        assert metadata.columns[0].is_primary_key is True
        resolver = new_resolver(
            ResolverConfig(
                mode=FallbackStrategy.GRAVITINO_THEN_DIRECT,
                direct=DirectMetadataConfig(
                    engine=engine_name,
                    host=connector.config.host,
                    port=connector.config.port,
                    username=connector.config.username,
                    password=connector.config.password,
                    database=connector.config.database,
                    catalog="logical",
                ),
                gravitino=GravitinoMetadataConfig(
                    GravitinoConnection("127.0.0.1", 1),
                    "unavailable",
                ),
            )
        )
        fallback = resolver.load_table("logical", namespace, table)
        assert fallback.source == MetadataSource.JDBC
        assert fallback.fallback is True
        assert fallback.data.name == table
        resolver.close()

        connector.create_table(namespace, selected_table, [{"name": "id", "type": "INTEGER"}])
        connector.execute_update(f"INSERT INTO {selected_qualified} SELECT id FROM {qualified} WHERE id >= 2")
        selected, _, _ = connector.execute_query(f"SELECT id FROM {selected_qualified} ORDER BY id")
        assert [row["id"] for row in selected] == [2, 3]
    finally:
        connector.execute_update(f"DROP TABLE IF EXISTS {selected_qualified}")
        connector.execute_update(f"DROP TABLE IF EXISTS {qualified}")
        assert connector.table_exists(namespace, table) is False


@pytest.mark.integration
@pytest.mark.parametrize("engine_name", ["mysql", "postgresql"])
def test_relational_failed_batch_rolls_back(relational_connectors, engine_name):
    connector = relational_connectors[engine_name]
    namespace = connector.config.database if engine_name == "mysql" else "public"
    table = f"uq_py_rollback_{engine_name}_{time.time_ns()}"
    qualified = f"{namespace}.{table}"
    try:
        connector.create_table(
            namespace,
            table,
            [{"name": "id", "type": "INTEGER PRIMARY KEY"}],
        )
        with pytest.raises(RuntimeError):
            connector.insert_batch(namespace, table, ["id"], [[1], [1]], batch_size=2)
        row = connector.query_first(f"SELECT COUNT(*) AS count FROM {qualified}")
        assert row == {"count": 0}
    finally:
        connector.execute_update(f"DROP TABLE IF EXISTS {qualified}")


@pytest.mark.integration
def test_mysql_low_privilege_show_metadata_path(relational_endpoints, relational_connectors):
    endpoint = relational_endpoints.mysql
    database = endpoint.database
    username = "uq_py_mysql_low_priv"
    password = "uq-py-mysql-low-priv-it"
    table = f"uq_py_low_priv_{time.time_ns()}"
    qualified = f"`{database}`.`{table}`"
    admin = mysql.connector.connect(
        host=endpoint.host,
        port=endpoint.port,
        user="root",
        password="unified-query-root-it",
        connection_timeout=5,
    )
    low_connection = None
    try:
        cursor = admin.cursor()
        try:
            cursor.execute(f"DROP USER IF EXISTS '{username}'@'%'")
            cursor.execute(f"CREATE TABLE {qualified} ("
                           "id BIGINT PRIMARY KEY COMMENT 'identifier', "
                           "amount DECIMAL(10,2)) COMMENT='people'")
            cursor.execute(f"CREATE USER '{username}'@'%' IDENTIFIED BY '{password}'")
            cursor.execute(f"GRANT SELECT ON `{database}`.* TO '{username}'@'%'")
            admin.commit()
        finally:
            cursor.close()

        low_connection = mysql.connector.connect(
            host=endpoint.host,
            port=endpoint.port,
            user=username,
            password=password,
            database=database,
            connection_timeout=5,
        )
        denied_cursor = low_connection.cursor()
        try:
            with pytest.raises(mysql.connector.Error):
                denied_cursor.execute("SELECT COUNT(*) FROM mysql.user")
        finally:
            denied_cursor.close()

        low_config = type(relational_connectors["mysql"].config)(
            host=endpoint.host,
            port=endpoint.port,
            username=username,
            password=password,
            database=database,
            ssl_mode="PREFERRED",
        )
        low_connector = type(relational_connectors["mysql"])(
            low_config,
            relational_connectors["mysql"].pool_manager,
        )
        provider = SqlMetadataProvider(low_connector, "mysql", "low", database)
        schemas = provider.list_schemas("low", include_system_schemas=False)
        assert [schema.name for schema in schemas] == [database]
        tables = provider.list_tables("low", database)
        assert [item.name for item in tables] == [table]
        loaded = provider.load_table("low", database, table)
        assert loaded.comment == "people"
        assert loaded.columns[0].comment == "identifier"
        assert loaded.columns[0].is_primary_key is True
        assert loaded.columns[1].data_type == "decimal(10,2)"
        privileges = provider.list_database_privileges("low")
        privilege = next(item for item in privileges if item.name == database)
        assert (privilege.can_select, privilege.can_insert) == (True, False)
    finally:
        if low_connection is not None:
            low_connection.close()
        cursor = admin.cursor()
        try:
            cursor.execute(f"DROP TABLE IF EXISTS {qualified}")
            cursor.execute(f"DROP USER IF EXISTS '{username}'@'%'")
            admin.commit()
        finally:
            cursor.close()
            admin.close()


@pytest.mark.integration
def test_mysql_pool_rolls_back_uncommitted_work_on_return(relational_connectors):
    connector = relational_connectors["mysql"]
    namespace = connector.config.database
    table = f"uq_py_pool_reset_mysql_{time.time_ns()}"
    qualified = f"{namespace}.{table}"
    try:
        connector.create_table(
            namespace,
            table,
            [{"name": "id", "type": "INTEGER"}],
        )
        connection = connector.get_connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(f"INSERT INTO {qualified} (id) VALUES (%s)", (1,))
            finally:
                cursor.close()
        finally:
            connector.return_connection(connection)

        assert connector.query_first(f"SELECT COUNT(*) AS count FROM {qualified}") == {"count": 0}
    finally:
        connector.execute_update(f"DROP TABLE IF EXISTS {qualified}")


@pytest.mark.integration
def test_mysql_pool_restores_default_database_on_return(relational_connectors):
    connector = relational_connectors["mysql"]
    connection = connector.get_connection()
    try:
        cursor = connection.cursor()
        try:
            cursor.execute("USE information_schema")
        finally:
            cursor.close()
    finally:
        connector.return_connection(connection)

    assert connector.query_first("SELECT DATABASE() AS database_name") == {"database_name": connector.config.database}


@pytest.mark.integration
@pytest.mark.parametrize("engine_name", ["mysql", "postgresql"])
def test_relational_mixed_case_insert_and_postgresql_schema_namespace(relational_connectors, engine_name):
    connector = relational_connectors[engine_name]
    schema = f"uq_reporting_{time.time_ns()}" if engine_name == "postgresql" else connector.config.database
    table = f"CaseTable{time.time_ns()}"
    column = "MixedId"
    if engine_name == "postgresql":
        connector.execute_update(f'CREATE SCHEMA "{schema}"')
        qualified = f'"{schema}"."{table}"'
        quoted_column = f'"{column}"'
    else:
        qualified = f"`{schema}`.`{table}`"
        quoted_column = f"`{column}`"
    try:
        connector.create_table(schema, table, [{"name": column, "type": "INTEGER"}])
        inserted, _ = connector.insert_batch(schema, table, [column], [[7]], batch_size=1)
        assert inserted == 1
        assert connector.query_first(f"SELECT {quoted_column} AS value FROM {qualified}") == {"value": 7}
    finally:
        connector.execute_update(f"DROP TABLE IF EXISTS {qualified}")
        if engine_name == "postgresql":
            connector.execute_update(f'DROP SCHEMA "{schema}"')


@pytest.mark.integration
def test_relational_pool_exhaustion_and_error_recovery(relational_connectors):
    for _, connector, engine, _, _ in _cases(relational_connectors):
        pool = connector.pool_manager.get_or_create_pool(engine, connector.config)
        first = connector.get_connection()
        second = connector.get_connection()
        try:
            with pytest.raises(ConnectionPoolExhaustedError):
                connector.get_connection()
        finally:
            connector.return_connection(first)
            connector.return_connection(second)

        with pytest.raises(Exception):
            connector.execute_query("SELECT * FROM uq_missing_table")
        assert connector.query_first("SELECT 1 AS value") == {"value": 1}
        assert pool.get_stats().active_connections == 0
