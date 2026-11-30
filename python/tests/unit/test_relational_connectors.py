"""Unit contracts for MySQL and PostgreSQL connector extensions."""

from unittest.mock import MagicMock, patch

import pytest

from unified_query_api.connectors import MysqlConnector, PostgresConnector
from unified_query_api.connectors.protocol_handler import ProtocolHandler
from unified_query_api.core.config import DorisConfig, MySQLConfig, PostgreSQLConfig
from unified_query_api.core.connection_pools import ConnectionPools, EngineType


def test_relational_configs_normalize_security_and_isolate_pool_keys():
    mysql = MySQLConfig(
        host="mysql.local",
        port=3307,
        database="analytics",
        ssl_mode="preferred",
        read_timeout=3,
        ssl_ca="/certs/mysql-ca.pem",
    )
    postgres = PostgreSQLConfig(
        host="postgres.local",
        port=5433,
        database="analytics",
        schema_name="reporting",
        ssl_mode="REQUIRE",
        statement_timeout_ms=2500,
    )

    assert mysql.ssl_mode == "PREFERRED"
    assert mysql.pool_key == (
        "mysql.local",
        3307,
        "analytics",
        "root",
        "PREFERRED",
        "/certs/mysql-ca.pem",
        None,
        None,
    )
    assert mysql.connection_kwargs["ssl_disabled"] is False
    assert mysql.connection_kwargs["require_tls"] is False
    assert mysql.connection_kwargs["ssl_ca"] == "/certs/mysql-ca.pem"
    assert mysql.connection_kwargs["read_timeout"] == 3
    assert "password" not in mysql.connection_kwargs

    assert postgres.ssl_mode == "require"
    assert postgres.pool_key == (
        "postgres.local",
        5433,
        "analytics",
        "reporting",
        "postgres",
        "require",
        None,
        None,
        None,
    )
    assert "search_path=reporting" in postgres.connection_kwargs["options"]
    assert "statement_timeout=2500" in postgres.connection_kwargs["options"]

    with pytest.raises(ValueError):
        PostgreSQLConfig(schema_name="public -c statement_timeout=0")


def test_mysql_required_tls_rejects_an_insecure_driver_connection(monkeypatch):
    from unified_query_api.core.mysql_protocol_pool import MySQLProtocolPool

    insecure = MagicMock()
    insecure.is_secure = False
    monkeypatch.setattr(
        "unified_query_api.core.mysql_protocol_pool.mysql.connector.connect",
        lambda **_kwargs: insecure,
    )
    pool = MySQLProtocolPool(
        host="mysql.local",
        port=3306,
        user="user",
        password="secret",
        database="analytics",
        min_size=0,
        max_size=1,
        connection_kwargs={"require_tls": True},
    )

    with pytest.raises(RuntimeError, match="TLS is required"):
        pool.get_connection(timeout=0.1)
    insecure.close.assert_called_once_with()
    pool.close()


def test_mysql_pool_discards_a_connection_closed_by_an_abandoned_stream():
    from unified_query_api.core.mysql_protocol_pool import MySQLProtocolPool

    connection = MagicMock()
    connection.is_connected.return_value = False
    pool = MySQLProtocolPool(
        host="mysql.local",
        port=3306,
        user="user",
        password="secret",
        database="analytics",
        min_size=0,
        max_size=1,
    )
    pool._create_connection = lambda: connection

    borrowed = pool.get_connection(timeout=0.1)
    pool.return_connection(borrowed)

    assert pool.size == 0
    assert pool.get_stats().idle_connections == 0
    connection.close.assert_called_once_with()
    pool.close()


def test_mysql_pool_resets_transaction_only_when_enabled():
    from unified_query_api.core.mysql_protocol_pool import MySQLProtocolPool

    connection = MagicMock()
    connection.is_connected.return_value = True
    pool = MySQLProtocolPool(
        host="mysql.local",
        port=3306,
        user="user",
        password="secret",
        database="analytics",
        min_size=0,
        max_size=1,
        reset_on_return=True,
    )
    pool._create_connection = lambda: connection

    borrowed = pool.get_connection(timeout=0.1)
    pool.return_connection(borrowed)

    connection.rollback.assert_called_once_with()
    assert pool.get_stats().idle_connections == 1
    pool.close()


def test_mysql_pool_restores_default_database_before_reuse():
    from unified_query_api.core.mysql_protocol_pool import MySQLProtocolPool

    connection = MagicMock()
    connection.is_connected.return_value = True
    pool = MySQLProtocolPool(
        host="mysql.local",
        port=3306,
        user="user",
        password="secret",
        database="analytics",
        min_size=0,
        max_size=1,
        restore_database_on_return=True,
    )
    pool._create_connection = lambda: connection

    borrowed = pool.get_connection(timeout=0.1)
    pool.return_connection(borrowed)

    cursor = connection.cursor.return_value
    cursor.execute.assert_called_once_with("USE `analytics`")
    cursor.close.assert_called_once_with()
    assert pool.get_stats().idle_connections == 1
    pool.close()


def test_mysql_pool_rejects_activation_after_close():
    from unified_query_api.core.exceptions import PoolClosedError
    from unified_query_api.core.mysql_protocol_pool import MySQLProtocolPool

    connection = MagicMock()
    pool = MySQLProtocolPool(
        host="mysql.local",
        port=3306,
        user="user",
        password="secret",
        database="analytics",
        min_size=0,
        max_size=1,
    )
    pool._size = 1
    pool.close()

    with pytest.raises(PoolClosedError):
        pool._activate_connection(connection)
    connection.close.assert_called_once_with()


def test_doris_pool_restores_default_database_on_return():
    pools = ConnectionPools(min_size=0, max_size=1)
    with patch("unified_query_api.core.connection_pools.MySQLProtocolPool") as pool_type:
        pools._create_doris_pool(DorisConfig(database="analytics"))
    assert pool_type.call_args.kwargs["restore_database_on_return"] is True


def test_relational_configs_load_expected_environment_names(tmp_path, monkeypatch):
    for name in (
        "MYSQL_HOST",
        "MYSQL_PORT",
        "MYSQL_USERNAME",
        "MYSQL_PASSWORD",
        "MYSQL_DATABASE",
        "POSTGRESQL_HOST",
        "POSTGRESQL_PORT",
        "POSTGRESQL_USERNAME",
        "POSTGRESQL_PASSWORD",
        "POSTGRESQL_DATABASE",
        "POSTGRESQL_SCHEMA",
    ):
        monkeypatch.delenv(name, raising=False)

    env_file = tmp_path / ".env"
    env_file.write_text(
        "MYSQL_HOST=mysql.example\n"
        "MYSQL_PORT=3308\n"
        "MYSQL_USERNAME=mysql_user\n"
        "MYSQL_PASSWORD=mysql_secret\n"
        "MYSQL_DATABASE=mysql_db\n"
        "POSTGRESQL_HOST=postgres.example\n"
        "POSTGRESQL_PORT=5434\n"
        "POSTGRESQL_USERNAME=postgres_user\n"
        "POSTGRESQL_PASSWORD=postgres_secret\n"
        "POSTGRESQL_DATABASE=postgres_db\n"
        "POSTGRESQL_SCHEMA=tenant_a\n",
        encoding="utf-8",
    )

    mysql = MySQLConfig.from_env_file(str(env_file))
    postgres = PostgreSQLConfig.from_env_file(str(env_file))
    assert (mysql.host, mysql.port, mysql.database) == ("mysql.example", 3308, "mysql_db")
    assert (postgres.host, postgres.port, postgres.database, postgres.schema_name) == (
        "postgres.example",
        5434,
        "postgres_db",
        "tenant_a",
    )


def test_relational_connectors_are_thin_base_connector_extensions():
    pools = MagicMock(spec=ConnectionPools)
    mysql = MysqlConnector(MySQLConfig(), pools)
    postgres = PostgresConnector(PostgreSQLConfig(), pools)

    assert mysql.engine_type == EngineType.MYSQL
    assert mysql._dbapi_dialect == "mysql"
    assert postgres.engine_type == EngineType.POSTGRESQL
    assert postgres._dbapi_dialect == "postgresql"


def test_connection_manager_routes_new_engines_to_existing_contract(monkeypatch):
    pools = ConnectionPools(min_size=0)
    mysql_pool = MagicMock()
    postgres_pool = MagicMock()
    monkeypatch.setattr(pools, "_create_mysql_pool", lambda config: mysql_pool)
    monkeypatch.setattr(pools, "_create_postgresql_pool", lambda config: postgres_pool)

    assert pools.get_or_create_pool(EngineType.MYSQL, MySQLConfig()) is mysql_pool
    assert pools.get_or_create_pool(EngineType.POSTGRESQL, PostgreSQLConfig()) is postgres_pool
    pools.close_all_pools()


def test_connection_manager_isolates_users_and_rotates_idle_credentials(monkeypatch):
    pools = ConnectionPools(min_size=0)
    created = []
    created_configs = []

    def create_pool(config):
        pool = MagicMock()
        pool.get_stats.return_value.active_connections = 0
        created.append(pool)
        created_configs.append(config)
        return pool

    monkeypatch.setattr(pools, "_create_mysql_pool", create_pool)

    first = MySQLConfig(username="tenant_a", password="first")
    second_user = MySQLConfig(username="tenant_b", password="second")
    changed_password = MySQLConfig(username="tenant_a", password="rotated")

    first_pool = pools.get_or_create_pool(EngineType.MYSQL, first)
    assert first_pool is not pools.get_or_create_pool(EngineType.MYSQL, second_user)
    rotated_pool = pools.get_or_create_pool(EngineType.MYSQL, changed_password)
    assert rotated_pool is not first_pool
    assert created_configs[-1].password == "rotated"
    first_pool.close.assert_called_once()
    pools.close_all_pools()


def test_connection_manager_does_not_rotate_credentials_under_active_borrowers(monkeypatch):
    pools = ConnectionPools(min_size=0)
    active = MagicMock()
    active.get_stats.return_value.active_connections = 1
    monkeypatch.setattr(pools, "_create_mysql_pool", lambda _config: active)
    pools.get_or_create_pool(EngineType.MYSQL, MySQLConfig(password="first"))

    with pytest.raises(ValueError, match="still has borrowed connections; retry"):
        pools.get_or_create_pool(EngineType.MYSQL, MySQLConfig(password="rotated"))

    active.close.assert_not_called()
    pools.close_all_pools()


def test_postgresql_query_uses_dict_cursor_schema_params_and_closes():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.fetchall.return_value = [{"id": 1}]
    cursor.description = [MagicMock(name="id")]
    cursor.description[0].name = "id"

    rows, columns, _ = ProtocolHandler.execute_query(
        conn,
        "SELECT id FROM items WHERE id = %s",
        "reporting",
        (1,),
        dbapi_dialect="postgresql",
    )

    assert rows == [{"id": 1}]
    assert columns == ["id"]
    assert cursor.execute.call_args_list[0].args == ('SET LOCAL search_path TO "reporting"',)
    assert cursor.execute.call_args_list[1].args == ("SELECT id FROM items WHERE id = %s", (1,))
    cursor.close.assert_called_once()


def test_postgresql_update_commits_and_rolls_back_on_error():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.rowcount = 2

    affected, _ = ProtocolHandler.execute_update(
        conn,
        "UPDATE items SET value = %s",
        "public",
        ("ok",),
        dbapi_dialect="postgresql",
    )
    assert affected == 2
    conn.commit.assert_called_once()

    conn.reset_mock()
    cursor = conn.cursor.return_value
    cursor.execute.side_effect = RuntimeError("write failed")
    with pytest.raises(RuntimeError, match="Update execution failed"):
        ProtocolHandler.execute_update(
            conn,
            "UPDATE items SET value = %s",
            params=("bad",),
            dbapi_dialect="postgresql",
        )
    conn.rollback.assert_called_once()
    cursor.close.assert_called_once()


def test_postgresql_batch_rolls_back_failed_batch():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.executemany.side_effect = RuntimeError("duplicate key")

    with pytest.raises(RuntimeError, match="Batch insert failed"):
        ProtocolHandler.insert_batch(
            conn,
            "public",
            "items",
            ["id"],
            iter([[1], [1]]),
            batch_size=2,
            dbapi_dialect="postgresql",
        )
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()
    cursor.close.assert_called_once()


def test_mysql_batch_quotes_mixed_case_identifiers():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.rowcount = 1

    inserted, _ = ProtocolHandler.insert_batch(
        conn,
        "Analytics",
        "OrderItems",
        ["MixedId"],
        iter([[1]]),
        batch_size=1,
    )

    assert inserted == 1
    assert cursor.executemany.call_args.args[0] == ("INSERT INTO `Analytics`.`OrderItems` (`MixedId`) VALUES (%s)")


def test_mysql_protocol_remains_the_default_dbapi_path():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.fetchall.return_value = [{"value": 1}]
    cursor.description = [("value",)]

    rows, columns, _ = ProtocolHandler.execute_query(conn, "SELECT 1 AS value")
    conn.cursor.assert_called_once_with(dictionary=True)
    assert rows == [{"value": 1}]
    assert columns == ["value"]


def test_base_connector_generates_relational_metadata_and_ddl_sql():
    postgres = PostgresConnector(PostgreSQLConfig())
    with patch.object(
        postgres,
        "execute_query",
        return_value=([{"column_name": "id"}], ["column_name"], 1.0),
    ) as query:
        assert postgres.table_exists("public", "items")
        query.assert_called_once_with(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s",
            params=("public", "items"),
        )

    with patch.object(postgres, "_execute_statements_atomically") as execute:
        postgres.create_table(
            "public",
            "items",
            [
                {"name": "id", "type": "INTEGER"},
                {"name": "name", "type": "VARCHAR(64)", "comment": "owner's name"},
            ],
        )
        statements = execute.call_args.args[0]
        assert statements[0] == ('CREATE TABLE IF NOT EXISTS "public"."items" ("id" INTEGER, "name" VARCHAR(64))')
        assert statements[1] == ('COMMENT ON COLUMN "public"."items"."name" IS \'owner\'\'s name\'')

    mysql = MysqlConnector(MySQLConfig())
    with patch.object(mysql, "execute_query", return_value=([], [], 1.0)) as query:
        assert not mysql.table_exists("test", "orders_2024")
        query.assert_called_once_with(
            "SHOW TABLES FROM test LIKE %s",
            params=(r"orders\_2024",),
        )

    clickhouse = MagicMock()
    clickhouse.engine_type = EngineType.CLICKHOUSE
    clickhouse._is_native = True
    clickhouse.table_exists = MysqlConnector.table_exists.__get__(clickhouse, MysqlConnector)
    clickhouse.execute_query.return_value = ([], [], 1.0)
    assert not clickhouse.table_exists("analytics", "user_events")
    clickhouse.execute_query.assert_called_once_with(
        "SELECT 1 FROM system.tables WHERE database = 'analytics' AND name = 'user_events'"
    )

    with patch.object(mysql, "execute_update") as execute:
        mysql.create_table("test", "items", [{"name": "name", "type": "VARCHAR(64)", "comment": "display"}])
        assert execute.call_args.args[0] == (
            "CREATE TABLE IF NOT EXISTS `test`.`items` (`name` VARCHAR(64) COMMENT 'display')"
        )


def test_postgresql_comments_preserve_whitespace_and_backslashes():
    postgres = PostgresConnector(PostgreSQLConfig())
    with patch.object(postgres, "_execute_statements_atomically") as execute:
        postgres.create_table(
            "public",
            "items",
            [{"name": "name", "type": "TEXT", "comment": "  path\\owner's  "}],
        )
    assert execute.call_args.args[0][1] == 'COMMENT ON COLUMN "public"."items"."name" IS \'  path\\owner\'\'s  \''


def test_postgresql_iterator_early_close_releases_cursor_and_connection():
    postgres = PostgresConnector(PostgreSQLConfig())
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.fetchone.return_value = {"id": 1}

    with (
        patch.object(postgres, "get_connection", return_value=conn),
        patch.object(postgres, "return_connection") as returned,
    ):
        iterator = postgres.query_iterator("SELECT id FROM items", database="public", fetch_size=1)
        assert next(iterator) == {"id": 1}
        iterator.close()

    cursor.close.assert_called_once()
    returned.assert_called_once_with(conn)


def test_mysql_iterator_discards_connection_when_closed_with_unread_rows():
    mysql = MysqlConnector(MySQLConfig())
    conn = MagicMock()
    conn.unread_result = True
    cursor = conn.cursor.return_value
    cursor.fetchone.return_value = {"id": 1}

    with patch.object(mysql, "get_connection", return_value=conn), patch.object(mysql, "return_connection") as returned:
        iterator = mysql.query_iterator("SELECT id FROM items", fetch_size=1)
        assert next(iterator) == {"id": 1}
        iterator.close()

    conn.close.assert_called_once_with()
    cursor.close.assert_not_called()
    returned.assert_called_once_with(conn)
