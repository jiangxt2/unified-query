import time

import docker
import pytest

from tests.integration.hive_container import (
    LDAP_ADMIN_PASSWORD,
    LDAP_ADMIN_USER,
    LDAP_PASSWORD,
    LDAP_USER,
)
from unified_query.connectors.gravitino_client import GravitinoClient
from unified_query.connectors.hive import HiveConnector
from unified_query.core.config import HiveConfig
from unified_query.core.connection_pools import ConnectionPools, EngineType
from unified_query.metadata import (
    DirectMetadataConfig,
    ErrorClass,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    GravitinoMetadataProvider,
    HiveServer2MetadataProvider,
    MetadataProviderError,
    MetadataSource,
    ResolverConfig,
    new_resolver,
)

pytestmark = pytest.mark.integration


def test_real_hiveserver2_plain_authentication_uses_ldap_over_tls(hive_endpoint):
    pools = ConnectionPools(min_size=0, max_size=1, pool_timeout=1)
    connector = HiveConnector(
        HiveConfig(
            host=hive_endpoint.host,
            port=hive_endpoint.ldap_hs2_port,
            username=LDAP_USER,
            password=LDAP_PASSWORD,
            database="default",
            auth_mechanism="PLAIN",
            use_ssl=True,
            ca_cert=str(hive_endpoint.ldap_ca_cert),
            verify_cert=True,
            connect_timeout=5,
            # Hive 3.1.3 restricts statement overlays for non-admin users;
            # authentication itself does not require a query timeout overlay.
            query_timeout=0,
        ),
        pools,
    )
    try:
        assert connector.query_first("SELECT 1 AS authenticated") == {"authenticated": 1}
    finally:
        pools.close_all_pools()

    _assert_ldap_connection_fails(hive_endpoint, LDAP_USER, "wrong-password", trusted_certificate=True)
    _assert_ldap_connection_fails(hive_endpoint, "", "", trusted_certificate=True)
    _assert_ldap_connection_fails(hive_endpoint, LDAP_USER, LDAP_PASSWORD, trusted_certificate=False)


def _assert_ldap_connection_fails(hive_endpoint, username, password, *, trusted_certificate):
    pools = ConnectionPools(min_size=0, max_size=1, pool_timeout=1)
    connector = HiveConnector(
        HiveConfig(
            host=hive_endpoint.host,
            port=hive_endpoint.ldap_hs2_port,
            username=username,
            password=password,
            database="default",
            auth_mechanism="PLAIN",
            use_ssl=True,
            ca_cert=str(hive_endpoint.ldap_ca_cert) if trusted_certificate else None,
            verify_cert=True,
            connect_timeout=5,
            query_timeout=0,
        ),
        pools,
    )
    try:
        with pytest.raises(Exception) as captured:
            connector.execute_query("SELECT 1")
        message = str(captured.value)
        assert LDAP_PASSWORD not in message
    finally:
        pools.close_all_pools()


@pytest.fixture(scope="module")
def hive_database(hive_endpoint):
    host, hs2_port = hive_endpoint.host, hive_endpoint.hs2_port
    database = f"uq_py_hs2_{time.time_ns()}"
    pools = ConnectionPools(min_size=0, max_size=1, pool_timeout=1)
    connector = HiveConnector(
        HiveConfig(
            host=host,
            port=hs2_port,
            username="root",
            password="hive",
            database="default",
            auth_mechanism="PLAIN",
            query_timeout=30,
        ),
        pools,
    )
    try:
        connector.execute_update(f"CREATE DATABASE `{database}`")
        connector.execute_update(
            f"CREATE TABLE `{database}`.`items_2026` "
            "(id INT COMMENT 'identifier', name STRING, amount DECIMAL(10,2), bare_decimal DECIMAL, "
            "tags ARRAY<STRING>, attributes MAP<STRING,INT>, "
            "payload STRUCT<label:STRING,score:INT>, "
            "nested_payload ARRAY<STRUCT<name:STRING,metrics:MAP<STRING,INT>>>, "
            "choice UNIONTYPE<INT,STRING>, empty_comment STRING) "
            "COMMENT 'items table' PARTITIONED BY (region STRING COMMENT 'partition region') "
            "STORED AS TEXTFILE"
        )
        connector.execute_update(
            f"INSERT INTO `{database}`.`items_2026` PARTITION (`region`='cn') "
            "SELECT id, name, amount, CAST(id AS DECIMAL), array(name), map('value', id), "
            "named_struct('label', name, 'score', id), "
            "array(named_struct('name', name, 'metrics', map('value', id))), "
            "create_union(0, id, name), '' FROM ("
            "SELECT 1 id, 'alpha' name, CAST(1.00 AS DECIMAL(10,2)) amount UNION ALL "
            "SELECT 2, 'beta', CAST(2.00 AS DECIMAL(10,2)) UNION ALL "
            "SELECT 3, 'gamma', CAST(3.00 AS DECIMAL(10,2)) UNION ALL "
            "SELECT 4, 'delta', CAST(4.00 AS DECIMAL(10,2))) values_source"
        )
        connector.execute_update(f"CREATE TABLE `{database}`.`selected_items` (id INT, name STRING) STORED AS TEXTFILE")
        connector.execute_update(
            f"INSERT INTO `{database}`.`selected_items` SELECT id, name FROM `{database}`.`items_2026` WHERE id >= 3"
        )
        connector.execute_update(
            f"CREATE EXTERNAL TABLE `{database}`.`external_items` (id INT) "
            f"COMMENT 'external table' STORED AS TEXTFILE LOCATION 'file:///tmp/{database}-external'"
        )
        connector.execute_update(
            f"CREATE VIEW `{database}`.`items_view` COMMENT 'items view' AS "
            f"SELECT id, region FROM `{database}`.`items_2026`"
        )
        connector.execute_update(f"CREATE TABLE `{database}`.`itemsx2026` (id INT) STORED AS TEXTFILE")
        yield database
    finally:
        try:
            connector.execute_update(f"DROP DATABASE IF EXISTS `{database}` CASCADE")
        finally:
            pools.close_all_pools()


def test_real_hiveserver2_query_page_iterator_and_pool_release(hive_database, hive_endpoint):
    host, hs2_port = hive_endpoint.host, hive_endpoint.hs2_port
    pools = ConnectionPools(min_size=1, max_size=2, pool_timeout=1)
    connector = HiveConnector(
        HiveConfig(
            host=host,
            port=hs2_port,
            username="root",
            password="hive",
            database=hive_database,
            auth_mechanism="PLAIN",
            fetch_size=2,
            query_timeout=30,
        ),
        pools,
    )
    try:
        rows, columns, _ = connector.execute_query("SELECT id, name FROM items_2026 ORDER BY id")
        assert columns == ["id", "name"]
        assert [row["id"] for row in rows] == [1, 2, 3, 4]
        selected, _, _ = connector.execute_query("SELECT id, name FROM selected_items ORDER BY id")
        assert [row["name"] for row in selected] == ["gamma", "delta"]

        first = connector.query_first("SELECT name FROM items_2026 WHERE id = %s", params=(2,))
        assert first == {"name": "beta"}

        page, _, _ = connector.query_page("SELECT id FROM items_2026 ORDER BY id", 2, 1)
        assert page == [{"id": 3}]

        plan = connector.explain_query("SELECT * FROM items_2026 WHERE id = %s", params=(1,))
        assert plan and plan != "No execution plan returned"

        iterator = connector.query_iterator("SELECT id FROM items_2026 ORDER BY id", fetch_size=1)
        try:
            assert next(iterator) == {"id": 1}
        finally:
            iterator.close()

        database = f"uq_py_hive_{time.time_ns()}"
        try:
            connector.execute_update(f"CREATE DATABASE IF NOT EXISTS `{database}`")
            connector.execute_update(f"CREATE TABLE `{database}`.`userXevents` (id INT) STORED AS TEXTFILE")
            assert not connector.table_exists(database, "user_events")
            connector.execute_update(
                f"CREATE TABLE `{database}`.`items` (id INT, name STRING) "
                "PARTITIONED BY (region STRING) STORED AS TEXTFILE"
            )
            connector.execute_update(f"INSERT INTO `{database}`.`items` PARTITION (`region`='cn') VALUES (1, 'alpha')")
            typed = connector.query_first(f"SELECT id, name, region FROM `{database}`.`items`")
            assert typed == {"id": 1, "name": "alpha", "region": "cn"}
            assert connector.table_exists(database, "items")
            assert any("id" in row.values() for row in connector.describe_table(database, "items"))
        finally:
            connector.execute_update(f"DROP DATABASE IF EXISTS `{database}` CASCADE")
        stats = pools.get_pool_stats(
            EngineType.HIVE,
            host,
            hs2_port,
            hive_database,
        )
        assert stats is not None
        assert stats.active_connections == 0
    finally:
        pools.close_all_pools()


def test_real_hiveserver2_metadata_mapping_fallback_and_missing_object(hive_database, hive_endpoint):
    host, hs2_port = hive_endpoint.host, hive_endpoint.hs2_port
    database = hive_database
    pools = ConnectionPools(min_size=1, max_size=2, pool_timeout=1)
    hive_config = HiveConfig(
        host=host,
        port=hs2_port,
        username="root",
        password="hive",
        database="default",
        auth_mechanism="PLAIN",
        query_timeout=30,
        fetch_size=2,
    )
    provider = HiveServer2MetadataProvider("hive_catalog", HiveConnector(hive_config, pools))
    try:
        assert provider.source == MetadataSource.JDBC
        assert provider.get_catalog_properties("hive_catalog") == {
            "engine": "hive",
            "database": "default",
            "metadataTransport": "hiveserver2",
        }
        assert database in [value.name for value in provider.list_schemas("hive_catalog")]
        tables = provider.list_tables("hive_catalog", database)
        assert {"items_2026", "itemsx2026", "external_items", "items_view"}.issubset({value.name for value in tables})
        table = provider.load_table("hive_catalog", database, "items_2026")
        assert table.comment == "items table"
        assert [value.name for value in table.columns] == [
            "id",
            "name",
            "amount",
            "bare_decimal",
            "tags",
            "attributes",
            "payload",
            "nested_payload",
            "choice",
            "empty_comment",
            "region",
        ]
        assert [value.data_type for value in table.columns] == [
            "INT",
            "STRING",
            "DECIMAL(10,2)",
            "DECIMAL(10,0)",
            "array<string>",
            "map<string,int>",
            "struct<label:string,score:int>",
            "array<struct<name:string,metrics:map<string,int>>>",
            "uniontype<int,string>",
            "STRING",
            "STRING",
        ]
        assert [value.ordinal_position for value in table.columns] == list(range(1, 12))
        assert table.columns[0].comment == "identifier"
        assert table.columns[9].comment == ""
        assert table.columns[10].comment == "partition region"
        assert all(value.default_value is None for value in table.columns)
        assert table.partition_keys == () and table.partitions == ()
        assert provider.load_table("hive_catalog", database, "external_items").comment == "external table"
        assert provider.load_table("hive_catalog", database, "items_view").comment == "items view"

        with pytest.raises(MetadataProviderError) as unavailable:
            provider.list_partitions("hive_catalog", database, "items_2026", 10)
        assert unavailable.value.error_class == ErrorClass.UNAVAILABLE
        privileges = provider.list_database_privileges("hive_catalog")
        privilege = next(value for value in privileges if value.name == database)
        assert all(
            value is None
            for value in (
                privilege.can_select,
                privilege.can_insert,
                privilege.can_update,
                privilege.can_delete,
                privilege.can_create_table,
                privilege.can_create_distributed_table,
            )
        )

        with pytest.raises(MetadataProviderError) as captured:
            provider.load_table("hive_catalog", database, "missing")
        assert captured.value.error_class == ErrorClass.NOT_FOUND

        resolver_config = ResolverConfig(
            mode=FallbackStrategy.GRAVITINO_THEN_DIRECT,
            direct=DirectMetadataConfig(
                engine="hive",
                host=host,
                port=hs2_port,
                username="root",
                password="hive",
                database="default",
                catalog="hive_catalog",
            ),
            gravitino=GravitinoMetadataConfig(
                GravitinoConnection("127.0.0.1", 1),
                "unavailable",
            ),
        )
        resolver = new_resolver(resolver_config)
        fallback = resolver.list_schemas("hive_catalog")
        assert fallback.source == MetadataSource.JDBC
        assert fallback.fallback is True
        assert database in [value.name for value in fallback.data]

        direct_resolver = new_resolver(
            ResolverConfig(
                mode=FallbackStrategy.DIRECT_ONLY,
                direct=resolver_config.direct,
            )
        )
        direct = direct_resolver.list_schemas("hive_catalog")
        assert direct.source == MetadataSource.JDBC
        assert direct.fallback is False
        assert database in [value.name for value in direct.data]
        resolver.close()
        direct_resolver.close()
    finally:
        pools.close_all_pools()


def test_real_gravitino_hive_complex_table_metadata(hive_database, hive_gravitino_endpoint):
    endpoint = hive_gravitino_endpoint
    provider = GravitinoMetadataProvider(GravitinoClient(f"http://{endpoint.host}:{endpoint.port}", endpoint.metalake))
    try:
        tables = provider.list_tables(endpoint.catalog, hive_database)
        assert "items_2026" in {table.name for table in tables}

        table = provider.load_table(endpoint.catalog, hive_database, "items_2026")
        columns = provider.list_columns(endpoint.catalog, hive_database, "items_2026")

        assert [column.name for column in table.columns] == [
            "id",
            "name",
            "amount",
            "bare_decimal",
            "tags",
            "attributes",
            "payload",
            "nested_payload",
            "choice",
            "empty_comment",
            "region",
        ]
        assert [column.data_type for column in table.columns] == [
            "integer",
            "string",
            "decimal(10,2)",
            "decimal(10,0)",
            "list<string>",
            "map<string,integer>",
            "struct<label:string NULL,score:integer NULL>",
            "list<struct<name:string NULL,metrics:map<string,integer> NULL>>",
            "union<integer,string>",
            "string",
            "string",
        ]
        assert all(column.nullable for column in table.columns)
        assert columns == list(table.columns)
        assert [column.name for column in table.partition_keys] == ["region"]
        assert table.partition_keys[0].is_partition_key is True
    finally:
        provider.close()


def test_real_sql_standard_authorization_denies_get_columns_until_select_is_granted(hive_endpoint):
    database = f"uq_py_hs2_authz_{time.time_ns()}"
    admin_pools = ConnectionPools(min_size=0, max_size=1, pool_timeout=1)
    restricted_pools = ConnectionPools(min_size=0, max_size=1, pool_timeout=1)
    admin = HiveConnector(_ldap_config(hive_endpoint, LDAP_ADMIN_USER, LDAP_ADMIN_PASSWORD), admin_pools)
    restricted = HiveConnector(_ldap_config(hive_endpoint, LDAP_USER, LDAP_PASSWORD), restricted_pools)
    provider = HiveServer2MetadataProvider("hive_catalog", restricted)
    try:
        _run_admin_statements(
            admin,
            "SET ROLE admin",
            f"CREATE DATABASE IF NOT EXISTS `{database}` LOCATION 'file:///tmp/{database}.db'",
            f"CREATE TABLE `{database}`.`readable_table` (id INT COMMENT 'readable') STORED AS TEXTFILE",
            f"CREATE TABLE `{database}`.`denied_table` (id INT COMMENT 'denied') STORED AS TEXTFILE",
            f"GRANT SELECT ON TABLE `{database}`.`readable_table` TO USER {LDAP_USER}",
        )
        assert {"readable_table", "denied_table"}.issubset(
            {value.name for value in provider.list_tables("hive_catalog", database)}
        )
        assert [value.name for value in provider.load_table("hive_catalog", database, "readable_table").columns] == [
            "id"
        ]
        with pytest.raises(MetadataProviderError) as denied:
            provider.load_table("hive_catalog", database, "denied_table")
        assert denied.value.error_class == ErrorClass.PERMISSION
        assert denied.value.error_class.allows_fallback is False

        _run_admin_statements(
            admin,
            "SET ROLE admin",
            f"GRANT SELECT ON TABLE `{database}`.`denied_table` TO USER {LDAP_USER}",
        )
        assert [value.name for value in provider.load_table("hive_catalog", database, "denied_table").columns] == ["id"]
    finally:
        try:
            _run_admin_statements(admin, "SET ROLE admin", f"DROP DATABASE IF EXISTS `{database}` CASCADE")
        finally:
            restricted_pools.close_all_pools()
            admin_pools.close_all_pools()


def test_real_hiveserver2_metastore_outage_is_fallback_eligible_and_recovers(hive_endpoint):
    pools = ConnectionPools(min_size=0, max_size=1, pool_timeout=1)
    provider = HiveServer2MetadataProvider(
        "hive_catalog",
        HiveConnector(
            HiveConfig(
                host=hive_endpoint.host,
                port=hive_endpoint.hs2_port,
                username="root",
                password="hive",
                database="default",
                auth_mechanism="PLAIN",
                query_timeout=15,
                fetch_size=2,
            ),
            pools,
        ),
    )
    client = docker.from_env()
    metastore = client.containers.get(hive_endpoint.metastore_container)
    try:
        metastore.stop(timeout=5)
        with pytest.raises(MetadataProviderError) as captured:
            provider.list_schemas("hive_catalog")
        # Hive 3.1.3 may access the metastore while opening the session, before
        # GetSchemas starts. Depending on the backend failure mode this is a
        # transport timeout, network failure or structured unavailable status.
        assert captured.value.error_class in {
            ErrorClass.NETWORK,
            ErrorClass.TIMEOUT,
            ErrorClass.UNAVAILABLE,
        }
        assert captured.value.error_class.allows_fallback is True
    finally:
        metastore.start()
        try:
            deadline = time.monotonic() + 60
            last_error = None
            while time.monotonic() < deadline:
                try:
                    provider.list_schemas("hive_catalog")
                    break
                except MetadataProviderError as error:
                    last_error = error
                    time.sleep(1)
            else:
                raise AssertionError(f"HiveServer2 did not recover after metastore restart: {last_error}")
        finally:
            pools.close_all_pools()
            client.close()


def _ldap_config(hive_endpoint, username, password):
    return HiveConfig(
        host=hive_endpoint.host,
        port=hive_endpoint.ldap_hs2_port,
        username=username,
        password=password,
        database="default",
        auth_mechanism="PLAIN",
        use_ssl=True,
        ca_cert=str(hive_endpoint.ldap_ca_cert),
        verify_cert=True,
        connect_timeout=5,
        query_timeout=30,
        fetch_size=2,
    )


def _run_admin_statements(connector, *statements):
    connection = connector.get_connection()
    cursor = None
    try:
        cursor = connection.cursor()
        for statement in statements:
            cursor.execute(statement)
    finally:
        if cursor is not None:
            cursor.close()
        connector.return_connection(connection)


def test_real_hiveserver2_query_iterator_tuple_rows(hive_database, hive_endpoint):
    pool = ConnectionPools(min_size=0, max_size=2, pool_timeout=2)
    connector = HiveConnector(
        HiveConfig(
            host=hive_endpoint.host,
            port=hive_endpoint.hs2_port,
            username="root",
            password="hive",
            database=hive_database,
            auth_mechanism="PLAIN",
            query_timeout=30,
        ),
        pool,
    )
    try:
        with connector.query_iterator(
            "SELECT id, name FROM items_2026 ORDER BY id LIMIT 1", row_mode="tuple"
        ) as iterator:
            columns = iterator.columns
            rows = list(iterator)
        assert [column.name for column in columns] == ["id", "name"]
        assert rows == [(1, "alpha")]
        assert isinstance(rows[0], tuple)

        with connector.query_iterator(
            "SELECT id, name FROM items_2026 WHERE 1 = 0", row_mode="tuple"
        ) as iterator:
            columns = iterator.columns
            rows = list(iterator)
        assert [column.name for column in columns] == ["id", "name"]
        assert rows == []
    finally:
        pool.close_all_pools()
