import json
import socket
import ssl
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from types import SimpleNamespace
from urllib.error import HTTPError, URLError

import pytest
from mysql.connector.errors import DatabaseError

from unified_query.connectors.gravitino_client import (
    MAX_GRAVITINO_RESPONSE_BYTES,
    MAX_GRAVITINO_TYPE_NESTING,
    GravitinoClient,
    GravitinoRequestError,
)
from unified_query.metadata import (
    CatalogMetadata,
    DatabasePrivilegeMetadata,
    DirectMetadataConfig,
    DorisCatalogMetadata,
    ErrorClass,
    FallbackStrategy,
    MetadataProviderError,
    MetadataResolver,
    MetadataSource,
    ResolverConfig,
)
from unified_query.metadata.direct import (
    ClickHouseMetadataProvider,
    GravitinoMetadataProvider,
    SqlMetadataProvider,
    _database_privileges,
    _doris_quote,
    _metadata_name,
    _mysql_active_roles,
    _mysql_type_metadata,
    _normalize_doris_type,
    _parse_mysql_grants,
)

SHARED_GRAVITINO_FIXTURES = Path(__file__).parents[3] / "testdata" / "gravitino" / "hive-table"
SHARED_GRAVITINO_MANIFEST = json.loads((SHARED_GRAVITINO_FIXTURES / "manifest.json").read_text())


class FakeConnector:
    def __init__(self, engine="mysql"):
        self.config = SimpleNamespace(host="127.0.0.1", port=3306, database="app", schema_name="public")
        self.calls = []
        self.engine = engine

    def execute_query(self, sql, database=None, *, params=None):
        self.calls.append((sql, params))
        if "SCHEMATA" in sql or "schemata" in sql:
            return ([{"schema_name": "app"}], ["schema_name"], 1.0)
        if "information_schema.TABLES" in sql or "information_schema.tables" in sql:
            return (
                [
                    {
                        "table_name": "users",
                        "table_type": "BASE TABLE",
                        "table_comment": "people",
                    }
                ],
                [],
                1.0,
            )
        if "information_schema.COLUMNS" in sql or "information_schema.columns" in sql:
            return (
                [
                    {
                        "column_name": "id",
                        "data_type": "int",
                        "is_nullable": "NO",
                        "column_default": None,
                        "ordinal_position": 1,
                        "comment": "identifier",
                        "extra": "auto_increment",
                        "is_primary_key": True,
                    }
                ],
                [],
                1.0,
            )
        raise AssertionError(sql)


class ExpandedMySQLFakeConnector:
    def __init__(self):
        self.config = SimpleNamespace(host="127.0.0.1", port=3306, database="app", schema_name="public")
        self.calls = []
        self.borrowed = 0

    def _response(self, sql):
        if sql == "SHOW DATABASES":
            return (
                [{"Database": "app"}, {"Database": "restricted"}, {"Database": "mysql"}],
                ["Database"],
                1.0,
            )
        if sql == "SELECT CURRENT_ROLE() AS current_role":
            return ([{"current_role": "`reporting`@`%`"}], ["current_role"], 1.0)
        if sql.startswith("SHOW GRANTS"):
            return (
                [
                    {
                        "Grants for current_user": "GRANT SELECT, CREATE ON *.* TO `user`@`%`",
                    },
                    {
                        "Grants for current_user": "GRANT INSERT ON `app`.* TO `user`@`%`",
                    },
                    {
                        "Grants for current_user": "REVOKE CREATE ON `restricted`.* FROM `user`@`%`",
                    },
                ],
                ["Grants for current_user"],
                1.0,
            )
        if sql.startswith("SHOW FULL TABLES"):
            return (
                [
                    {
                        "Tables_in_app": "order-items",
                        "Table_type": "BASE TABLE",
                    }
                ],
                ["Tables_in_app", "Table_type"],
                1.0,
            )
        if sql.startswith("SHOW TABLE STATUS"):
            return (
                [
                    {
                        "Name": "order-items",
                        "Engine": "InnoDB",
                        "Collation": "utf8mb4_0900_ai_ci",
                        "Comment": "orders",
                    }
                ],
                ["Name", "Engine", "Collation", "Comment"],
                1.0,
            )
        if sql.startswith("SHOW FULL COLUMNS"):
            return (
                [
                    {
                        "Field": "id",
                        "Type": "int",
                        "Collation": None,
                        "Null": "NO",
                        "Key": "PRI",
                        "Default": None,
                        "Extra": "",
                        "Privileges": "select,insert,update,references",
                        "Comment": "identifier",
                    }
                ],
                ["Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"],
                1.0,
            )
        raise AssertionError(sql)

    def execute_query(self, sql, database=None, *, params=None):
        self.calls.append((sql, params, False))
        return self._response(sql)

    @contextmanager
    def _metadata_connection(self):
        self.borrowed += 1
        connection = object()
        try:
            yield connection
        finally:
            pass

    def _execute_query_on_connection(self, connection, sql, database=None, *, params=None):
        self.calls.append((sql, params, True))
        return self._response(sql)


class ExpandedPostgreSQLFakeConnector(ExpandedMySQLFakeConnector):
    def _response(self, sql):
        if "information_schema.schemata" in sql:
            return (
                [{"schema_name": "public"}, {"schema_name": "pg_catalog"}],
                ["schema_name"],
                1.0,
            )
        if "information_schema.tables" in sql:
            return (
                [
                    {
                        "table_name": "users",
                        "table_type": "BASE TABLE",
                        "table_comment": "people",
                        "table_engine": "",
                        "table_collation": "",
                    }
                ],
                ["table_name", "table_type", "table_comment", "table_engine", "table_collation"],
                1.0,
            )
        if "information_schema.columns" in sql:
            return (
                [
                    {
                        "column_name": "id",
                        "data_type": "integer",
                        "udt_schema": "pg_catalog",
                        "native_type": "int4",
                        "domain_schema": None,
                        "domain_name": None,
                        "is_nullable": "NO",
                        "column_default": None,
                        "ordinal_position": 1,
                        "comment": "identifier",
                        "extra": "",
                        "character_maximum_length": None,
                        "numeric_precision": 32,
                        "numeric_scale": 0,
                        "datetime_precision": None,
                        "is_primary_key": True,
                    }
                ],
                [
                    "column_name",
                    "data_type",
                    "udt_schema",
                    "native_type",
                    "domain_schema",
                    "domain_name",
                    "is_nullable",
                    "column_default",
                    "ordinal_position",
                    "comment",
                    "extra",
                    "character_maximum_length",
                    "numeric_precision",
                    "numeric_scale",
                    "datetime_precision",
                    "is_primary_key",
                ],
                1.0,
            )
        raise AssertionError(sql)


class DorisFakeConnector:
    def __init__(
        self,
        *,
        table_comment="people",
        view_comment="view people",
        omit_view_status=False,
        status_error=None,
        create_table_ddl=None,
    ):
        self.config = SimpleNamespace(host="127.0.0.1", port=9030, database="app", schema_name="")
        self.calls = []
        self.table_comment = table_comment
        self.view_comment = view_comment
        self.omit_view_status = omit_view_status
        self.status_error = status_error
        self.create_table_ddl = create_table_ddl

    def execute_query(self, sql, database=None, *, params=None):
        self.calls.append((sql, params))
        if sql == "SHOW CATALOGS":
            return (
                [
                    {"CatalogId": "1", "CatalogName": "lake", "Type": "hms"},
                    {"CatalogId": "2", "CatalogName": "ice", "Type": "iceberg"},
                    {"CatalogId": "0", "CatalogName": "internal", "Type": "internal"},
                ],
                [],
                1.0,
            )
        if sql == "SHOW DATABASES FROM `lake`":
            return ([{"Database": "dwd"}, {"Database": "ads.eu"}], [], 1.0)
        if sql == "SHOW TABLES FROM `lake`.`dwd`":
            return ([{"Tables_in_dwd": "customer_profile"}, {"Tables_in_dwd": "customerXprofile"}], [], 1.0)
        if sql == "SHOW TABLES FROM `lake`.`ads.eu`":
            return ([{"Tables_in_ads.eu": "customer_profile"}], [], 1.0)
        if sql == "SHOW TABLES FROM `lake`.`unavailable`":
            raise TimeoutError("fixture timeout")
        if sql == "SHOW DATABASES FROM `internal`":
            return ([{"Database": "sales.eu"}, {"Database": "app"}], [], 1.0)
        if sql.startswith("SHOW FULL TABLES"):
            return (
                [
                    {
                        "Tables_in_app": "orders",
                        "Table_type": "BASE TABLE",
                        "Storage_format": "V2",
                        "Inverted_index_storage_format": "V2",
                    },
                    {
                        "Tables_in_app": "orders_view",
                        "Table_type": "VIEW",
                        "Storage_format": None,
                        "Inverted_index_storage_format": None,
                    },
                ],
                [],
                1.0,
            )
        if sql.startswith("SHOW CREATE TABLE"):
            ddl = self.create_table_ddl or (
                "CREATE TABLE orders (id BIGINT COMMENT 'column') "
                "PROPERTIES ('note'='COMMENT fake') COMMENT 'people'"
            )
            return ([{"Table": "orders", "Create Table": ddl}], [], 1.0)
        if sql.startswith("SHOW CREATE VIEW"):
            return (
                [{"View": "orders_view", "Create View": "CREATE VIEW orders_view COMMENT 'view people' AS SELECT 1"}],
                [],
                1.0,
            )
        if sql.startswith("SHOW TABLE STATUS"):
            if self.status_error is not None:
                raise self.status_error
            rows = [{"Name": "orders", "Comment": self.table_comment}]
            if not self.omit_view_status:
                rows.append({"Name": "orders_view", "Comment": self.view_comment})
            return (rows, [], 1.0)
        if sql.startswith("SHOW FULL COLUMNS"):
            return (
                [
                    {
                        "Field": "id",
                        "Type": "BIGINT(20)",
                        "Null": "NO",
                        "Key": "YES",
                        "Default": None,
                        "Extra": "",
                        "Comment": "identifier",
                    },
                    {
                        "Field": "amount",
                        "Type": "DECIMALV3(18, 2)",
                        "Null": "YES",
                        "Key": "",
                        "Default": "1.25",
                        "Extra": "SUM",
                        "Comment": "金额",
                    },
                ],
                [],
                1.0,
            )
        if sql == "SHOW GRANTS":
            return (
                [
                    {
                        "GlobalPrivs": None,
                        "CatalogPrivs": "internal: Usage_priv",
                        "DatabasePrivs": "internal.app: Load_priv; internal.sales.eu: Select_priv, Load_priv",
                        "TablePrivs": "internal.app.orders: Select_priv",
                        "ColPrivs": None,
                    }
                ],
                [],
                1.0,
            )
        raise AssertionError(sql)


def test_mysql_metadata_uses_predefined_sql_and_existing_connector():
    connector = ExpandedMySQLFakeConnector()
    provider = SqlMetadataProvider(connector, "mysql", "catalog")

    assert provider.source == MetadataSource.JDBC
    assert [item.name for item in provider.list_schemas("catalog")] == ["app", "mysql", "restricted"]
    assert [item.name for item in provider.list_schemas("catalog", False)] == ["app", "restricted"]
    assert [item.name for item in provider.list_tables("catalog", "app")] == ["order-items"]
    table = provider.load_table("catalog", "app", "order-items")

    assert table.comment == "orders"
    assert table.columns[0].name == "id"
    assert table.columns[0].is_primary_key is True
    assert table.columns[0].properties["nativeType"] == "int"
    assert any(sql == "SHOW DATABASES" for sql, _, _ in connector.calls)
    assert all(params is None for _, params, _ in connector.calls)


@pytest.mark.parametrize("engine", ["postgresql", "postgresql-database"])
def test_postgresql_metadata_uses_the_same_typed_result(engine):
    connector = ExpandedPostgreSQLFakeConnector()
    provider = SqlMetadataProvider(connector, engine, "catalog", default_schema="other\nschema")

    assert provider.engine == "postgresql"
    assert provider.default_schema is None
    assert [item.name for item in provider.list_schemas("catalog")] == ["pg_catalog", "public"]
    assert [item.name for item in provider.list_schemas("catalog", False)] == ["public"]
    table = provider.load_table("catalog", "public", "users")

    assert table.columns[0].name == "id"
    assert table.columns[0].comment == "identifier"


def test_doris_native_metadata_through_resolver_preserves_logical_catalog():
    connector = DorisFakeConnector()
    provider = SqlMetadataProvider(connector, "doris-instance", "catalog", "app")
    config = ResolverConfig(FallbackStrategy.DIRECT_ONLY, DirectMetadataConfig("doris", "localhost", catalog="catalog"))
    resolver = MetadataResolver(config, None, provider)

    assert [catalog.name for catalog in resolver.list_catalogs().data] == ["catalog"]
    assert connector.calls == []
    assert resolver.list_doris_catalogs().data == [
        DorisCatalogMetadata("ice", "iceberg"),
        DorisCatalogMetadata("internal", "internal"),
        DorisCatalogMetadata("lake", "hms"),
    ]
    assert [schema.name for schema in resolver.list_doris_databases("lake").data] == ["ads.eu", "dwd"]
    assert [table.name for table in resolver.list_doris_tables("lake", "dwd").data] == [
        "customerXprofile", "customer_profile"
    ]

    result = resolver.find_doris_tables("lake", "customer_profile")
    assert result.source == MetadataSource.JDBC and not result.fallback
    assert [table.qualified_name for table in result.data.matches] == [
        "`lake`.`ads.eu`.`customer_profile`", "`lake`.`dwd`.`customer_profile`"
    ]
    assert not result.data.truncated
    capped = resolver.find_doris_tables("lake", "customer_profile", max_results=1).data
    assert capped.matches == result.data.matches[:1] and capped.truncated

    connector.calls.clear()
    scoped = resolver.find_doris_tables("lake", "customer_profile", database="dwd", max_results=1).data
    assert scoped.matches == result.data.matches[1:] and not scoped.truncated
    assert connector.calls == [("SHOW TABLES FROM `lake`.`dwd`", None)]
    assert resolver.find_doris_tables("lake", "missing", database="dwd").data.matches == ()
    with pytest.raises(MetadataProviderError) as exc_info:
        resolver.find_doris_tables("lake", "customer_profile", database="unavailable")
    assert exc_info.value.error_class == ErrorClass.TIMEOUT


def test_doris_metadata_uses_show_and_supports_instance_wide_down_drill():
    connector = DorisFakeConnector()
    provider = SqlMetadataProvider(connector, "doris", "catalog", "app")

    table = provider.load_table("catalog", "app", "orders")

    assert provider.engine == "doris"
    assert [schema.name for schema in provider.list_schemas("catalog")] == ["app", "sales.eu"]
    assert table.columns[0].name == "id"
    assert table.columns[0].data_type == "long"
    assert table.columns[0].is_primary_key is False
    assert table.columns[0].properties == {"dorisNativeType": "BIGINT(20)", "dorisColumnKey": "YES"}
    assert table.comment == "people"
    assert table.storage_format == "V2"
    assert table.properties == {
        "dorisNativeTableType": "BASE TABLE",
        "dorisInvertedIndexStorageFormat": "V2",
    }
    assert all("information_schema" not in sql.lower() for sql, _ in connector.calls)
    assert any(sql == "SHOW DATABASES FROM `internal`" for sql, _ in connector.calls)
    assert [table.name for table in provider.list_tables("catalog", "sales.eu")] == ["orders", "orders_view"]


@pytest.mark.parametrize("engine", ["doris", "doris-instance"])
def test_doris_instance_normalizes_types_enriches_tables_and_maps_database_privileges(engine):
    connector = DorisFakeConnector()
    provider = SqlMetadataProvider(connector, engine, "catalog", "app")

    assert provider.engine == "doris"
    assert provider.default_schema == "app"
    assert [schema.name for schema in provider.list_schemas("catalog")] == ["app", "sales.eu"]
    tables = provider.list_tables("catalog", "app")
    assert [table.comment for table in tables] == ["people", "view people"]
    assert tables[0].table_type == "TABLE"
    assert tables[0].storage_format == "V2"
    assert tables[0].properties == {
        "dorisNativeTableType": "BASE TABLE",
        "dorisInvertedIndexStorageFormat": "V2",
    }

    connector.calls.clear()
    table = provider.load_table("catalog", "app", "orders")
    assert [column.data_type for column in table.columns] == ["long", "decimal(18,2)"]
    assert table.columns[0].properties == {"dorisNativeType": "BIGINT(20)", "dorisColumnKey": "YES"}
    assert table.columns[1].properties == {
        "dorisNativeType": "DECIMALV3(18, 2)",
        "extra": "SUM",
    }
    assert all(column.is_primary_key is False for column in table.columns)
    assert sum(sql.startswith("SHOW FULL TABLES") for sql, _ in connector.calls) == 1
    assert sum(sql.startswith("SHOW FULL COLUMNS") for sql, _ in connector.calls) == 1
    assert sum(sql.startswith("SHOW TABLE STATUS") for sql, _ in connector.calls) == 1
    assert not any(sql.startswith("SHOW CREATE") for sql, _ in connector.calls)

    privileges = provider.list_database_privileges("catalog")
    app = next(value for value in privileges if value.name == "app")
    sales = next(value for value in privileges if value.name == "sales.eu")
    assert (app.can_select, app.can_insert, app.can_update, app.can_delete) == (False, True, False, True)
    assert (sales.can_select, sales.can_insert, sales.can_update, sales.can_delete) == (True, True, True, True)
    assert app.can_create_table is None
    assert app.can_create_distributed_table is None
    assert app.to_dict()["canCreateDistributedTable"] is None


def test_doris_identifier_and_type_helpers_cover_special_names_and_complex_types():
    assert _doris_quote("销售.明细 `2026`", "database") == "`销售.明细 ``2026```"
    for value in (None, "", "bad\0name", "bad\nname", "bad\x7fname"):
        with pytest.raises(MetadataProviderError) as captured:
            _doris_quote(value, "database")
        assert captured.value.error_class == ErrorClass.INVALID_REQUEST
    assert _normalize_doris_type("TINYINT(1)") == "boolean"
    assert _normalize_doris_type("INT(11)") == "integer"
    assert _normalize_doris_type("DATETIME") == "timestamp(0)"
    assert _normalize_doris_type("DATETIMEV2(0)") == "timestamp(0)"
    assert _normalize_doris_type("DATETIMEV2(6)") == "timestamp(6)"
    assert _normalize_doris_type("ARRAY<INT>") == "ARRAY<INT>"


def test_doris_grant_parser_fails_closed_for_missing_columns_and_malformed_scope():
    for row in (
        {"globalprivs": None, "catalogprivs": None},
        {"globalprivs": None, "catalogprivs": "internal Select_priv", "databaseprivs": None},
        {"globalprivs": "Select_priv,", "catalogprivs": None, "databaseprivs": None},
    ):
        with pytest.raises(MetadataProviderError) as captured:
            _database_privileges("catalog", ["app"], row)
        assert captured.value.error_class == ErrorClass.MAPPING


@pytest.mark.parametrize("comment", ["Daily events", "it's a \\ (comment)", ""])
def test_doris_table_comment_is_read_verbatim_from_table_status(comment):
    provider = SqlMetadataProvider(
        DorisFakeConnector(table_comment=comment),
        "doris",
        "catalog",
        "app",
    )
    table = provider.load_table("catalog", "app", "orders")
    assert table.comment == comment


def test_doris_view_missing_from_table_status_is_listed_with_empty_comment():
    provider = SqlMetadataProvider(
        DorisFakeConnector(omit_view_status=True),
        "doris-instance",
        "catalog",
        "app",
    )
    tables = provider.list_tables("catalog", "app")
    assert next(table for table in tables if table.name == "orders_view").comment == ""


@pytest.mark.parametrize(
    ("errno", "sqlstate", "error_class"),
    [
        pytest.param(1045, "28000", ErrorClass.AUTHENTICATION, id="authentication"),
        pytest.param(1105, "HY000", ErrorClass.UNKNOWN, id="unknown"),
    ],
)
def test_doris_table_status_error_is_classified(errno, sqlstate, error_class):
    provider = SqlMetadataProvider(
        DorisFakeConnector(status_error=DatabaseError(msg="boom", errno=errno, sqlstate=sqlstate)),
        "doris",
        "catalog",
        "app",
    )
    with pytest.raises(MetadataProviderError) as captured:
        provider.list_tables("catalog", "app")
    assert captured.value.error_class == error_class


def test_doris_table_status_permission_error_falls_back_to_show_create():
    provider = SqlMetadataProvider(
        DorisFakeConnector(
            status_error=DatabaseError(
                msg="Permission denied: AuthorizationException: does not have privilege",
                errno=1105,
                sqlstate="HY000",
            )
        ),
        "doris",
        "catalog",
        "app",
    )
    comments = {table.name: table.comment for table in provider.list_tables("catalog", "app")}
    assert comments == {"orders": "people", "orders_view": "view people"}
    assert any(sql.startswith("SHOW CREATE TABLE") for sql, _ in provider.connector.calls)
    assert any(sql.startswith("SHOW CREATE VIEW") for sql, _ in provider.connector.calls)


def test_doris_show_create_fallback_handles_auto_partition_comment():
    ddl = (
        "CREATE TABLE orders (dt DATE NOT NULL, id BIGINT NOT NULL) ENGINE=OLAP "
        "DUPLICATE KEY(dt, id) COMMENT 'Daily events'\n"
        "AUTO PARTITION BY RANGE (date_trunc(dt, 'day'))\n(\n)\n"
        "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"
    )
    provider = SqlMetadataProvider(
        DorisFakeConnector(
            status_error=DatabaseError(
                msg="Permission denied: AuthorizationException: does not have privilege",
                errno=1105,
                sqlstate="HY000",
            ),
            create_table_ddl=ddl,
        ),
        "doris",
        "catalog",
        "app",
    )
    table = provider.load_table("catalog", "app", "orders")
    assert table.comment == "Daily events"


def test_clickhouse_adapter_reuses_existing_typed_metadata_client():
    config = SimpleNamespace(
        host="clickhouse",
        port=8123,
        database="default",
        _normalized_protocol="http",
    )
    detail = SimpleNamespace(
        name="id",
        column_type="UInt64",
        nullable=False,
        comment="identifier",
        default_value="",
    )
    client = SimpleNamespace(
        config=config,
        list_databases=lambda *, include_system_databases=True: ["analytics"],
        list_tables=lambda schema: ["events"],
        list_table_comments=lambda schema: {"events": "event stream"},
        list_table_key_info=lambda schema, table: (["id"], ["id"]),
        _list_column_details=lambda schema, table: [detail],
        _list_database_privileges=lambda: [
            {
                "name": "analytics",
                "can_select": True,
                "can_insert": False,
                "can_update": False,
                "can_delete": False,
                "can_create_table": True,
                "can_create_distributed_table": None,
            }
        ],
        close=lambda: None,
    )
    provider = ClickHouseMetadataProvider(client, "catalog")

    assert [schema.name for schema in provider.list_schemas("catalog")] == ["analytics"]
    table = provider.load_table("catalog", "analytics", "events")
    assert table.comment == "event stream"
    assert table.columns[0].data_type == "UInt64"
    assert table.columns[0].is_primary_key is True
    assert provider.list_database_privileges("catalog") == [
        DatabasePrivilegeMetadata("catalog", "analytics", True, False, False, False, True, None)
    ]


def test_mysql_metadata_allows_a_database_outside_the_default_connection_database():
    provider = SqlMetadataProvider(ExpandedMySQLFakeConnector(), "mysql", "catalog")

    assert [table.name for table in provider.list_tables("catalog", "other_database")] == ["order-items"]


def test_doris_default_schema_is_still_validated():
    with pytest.raises(MetadataProviderError, match="invalid control character in Doris schema") as error:
        SqlMetadataProvider(DorisFakeConnector(), "doris", "catalog", default_schema="bad\nschema")

    assert error.value.error_class == ErrorClass.INVALID_REQUEST


def test_mysql_show_metadata_normalizes_types_and_active_roles():
    assert _mysql_active_roles("`reporting`@`%`,`writer`@`localhost`") == [
        ("reporting", "%"),
        ("writer", "localhost"),
    ]
    assert _mysql_active_roles("NONE") == []
    assert _mysql_type_metadata("DECIMAL(10,2)") == ("decimal", 10, 2, None, None)
    assert _mysql_type_metadata("DATETIME(6)") == ("datetime", None, None, 6, None)
    assert _mysql_type_metadata("VARCHAR(64)") == ("varchar", None, None, None, 64)


@pytest.mark.parametrize("engine", ["mysql", "mysql-instance"])
def test_mysql_instance_metadata_uses_special_names_and_one_connection_for_privileges(engine):
    connector = ExpandedMySQLFakeConnector()
    provider = SqlMetadataProvider(connector, engine, "catalog", default_schema="other\nschema")

    assert provider.engine == "mysql"
    assert provider.default_schema is None
    assert [schema.name for schema in provider.list_schemas("catalog")] == ["app", "mysql", "restricted"]
    assert [schema.name for schema in provider.list_schemas("catalog", False)] == ["app", "restricted"]
    tables = provider.list_tables("catalog", "Sales 2026-01")
    assert tables[0].name == "order-items"
    assert tables[0].properties["engine"] == "InnoDB"
    loaded = provider.load_table("catalog", "Sales 2026-01", "order-items")
    assert loaded.columns[0].data_type == "integer"
    assert loaded.columns[0].is_primary_key is True
    assert any(sql.startswith("SHOW FULL TABLES") for sql, _, _ in connector.calls)
    assert all("information_schema" not in sql.lower() for sql, _, _ in connector.calls)

    borrowed_before_privileges = connector.borrowed
    privileges = provider.list_database_privileges("catalog")
    app = next(value for value in privileges if value.name == "app")
    restricted = next(value for value in privileges if value.name == "restricted")
    assert (app.can_select, app.can_insert, app.can_create_table) == (True, True, True)
    assert (restricted.can_select, restricted.can_create_table) == (True, False)
    assert connector.borrowed == borrowed_before_privileges + 1
    privilege_calls = [
        call
        for call in connector.calls
        if call[2]
        and (
            call[0] == "SHOW DATABASES"
            or call[0].startswith("SELECT CURRENT_ROLE")
            or call[0].startswith("SHOW GRANTS")
        )
    ]
    assert len(privilege_calls) == 3
    assert "SHOW GRANTS FOR CURRENT_USER USING 'reporting'@'%'" in privilege_calls[-1][0]


def test_mysql_grant_parser_handles_database_scope_and_partial_revoke_fail_closed():
    lines = [
        "GRANT SELECT, CREATE ON *.* TO `user`@`%`",
        "GRANT INSERT ON `app`.* TO `user`@`%`",
        "REVOKE CREATE ON `restricted`.* FROM `user`@`%`",
        "GRANT SELECT ON `app`.`orders` TO `user`@`%`",
        "GRANT `reporting`@`%` TO `user`@`%`",
    ]
    global_privileges, database_privileges, revoked = _parse_mysql_grants(lines)
    assert global_privileges == {"SELECT", "CREATE"}
    assert database_privileges == {"app": {"INSERT"}}
    assert revoked == {"restricted": {"CREATE"}}
    assert _parse_mysql_grants(list(reversed(lines))) == (global_privileges, database_privileges, revoked)

    global_privileges, database_privileges, revoked = _parse_mysql_grants(
        [
            "GRANT SELECT ON *.* TO `user`@`%`",
            "REVOKE SELECT ON `app`.* FROM `user`@`%`",
            "GRANT SELECT ON `app`.* TO `user`@`%`",
        ]
    )
    effective = (global_privileges - revoked.get("app", set())) | database_privileges.get("app", set())
    assert effective == {"SELECT"}

    with pytest.raises(MetadataProviderError) as captured:
        _parse_mysql_grants(["GRANT SELECT ON app_%.* TO `user`@`%`"])
    assert captured.value.error_class == ErrorClass.MAPPING


def test_metadata_names_allow_database_names_that_are_not_sql_identifier_tokens():
    assert _metadata_name("Sales 2026-01", "schema") == "Sales 2026-01"
    with pytest.raises(MetadataProviderError) as captured:
        _metadata_name("Sales\n2026", "schema")
    assert captured.value.error_class == ErrorClass.INVALID_REQUEST


@pytest.mark.parametrize("engine", ["mysql", "mysql-instance"])
def test_mysql_metadata_errors_preserve_authentication_and_permission_classes(engine):
    class AuthenticationError(RuntimeError):
        errno = 1045

    class PermissionError(RuntimeError):
        errno = 1142

    for cause, expected in (
        (AuthenticationError("Access denied for user"), ErrorClass.AUTHENTICATION),
        (PermissionError("SELECT command denied"), ErrorClass.PERMISSION),
        (RuntimeError("permission denied for schema"), ErrorClass.PERMISSION),
    ):
        connector = ExpandedMySQLFakeConnector()

        def fail_query(*args, **kwargs):
            raise cause

        connector.execute_query = fail_query
        provider = SqlMetadataProvider(connector, engine, "catalog")
        with pytest.raises(MetadataProviderError) as error:
            provider.list_schemas("catalog")
        assert error.value.error_class == expected


def test_gravitino_request_errors_fail_closed():
    client = SimpleNamespace(
        metalake="lake",
        _path=lambda *segments: "/".join(segments),
        _get=lambda path: (None, GravitinoRequestError("Request failed: HTTP 400: Bad Request", 400)),
    )
    provider = GravitinoMetadataProvider(client)

    with pytest.raises(MetadataProviderError) as captured:
        provider.list_catalogs()

    assert captured.value.error_class == ErrorClass.INVALID_REQUEST


def test_gravitino_list_catalogs_preserves_type_and_provider(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")
    monkeypatch.setattr(
        client,
        "_get",
        lambda path: (
            '{"catalogs":[{"name":"mysql","type":"RELATIONAL","provider":"jdbc-mysql"}]}',
            None,
        ),
    )

    values = GravitinoMetadataProvider(client).list_catalogs()

    assert len(values) == 1
    assert values[0].name == "mysql"
    assert values[0].catalog_type == "RELATIONAL"
    assert values[0].provider == "jdbc-mysql"


def test_gravitino_bound_catalog_does_not_load_unrelated_catalog_details(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")
    requests = []

    def get(path):
        requests.append(path)
        if path.endswith("/catalogs"):
            return '{"identifiers":[{"name":"target"},{"name":"unrelated"}]}', None
        if path.endswith("/catalogs/target"):
            return '{"catalog":{"name":"target","type":"RELATIONAL","provider":"jdbc-mysql"}}', None
        if path.endswith("/catalogs/unrelated"):
            raise AssertionError("unrelated catalog detail must not be loaded")
        raise AssertionError(path)

    monkeypatch.setattr(client, "_get", get)

    values = GravitinoMetadataProvider(client).list_bound_catalog("target")

    assert values == [CatalogMetadata("target", "RELATIONAL", "jdbc-mysql")]
    assert requests == [
        "/api/metalakes/lake/catalogs",
        "/api/metalakes/lake/catalogs/target",
    ]


@pytest.fixture
def catalog_names_server():
    list_path = "/api/metalakes/lake/catalogs"
    responses = {
        list_path: (200, '{"code":0,"identifiers":[{"name":"target"},{"name":"broken"}]}'),
        f"{list_path}/target": (200, '{"catalog":{"name":"target","type":"RELATIONAL","provider":"jdbc-mysql"}}'),
        f"{list_path}/broken": (503, ""),
    }
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler hook
            requests.append(self.path)
            status, body = responses.get(self.path, (404, ""))
            self.send_response(status)
            self.end_headers()
            self.wfile.write(body if isinstance(body, bytes) else body.encode())

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        try:
            yield GravitinoClient(f"http://127.0.0.1:{server.server_port}", "lake"), responses, requests
        finally:
            server.shutdown()
            worker.join()


def test_gravitino_catalog_names_load_details_on_demand(catalog_names_server):
    client, _, requests = catalog_names_server
    list_path = "/api/metalakes/lake/catalogs"
    assert client.list_catalog_names() == ["broken", "target"]
    assert requests == [list_path]

    assert client.load_catalog("target") == CatalogMetadata("target", "RELATIONAL", "jdbc-mysql")
    assert requests == [list_path, f"{list_path}/target"]
    with pytest.raises(MetadataProviderError) as captured:
        client.load_catalog("broken")
    assert captured.value.error_class == ErrorClass.UNAVAILABLE


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (401, "", ErrorClass.AUTHENTICATION),
        (403, "", ErrorClass.PERMISSION),
        (200, '{"identifiers":[{"name":""}]}', ErrorClass.MAPPING),
        (200, b"\xff", ErrorClass.MAPPING),
    ],
)
def test_gravitino_catalog_names_classify_errors(catalog_names_server, status, body, expected):
    client, responses, requests = catalog_names_server
    list_path = "/api/metalakes/lake/catalogs"
    responses[list_path] = (status, body)

    with pytest.raises(MetadataProviderError) as captured:
        client.list_catalog_names()
    assert captured.value.error_class == expected
    assert requests == [list_path]


@pytest.mark.parametrize("method, args", [("list_catalog_names", ()), ("load_catalog", ("target",))])
def test_gravitino_discovery_classifies_response_read_timeout(monkeypatch, method, args):
    @contextmanager
    def timed_out_response(*_args, **_kwargs):
        def read(_size):
            raise TimeoutError("timed out after receiving response headers")

        yield SimpleNamespace(read=read)

    monkeypatch.setattr("unified_query.connectors.gravitino_client.urlopen", timed_out_response)
    client = GravitinoClient("http://gravitino.invalid", "lake")

    with pytest.raises(MetadataProviderError) as captured:
        getattr(client, method)(*args)

    assert captured.value.error_class == ErrorClass.TIMEOUT


def test_gravitino_credentials_error_does_not_depend_on_reading_response_body(monkeypatch):
    class StalledBody:
        closed = False

        def read(self, _size):
            raise TimeoutError("timed out reading authentication error body")

        def close(self):
            self.closed = True

    body = StalledBody()

    def fail_request(request, **_kwargs):
        raise HTTPError(request.full_url, 401, "Unauthorized", {}, body)

    monkeypatch.setattr("unified_query.connectors.gravitino_client.urlopen", fail_request)
    client = GravitinoClient("http://gravitino.invalid", "lake")

    with pytest.raises(MetadataProviderError) as captured:
        client.list_catalog_names()

    assert captured.value.error_class == ErrorClass.AUTHENTICATION
    assert body.closed


def test_gravitino_identifiers_complete_catalog_identity(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")
    requests = []

    def get(path):
        requests.append(path)
        if path.endswith("/catalogs"):
            return '{"identifiers":[{"name":"mysql"}]}', None
        if path.endswith("/catalogs/mysql"):
            return '{"catalog":{"name":"mysql","type":"RELATIONAL","provider":"jdbc-mysql"}}', None
        raise AssertionError(path)

    monkeypatch.setattr(client, "_get", get)

    values = GravitinoMetadataProvider(client).list_catalogs()

    assert values == [CatalogMetadata("mysql", "RELATIONAL", "jdbc-mysql")]
    assert requests == [
        "/api/metalakes/lake/catalogs",
        "/api/metalakes/lake/catalogs/mysql",
    ]


def test_gravitino_load_table_preserves_table_comment(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")

    monkeypatch.setattr(
        client,
        "_get",
        lambda path: (
            '{"table":{"name":"events","comment":"event table",'
            '"properties":{"format":"lance","format-version":"1",'
            '"location":"s3://bucket/events","safe":"value",'
            '"s3-secret-access-key":"do-not-return"},'
            '"columns":[{"name":"id","type":"integer","nullable":false}]}}',
            None,
        ),
    )

    table = GravitinoMetadataProvider(client).load_table("catalog", "schema", "events")

    assert table.comment == "event table"
    assert table.columns[0].name == "id"
    assert table.storage_format == "lance"
    assert table.location == "s3://bucket/events"
    assert table.properties["format-version"] == "1"
    assert table.properties["safe"] == "value"
    assert "s3-secret-access-key" not in table.properties


def test_gravitino_load_table_accepts_external_column_type(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")

    monkeypatch.setattr(
        client,
        "_get",
        lambda path: (
            '{"table":{"name":"events","comment":"",'
            '"columns":[{"name":"value","type":{"type":"external",'
            '"catalogString":"LowCardinality(String)"},"nullable":true}]}}',
            None,
        ),
    )

    table = GravitinoMetadataProvider(client).load_table("catalog", "schema", "events")

    assert table.columns[0].data_type == "LowCardinality(String)"


def test_gravitino_provider_parses_shared_complex_types(monkeypatch):
    fixture = SHARED_GRAVITINO_MANIFEST["cases"]["complex"]
    assert SHARED_GRAVITINO_MANIFEST["limits"] == {
        "maxResponseBytes": MAX_GRAVITINO_RESPONSE_BYTES,
        "maxTypeNesting": MAX_GRAVITINO_TYPE_NESTING,
    }
    assert len(SHARED_GRAVITINO_MANIFEST["requiredCoverage"]) == 35
    assert set(SHARED_GRAVITINO_MANIFEST["requiredCoverage"]) == set(SHARED_GRAVITINO_MANIFEST["coverage"])
    assert all(SHARED_GRAVITINO_MANIFEST["coverage"].values())
    body = (SHARED_GRAVITINO_FIXTURES / fixture["response"]).read_text()
    expected = json.loads((SHARED_GRAVITINO_FIXTURES / fixture["expected"]).read_text())
    client = GravitinoClient("http://gravitino.invalid", "lake")
    monkeypatch.setattr(client, "_get", lambda _path: (body, None))
    provider = GravitinoMetadataProvider(client)

    loaded = provider.load_table("catalog", "schema", expected["table"])
    columns = provider.list_columns("catalog", "schema", expected["table"])

    assert [
        {"name": value.name, "dataType": value.data_type, "nullable": value.nullable} for value in loaded.columns
    ] == expected["columns"]
    assert columns == list(loaded.columns)
    assert [value.name for value in loaded.partition_keys] == expected["partitionKeys"]


def test_gravitino_provider_returns_specific_complex_type_error(monkeypatch):
    fixture = SHARED_GRAVITINO_MANIFEST["cases"]["invalidType"]
    body = (SHARED_GRAVITINO_FIXTURES / fixture["response"]).read_text()
    client = GravitinoClient("http://gravitino.invalid", "lake")
    monkeypatch.setattr(client, "_get", lambda _path: (body, None))

    with pytest.raises(MetadataProviderError) as captured:
        GravitinoMetadataProvider(client).load_table("catalog", "schema", "events")

    assert captured.value.error_class == ErrorClass.MAPPING
    assert fixture["errorContains"] in str(captured.value)
    assert "column entry 0 field 'type' has unsupported type 'future_type'" in str(captured.value)
    assert "must-not-appear" not in str(captured.value)
    assert isinstance(captured.value.__cause__, ValueError)


def test_gravitino_list_tables_preserves_sanitized_server_error(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")
    monkeypatch.setattr(
        client,
        "_get",
        lambda _path: (
            '{"code":1002,"type":"RuntimeException","message":"backend down password=secret","identifiers":[]}',
            None,
        ),
    )

    with pytest.raises(MetadataProviderError) as captured:
        GravitinoMetadataProvider(client).list_tables("catalog", "schema")

    assert captured.value.error_class == ErrorClass.MAPPING
    assert "RuntimeException: backend down" in str(captured.value)
    assert "Gravitino code 1002" in str(captured.value)
    assert "secret" not in str(captured.value)


def test_gravitino_client_uses_configured_http_timeout(monkeypatch):
    calls = {}

    class Response:
        status = 200

        def read(self, _maximum):
            return b'{"identifiers":[]}'

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    def fake_urlopen(_request, timeout):
        calls["timeout"] = timeout
        return Response()

    monkeypatch.setattr("unified_query.connectors.gravitino_client.urlopen", fake_urlopen)
    client = GravitinoClient("http://gravitino.invalid", "lake", http_timeout_seconds=23)

    body, error = client._get("/api/metalakes/lake/catalogs")

    assert error is None
    assert body == '{"identifiers":[]}'
    assert calls["timeout"] == 23


def test_gravitino_fetch_all_metadata_exposes_explicit_strict_and_lenient_modes(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")

    def get(path):
        if path.endswith("/catalogs"):
            return '{"identifiers":[{"name":"catalog"}]}', None
        if path.endswith("/schemas"):
            return None, GravitinoRequestError("Request failed: HTTP 503", 503)
        raise AssertionError(path)

    monkeypatch.setattr(client, "_get", get)

    lenient = client.fetch_all_metadata_lenient()
    assert '"error"' in lenient
    assert client.fetch_all_metadata() == lenient
    with pytest.raises(RuntimeError, match="HTTP 503"):
        client.fetch_all_metadata_strict()


def test_gravitino_load_table_rejects_response_name_mismatch(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")
    monkeypatch.setattr(
        client,
        "_get",
        lambda path: (
            '{"table":{"name":"other","comment":"event table",'
            '"columns":[{"name":"id","type":"integer","nullable":false}]}}',
            None,
        ),
    )

    with pytest.raises(MetadataProviderError) as captured:
        GravitinoMetadataProvider(client).load_table("catalog", "schema", "events")
    assert captured.value.error_class == ErrorClass.MAPPING


def test_gravitino_typed_provider_rejects_malformed_metadata(monkeypatch):
    client = GravitinoClient("http://gravitino.invalid", "lake")

    def get(path):
        if path.endswith("/schemas"):
            return '{"identifiers":[{}]}', None
        if path.endswith("/tables/items"):
            return '{"table":{"columns":[{"name":"id"}]}}', None
        raise AssertionError(path)

    monkeypatch.setattr(client, "_get", get)
    provider = GravitinoMetadataProvider(client)

    with pytest.raises(MetadataProviderError) as schemas_error:
        provider.list_schemas("catalog")
    assert schemas_error.value.error_class == ErrorClass.MAPPING

    with pytest.raises(MetadataProviderError) as columns_error:
        provider.load_table("catalog", "schema", "items")
    assert columns_error.value.error_class == ErrorClass.MAPPING


def test_gravitino_http_errors_do_not_expose_response_body(monkeypatch):
    class Response:
        status = 500

        def read(self, _maximum):
            return b'{"password":"secret","token":"query-secret"}'

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    monkeypatch.setattr("unified_query.connectors.gravitino_client.urlopen", lambda *_args, **_kwargs: Response())
    client = GravitinoClient("http://gravitino.invalid", "lake")

    _, error = client._get("/api/metalakes/lake/catalogs")

    assert error is not None
    assert "secret" not in str(error)
    assert "query-secret" not in str(error)


def test_gravitino_system_schema_filter_loads_catalog_only_for_explicit_false():
    requests = []

    def get(path):
        requests.append(path)
        if path.endswith("catalogs/catalog"):
            return (
                '{"catalog":{"name":"catalog","type":"RELATIONAL","provider":"jdbc-clickhouse"}}',
                None,
            )
        return (
            '{"identifiers":[{"name":"default"},{"name":"system"},{"name":"_temporary_and_external_tables"}]}',
            None,
        )

    client = SimpleNamespace(
        metalake="lake",
        _path=lambda *segments: "/".join(segments),
        _get=get,
        _parse_schemas=lambda body: (["default", "system", "_temporary_and_external_tables"], None),
        _parse_schemas_strict=lambda body: (["default", "system", "_temporary_and_external_tables"], None),
    )
    provider = GravitinoMetadataProvider(client)

    assert [value.name for value in provider.list_schemas("catalog")] == [
        "_temporary_and_external_tables",
        "default",
        "system",
    ]
    assert requests == ["api/metalakes/lake/catalogs/catalog/schemas"]

    assert [value.name for value in provider.list_schemas("catalog", include_system_schemas=False)] == ["default"]
    assert requests[1:] == [
        "api/metalakes/lake/catalogs/catalog",
        "api/metalakes/lake/catalogs/catalog/schemas",
    ]


@pytest.mark.parametrize("catalog_provider", ["lakehouse-generic", "lakehouse-iceberg"])
def test_gravitino_lakehouse_providers_pass_through_namespaces_and_privileges(catalog_provider):
    requests = []

    def get(path):
        requests.append(path)
        if path.endswith("/catalogs/catalog"):
            return (
                f'{{"catalog":{{"name":"catalog","type":"RELATIONAL","provider":"{catalog_provider}"}}}}',
                None,
            )
        return '{"identifiers":[{"name":"sales"},{"name":"analytics"}]}', None

    client = SimpleNamespace(
        metalake="lake",
        _path=lambda *segments: "/".join(segments),
        _get=get,
        _parse_schemas=lambda body: (["sales", "analytics"], None),
        _parse_schemas_strict=lambda body: (["sales", "analytics"], None),
    )
    provider = GravitinoMetadataProvider(client)

    assert [value.name for value in provider.list_schemas("catalog", include_system_schemas=False)] == [
        "analytics",
        "sales",
    ]
    privileges = provider.list_database_privileges("catalog")
    assert [value.name for value in privileges] == ["analytics", "sales"]
    assert all(value.can_select is None and value.can_insert is None for value in privileges)
    assert requests == [
        "api/metalakes/lake/catalogs/catalog",
        "api/metalakes/lake/catalogs/catalog/schemas",
        "api/metalakes/lake/catalogs/catalog",
        "api/metalakes/lake/catalogs/catalog/schemas",
    ]


def test_gravitino_system_schema_filter_rejects_non_relational_catalog():
    client = SimpleNamespace(
        metalake="lake",
        _path=lambda *segments: "/".join(segments),
        _get=lambda path: (
            '{"catalog":{"name":"catalog","type":"FILESET","provider":"hive"}}',
            None,
        ),
    )
    provider = GravitinoMetadataProvider(client)

    with pytest.raises(MetadataProviderError) as captured:
        provider.list_schemas("catalog", include_system_schemas=False)

    assert captured.value.error_class == ErrorClass.MAPPING


@pytest.mark.parametrize(
    "body",
    [
        """
        {
          "properties": {
            "jdbc-url": "jdbc:mysql://database:3306/app",
            "warehouse": "s3://bucket/warehouse",
            "public-key-format": "PEM",
            "jdbc-user": "database-user",
            "jdbc-password": "plain-text-password",
            "jdbc-pwd": "short-password",
            "s3-access-key-id": "access-key",
            "s3-secret-access-key": "secret-key",
            "oauthToken": "bearer-token",
            "client_credential": "credential",
            "userinfo-url": "https://user:password@service.example/path",
            "query-url": "jdbc:mysql://database:3306/app?ssl=true&password=secret",
            "fragment-url": "https://service.example/callback#access_token=fragment-token"
          }
        }
        """,
        """
        {
          "catalog": {
            "properties": {
              "jdbc-url": "jdbc:mysql://database:3306/app",
              "warehouse": "s3://bucket/warehouse",
              "public-key-format": "PEM",
              "jdbc-user": "database-user",
              "jdbc-password": "plain-text-password",
              "jdbc-pwd": "short-password",
              "s3-access-key-id": "access-key",
              "s3-secret-access-key": "secret-key",
              "oauthToken": "bearer-token",
              "client_credential": "credential",
              "userinfo-url": "https://user:password@service.example/path",
              "query-url": "jdbc:mysql://database:3306/app?ssl=true&password=secret",
              "fragment-url": "https://service.example/callback#access_token=fragment-token"
            }
          }
        }
        """,
    ],
)
def test_gravitino_catalog_properties_exclude_credentials_and_preserve_safe_metadata(body):
    client = SimpleNamespace(
        metalake="lake",
        _path=lambda *segments: "/".join(segments),
        _get=lambda path: (body, None),
    )
    provider = GravitinoMetadataProvider(client)

    assert provider.get_catalog_properties("catalog") == {
        "jdbc-url": "jdbc:mysql://database:3306/app",
        "warehouse": "s3://bucket/warehouse",
        "public-key-format": "PEM",
    }


def test_gravitino_url_configuration_errors_fail_closed():
    client = SimpleNamespace(
        metalake="lake",
        _path=lambda *segments: "/".join(segments),
        _get=lambda path: (None, "Invalid URL 'localhost:8090': No scheme supplied"),
    )
    provider = GravitinoMetadataProvider(client)

    with pytest.raises(MetadataProviderError) as captured:
        provider.list_catalogs()

    assert captured.value.error_class == ErrorClass.INVALID_CONFIG


def test_gravitino_error_body_cannot_override_http_status():
    client = SimpleNamespace(
        metalake="lake",
        _path=lambda *segments: "/".join(segments),
        _get=lambda path: (
            None,
            GravitinoRequestError("HTTP 500: catalog s401 is unavailable", 500),
        ),
    )
    provider = GravitinoMetadataProvider(client)

    with pytest.raises(MetadataProviderError) as captured:
        provider.list_catalogs()

    assert captured.value.error_class == ErrorClass.UNAVAILABLE


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (GravitinoRequestError("connection refused", error_kind="NETWORK"), ErrorClass.NETWORK),
        (GravitinoRequestError("certificate verification failed", error_kind="UNKNOWN"), ErrorClass.UNKNOWN),
        (GravitinoRequestError("unclassified transport failure"), ErrorClass.UNKNOWN),
    ],
)
def test_gravitino_transport_errors_use_fail_closed_structured_classification(error, expected):
    client = SimpleNamespace(
        metalake="lake",
        _path=lambda *segments: "/".join(segments),
        _get=lambda path: (None, error),
    )
    provider = GravitinoMetadataProvider(client)

    with pytest.raises(MetadataProviderError) as captured:
        provider.list_catalogs()
    assert captured.value.error_class == expected


@pytest.mark.parametrize(
    ("reason", "expected_kind"),
    [
        (TimeoutError("timed out"), "TIMEOUT"),
        (ConnectionRefusedError("refused"), "NETWORK"),
        (socket.gaierror(-2, "name not known"), "NETWORK"),
        (ssl.SSLCertVerificationError(1, "certificate verify failed"), "INVALID_CONFIG"),
        (OSError("unclassified transport failure"), "UNKNOWN"),
    ],
)
def test_gravitino_client_emits_structured_transport_errors(monkeypatch, reason, expected_kind):
    def fail_request(*_args, **_kwargs):
        raise URLError(reason)

    monkeypatch.setattr("unified_query.connectors.gravitino_client.urlopen", fail_request)
    client = GravitinoClient("http://gravitino.invalid", "lake")

    body, error = client._get("/api/metalakes/lake/catalogs")

    assert body is None
    assert isinstance(error, GravitinoRequestError)
    assert error.error_kind == expected_kind
