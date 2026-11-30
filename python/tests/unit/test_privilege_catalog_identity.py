"""Current-identity privilege catalog behavior."""

import json

from unified_query_api.connectors.catalog_privilege_client import (
    CatalogPrivilegeClient,
    CatalogTableInfo,
)
from unified_query_api.service import PrivilegeCatalogService


class RecordingPrivilegeClient:
    def __init__(self, tables=None, error=None):
        self.tables = (
            tables
            if tables is not None
            else [
                CatalogTableInfo("analytics", "events"),
                CatalogTableInfo("other", "ignored"),
            ]
        )
        self.error = error
        self.calls = []

    def fetch_table_privileges(self):
        self.calls.append("fetch")
        return self.tables, self.error


class FakeMetadataClient:
    def list_table_comments(self, database):
        return {"events": "Event table"}

    def fetch_column_details(self, schema, table):
        return json.dumps(
            {"schema": schema, "table": table, "columns": [{"name": "id"}]},
            separators=(",", ":"),
        )


def test_privilege_client_fetches_current_identity_without_query_parameters(monkeypatch):
    client = CatalogPrivilegeClient("http://127.0.0.1:1/privileges")
    paths = []

    def record(path):
        paths.append(path)
        return '{"code":200,"data":{"tables":[]}}', None

    monkeypatch.setattr(client, "_get", record)
    tables, error = client.fetch_table_privileges()

    assert tables == []
    assert error is None
    assert paths == [""]


def test_privilege_client_parses_current_identity_tables(monkeypatch):
    client = CatalogPrivilegeClient("http://127.0.0.1:1/privileges")
    monkeypatch.setattr(
        client,
        "_get",
        lambda path: (
            '{"code":200,"data":{"tables":[{"db_name":"analytics","table_name_en":"events"}]}}',
            None,
        ),
    )

    tables, error = client.fetch_table_privileges()

    assert error is None
    assert tables == [CatalogTableInfo("analytics", "events")]


def test_privilege_client_uses_neutral_empty_data_error(monkeypatch):
    client = CatalogPrivilegeClient("http://127.0.0.1:1/privileges")
    monkeypatch.setattr(client, "_get", lambda _path: ('{"code":200,"data":null}', None))

    _, error = client.fetch_table_privileges()

    assert error == "Empty data in response"
    assert "None" not in error


def test_service_fetches_current_identity_and_reuses_single_cache_entry():
    privilege_client = RecordingPrivilegeClient()
    service = PrivilegeCatalogService(privilege_client, FakeMetadataClient())

    first = json.loads(service.privilege_fetch_schemas())
    second = json.loads(service.privilege_fetch_schemas())

    assert first == second == {"schemas": ["analytics", "other"]}
    assert privilege_client.calls == ["fetch"]


def test_service_preserves_filtering_and_column_response_shape():
    service = PrivilegeCatalogService(RecordingPrivilegeClient(), FakeMetadataClient())

    tables = json.loads(service.privilege_fetch_tables("analytics"))
    assert tables["tables"] == [
        {"table_name": "Event table", "table_name_en": "events"},
    ]
    columns = service.privilege_fetch_columns("analytics", "events")
    assert json.loads(columns) == {
        "schema": "analytics",
        "table": "events",
        "columns": [{"name": "id"}],
    }


def test_service_keeps_authorization_and_uses_neutral_denial():
    privilege_client = RecordingPrivilegeClient(tables=[])
    service = PrivilegeCatalogService(privilege_client, FakeMetadataClient())

    response = json.loads(service.privilege_fetch_columns("analytics", "events"))

    assert privilege_client.calls == ["fetch"]
    assert response["error"] == "Permission denied: no access to analytics.events"


def test_clear_cache_forces_the_current_identity_to_reload():
    privilege_client = RecordingPrivilegeClient()
    service = PrivilegeCatalogService(privilege_client, FakeMetadataClient())

    service.privilege_fetch_schemas()
    service.clear_cache()
    service.privilege_fetch_schemas()
    assert privilege_client.calls == ["fetch", "fetch"]
