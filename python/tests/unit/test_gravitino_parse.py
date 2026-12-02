"""
GravitinoClient parsing unit tests.

Pure logic tests for _parse_bool, _parse_columns, and ColumnInfo, without external services.
"""

import json
import logging

import pytest

from unified_query.connectors._url import safe_uri_for_logging
from unified_query.connectors.catalog_privilege_client import CatalogPrivilegeClient
from unified_query.connectors.gravitino_client import (
    MAX_GRAVITINO_RESPONSE_BYTES,
    MAX_GRAVITINO_TYPE_NESTING,
    ColumnInfo,
    GravitinoClient,
    GravitinoRequestError,
)


def test_gravitino_initialization_log_redacts_uri_secrets(caplog):
    with caplog.at_level(
        logging.INFO,
        logger="unified_query.connectors.gravitino_client",
    ):
        GravitinoClient(
            "http://admin:s3cr3t@gravitino:8090/prefix?token=query-secret#fragment-secret",
            "lake",
        )

    message = caplog.records[-1].getMessage()
    assert message == "GravitinoClient initialized: http://gravitino:8090/prefix"
    for secret in ("admin", "s3cr3t", "query-secret", "fragment-secret"):
        assert secret not in message


def test_catalog_privilege_initialization_log_redacts_uri_secrets(caplog):
    with caplog.at_level(
        logging.INFO,
        logger="unified_query.connectors.catalog_privilege_client",
    ):
        CatalogPrivilegeClient("http://admin:s3cr3t@privileges:18080/api?token=query-secret#fragment-secret")

    message = caplog.records[-1].getMessage()
    assert message == "CatalogPrivilegeClient initialized: http://privileges:18080/api"
    for secret in ("admin", "s3cr3t", "query-secret", "fragment-secret"):
        assert secret not in message


def test_safe_uri_for_logging_handles_boundaries():
    cases = {
        "http://host:abc": "<invalid URI>",
        "ftp://host/path": "<invalid URI>",
        "http://user:p@ssword@host:8090/path?token=secret#fragment": "http://host:8090/path",
    }
    for raw_uri, expected in cases.items():
        assert safe_uri_for_logging(raw_uri) == expected


def test_strict_table_detail_rejects_nonzero_api_code_and_accepts_root_shape():
    from unified_query.core.config import GravitinoConfig

    client = GravitinoClient(GravitinoConfig(host="127.0.0.1", port=8090, metalake="test"))
    detail, error = client._parse_table_detail_strict('{"code":1002,"table":{"name":"events","columns":[]}}')
    assert detail is None
    assert error is not None

    detail, error = client._parse_table_detail_strict('{"name":"events","comment":"raw","columns":[]}')
    assert error is None
    assert detail is not None
    assert detail.name == "events"

    for payload in (
        '{"code":null,"name":"events","columns":[]}',
        '{"table":null,"name":"events","columns":[]}',
    ):
        detail, error = client._parse_table_detail_strict(payload)
        assert detail is None
        assert error is not None


def test_table_detail_preserves_sanitized_server_error():
    from unified_query.core.config import GravitinoConfig

    client = GravitinoClient(GravitinoConfig(host="127.0.0.1", port=8090, metalake="test"))
    payload = '{"code":1002,"type":"RuntimeException","message":"backend down password=secret","columns":[]}'

    detail, strict_error = client._parse_table_detail_strict(payload)
    columns, legacy_error = client._parse_columns(payload)

    assert detail is None
    assert columns == []
    for error in (strict_error, legacy_error):
        assert error is not None
        assert "RuntimeException: backend down" in error
        assert "Gravitino code 1002" in error
        assert "secret" not in error


def test_gravitino_type_nesting_limit():
    value = "integer"
    for _ in range(MAX_GRAVITINO_TYPE_NESTING + 1):
        value = {"type": "list", "containsNull": True, "elementType": value}

    with pytest.raises(ValueError, match="exceeds maximum nesting depth 64"):
        GravitinoClient._gravitino_type_string(value, "column type")


def test_gravitino_response_size_limit(monkeypatch):
    class Response:
        status = 200

        def read(self, maximum):
            assert maximum == MAX_GRAVITINO_RESPONSE_BYTES + 1
            return b"x" * maximum

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    monkeypatch.setattr("unified_query.connectors.gravitino_client.urlopen", lambda *_args, **_kwargs: Response())
    client = GravitinoClient("http://gravitino.invalid", "lake")

    body, error = client._get("/api/metalakes/lake/catalogs")

    assert body is None
    assert isinstance(error, GravitinoRequestError)
    assert error.error_kind == "MAPPING"
    assert "exceeds 10 MiB limit" in error


def test_strict_table_detail_normalizes_type_aliases_and_nullable_compatibility():
    from unified_query.core.config import GravitinoConfig

    client = GravitinoClient(GravitinoConfig(host="127.0.0.1", port=8090, metalake="test"))
    detail, error = client._parse_table_detail_strict(
        '{"table":{"name":"events","columns":['
        '{"name":"id","dataType":"integer","nullable":"true"},'
        '{"name":"name","data_type":"string","nullable":null}]}}'
    )

    assert error is None
    assert detail is not None
    assert [(column.data_type, column.nullable) for column in detail.columns] == [
        ("integer", True),
        ("string", False),
    ]


@pytest.mark.parametrize(
    "payload",
    [
        '{"table":{"name":"events"}}',
        '{"table":{"name":"events","columns":[{"name":"id"}]}}',
        '{"table":{"name":"events","columns":[{"name":"id","type":{"type":"external"}}]}}',
        '{"table":{"name":"events","columns":[{"name":"id","type":"integer","nullable":1}]}}',
    ],
)
def test_strict_table_detail_rejects_missing_or_invalid_column_fields(payload):
    from unified_query.core.config import GravitinoConfig

    client = GravitinoClient(GravitinoConfig(host="127.0.0.1", port=8090, metalake="test"))
    detail, error = client._parse_table_detail_strict(payload)

    assert detail is None
    assert error is not None


@pytest.mark.parametrize(
    "config",
    [
        {"metalake": "lake"},
        {"host": "gravitino", "port": 0, "metalake": "lake"},
        {"uri": "https://admin:secret@gravitino", "metalake": "lake"},
        {"uri": "https://gravitino?token=secret", "metalake": "lake"},
        {"uri": "https://gravitino/prefix#fragment", "metalake": "lake"},
    ],
)
def test_gravitino_config_requires_valid_endpoint(config):
    from unified_query.core.config import GravitinoConfig

    with pytest.raises(ValueError):
        GravitinoConfig(**config)


class TestParseBool:
    """Parse boolean strings safely, including Gravitino's string "false"."""

    def test_bool_true(self):
        assert GravitinoClient._parse_bool(True) is True

    def test_bool_false(self):
        assert GravitinoClient._parse_bool(False) is False

    def test_string_true_lowercase(self):
        assert GravitinoClient._parse_bool("true") is True

    def test_string_false_lowercase(self):
        """bool("false") is True in Python, but _parse_bool must return False."""
        assert GravitinoClient._parse_bool("false") is False

    def test_string_true_mixed_case(self):
        assert GravitinoClient._parse_bool("True") is True
        assert GravitinoClient._parse_bool("TRUE") is True

    def test_string_false_mixed_case(self):
        assert GravitinoClient._parse_bool("False") is False
        assert GravitinoClient._parse_bool("FALSE") is False

    def test_string_with_whitespace(self):
        assert GravitinoClient._parse_bool(" true ") is True
        assert GravitinoClient._parse_bool(" false ") is False

    def test_int_one(self):
        assert GravitinoClient._parse_bool(1) is True

    def test_int_zero(self):
        assert GravitinoClient._parse_bool(0) is False

    def test_none_returns_false(self):
        assert GravitinoClient._parse_bool(None) is False

    def test_empty_string_returns_false(self):
        assert GravitinoClient._parse_bool("") is False

    def test_arbitrary_string_returns_false(self):
        assert GravitinoClient._parse_bool("yes") is False
        assert GravitinoClient._parse_bool("no") is False


class TestColumnInfo:
    """ColumnInfo data class tests."""

    def test_basic_fields(self):
        col = ColumnInfo(name="id", data_type="UInt32", nullable=False, comment="\u4e3b\u952e")
        assert col.name == "id"
        assert col.data_type == "UInt32"
        assert col.nullable is False
        assert col.comment == "\u4e3b\u952e"

    def test_defaults(self):
        col = ColumnInfo(name="x")
        assert col.name == "x"
        assert col.data_type == ""
        assert col.nullable is False
        assert col.comment == ""


class TestParseColumns:
    """_parse_columns returns List[ColumnInfo], not List[str]."""

    def _make_client(self):
        """Create a minimal GravitinoClient without a connection."""
        from unified_query.core.config import GravitinoConfig

        return GravitinoClient(GravitinoConfig(host="127.0.0.1", port=8090, metalake="test"))

    def test_basic_columns(self):
        client = self._make_client()
        payload = json.dumps(
            {
                "table": {
                    "columns": [
                        {"name": "id", "type": "UInt32", "nullable": False, "comment": "\u4e3b\u952eID"},
                        {"name": "name", "type": "String", "nullable": True, "comment": "\u540d\u79f0"},
                    ]
                }
            }
        )
        columns, error = client._parse_columns(payload)
        assert error is None
        assert len(columns) == 2
        assert isinstance(columns[0], ColumnInfo)
        assert columns[0].name == "id"
        assert columns[0].data_type == "UInt32"
        assert columns[0].nullable is False
        assert columns[0].comment == "\u4e3b\u952eID"
        assert columns[1].name == "name"
        assert columns[1].nullable is True

    def test_nullable_as_string_false(self):
        """Parse the nullable string "false" as False."""
        client = self._make_client()
        payload = json.dumps({"columns": [{"name": "col1", "type": "Int32", "nullable": "false"}]})
        columns, error = client._parse_columns(payload)
        assert error is None
        assert columns[0].nullable is False

    def test_nullable_as_string_true(self):
        client = self._make_client()
        payload = json.dumps({"columns": [{"name": "col1", "type": "String", "nullable": "true"}]})
        columns, error = client._parse_columns(payload)
        assert columns[0].nullable is True

    def test_missing_nullable_defaults_false(self):
        client = self._make_client()
        payload = json.dumps({"columns": [{"name": "col1", "type": "Int64"}]})
        columns, error = client._parse_columns(payload)
        assert columns[0].nullable is False

    def test_data_type_fallback_chain(self):
        """Resolve data_type in type > dataType > data_type order."""
        client = self._make_client()

        # type takes precedence.
        payload = json.dumps({"columns": [{"name": "a", "type": "UInt32", "data_type": "String"}]})
        columns, _ = client._parse_columns(payload)
        assert columns[0].data_type == "UInt32"

        # dataType is second.
        payload = json.dumps({"columns": [{"name": "b", "dataType": "Float64", "data_type": "Int32"}]})
        columns, _ = client._parse_columns(payload)
        assert columns[0].data_type == "Float64"

        # data_type is the fallback.
        payload = json.dumps({"columns": [{"name": "c", "data_type": "Date"}]})
        columns, _ = client._parse_columns(payload)
        assert columns[0].data_type == "Date"

    def test_external_type_object_uses_catalog_string(self):
        client = self._make_client()
        payload = json.dumps(
            {
                "columns": [
                    {
                        "name": "value",
                        "type": {"type": "external", "catalogString": "LowCardinality(String)"},
                    }
                ]
            }
        )
        columns, error = client._parse_columns(payload)
        assert error is None
        assert columns[0].data_type == "LowCardinality(String)"

    def test_complex_type_objects_are_rendered_as_strings(self):
        client = self._make_client()
        payload = json.dumps(
            {
                "columns": [
                    {
                        "name": "tags",
                        "type": {"type": "list", "containsNull": True, "elementType": "string"},
                    },
                    {
                        "name": "payload",
                        "type": {
                            "type": "struct",
                            "fields": [{"name": "score", "type": "integer", "nullable": False}],
                        },
                    },
                ]
            }
        )

        columns, error = client._parse_columns(payload)

        assert error is None
        assert [column.data_type for column in columns] == [
            "list<string>",
            "struct<score:integer NOT NULL>",
        ]
        assert all(isinstance(column.data_type, str) for column in columns)

    def test_unexpected_type_object_returns_error(self):
        client = self._make_client()
        payload = json.dumps({"columns": [{"name": "value", "type": {"type": "internal", "catalogString": "varchar"}}]})
        columns, error = client._parse_columns(payload)
        assert columns == []
        assert error is not None

    def test_empty_columns(self):
        client = self._make_client()
        payload = json.dumps({"columns": []})
        columns, error = client._parse_columns(payload)
        assert error is None
        assert columns == []

    def test_invalid_json_returns_error(self):
        client = self._make_client()
        columns, error = client._parse_columns("not valid json")
        assert error is not None
        assert columns == []

    def test_no_columns_key_returns_empty(self):
        client = self._make_client()
        payload = json.dumps({"other": "data"})
        columns, error = client._parse_columns(payload)
        assert error is None
        assert columns == []

    def test_items_not_dict_are_skipped(self):
        client = self._make_client()
        payload = json.dumps({"columns": ["string_instead_of_dict", {"name": "valid", "type": "String"}]})
        columns, error = client._parse_columns(payload)
        assert error is None
        assert len(columns) == 1
        assert columns[0].name == "valid"

    def test_table_wrapper_format(self):
        """Parse the nested {"table": {"columns": [...]}} format."""
        client = self._make_client()
        payload = json.dumps(
            {"table": {"columns": [{"name": "id", "type": "UInt32", "nullable": False, "comment": "ID"}]}}
        )
        columns, error = client._parse_columns(payload)
        assert error is None
        assert len(columns) == 1
        assert columns[0].name == "id"


class TestStrictPartitionParsing:
    def _make_client(self):
        from unified_query.core.config import GravitinoConfig

        return GravitinoClient(GravitinoConfig(host="127.0.0.1", port=8090, metalake="test"))

    def test_table_detail_extracts_partition_source_fields(self):
        client = self._make_client()
        payload = json.dumps(
            {
                "table": {
                    "name": "events",
                    "columns": [
                        {"name": "event_time", "type": "timestamp(6)", "nullable": False},
                        {"name": "user_id", "type": "long", "nullable": False},
                        {"name": "payload", "type": "string", "nullable": True},
                    ],
                    "partitioning": [
                        {"strategy": "bucket", "numBuckets": 16, "fieldNames": [["user_id"]]},
                        {"strategy": "day", "fieldName": ["event_time"]},
                        {
                            "strategy": "function",
                            "funcName": "custom",
                            "funcArgs": [
                                {
                                    "type": "function",
                                    "funcName": "nested",
                                    "funcArgs": [
                                        {"type": "field", "fieldName": ["payload", "region"]},
                                        {"type": "literal", "dataType": "integer", "value": "1"},
                                    ],
                                }
                            ],
                        },
                        {"strategy": "future_transform", "fieldName": ["ignored"]},
                    ],
                }
            }
        )

        detail, error = client._parse_table_detail_strict(payload)
        assert error is None
        assert detail is not None
        assert detail.partition_fields == [("user_id",), ("event_time",), ("payload", "region")]

    def test_table_without_partitioning_preserves_empty_partition_fields(self):
        client = self._make_client()
        detail, error = client._parse_table_detail_strict(
            json.dumps(
                {
                    "table": {
                        "name": "events",
                        "columns": [{"name": "id", "type": "integer", "nullable": False}],
                    }
                }
            )
        )
        assert error is None
        assert detail is not None
        assert detail.partition_fields == []

    def test_known_partition_transform_requires_valid_field_paths(self):
        client = self._make_client()
        payload = json.dumps(
            {
                "table": {
                    "name": "events",
                    "columns": [{"name": "event_time", "type": "timestamp", "nullable": False}],
                    "partitioning": [{"strategy": "day", "fieldName": "event_time"}],
                }
            }
        )

        detail, error = client._parse_table_detail_strict(payload)
        assert detail is None
        assert error is not None

    def test_partition_details_map_only_representable_values(self):
        client = self._make_client()
        payload = json.dumps(
            {
                "partitions": [
                    {
                        "type": "identity",
                        "name": "p2",
                        "fieldNames": [["region"], ["day"]],
                        "values": [
                            {"type": "literal", "dataType": "string", "value": "us"},
                            {"type": "literal", "dataType": "string", "value": ""},
                        ],
                        "location": "/warehouse/p2",
                        "properties": {"key": "value"},
                    },
                    {"type": "range", "name": "p1", "properties": {"kind": "range"}},
                    {"type": "list", "name": "p3", "properties": {"kind": "list"}},
                ]
            }
        )

        partitions, error = client._parse_partitions_strict(payload)
        assert error is None
        assert [partition.name for partition in partitions] == ["p2", "p1", "p3"]
        assert partitions[0].values == {"region": "us", "day": ""}
        assert partitions[0].location == "/warehouse/p2"
        assert partitions[1].values == {}
        assert partitions[2].values == {}
