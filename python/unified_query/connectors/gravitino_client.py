"""
Gravitino metadata client.

Manage metadata for multiple data sources through Gravitino.
"""

import base64
import json
import logging
import re
import socket
import ssl
from collections import Counter
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple, Union
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

from ..core.config import GravitinoConfig
from ..core.json_utils import compact_json
from ._url import safe_uri_for_logging

if TYPE_CHECKING:
    from ..metadata.models import CatalogMetadata

logger = logging.getLogger(__name__)

MAX_GRAVITINO_RESPONSE_BYTES = 10 << 20
MAX_GRAVITINO_TYPE_NESTING = 64


class GravitinoRequestError(str):
    """String-compatible legacy error carrying structured request details."""

    status_code: int | None
    error_kind: str | None

    def __new__(cls, message: str, status_code: int | None = None, error_kind: str | None = None):
        value = super().__new__(cls, message)
        value.status_code = status_code
        value.error_kind = error_kind
        return value


def _metadata_response(
    body: str | None,
    error: GravitinoRequestError | None,
    *,
    unavailable_on_method_not_allowed: bool = False,
) -> str:
    from ..metadata.models import ErrorClass
    from ..metadata.provider import MetadataProviderError

    if error:
        lowered = error.lower()
        status_code = getattr(error, "status_code", None)
        error_kind = getattr(error, "error_kind", None)
        if status_code == 401:
            error_class = ErrorClass.AUTHENTICATION
        elif status_code == 403:
            error_class = ErrorClass.PERMISSION
        elif status_code == 404:
            error_class = ErrorClass.NOT_FOUND
        elif status_code == 429:
            error_class = ErrorClass.OVERLOADED
        elif unavailable_on_method_not_allowed and status_code == 405:
            error_class = ErrorClass.UNAVAILABLE
        elif status_code is not None and 400 <= status_code < 500:
            error_class = ErrorClass.INVALID_REQUEST
        elif status_code is not None and 500 <= status_code < 600:
            error_class = ErrorClass.UNAVAILABLE
        elif error_kind in {item.value for item in ErrorClass}:
            error_class = ErrorClass(error_kind)
        elif "timed out" in lowered or "timeout" in lowered:
            error_class = ErrorClass.TIMEOUT
        elif any(
            marker in lowered
            for marker in (
                "invalid url",
                "no scheme supplied",
                "unsupported protocol",
                "no connection adapters",
            )
        ):
            error_class = ErrorClass.INVALID_CONFIG
        elif any(
            marker in lowered
            for marker in ("connection refused", "connection reset", "no such host", "name or service not known")
        ):
            error_class = ErrorClass.NETWORK
        else:
            error_class = ErrorClass.UNKNOWN
        raise MetadataProviderError(error_class, error)
    if body is None:
        raise MetadataProviderError(ErrorClass.MAPPING, "empty Gravitino response")
    return body


def _parse_catalog_identity(body: str, catalog: str) -> "CatalogMetadata":
    from ..metadata.models import CatalogMetadata, ErrorClass
    from ..metadata.provider import MetadataProviderError

    try:
        data = json.loads(body)
        value = data.get("catalog", data)
        if not isinstance(value, dict):
            raise TypeError("catalog metadata must be an object")
        name = value.get("name")
        catalog_type = value.get("type") or value.get("catalogType")
        provider = value.get("provider")
        if not all(isinstance(item, str) and item.strip() for item in (name, catalog_type, provider)):
            raise ValueError("Gravitino catalog metadata is missing name, type, or provider")
        if name != catalog:
            raise ValueError(f"Gravitino catalog detail name '{name}' does not match '{catalog}'")
        return CatalogMetadata(name, catalog_type, provider)
    except (ValueError, TypeError, AttributeError) as error:
        raise MetadataProviderError(ErrorClass.MAPPING, str(error)) from error


class ColumnInfo:
    """Gravitino column metadata."""

    def __init__(self, name: str, data_type: str = "", nullable: bool = False, comment: str = ""):
        self.name = name
        self.data_type = data_type
        self.nullable = nullable
        self.comment = comment


class TableDetailInfo:
    """Strictly parsed Gravitino table detail used by the typed metadata provider."""

    def __init__(
        self,
        name: str,
        comment: str,
        columns: List[ColumnInfo],
        partition_fields: Optional[List[Tuple[str, ...]]] = None,
        properties: Optional[Dict[str, str]] = None,
    ):
        self.name = name
        self.comment = comment
        self.columns = columns
        self.partition_fields = list(partition_fields or [])
        self.properties = dict(properties or {})


class _PartitionInfo:
    """Strictly parsed Gravitino partition detail used by the typed metadata provider."""

    def __init__(
        self,
        name: str,
        values: Optional[Dict[str, str]] = None,
        location: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ):
        self.name = name
        self.values = dict(values or {})
        self.location = location
        self.properties = dict(properties or {})


class GravitinoClient:
    """
    Gravitino metadata client.

    Manage metadata for multiple data sources through Gravitino and return JSON.

    Initialization options:
    1. Use GravitinoConfig (recommended)
    2. Pass arguments directly

    Example:
        # Option 1: use configuration
        from unified_query.core.config import GravitinoConfig
        config = GravitinoConfig()
        client = GravitinoClient(config)

        # Option 2: pass arguments directly
        import os
        client = GravitinoClient(host="gravitino.example.com", port=8090, metalake="demo",
                                 username="example", password=os.environ["GRAVITINO_PASSWORD"])

        # Option 3: use default configuration
        client = GravitinoClient()

        # Get all catalogs
        json_str = client.fetch_catalogs()

        # Get schemas in a catalog
        json_str = client.fetch_schemas("clickhouse")

        # Get all metadata
        json_str = client.fetch_all_metadata()

        client.close()
    """

    def __init__(
        self,
        config_or_uri: Optional[Union[GravitinoConfig, str]] = None,
        metalake: str = "",
        username: str = "",
        password: str = "",
        http_timeout_seconds: int = 10,
    ):
        """
        Initialize the Gravitino client.

        Supported initialization forms:
        1. Pass a GravitinoConfig object:
           client = GravitinoClient(config)
        2. Pass URI and metalake directly:
           client = GravitinoClient("http://192.0.2.1:8090", "example_metalake")
        3. Use default configuration from GravitinoConfig():
           client = GravitinoClient()

        Args:
            config_or_uri: GravitinoConfig object or Gravitino service URI
            metalake: Metalake name (required for direct arguments)
            username: Username (optional)
            password: Password (optional)
        """
        if config_or_uri is None:
            config_or_uri = GravitinoConfig()

        if isinstance(config_or_uri, GravitinoConfig):
            self.host = config_or_uri.host
            self.port = config_or_uri.port
            self.username = config_or_uri.username
            self.password = config_or_uri.password
            self.metalake = config_or_uri.metalake
            self.server_uri = config_or_uri.server_uri
            self.http_timeout_seconds = config_or_uri.http_timeout_seconds
        elif isinstance(config_or_uri, str):
            if not metalake:
                raise ValueError("metalake is required when using URI")
            self.server_uri = config_or_uri
            self.host = ""
            self.port = 0
            self.username = username
            self.password = password
            self.metalake = metalake
            self.http_timeout_seconds = http_timeout_seconds
        else:
            raise ValueError("First argument must be GravitinoConfig or URI string")

        if self.http_timeout_seconds < 0:
            raise ValueError("http_timeout_seconds must not be negative")
        if self.http_timeout_seconds == 0:
            self.http_timeout_seconds = 10

        self._closed = False
        logger.info("GravitinoClient initialized: %s", safe_uri_for_logging(self.server_uri))

    def close(self):
        """Close the client."""
        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    # ==================== JSON formatting ====================

    @staticmethod
    def _encode_path(segment: str) -> str:
        """Percent-encode a URL path segment."""
        return quote(str(segment), safe="")

    def _path(self, *segments: str) -> str:
        """Construct an encoded API path."""
        return "/" + "/".join(self._encode_path(s) for s in segments)

    # ==================== HTTP requests ====================

    def _get(self, path: str) -> Tuple[Optional[str], Optional[GravitinoRequestError]]:
        """Send GET and return (response_body, error_message)."""
        url = f"{self.server_uri}{path}"
        try:
            request = Request(url)
            request.add_header("Accept", "application/vnd.gravitino.v1+json")

            # Add authentication when credentials are configured.
            if self.username:
                credentials = base64.b64encode(f"{self.username}:{self.password}".encode()).decode()
                request.add_header("Authorization", f"Basic {credentials}")

            with urlopen(request, timeout=self.http_timeout_seconds) as response:
                payload = response.read(MAX_GRAVITINO_RESPONSE_BYTES + 1)
                if len(payload) > MAX_GRAVITINO_RESPONSE_BYTES:
                    return None, GravitinoRequestError("Gravitino response exceeds 10 MiB limit", error_kind="MAPPING")
                body = payload.decode("utf-8")
                if response.status == 200:
                    return body, None
                else:
                    error = GravitinoRequestError(f"HTTP {response.status}", response.status)
                    logger.error(error)
                    return None, error
        except HTTPError as e:
            e.close()
            return None, GravitinoRequestError(f"Request failed: HTTP {e.code}", e.code)
        except TimeoutError:
            return None, GravitinoRequestError("Request failed: timeout transport error", error_kind="TIMEOUT")
        except UnicodeDecodeError:
            return None, GravitinoRequestError("Gravitino response is not valid UTF-8", error_kind="MAPPING")
        except URLError as e:
            reason = e.reason
            if isinstance(reason, (TimeoutError, socket.timeout)):
                error_kind = "TIMEOUT"
            elif isinstance(reason, (ConnectionRefusedError, ConnectionResetError, socket.gaierror)):
                error_kind = "NETWORK"
            elif isinstance(reason, ssl.SSLCertVerificationError):
                error_kind = "INVALID_CONFIG"
            else:
                error_kind = "UNKNOWN"
            error = GravitinoRequestError(
                f"Request failed: {error_kind.lower()} transport error", error_kind=error_kind
            )
            return None, error

    def list_catalog_names(self) -> list[str]:
        """List the caller's visible catalog names in sorted order with one request."""
        from ..metadata.models import ErrorClass
        from ..metadata.provider import MetadataProviderError

        path = self._path("api", "metalakes", self.metalake, "catalogs")
        body = _metadata_response(*self._get(path))
        entries, error = self._parse_catalog_entries_strict(body)
        if error:
            raise MetadataProviderError(ErrorClass.MAPPING, error) from ValueError(error)
        return sorted(entry["name"] for entry in entries)

    def load_catalog(self, catalog: str) -> "CatalogMetadata":
        """Load the name, type, and provider of a selected catalog."""
        path = self._path("api", "metalakes", self.metalake, "catalogs", catalog)
        return _parse_catalog_identity(_metadata_response(*self._get(path)), catalog)

    # ==================== JSON methods ====================

    def fetch_catalogs(self) -> str:
        """
        Get all catalogs as JSON.
        Example:
            json_str = client.fetch_catalogs()
            # {"catalogs": [{"name": "clickhouse"}, {"name": "doris"}]}
        """
        metalake = self.metalake
        json_str, http_error = self._get(self._path("api", "metalakes", metalake, "catalogs"))
        if http_error:
            return compact_json({"catalogs": [], "error": http_error})

        catalogs, error = self._parse_catalogs(json_str)
        result = {"catalogs": [{"name": c} for c in catalogs]}
        if error:
            result["error"] = error
        return compact_json(result)

    def fetch_schemas(self, catalog: str) -> str:
        """
        Get catalog schemas as JSON.
        Example:
            json_str = client.fetch_schemas("clickhouse")
            # {"catalog": "clickhouse", "schemas": [{"name": "example_db"}, {"name": "test"}]}
        """
        metalake = self.metalake
        json_str, http_error = self._get(self._path("api", "metalakes", metalake, "catalogs", catalog, "schemas"))
        if http_error:
            return compact_json({"catalog": catalog, "schemas": [], "error": http_error})

        schemas, error = self._parse_schemas(json_str)
        result = {"catalog": catalog, "schemas": [{"name": s} for s in schemas]}
        if error:
            result["error"] = error
        return compact_json(result)

    def fetch_tables(self, catalog: str, schema: str = "") -> str:
        """
        Get tables as JSON.
        With a schema, return its tables.
        Without a schema, return tables across the catalog.
        """
        metalake = self.metalake
        errors = []
        if schema:
            # A schema was provided.
            json_str, http_error = self._get(
                self._path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables")
            )
            if http_error:
                return compact_json({"schema": schema, "tables": [], "error": http_error})

            tables, error = self._parse_tables(json_str)
            if error:
                errors.append(error)
            result = {"catalog": catalog, "schema": schema, "tables": [{"name": t} for t in tables]}
            if errors:
                result["error"] = "; ".join(errors)
            return compact_json(result)
        else:
            # Without a schema, return tables across all schemas.
            schemas_json, http_error = self._get(
                self._path("api", "metalakes", metalake, "catalogs", catalog, "schemas")
            )
            if http_error:
                return compact_json({"catalog": catalog, "schemas": [], "error": http_error})

            schemas, schema_error = self._parse_schemas(schemas_json)
            if schema_error:
                errors.append(schema_error)

            schema_list = []
            for s in schemas:
                tables_json, table_http_error = self._get(
                    self._path("api", "metalakes", metalake, "catalogs", catalog, "schemas", s, "tables")
                )
                if table_http_error:
                    errors.append(table_http_error)
                    tables = []
                else:
                    tables, table_error = self._parse_tables(tables_json)
                    if table_error:
                        errors.append(table_error)
                schema_list.append({"schema": s, "tables": [{"name": t} for t in tables]})

            result = {"catalog": catalog, "schemas": schema_list}
            if errors:
                result["error"] = "; ".join(errors)
            return compact_json(result)

    def fetch_columns(self, catalog: str, schema: str, table: str) -> str:
        """
        Get table columns as JSON.
        Example:
            json_str = client.fetch_columns("clickhouse", "example_db", "users")
            # {"catalog": "clickhouse", "schema": "example_db", "table": "users", "columns": [{"name": "id"}, ...]}
        """
        metalake = self.metalake
        json_str, http_error = self._get(
            self._path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables", table)
        )
        if http_error:
            return compact_json(
                {"catalog": catalog, "schema": schema, "table": table, "columns": [], "error": http_error}
            )

        columns, error = self._parse_columns(json_str)
        result = {
            "catalog": catalog,
            "schema": schema,
            "table": table,
            "columns": [
                {"name": c.name, "data_type": c.data_type, "nullable": c.nullable, "comment": c.comment}
                for c in columns
            ],
        }
        if error:
            result["error"] = error
        return compact_json(result)

    def fetch_all_metadata(self) -> str:
        """Legacy lenient full traversal retained for compatibility."""
        return self.fetch_all_metadata_lenient()

    def fetch_all_metadata_strict(self) -> str:
        """Fetch all metadata and fail on the first request or mapping error."""
        return self._fetch_all_metadata(strict=True)

    def fetch_all_metadata_lenient(self) -> str:
        """Fetch all metadata while returning partial results and an error field."""
        return self._fetch_all_metadata(strict=False)

    def _fetch_all_metadata(self, *, strict: bool) -> str:
        """
        Get all metadata as JSON.

        Returns:
            JSON containing catalog -> schema -> table -> column metadata
        """
        metalake = self.metalake
        errors = []

        def record(error: object) -> None:
            if strict:
                raise RuntimeError(str(error))
            errors.append(str(error))

        catalogs_json, http_error = self._get(self._path("api", "metalakes", metalake, "catalogs"))
        if http_error:
            record(http_error)
            return compact_json({"catalogs": [], "error": str(http_error)})

        catalogs, catalog_error = self._parse_catalogs(catalogs_json)
        if catalog_error:
            record(catalog_error)

        catalog_list = []
        for catalog in catalogs:
            schemas_json, schema_http_error = self._get(
                self._path("api", "metalakes", metalake, "catalogs", catalog, "schemas")
            )
            if schema_http_error:
                record(schema_http_error)
                schemas = []
            else:
                schemas, schema_error = self._parse_schemas(schemas_json)
                if schema_error:
                    record(schema_error)

            schema_list = []
            for schema in schemas:
                tables_json, table_http_error = self._get(
                    self._path("api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables")
                )
                if table_http_error:
                    record(table_http_error)
                    tables = []
                else:
                    tables, table_error = self._parse_tables(tables_json)
                    if table_error:
                        record(table_error)

                table_list = []
                for table in tables:
                    table_detail_json, column_http_error = self._get(
                        self._path(
                            "api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables", table
                        )
                    )
                    if column_http_error:
                        record(column_http_error)
                        columns = []
                    else:
                        columns, column_error = self._parse_columns(table_detail_json)
                        if column_error:
                            record(column_error)
                    table_list.append(
                        {
                            "table": table,
                            "columns": [
                                {"name": c.name, "data_type": c.data_type, "nullable": c.nullable, "comment": c.comment}
                                for c in columns
                            ],
                        }
                    )

                schema_list.append({"schema": schema, "tables": table_list})

            catalog_list.append({"catalog": catalog, "schemas": schema_list})

        result = {"catalogs": catalog_list}
        if errors:
            error_counter = Counter(errors)
            error_parts = []
            for err, count in error_counter.items():
                if count > 1:
                    error_parts.append(f"{err} (x{count})")
                else:
                    error_parts.append(err)
            result["error"] = "; ".join(error_parts)

        return compact_json(result)

    # ==================== JSON parsing using the standard library ====================

    @staticmethod
    def _extract_names_from_identifiers(data: Dict[str, Any]) -> List[str]:
        """Extract names from a Gravitino identifiers array."""
        identifiers = data.get("identifiers", [])
        if not isinstance(identifiers, list):
            return []
        return [item.get("name", "") for item in identifiers if isinstance(item, dict) and item.get("name")]

    def _parse_catalog_entries(self, json_str: str) -> Tuple[List[Dict[str, str]], Optional[str]]:
        """Parse catalogs JSON and retain available type/provider values."""
        try:
            data = json.loads(json_str)
            identifiers = data.get("identifiers", [])
            if isinstance(identifiers, list):
                entries = [
                    {
                        "name": str(item["name"]),
                        "type": str(item.get("type") or ""),
                        "provider": str(item.get("provider") or ""),
                    }
                    for item in identifiers
                    if isinstance(item, dict) and item.get("name")
                ]
                if entries:
                    return entries, None
            catalogs = data.get("catalogs", [])
            if not isinstance(catalogs, list):
                raise TypeError("catalogs must be an array")
            return [
                {
                    "name": str(item["name"]),
                    "type": str(item.get("type") or item.get("catalogType") or ""),
                    "provider": str(item.get("provider") or ""),
                }
                for item in catalogs
                if isinstance(item, dict) and item.get("name")
            ], None
        except (json.JSONDecodeError, AttributeError, TypeError) as e:
            error = f"Failed to parse catalogs JSON: {e}"
            logger.error(error)
            return [], error

    def _parse_catalogs(self, json_str: str) -> Tuple[List[str], Optional[str]]:
        """Parse catalogs JSON into legacy-compatible (names, error)."""
        entries, error = self._parse_catalog_entries(json_str)
        return [item["name"] for item in entries], error

    def _parse_schemas(self, json_str: str) -> Tuple[List[str], Optional[str]]:
        """Parse schemas JSON and return (names, error)."""
        try:
            data = json.loads(json_str)
            names = self._extract_names_from_identifiers(data)
            if names:
                return names, None
            return [item.get("name", "") for item in data.get("schemas", []) if item.get("name")], None
        except (json.JSONDecodeError, AttributeError, TypeError) as e:
            error = f"Failed to parse schemas JSON: {e}"
            logger.error(error)
            return [], error

    def _parse_tables(self, json_str: str) -> Tuple[List[str], Optional[str]]:
        """Parse tables JSON and return (names, error)."""
        try:
            data = json.loads(json_str)
            names = self._extract_names_from_identifiers(data)
            if names:
                return names, None
            return [item.get("name", "") for item in data.get("tables", []) if item.get("name")], None
        except (json.JSONDecodeError, AttributeError, TypeError) as e:
            error = f"Failed to parse tables JSON: {e}"
            logger.error(error)
            return [], error

    @staticmethod
    def _parse_bool(value) -> bool:
        """Safely parse JSON strings "true"/"false" and Python booleans."""
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            return value.strip().lower() == "true"
        if isinstance(value, (int, float)):
            return bool(value)
        return False

    def _parse_columns(self, json_str: str) -> Tuple[List[ColumnInfo], Optional[str]]:
        """Parse columns JSON and return (columns, error)."""
        try:
            data = json.loads(json_str)
            self._raise_api_error(data, "table detail")
            table = data.get("table", {})
            columns = table.get("columns") if isinstance(table, dict) else None
            if columns is None:
                columns = data.get("columns", [])
            result = []
            for item in columns:
                if isinstance(item, dict):
                    result.append(
                        ColumnInfo(
                            name=item.get("name", ""),
                            data_type=self._column_type(
                                item,
                                ("type", "dataType", "data_type"),
                                "column entry",
                            ),
                            nullable=self._parse_bool(item.get("nullable", False)),
                            comment=item.get("comment", ""),
                        )
                    )
            return result, None
        except (json.JSONDecodeError, AttributeError, TypeError, ValueError) as e:
            error = f"Failed to parse columns JSON: {e}"
            logger.error(error)
            return [], error

    @staticmethod
    def _strict_object(json_str: str, context: str) -> Dict[str, Any]:
        data = json.loads(json_str)
        if not isinstance(data, dict):
            raise ValueError(f"Gravitino {context} response must be a JSON object")
        return data

    @staticmethod
    def _strict_array(data: Dict[str, Any], field: str, context: str) -> list:
        if field not in data:
            raise ValueError(f"Gravitino {context} response is missing '{field}'")
        value = data[field]
        if not isinstance(value, list):
            raise ValueError(f"Gravitino {context} field '{field}' must be an array")
        return value

    @staticmethod
    def _strict_name(item: Any, context: str) -> str:
        if not isinstance(item, dict):
            raise ValueError(f"Gravitino {context} entry must be an object")
        value = item.get("name")
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Gravitino {context} entry is missing a non-empty 'name'")
        return value

    @staticmethod
    def _strict_optional_text(item: dict, fields: tuple[str, ...], context: str) -> str:
        for field in fields:
            if field not in item or item[field] is None:
                continue
            value = item[field]
            if not isinstance(value, str):
                raise ValueError(f"Gravitino {context} field '{field}' must be a string")
            return value
        return ""

    @classmethod
    def _column_type(cls, item: dict, fields: tuple[str, ...], context: str) -> str:
        for field in fields:
            if field not in item or item[field] is None:
                continue
            return cls._gravitino_type_string(item[field], f"{context} field '{field}'")
        return ""

    @classmethod
    def _gravitino_type_string(cls, value: Any, context: str, depth: int = 0) -> str:
        if depth > MAX_GRAVITINO_TYPE_NESTING:
            raise ValueError(f"Gravitino {context} exceeds maximum nesting depth {MAX_GRAVITINO_TYPE_NESTING}")
        if isinstance(value, str):
            if not value.strip():
                raise ValueError(f"Gravitino {context} must not be empty")
            return value
        if not isinstance(value, dict):
            raise ValueError(f"Gravitino {context} must be a non-empty string or object")
        type_name = cls._strict_text(value, "type", context).lower()
        if type_name == "external":
            return cls._strict_text(value, "catalogString", context)
        if type_name == "unparsed":
            return f"unparsed({cls._strict_text(value, 'unparsedType', context)})"
        if type_name == "list":
            if "elementType" not in value:
                raise ValueError(f"Gravitino {context} is missing 'elementType'")
            element = cls._gravitino_type_string(value["elementType"], f"{context} elementType", depth + 1)
            contains_null = cls._strict_boolean_value(value.get("containsNull"), True, context, "containsNull")
            suffix = "" if contains_null else ", NOT NULL"
            return f"list<{element}{suffix}>"
        if type_name == "map":
            if "keyType" not in value or "valueType" not in value:
                raise ValueError(f"Gravitino {context} is missing 'keyType' or 'valueType'")
            key_type = cls._gravitino_type_string(value["keyType"], f"{context} keyType", depth + 1)
            value_type = cls._gravitino_type_string(value["valueType"], f"{context} valueType", depth + 1)
            value_contains_null = cls._strict_boolean_value(
                value.get("valueContainsNull"), True, context, "valueContainsNull"
            )
            suffix = "" if value_contains_null else ", NOT NULL"
            return f"map<{key_type},{value_type}{suffix}>"
        if type_name == "struct":
            fields = value.get("fields")
            if not isinstance(fields, list) or not fields:
                raise ValueError(f"Gravitino {context} field 'fields' must be a non-empty array")
            rendered = []
            for index, field in enumerate(fields):
                field_context = f"{context} field {index}"
                name = cls._strict_text(field, "name", field_context)
                if "type" not in field:
                    raise ValueError(f"Gravitino {field_context} is missing 'type'")
                field_type = cls._gravitino_type_string(field["type"], f"{field_context} type", depth + 1)
                nullable = cls._strict_boolean_value(field.get("nullable"), True, field_context, "nullable")
                rendered.append(f"{name}:{field_type}{' NULL' if nullable else ' NOT NULL'}")
            return f"struct<{','.join(rendered)}>"
        if type_name == "union":
            types = value.get("types")
            if not isinstance(types, list) or not types:
                raise ValueError(f"Gravitino {context} field 'types' must be a non-empty array")
            rendered = [
                cls._gravitino_type_string(item, f"{context} type {index}", depth + 1)
                for index, item in enumerate(types)
            ]
            return f"union<{','.join(rendered)}>"
        raise ValueError(f"Gravitino {context} has unsupported type '{type_name}'")

    @staticmethod
    def _strict_boolean_value(value: Any, default: bool, context: str, field: str) -> bool:
        if value is None:
            return default
        if isinstance(value, bool):
            return value
        if isinstance(value, str) and value.strip().lower() in {"true", "false"}:
            return value.strip().lower() == "true"
        raise ValueError(f"Gravitino {context} field '{field}' must be a boolean")

    @staticmethod
    def _sanitize_gravitino_error(message: str) -> str:
        message = re.sub(r"(?i)jdbc:[^\r\n]*", "jdbc:***", message)
        message = re.sub(r"(?i)(https?://)[^/@\s]+@", r"\1***@", message)
        message = re.sub(r"(?i)(https?://[^?\s]+\?)[^\s]*", r"\1***", message)
        return re.sub(
            r"(?i)((?:password|passwd|pwd|token|secret|credential|apikey|accesskey)"
            r"[^:=\s]*\s*[:=]\s*)[^\s,;&]+",
            r"\1***",
            message,
        )

    @classmethod
    def _raise_api_error(cls, data: Any, context: str) -> None:
        if not isinstance(data, dict) or "code" not in data:
            return
        code = data["code"]
        if isinstance(code, bool) or not isinstance(code, int):
            raise ValueError(f"Gravitino {context} response code must be an integer")
        if code == 0:
            return
        type_name = data.get("type") if isinstance(data.get("type"), str) else ""
        message = data.get("message") if isinstance(data.get("message"), str) else ""
        detail = ": ".join(item for item in (type_name.strip(), message.strip()) if item)
        if not detail:
            detail = f"Gravitino {context} API returned an error"
        raise ValueError(cls._sanitize_gravitino_error(f"{detail} (Gravitino code {code})"))

    def _parse_catalog_entries_strict(self, json_str: str) -> Tuple[List[Dict[str, str]], Optional[str]]:
        try:
            data = self._strict_object(json_str, "catalogs")
            self._raise_api_error(data, "catalogs")
            field = "identifiers" if "identifiers" in data else "catalogs"
            entries = []
            for index, item in enumerate(self._strict_array(data, field, "catalogs")):
                name = self._strict_name(item, f"catalog entry {index}")
                catalog_type = self._strict_optional_text(item, ("type", "catalogType"), f"catalog entry {index}")
                provider = self._strict_optional_text(item, ("provider",), f"catalog entry {index}")
                entries.append({"name": name, "type": catalog_type, "provider": provider})
            return entries, None
        except (json.JSONDecodeError, TypeError, ValueError) as error:
            message = f"Failed to parse Gravitino catalogs response: {error}"
            logger.error(message)
            return [], message

    def _parse_names_strict(self, json_str: str, fallback_field: str, context: str) -> Tuple[List[str], Optional[str]]:
        try:
            data = self._strict_object(json_str, context)
            self._raise_api_error(data, context)
            field = "identifiers" if "identifiers" in data else fallback_field
            names = [
                self._strict_name(item, f"{context} entry {index}")
                for index, item in enumerate(self._strict_array(data, field, context))
            ]
            return names, None
        except (json.JSONDecodeError, TypeError, ValueError) as error:
            message = f"Failed to parse Gravitino {context} response: {error}"
            logger.error(message)
            return [], message

    def _parse_schemas_strict(self, json_str: str) -> Tuple[List[str], Optional[str]]:
        return self._parse_names_strict(json_str, "schemas", "schemas")

    def _parse_tables_strict(self, json_str: str) -> Tuple[List[str], Optional[str]]:
        return self._parse_names_strict(json_str, "tables", "tables")

    def _parse_columns_strict(self, json_str: str) -> Tuple[List[ColumnInfo], Optional[str]]:
        detail, error = self._parse_table_detail_strict(json_str)
        return (detail.columns if detail is not None else []), error

    def _parse_table_detail_strict(self, json_str: str) -> Tuple[Optional[TableDetailInfo], Optional[str]]:
        try:
            data = self._strict_object(json_str, "columns")
            self._raise_api_error(data, "table detail")
            if "table" in data:
                table = data["table"]
                if not isinstance(table, dict):
                    raise ValueError("Gravitino table field must be an object")
            else:
                table = None
            table_value = table if isinstance(table, dict) else data
            if "columns" not in table_value:
                raise ValueError("Gravitino columns response is missing 'columns'")
            raw_columns = table_value["columns"]
            if not isinstance(raw_columns, list):
                raise ValueError("Gravitino columns field must be an array")

            columns = []
            for index, item in enumerate(raw_columns):
                name = self._strict_name(item, f"column entry {index}")
                data_type = self._column_type(
                    item,
                    ("type", "dataType", "data_type"),
                    f"column entry {index}",
                )
                if not data_type.strip():
                    raise ValueError(f"Gravitino column entry {index} is missing a non-empty type")
                nullable_value = self._strict_boolean_value(
                    item.get("nullable"), False, f"column entry {index}", "nullable"
                )
                comment = self._strict_optional_text(item, ("comment",), f"column entry {index}")
                columns.append(ColumnInfo(name, data_type, nullable_value, comment))
            name = self._strict_name(table_value, "table metadata")
            comment = self._strict_optional_text(table_value, ("comment",), "table metadata")
            partition_fields = self._partition_fields(table_value)
            properties = self._strict_string_map(table_value, "properties", "table metadata")
            return TableDetailInfo(name, comment, columns, partition_fields, properties), None
        except (json.JSONDecodeError, TypeError, ValueError) as error:
            message = f"Failed to parse Gravitino table response: {error}"
            logger.error(message)
            return None, message

    def _partition_fields(self, table: dict) -> List[Tuple[str, ...]]:
        raw_partitioning = table.get("partitioning")
        if raw_partitioning is None:
            return []
        if not isinstance(raw_partitioning, list):
            raise ValueError("Gravitino table metadata field 'partitioning' must be an array")
        fields: List[Tuple[str, ...]] = []
        for index, item in enumerate(raw_partitioning):
            fields.extend(self._partition_transform_fields(item, f"partitioning entry {index}"))
        return fields

    def _partition_transform_fields(self, item: Any, context: str) -> List[Tuple[str, ...]]:
        strategy = self._strict_text(item, "strategy", context)
        if strategy in {"identity", "year", "month", "day", "hour", "truncate", "range"}:
            return [self._strict_field_path(item.get("fieldName"), f"{context} field 'fieldName'")]
        if strategy in {"bucket", "list"}:
            return self._strict_field_paths(item.get("fieldNames"), f"{context} field 'fieldNames'")
        if strategy == "function":
            arguments = item.get("funcArgs")
            if not isinstance(arguments, list):
                raise ValueError(f"Gravitino {context} field 'funcArgs' must be an array")
            fields: List[Tuple[str, ...]] = []
            for index, argument in enumerate(arguments):
                fields.extend(self._function_argument_fields(argument, f"{context} function argument {index}"))
            return fields
        return []

    def _function_argument_fields(self, item: Any, context: str) -> List[Tuple[str, ...]]:
        argument_type = self._strict_text(item, "type", context)
        if argument_type == "field":
            return [self._strict_field_path(item.get("fieldName"), f"{context} field 'fieldName'")]
        if argument_type == "function":
            arguments = item.get("funcArgs")
            if not isinstance(arguments, list):
                raise ValueError(f"Gravitino {context} field 'funcArgs' must be an array")
            fields: List[Tuple[str, ...]] = []
            for index, argument in enumerate(arguments):
                fields.extend(self._function_argument_fields(argument, f"{context} nested argument {index}"))
            return fields
        return []

    def _parse_partitions_strict(self, json_str: str) -> Tuple[List[_PartitionInfo], Optional[str]]:
        try:
            data = self._strict_object(json_str, "partitions")
            partitions = [
                self._parse_partition(item, f"partition entry {index}")
                for index, item in enumerate(self._strict_array(data, "partitions", "partitions"))
            ]
            return partitions, None
        except (json.JSONDecodeError, TypeError, ValueError) as error:
            message = f"Failed to parse Gravitino partitions response: {error}"
            logger.error(message)
            return [], message

    def _parse_partition(self, item: Any, context: str) -> _PartitionInfo:
        partition_type = self._strict_text(item, "type", context)
        name = self._strict_text(item, "name", context)
        properties = self._strict_string_map(item, "properties", context)
        location = self._strict_optional_text(item, ("location",), context) or None
        if partition_type == "identity":
            field_names = self._strict_field_paths(item.get("fieldNames"), f"{context} field 'fieldNames'")
            raw_values = item.get("values")
            if not isinstance(raw_values, list):
                raise ValueError(f"Gravitino {context} field 'values' must be an array")
            if len(field_names) != len(raw_values):
                raise ValueError(f"Gravitino {context} fieldNames and values must have the same length")
            values: Dict[str, str] = {}
            for index, (field_name, value) in enumerate(zip(field_names, raw_values, strict=True)):
                if self._strict_text(value, "type", f"{context} value {index}") != "literal":
                    raise ValueError(f"Gravitino {context} value {index} must be a literal")
                if "value" not in value or not isinstance(value["value"], str):
                    raise ValueError(f"Gravitino {context} value {index} field 'value' must be a string")
                key = ".".join(field_name)
                if key in values:
                    raise ValueError(f"Gravitino {context} contains duplicate field names")
                values[key] = value["value"]
        elif partition_type in {"range", "list"}:
            values = {}
        else:
            raise ValueError(f"Gravitino {context} has unsupported partition type '{partition_type}'")
        return _PartitionInfo(name, values, location, properties)

    @staticmethod
    def _strict_text(item: Any, field: str, context: str) -> str:
        if not isinstance(item, dict):
            raise ValueError(f"Gravitino {context} must be an object")
        value = item.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Gravitino {context} is missing a non-empty '{field}'")
        return value

    def _strict_field_paths(self, value: Any, context: str) -> List[Tuple[str, ...]]:
        if not isinstance(value, list) or not value:
            raise ValueError(f"Gravitino {context} must be a non-empty array")
        return [self._strict_field_path(path, f"{context} entry {index}") for index, path in enumerate(value)]

    @staticmethod
    def _strict_field_path(value: Any, context: str) -> Tuple[str, ...]:
        if not isinstance(value, list) or not value:
            raise ValueError(f"Gravitino {context} must be a non-empty string array")
        if any(not isinstance(part, str) or not part.strip() for part in value):
            raise ValueError(f"Gravitino {context} entries must be non-empty strings")
        return tuple(value)

    @staticmethod
    def _strict_string_map(item: Any, field: str, context: str) -> Dict[str, str]:
        if not isinstance(item, dict):
            raise ValueError(f"Gravitino {context} must be an object")
        value = item.get(field)
        if value is None:
            return {}
        if not isinstance(value, dict) or any(
            not isinstance(key, str) or not isinstance(entry, str) for key, entry in value.items()
        ):
            raise ValueError(f"Gravitino {context} field '{field}' must be a string map")
        return dict(value)
