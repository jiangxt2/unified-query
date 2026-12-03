"""Unified metadata provider selection and safe fallback."""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any, TypeVar

from ..core.doris_endpoints import parse_doris_endpoints
from .models import (
    DatabasePrivilegeMetadata,
    DorisCatalogMetadata,
    DorisTableLookup,
    DorisTableReference,
    ErrorClass,
    MetadataResult,
    SchemaMetadata,
)
from .provider import (
    MetadataProvider,
    MetadataProviderError,
    _safe_error_message,
    classify_error,
    validate_logical_catalog,
)

if TYPE_CHECKING:
    from .direct import SqlMetadataProvider

_METADATA_KEYS = frozenset({"mode", "direct", "gravitino"})
_DIRECT_METADATA_KEYS = frozenset(
    {
        "engine",
        "host",
        "port",
        "username",
        "password",
        "database",
        "catalog",
        "authMechanism",
        "transportMode",
        "httpPath",
        "connectTimeout",
        "operationTimeout",
        "connectTimeoutSeconds",
        "operationTimeoutSeconds",
        "queryTimeoutSeconds",
    }
)
_GRAVITINO_METADATA_KEYS = frozenset({"connection", "metalake"})
_GRAVITINO_CONNECTION_KEYS = frozenset(
    {"host", "port", "uri", "username", "password", "httpTimeoutSeconds"}
)


def _canonical_engine(value: str) -> str:
    normalized = value.strip().lower()
    return {
        "doris-instance": "doris",
        "mysql-instance": "mysql",
        "postgresql-database": "postgresql",
    }.get(normalized, normalized)


class FallbackStrategy(str, Enum):
    GRAVITINO_ONLY = "GRAVITINO_ONLY"
    DIRECT_ONLY = "DIRECT_ONLY"
    GRAVITINO_THEN_DIRECT = "GRAVITINO_THEN_DIRECT"


@dataclass(frozen=True)
class DirectMetadataConfig:
    engine: str
    host: str
    port: int = 0
    username: str = ""
    password: str = field(default="", repr=False)
    database: str | None = None
    catalog: str | None = None
    auth_mechanism: str | None = None
    transport_mode: str | None = None
    http_path: str | None = None
    connect_timeout: int | None = None
    query_timeout: int | None = None


@dataclass(frozen=True)
class GravitinoConnection:
    host: str
    port: int
    username: str = ""
    password: str = field(default="", repr=False)
    http_timeout_seconds: int = 10
    uri: str | None = None

    @classmethod
    def from_uri(
        cls,
        uri: str,
        username: str = "",
        password: str = "",
        http_timeout_seconds: int = 10,
    ) -> "GravitinoConnection":
        return cls("", 0, username, password, http_timeout_seconds, uri)


@dataclass(frozen=True)
class GravitinoMetadataConfig:
    connection: GravitinoConnection
    metalake: str


@dataclass(frozen=True)
class ResolverConfig:
    mode: FallbackStrategy
    direct: DirectMetadataConfig | None = None
    gravitino: GravitinoMetadataConfig | None = None

    def __post_init__(self) -> None:
        _validate_config(self)

    @classmethod
    def from_mapping(
        cls,
        values: Mapping[str, Any],
        *,
        allow_application_sections: bool = False,
    ) -> ResolverConfig:
        if not isinstance(values, Mapping):
            raise MetadataProviderError(ErrorClass.INVALID_CONFIG, "resolver configuration must be a mapping")
        has_metadata = "metadata" in values
        if has_metadata and not allow_application_sections and set(values) != {"metadata"}:
            raise MetadataProviderError(
                ErrorClass.INVALID_CONFIG,
                "resolver configuration envelope must contain only the metadata section",
            )
        if allow_application_sections and not has_metadata:
            raise MetadataProviderError(
                ErrorClass.INVALID_CONFIG,
                "application configuration must contain a metadata section",
            )
        section = values.get("metadata", values)
        if not isinstance(section, Mapping):
            raise MetadataProviderError(ErrorClass.INVALID_CONFIG, "metadata configuration must be a mapping")
        _reject_unknown(section, _METADATA_KEYS, "metadata")
        try:
            mode = FallbackStrategy(_required_string(section, "mode").upper())
        except ValueError as error:
            raise MetadataProviderError(
                ErrorClass.INVALID_CONFIG, f"unsupported metadata mode: {section.get('mode')}"
            ) from error

        direct = None
        if section.get("direct") is not None:
            raw = _mapping(section["direct"], "metadata.direct")
            _reject_unknown(raw, _DIRECT_METADATA_KEYS, "metadata.direct")
            direct = DirectMetadataConfig(
                engine=_required_string(raw, "engine"),
                host=_required_string(raw, "host"),
                port=_optional_int(raw, "port", 0),
                username=_optional_string(raw, "username") or "",
                password=_optional_string(raw, "password") or "",
                database=_optional_string(raw, "database"),
                catalog=_optional_string(raw, "catalog"),
                auth_mechanism=_optional_string(raw, "authMechanism"),
                transport_mode=_optional_string(raw, "transportMode"),
                http_path=_optional_string(raw, "httpPath"),
                connect_timeout=_optional_timeout(raw, "connectTimeoutSeconds", "connectTimeout"),
                query_timeout=_optional_timeout(
                    raw, "operationTimeoutSeconds", "operationTimeout", "queryTimeoutSeconds"
                ),
            )

        gravitino = None
        if section.get("gravitino") is not None:
            raw = _mapping(section["gravitino"], "metadata.gravitino")
            _reject_unknown(raw, _GRAVITINO_METADATA_KEYS, "metadata.gravitino")
            connection = _mapping(raw.get("connection"), "metadata.gravitino.connection")
            _reject_unknown(connection, _GRAVITINO_CONNECTION_KEYS, "metadata.gravitino.connection")
            gravitino = GravitinoMetadataConfig(
                connection=GravitinoConnection(
                    host=_optional_string(connection, "host") or "",
                    port=_optional_int(connection, "port", 0),
                    username=_optional_string(connection, "username") or "",
                    password=_optional_string(connection, "password") or "",
                    http_timeout_seconds=_optional_int(connection, "httpTimeoutSeconds", 10),
                    uri=_optional_string(connection, "uri"),
                ),
                metalake=_required_string(raw, "metalake"),
            )
        return cls(mode, direct, gravitino)

    @classmethod
    def from_application_mapping(cls, values: Mapping[str, Any]) -> ResolverConfig:
        """Parse a full application mapping while ignoring unrelated root sections."""
        return cls.from_mapping(values, allow_application_sections=True)

    @classmethod
    def from_env(cls, variable: str = "UQ_METADATA_CONFIG") -> ResolverConfig:
        raw = os.getenv(variable)
        if raw is None or not raw.strip():
            raise MetadataProviderError(
                ErrorClass.INVALID_CONFIG,
                f"environment variable {variable} is not set",
            )
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError as error:
            raise MetadataProviderError(
                ErrorClass.INVALID_CONFIG,
                f"environment variable {variable} is not valid JSON",
            ) from error
        if not isinstance(decoded, Mapping):
            raise MetadataProviderError(
                ErrorClass.INVALID_CONFIG,
                f"environment variable {variable} must contain a JSON object",
            )
        return cls.from_mapping(decoded)


def _validate_config(config: ResolverConfig) -> None:
    if config.mode == FallbackStrategy.DIRECT_ONLY and config.direct is None:
        _invalid_config("DIRECT_ONLY requires direct metadata configuration")
    if config.mode == FallbackStrategy.GRAVITINO_ONLY and config.gravitino is None:
        _invalid_config("GRAVITINO_ONLY requires Gravitino metadata configuration")
    if config.mode == FallbackStrategy.GRAVITINO_THEN_DIRECT and (config.direct is None or config.gravitino is None):
        _invalid_config("GRAVITINO_THEN_DIRECT requires both direct and Gravitino metadata configuration")
    if config.direct is not None:
        engine = _canonical_engine(config.direct.engine)
        if engine not in {"clickhouse", "doris", "mysql", "postgresql", "hive"}:
            _invalid_config(f"unsupported direct metadata engine '{config.direct.engine}'")
        if not config.direct.host.strip():
            _invalid_config("direct metadata host must not be empty")
        if config.direct.port < 0 or config.direct.port > 65535:
            _invalid_config("direct metadata port must be between 1 and 65535 when provided")
        if engine == "doris":
            try:
                parse_doris_endpoints(config.direct.host, config.direct.port or 9030)
            except ValueError as error:
                raise MetadataProviderError(ErrorClass.INVALID_CONFIG, str(error)) from error
        if config.direct.catalog is not None and not config.direct.catalog.strip():
            _invalid_config("direct metadata catalog must not be blank")
        if config.direct.catalog is not None:
            try:
                validate_logical_catalog(config.direct.catalog.strip())
            except ValueError as error:
                raise MetadataProviderError(ErrorClass.INVALID_CONFIG, str(error)) from error
        if engine == "hive":
            _validate_hive_config(config.direct)
    if config.gravitino is not None:
        connection = config.gravitino.connection
        if connection.uri:
            _validate_endpoint_uri(connection.uri)
        else:
            if not connection.host.strip():
                _invalid_config("Gravitino host must not be empty")
            if not 1 <= connection.port <= 65535:
                _invalid_config("Gravitino port must be between 1 and 65535")
        if connection.http_timeout_seconds < 0:
            _invalid_config("Gravitino HTTP timeout must not be negative")
        if not config.gravitino.metalake.strip():
            _invalid_config("Gravitino metalake must not be empty")


def _invalid_config(message: str):
    raise MetadataProviderError(ErrorClass.INVALID_CONFIG, message)


def _mapping(value: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        _invalid_config(f"{path} must be a mapping")
    return value


def _reject_unknown(values: Mapping[str, Any], allowed: frozenset[str], path: str) -> None:
    unknown = sorted(str(key) for key in values if key not in allowed)
    if unknown:
        _invalid_config(f"{path} contains unknown fields: {', '.join(unknown)}")


def _optional_string(values: Mapping[str, Any], key: str) -> str | None:
    if key not in values or values[key] is None:
        return None
    value = str(values[key]).strip()
    return value or None


def _required_string(values: Mapping[str, Any], key: str) -> str:
    value = _optional_string(values, key)
    if value is None:
        _invalid_config(f"missing or empty '{key}'")
    return value


def _required_int(values: Mapping[str, Any], key: str) -> int:
    if key not in values:
        _invalid_config(f"missing '{key}'")
    try:
        return int(values[key])
    except (TypeError, ValueError) as error:
        raise MetadataProviderError(ErrorClass.INVALID_CONFIG, f"'{key}' must be an integer") from error


def _optional_int(values: Mapping[str, Any], key: str, default: int) -> int:
    if key not in values or values[key] is None:
        return default
    return _required_int(values, key)


def _optional_timeout(values: Mapping[str, Any], primary: str, *aliases: str) -> int | None:
    provided = {
        key: _optional_int(values, key, 0)
        for key in (primary, *aliases)
        if key in values
    }
    values_seen = {value for value in provided.values() if value is not None}
    if len(values_seen) > 1:
        _invalid_config(
            f"metadata.direct timeout aliases {', '.join(provided)} must have the same value"
        )
    return next(iter(values_seen), None)


def _validate_hive_config(config: DirectMetadataConfig) -> None:
    auth = (config.auth_mechanism or "PLAIN").strip().upper()
    transport = (config.transport_mode or "binary").strip().lower()
    if auth not in {"PLAIN", "NOSASL"}:
        _invalid_config("Hive authMechanism must be PLAIN or NOSASL")
    if transport not in {"binary", "http"}:
        _invalid_config("Hive transportMode must be binary or http")
    if transport == "http" and config.http_path is not None and not config.http_path.strip():
        _invalid_config("Hive httpPath must not be blank")
    if config.connect_timeout is not None and config.connect_timeout < 0:
        _invalid_config("Hive connectTimeout must not be negative")
    if config.query_timeout is not None and config.query_timeout < 0:
        _invalid_config("Hive operationTimeout must not be negative")


def _validate_endpoint_uri(value: str) -> None:
    from urllib.parse import urlsplit

    try:
        parsed = urlsplit(value.strip())
        hostname = parsed.hostname
        port = parsed.port
    except ValueError as error:
        raise MetadataProviderError(ErrorClass.INVALID_CONFIG, "Gravitino endpoint URI is invalid") from error
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not hostname
        or parsed.netloc.endswith(":")
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        _invalid_config("Gravitino endpoint URI must be an absolute HTTP(S) URI without userinfo, query or fragment")
    if port is not None and not 1 <= port <= 65535:
        _invalid_config("Gravitino endpoint URI port must be between 1 and 65535")


T = TypeVar("T")


class MetadataResolver:
    def __init__(
        self,
        config: ResolverConfig,
        gravitino_provider: MetadataProvider | None,
        direct_provider: MetadataProvider | None,
    ) -> None:
        _validate_config(config)
        self.config = config
        self.gravitino_provider = gravitino_provider
        self.direct_provider = direct_provider
        self._closed = False
        self.logical_catalog = (
            (config.direct.catalog or "").strip() or _canonical_engine(config.direct.engine)
            if config.direct is not None
            else ""
        )
        if config.mode != FallbackStrategy.DIRECT_ONLY and gravitino_provider is None:
            _invalid_config("configured mode requires a Gravitino metadata provider")
        if config.mode != FallbackStrategy.GRAVITINO_ONLY and direct_provider is None:
            _invalid_config("configured mode requires a direct metadata provider")
        if (
            config.direct is not None
            and direct_provider is not None
            and _canonical_engine(config.direct.engine) != _canonical_engine(direct_provider.engine)
        ):
            _invalid_config(
                f"direct provider engine '{direct_provider.engine}' "
                f"does not match configured engine '{config.direct.engine}'"
            )

    def list_doris_catalogs(self) -> MetadataResult[list[DorisCatalogMetadata]]:
        """List native catalogs visible to the identity of a DIRECT_ONLY Doris resolver."""
        return self._execute_doris(lambda provider: provider.list_doris_catalogs())

    def list_doris_databases(self, catalog: str) -> MetadataResult[list[SchemaMetadata]]:
        """List visible databases in a native Doris catalog."""
        return self._execute_doris(lambda provider: provider.list_doris_databases(catalog))

    def list_doris_tables(self, catalog: str, database: str) -> MetadataResult[list[DorisTableReference]]:
        """List visible table references in a native Doris catalog and database."""
        return self._execute_doris(lambda provider: provider.list_doris_tables(catalog, database))

    def find_doris_tables(
        self,
        catalog: str,
        table: str,
        *,
        database: str | None = None,
        max_results: int = 0,
    ) -> MetadataResult[DorisTableLookup]:
        """Find literal table names in one native Doris catalog. A zero limit is unlimited."""
        return self._execute_doris(
            lambda provider: provider.find_doris_tables(catalog, table, database=database, max_results=max_results)
        )

    def _execute_doris(self, call: Callable[[SqlMetadataProvider], T]) -> MetadataResult[T]:
        from .assembly import _OwnedMetadataProvider
        from .direct import SqlMetadataProvider

        provider = self.direct_provider
        if isinstance(provider, _OwnedMetadataProvider):
            provider = provider.delegate
        if (
            self.config.mode != FallbackStrategy.DIRECT_ONLY
            or not isinstance(provider, SqlMetadataProvider)
            or provider.engine != "doris"
        ):
            raise MetadataProviderError(ErrorClass.UNAVAILABLE, "Native Doris metadata requires a DIRECT_ONLY Doris resolver")
        return self._execute(provider, "", False, None, lambda _provider, _catalog: call(provider))

    def list_catalogs(self) -> MetadataResult[list]:
        if self.config.mode == FallbackStrategy.DIRECT_ONLY:
            return self._execute_direct_catalogs(False, None, None)
        if self.config.mode == FallbackStrategy.GRAVITINO_ONLY:
            return self._execute(
                self.gravitino_provider,
                "",
                False,
                None,
                lambda provider, _: sorted(provider.list_catalogs(), key=lambda item: item.name),
            )
        try:
            result = self._execute(
                self.gravitino_provider,
                self.logical_catalog,
                False,
                None,
                self._bound_gravitino_catalog,
            )
            return result
        except Exception as error:
            primary_error = classify_error(error)
        if not primary_error.error_class.allows_fallback:
            raise primary_error
        return self._execute_direct_catalogs(
            True,
            f"{primary_error.error_class.value}: Gravitino metadata request failed",
            primary_error,
        )

    def list_schemas(self, catalog: str, include_system_schemas: bool = True) -> MetadataResult[list]:
        return self._resolve(
            catalog,
            lambda provider, effective: sorted(
                provider.list_schemas(effective, include_system_schemas),
                key=lambda item: item.name,
            ),
        )

    def list_database_privileges(self, catalog: str) -> MetadataResult[list[DatabasePrivilegeMetadata]]:
        def load(provider: MetadataProvider, effective: str) -> list[DatabasePrivilegeMetadata]:
            values = provider.list_database_privileges(effective)
            return sorted(
                (
                    DatabasePrivilegeMetadata(
                        catalog,
                        value.name,
                        value.can_select,
                        value.can_insert,
                        value.can_update,
                        value.can_delete,
                        value.can_create_table,
                        value.can_create_distributed_table,
                    )
                    for value in values
                ),
                key=lambda item: item.name,
            )

        return self._resolve(catalog, load)

    def list_tables(self, catalog: str, schema: str) -> MetadataResult[list]:
        return self._resolve(
            catalog,
            lambda provider, effective: sorted(
                provider.list_tables(effective, schema),
                key=lambda item: item.name,
            ),
        )

    def load_table(self, catalog: str, schema: str, table: str) -> MetadataResult:
        return self._resolve(
            catalog,
            lambda provider, effective: provider.load_table(effective, schema, table),
        )

    def list_columns(self, catalog: str, schema: str, table: str) -> MetadataResult[list]:
        return self._resolve(
            catalog,
            lambda provider, effective: sorted(
                provider.list_columns(effective, schema, table),
                key=lambda item: (item.ordinal_position, item.name),
            ),
        )

    def get_catalog_properties(self, catalog: str) -> MetadataResult[dict[str, str]]:
        return self._resolve(
            catalog,
            lambda provider, effective: provider.get_catalog_properties(effective),
        )

    def list_partitions(
        self,
        catalog: str,
        schema: str,
        table: str,
        max_partitions: int,
    ) -> MetadataResult[list]:
        if max_partitions <= 0:
            raise MetadataProviderError(ErrorClass.INVALID_REQUEST, "max_partitions must be greater than zero")
        if self.config.mode != FallbackStrategy.GRAVITINO_ONLY and catalog != self.logical_catalog:
            raise MetadataProviderError(
                ErrorClass.NOT_FOUND,
                f"catalog '{catalog}' is not bound to resolver catalog '{self.logical_catalog}'",
            )
        if self.config.mode == FallbackStrategy.DIRECT_ONLY:
            provider = self.direct_provider
            effective_catalog = self.logical_catalog
        else:
            provider = self.gravitino_provider
            effective_catalog = catalog
        return self._execute(
            provider,
            effective_catalog,
            False,
            None,
            lambda selected, effective: sorted(
                selected.list_partitions(effective, schema, table, max_partitions),
                key=lambda item: item.name,
            ),
        )

    def _resolve(self, catalog: str, call: Callable[[MetadataProvider, str], T]) -> MetadataResult[T]:
        if self.config.mode != FallbackStrategy.GRAVITINO_ONLY and catalog != self.logical_catalog:
            raise MetadataProviderError(
                ErrorClass.NOT_FOUND,
                f"catalog '{catalog}' is not bound to resolver catalog '{self.logical_catalog}'",
            )
        if self.config.mode == FallbackStrategy.DIRECT_ONLY:
            return self._execute(self.direct_provider, self.logical_catalog, False, None, call)
        try:
            return self._execute(self.gravitino_provider, catalog, False, None, call)
        except Exception as error:
            primary_error = classify_error(error)
        if self.config.mode != FallbackStrategy.GRAVITINO_THEN_DIRECT or not primary_error.error_class.allows_fallback:
            raise primary_error
        try:
            return self._execute(
                self.direct_provider,
                self.logical_catalog,
                True,
                f"{primary_error.error_class.value}: Gravitino metadata request failed",
                call,
            )
        except Exception as error:
            raise self._combined_failure(primary_error, classify_error(error)) from error

    def _bound_gravitino_catalog(self, provider: MetadataProvider, catalog: str) -> list:
        from .direct import GravitinoMetadataProvider

        if isinstance(provider, GravitinoMetadataProvider):
            from dataclasses import replace

            return [replace(value, name=self.logical_catalog) for value in provider.list_bound_catalog(catalog)]
        match = next((value for value in provider.list_catalogs() if value.name == catalog), None)
        if match is None:
            raise MetadataProviderError(ErrorClass.NOT_FOUND, f"Gravitino catalog '{catalog}' does not exist")
        from dataclasses import replace

        return [replace(match, name=self.logical_catalog)]

    def _execute_direct_catalogs(
        self,
        fallback: bool,
        reason: str | None,
        primary_error: MetadataProviderError | None,
    ) -> MetadataResult[list]:
        try:
            return self._execute(
                self.direct_provider,
                self.logical_catalog,
                fallback,
                reason,
                self._one_direct_catalog,
            )
        except Exception as error:
            if primary_error is None:
                raise
            raise self._combined_failure(primary_error, classify_error(error)) from error

    def _one_direct_catalog(self, provider: MetadataProvider, catalog: str) -> list:
        values = provider.list_catalogs()
        if len(values) != 1 or values[0].name != catalog:
            raise MetadataProviderError(
                ErrorClass.MAPPING,
                f"direct provider must return exactly logical catalog '{catalog}'",
            )
        return values

    @staticmethod
    def _execute(
        provider: MetadataProvider | None,
        catalog: str,
        fallback: bool,
        fallback_reason: str | None,
        call: Callable[[MetadataProvider, str], T],
    ) -> MetadataResult[T]:
        if provider is None:
            _invalid_config("metadata provider is not configured")
        try:
            value = call(provider, catalog)
        except Exception as error:
            raise classify_error(error) from error
        return MetadataResult(value, provider.source, fallback, fallback_reason)

    @staticmethod
    def _combined_failure(
        primary_error: MetadataProviderError,
        direct_error: MetadataProviderError,
    ) -> MetadataProviderError:
        combined = MetadataProviderError(
            direct_error.error_class,
            f"Gravitino metadata failed ({primary_error.error_class.value}): {_safe_error_message(primary_error)}; "
            f"direct metadata failed ({direct_error.error_class.value}): {_safe_error_message(direct_error)}",
        )
        combined.primary_error = primary_error
        combined.direct_error = direct_error
        return combined

    def close(self) -> None:
        if self._closed:
            return
        seen: set[int] = set()
        first_error: Exception | None = None
        try:
            for provider in (self.gravitino_provider, self.direct_provider):
                if provider is None or id(provider) in seen:
                    continue
                seen.add(id(provider))
                try:
                    provider.close()
                except Exception as error:
                    if first_error is None:
                        first_error = error
        finally:
            self._closed = True
        if first_error is not None:
            raise first_error
