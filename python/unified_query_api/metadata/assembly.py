"""Configuration-driven metadata resolver factory using existing connectors."""

from __future__ import annotations

from dataclasses import replace

from ..connectors.clickhouse_metadata import ClickHouseMetadataClient
from ..connectors.doris import DorisConnector
from ..connectors.gravitino_client import GravitinoClient
from ..connectors.hive import HiveConnector
from ..connectors.mysql import MysqlConnector
from ..connectors.postgresql import PostgresConnector
from ..core.config import (
    ClickHouseConfig,
    DorisConfig,
    GravitinoConfig,
    HiveConfig,
    MySQLConfig,
    PostgreSQLConfig,
)
from ..core.connection_pools import ConnectionPools
from .direct import ClickHouseMetadataProvider, GravitinoMetadataProvider, SqlMetadataProvider
from .hs2 import HiveServer2MetadataProvider
from .models import DatabasePrivilegeMetadata, MetadataSource
from .provider import MetadataProvider
from .resolver import (
    DirectMetadataConfig,
    FallbackStrategy,
    MetadataResolver,
    ResolverConfig,
    _canonical_engine,
    _validate_config,
)


def new_resolver(config: ResolverConfig) -> MetadataResolver:
    """Create a resolver that owns all direct pools opened from structured config."""
    _validate_config(config)

    primary = None
    if config.mode != FallbackStrategy.DIRECT_ONLY:
        gravitino = config.gravitino
        connection = gravitino.connection
        primary = GravitinoMetadataProvider(
            GravitinoClient(
                GravitinoConfig(
                    host=connection.host,
                    port=connection.port,
                    metalake=gravitino.metalake,
                    username=connection.username,
                    password=connection.password,
                    http_timeout_seconds=connection.http_timeout_seconds,
                    uri=connection.uri,
                )
            )
        )

    direct = None
    try:
        if config.mode != FallbackStrategy.GRAVITINO_ONLY:
            direct = _direct_provider(config.direct)
        return MetadataResolver(config, primary, direct)
    except Exception:
        for provider in (direct, primary):
            if provider is None:
                continue
            try:
                provider.close()
            except Exception:
                pass
        raise


def _assemble(
    config: ResolverConfig,
    gravitino_provider: MetadataProvider | None,
    direct_provider: MetadataProvider | None,
) -> MetadataResolver:
    """Internal provider seam used by unit tests."""
    _validate_config(config)
    return MetadataResolver(config, gravitino_provider, direct_provider)


def _direct_provider(config: DirectMetadataConfig) -> MetadataProvider:
    normalized = _normalize_direct(config)
    pools = ConnectionPools()
    try:
        if normalized.engine == "clickhouse":
            engine_config = ClickHouseConfig(
                host=normalized.host,
                port=normalized.port,
                username=normalized.username,
                password=normalized.password,
                database=normalized.database,
                protocol="native",
            )
            delegate = ClickHouseMetadataProvider(
                ClickHouseMetadataClient(engine_config, pools),
                normalized.catalog,
            )
        elif normalized.engine == "doris":
            engine_config = DorisConfig(
                host=normalized.host,
                port=normalized.port,
                username=normalized.username,
                password=normalized.password,
                database=normalized.database,
            )
            delegate = SqlMetadataProvider(
                DorisConnector(engine_config, pools),
                "doris-instance",
                normalized.catalog,
            )
        elif normalized.engine == "mysql":
            engine_config = MySQLConfig(
                host=normalized.host,
                port=normalized.port,
                username=normalized.username,
                password=normalized.password,
                database=normalized.database,
            )
            delegate = SqlMetadataProvider(
                MysqlConnector(engine_config, pools),
                "mysql-instance",
                normalized.catalog,
            )
        elif normalized.engine == "postgresql":
            engine_config = PostgreSQLConfig(
                host=normalized.host,
                port=normalized.port,
                username=normalized.username,
                password=normalized.password,
                database=normalized.database,
            )
            delegate = SqlMetadataProvider(
                PostgresConnector(engine_config, pools),
                "postgresql-database",
                normalized.catalog,
            )
        else:
            engine_config = HiveConfig(
                host=normalized.host,
                port=normalized.port,
                username=normalized.username,
                password=normalized.password,
                database=normalized.database,
                auth_mechanism=normalized.auth_mechanism or ("PLAIN" if normalized.username else "NOSASL"),
                transport_mode=normalized.transport_mode or "binary",
                http_path=normalized.http_path or "cliservice",
                connect_timeout=normalized.connect_timeout if normalized.connect_timeout is not None else 10,
                query_timeout=normalized.query_timeout if normalized.query_timeout is not None else 0,
            )
            delegate = HiveServer2MetadataProvider(
                normalized.catalog,
                HiveConnector(engine_config, pools),
            )
        return _OwnedMetadataProvider(delegate, pools)
    except Exception:
        pools.close_all_pools()
        raise


def _normalize_direct(config: DirectMetadataConfig) -> DirectMetadataConfig:
    engine = _canonical_engine(config.engine)
    ports = {
        "clickhouse": 9000,
        "doris": 9030,
        "mysql": 3306,
        "postgresql": 5432,
        "hive": 10000,
    }
    databases = {
        "clickhouse": "default",
        "doris": "information_schema",
        "mysql": "information_schema",
        "postgresql": "postgres",
        "hive": "default",
    }
    return replace(
        config,
        engine=engine,
        host=config.host.strip(),
        port=config.port or ports[engine],
        database=(config.database or "").strip() or databases[engine],
        catalog=(config.catalog or "").strip() or engine,
    )


class _OwnedMetadataProvider(MetadataProvider):
    def __init__(self, delegate: MetadataProvider, pools: ConnectionPools) -> None:
        self.delegate = delegate
        self.pools = pools
        self._closed = False

    @property
    def source(self) -> MetadataSource:
        return self.delegate.source

    @property
    def engine(self) -> str:
        return self.delegate.engine

    def list_catalogs(self):
        return self.delegate.list_catalogs()

    def list_schemas(self, catalog: str, include_system_schemas: bool = True):
        return self.delegate.list_schemas(catalog, include_system_schemas)

    def list_tables(self, catalog: str, schema: str):
        return self.delegate.list_tables(catalog, schema)

    def load_table(self, catalog: str, schema: str, table: str):
        return self.delegate.load_table(catalog, schema, table)

    def list_columns(self, catalog: str, schema: str, table: str):
        return self.delegate.list_columns(catalog, schema, table)

    def list_partitions(self, catalog: str, schema: str, table: str, max_partitions: int):
        return self.delegate.list_partitions(catalog, schema, table, max_partitions)

    def get_catalog_properties(self, catalog: str):
        return self.delegate.get_catalog_properties(catalog)

    def list_database_privileges(self, catalog: str) -> list[DatabasePrivilegeMetadata]:
        return self.delegate.list_database_privileges(catalog)

    def close(self) -> None:
        if self._closed:
            return
        first_error = None
        try:
            self.delegate.close()
        except Exception as error:
            first_error = error
        try:
            self.pools.close_all_pools()
        except Exception as error:
            if first_error is None:
                first_error = error
        self._closed = True
        if first_error is not None:
            raise first_error
