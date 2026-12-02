"""
Configuration management.
Application settings use pydantic-settings.
"""

from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Locate the project root (the python/ directory).
PROJECT_ROOT = Path(__file__).parent.parent.parent
ENV_FILE = PROJECT_ROOT / ".env"


class DorisConfig(BaseSettings):
    """
    Doris connection configuration.

    Defaults match src/main/resources/doris.properties.
    """

    host: str = Field(default="127.0.0.1", description="Doris host")
    port: int = Field(default=9030, description="Doris port")
    username: str = Field(default="root", description="Doris username")
    password: str = Field(default="", description="Doris password")
    database: str = Field(default="test", description="Default database")

    model_config = SettingsConfigDict(
        env_prefix="DORIS_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @classmethod
    def from_env_file(cls, env_file: str, **kwargs):
        """Load configuration from the specified .env file."""
        return cls(_env_file=env_file, **kwargs)

    @property
    def pool_key(self) -> tuple:
        """Connection-pool key for instance and identity isolation."""
        return (self.host, self.port, self.database, self.username)


class ClickHouseConfig(BaseSettings):
    """
    ClickHouse connection configuration.

    Supported protocols:
    - http / clickhouse: HTTP (port 8123) using clickhouse-connect
    - mysql: MySQL wire protocol (port 9004) using mysql.connector
    - native / tcp: native TCP (port 9000) using clickhouse-driver

    Unknown protocols raise ValueError on first use.

    Defaults match src/main/resources/clickhouse.properties.
    """

    host: str = Field(default="127.0.0.1", description="ClickHouse host")
    port: int = Field(default=8123, description="ClickHouse port")
    username: str = Field(default="clickhouse", description="ClickHouse username")
    password: str = Field(default="", description="ClickHouse password")
    database: str = Field(default="default", description="Default database")
    protocol: str = Field(default="http", description="Protocol: http/clickhouse / mysql / native / tcp")

    model_config = SettingsConfigDict(
        env_prefix="CLICKHOUSE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @classmethod
    def from_env_file(cls, env_file: str, **kwargs):
        """Load configuration from the specified .env file."""
        return cls(_env_file=env_file, **kwargs)

    @property
    def _normalized_protocol(self) -> str:
        """Normalize aliases and reject unknown protocols.

        Normalizing aliases prevents duplicate pools for one protocol:
        http/clickhouse -> http; native/tcp -> native; mysql is unchanged.
        """
        protocol = self.protocol.strip().lower()
        if protocol in ("http", "clickhouse"):
            return "http"
        if protocol in ("native", "tcp"):
            return "native"
        if protocol == "mysql":
            return "mysql"
        raise ValueError(
            f"Unsupported ClickHouse protocol: '{self.protocol}'. "
            f"Options: http/clickhouse (HTTP, 8123), mysql (9004), native/tcp (native TCP, 9000)"
        )

    @property
    def is_http_protocol(self) -> bool:
        """Whether the HTTP protocol is used."""
        return self._normalized_protocol == "http"

    @property
    def is_mysql_protocol(self) -> bool:
        """Whether the MySQL wire protocol is used."""
        return self._normalized_protocol == "mysql"

    @property
    def is_native_protocol(self) -> bool:
        """Whether the native TCP protocol is used."""
        return self._normalized_protocol == "native"

    @property
    def pool_key(self) -> tuple:
        """Connection-pool key for instance isolation.

        Includes protocol and username so different protocols or identities
        at the same address do not share a pool.
        """
        return (
            self.host,
            self.port,
            self.database,
            self._normalized_protocol,
            self.username,
        )


class MySQLConfig(BaseSettings):
    """MySQL connection configuration."""

    host: str = Field(default="127.0.0.1", description="MySQL host")
    port: int = Field(default=3306, ge=1, le=65535, description="MySQL port")
    username: str = Field(default="root", description="MySQL username")
    password: str = Field(default="", description="MySQL password")
    database: str = Field(default="test", min_length=1, description="Default database")
    ssl_mode: Literal["DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY"] = Field(
        default="PREFERRED", description="MySQL SSL mode"
    )
    ssl_ca: str | None = Field(default=None)
    ssl_cert: str | None = Field(default=None)
    ssl_key: str | None = Field(default=None)
    connect_timeout: int = Field(default=10, ge=0, description="Connect timeout in seconds")
    read_timeout: int = Field(default=0, ge=0, description="Socket read timeout in seconds")
    write_timeout: int = Field(default=0, ge=0, description="Socket write timeout in seconds")
    charset: str = Field(default="utf8mb4", min_length=1)
    autocommit: bool = Field(default=False)

    model_config = SettingsConfigDict(
        env_prefix="MYSQL_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @field_validator("ssl_mode", mode="before")
    @classmethod
    def normalize_ssl_mode(cls, value):
        return str(value).strip().upper()

    @classmethod
    def from_env_file(cls, env_file: str, **kwargs):
        return cls(_env_file=env_file, **kwargs)

    @property
    def pool_key(self) -> tuple:
        return (
            self.host,
            self.port,
            self.database,
            self.username,
            self.ssl_mode,
            self.ssl_ca,
            self.ssl_cert,
            self.ssl_key,
        )

    @property
    def connection_kwargs(self) -> dict:
        kwargs = {
            "charset": self.charset,
            "connection_timeout": self.connect_timeout,
            "ssl_disabled": self.ssl_mode == "DISABLED",
            "require_tls": self.ssl_mode in ("REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY"),
        }
        if self.read_timeout > 0:
            kwargs["read_timeout"] = self.read_timeout
        if self.write_timeout > 0:
            kwargs["write_timeout"] = self.write_timeout
        if self.ssl_mode in ("VERIFY_CA", "VERIFY_IDENTITY"):
            kwargs["ssl_verify_cert"] = True
        if self.ssl_mode == "VERIFY_IDENTITY":
            kwargs["ssl_verify_identity"] = True
        optional = {
            "ssl_ca": self.ssl_ca,
            "ssl_cert": self.ssl_cert,
            "ssl_key": self.ssl_key,
        }
        kwargs.update({key: value for key, value in optional.items() if value})
        return kwargs


class PostgreSQLConfig(BaseSettings):
    """PostgreSQL connection configuration."""

    host: str = Field(default="127.0.0.1", description="PostgreSQL host")
    port: int = Field(default=5432, ge=1, le=65535, description="PostgreSQL port")
    username: str = Field(default="postgres", description="PostgreSQL username")
    password: str = Field(default="", description="PostgreSQL password")
    database: str = Field(default="postgres", min_length=1, description="Database name")
    schema_name: str = Field(
        default="public",
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z_][A-Za-z0-9_]*$",
        validation_alias="POSTGRESQL_SCHEMA",
        description="Default PostgreSQL schema",
    )
    ssl_mode: Literal["disable", "allow", "prefer", "require", "verify-ca", "verify-full"] = Field(
        default="disable", description="PostgreSQL SSL mode"
    )
    connect_timeout: int = Field(default=10, ge=0, description="Connect timeout in seconds")
    statement_timeout_ms: int = Field(default=0, ge=0, description="Statement timeout in milliseconds")
    application_name: str = Field(default="unified-query", min_length=1)
    ssl_root_cert: str | None = Field(default=None)
    ssl_cert: str | None = Field(default=None)
    ssl_key: str | None = Field(default=None)

    model_config = SettingsConfigDict(
        env_prefix="POSTGRESQL_",
        env_file=".env",
        env_file_encoding="utf-8",
        populate_by_name=True,
        extra="ignore",
    )

    @field_validator("ssl_mode", mode="before")
    @classmethod
    def normalize_ssl_mode(cls, value):
        return str(value).strip().lower()

    @classmethod
    def from_env_file(cls, env_file: str, **kwargs):
        return cls(_env_file=env_file, **kwargs)

    @property
    def pool_key(self) -> tuple:
        return (
            self.host,
            self.port,
            self.database,
            self.schema_name,
            self.username,
            self.ssl_mode,
            self.ssl_root_cert,
            self.ssl_cert,
            self.ssl_key,
        )

    @property
    def connection_kwargs(self) -> dict:
        options = [f"-c search_path={self.schema_name}"]
        if self.statement_timeout_ms > 0:
            options.append(f"-c statement_timeout={self.statement_timeout_ms}")
        kwargs = {
            "host": self.host,
            "port": self.port,
            "user": self.username,
            "password": self.password,
            "dbname": self.database,
            "sslmode": self.ssl_mode,
            "connect_timeout": self.connect_timeout,
            "application_name": self.application_name,
            "options": " ".join(options),
        }
        optional = {
            "sslrootcert": self.ssl_root_cert,
            "sslcert": self.ssl_cert,
            "sslkey": self.ssl_key,
        }
        kwargs.update({key: value for key, value in optional.items() if value})
        return kwargs


class HiveConfig(BaseSettings):
    """HiveServer2 configuration for the optional Impyla connector.

    ``PLAIN`` means that the client submits a username and password. HiveServer2
    decides whether LDAP, CUSTOM, PAM or NONE validates those credentials.
    ``NOSASL`` is the only separate unauthenticated transport and is never used
    as an automatic fallback.
    """

    host: str = Field(default="127.0.0.1", min_length=1)
    port: int = Field(default=10000, ge=1, le=65535)
    username: str = Field(default="hive")
    password: str = Field(default="")
    database: str = Field(default="default", min_length=1, pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")
    auth_mechanism: str = Field(default="NOSASL", pattern=r"^(NOSASL|PLAIN)$")
    transport_mode: str = Field(default="binary", pattern=r"^(binary|http)$")
    http_path: str = Field(default="cliservice", min_length=1)
    use_ssl: bool = False
    ca_cert: str | None = None
    verify_cert: bool = True
    connect_timeout: int = Field(default=10, ge=0)
    query_timeout: int = Field(default=0, ge=0)
    fetch_size: int = Field(default=1000, ge=0)

    model_config = SettingsConfigDict(
        env_prefix="HIVE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @field_validator("auth_mechanism", mode="before")
    @classmethod
    def normalize_auth_mechanism(cls, value):
        return str(value).strip().upper()

    @field_validator("transport_mode", mode="before")
    @classmethod
    def normalize_transport_mode(cls, value):
        return str(value).strip().lower()

    @field_validator("ca_cert", mode="before")
    @classmethod
    def normalize_ca_cert(cls, value):
        if value is None:
            return None
        normalized = str(value).strip()
        return normalized or None

    @model_validator(mode="after")
    def validate_tls_configuration(self):
        if self.ca_cert and not self.use_ssl:
            raise ValueError("Hive ca_cert requires use_ssl=true")
        return self

    @classmethod
    def from_env_file(cls, env_file: str, **kwargs):
        return cls(_env_file=env_file, **kwargs)

    @property
    def pool_key(self) -> tuple:
        return (
            self.host,
            self.port,
            self.database,
            self.auth_mechanism,
            self.username,
            self.transport_mode,
            self.http_path if self.transport_mode == "http" else None,
            self.use_ssl,
            self.ca_cert,
            self.verify_cert,
        )

    @property
    def connection_kwargs(self) -> dict:
        kwargs = {
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "auth_mechanism": self.auth_mechanism,
            "user": self.username or None,
            "password": self.password or None,
            "timeout": self.connect_timeout,
            "use_ssl": self.use_ssl,
            "verify_cert": self.verify_cert,
            "use_http_transport": self.transport_mode == "http",
        }
        if self.ca_cert:
            kwargs["ca_cert"] = self.ca_cert
        if self.transport_mode == "http":
            kwargs["http_path"] = self.http_path
        return kwargs


class Settings(BaseSettings):
    """Application configuration."""

    app_name: str = "Unified Query API"
    app_version: str = "0.1.0"
    debug: bool = Field(default=False, description="Debug mode")

    # Database configuration
    doris: DorisConfig = Field(default_factory=DorisConfig)
    clickhouse: ClickHouseConfig = Field(default_factory=ClickHouseConfig)
    mysql: MySQLConfig = Field(default_factory=MySQLConfig)
    postgresql: PostgreSQLConfig = Field(default_factory=PostgreSQLConfig)
    hive: HiveConfig = Field(default_factory=HiveConfig)

    model_config = SettingsConfigDict(
        env_file=str(ENV_FILE),
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        case_sensitive=False,
        extra="ignore",
    )


class GravitinoConfig(BaseSettings):
    """
    Gravitino service configuration.

    Supply values through .env, environment variables, or constructor arguments.
    """

    host: str = Field(default="", description="Gravitino service host")
    port: int = Field(default=0, description="Gravitino service port")
    metalake: str = Field(description="Default metalake name")
    username: str = Field(default="", description="Gravitino username (optional)")
    password: str = Field(default="", description="Gravitino password (optional)")
    http_timeout_seconds: int = Field(default=10, ge=0, description="Gravitino HTTP request timeout in seconds")
    uri: str | None = Field(default=None, description="Optional full Gravitino HTTP(S) URI")

    model_config = SettingsConfigDict(
        env_prefix="GRAVITINO_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @property
    def server_uri(self) -> str:
        """Return the full server URI."""
        if self.uri and self.uri.strip():
            return self.uri.strip()
        return f"http://{self.host}:{self.port}"

    @model_validator(mode="after")
    def validate_endpoint(self):
        configured_uri = (self.uri or "").strip()
        if configured_uri:
            try:
                parsed = urlsplit(configured_uri)
                hostname = parsed.hostname
                port = parsed.port
            except ValueError as error:
                raise ValueError("Gravitino endpoint URI is invalid") from error
            if (
                parsed.scheme.lower() not in {"http", "https"}
                or not hostname
                or parsed.netloc.endswith(":")
                or parsed.username is not None
                or parsed.password is not None
                or parsed.query
                or parsed.fragment
            ):
                raise ValueError(
                    "Gravitino endpoint URI must be an absolute HTTP(S) URI "
                    "without userinfo, query or fragment"
                )
            if port is not None and not 1 <= port <= 65535:
                raise ValueError("Gravitino endpoint URI port must be between 1 and 65535")
            return self
        if not self.host.strip():
            raise ValueError("Gravitino host must not be empty")
        if not 1 <= self.port <= 65535:
            raise ValueError("Gravitino port must be between 1 and 65535")
        return self

    @classmethod
    def from_env_file(cls, env_file: str, **kwargs):
        """Load configuration from the specified .env file."""
        return cls(_env_file=env_file, **kwargs)


class CatalogPrivilegeConfig(BaseSettings):
    """
    Catalog privilege service configuration.

    Supply values through .env, environment variables, or constructor arguments.
    Environment variables: CATALOG_PRIVILEGE_URL and CATALOG_PRIVILEGE_ACCESS_TOKEN.

    Example:
        config = CatalogPrivilegeConfig()
        client = CatalogPrivilegeClient(config)
    """

    url: str = Field(description="Privilege service URL")
    access_token: str = Field(default="", description="Access token (optional)")

    model_config = SettingsConfigDict(
        env_prefix="CATALOG_PRIVILEGE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @classmethod
    def from_env_file(cls, env_file: str, **kwargs):
        """Load configuration from the specified .env file."""
        return cls(_env_file=env_file, **kwargs)


# Global configuration instance.
settings = Settings()
