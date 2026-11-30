"""Self-contained MySQL and PostgreSQL infrastructure for Python IT."""

from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path

import docker
import mysql.connector
from docker.errors import DockerException
from testcontainers.core.container import DockerContainer

from tests.integration.it_versions import IT_VERSIONS

logger = logging.getLogger(__name__)

MYSQL_IMAGE = IT_VERSIONS.image("mysql")
POSTGRESQL_IMAGE = IT_VERSIONS.image("postgresql")
MYSQL_PORT = 3306
POSTGRESQL_PORT = 5432
DATABASE = "unified_query_test"
USERNAME = "unified_query"
MYSQL_PASSWORD = "unified-query-mysql-it"
POSTGRESQL_PASSWORD = "unified-query-postgresql-it"


@dataclass(frozen=True)
class RelationalEndpoint:
    host: str
    port: int
    username: str
    password: str
    database: str = DATABASE


@dataclass(frozen=True)
class RelationalEndpoints:
    mysql: RelationalEndpoint
    postgresql: RelationalEndpoint


class RelationalEnvironment:
    """Own exactly the two containers required by Python relational IT."""

    def __init__(self, startup_timeout: float = 90.0) -> None:
        self.startup_timeout = startup_timeout
        self._mysql: DockerContainer | None = None
        self._postgresql: DockerContainer | None = None

    def start(self) -> RelationalEndpoints:
        self._assert_docker_available()
        self._mysql = (
            DockerContainer(MYSQL_IMAGE)
            .with_exposed_ports(MYSQL_PORT)
            .with_env("MYSQL_ROOT_PASSWORD", "unified-query-root-it")
            .with_env("MYSQL_DATABASE", DATABASE)
            .with_env("MYSQL_USER", USERNAME)
            .with_env("MYSQL_PASSWORD", MYSQL_PASSWORD)
        )
        self._postgresql = (
            DockerContainer(POSTGRESQL_IMAGE)
            .with_exposed_ports(POSTGRESQL_PORT)
            .with_env("POSTGRES_DB", DATABASE)
            .with_env("POSTGRES_USER", USERNAME)
            .with_env("POSTGRES_PASSWORD", POSTGRESQL_PASSWORD)
        )
        try:
            self._mysql.start()
            self._postgresql.start()
            endpoints = RelationalEndpoints(
                mysql=RelationalEndpoint(
                    self._mysql.get_container_host_ip(),
                    int(self._mysql.get_exposed_port(MYSQL_PORT)),
                    USERNAME,
                    MYSQL_PASSWORD,
                ),
                postgresql=RelationalEndpoint(
                    self._postgresql.get_container_host_ip(),
                    int(self._postgresql.get_exposed_port(POSTGRESQL_PORT)),
                    USERNAME,
                    POSTGRESQL_PASSWORD,
                ),
            )
            self._wait_mysql(endpoints.mysql)
            self._wait_postgresql(endpoints.postgresql)
            return endpoints
        except Exception:
            self.stop()
            raise

    def stop(self) -> None:
        for name, container in (
            ("mysql", self._mysql),
            ("postgresql", self._postgresql),
        ):
            if container is None:
                continue
            self._save_logs(name, container)
            try:
                container.stop()
            except Exception:
                logger.exception("Failed to stop %s IT container", name)
        self._mysql = None
        self._postgresql = None

    def _wait_mysql(self, endpoint: RelationalEndpoint) -> None:
        self._wait(
            "MySQL",
            lambda: self._check_mysql(endpoint),
            IT_VERSIONS.version("mysql"),
        )

    @staticmethod
    def _check_mysql(endpoint: RelationalEndpoint) -> str:
        conn = mysql.connector.connect(
            host=endpoint.host,
            port=endpoint.port,
            user=endpoint.username,
            password=endpoint.password,
            database=endpoint.database,
            connection_timeout=2,
            ssl_disabled=False,
        )
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT VERSION()")
            return cursor.fetchone()[0]
        finally:
            conn.close()

    def _wait_postgresql(self, endpoint: RelationalEndpoint) -> None:
        def check() -> str:
            import psycopg

            with psycopg.connect(
                host=endpoint.host,
                port=endpoint.port,
                user=endpoint.username,
                password=endpoint.password,
                dbname=endpoint.database,
                connect_timeout=2,
                sslmode="disable",
            ) as conn:
                return conn.execute("SELECT VERSION()").fetchone()[0]

        self._wait("PostgreSQL", check, IT_VERSIONS.version("postgresql"))

    def _wait(self, service: str, check, expected_version: str) -> None:
        deadline = time.monotonic() + self.startup_timeout
        last_error = None
        while time.monotonic() < deadline:
            try:
                version = check()
                if expected_version not in version:
                    raise RuntimeError(f"{service} runtime version {version!r} does not match {expected_version}")
                logger.info("%s IT container ready: version=%s", service, version)
                return
            except Exception as exc:
                last_error = exc
                time.sleep(0.5)
        raise RuntimeError(
            f"{service} did not become ready within {self.startup_timeout:.0f}s; last error: {last_error}"
        )

    @staticmethod
    def _assert_docker_available() -> None:
        client = None
        try:
            client = docker.from_env()
            client.ping()
        except DockerException:
            raise
        except Exception as exc:
            raise DockerException(f"Docker daemon is unavailable: {exc}") from exc
        finally:
            if client is not None:
                client.close()

    @staticmethod
    def _save_logs(name: str, container: DockerContainer) -> None:
        try:
            log_dir = Path(os.getenv("UQ_IT_LOG_DIR", "/tmp/unified-query-it-logs"))
            log_dir.mkdir(parents=True, exist_ok=True)
            raw = container.get_wrapped_container().logs(stdout=True, stderr=True)
            (log_dir / f"python-{name}.log").write_bytes(raw)
        except Exception:
            logger.exception("Failed to save %s container log", name)


def relational_it_required() -> bool:
    value = os.getenv("UQ_RELATIONAL_IT_REQUIRED", "").strip().lower()
    return value in {"1", "true", "yes"} or os.getenv("CI", "").lower() == "true"
