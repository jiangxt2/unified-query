"""Self-contained exact-version Doris FE/BE infrastructure for Python IT."""

from __future__ import annotations

import logging
import os
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import docker
import mysql.connector
from docker.errors import DockerException

from tests.integration.it_versions import IT_VERSIONS

logger = logging.getLogger(__name__)

DORIS_QUERY_PORT = 9030
DORIS_BE_HTTP_PORT = 8040
DORIS_BE_HEARTBEAT_PORT = 9050


@dataclass(frozen=True)
class DorisEndpoint:
    host: str
    port: int
    username: str = "root"
    password: str = ""
    database: str = "test"


class DorisEnvironment:
    """Own one Doris 3.0.6.2 FE/BE pair and verify both runtime versions."""

    def __init__(self, startup_timeout: float = 180.0) -> None:
        self.startup_timeout = startup_timeout
        self._client = None
        self._network = None
        self._fe = None
        self._be = None

    def start(self) -> DorisEndpoint:
        suffix = uuid.uuid4().hex[:12]
        fe_name = f"uq-py-doris-fe-{suffix}"
        be_name = f"uq-py-doris-be-{suffix}"
        try:
            self._client = docker.from_env()
            self._client.ping()
            self._network = self._client.networks.create(f"uq-py-doris-{suffix}")
            self._fe = self._client.containers.run(
                IT_VERSIONS.image("doris", "fe"),
                detach=True,
                name=fe_name,
                hostname=fe_name,
                network=self._network.name,
                ports={f"{DORIS_QUERY_PORT}/tcp": None},
                entrypoint=["bash", "-lc"],
                command=[
                    "echo 'enable_fqdn_mode = true' >> /opt/apache-doris/fe/conf/fe.conf; "
                    "exec /opt/apache-doris/fe/bin/start_fe.sh --console"
                ],
            )
            endpoint = DorisEndpoint("127.0.0.1", self._mapped_port(self._fe, DORIS_QUERY_PORT))
            self._wait_for_query(endpoint)
            self._be = self._client.containers.run(
                IT_VERSIONS.image("doris", "be"),
                detach=True,
                name=be_name,
                hostname=be_name,
                network=self._network.name,
                ports={f"{DORIS_BE_HTTP_PORT}/tcp": None},
                environment={"SKIP_CHECK_ULIMIT": "true"},
                entrypoint=["bash", "-lc"],
                command=[
                    "echo 'max_sys_mem_available_low_water_mark_bytes = 268435456' "
                    ">> /opt/apache-doris/be/conf/be.conf; "
                    "exec /opt/apache-doris/be/bin/start_be.sh --console"
                ],
            )
            self._wait_for_backend(endpoint, be_name)
            logger.info("Doris IT ready: version=%s", IT_VERSIONS.version("doris"))
            return endpoint
        except Exception:
            self.stop()
            raise

    def stop(self) -> None:
        for name, container in (("be", self._be), ("fe", self._fe)):
            if container is None:
                continue
            self._save_logs(name, container)
            try:
                container.remove(force=True)
            except Exception:
                logger.exception("Failed to remove owned Doris %s IT container", name)
        self._be = None
        self._fe = None
        if self._network is not None:
            try:
                self._network.remove()
            except Exception:
                logger.exception("Failed to remove owned Doris IT network")
        self._network = None
        if self._client is not None:
            self._client.close()
        self._client = None

    def _wait_for_query(self, endpoint: DorisEndpoint) -> None:
        self._wait(lambda: self._query(endpoint, "SELECT 1"), "Doris FE query port")

    def _wait_for_backend(self, endpoint: DorisEndpoint, be_name: str) -> None:
        registered = False

        def check() -> bool:
            nonlocal registered
            connection = self._connect(endpoint)
            try:
                cursor = connection.cursor(dictionary=True)
                try:
                    cursor.execute("SHOW BACKENDS")
                    backends = cursor.fetchall()
                    if not backends and not registered:
                        cursor.execute(f"ALTER SYSTEM ADD BACKEND '{be_name}:{DORIS_BE_HEARTBEAT_PORT}'")
                        registered = True
                        return False
                    alive = [
                        row
                        for row in backends
                        if str(row.get("Alive", "")).lower() == "true"
                        and self._positive_capacity(row.get("TotalCapacity", ""))
                    ]
                    if not alive:
                        return False
                    version = str(alive[0].get("Version", ""))
                    if IT_VERSIONS.version("doris") not in version:
                        raise RuntimeError(f"Doris BE runtime version {version!r} is not exact")
                    cursor.execute("SHOW FRONTENDS")
                    frontends = cursor.fetchall()
                    fe_version = str(frontends[0].get("Version", "")) if frontends else ""
                    if IT_VERSIONS.version("doris") not in fe_version:
                        raise RuntimeError(f"Doris FE runtime version {fe_version!r} is not exact")
                    cursor.execute("CREATE DATABASE IF NOT EXISTS test")
                    return True
                finally:
                    cursor.close()
            finally:
                connection.close()

        self._wait(check, "Doris BE registration")

    def _wait(self, check, service: str) -> None:
        deadline = time.monotonic() + self.startup_timeout
        last_error = None
        while time.monotonic() < deadline:
            try:
                if check():
                    return
            except Exception as error:
                last_error = error
            time.sleep(1)
        raise RuntimeError(f"{service} did not become ready: {last_error}")

    @staticmethod
    def _connect(endpoint: DorisEndpoint):
        return mysql.connector.connect(
            host=endpoint.host,
            port=endpoint.port,
            user=endpoint.username,
            password=endpoint.password,
            connection_timeout=3,
        )

    @classmethod
    def _query(cls, endpoint: DorisEndpoint, sql: str) -> bool:
        connection = cls._connect(endpoint)
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(sql)
                cursor.fetchall()
                return True
            finally:
                cursor.close()
        finally:
            connection.close()

    @staticmethod
    def _mapped_port(container, port: int) -> int:
        container.reload()
        mapping = container.attrs["NetworkSettings"]["Ports"][f"{port}/tcp"]
        return int(mapping[0]["HostPort"])

    @staticmethod
    def _positive_capacity(value) -> bool:
        try:
            return float(str(value).split()[0]) > 0
        except (IndexError, TypeError, ValueError):
            return False

    @staticmethod
    def _save_logs(name: str, container) -> None:
        try:
            directory = Path(os.getenv("UQ_IT_LOG_DIR", "/tmp/unified-query-it-logs"))
            directory.mkdir(parents=True, exist_ok=True)
            (directory / f"python-doris-{name}.log").write_bytes(container.logs())
        except Exception:
            logger.exception("Failed to save Doris %s logs", name)


__all__ = ["DockerException", "DorisEndpoint", "DorisEnvironment"]
