"""Exact-version Gravitino infrastructure for real metadata routing IT."""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

import docker

from tests.integration.doris_container import DorisEndpoint
from tests.integration.it_versions import IT_VERSIONS

logger = logging.getLogger(__name__)

GRAVITINO_PORT = 8090


@dataclass(frozen=True)
class GravitinoEndpoint:
    host: str
    port: int
    metalake: str = "it_test_metalake"


class GravitinoEnvironment:
    def __init__(self, startup_timeout: float = 90.0) -> None:
        self.startup_timeout = startup_timeout
        self._client = None
        self._container = None

    def start(self, doris: DorisEndpoint) -> GravitinoEndpoint:
        try:
            self._client = docker.from_env()
            self._client.ping()
            self._container = self._client.containers.run(
                IT_VERSIONS.image("gravitino"),
                detach=True,
                ports={f"{GRAVITINO_PORT}/tcp": None},
                extra_hosts={"host.docker.internal": "host-gateway"},
            )
            endpoint = GravitinoEndpoint("127.0.0.1", self._mapped_port(self._container, GRAVITINO_PORT))
            self._wait_ready(endpoint)
            expected_jar = f"/root/gravitino/libs/gravitino-server-{IT_VERSIONS.version('gravitino')}.jar"
            result = self._container.exec_run(["test", "-f", expected_jar])
            if result.exit_code != 0:
                raise RuntimeError(f"Gravitino runtime distribution lacks {expected_jar}")
            self._create_metalake(endpoint)
            self._register_doris(endpoint, doris)
            logger.info("Gravitino IT ready: version=%s", IT_VERSIONS.version("gravitino"))
            return endpoint
        except Exception:
            self.close()
            raise

    def stop_service(self) -> None:
        if self._container is not None:
            self._container.stop(timeout=10)

    def close(self) -> None:
        if self._container is not None:
            self._save_logs(self._container)
            try:
                self._container.remove(force=True)
            except Exception:
                logger.exception("Failed to remove owned Gravitino IT container")
        self._container = None
        if self._client is not None:
            self._client.close()
        self._client = None

    def _wait_ready(self, endpoint: GravitinoEndpoint) -> None:
        deadline = time.monotonic() + self.startup_timeout
        last_error = None
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(
                    f"http://{endpoint.host}:{endpoint.port}/api/metalakes", timeout=3
                ) as response:
                    if response.status == 200:
                        return
            except Exception as error:
                last_error = error
            time.sleep(1)
        raise RuntimeError(f"Gravitino did not become ready: {last_error}")

    def _create_metalake(self, endpoint: GravitinoEndpoint) -> None:
        self._post(
            f"http://{endpoint.host}:{endpoint.port}/api/metalakes",
            {"name": endpoint.metalake, "comment": "Python IT metalake"},
        )

    def _register_doris(self, endpoint: GravitinoEndpoint, doris: DorisEndpoint) -> None:
        self._post(
            f"http://{endpoint.host}:{endpoint.port}/api/metalakes/{endpoint.metalake}/catalogs",
            {
                "name": "doris",
                "type": "RELATIONAL",
                "provider": "jdbc-doris",
                "comment": "Python IT Doris catalog",
                "properties": {
                    "jdbc-url": f"jdbc:mysql://host.docker.internal:{doris.port}",
                    "jdbc-driver": "com.mysql.cj.jdbc.Driver",
                    "jdbc-user": doris.username,
                    "jdbc-password": doris.password,
                },
            },
        )

    @staticmethod
    def _post(url: str, body: dict) -> None:
        request = urllib.request.Request(
            url,
            data=json.dumps(body).encode("utf-8"),
            method="POST",
            headers={
                "Content-Type": "application/json",
                "Accept": "application/vnd.gravitino.v1+json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                if response.status != 200:
                    raise RuntimeError(f"POST {url} returned {response.status}")
        except urllib.error.HTTPError as error:
            detail = error.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"POST {url} failed with {error.code}: {detail}") from error

    @staticmethod
    def _mapped_port(container, port: int) -> int:
        container.reload()
        mapping = container.attrs["NetworkSettings"]["Ports"][f"{port}/tcp"]
        return int(mapping[0]["HostPort"])

    @staticmethod
    def _save_logs(container) -> None:
        try:
            directory = Path(os.getenv("UQ_IT_LOG_DIR", "/tmp/unified-query-it-logs"))
            directory.mkdir(parents=True, exist_ok=True)
            (directory / "python-gravitino.log").write_bytes(container.logs())
        except Exception:
            logger.exception("Failed to save Gravitino logs")


__all__ = ["GravitinoEndpoint", "GravitinoEnvironment"]
