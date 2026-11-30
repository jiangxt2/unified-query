"""Start the repository-pinned local Kyuubi image for integration tests."""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4

import docker
from docker.errors import DockerException, ImageNotFound, NotFound

from tests.integration.it_versions import IT_VERSIONS

logger = logging.getLogger(__name__)

KYUUBI_REST_PORT = 10099
KYUUBI_DEFAULTS_FILE = "/opt/kyuubi/conf/kyuubi-defaults.conf"
STARTUP_TIMEOUT_SECONDS = 180


class KyuubiDockerEnvironment:
    """Own one local Kyuubi container, or use an explicitly supplied endpoint."""

    def __init__(self) -> None:
        self.image = IT_VERSIONS.image("kyuubi")
        self._client = None
        self._container = None
        self._uri: str | None = None

    def start(self) -> str:
        """Return the external URI or start the pinned local image and await REST readiness."""
        external_uri = os.getenv("UQ_KYUUBI_URI", "").strip()
        if external_uri:
            self._uri = external_uri
            return external_uri

        self._client = self._new_docker_client()
        try:
            image = self._client.images.get(self.image)
        except ImageNotFound as error:
            self.stop()
            raise RuntimeError(
                f"Local Kyuubi IT image {self.image!r} is missing; build or load it before running IT"
            ) from error

        architecture = image.attrs.get("Architecture")
        operating_system = image.attrs.get("Os")
        if (operating_system, architecture) != ("linux", "arm64"):
            self.stop()
            raise RuntimeError(
                f"Kyuubi IT image {self.image!r} must be linux/arm64, "
                f"found {operating_system}/{architecture}"
            )

        config_path = (
            Path(__file__).resolve().parents[3]
            / "src"
            / "test"
            / "resources"
            / "kyuubi"
            / "kyuubi-defaults.conf"
        )
        self._uri = f"http://127.0.0.1:{KYUUBI_REST_PORT}"
        try:
            self._container = self._client.containers.create(
                self.image,
                name=f"uq-kyuubi-it-{uuid4().hex}",
                ports={f"{KYUUBI_REST_PORT}/tcp": ("127.0.0.1", KYUUBI_REST_PORT)},
                volumes={
                    str(config_path): {
                        "bind": KYUUBI_DEFAULTS_FILE,
                        "mode": "ro",
                    }
                },
            )
            self._container.start()
            self._wait_until_ready()
            logger.info("Kyuubi IT container ready: image=%s uri=%s", self.image, self._uri)
            return self._uri
        except Exception as error:
            logs = ""
            if self._container is not None:
                try:
                    logs = self._container.logs(tail=80).decode("utf-8", errors="replace")
                except Exception:
                    logger.exception("Failed to collect Kyuubi IT container logs")
            try:
                self.stop()
            except Exception as cleanup_error:
                error.add_note(f"Kyuubi IT cleanup also failed: {cleanup_error!r}")
            raise RuntimeError(
                f"Kyuubi IT container did not become ready ({self.image}, {self._uri}); "
                f"last logs:\n{logs}"
            ) from error

    def stop(self) -> None:
        """Stop and remove only the container created by this environment."""
        container = self._container
        self._container = None
        cleanup_errors: list[Exception] = []
        if container is not None:
            try:
                container.stop(timeout=10)
            except Exception:
                logger.exception("Failed to stop Kyuubi IT container")
            try:
                container.remove()
            except NotFound:
                pass
            except Exception as error:
                cleanup_errors.append(error)

        client = self._client
        self._client = None
        self._uri = None
        if client is not None:
            try:
                client.close()
            except Exception as error:
                cleanup_errors.append(error)
        if cleanup_errors:
            cleanup_error = RuntimeError("Failed to fully clean up Kyuubi IT resources")
            for error in cleanup_errors:
                cleanup_error.add_note(repr(error))
            raise cleanup_error from cleanup_errors[0]

    def __enter__(self) -> str:
        return self.start()

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        try:
            self.stop()
        except Exception as cleanup_error:
            if exc_value is None:
                raise
            exc_value.add_note(f"Kyuubi IT cleanup also failed: {cleanup_error!r}")

    @staticmethod
    def _new_docker_client():
        client = None
        try:
            client = docker.from_env()
            client.ping()
            return client
        except Exception as error:
            if client is not None:
                client.close()
            raise DockerException(f"Docker daemon is unavailable: {error}") from error

    def _wait_until_ready(self) -> None:
        assert self._uri is not None
        deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                with urlopen(f"{self._uri}/api/v1/sessions", timeout=2) as response:
                    if response.status == 200:
                        return
                    last_error = RuntimeError(f"Kyuubi REST returned HTTP {response.status}")
            except Exception as error:
                last_error = error
            time.sleep(0.5)
        raise TimeoutError(
            f"Kyuubi REST did not become ready within {STARTUP_TIMEOUT_SECONDS}s: {last_error}"
        )


__all__ = ["KYUUBI_REST_PORT", "KyuubiDockerEnvironment"]
