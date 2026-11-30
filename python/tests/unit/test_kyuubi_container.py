from unittest.mock import Mock

import pytest

from tests.integration.kyuubi_container import KyuubiDockerEnvironment


def test_start_removes_container_when_startup_and_log_collection_fail(monkeypatch):
    monkeypatch.delenv("UQ_KYUUBI_URI", raising=False)
    environment = KyuubiDockerEnvironment()
    container = Mock()
    container.start.side_effect = RuntimeError("container start failed")
    container.logs.side_effect = RuntimeError("container logs unavailable")
    client = Mock()
    client.images.get.return_value.attrs = {"Os": "linux", "Architecture": "arm64"}
    client.containers.create.return_value = container
    monkeypatch.setattr(environment, "_new_docker_client", lambda: client)

    with pytest.raises(RuntimeError, match="did not become ready"):
        environment.start()

    container.stop.assert_called_once_with(timeout=10)
    container.remove.assert_called_once_with()
    client.close.assert_called_once_with()


def test_stop_reports_container_removal_failure():
    environment = KyuubiDockerEnvironment()
    container = Mock()
    container.remove.side_effect = RuntimeError("container remove failed")
    client = Mock()
    environment._container = container
    environment._client = client

    with pytest.raises(RuntimeError, match="fully clean up"):
        environment.stop()

    container.stop.assert_called_once_with(timeout=10)
    container.remove.assert_called_once_with()
    client.close.assert_called_once_with()
