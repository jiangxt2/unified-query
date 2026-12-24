"""Tests for the self-contained native integration-test environment."""

from unittest.mock import MagicMock, patch

import pytest

from tests.integration.native_container import (
    CLICKHOUSE_HTTP_PORT,
    CLICKHOUSE_MYSQL_PORT,
    CLICKHOUSE_NATIVE_PORT,
    DEFAULT_CLICKHOUSE_IMAGE,
    DockerException,
    NativeClickHouseEndpoint,
    NativeClickHouseEnvironment,
    external_native_endpoint_from_env,
    native_it_required,
    wait_for_native_endpoint,
)


class TestExternalNativeEndpoint:
    def test_requires_explicit_endpoint(self, monkeypatch):
        monkeypatch.setenv("UQ_NATIVE_IT_MODE", "external")
        monkeypatch.delenv("UQ_NATIVE_IT_HOST", raising=False)
        monkeypatch.delenv("UQ_NATIVE_IT_PORT", raising=False)

        with pytest.raises(ValueError, match="UQ_NATIVE_IT_HOST"):
            external_native_endpoint_from_env()

    def test_parses_explicit_endpoint(self, monkeypatch):
        monkeypatch.setenv("UQ_NATIVE_IT_HOST", "127.0.0.1")
        monkeypatch.setenv("UQ_NATIVE_IT_PORT", "19000")
        monkeypatch.setenv("UQ_NATIVE_IT_USER", "tester")
        monkeypatch.setenv("UQ_NATIVE_IT_PASSWORD", "secret")
        monkeypatch.setenv("UQ_NATIVE_IT_DATABASE", "analytics")
        monkeypatch.setenv("UQ_NATIVE_IT_MYSQL_PORT", "19004")

        endpoint = external_native_endpoint_from_env()

        assert endpoint.host == "127.0.0.1"
        assert endpoint.port == 19000
        assert endpoint.username == "tester"
        assert endpoint.password == "secret"
        assert endpoint.database == "analytics"
        assert endpoint.mysql_port == 19004

    def test_rejects_invalid_port(self, monkeypatch):
        monkeypatch.setenv("UQ_NATIVE_IT_HOST", "127.0.0.1")
        monkeypatch.setenv("UQ_NATIVE_IT_PORT", "70000")

        with pytest.raises(ValueError, match="between 1 and 65535"):
            external_native_endpoint_from_env()

    def test_rejects_invalid_mysql_port(self, monkeypatch):
        monkeypatch.setenv("UQ_NATIVE_IT_HOST", "127.0.0.1")
        monkeypatch.setenv("UQ_NATIVE_IT_PORT", "19000")
        monkeypatch.setenv("UQ_NATIVE_IT_MYSQL_PORT", "invalid")

        with pytest.raises(ValueError, match="UQ_NATIVE_IT_MYSQL_PORT must be an integer"):
            external_native_endpoint_from_env()


class TestNativeClickHouseEnvironment:
    @patch("tests.integration.native_container.clickhouse_driver.Client")
    def test_readiness_accepts_explicit_version(self, client_factory):
        client = client_factory.return_value
        client.execute.return_value = [("26.8.1.2041",)]
        endpoint = NativeClickHouseEndpoint(host="localhost", port=9000)

        wait_for_native_endpoint(endpoint, expected_version="26.8.1.2041")

        client.execute.assert_called_once_with("SELECT version()")
        client.disconnect.assert_called_once_with()

    @patch("tests.integration.native_container.docker.from_env")
    def test_wraps_raw_docker_connection_error(self, docker_from_env):
        docker_from_env.side_effect = ConnectionError("daemon is stopped")

        with pytest.raises(DockerException, match="Docker daemon is unavailable"):
            NativeClickHouseEnvironment._assert_docker_available()

    @patch("tests.integration.native_container.docker.from_env")
    @patch("tests.integration.native_container.DockerContainer")
    def test_uses_random_port_mapping_and_cleans_owned_container(
        self, container_factory, docker_from_env
    ):
        docker_client = MagicMock()
        docker_from_env.return_value = docker_client
        container = MagicMock()
        container_factory.return_value = container
        container.with_exposed_ports.return_value = container
        container.with_env.return_value = container
        container.with_volume_mapping.return_value = container
        container.get_container_host_ip.return_value = "127.0.0.1"
        container.get_exposed_port.return_value = "39123"

        environment = NativeClickHouseEnvironment()
        with patch.object(environment, "_wait_until_ready") as wait_ready:
            endpoint = environment.start()
            environment.stop()

        assert endpoint.port == 39123
        assert endpoint.mysql_port == 39123
        assert endpoint.host == "127.0.0.1"
        assert container_factory.call_args.args == (DEFAULT_CLICKHOUSE_IMAGE,)
        container.with_exposed_ports.assert_called_once_with(
            CLICKHOUSE_NATIVE_PORT,
            CLICKHOUSE_HTTP_PORT,
            CLICKHOUSE_MYSQL_PORT,
        )
        container.with_volume_mapping.assert_called_once()
        wait_ready.assert_called_once_with(endpoint)
        container.start.assert_called_once_with()
        container.stop.assert_called_once_with()
        docker_client.close.assert_called_once_with()

    @patch("tests.integration.native_container.docker.from_env")
    @patch("tests.integration.native_container.DockerContainer")
    def test_does_not_consume_legacy_native_port(
        self, container_factory, docker_from_env, monkeypatch
    ):
        monkeypatch.setenv("CLICKHOUSE_NATIVE_PORT", "62235")
        docker_from_env.return_value = MagicMock()
        container = MagicMock()
        container_factory.return_value = container
        container.with_exposed_ports.return_value = container
        container.with_env.return_value = container
        container.with_volume_mapping.return_value = container
        container.get_container_host_ip.return_value = "127.0.0.1"
        container.get_exposed_port.return_value = "39124"

        environment = NativeClickHouseEnvironment()
        with patch.object(environment, "_wait_until_ready"):
            endpoint = environment.start()
        environment.stop()

        assert endpoint.port == 39124
        assert endpoint.mysql_port == 39124
        container.with_exposed_ports.assert_called_once_with(
            CLICKHOUSE_NATIVE_PORT,
            CLICKHOUSE_HTTP_PORT,
            CLICKHOUSE_MYSQL_PORT,
        )

    @patch("tests.integration.native_container.docker.from_env")
    @patch("tests.integration.native_container.DockerContainer")
    def test_start_failure_still_stops_owned_container(self, container_factory, docker_from_env):
        docker_client = MagicMock()
        docker_from_env.return_value = docker_client
        container = MagicMock()
        container_factory.return_value = container
        container.with_exposed_ports.return_value = container
        container.with_env.return_value = container
        container.with_volume_mapping.return_value = container
        container.start.side_effect = RuntimeError("startup failed")

        environment = NativeClickHouseEnvironment()
        with pytest.raises(RuntimeError, match="startup failed"):
            environment.start()

        container.stop.assert_called_once_with()


def test_native_it_is_required_in_ci(monkeypatch):
    monkeypatch.setenv("CI", "true")
    monkeypatch.delenv("UQ_NATIVE_IT_REQUIRED", raising=False)

    assert native_it_required() is True
