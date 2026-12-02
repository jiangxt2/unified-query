"""
Configuration loading tests.
"""
from unified_query.core.config import ClickHouseConfig


class TestConfig:
    """Configuration tests."""

    def test_clickhouse_config_default(self):
        """Load the default ClickHouse configuration."""
        print("Testing ClickHouseConfig default loading")
        config = ClickHouseConfig()
        assert config.host is not None and config.host != ""
        assert config.port is not None
        assert config.username is not None and config.username != ""
        print(f"ClickHouse config: {config.host}:{config.port}, user={config.username}")

    def test_clickhouse_config_custom(self):
        """Load a custom ClickHouse configuration."""
        print("Testing ClickHouseConfig with custom parameters")
        config = ClickHouseConfig(
            host="192.168.1.100",
            port=8123,
            username="test_user",
            password="test_pass",
            protocol="http"
        )
        assert config.host == "192.168.1.100"
        assert config.port == 8123
        assert config.username == "test_user"
        print(f"Custom config: {config.host}:{config.port}")
