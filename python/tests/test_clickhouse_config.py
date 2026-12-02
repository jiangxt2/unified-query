"""
ClickHouse configuration loading tests

Verify that ClickHouseConfig reads settings from the .env file.
"""
from unified_query.core.config import ENV_FILE, settings


def test_env_file_exists():
    """Verify that the .env file exists."""
    assert ENV_FILE.exists(), f".env file does not exist: {ENV_FILE}"


def test_clickhouse_config_from_env():
    """Verify that settings.clickhouse loads valid settings from .env."""
    config = settings.clickhouse

    assert config.host, "host must not be empty"
    assert isinstance(config.port, int) and config.port > 0
    assert config.username, "username must not be empty"
    assert config.database, "database must not be empty"
