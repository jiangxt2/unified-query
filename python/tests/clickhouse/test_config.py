"""
配置加载测试
"""
from unified_query_api.core.config import ClickHouseConfig


class TestConfig:
    """配置测试"""

    def test_clickhouse_config_default(self):
        """测试 ClickHouse 默认配置加载"""
        print("Testing ClickHouseConfig default loading")
        config = ClickHouseConfig()
        assert config.host is not None and config.host != ""
        assert config.port is not None
        assert config.username is not None and config.username != ""
        print(f"ClickHouse config: {config.host}:{config.port}, user={config.username}")

    def test_clickhouse_config_custom(self):
        """测试 ClickHouse 自定义配置"""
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
