"""
ClickHouse 配置读取测试

验证 ClickHouseConfig 是否正确从 .env 文件读取配置
"""
from unified_query_api.core.config import ENV_FILE, settings


def test_env_file_exists():
    """验证 .env 文件存在"""
    assert ENV_FILE.exists(), f".env 文件不存在: {ENV_FILE}"


def test_clickhouse_config_from_env():
    """验证 settings.clickhouse 从 .env 读取了有效配置"""
    config = settings.clickhouse

    assert config.host, "host 不能为空"
    assert isinstance(config.port, int) and config.port > 0
    assert config.username, "username 不能为空"
    assert config.database, "database 不能为空"
