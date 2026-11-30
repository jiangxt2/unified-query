"""
parse_connection_string 单元测试

覆盖所有引擎、协议推断、URL 编码、错误格式
"""

import pytest

from unified_query_api.core.config import DorisConfig, HiveConfig, MySQLConfig, PostgreSQLConfig
from unified_query_api.core.connection_pools import EngineType
from unified_query_api.core.quick import parse_connection_string


class TestParseClickHouse:
    """ClickHouse 连接字符串解析"""

    def test_basic_http(self):
        """基本 ClickHouse HTTP 连接字符串"""
        config, engine = parse_connection_string(
            "clickhouse://10.0.0.1:8123/customer_insight?user=default&password=secret"
        )
        assert engine == EngineType.CLICKHOUSE
        assert config.host == "10.0.0.1"
        assert config.port == 8123
        assert config.database == "customer_insight"
        assert config.username == "default"
        assert config.password == "secret"
        assert config.is_http_protocol is True

    def test_native_protocol_explicit(self):
        """显式指定 native 协议（端口 9000）"""
        config, engine = parse_connection_string(
            "clickhouse://10.0.0.1:9000/customer_insight?user=default&password=secret&protocol=native"
        )
        assert engine == EngineType.CLICKHOUSE
        assert config.port == 9000
        assert config.is_http_protocol is False
        assert config.is_native_protocol is True

    def test_http_protocol_explicit(self):
        """显式指定 HTTP 协议"""
        config, engine = parse_connection_string("clickhouse://10.0.0.1:8123/db?user=default&password=&protocol=http")
        assert config.is_http_protocol is True

    def test_default_database(self):
        """无 database 路径时默认为 default"""
        config, engine = parse_connection_string("clickhouse://10.0.0.1:8123?user=default&password=secret")
        assert config.database == "default"

    def test_root_path_defaults_to_default_db(self):
        """路径为 / 时默认为 default"""
        config, engine = parse_connection_string("clickhouse://10.0.0.1:8123/?user=default&password=secret")
        assert config.database == "default"

    def test_username_alias(self):
        """username 参数作为 user 的别名"""
        config, engine = parse_connection_string("clickhouse://10.0.0.1:8123/db?username=admin&password=secret")
        assert config.username == "admin"

    def test_default_username_matches_clickhouse_config(self):
        config, engine = parse_connection_string("clickhouse://10.0.0.1:8123/default")
        assert engine == EngineType.CLICKHOUSE
        assert config.username == "clickhouse"
        assert config.password == ""


class TestProtocolInference:
    """端口 → 协议推断规则"""

    def test_port_8123_infers_http(self):
        """8123 → HTTP"""
        config, _ = parse_connection_string("clickhouse://host:8123/db?user=a&password=b")
        assert config.is_http_protocol is True

    def test_port_9000_infers_native(self):
        """9000 → native（ClickHouse native TCP 协议）"""
        config, _ = parse_connection_string("clickhouse://host:9000/db?user=a&password=b")
        assert config.is_http_protocol is False
        assert config.is_native_protocol is True

    def test_port_9004_infers_mysql(self):
        """9004 → mysql（MySQL wire 协议）"""
        config, _ = parse_connection_string("clickhouse://host:9004/db?user=a&password=b")
        assert config.is_http_protocol is False
        assert config.is_mysql_protocol is True

    def test_unknown_port_defaults_to_http(self):
        """未知端口回退到 HTTP"""
        config, _ = parse_connection_string("clickhouse://host:9999/db?user=a&password=b")
        assert config.is_http_protocol is True

    def test_explicit_protocol_overrides_inference(self):
        """显式指定 protocol 覆盖端口推断"""
        config, _ = parse_connection_string("clickhouse://host:8123/db?user=a&password=b&protocol=native")
        assert config.is_http_protocol is False
        assert config.is_native_protocol is True


class TestParseDoris:
    """Doris 连接字符串解析"""

    def test_basic_doris(self):
        """基本 Doris 连接字符串"""
        config, engine = parse_connection_string("doris://10.0.0.2:9030/customer_insight?user=root&password=secret")
        assert engine == EngineType.DORIS
        assert isinstance(config, DorisConfig)
        assert config.host == "10.0.0.2"
        assert config.port == 9030
        assert config.database == "customer_insight"
        assert config.username == "root"
        assert config.password == "secret"

    def test_doris_defaults_to_root_user(self):
        config, engine = parse_connection_string("doris://10.0.0.2:9030/customer_insight")
        assert engine == EngineType.DORIS
        assert config.username == "root"
        assert config.password == ""


class TestParseRelationalAndHive:
    def test_mysql(self):
        config, engine = parse_connection_string(
            "mysql://mysql.local:3306/analytics?user=reader&password=secret&sslmode=required"
        )
        assert engine == EngineType.MYSQL
        assert isinstance(config, MySQLConfig)
        assert (config.username, config.ssl_mode) == ("reader", "REQUIRED")

    def test_postgresql_alias_and_schema(self):
        config, engine = parse_connection_string(
            "postgres://postgres.local:5432/analytics?user=reader&password=secret&schema=reporting"
        )
        assert engine == EngineType.POSTGRESQL
        assert isinstance(config, PostgreSQLConfig)
        assert (config.database, config.schema_name) == ("analytics", "reporting")

    def test_hive(self):
        config, engine = parse_connection_string(
            "hive://hive.local:10001/default?user=hive&password=secret&auth=plain&query_timeout=30"
            "&transport=http&http_path=cliservice&ssl=true&ca_cert=%2Fsecure%2Fhive-ca.pem&verify_cert=true"
        )
        assert engine == EngineType.HIVE
        assert isinstance(config, HiveConfig)
        assert (config.auth_mechanism, config.query_timeout) == ("PLAIN", 30)
        assert (config.transport_mode, config.http_path) == ("http", "cliservice")
        assert (config.use_ssl, config.ca_cert, config.verify_cert) == (True, "/secure/hive-ca.pem", True)

    def test_hive_rejects_invalid_boolean_security_parameter(self):
        with pytest.raises(ValueError, match="Invalid boolean value for use_ssl"):
            parse_connection_string("hive://hive.local:10000/default?ssl=perhaps")


class TestUrlEncoding:
    """URL 编解码"""

    def test_password_with_at_sign(self):
        """密码含 @ 符号需 URL 编码"""
        config, engine = parse_connection_string("clickhouse://host:8123/db?user=admin&password=p%40ss%21word")
        assert config.password == "p@ss!word"

    def test_password_with_slash(self):
        """密码含 / 符号"""
        config, engine = parse_connection_string("clickhouse://host:8123/db?user=admin&password=pass%2Fword")
        assert config.password == "pass/word"

    def test_password_with_ampersand(self):
        """密码含 & 符号"""
        config, engine = parse_connection_string("clickhouse://host:8123/db?user=admin&password=pass%26word")
        assert config.password == "pass&word"

    def test_username_with_url_encoding(self):
        """用户名含特殊字符"""
        config, engine = parse_connection_string("clickhouse://host:8123/db?user=user%40domain.com&password=secret")
        assert config.username == "user@domain.com"

    def test_query_parameters_are_decoded_exactly_once(self):
        config, _ = parse_connection_string("mysql://host:3306/db?user=admin&password=p%2540ss")
        assert config.password == "p%40ss"

    def test_standard_url_userinfo_is_supported(self):
        config, _ = parse_connection_string("mysql://alice:p%40ss@host:3306/db")
        assert config.username == "alice"
        assert config.password == "p@ss"

    def test_query_credentials_override_url_userinfo(self):
        config, _ = parse_connection_string("mysql://alice:old@host:3306/db?user=bob&password=new")
        assert config.username == "bob"
        assert config.password == "new"


class TestErrorCases:
    """错误格式测试"""

    def test_missing_scheme(self):
        """缺少 scheme 抛出 ValueError"""
        with pytest.raises(ValueError, match="Missing engine scheme"):
            parse_connection_string("not-a-url")

    def test_no_double_slash(self):
        """缺少 :// 时也按缺少 scheme 处理"""
        with pytest.raises(ValueError, match="Missing engine scheme"):
            parse_connection_string("host:8123/db?user=a&password=b")

    def test_missing_host(self):
        """缺少 host"""
        with pytest.raises(ValueError, match="Missing host"):
            parse_connection_string("clickhouse:///db?user=a&password=b")

    def test_missing_port(self):
        """缺少端口"""
        with pytest.raises(ValueError, match="Missing port"):
            parse_connection_string("clickhouse://host/db?user=a&password=b")

    def test_unsupported_engine(self):
        """不支持的引擎"""
        with pytest.raises(ValueError, match="Unsupported engine"):
            parse_connection_string("sqlite://host:3306/db?user=a&password=b")

    def test_empty_connection_string(self):
        """空字符串"""
        with pytest.raises(ValueError):
            parse_connection_string("")

    def test_garbage_input(self):
        """完全无效的输入"""
        with pytest.raises(ValueError):
            parse_connection_string("not-a-url")
