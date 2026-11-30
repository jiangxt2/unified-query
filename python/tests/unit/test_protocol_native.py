"""
native TCP 协议链路单元测试

覆盖：ProtocolHandler native 查询/更新/批量插入、ConnectionPools 协议→池选择、
未知协议显式报错、QueryIterator native 流式。
"""

from unittest.mock import MagicMock, patch

import pytest

from unified_query_api.connectors.protocol_handler import ProtocolHandler
from unified_query_api.core.config import ClickHouseConfig
from unified_query_api.core.connection_pools import ConnectionPools

# ------------------------------------------------------------------
#  ProtocolHandler native 分支
# ------------------------------------------------------------------


class _FakeNativeClient:
    """模拟 clickhouse_driver.Client 的查询/插入语义（USE 改变服务端会话）。"""

    def __init__(self, rows=None, columns=None, execute_return=None):
        self.connection = MagicMock()
        self.connection.database = "default"
        self.rows = rows or [("a", 1), ("b", 2)]
        self.columns = columns or [("name", "String"), ("value", "Int32")]
        self.executed = []
        self.database = "default"
        self.execute_return = execute_return

    def execute(self, sql, params=None, with_column_types=False):
        self.executed.append((sql, params))
        if sql.startswith("USE "):
            self.database = sql[4:].strip()
            self.connection.database = self.database
            return []
        if with_column_types:
            return self.rows, self.columns
        # 模拟驱动：INSERT 带数据时返回插入行数（int），查询返回行列表
        return self.execute_return if self.execute_return is not None else self.rows


class TestNativeQuery:
    """native 查询分支。"""

    def test_execute_query_native(self):
        """查询返回行与列名，database 通过 USE 真实切换。"""
        client = _FakeNativeClient()
        rows, columns, _ = ProtocolHandler.execute_query(client, "SELECT * FROM t", database="db1", is_native=True)
        assert columns == ["name", "value"]
        assert rows == [{"name": "a", "value": 1}, {"name": "b", "value": 2}]
        # USE 语句真实执行，低层处理完成后恢复原 database
        assert client.executed[0] == ("USE db1", None)
        assert client.executed[-1] == ("USE default", None)
        assert client.database == "default"

    def test_execute_query_rejects_insert(self):
        """execute_query 不应把 INSERT 数据路径当作行查询。"""
        client = _FakeNativeClient(execute_return=1)
        with pytest.raises(ValueError, match="execute_query.*INSERT"):
            ProtocolHandler.execute_query(client, "INSERT INTO t VALUES", params=[[1]], is_native=True)
        assert client.executed == []

    def test_execute_query_native_without_database(self):
        """不指定 database 时不执行 USE。"""
        client = _FakeNativeClient()
        ProtocolHandler.execute_query(client, "SELECT 1", is_native=True)
        assert client.executed[0] == ("SELECT 1", None)
        assert client.database == "default"

    def test_execute_update_native(self):
        """DML/DDL 执行返回 0 行数（无 int 返回值）。"""
        client = _FakeNativeClient(rows=[])
        affected, _ = ProtocolHandler.execute_update(
            client, "ALTER TABLE t ADD COLUMN c Int32", database="db1", is_native=True
        )
        assert affected == 0
        assert client.executed[0][0] == "USE db1"
        assert client.executed[1][0] == "ALTER TABLE t ADD COLUMN c Int32"

    def test_execute_update_native_insert_returns_count(self):
        """INSERT 带数据时驱动返回插入行数，affected 应为该值。"""
        client = _FakeNativeClient(execute_return=5)
        affected, _ = ProtocolHandler.execute_update(
            client, "INSERT INTO t VALUES", params=[[1], [2], [3]], is_native=True
        )
        assert affected == 5

    def test_insert_batch_native(self):
        """批量插入：USE 一次 + 每批一次 execute（list of rows → 原生批量插入路径）。"""
        client = _FakeNativeClient()
        data = iter([[1, "a"], [2, "b"], [3, "c"], [4, "d"], [5, "e"]])
        inserted, _ = ProtocolHandler.insert_batch(
            client, "db1", "t1", ["id", "name"], data, batch_size=2, is_native=True
        )
        assert inserted == 5
        # USE + 5 行 / 2 每批 = 2 批 + 1 尾批 = 3 次 insert execute
        use_calls = [c for c in client.executed if c[0].startswith("USE ")]
        insert_calls = [c for c in client.executed if not c[0].startswith("USE ")]
        assert len(use_calls) == 2
        assert use_calls[-1][0] == "USE default"
        assert len(insert_calls) == 3
        for sql, batch in insert_calls:
            assert "INSERT INTO db1.t1 (id, name) VALUES" in sql
            assert len(batch) <= 2
        # 所有行均被发送
        all_rows = [row for _, batch in insert_calls for row in batch]
        assert len(all_rows) == 5

    def test_native_takes_precedence_over_http(self):
        """is_native 优先于 is_http。"""
        client = _FakeNativeClient()
        ProtocolHandler.execute_query(client, "SELECT 1", is_http=True, is_native=True)
        assert client.executed[0][0] == "SELECT 1"


# ------------------------------------------------------------------
#  ConnectionPools 协议 → 池选择
# ------------------------------------------------------------------


class TestPoolSelection:
    """ConnectionPools 按协议创建对应池。"""

    def _pools(self, protocol: str, host: str = "10.0.0.1", port: int = 9000):
        pools = ConnectionPools()
        config = ClickHouseConfig(host=host, port=port, database="db1", protocol=protocol)
        return pools, config

    def test_http_protocol_creates_http_pool(self):
        pools, config = self._pools("http", port=8123)
        with patch("unified_query_api.core.connection_pools.ClickHouseHttpPool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()

    def test_clickhouse_alias_creates_http_pool(self):
        pools, config = self._pools("clickhouse", port=8123)
        with patch("unified_query_api.core.connection_pools.ClickHouseHttpPool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()

    def test_mysql_protocol_creates_mysql_pool(self):
        pools, config = self._pools("mysql", port=9004)
        with patch("unified_query_api.core.connection_pools.MySQLProtocolPool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()
            assert mock_pool.call_args.kwargs["restore_database_on_return"] is True

    def test_native_protocol_creates_native_pool(self):
        pools, config = self._pools("native", port=9000)
        with patch("unified_query_api.core.connection_pools.ClickHouseNativePool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()

    def test_tcp_alias_creates_native_pool(self):
        pools, config = self._pools("tcp", port=9000)
        with patch("unified_query_api.core.connection_pools.ClickHouseNativePool") as mock_pool:
            pools._create_clickhouse_pool(config)
            mock_pool.assert_called_once()

    def test_unknown_protocol_raises_value_error(self):
        pools, config = self._pools("https", port=8443)
        with pytest.raises(ValueError, match="不支持的 ClickHouse 协议"):
            pools._create_clickhouse_pool(config)

    def test_unknown_protocol_fails_fast_at_config(self):
        """未知协议在配置访问 is_http_protocol 时即报错。"""
        config = ClickHouseConfig(host="h", port=1, protocol="grpc")
        with pytest.raises(ValueError, match="不支持的 ClickHouse 协议"):
            _ = config.is_http_protocol


# ------------------------------------------------------------------
#  QueryIterator native 流式
# ------------------------------------------------------------------


class TestNativeQueryIterator:
    """QueryIterator native 流式分支。"""

    def _make_iterator(self):
        from unified_query_api.connectors.base import _QueryIterator

        connector = MagicMock()
        connector._is_http = False
        connector._is_native = True
        connector._build_event_base = MagicMock(return_value=MagicMock())
        connector._fire_event = MagicMock()

        client = _FakeNativeClient()
        client.execute_iter = MagicMock(
            return_value=iter(
                [
                    [("name", "String"), ("value", "Int32")],  # with_column_types 首元素
                    ("a", 1),
                    ("b", 2),
                ]
            )
        )

        it = _QueryIterator(connector, "SELECT * FROM t", database=None, params=None, fetch_size=100)
        it.conn = client
        # 预置生产 _start() 的 native 分支产物，跳过 _start 直接测 __next__ 消费
        it._stream = client.execute_iter.return_value
        next(it._stream)  # 模拟 _start 已消费列信息首元素
        it._columns = ["name", "value"]
        it._started = True
        return it, connector

    def test_start_initializes_native_stream(self):
        """_start() native 分支：execute_iter 首元素提取列名。"""
        from unified_query_api.connectors.base import _QueryIterator

        connector = MagicMock()
        connector._is_http = False
        connector._is_native = True
        connector._build_event_base = MagicMock(return_value=MagicMock())
        connector._fire_event = MagicMock()

        client = _FakeNativeClient()
        client.execute_iter = MagicMock(
            return_value=iter(
                [
                    [("name", "String"), ("value", "Int32")],  # with_column_types 首元素
                    ("a", 1),
                    ("b", 2),
                ]
            )
        )
        connector.get_connection.return_value = client

        it = _QueryIterator(connector, "SELECT * FROM t", database="db1", params=None, fetch_size=100)
        rows = list(it)
        assert rows == [{"name": "a", "value": 1}, {"name": "b", "value": 2}]
        client.execute_iter.assert_called_once_with("SELECT * FROM t", params=None, with_column_types=True)
        connector.return_connection.assert_called_once()

    def test_stream_rows_with_columns(self):
        """native 流式：首元素为列信息，逐行 dict 化。"""
        it, _ = self._make_iterator()
        rows = list(it)
        assert rows == [{"name": "a", "value": 1}, {"name": "b", "value": 2}]

    def test_connection_returned_on_close(self):
        """迭代结束归还连接。"""
        it, connector = self._make_iterator()
        list(it)
        connector.return_connection.assert_called_once()


# ------------------------------------------------------------------
#  _native_bind_params 参数适配
# ------------------------------------------------------------------


class TestNativeBindParams:
    """native 参数绑定：dict/list of rows 原样，标量 list/tuple 转命名参数。"""

    def test_dict_params_unchanged(self):
        """dict 命名参数原样传递。"""
        sql, params = ProtocolHandler._native_bind_params("SELECT * FROM t WHERE id = %(id)s", {"id": 1})
        assert sql == "SELECT * FROM t WHERE id = %(id)s"
        assert params == {"id": 1}

    def test_dict_named_params_reject_literal_percent(self):
        """dict 参数路径同样拒绝驱动会破坏的字面百分号。"""
        with pytest.raises(ValueError, match="字面"):
            ProtocolHandler._native_bind_params("SELECT '100%' AS literal, id = %(id)s", {"id": 1})

    def test_escaped_percent_is_supported(self):
        """Python %-formatting 的 %% 转义可与参数绑定共存。"""
        sql, params = ProtocolHandler._native_bind_params("SELECT '%%abc%%' AS pattern, id = %s", (1,))
        assert sql == "SELECT '%%abc%%' AS pattern, id = %(p0)s"
        assert params == {"p0": 1}

    def test_dict_params_reject_positional_placeholder(self):
        """dict 参数不能误用 %s 位置占位符。"""
        with pytest.raises(ValueError, match="命名占位符"):
            ProtocolHandler._native_bind_params("SELECT id = %s", {"id": 1})

    def test_none_params_unchanged(self):
        sql, params = ProtocolHandler._native_bind_params("SELECT 1", None)
        assert sql == "SELECT 1" and params is None

    def test_insert_rows_unchanged(self):
        """list of rows（INSERT 数据）原样传递（驱动批量插入）。"""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t VALUES", [[1, "a"], [2, "b"]])
        assert sql == "INSERT INTO t VALUES"
        assert params == [[1, "a"], [2, "b"]]

    def test_scalar_tuple_converted(self):
        """标量 tuple（%s 位置参数）转命名参数。"""
        sql, params = ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s AND b = %s", ("x", 5))
        assert sql == "SELECT * FROM t WHERE a = %(p0)s AND b = %(p1)s"
        assert params == {"p0": "x", "p1": 5}

    def test_scalar_list_converted(self):
        sql, params = ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s", ["x"])
        assert sql == "SELECT * FROM t WHERE a = %(p0)s"
        assert params == {"p0": "x"}

    def test_empty_rows_list_unchanged(self):
        """空 list 按 INSERT 数据处理（驱动语义：空插入）。"""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t VALUES", [])
        assert sql == "INSERT INTO t VALUES"
        assert params == []

    def test_execute_query_scalar_tuple(self):
        """execute_query 带 tuple 参数（%s）native 下正常执行。"""
        client = _FakeNativeClient()
        ProtocolHandler.execute_query(client, "SELECT * FROM t WHERE a = %s", params=("x",), is_native=True)
        sql, params = client.executed[-1]
        assert "= %(p0)s" in sql
        assert params == {"p0": "x"}


# ------------------------------------------------------------------
#  _native_bind_params 边界：字面量/注释跳过、数量校验、语义分派
# ------------------------------------------------------------------


class TestNativeBindParamsEdge:
    """native 参数适配边界：字面量/注释内 % 显式拒绝、数量校验、INSERT 语义分派。"""

    def test_string_literal_percent_raises(self):
        """字符串字面量内 %s：驱动 substitute 会替换为 dict repr，显式拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT '%s' AS literal, id = %s", ("x",))

    def test_double_quoted_percent_raises(self):
        """双引号包裹内容内 % 同样拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params('SELECT "%s" AS id FROM t WHERE a = %s', (1,))

    def test_backtick_percent_raises(self):
        """反引号标识符内 % 同样拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT `%s` FROM t WHERE a = %s", (1,))

    def test_line_comment_percent_raises(self):
        """-- 行注释内 % 同样拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT * FROM t -- filter %s\nWHERE a = %s", (1,))

    def test_block_comment_percent_raises(self):
        """/* */ 块注释内 % 同样拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT * FROM t /* keep %s */ WHERE a = %s", (1,))

    def test_escaped_quote_literal_percent_raises(self):
        """转义引号（\\'）与双引号转义（''）内的 % 同样识别为字面量并拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT 'it\\'s %s ok', a = %s", (1,))
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT 'a''%s''b', a = %s", (1,))

    def test_like_wildcard_raises(self):
        """LIKE 通配符 % 与查询参数组合：驱动 % 格式化无法处理，显式拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT * FROM t WHERE name LIKE 'a%' AND id = %s", (1,))

    def test_modulo_operator_raises(self):
        """取模运算 % 与查询参数组合同样拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("SELECT 100 % 3, a = %s", (1,))

    def test_placeholder_count_mismatch_raises(self):
        """占位符数量与参数数量不一致 → ValueError（杜绝静默错位）。"""
        with pytest.raises(ValueError, match="数量不匹配"):
            ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s AND b = %s", (1,))
        with pytest.raises(ValueError, match="数量不匹配"):
            ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s", (1, 2))
        with pytest.raises(ValueError, match="数量不匹配"):
            ProtocolHandler._native_bind_params("SELECT * FROM t", (1,))

    def test_nested_list_query_param_converted(self):
        """嵌套 list/tuple 查询参数（如数组值）转命名参数而非误判为 INSERT 数据。"""
        sql, params = ProtocolHandler._native_bind_params("SELECT * FROM t WHERE x IN (%s)", ([1, 2],))
        assert sql == "SELECT * FROM t WHERE x IN (%(p0)s)"
        assert params == {"p0": [1, 2]}

    def test_insert_dict_rows_unchanged(self):
        """list of dict 行数据（INSERT）原样传递，走驱动数据路径。"""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES", [{"a": 1}, {"a": 2}])
        assert sql == "INSERT INTO t (a) VALUES"
        assert params == [{"a": 1}, {"a": 2}]

    @pytest.mark.parametrize(
        "sql",
        [
            "insert into t (a, b) values",
            "-- leading comment\nINSERT INTO t (a, b) VALUES",
            "/* leading comment */ INSERT INTO t (a, b) VALUES",
        ],
    )
    def test_insert_detection_is_case_insensitive_and_comment_aware(self, sql):
        """大小写变化和前置注释不应破坏 INSERT 数据路径。"""
        bound_sql, bound_params = ProtocolHandler._native_bind_params(sql, [[1, "a"]])
        assert bound_sql == sql
        assert bound_params == [[1, "a"]]

    def test_insert_scalar_tuple_is_wrapped_as_one_row(self):
        """标量 tuple 按 MySQL 单行语义包装成一行数据。"""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a, b) VALUES", (1, "a"))
        assert sql == "INSERT INTO t (a, b) VALUES"
        assert params == [(1, "a")]

    def test_insert_scalar_tuple_converted(self):
        """INSERT + VALUES (%s) 占位符 + 标量 tuple → 单行参数插入
        （与 MySQL cursor.execute 语义一致，驱动数据路径无法解析 %s）。"""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES (%s)", (1,))
        assert sql == "INSERT INTO t (a) VALUES (%(p0)s)"
        assert params == {"p0": 1}

    def test_insert_data_with_literal_percent_unchanged(self):
        """INSERT 数据路径：SQL 注释内 %（无占位符）原样传递
        （驱动数据路径不格式化 SQL，% 安全）。"""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES -- 100% off\n", [[1]])
        assert sql == "INSERT INTO t (a) VALUES -- 100% off\n"
        assert params == [[1]]

    def test_insert_placeholder_with_literal_percent_raises(self):
        """INSERT + 真占位符 + 字面 %：转换后驱动 substitute 会破坏字面量，拒绝。"""
        with pytest.raises(ValueError, match="%"):
            ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES ('100%', %s)", (1,))

    def test_insert_generator_unchanged(self):
        """INSERT + generator 数据原样传递。"""
        sql, params = ProtocolHandler._native_bind_params("INSERT INTO t (a) VALUES", (r for r in [(1,), (2,)]))
        assert sql == "INSERT INTO t (a) VALUES"
        assert params is not None

    def test_select_generator_raises(self):
        """非 INSERT 语句 + generator → TypeError（查询参数无生成器语义）。"""
        with pytest.raises(TypeError, match="generator"):
            ProtocolHandler._native_bind_params("SELECT * FROM t WHERE a = %s", (r for r in [1]))

    def test_replace_prefix_unchanged(self):
        """REPLACE 语句同样按数据语义处理。"""
        sql, params = ProtocolHandler._native_bind_params("REPLACE INTO t (a) VALUES", [[1], [2]])
        assert sql == "REPLACE INTO t (a) VALUES"
        assert params == [[1], [2]]

    def test_insert_leading_whitespace_matched(self):
        """前导空白不影响 INSERT 动词识别。"""
        sql, params = ProtocolHandler._native_bind_params("\n  INSERT INTO t (a) VALUES", [[1]])
        assert sql == "\n  INSERT INTO t (a) VALUES"
        assert params == [[1]]

    def test_insert_word_boundary(self):
        """INSERTABLE 等前缀单词不被误判为 INSERT。"""
        sql, params = ProtocolHandler._native_bind_params("INSERTABLE %s", ("x",))
        assert sql == "INSERTABLE %(p0)s"
        assert params == {"p0": "x"}


# ------------------------------------------------------------------
#  ClickHouseMetadataClient native 参数内插
# ------------------------------------------------------------------


class TestMetadataNative:
    """metadata 查询在 native 下将 %s tuple 参数转换为命名参数。"""

    def _make_client(self):
        from unified_query_api.connectors.clickhouse_metadata import ClickHouseMetadataClient

        client = ClickHouseMetadataClient.__new__(ClickHouseMetadataClient)
        client._is_http = False
        client._is_native = True
        client._pool = MagicMock()
        fake = _FakeNativeClient()
        client._get_connection = lambda: fake
        return client, fake

    def test_list_tables_sql_uses_named_params(self):
        """%s 占位被转换为驱动支持的命名参数，不做 Python 字符串内插。"""
        client, fake = self._make_client()
        rows = client._execute_query(
            "SELECT name FROM system.tables WHERE database = %s AND is_temporary = 0", ("test",)
        )
        assert rows == [{"name": "a", "value": 1}, {"name": "b", "value": 2}]
        sql, params = fake.executed[0]
        assert params == {"p0": "test"}
        assert "database = %(p0)s" in sql

    def test_multi_param_binding(self):
        """多参数 %s 占位全部转换。"""
        client, fake = self._make_client()
        client._execute_query("SELECT name FROM system.columns WHERE database = %s AND table = %s", ("db1", "t1"))
        sql, params = fake.executed[0]
        assert "database = %(p0)s" in sql and "table = %(p1)s" in sql
        assert params == {"p0": "db1", "p1": "t1"}

    def test_invalid_param_rejected(self):
        """非法参数（含 SQL 元字符）被校验拒绝。"""
        client, _ = self._make_client()
        with pytest.raises(ValueError, match="Invalid metadata parameter"):
            client._execute_query("SELECT name FROM system.tables WHERE database = %s", ("test'; DROP TABLE x; --",))


# ------------------------------------------------------------------
#  Config 协议识别
# ------------------------------------------------------------------


class TestProtocolRecognition:
    """ClickHouseConfig 协议白名单。"""

    @pytest.mark.parametrize(
        "protocol,is_http,is_mysql,is_native",
        [
            ("http", True, False, False),
            ("clickhouse", True, False, False),
            ("HTTP", True, False, False),  # 大小写不敏感
            ("mysql", False, True, False),
            ("native", False, False, True),
            ("tcp", False, False, True),
        ],
    )
    def test_protocol_flags(self, protocol, is_http, is_mysql, is_native):
        config = ClickHouseConfig(host="h", port=1, protocol=protocol)
        assert config.is_http_protocol is is_http
        assert config.is_mysql_protocol is is_mysql
        assert config.is_native_protocol is is_native
