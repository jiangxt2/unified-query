"""
quick_query / quick_command error-path tests using mocked drivers.

Cover error propagation, connection return, and pool shutdown.
"""
from unittest.mock import MagicMock, patch

import pytest

from unified_query.core.exceptions import QueryExecutionError


class TestQuickQueryErrorPaths:
    """quick_query error paths"""

    @patch("unified_query.core.quick.get_global_pools")
    @patch("unified_query.core.quick.parse_connection_string")
    def test_pool_closed_during_get_connection(self, mock_parse, mock_get_pools):
        """Propagate PoolClosedError when borrowing from a closed pool"""
        from unified_query.core.exceptions import PoolClosedError
        from unified_query.core.quick import quick_query

        mock_config = MagicMock()
        mock_config.host = "h"
        mock_config.port = 8123
        mock_config.database = "db"
        mock_parse.return_value = (mock_config, MagicMock())

        mock_pools = MagicMock()
        mock_pools.get_connection.side_effect = PoolClosedError("ConnectionPools")
        mock_get_pools.return_value = mock_pools

        with pytest.raises(PoolClosedError):
            quick_query("clickhouse://h:8123/db?user=a&password=b", "SELECT 1")

    @patch("unified_query.core.quick.get_global_pools")
    @patch("unified_query.core.quick.parse_connection_string")
    @patch("unified_query.connectors.protocol_handler.ProtocolHandler")
    def test_connection_returned_on_query_error(self, mock_handler, mock_parse, mock_get_pools):
        """Return the connection after a query failure"""
        from unified_query.core.quick import quick_query

        mock_config = MagicMock()
        mock_config.host = "h"
        mock_config.port = 8123
        mock_config.database = "db"
        mock_config.is_http_protocol = False
        mock_parse.return_value = (mock_config, MagicMock())

        mock_pools = MagicMock()
        mock_conn = MagicMock()
        mock_pools.get_connection.return_value = mock_conn
        mock_get_pools.return_value = mock_pools

        mock_handler.execute_query.side_effect = Exception("simulated query failure")

        with pytest.raises(QueryExecutionError, match="simulated query failure"):
            quick_query("clickhouse://h:8123/db?user=a&password=b", "SELECT 1")

        # Verify connection return.
        mock_pools.return_connection.assert_called_once()

    @patch("unified_query.core.quick.get_global_pools")
    @patch("unified_query.core.quick.parse_connection_string")
    def test_value_error_passthrough(self, mock_parse, mock_get_pools):
        """Propagate ValueError from parse_connection_string without wrapping"""
        from unified_query.core.quick import quick_query

        mock_parse.side_effect = ValueError("Missing host")

        with pytest.raises(ValueError, match="Missing host"):
            quick_query("bad-url", "SELECT 1")

        # The pool manager is not accessed.
        mock_get_pools.assert_not_called()

    @patch("unified_query.core.quick.get_global_pools")
    @patch("unified_query.core.quick.parse_connection_string")
    def test_conn_none_after_get_returns_none(self, mock_parse, mock_get_pools):
        """Handle None from get_connection safely in finally"""
        from unified_query.core.quick import quick_query

        mock_config = MagicMock()
        mock_config.host = "h"
        mock_config.port = 8123
        mock_config.database = "db"
        mock_config.is_http_protocol = False
        mock_parse.return_value = (mock_config, MagicMock())

        mock_pools = MagicMock()
        mock_pools.get_connection.return_value = None
        mock_get_pools.return_value = mock_pools

        # ProtocolHandler receives None and raises.
        # The finally block must safely skip return_connection.
        with pytest.raises(Exception):
            quick_query("clickhouse://h:8123/db?user=a&password=b", "SELECT 1")

        # Do not call return_connection when conn is None.
        mock_pools.return_connection.assert_not_called()

    @pytest.mark.parametrize(
        ("url", "expected_namespace", "expected_dialect"),
        (
            ("mysql://h:3306/db?user=u&password=p", "db", "mysql"),
            ("postgresql://h:5432/db?user=u&password=p&schema=reporting", "reporting", "postgresql"),
            ("hive://h:10000/default?user=u&password=p", "default", "hive"),
        ),
    )
    @patch("unified_query.core.quick.get_global_pools")
    @patch("unified_query.connectors.protocol_handler.ProtocolHandler")
    def test_new_engines_dispatch_through_public_quick_query(
        self, mock_handler, mock_get_pools, url, expected_namespace, expected_dialect
    ):
        from unified_query.core.quick import quick_query

        mock_pools = MagicMock()
        mock_pools.get_connection.return_value = MagicMock()
        mock_get_pools.return_value = mock_pools
        mock_handler.execute_query.return_value = ([{"value": 1}], ["value"], 1.0)

        assert quick_query(url, "SELECT 1") == [(1,)]

        args = mock_handler.execute_query.call_args.args
        assert args[2] == expected_namespace
        assert args[6] == expected_dialect


class TestQuickCommandErrorPaths:
    """quick_command error paths"""

    @patch("unified_query.core.quick.get_global_pools")
    @patch("unified_query.core.quick.parse_connection_string")
    @patch("unified_query.connectors.protocol_handler.ProtocolHandler")
    def test_command_error_wrapped(self, mock_handler, mock_parse, mock_get_pools):
        """Command failure raises QueryExecutionError"""
        from unified_query.core.quick import quick_command

        mock_config = MagicMock()
        mock_config.host = "h"
        mock_config.port = 8123
        mock_config.database = "db"
        mock_config.is_http_protocol = False
        mock_parse.return_value = (mock_config, MagicMock())

        mock_pools = MagicMock()
        mock_conn = MagicMock()
        mock_pools.get_connection.return_value = mock_conn
        mock_get_pools.return_value = mock_pools

        mock_handler.execute_update.side_effect = Exception("simulated ddl failure")

        with pytest.raises(QueryExecutionError, match="simulated ddl failure"):
            quick_command("clickhouse://h:8123/db?user=a&password=b", "DROP TABLE t")

        mock_pools.return_connection.assert_called_once()

    @patch("unified_query.core.quick.get_global_pools")
    @patch("unified_query.connectors.protocol_handler.ProtocolHandler")
    def test_hive_quick_command_is_non_transactional(self, mock_handler, mock_get_pools):
        from unified_query.core.quick import quick_command

        mock_pools = MagicMock()
        mock_pools.get_connection.return_value = MagicMock()
        mock_get_pools.return_value = mock_pools

        quick_command("hive://h:10000/default?user=u&password=p", "DROP TABLE t")

        args = mock_handler.execute_update.call_args.args
        assert args[5] is False
        assert args[7] == "hive"
