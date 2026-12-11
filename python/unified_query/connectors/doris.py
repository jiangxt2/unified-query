"""
Doris database connector.
"""
import re
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any, Optional

from mysql.connector import Error
from mysql.connector.abstracts import MySQLConnectionAbstract
from mysql.connector.errorcode import ER_UNKNOWN_ERROR

from ..core.config import DorisConfig
from ..core.connection_pools import ConnectionPools, EngineType
from ..core.exceptions import QueryTimeoutError
from .base import BaseConnector
from .doris_session import DorisSession

# Doris sends query timeouts as a generic MySQL server error. Backend errors
# include a host and status prefix.
_QUERY_TIMEOUT_MESSAGE = re.compile(
    r"(?:^|detailMessage = )(?:"
    r"(?:\[(?:TIMEOUT|CANCELLED|INTERNAL_ERROR)\]\s*)?"
    r"query (?:timeout(?:, query id = [0-9a-f-]+)?|is timeout, killed by timeout checker"
    r"|[0-9a-f-]+ get result timeout, get result duration \d+ ms)"
    r"|\([^()\s]+\)\[TIMEOUT\]FragmentMgr cancel worker going to cancel timeout instance"
    r")\s*$",
    re.IGNORECASE,
)


class DorisConnector(BaseConnector):
    """Doris database connector."""

    def __init__(self, config: DorisConfig, pool_manager: Optional[ConnectionPools] = None):
        super().__init__(config, EngineType.DORIS, pool_manager)

    def execute_query(
        self,
        sql: str,
        database: Optional[str] = None,
        *,
        params: Optional[Sequence[Any]] = None,
        timeout_seconds: Optional[int] = None,
    ) -> tuple[list[dict[str, Any]], list[str], float]:
        """Run one read query, optionally setting a Doris execution timeout in seconds."""
        if timeout_seconds is None:
            return super().execute_query(sql, database, params=params)
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int):
            raise TypeError("timeout_seconds must be an integer")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")

        def execute(conn: MySQLConnectionAbstract) -> tuple[list[dict[str, Any]], list[str], float]:
            with conn.cursor() as cursor:
                cursor.execute("SET SESSION query_timeout = %s", (timeout_seconds,))
            try:
                return self._execute_query_on_connection(conn, sql, database, params=params)
            except Error as error:
                if error.errno == ER_UNKNOWN_ERROR and _QUERY_TIMEOUT_MESSAGE.search(error.msg or ""):
                    raise QueryTimeoutError("Doris query execution timed out", engine="doris") from error
                raise

        return self._run_query(sql, database, execute, self.discard_connection)

    @contextmanager
    def session(self) -> Iterator[DorisSession]:
        """Run sequential statements on one Doris connection within a with block."""
        session = DorisSession(self.get_connection(), self.discard_connection)
        try:
            yield session
        finally:
            session._close()
