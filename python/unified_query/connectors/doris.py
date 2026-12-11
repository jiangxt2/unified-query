"""
Doris database connector.
"""
import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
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


def _validate_timeout_seconds(timeout_seconds: int | None) -> None:
    if timeout_seconds is None:
        return
    if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int):
        raise TypeError("timeout_seconds must be an integer")
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")


@contextmanager
def _query_timeout(conn: MySQLConnectionAbstract, timeout_seconds: int | None) -> Iterator[None]:
    if timeout_seconds is None:
        yield
        return

    with conn.cursor() as cursor:
        cursor.execute("SET SESSION query_timeout = %s", (timeout_seconds,))
    try:
        yield
    except Error as error:
        if error.errno == ER_UNKNOWN_ERROR and _QUERY_TIMEOUT_MESSAGE.search(error.msg or ""):
            raise QueryTimeoutError("Doris query execution timed out", engine="doris") from error
        raise


@dataclass(frozen=True)
class DorisQueryColumn:
    """Column name and MySQL protocol type code reported by the driver."""

    name: str
    type_code: int


@dataclass(frozen=True)
class DorisQueryResult:
    """A bounded prefix of a Doris result, with columns in projection order."""

    rows: list[tuple[Any, ...]]
    columns: list[DorisQueryColumn]
    truncated: bool


class DorisConnector(BaseConnector):
    """Doris database connector."""

    def __init__(self, config: DorisConfig, pool_manager: Optional[ConnectionPools] = None):
        super().__init__(config, EngineType.DORIS, pool_manager)

    def query_result(
        self,
        sql: str,
        *,
        max_rows: int,
        params: Sequence[Any] | None = None,
        timeout_seconds: int | None = None,
    ) -> DorisQueryResult:
        """Read up to max_rows rows, optionally setting a Doris execution timeout in seconds."""
        if isinstance(max_rows, bool) or not isinstance(max_rows, int):
            raise TypeError("max_rows must be an integer")
        if max_rows <= 0:
            raise ValueError("max_rows must be positive")
        if params is not None and (
            not isinstance(params, Sequence) or isinstance(params, (Mapping, str, bytes, bytearray, memoryview))
        ):
            raise TypeError("Doris query params must be a sequence of positional values")
        bound_params = tuple(params) if params is not None else None
        _validate_timeout_seconds(timeout_seconds)

        conn = self.get_connection()
        reusable = False
        try:
            with _query_timeout(conn, timeout_seconds):
                cursor = conn.cursor(buffered=False)
                cursor.execute(sql, bound_params)
                if cursor.description is None:
                    raise ValueError("Doris query_result requires a result set")
                columns = [DorisQueryColumn(column[0], column[1]) for column in cursor.description]

                rows: list[tuple[Any, ...]] = []
                for _ in range(max_rows):
                    row = cursor.fetchone()
                    if row is None:
                        break
                    rows.append(tuple(row))

                truncated = len(rows) == max_rows and cursor.fetchone() is not None
                if not truncated:
                    if cursor.nextset():
                        raise ValueError("Doris query_result requires a single result set")
                    cursor.close()
                    reusable = True
                return DorisQueryResult(rows=rows, columns=columns, truncated=truncated)
        finally:
            if reusable:
                self.return_connection(conn)
            else:
                self.discard_connection(conn)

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
        _validate_timeout_seconds(timeout_seconds)

        def execute(conn: MySQLConnectionAbstract) -> tuple[list[dict[str, Any]], list[str], float]:
            with _query_timeout(conn, timeout_seconds):
                return self._execute_query_on_connection(conn, sql, database, params=params)

        return self._run_query(sql, database, execute, self.discard_connection)

    @contextmanager
    def session(self) -> Iterator[DorisSession]:
        """Run sequential statements on one Doris connection within a with block."""
        session = DorisSession(self.get_connection(), self.discard_connection)
        try:
            yield session
        finally:
            session._close()
