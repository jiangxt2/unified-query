"""
Doris database connector.
"""
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Optional

from ..core.config import DorisConfig
from ..core.connection_pools import ConnectionPools, EngineType
from .base import BaseConnector
from .doris_session import DorisSession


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
    ) -> DorisQueryResult:
        """Run one read query and return up to max_rows rows with a truncation flag."""
        if isinstance(max_rows, bool) or not isinstance(max_rows, int):
            raise TypeError("max_rows must be an integer")
        if max_rows <= 0:
            raise ValueError("max_rows must be positive")
        if params is not None and (
            not isinstance(params, Sequence) or isinstance(params, (Mapping, str, bytes, bytearray, memoryview))
        ):
            raise TypeError("Doris query params must be a sequence of positional values")
        bound_params = tuple(params) if params is not None else None

        conn = self.get_connection()
        reusable = False
        try:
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

    @contextmanager
    def session(self) -> Iterator[DorisSession]:
        """Run sequential statements on one Doris connection within a with block."""
        session = DorisSession(self.get_connection(), self.discard_connection)
        try:
            yield session
        finally:
            session._close()
