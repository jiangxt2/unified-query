"""Connection-bound execution for Doris."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from types import TracebackType
from typing import Any, cast

from mysql.connector.abstracts import MySQLConnectionAbstract, MySQLCursorAbstract


@dataclass(frozen=True)
class StatementResult:
    """Rows and columns, or an affected-row count for a command."""

    rows: list[dict[str, Any]] | None
    columns: list[str]
    affected_rows: int | None


def _finish_result(cursor: MySQLCursorAbstract) -> None:
    if cursor.nextset():
        raise RuntimeError("A Doris session statement must produce at most one result")
    cursor.close()


class DorisSession:
    """Execute statements sequentially on a connection held by DorisConnector.session()."""

    def __init__(
        self,
        connection: MySQLConnectionAbstract,
        discard_connection: Callable[[MySQLConnectionAbstract], None],
    ) -> None:
        self._connection: MySQLConnectionAbstract | None = connection
        self._discard_connection = discard_connection
        self._active_result: _DorisQueryIterator | None = None
        self._transaction_active = False

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Commit supported Doris writes on normal exit or roll them back on error.

        Leave BEGIN, COMMIT, and ROLLBACK to the context inside the block.
        Use a separate session for manual transaction control. A successful
        manual COMMIT inside the block commits the writes early, so a later
        exception cannot roll them back.
        """
        if self._transaction_active:
            raise RuntimeError("Doris transactions cannot be nested")

        connection = self._ready_connection()
        try:
            # Parameter binding may query sql_mode on first use, which Doris disallows inside a transaction.
            _ = connection.sql_mode
        except BaseException:
            self._close()
            raise

        # Doris 4.0.6 acknowledges the driver's START TRANSACTION without starting a transaction.
        self.execute("BEGIN")
        self._transaction_active = True
        try:
            yield
        except BaseException as error:
            if self._connection is not None:
                try:
                    self.execute("ROLLBACK")
                except Exception:
                    self._close()
                    error.add_note("Doris transaction rollback failed")
            raise
        else:
            if self._connection is None or self._active_result is not None:
                self._close()
                raise RuntimeError("Cannot commit a Doris transaction on an unusable session")
            try:
                self.execute("COMMIT")
            except Exception as error:
                raise RuntimeError("Doris COMMIT outcome could not be confirmed; check it before retrying") from error
        finally:
            self._transaction_active = False

    def execute(self, sql: str, *, params: Sequence[Any] | None = None) -> StatementResult:
        """Execute one statement and materialize its result, if any."""
        cursor = self._execute(sql, params)
        try:
            if cursor.description is None:
                affected_rows = cursor.rowcount
                result = StatementResult(None, [], affected_rows if affected_rows >= 0 else None)
            else:
                columns = [column[0] for column in cursor.description]
                rows = cast(list[dict[str, Any]], cursor.fetchall())
                result = StatementResult(rows, columns, None)
            _finish_result(cursor)
            return result
        except BaseException:
            self._close()
            raise

    def query_iterator(self, sql: str, *, params: Sequence[Any] | None = None) -> _DorisQueryIterator:
        """Stream rows from one statement. Exhaust the iterator to continue the session."""
        cursor = self._execute(sql, params)
        if cursor.description is None:
            self._close()
            raise ValueError("Doris session query_iterator requires a result set")
        self._active_result = _DorisQueryIterator(self, cursor)
        return self._active_result

    def _ready_connection(self) -> MySQLConnectionAbstract:
        connection = self._connection
        if connection is None:
            raise RuntimeError("Doris session is closed")
        if self._active_result is not None:
            raise RuntimeError("Exhaust the active Doris result before executing another statement")
        return connection

    def _execute(self, sql: str, params: Sequence[Any] | None) -> MySQLCursorAbstract:
        connection = self._ready_connection()
        if params is not None and (
            not isinstance(params, Sequence) or isinstance(params, (Mapping, str, bytes, bytearray, memoryview))
        ):
            raise TypeError("Doris session params must be a sequence of positional values")
        bound_params = tuple(params) if params is not None else None
        try:
            cursor = connection.cursor(dictionary=True, buffered=False)
            cursor.execute(sql, bound_params)
            return cursor
        except BaseException:
            self._close()
            raise

    def _close(self) -> None:
        connection, self._connection = self._connection, None
        result, self._active_result = self._active_result, None
        if result is not None:
            result._cursor = None
        if connection is not None:
            self._discard_connection(connection)


class _DorisQueryIterator(Iterator[dict[str, Any]]):
    """A stream that holds the session's cursor until it is exhausted or abandoned."""

    def __init__(self, session: DorisSession, cursor: MySQLCursorAbstract) -> None:
        self._session = session
        self._cursor: MySQLCursorAbstract | None = cursor

    def __next__(self) -> dict[str, Any]:
        cursor = self._cursor
        if cursor is None:
            raise StopIteration
        try:
            row = cursor.fetchone()
            if row is not None:
                return cast(dict[str, Any], row)
            _finish_result(cursor)
        except BaseException:
            self.close()
            raise
        self._cursor = None
        self._session._active_result = None
        raise StopIteration

    def close(self) -> None:
        """End the session if the iterator has not reached exhaustion."""
        if self._cursor is not None:
            self._session._close()

    def __enter__(self) -> _DorisQueryIterator:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()
