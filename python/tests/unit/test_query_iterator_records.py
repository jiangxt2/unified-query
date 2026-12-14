"""Unit tests for query_iterator row_mode and column metadata (issue #53)."""

from types import SimpleNamespace

import pytest

from unified_query.connectors.base import BaseConnector, ColumnInfo, _QueryIterator
from unified_query.core.connection_pools import EngineType


class _FakeCursor:
    def __init__(self, rows, description, connector):
        self._rows = rows
        self._index = 0
        self.description = description
        self._connector = connector
        self.arraysize = 0
        self.closed = False

    def execute(self, sql, params=None, **kwargs):
        self._connector.executes += 1
        if self._connector.fail_execute:
            raise RuntimeError("execute failed")

    def fetchone(self):
        if self._index >= len(self._rows):
            return None
        row = self._rows[self._index]
        self._index += 1
        return row

    def close(self):
        self.closed = True


class _FakeConn:
    def __init__(self, rows, description, connector):
        self._rows = rows
        self._description = description
        self._connector = connector
        self.cursors = []

    def cursor(self, dictionary=False):
        cursor = _FakeCursor(self._rows, self._description, self._connector)
        self.cursors.append((dictionary, cursor))
        return cursor


class _FakeConnector:
    _is_http = False
    _is_native = False
    _dbapi_dialect = "mysql"

    def __init__(self, rows, description, *, dbapi_dialect="mysql", fail_execute=False):
        self.rows = rows
        self.description = description
        self._dbapi_dialect = dbapi_dialect
        self.fail_execute = fail_execute
        self.config = SimpleNamespace(query_timeout=0)
        self.returned = []
        self.events = []
        self.borrows = 0
        self.returns = 0
        self.executes = 0

    def get_connection(self):
        self.borrows += 1
        return _FakeConn(self.rows, self.description, self)

    def return_connection(self, conn):
        self.returns += 1
        self.returned.append(conn)

    def _build_event_base(self, phase, sql, database):
        return SimpleNamespace(
            query_id="q", engine="doris", host="h", port=1, database=database, sql_hash="x", sql_preview=sql[:10]
        )

    def _fire_event(self, event):
        self.events.append(event)


class _FakeHttpStream:
    def __init__(self, rows, names, types=None):
        self.source = SimpleNamespace(column_names=list(names))
        if types is not None:
            self.source.column_types = list(types)
        self._rows = rows
        self._index = 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def __iter__(self):
        return self

    def __next__(self):
        if self._index >= len(self._rows):
            raise StopIteration
        row = self._rows[self._index]
        self._index += 1
        return row


class _FakeHttpConn:
    def __init__(self, stream):
        self._stream = stream

    def query_rows_stream(self, sql, parameters=None):
        return self._stream


class _FakeHttpConnector:
    _is_http = True
    _is_native = False
    _dbapi_dialect = "mysql"

    def __init__(self, stream):
        self._stream = stream
        self.returned = []

    def get_connection(self):
        return _FakeHttpConn(self._stream)

    def return_connection(self, conn):
        self.returned.append(conn)

    def _build_event_base(self, phase, sql, database):
        return SimpleNamespace(
            query_id="q", engine="clickhouse", host="h", port=1, database=database, sql_hash="x", sql_preview=sql[:10]
        )

    def _fire_event(self, event):
        return None


class _FakeNativeStream:
    def __init__(self, columns, rows):
        self._items = [columns] + list(rows)
        self._index = 0

    def __iter__(self):
        return self

    def __next__(self):
        if self._index >= len(self._items):
            raise StopIteration
        item = self._items[self._index]
        self._index += 1
        return item


class _FakeNativeConn:
    def __init__(self, stream):
        self._stream = stream

    def execute(self, sql):
        return None

    def execute_iter(self, sql, params=None, with_column_types=False):
        return self._stream

    def disconnect(self):
        return None


class _FakeNativeConnector:
    _is_http = False
    _is_native = True
    _dbapi_dialect = "mysql"

    def __init__(self, stream):
        self._stream = stream
        self.returned = []

    def get_connection(self):
        return _FakeNativeConn(self._stream)

    def return_connection(self, conn):
        self.returned.append(conn)

    def _build_event_base(self, phase, sql, database):
        return SimpleNamespace(
            query_id="q", engine="clickhouse", host="h", port=1, database=database, sql_hash="x", sql_preview=sql[:10]
        )

    def _fire_event(self, event):
        return None


def test_dict_mode_returns_dict_rows_and_exposes_columns():
    connector = _FakeConnector([{"id": 2}], [("id", 3)])
    iterator = _QueryIterator(connector, "SELECT 1 AS id", None, None, 1000)
    assert iterator.columns == [ColumnInfo("id", 3)]
    assert list(iterator) == [{"id": 2}]
    assert connector.returned and connector.returned[0].cursors[0][0] is True  # dictionary=True


def test_tuple_mode_preserves_duplicate_columns_and_order():
    connector = _FakeConnector([(1, 2)], [("id", 3), ("id", 3)])
    iterator = _QueryIterator(connector, "SELECT 1 AS id, 2 AS id", None, None, 1000, "tuple")
    assert iterator.columns == [ColumnInfo("id", 3), ColumnInfo("id", 3)]
    assert list(iterator) == [(1, 2)]
    assert connector.returned and connector.returned[0].cursors[0][0] is False  # positional cursor


def test_zero_row_result_still_exposes_columns():
    connector = _FakeConnector([], [("id", 3), ("name", 253)])
    iterator = _QueryIterator(connector, "SELECT id, name FROM t WHERE 1=0", None, None, 1000, "tuple")
    assert iterator.columns == [ColumnInfo("id", 3), ColumnInfo("name", 253)]
    assert list(iterator) == []
    assert connector.returned


def test_early_exit_returns_connection():
    connector = _FakeConnector([(1, 2), (3, 4)], [("a", 3), ("b", 3)])
    iterator = _QueryIterator(connector, "SELECT a, b FROM t", None, None, 1000, "tuple")
    with iterator:
        assert next(iterator) == (1, 2)
    assert connector.returned
    assert connector.returned[0].cursors[0][1].closed is True


def test_columns_after_close_does_not_start_or_execute():
    connector = _FakeConnector([(1,)], [("a", 3)])
    iterator = _QueryIterator(connector, "SELECT 1", None, None, 1000, "tuple")
    iterator.close()
    assert (connector.borrows, connector.executes, connector.returns) == (0, 0, 0)
    with pytest.raises(RuntimeError, match="column metadata"):
        iterator.columns
    assert (connector.borrows, connector.executes, connector.returns) == (0, 0, 0)


def test_columns_after_failed_start_does_not_retry():
    connector = _FakeConnector([(1,)], [("a", 3)], fail_execute=True)
    iterator = _QueryIterator(connector, "SELECT 1", None, None, 1000, "tuple")
    with pytest.raises(RuntimeError):
        iterator.columns
    counts = (connector.borrows, connector.executes, connector.returns)
    assert counts == (1, 1, 1)
    with pytest.raises(RuntimeError, match="column metadata"):
        iterator.columns
    assert (connector.borrows, connector.executes, connector.returns) == counts


def test_columns_after_successful_close_returns_cached_metadata():
    connector = _FakeConnector([(1, 2)], [("a", 3), ("b", 3)])
    iterator = _QueryIterator(connector, "SELECT 1", None, None, 1000, "tuple")
    assert [column.name for column in iterator.columns] == ["a", "b"]
    assert list(iterator) == [(1, 2)]
    counts = (connector.borrows, connector.executes, connector.returns)
    assert [column.name for column in iterator.columns] == ["a", "b"]
    assert (connector.borrows, connector.executes, connector.returns) == counts


def test_hive_columns_preserve_dots_while_dict_keys_strip_prefix():
    connector = _FakeConnector([("v1", "v2")], [("db.t.a", 3), ("x.y", 3)], dbapi_dialect="hive")
    iterator = _QueryIterator(connector, "SELECT a, x FROM t", None, None, 1000)  # dict mode
    assert [column.name for column in iterator.columns] == ["db.t.a", "x.y"]
    assert next(iterator) == {"a": "v1", "y": "v2"}


def test_hive_tuple_mode_returns_positional_tuples():
    connector = _FakeConnector([(1, 2)], [("db.t.a", 3), ("db.t.b", 3)], dbapi_dialect="hive")
    iterator = _QueryIterator(connector, "SELECT a, b FROM t", None, None, 1000, "tuple")
    assert [column.name for column in iterator.columns] == ["db.t.a", "db.t.b"]
    assert list(iterator) == [(1, 2)]


def test_clickhouse_http_tuple_mode_returns_tuples_with_types():
    stream = _FakeHttpStream([(1, 2)], ["a", "b"], ["Int32", "Int32"])
    connector = _FakeHttpConnector(stream)
    iterator = _QueryIterator(connector, "SELECT a, b FROM t", None, None, 1000, "tuple")
    assert iterator.columns == [ColumnInfo("a", "Int32"), ColumnInfo("b", "Int32")]
    assert list(iterator) == [(1, 2)]


def test_clickhouse_native_tuple_mode_returns_tuples_with_types():
    stream = _FakeNativeStream([("a", "Int32"), ("b", "Int32")], [(1, 2)])
    connector = _FakeNativeConnector(stream)
    iterator = _QueryIterator(connector, "SELECT a, b FROM t", None, None, 1000, "tuple")
    assert iterator.columns == [ColumnInfo("a", "Int32"), ColumnInfo("b", "Int32")]
    assert list(iterator) == [(1, 2)]


def test_row_mode_validation():
    doris = BaseConnector(SimpleNamespace(), EngineType.DORIS)
    with pytest.raises(ValueError):
        doris.query_iterator("SELECT 1", row_mode="bogus")
    postgres = BaseConnector(SimpleNamespace(), EngineType.POSTGRESQL)
    with pytest.raises(ValueError):
        postgres.query_iterator("SELECT 1", row_mode="tuple")
