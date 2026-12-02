"""
Protocol handler.

Provide a unified interface for HTTP, MySQL, and native TCP protocols.
"""

import logging
import time
import types
from contextlib import contextmanager
from typing import Any, Iterator, List, Optional, Sequence, Tuple

from mysql.connector import Error

from ..core.sql_safe import validate_identifier

logger = logging.getLogger(__name__)


class ProtocolHandler:
    """
    Protocol handler.

    Provide a unified interface over HTTP and MySQL protocol differences.
    """

    @staticmethod
    def execute_query(
        conn,
        sql: str,
        database: str = None,
        params: Optional[Sequence[Any]] = None,
        is_http: bool = False,
        is_native: bool = False,
        dbapi_dialect: str = "mysql",
        query_timeout: int = 0,
    ):
        """
        Execute a query.

        Args:
            conn: Database connection
            sql: SQL statement
            database: Database name (optional)
            params: Query parameters (optional; native supports dict named parameters %(name)s or
                    list/tuple positional parameters %s)
            is_http: Whether to use HTTP
            is_native: Whether to use native TCP (takes precedence over is_http)

        Returns:
            (results, columns, duration)
        """
        if is_native:
            return ProtocolHandler._execute_query_native(conn, sql, database, params)
        if is_http:
            return ProtocolHandler._execute_query_http(conn, sql, database, params)
        if dbapi_dialect == "postgresql":
            return ProtocolHandler._execute_query_postgresql(conn, sql, database, params)
        if dbapi_dialect == "hive":
            return ProtocolHandler._execute_query_hive(conn, sql, database, params, query_timeout)
        return ProtocolHandler._execute_query_mysql(conn, sql, database, params)

    @staticmethod
    def _execute_query_http(conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None):
        """Execute an HTTP query."""
        start_time = time.time()
        if database:
            safe_database = validate_identifier(database, "database")
            # ClickHouse HTTP has no session state; USE does not persist.
            # Set client.database so clickhouse-connect sends the database in HTTP requests.
            conn.database = safe_database

        result = conn.query(sql, parameters=params)
        execution_time = (time.time() - start_time) * 1000

        columns = list(result.column_names)
        rows = [dict(zip(columns, row)) for row in result.result_rows]

        return rows, columns, execution_time

    @staticmethod
    def _scan_percent_tokens(
        sql: str,
        replace_positional: bool = False,
        recognize_named: bool = False,
    ) -> Tuple[str, int, int, bool]:
        """Scan Python-style parameter markers in SQL.

        Return ``(sql, positional_count, named_count, literal_percent)``.
        Skip string literals, backtick identifiers, and ``--``/``/* */`` comments,
        but flag unescaped ``%`` in them as ``literal_percent``. Preserve ``%%``
        as a safe literal percent under Python ``%`` formatting.

        ``replace_positional`` converts ``%s`` to the native driver's
        ``%(pN)s``. ``recognize_named`` validates dict parameter markers
        ``%(name)s`` without treating them as literal percent signs.
        """
        parts = []
        positional_count = 0
        named_count = 0
        literal_percent = False
        i, n = 0, len(sql)

        while i < n:
            c = sql[i]
            if c in ("'", '"', "`"):
                quote = c
                j = i + 1
                while j < n:
                    if sql[j] == "\\":
                        j += 2
                        continue
                    if sql[j] == quote:
                        if j + 1 < n and sql[j + 1] == quote:
                            j += 2
                            continue
                        j += 1
                        break
                    j += 1
                segment = sql[i:j]
                literal_percent |= ProtocolHandler._has_unescaped_percent(segment)
                parts.append(segment)
                i = j
                continue

            if c == "-" and i + 1 < n and sql[i + 1] == "-":
                j = sql.find("\n", i)
                if j == -1:
                    j = n
                segment = sql[i:j]
                literal_percent |= ProtocolHandler._has_unescaped_percent(segment)
                parts.append(segment)
                i = j
                continue

            if c == "/" and i + 1 < n and sql[i + 1] == "*":
                j = sql.find("*/", i + 2)
                if j == -1:
                    j = n
                else:
                    j += 2
                segment = sql[i:j]
                literal_percent |= ProtocolHandler._has_unescaped_percent(segment)
                parts.append(segment)
                i = j
                continue

            if c == "%" and i + 1 < n and sql[i + 1] == "s":
                positional_count += 1
                if replace_positional:
                    parts.append(f"%(p{positional_count - 1})s")
                else:
                    parts.append("%s")
                i += 2
                continue

            if c == "%" and i + 1 < n and sql[i + 1] == "%":
                # Python %-formatting treats %% as one literal percent. Keep
                # the escape intact for clickhouse-driver and do not reject it
                # as an unsupported literal percent.
                parts.append("%%")
                i += 2
                continue

            if c == "%" and recognize_named and i + 3 < n and sql[i + 1] == "(":
                end = sql.find(")s", i + 2)
                if end != -1:
                    name = sql[i + 2 : end]
                    if name:
                        named_count += 1
                        parts.append(sql[i : end + 2])
                        i = end + 2
                        continue

            if c == "%":
                literal_percent = True
            parts.append(c)
            i += 1

        return "".join(parts), positional_count, named_count, literal_percent

    @staticmethod
    def _has_unescaped_percent(text: str) -> bool:
        """Return whether ``text`` contains a percent not escaped as ``%%``."""
        i = 0
        while i < len(text):
            if text[i] != "%":
                i += 1
                continue
            if i + 1 < len(text) and text[i + 1] == "%":
                i += 2
                continue
            return True
        return False

    @staticmethod
    def _validate_hive_params(sql: str, params: Optional[Sequence[Any]]) -> None:
        if not isinstance(params, dict):
            return
        _, positional_count, _, literal_percent = ProtocolHandler._scan_percent_tokens(sql, recognize_named=True)
        if positional_count:
            raise ValueError("Hive dict parameters require %(name)s named placeholders, not %s positional placeholders")
        if literal_percent:
            raise ValueError("Hive dict parameter binding rejects unescaped '%' in SQL; use '%%'")

    @staticmethod
    def _substitute_placeholders(sql: str) -> Tuple[str, int, bool]:
        """Scan and replace ``%s`` placeholders in SQL."""
        new_sql, positional_count, _, literal_percent = ProtocolHandler._scan_percent_tokens(
            sql, replace_positional=True
        )
        return new_sql, positional_count, literal_percent

    @staticmethod
    def _first_sql_keyword(sql: str) -> str:
        """Return the first SQL keyword after leading whitespace and comments."""
        i, n = 0, len(sql)
        while i < n:
            while i < n and sql[i].isspace():
                i += 1
            if sql.startswith("--", i):
                newline = sql.find("\n", i + 2)
                i = n if newline == -1 else newline + 1
                continue
            if sql.startswith("/*", i):
                end = sql.find("*/", i + 2)
                if end == -1:
                    return ""
                i = end + 2
                continue
            break

        start = i
        while i < n and (sql[i].isalpha() or sql[i] == "_"):
            i += 1
        return sql[start:i].upper()

    @staticmethod
    def _normalize_insert_data(params):
        """Normalize a scalar list/tuple to one clickhouse-driver data row."""
        if isinstance(params, types.GeneratorType) or not params:
            return params

        first = params[0]
        if isinstance(first, (list, tuple, dict)):
            return params

        # clickhouse-driver treats each tuple/list element as a row; wrap a scalar sequence
        # in a single row to match MySQL cursor.execute semantics.
        return [tuple(params)]

    @staticmethod
    def _native_bind_params(sql: str, params: Optional[Sequence[Any]]):
        """Adapt native parameters and return (sql, params).

        clickhouse-driver dispatches by parameter type (client.py is_insert:
        list/tuple/generator is INSERT data); SELECT parameters must use dict
        named markers %(name)s. The driver ignores the SQL verb, so distinguish:

        - dict (named parameters): pass through but reject literal ``%`` and misused ``%s``
        - INSERT/REPLACE without %s: use the driver is_insert batch path;
          pass row lists, dict lists, and generators through; wrap scalar list/tuple
          as one row. The driver does not format SQL on this path, so literal % is safe.
        - INSERT/REPLACE with %s: single-row parameter insertion (matching MySQL cursor.execute
          semantics), converted to named parameters on the ordinary query path.
        - Non-INSERT list/tuple (%s positional parameters): convert to %(pN)s,
          skip literals and comments during scanning, and validate the count;
          reject non-placeholder %, since the driver uses Python % to format
          the entire SQL and would corrupt literal percent signs.
        """
        if params is None:
            return sql, params

        if isinstance(params, dict):
            _, positional_count, _, literal_percent = ProtocolHandler._scan_percent_tokens(sql, recognize_named=True)
            if positional_count:
                raise ValueError("native protocol dict parameters require %(name)s named placeholders, not %s positional placeholders")
            if literal_percent:
                raise ValueError(
                    "native parameter binding rejects literal '%' in SQL strings, comments, or LIKE patterns: "
                    "clickhouse-driver formats the entire SQL with Python %, corrupting literal %, "
                    "remove the character or execute without parameters"
                )
            return sql, params

        if not isinstance(params, (list, tuple, types.GeneratorType)):
            raise TypeError(f"native protocol does not support {type(params).__name__} parameters")

        is_insert_stmt = ProtocolHandler._first_sql_keyword(sql) in ("INSERT", "REPLACE")
        new_sql, count, literal_percent = ProtocolHandler._substitute_placeholders(sql)

        # INSERT/REPLACE data path: no actual placeholders, so use driver is_insert dispatch.
        if is_insert_stmt and count == 0:
            return sql, ProtocolHandler._normalize_insert_data(params)
        if isinstance(params, types.GeneratorType):
            raise TypeError("native generator parameters only support INSERT data without placeholders")
        if literal_percent:
            raise ValueError(
                "native parameter binding rejects literal '%' in SQL strings, comments, or LIKE patterns: "
                "clickhouse-driver formats the entire SQL with Python %, corrupting literal %, "
                "remove the character or execute without parameters"
            )
        if count != len(params):
            raise ValueError(f"native parameter count mismatch: SQL has {count} %s placeholders but {len(params)} values")
        return new_sql, {f"p{i}": v for i, v in enumerate(params)}

    @staticmethod
    @contextmanager
    def _native_database_scope(conn, database: Optional[str]):
        """Run a native operation in ``database`` and restore the session DB.

        ``USE`` changes the server-side session, while clickhouse-driver keeps
        the original database on ``conn.connection.database``.  The pool also
        restores its configured database on return, but ProtocolHandler is a
        public low-level entry point and must be safe when used directly.
        """
        if database is None:
            yield None
            return

        safe_database = validate_identifier(database, "database")
        native_connection = getattr(conn, "connection", None)
        original_database = getattr(native_connection, "database", None)
        if not isinstance(original_database, str) or not original_database:
            original_database = None

        conn.execute(f"USE {safe_database}")

        def restore() -> None:
            if original_database is None or original_database == safe_database:
                return
            safe_original = validate_identifier(original_database, "database")
            conn.execute(f"USE {safe_original}")

        try:
            yield safe_database
        except BaseException:
            try:
                restore()
            except Exception:
                logger.exception("Failed to restore native database after an operation error")
            raise
        else:
            restore()

    @staticmethod
    def _execute_query_native(conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None):
        """Execute a native TCP query."""
        start_time = time.time()
        if ProtocolHandler._first_sql_keyword(sql) in ("INSERT", "REPLACE"):
            raise ValueError(
                "native execute_query only supports queries; use execute_update or insert_batch for INSERT/REPLACE"
            )

        with ProtocolHandler._native_database_scope(conn, database):
            sql, params = ProtocolHandler._native_bind_params(sql, params)
            # with_column_types=True returns (rows, [(col_name, col_type), ...]).
            data, columns_with_types = conn.execute(sql, params, with_column_types=True)
        execution_time = (time.time() - start_time) * 1000

        columns = [c[0] for c in columns_with_types]
        rows = [dict(zip(columns, row)) for row in data]

        return rows, columns, execution_time

    @staticmethod
    def _execute_query_mysql(conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None):
        """Execute a MySQL protocol query."""
        cursor = conn.cursor(dictionary=True)
        try:
            if database:
                safe_database = validate_identifier(database, "database")
                cursor.execute(f"USE {safe_database}")

            start_time = time.time()
            if params is not None:
                cursor.execute(sql, params)
            else:
                cursor.execute(sql)
            results = cursor.fetchall()
            execution_time = (time.time() - start_time) * 1000

            columns = [desc[0] for desc in cursor.description] if cursor.description else []

            return results, columns, execution_time
        finally:
            cursor.close()

    @staticmethod
    def _execute_query_postgresql(conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None):
        """PostgreSQL DB-API query using the connection's ``dict_row`` factory."""
        cursor = conn.cursor()
        try:
            ProtocolHandler._set_postgresql_schema(cursor, database)
            start_time = time.time()
            cursor.execute(sql, params) if params is not None else cursor.execute(sql)
            results = cursor.fetchall()
            execution_time = (time.time() - start_time) * 1000
            columns = [desc.name for desc in cursor.description] if cursor.description else []
            return results, columns, execution_time
        finally:
            cursor.close()

    @staticmethod
    def _execute_query_hive(
        conn,
        sql: str,
        database: str = None,
        params: Optional[Sequence[Any]] = None,
        query_timeout: int = 0,
    ):
        """HiveServer2 DB-API query mapped to dictionaries."""
        ProtocolHandler._validate_hive_params(sql, params)
        cursor = conn.cursor()
        try:
            if database:
                safe_database = validate_identifier(database, "database")
                cursor.execute(f"USE `{safe_database}`")
            start_time = time.time()
            configuration = {"hive.query.timeout.seconds": str(query_timeout)} if query_timeout > 0 else None
            cursor.execute(sql, params, configuration=configuration)
            raw_rows = cursor.fetchall()
            execution_time = (time.time() - start_time) * 1000
            columns = [description[0].split(".")[-1] for description in (cursor.description or [])]
            return [dict(zip(columns, row)) for row in raw_rows], columns, execution_time
        finally:
            cursor.close()

    @staticmethod
    def execute_update(
        conn,
        sql: str,
        database: str = None,
        params: Optional[Sequence[Any]] = None,
        is_http: bool = False,
        supports_transactions: bool = True,
        is_native: bool = False,
        dbapi_dialect: str = "mysql",
        query_timeout: int = 0,
    ):
        """
        Execute an update statement.

        Args:
            conn: Database connection
            sql: SQL statement
            database: Database name (optional)
            params: Query parameters (optional)
            is_http: Whether to use HTTP
            supports_transactions: Whether transactions are supported
            is_native: Whether to use native TCP (takes precedence over is_http; placed last for positional compatibility)

        Returns:
            (affected_rows, duration)
        """
        if is_native:
            return ProtocolHandler._execute_update_native(conn, sql, database, params)
        if is_http:
            return ProtocolHandler._execute_update_http(conn, sql, database, params)
        if dbapi_dialect == "postgresql":
            return ProtocolHandler._execute_update_postgresql(conn, sql, database, params)
        if dbapi_dialect == "hive":
            return ProtocolHandler._execute_update_hive(conn, sql, database, params, query_timeout)
        return ProtocolHandler._execute_update_mysql(conn, sql, database, params, supports_transactions)

    @staticmethod
    def _execute_update_http(conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None):
        """Execute an HTTP update."""
        start_time = time.time()
        if database:
            safe_database = validate_identifier(database, "database")
            # ClickHouse HTTP has no session state; set the default database through client.database.
            conn.database = safe_database

        # Use query rather than command because clickhouse-connect query supports parameter binding.
        result = conn.query(sql, parameters=params)
        execution_time = (time.time() - start_time) * 1000

        # Try to extract the affected row count from the response.
        affected_rows = 0
        if hasattr(result, "rows_affected"):
            affected_rows = result.rows_affected or 0
        elif hasattr(result, "summary"):
            summary = result.summary
            if hasattr(summary, "rows_read"):
                affected_rows = getattr(summary, "rows_read", 0) or 0
            elif hasattr(summary, "written_rows"):
                affected_rows = getattr(summary, "written_rows", 0) or 0

        return affected_rows, execution_time

    @staticmethod
    def _execute_update_native(conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None):
        """Execute a native TCP update."""
        start_time = time.time()
        with ProtocolHandler._native_database_scope(conn, database):
            sql, params = ProtocolHandler._native_bind_params(sql, params)
            result = conn.execute(sql, params)
        execution_time = (time.time() - start_time) * 1000

        # For INSERT data (params is a list), the driver returns inserted rows from send_data;
        # other DML/DDL returns an empty list, mapped to 0.
        affected = result if isinstance(result, int) else 0
        return affected, execution_time

    @staticmethod
    def _execute_update_mysql(
        conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None, supports_transactions: bool = True
    ):
        """Execute a MySQL protocol update."""
        cursor = conn.cursor()
        try:
            if database:
                safe_database = validate_identifier(database, "database")
                cursor.execute(f"USE {safe_database}")

            start_time = time.time()
            if params is not None:
                cursor.execute(sql, params)
            else:
                cursor.execute(sql)

            if supports_transactions:
                conn.commit()

            execution_time = (time.time() - start_time) * 1000

            return cursor.rowcount, execution_time
        except Error as e:
            if conn and supports_transactions:
                conn.rollback()
            raise RuntimeError(f"Update execution failed: {e}")
        finally:
            cursor.close()

    @staticmethod
    def _execute_update_postgresql(conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None):
        """PostgreSQL update with commit/rollback on the borrowed connection."""
        cursor = conn.cursor()
        try:
            ProtocolHandler._set_postgresql_schema(cursor, database)
            start_time = time.time()
            cursor.execute(sql, params) if params is not None else cursor.execute(sql)
            affected_rows = cursor.rowcount
            conn.commit()
            return affected_rows, (time.time() - start_time) * 1000
        except Exception as exc:
            conn.rollback()
            raise RuntimeError(f"Update execution failed: {exc}") from exc
        finally:
            cursor.close()

    @staticmethod
    def _execute_update_hive(
        conn,
        sql: str,
        database: str = None,
        params: Optional[Sequence[Any]] = None,
        query_timeout: int = 0,
    ):
        ProtocolHandler._validate_hive_params(sql, params)
        cursor = conn.cursor()
        try:
            if database:
                safe_database = validate_identifier(database, "database")
                cursor.execute(f"USE `{safe_database}`")
            start_time = time.time()
            configuration = {"hive.query.timeout.seconds": str(query_timeout)} if query_timeout > 0 else None
            cursor.execute(sql, params, configuration=configuration)
            return max(0, cursor.rowcount or 0), (time.time() - start_time) * 1000
        finally:
            cursor.close()

    @staticmethod
    def execute_statements_atomically(
        conn, statements: Sequence[str], database: str = None, dbapi_dialect: str = "mysql"
    ):
        """Execute related DDL statements in one DB-API transaction."""
        if dbapi_dialect != "postgresql":
            raise ValueError(f"Atomic statement groups are unsupported for {dbapi_dialect}")
        cursor = conn.cursor()
        start_time = time.time()
        try:
            ProtocolHandler._set_postgresql_schema(cursor, database)
            for statement in statements:
                cursor.execute(statement)
            conn.commit()
            return (time.time() - start_time) * 1000
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()

    @staticmethod
    def _set_postgresql_schema(cursor, schema: str = None) -> None:
        if schema:
            safe_schema = validate_identifier(schema, "schema")
            cursor.execute(f'SET LOCAL search_path TO "{safe_schema}"')

    @staticmethod
    def insert_batch(
        conn,
        database: str,
        table_name: str,
        columns: List[str],
        data: Iterator[List[Any]],
        batch_size: int = 10000,
        is_http: bool = False,
        supports_transactions: bool = True,
        is_native: bool = False,
        dbapi_dialect: str = "mysql",
    ):
        """
        Insert data in batches.

        Args:
            conn: Database connection
            database: Database name
            table_name: Table name
            columns: Column names
            data: Data iterator
            batch_size: Batch size
            is_http: Whether to use HTTP
            supports_transactions: Whether transactions are supported
            is_native: Whether to use native TCP (takes precedence over is_http; placed last for positional compatibility)

        Returns:
            (inserted, duration)
        """
        if is_native:
            return ProtocolHandler._insert_batch_native(conn, database, table_name, columns, data, batch_size)
        if is_http:
            return ProtocolHandler._insert_batch_http(conn, database, table_name, columns, data, batch_size)
        if dbapi_dialect == "postgresql":
            return ProtocolHandler._insert_batch_postgresql(conn, database, table_name, columns, data, batch_size)
        return ProtocolHandler._insert_batch_mysql(
            conn, database, table_name, columns, data, batch_size, supports_transactions
        )

    @staticmethod
    def _insert_batch_http(
        conn, database: str, table_name: str, columns: List[str], data: Iterator[List[Any]], batch_size: int = 10000
    ):
        """Insert batches over HTTP."""
        safe_database = validate_identifier(database, "database")
        safe_table = validate_identifier(table_name, "table")
        safe_columns = [validate_identifier(col, "column") for col in columns]

        # ClickHouse HTTP uses client.database for the default database.
        conn.database = safe_database

        total_inserted = 0
        start_time = time.time()

        batch = []
        for row in data:
            batch.append(row)
            if len(batch) >= batch_size:
                conn.insert(f"{safe_database}.{safe_table}", batch, column_names=safe_columns)
                total_inserted += len(batch)
                logger.debug(f"Batch inserted {len(batch)} rows")
                batch = []

        # Insert the remaining data.
        if batch:
            conn.insert(f"{safe_database}.{safe_table}", batch, column_names=safe_columns)
            total_inserted += len(batch)

        duration = (time.time() - start_time) * 1000
        throughput = int(total_inserted * 1000.0 / duration) if duration > 0 else 0
        logger.info(
            f"Inserted {total_inserted} records into '{safe_database}.{safe_table}'. Duration: {duration:.2f}ms, Throughput: {throughput} rows/sec"
        )

        return total_inserted, duration

    @staticmethod
    def _insert_batch_native(
        conn, database: str, table_name: str, columns: List[str], data: Iterator[List[Any]], batch_size: int = 10000
    ):
        """Insert batches over native TCP."""
        safe_table = validate_identifier(table_name, "table")
        safe_columns = [validate_identifier(col, "column") for col in columns]

        with ProtocolHandler._native_database_scope(conn, database) as safe_database:
            insert_sql = f"INSERT INTO {safe_database}.{safe_table} ({', '.join(safe_columns)}) VALUES"

            total_inserted = 0
            start_time = time.time()

            # A list of rows sends clickhouse-driver through the native batch insertion path
            # (process_insert_query streams the data in chunks).
            batch = []
            for row in data:
                batch.append(row)
                if len(batch) >= batch_size:
                    conn.execute(insert_sql, batch)
                    total_inserted += len(batch)
                    logger.debug(f"Batch inserted {len(batch)} rows")
                    batch = []

            # Insert the remaining data.
            if batch:
                conn.execute(insert_sql, batch)
                total_inserted += len(batch)

            duration = (time.time() - start_time) * 1000
            throughput = int(total_inserted * 1000.0 / duration) if duration > 0 else 0
            logger.info(
                f"Inserted {total_inserted} records into '{safe_database}.{safe_table}'. Duration: {duration:.2f}ms, Throughput: {throughput} rows/sec"
            )

            return total_inserted, duration

    @staticmethod
    def _insert_batch_mysql(
        conn,
        database: str,
        table_name: str,
        columns: List[str],
        data: Iterator[List[Any]],
        batch_size: int = 10000,
        supports_transactions: bool = True,
    ):
        """Insert batches over the MySQL protocol."""
        safe_database = validate_identifier(database, "database")
        safe_table = validate_identifier(table_name, "table")
        safe_columns = [validate_identifier(col, "column") for col in columns]

        total_inserted = 0
        batch_count = 0
        start_time = time.time()

        placeholders = ", ".join(["%s"] * len(safe_columns))
        quoted_columns = ", ".join(f"`{column}`" for column in safe_columns)
        insert_sql = f"INSERT INTO `{safe_database}`.`{safe_table}` ({quoted_columns}) VALUES ({placeholders})"

        logger.info(f"Starting batch insert into '{safe_database}.{safe_table}'")
        logger.debug(f"Insert SQL: {insert_sql}")

        cursor = conn.cursor()
        try:
            batch = []
            for row in data:
                batch.append(tuple(row))
                if len(batch) >= batch_size:
                    if supports_transactions:
                        cursor.execute("START TRANSACTION")
                    cursor.executemany(insert_sql, batch)
                    inserted = cursor.rowcount
                    if supports_transactions:
                        cursor.execute("COMMIT")
                    total_inserted += inserted
                    batch_count += 1
                    logger.debug(f"Batch {batch_count} completed: inserted {inserted} rows")
                    batch = []

            # Insert the remaining data.
            if batch:
                if supports_transactions:
                    cursor.execute("START TRANSACTION")
                cursor.executemany(insert_sql, batch)
                inserted = cursor.rowcount
                if supports_transactions:
                    cursor.execute("COMMIT")
                total_inserted += inserted
                batch_count += 1

            duration = (time.time() - start_time) * 1000
            throughput = int(total_inserted * 1000.0 / duration) if duration > 0 else 0
            logger.info(
                f"Inserted {total_inserted} records into '{safe_database}.{safe_table}'. Duration: {duration:.2f}ms, Throughput: {throughput} rows/sec"
            )

            return total_inserted, duration
        except Error as e:
            duration = (time.time() - start_time) * 1000
            logger.error(
                f"Batch insert failed into '{safe_database}.{safe_table}' after {duration:.2f}ms", exc_info=True
            )
            try:
                if supports_transactions:
                    cursor.execute("ROLLBACK")
                logger.warning("Transaction rolled back due to error")
            except Exception as rollback_ex:
                logger.error("Failed to rollback transaction", rollback_ex)
            raise RuntimeError(f"Batch insert failed: {e}")
        finally:
            cursor.close()

    @staticmethod
    def _insert_batch_postgresql(
        conn, database: str, table_name: str, columns: List[str], data: Iterator[List[Any]], batch_size: int = 10000
    ):
        """PostgreSQL batched insert using psycopg's DB-API cursor."""
        safe_schema = validate_identifier(database, "schema")
        safe_table = validate_identifier(table_name, "table")
        safe_columns = [validate_identifier(col, "column") for col in columns]
        placeholders = ", ".join(["%s"] * len(safe_columns))
        quoted_columns = ", ".join(f'"{column}"' for column in safe_columns)
        insert_sql = f'INSERT INTO "{safe_schema}"."{safe_table}" ({quoted_columns}) VALUES ({placeholders})'
        total_inserted = 0
        start_time = time.time()
        cursor = conn.cursor()
        try:
            batch = []
            for row in data:
                batch.append(tuple(row))
                if len(batch) >= batch_size:
                    cursor.executemany(insert_sql, batch)
                    total_inserted += len(batch)
                    conn.commit()
                    batch = []
            if batch:
                cursor.executemany(insert_sql, batch)
                total_inserted += len(batch)
                conn.commit()
            return total_inserted, (time.time() - start_time) * 1000
        except Exception as exc:
            conn.rollback()
            raise RuntimeError(f"Batch insert failed: {exc}") from exc
        finally:
            cursor.close()
