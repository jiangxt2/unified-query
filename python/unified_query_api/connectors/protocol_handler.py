"""
协议处理器

处理 HTTP、MySQL、native TCP 三种协议的差异，提供统一的接口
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
    协议处理器

    封装 HTTP 和 MySQL 协议的差异，提供统一的接口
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
        执行查询

        Args:
            conn: 数据库连接
            sql: SQL 语句
            database: 数据库名（可选）
            params: 查询参数（可选；native 支持 dict 命名参数 %(name)s，或
                    list/tuple 位置参数 %s）
            is_http: 是否使用 HTTP 协议
            is_native: 是否使用 native TCP 协议（优先级高于 is_http）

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
        """HTTP 协议查询"""
        start_time = time.time()
        if database:
            safe_database = validate_identifier(database, "database")
            # ClickHouse HTTP 协议无 session 状态，USE 命令不会持久化；
            # 通过设置 client.database 让 clickhouse-connect 在 HTTP 请求中携带 database 参数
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
        """扫描 SQL 中的 Python-style 参数标记。

        返回 ``(sql, positional_count, named_count, literal_percent)``。
        扫描器会跳过字符串字面量、反引号标识符以及 ``--``/``/* */`` 注释，
        但这些区域中的未转义 ``%`` 仍会标记为 ``literal_percent``；``%%``
        按 Python ``%`` 格式化规则作为安全的字面百分号保留。

        ``replace_positional`` 用于把 ``%s`` 转成 native 驱动支持的
        ``%(pN)s``；``recognize_named`` 用于校验 dict 参数路径中的
        ``%(name)s``，避免把合法命名占位符误判成字面百分号。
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
            raise ValueError("Hive dict 参数必须使用 %(name)s 命名占位符，不能使用 %s 位置占位符")
        if literal_percent:
            raise ValueError("Hive dict 参数绑定不支持 SQL 中未转义的 '%' 字符，请使用 '%%'")

    @staticmethod
    def _substitute_placeholders(sql: str) -> Tuple[str, int, bool]:
        """扫描并替换 SQL 中的 ``%s`` 占位符。"""
        new_sql, positional_count, _, literal_percent = ProtocolHandler._scan_percent_tokens(
            sql, replace_positional=True
        )
        return new_sql, positional_count, literal_percent

    @staticmethod
    def _first_sql_keyword(sql: str) -> str:
        """返回跳过前置空白/注释后的首个 SQL 关键字。"""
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
        """把标量 list/tuple 规范化为 clickhouse-driver 的单行数据。"""
        if isinstance(params, types.GeneratorType) or not params:
            return params

        first = params[0]
        if isinstance(first, (list, tuple, dict)):
            return params

        # clickhouse-driver 将 tuple/list 的每个元素当作一行；标量序列
        # 需要显式包成一行，才能实现 MySQL cursor.execute 的单行语义。
        return [tuple(params)]

    @staticmethod
    def _native_bind_params(sql: str, params: Optional[Sequence[Any]]):
        """native 参数适配：返回 (sql, params)。

        clickhouse-driver 按参数类型分派（client.py is_insert：
        list/tuple/generator 即视为 INSERT 数据），SELECT 参数必须为 dict
        命名参数 %(name)s。驱动不看 SQL 动词，需在此显式区分语义：

        - dict（命名参数）：原样，但校验并拒绝字面 ``%`` 和误用的 ``%s``
        - INSERT/REPLACE + 无 %s 占位符：数据走驱动 is_insert 批量路径；
          list of rows / list of dicts / generator 原样传递，标量 list/tuple
          包装为单行数据；该路径驱动不格式化 SQL，字符串内的 % 安全
        - INSERT/REPLACE + %s 占位符：单行参数插入（与 MySQL cursor.execute
          语义一致），转命名参数走普通查询路径
        - 非 INSERT 语句的 list/tuple（%s 位置参数）：转命名参数 %(pN)s，
          占位符扫描跳过字符串字面量与注释，校验数量一致；
          含非占位符 % 时显式拒绝（驱动 substitute 用 Python % 格式化
          整个 SQL，字面 % 必然被破坏）
        """
        if params is None:
            return sql, params

        if isinstance(params, dict):
            _, positional_count, _, literal_percent = ProtocolHandler._scan_percent_tokens(sql, recognize_named=True)
            if positional_count:
                raise ValueError("native 协议 dict 参数必须使用 %(name)s 命名占位符，不能使用 %s 位置占位符")
            if literal_percent:
                raise ValueError(
                    "native 协议参数绑定不支持 SQL 中字符串/注释/LIKE 通配符内的 '%' 字符："
                    "clickhouse-driver 会对整个 SQL 做 Python % 格式化，字面 % 会被破坏，"
                    "请移除该字符或改用无参数执行"
                )
            return sql, params

        if not isinstance(params, (list, tuple, types.GeneratorType)):
            raise TypeError(f"native 协议不支持 {type(params).__name__} 类型参数")

        is_insert_stmt = ProtocolHandler._first_sql_keyword(sql) in ("INSERT", "REPLACE")
        new_sql, count, literal_percent = ProtocolHandler._substitute_placeholders(sql)

        # INSERT/REPLACE 数据路径：无真占位符 → 原样（驱动 is_insert 分派）
        if is_insert_stmt and count == 0:
            return sql, ProtocolHandler._normalize_insert_data(params)
        if isinstance(params, types.GeneratorType):
            raise TypeError("native 协议下 generator 参数仅支持无占位符的 INSERT 数据")
        if literal_percent:
            raise ValueError(
                "native 协议参数绑定不支持 SQL 中字符串/注释/LIKE 通配符内的 '%' 字符："
                "clickhouse-driver 会对整个 SQL 做 Python % 格式化，字面 % 会被破坏，"
                "请移除该字符或改用无参数执行"
            )
        if count != len(params):
            raise ValueError(f"native 协议参数数量不匹配：SQL 含 {count} 个 %s 占位符，提供 {len(params)} 个")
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
        """native TCP 协议查询"""
        start_time = time.time()
        if ProtocolHandler._first_sql_keyword(sql) in ("INSERT", "REPLACE"):
            raise ValueError(
                "native execute_query only supports queries; use execute_update or insert_batch for INSERT/REPLACE"
            )

        with ProtocolHandler._native_database_scope(conn, database):
            sql, params = ProtocolHandler._native_bind_params(sql, params)
            # with_column_types=True 返回 (rows, [(col_name, col_type), ...])
            data, columns_with_types = conn.execute(sql, params, with_column_types=True)
        execution_time = (time.time() - start_time) * 1000

        columns = [c[0] for c in columns_with_types]
        rows = [dict(zip(columns, row)) for row in data]

        return rows, columns, execution_time

    @staticmethod
    def _execute_query_mysql(conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None):
        """MySQL 协议查询"""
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
        执行更新语句

        Args:
            conn: 数据库连接
            sql: SQL 语句
            database: 数据库名（可选）
            params: 查询参数（可选）
            is_http: 是否使用 HTTP 协议
            supports_transactions: 是否支持事务
            is_native: 是否使用 native TCP 协议（优先级高于 is_http；置于参数末尾保持位置参数兼容）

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
        """HTTP 协议更新"""
        start_time = time.time()
        if database:
            safe_database = validate_identifier(database, "database")
            # ClickHouse HTTP 协议无 session 状态，通过 client.database 设置默认库
            conn.database = safe_database

        # 使用 query 而不是 command，因为 clickhouse-connect 的 query 支持参数绑定
        result = conn.query(sql, parameters=params)
        execution_time = (time.time() - start_time) * 1000

        # 尝试从响应中提取影响行数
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
        """native TCP 协议更新"""
        start_time = time.time()
        with ProtocolHandler._native_database_scope(conn, database):
            sql, params = ProtocolHandler._native_bind_params(sql, params)
            result = conn.execute(sql, params)
        execution_time = (time.time() - start_time) * 1000

        # INSERT 带数据（params 为 list）时驱动返回插入行数（send_data 累加）；
        # 其他 DML/DDL 返回空列表 → 0
        affected = result if isinstance(result, int) else 0
        return affected, execution_time

    @staticmethod
    def _execute_update_mysql(
        conn, sql: str, database: str = None, params: Optional[Sequence[Any]] = None, supports_transactions: bool = True
    ):
        """MySQL 协议更新"""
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
        批量插入数据

        Args:
            conn: 数据库连接
            database: 数据库名
            table_name: 表名
            columns: 列名列表
            data: 数据迭代器
            batch_size: 批次大小
            is_http: 是否使用 HTTP 协议
            supports_transactions: 是否支持事务
            is_native: 是否使用 native TCP 协议（优先级高于 is_http；置于参数末尾保持位置参数兼容）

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
        """HTTP 协议批量插入"""
        safe_database = validate_identifier(database, "database")
        safe_table = validate_identifier(table_name, "table")
        safe_columns = [validate_identifier(col, "column") for col in columns]

        # ClickHouse HTTP 协议通过 client.database 设置默认库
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

        # 插入剩余数据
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
        """native TCP 协议批量插入"""
        safe_table = validate_identifier(table_name, "table")
        safe_columns = [validate_identifier(col, "column") for col in columns]

        with ProtocolHandler._native_database_scope(conn, database) as safe_database:
            insert_sql = f"INSERT INTO {safe_database}.{safe_table} ({', '.join(safe_columns)}) VALUES"

            total_inserted = 0
            start_time = time.time()

            # params 传 list of rows 时 clickhouse-driver 走原生批量插入路径
            # （process_insert_query，数据分块流式发送）
            batch = []
            for row in data:
                batch.append(row)
                if len(batch) >= batch_size:
                    conn.execute(insert_sql, batch)
                    total_inserted += len(batch)
                    logger.debug(f"Batch inserted {len(batch)} rows")
                    batch = []

            # 插入剩余数据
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
        """MySQL 协议批量插入"""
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

            # 插入剩余数据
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
