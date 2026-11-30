"""Kyuubi SQL Session REST client with a synchronous wait window and async handles."""

from __future__ import annotations

import base64
import json
import socket
import ssl
import time
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit, urlunsplit
from urllib.request import Request, build_opener

from .submission import (
    MAX_KYUUBI_RESPONSE_BYTES,
    KyuubiHttpError,
    KyuubiProtocolError,
    KyuubiRequestError,
    KyuubiTransportError,
    _NoRedirectHandler,
    _object_payload,
    _optional_int,
    _optional_text,
    _required_text,
)


@dataclass(frozen=True)
class KyuubiSqlSessionHandle:
    """A reusable session handle; credentials are never stored in the handle."""

    session_id: str
    kyuubi_instance: str

    def __post_init__(self) -> None:
        if not self.session_id.strip():
            raise ValueError("Kyuubi session ID must not be empty")
        if not self.kyuubi_instance.strip():
            raise ValueError("Kyuubi instance must not be empty")


@dataclass(frozen=True)
class KyuubiSqlOperationHandle:
    """Identifies one SQL operation within its creating session."""

    session: KyuubiSqlSessionHandle
    operation_id: str

    def __post_init__(self) -> None:
        if not self.operation_id.strip():
            raise ValueError("Kyuubi operation ID must not be empty")


@dataclass(frozen=True)
class KyuubiSqlColumn:
    name: str
    data_type: str
    position: int
    precision: int = 0
    scale: int = 0
    comment: str | None = None


@dataclass(frozen=True)
class KyuubiSqlResult:
    columns: tuple[KyuubiSqlColumn, ...]
    rows: tuple[tuple[Any, ...], ...]


@dataclass(frozen=True)
class KyuubiSqlOperationStatus:
    state: str
    statement: str | None = None
    diagnostic: str | None = None
    create_time: int | None = None
    start_time: int | None = None
    complete_time: int | None = None

    @property
    def is_terminal(self) -> bool:
        return self.state.removesuffix("_STATE").upper() in {
            "FINISHED",
            "ERROR",
            "CANCELED",
            "CLOSED",
            "TIMEDOUT",
        }

    @property
    def is_successful(self) -> bool:
        return self.state.removesuffix("_STATE").upper() == "FINISHED"


@dataclass(frozen=True)
class KyuubiSqlExecutionResult:
    """Execution outcome: COMPLETED, PENDING, or FAILED."""

    kind: str
    handle: KyuubiSqlOperationHandle
    status: KyuubiSqlOperationStatus
    columns: tuple[KyuubiSqlColumn, ...] = ()
    rows: tuple[tuple[Any, ...], ...] = ()

    @property
    def is_completed(self) -> bool:
        return self.kind == "COMPLETED"

    @property
    def is_pending(self) -> bool:
        return self.kind == "PENDING"

    @property
    def is_failed(self) -> bool:
        return self.kind == "FAILED"


class KyuubiSqlOperationRequestError(KyuubiRequestError):
    """Follow-up REST request failed after Kyuubi accepted SQL; preserves the handle."""

    def __init__(self, handle: KyuubiSqlOperationHandle):
        self.handle = handle
        super().__init__(
            "Kyuubi accepted the SQL, but a follow-up status/result request failed; "
            "use the operation handle to query it"
        )


class KyuubiSqlSessionClient:
    """Synchronous REST client; timeout returns a handle and never cancels SQL."""

    def __init__(
        self,
        server_uri: str,
        username: str = "",
        password: str = "",
        request_timeout_seconds: int = 30,
    ):
        if not isinstance(server_uri, str) or not server_uri.strip():
            raise ValueError("Kyuubi server URI must not be empty")
        parsed = urlsplit(server_uri)
        if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
            raise ValueError("Kyuubi server URI must use http or https")
        if not parsed.hostname:
            raise ValueError("Kyuubi server URI must include a valid host")
        if parsed.username or parsed.password:
            raise ValueError("Kyuubi server URI must not contain userinfo")
        if parsed.query or parsed.fragment:
            raise ValueError("Kyuubi server URI must not contain query or fragment")
        if request_timeout_seconds <= 0:
            raise ValueError("Kyuubi request timeout must be positive")
        self.server_uri = server_uri.rstrip("/")
        self.username = username
        self.password = password
        self.request_timeout_seconds = request_timeout_seconds
        self._opener = build_opener(_NoRedirectHandler)

    def open_session(self, configs: Mapping[str, str] | None = None) -> KyuubiSqlSessionHandle:
        session_configs = dict(configs or {})
        if not all(isinstance(key, str) and isinstance(value, str) for key, value in session_configs.items()):
            raise ValueError("Kyuubi session configs must contain only string keys and values")
        response = self._request("POST", "/sessions", {"configs": session_configs})
        data = _object_payload(response)
        return KyuubiSqlSessionHandle(
            _required_text(data, "identifier"),
            _required_text(data, "kyuubiInstance"),
        )

    def execute_sql(
        self,
        session: KyuubiSqlSessionHandle,
        statement: str,
        sync_wait_timeout_seconds: int = 300,
    ) -> KyuubiSqlExecutionResult:
        if not isinstance(session, KyuubiSqlSessionHandle):
            raise ValueError("Kyuubi session handle must be supplied")
        if not isinstance(statement, str) or not statement.strip():
            raise ValueError("SQL statement must not be empty")
        if sync_wait_timeout_seconds <= 0:
            raise ValueError("Kyuubi synchronous wait timeout must be positive")

        deadline = time.monotonic() + sync_wait_timeout_seconds
        try:
            prior_ids = {
                operation.operation_id
                for operation, _ in self._list_operations(session, deadline)
            }
        except _WaitWindowExpiredError as error:
            raise KyuubiTransportError(
                "Kyuubi SQL wait window expired before statement submission"
            ) from error
        except KyuubiTransportError as error:
            if time.monotonic() >= deadline:
                raise KyuubiTransportError(
                    "Kyuubi SQL wait window expired before statement submission"
                ) from error
            raise
        try:
            payload = self._request(
                "POST",
                self._session_path(session) + "/operations/statement",
                {"statement": statement, "runAsync": True},
                session=session,
                deadline=deadline,
            )
            operation = KyuubiSqlOperationHandle(
                session,
                _required_text(_object_payload(payload), "identifier"),
            )
        except (KyuubiTransportError, KyuubiProtocolError, _WaitWindowExpiredError) as error:
            operation = self._recover_submitted_operation(session, statement, prior_ids, error)
        except KyuubiHttpError as error:
            if error.status_code is None or error.status_code < 500:
                raise
            operation = self._recover_submitted_operation(session, statement, prior_ids, error)

        if time.monotonic() >= deadline:
            return KyuubiSqlExecutionResult(
                "PENDING",
                operation,
                KyuubiSqlOperationStatus(state="UNKNOWN", statement=statement),
            )
        try:
            return self._await_operation(operation, deadline)
        except Exception as error:
            raise KyuubiSqlOperationRequestError(operation) from error

    def get_operation_status(self, handle: KyuubiSqlOperationHandle) -> KyuubiSqlOperationStatus:
        return self._read_operation_status(handle)

    def get_result(
        self,
        handle: KyuubiSqlOperationHandle,
        sync_wait_timeout_seconds: int = 300,
    ) -> KyuubiSqlExecutionResult:
        if sync_wait_timeout_seconds <= 0:
            raise ValueError("Kyuubi synchronous wait timeout must be positive")
        deadline = time.monotonic() + sync_wait_timeout_seconds
        return self._await_operation(handle, deadline)

    def close_operation(self, handle: KyuubiSqlOperationHandle) -> None:
        self._request(
            "PUT",
            self._operation_path(handle),
            {"action": "close"},
            session=handle.session,
        )

    def close_session(self, session: KyuubiSqlSessionHandle) -> None:
        self._request("DELETE", self._session_path(session), session=session)

    def _await_operation(self, handle: KyuubiSqlOperationHandle, deadline: float) -> KyuubiSqlExecutionResult:
        latest = KyuubiSqlOperationStatus(state="UNKNOWN")
        while time.monotonic() < deadline:
            try:
                latest = self._read_operation_status(handle, deadline)
            except _WaitWindowExpiredError:
                return KyuubiSqlExecutionResult("PENDING", handle, latest)
            except KyuubiTransportError:
                if time.monotonic() >= deadline:
                    return KyuubiSqlExecutionResult("PENDING", handle, latest)
                raise

            if latest.is_terminal:
                if not latest.is_successful:
                    return KyuubiSqlExecutionResult("FAILED", handle, latest)
                try:
                    result = self._read_result(handle, deadline)
                    return KyuubiSqlExecutionResult(
                        "COMPLETED",
                        handle,
                        latest,
                        result.columns,
                        result.rows,
                    )
                except _WaitWindowExpiredError:
                    return KyuubiSqlExecutionResult("PENDING", handle, latest)
                except KyuubiTransportError:
                    if time.monotonic() >= deadline:
                        return KyuubiSqlExecutionResult("PENDING", handle, latest)
                    raise

            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.2, remaining))
        return KyuubiSqlExecutionResult("PENDING", handle, latest)

    def _recover_submitted_operation(
        self,
        session: KyuubiSqlSessionHandle,
        statement: str,
        prior_ids: set[str],
        original_error: Exception,
    ) -> KyuubiSqlOperationHandle:
        message = "Kyuubi SQL submission outcome is unknown; check session operations before resubmitting"
        try:
            matches = [
                operation
                for operation, operation_statement in self._list_operations(session)
                if operation.operation_id not in prior_ids and operation_statement == statement
            ]
        except Exception as recovery_error:
            raise KyuubiTransportError(message) from recovery_error
        if len(matches) == 1:
            return matches[0]
        raise KyuubiTransportError(message) from original_error

    def _list_operations(
        self,
        session: KyuubiSqlSessionHandle,
        deadline: float | None = None,
    ) -> list[tuple[KyuubiSqlOperationHandle, str | None]]:
        payload = self._request(
            "GET",
            self._session_path(session) + "/operations",
            session=session,
            deadline=deadline,
        )
        if not isinstance(payload, list):
            raise KyuubiProtocolError("Kyuubi operations response is not an array")
        operations = []
        for item in payload:
            data = _object_payload(item)
            operations.append(
                (
                    KyuubiSqlOperationHandle(session, _required_text(data, "identifier")),
                    _optional_text(data, "statement"),
                )
            )
        return operations

    def _read_operation_status(
        self,
        handle: KyuubiSqlOperationHandle,
        deadline: float | None = None,
    ) -> KyuubiSqlOperationStatus:
        payload = self._request(
            "GET",
            self._operation_path(handle) + "/event",
            session=handle.session,
            deadline=deadline,
        )
        data = _object_payload(payload)
        exception = data.get("exception")
        if isinstance(exception, dict):
            diagnostic = exception.get("message")
            if diagnostic is None:
                diagnostic = json.dumps(exception, ensure_ascii=False, separators=(",", ":"))
        elif exception is None:
            diagnostic = None
        else:
            diagnostic = str(exception)
        return KyuubiSqlOperationStatus(
            state=_required_text(data, "state"),
            statement=_optional_text(data, "statement"),
            diagnostic=diagnostic or None,
            create_time=_optional_int(data, "createTime"),
            start_time=_optional_int(data, "startTime"),
            complete_time=_optional_int(data, "completeTime"),
        )

    def _read_result(self, handle: KyuubiSqlOperationHandle, deadline: float) -> KyuubiSqlResult:
        metadata_payload = self._request(
            "GET",
            self._operation_path(handle) + "/resultsetmetadata",
            session=handle.session,
            deadline=deadline,
        )
        metadata = _object_payload(metadata_payload)
        columns_payload = metadata.get("columns")
        if not isinstance(columns_payload, list):
            raise KyuubiProtocolError("Kyuubi result metadata is missing columns array")
        columns = tuple(
            KyuubiSqlColumn(
                name=_required_text(_object_payload(column), "columnName"),
                data_type=_required_text(_object_payload(column), "dataType"),
                position=_optional_int(column, "columnIndex")
                if _optional_int(column, "columnIndex") is not None
                else (_optional_int(column, "position") or 0),
                precision=_optional_int(column, "precision") or 0,
                scale=_optional_int(column, "scale") or 0,
                comment=_optional_text(column, "comment"),
            )
            for column in columns_payload
        )

        rows: list[tuple[Any, ...]] = []
        orientation = "FETCH_FIRST"
        while True:
            query = urlencode({"fetchorientation": orientation, "maxrows": 100})
            page_payload = self._request(
                "GET",
                self._operation_path(handle) + "/rowset?" + query,
                session=handle.session,
                deadline=deadline,
            )
            page = _object_payload(page_payload)
            rows_payload = page.get("rows")
            if not isinstance(rows_payload, list):
                raise KyuubiProtocolError("Kyuubi rowset response is missing rows array")
            page_rows: list[tuple[Any, ...]] = []
            for row in rows_payload:
                row_data = _object_payload(row)
                fields = row_data.get("fields")
                if not isinstance(fields, list):
                    raise KyuubiProtocolError("Kyuubi row is missing fields array")
                values = []
                for field in fields:
                    field_data = _object_payload(field)
                    values.append(field_data.get("value"))
                if len(values) != len(columns):
                    raise KyuubiProtocolError("Kyuubi row field count does not match result metadata")
                page_rows.append(tuple(values))
            rows.extend(page_rows)
            if not page_rows:
                break
            orientation = "FETCH_NEXT"
        return KyuubiSqlResult(columns, tuple(rows))

    def _session_path(self, session: KyuubiSqlSessionHandle) -> str:
        return "/sessions/" + quote(session.session_id, safe="")

    def _operation_path(self, handle: KyuubiSqlOperationHandle) -> str:
        return "/operations/" + quote(handle.operation_id, safe="")

    def _route_uri(self, session: KyuubiSqlSessionHandle) -> str:
        configured = urlsplit(self.server_uri)
        instance = session.kyuubi_instance.strip()
        instance_uri = urlsplit(instance if "://" in instance else f"{configured.scheme}://{instance}")
        host = instance_uri.hostname
        if not host:
            raise KyuubiProtocolError("kyuubiInstance has no host")
        if host.lower() in {"0.0.0.0", "::"}:
            return self.server_uri
        try:
            port = instance_uri.port
        except ValueError as error:
            raise KyuubiProtocolError("kyuubiInstance has an invalid port") from error
        if port is None:
            raise KyuubiProtocolError("kyuubiInstance has no port")
        netloc = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
        return urlunsplit((configured.scheme, netloc, configured.path.rstrip("/"), "", "")).rstrip("/")

    def _request(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None = None,
        session: KyuubiSqlSessionHandle | None = None,
        deadline: float | None = None,
    ) -> object:
        timeout = self.request_timeout_seconds
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise _WaitWindowExpiredError
            timeout = min(timeout, remaining)
        base_uri = self._route_uri(session) if session is not None else self.server_uri
        data = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8") if body is not None else None
        request = Request(
            f"{base_uri}/api/v1{path}",
            data=data,
            method=method,
            headers={"Accept": "application/json"},
        )
        if body is not None:
            request.add_header("Content-Type", "application/json")
        if self.username:
            credentials = base64.b64encode(f"{self.username}:{self.password}".encode("utf-8")).decode("ascii")
            request.add_header("Authorization", f"Basic {credentials}")

        try:
            with self._opener.open(request, timeout=timeout) as response:
                payload = response.read(MAX_KYUUBI_RESPONSE_BYTES + 1)
                if len(payload) > MAX_KYUUBI_RESPONSE_BYTES:
                    raise KyuubiProtocolError("Kyuubi response exceeds 10 MiB")
                if deadline is not None and time.monotonic() >= deadline:
                    raise _WaitWindowExpiredError
                if not 200 <= response.status < 300:
                    raise KyuubiHttpError("Kyuubi request failed", response.status)
        except HTTPError as error:
            error.close()
            raise KyuubiHttpError("Kyuubi request failed", error.code) from error
        except URLError as error:
            reason = error.reason
            if isinstance(reason, (TimeoutError, socket.timeout)) and deadline is not None and time.monotonic() >= deadline:
                raise _WaitWindowExpiredError from error
            if isinstance(reason, (TimeoutError, socket.timeout)):
                raise KyuubiTransportError("Kyuubi request timed out") from error
            if isinstance(reason, ssl.SSLError):
                raise KyuubiTransportError("Kyuubi TLS request failed") from error
            raise KyuubiTransportError("Kyuubi transport request failed") from error
        except (TimeoutError, socket.timeout) as error:
            if deadline is not None and time.monotonic() >= deadline:
                raise _WaitWindowExpiredError from error
            raise KyuubiTransportError("Kyuubi request timed out") from error
        except OSError as error:
            if deadline is not None and time.monotonic() >= deadline:
                raise _WaitWindowExpiredError from error
            raise KyuubiTransportError("Kyuubi transport request failed") from error

        if not payload:
            return None
        try:
            return json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise KyuubiProtocolError("Kyuubi response is not valid JSON") from error


class _WaitWindowExpiredError(Exception):
    pass
