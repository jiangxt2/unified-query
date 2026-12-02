"""Minimal Kyuubi Batch REST client for generic Spark applications."""

from __future__ import annotations

import base64
import json
import socket
import ssl
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .core.exceptions import UnifiedQueryError

MAX_KYUUBI_RESPONSE_BYTES = 10 << 20


@dataclass(frozen=True)
class KyuubiBatchRequest:
    """Generic request accepted by the Kyuubi Batch REST API."""

    resource: str
    class_name: str
    name: str = ""
    conf: Mapping[str, str] = field(default_factory=dict)
    args: Sequence[str] = field(default_factory=tuple)
    batch_type: str = "SPARK"

    def __post_init__(self) -> None:
        if not self.resource.strip():
            raise ValueError("Kyuubi batch resource must not be empty")
        if not self.class_name.strip():
            raise ValueError("Kyuubi batch class_name must not be empty")
        if not self.batch_type.strip():
            raise ValueError("Kyuubi batch_type must not be empty")
        if not all(
            isinstance(key, str) and isinstance(value, str)
            for key, value in self.conf.items()
        ):
            raise ValueError("Kyuubi batch conf must contain only string keys and values")
        if not all(isinstance(value, str) for value in self.args):
            raise ValueError("Kyuubi batch args must contain only strings")

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "batchType": self.batch_type,
            "resource": self.resource,
            "className": self.class_name,
            "conf": dict(self.conf),
            "args": list(self.args),
        }
        if self.name:
            payload["name"] = self.name
        return payload


@dataclass(frozen=True)
class KyuubiBatch:
    """Kyuubi Batch object returned by submission and status endpoints."""

    id: str
    user: str | None = None
    batch_type: str | None = None
    name: str | None = None
    app_start_time: int | None = None
    app_id: str | None = None
    app_url: str | None = None
    app_state: str | None = None
    app_diagnostic: str | None = None
    kyuubi_instance: str | None = None
    state: str | None = None
    create_time: int | None = None
    end_time: int | None = None

    @classmethod
    def from_payload(cls, payload: object) -> KyuubiBatch:
        data = _object_payload(payload)
        batch_id = _required_text(data, "id")
        return cls(
            id=batch_id,
            user=_optional_text(data, "user"),
            batch_type=_optional_text(data, "batchType"),
            name=_optional_text(data, "name"),
            app_start_time=_optional_int(data, "appStartTime"),
            app_id=_optional_text(data, "appId"),
            app_url=_optional_text(data, "appUrl"),
            app_state=_optional_text(data, "appState"),
            app_diagnostic=_optional_text(data, "appDiagnostic"),
            kyuubi_instance=_optional_text(data, "kyuubiInstance"),
            state=_optional_text(data, "state"),
            create_time=_optional_int(data, "createTime"),
            end_time=_optional_int(data, "endTime"),
        )


@dataclass(frozen=True)
class KyuubiBatchLog:
    """Kyuubi local log response."""

    log_row_set: list[str]
    row_count: int

    @classmethod
    def from_payload(cls, payload: object) -> KyuubiBatchLog:
        data = _object_payload(payload)
        rows = data.get("logRowSet")
        row_count = data.get("rowCount")
        if not isinstance(rows, list) or not all(isinstance(row, str) for row in rows):
            raise KyuubiProtocolError("missing logRowSet string array")
        if not isinstance(row_count, int) or isinstance(row_count, bool):
            raise KyuubiProtocolError("missing integer rowCount")
        return cls(log_row_set=list(rows), row_count=row_count)


@dataclass(frozen=True)
class KyuubiCancelResult:
    """Kyuubi batch cancellation response."""

    success: bool
    msg: str | None = None

    @classmethod
    def from_payload(cls, payload: object) -> KyuubiCancelResult:
        data = _object_payload(payload)
        success = data.get("success")
        if not isinstance(success, bool):
            raise KyuubiProtocolError("missing boolean success")
        return cls(success=success, msg=_optional_text(data, "msg"))


class KyuubiRequestError(UnifiedQueryError):
    """Non-successful HTTP or transport response from Kyuubi."""

    def __init__(self, message: str, status_code: int | None = None):
        self.status_code = status_code
        super().__init__(message)


class KyuubiHttpError(KyuubiRequestError):
    """Non-successful HTTP response from Kyuubi."""


class KyuubiTransportError(KyuubiRequestError):
    """Network, TLS, timeout, or redirect failure while calling Kyuubi."""


class KyuubiProtocolError(UnifiedQueryError):
    """Malformed or incomplete JSON response from Kyuubi."""


class KyuubiBatchClient:
    """Synchronous Kyuubi Batch REST client with no retry or fallback behavior."""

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

    def submit(self, request: KyuubiBatchRequest) -> KyuubiBatch:
        return KyuubiBatch.from_payload(self._request("POST", "/batches", request.to_payload()))

    def get_batch(self, batch_id: str) -> KyuubiBatch:
        return KyuubiBatch.from_payload(self._request("GET", self._batch_path(batch_id)))

    def get_local_log(self, batch_id: str, from_: int = 0, size: int = 100) -> KyuubiBatchLog:
        if from_ < 0:
            raise ValueError("Kyuubi log offset must not be negative")
        if size <= 0:
            raise ValueError("Kyuubi log size must be positive")
        query = urlencode({"from": from_, "size": size})
        return KyuubiBatchLog.from_payload(
            self._request("GET", f"{self._batch_path(batch_id)}/localLog?{query}")
        )

    def cancel(self, batch_id: str) -> KyuubiCancelResult:
        return KyuubiCancelResult.from_payload(self._request("DELETE", self._batch_path(batch_id)))

    def _batch_path(self, batch_id: str) -> str:
        if not batch_id.strip():
            raise ValueError("Kyuubi batch ID must not be empty")
        return f"/batches/{quote(batch_id, safe='')}"

    def _request(self, method: str, path: str, body: Mapping[str, Any] | None = None) -> object:
        data = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8") if body is not None else None
        request = Request(
            f"{self.server_uri}/api/v1{path}",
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
            with self._opener.open(request, timeout=self.request_timeout_seconds) as response:
                payload = response.read(MAX_KYUUBI_RESPONSE_BYTES + 1)
                if len(payload) > MAX_KYUUBI_RESPONSE_BYTES:
                    raise KyuubiProtocolError("Kyuubi response exceeds 10 MiB")
                if not 200 <= response.status < 300:
                    raise KyuubiHttpError("Kyuubi request failed", response.status)
        except HTTPError as error:
            error.close()
            raise KyuubiHttpError("Kyuubi request failed", error.code) from error
        except URLError as error:
            reason = error.reason
            if isinstance(reason, (TimeoutError, socket.timeout)):
                detail = "Kyuubi request timed out"
            elif isinstance(reason, ssl.SSLError):
                detail = "Kyuubi TLS request failed"
            else:
                detail = "Kyuubi transport request failed"
            raise KyuubiTransportError(detail) from error
        except (TimeoutError, socket.timeout) as error:
            raise KyuubiTransportError("Kyuubi request timed out") from error

        try:
            return json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise KyuubiProtocolError("Kyuubi response is not valid JSON") from error


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


def _object_payload(payload: object) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise KyuubiProtocolError("Kyuubi response is not a JSON object")
    return payload


def _required_text(payload: Mapping[str, Any], field: str) -> str:
    value = _optional_text(payload, field)
    if value is None:
        raise KyuubiProtocolError(f"missing non-empty {field}")
    return value


def _optional_text(payload: Mapping[str, Any], field: str) -> str | None:
    value = payload.get(field)
    if value is None:
        return None
    if not isinstance(value, str):
        raise KyuubiProtocolError(f"{field} is not a string")
    return value or None


def _optional_int(payload: Mapping[str, Any], field: str) -> int | None:
    value = payload.get(field)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise KyuubiProtocolError(f"{field} is not an integer")
    return value
