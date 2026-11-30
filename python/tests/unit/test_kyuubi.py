import base64
import json
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from unified_query_api import (
    KyuubiBatchClient,
    KyuubiBatchRequest,
    KyuubiHttpError,
    KyuubiProtocolError,
    KyuubiRequestError,
)


def _contract():
    path = Path(__file__).resolve().parents[3] / "src" / "test" / "resources" / "kyuubi" / "contract.json"
    return json.loads(path.read_text(encoding="utf-8"))


@contextmanager
def kyuubi_server(status=200, response=None):
    requests = []
    response_body = response if response is not None else _contract()["batch"]

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            return

        def _handle(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            requests.append(
                {
                    "method": self.command,
                    "path": self.path,
                    "headers": dict(self.headers),
                    "body": body,
                }
            )
            payload = response_body
            if self.path.startswith("/api/v1/batches/batch-1/localLog"):
                payload = _contract()["log"]
            elif self.path == "/api/v1/batches/batch-1" and self.command == "GET":
                payload = _contract()["batch"]
            elif self.command == "DELETE":
                payload = _contract()["cancel"]
            encoded = json.dumps(payload).encode("utf-8") if isinstance(payload, dict) else payload
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        do_DELETE = _handle  # noqa: N815 - BaseHTTPRequestHandler method name
        do_GET = _handle  # noqa: N815 - BaseHTTPRequestHandler method name
        do_POST = _handle  # noqa: N815 - BaseHTTPRequestHandler method name

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", requests
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def test_submit_uses_canonical_payload_and_basic_auth():
    contract = _contract()
    with kyuubi_server() as (uri, requests):
        client = KyuubiBatchClient(uri, username="user", password="password")
        result = client.submit(
            KyuubiBatchRequest(
                resource=contract["request"]["resource"],
                class_name=contract["request"]["className"],
                name=contract["request"]["name"],
                conf=contract["request"]["conf"],
                args=contract["request"]["args"],
                batch_type=contract["request"]["batchType"],
            )
        )

        request = requests[0]
        payload = json.loads(request["body"])
        assert result.id == "batch-1"
        assert payload == contract["request"]
        expected = "Basic " + base64.b64encode(b"user:password").decode("ascii")
        assert request["headers"]["Authorization"] == expected


def test_status_log_and_cancel_use_batch_endpoints():
    with kyuubi_server() as (uri, requests):
        client = KyuubiBatchClient(uri)
        batch = client.get_batch("batch-1")
        log = client.get_local_log("batch-1", from_=2, size=10)
        canceled = client.cancel("batch-1")

        assert batch.app_id == "application_1"
        assert log.log_row_set == ["line-1", "line-2"]
        assert log.row_count == 2
        assert canceled.success is True
        assert requests[0]["path"] == "/api/v1/batches/batch-1"
        assert requests[1]["path"] == "/api/v1/batches/batch-1/localLog?from=2&size=10"
        assert requests[2]["path"] == "/api/v1/batches/batch-1"
        assert requests[2]["method"] == "DELETE"


def test_non_success_and_malformed_responses_are_errors():
    with kyuubi_server(status=503, response={"message": "password=do-not-expose"}) as (uri, _):
        with pytest.raises(KyuubiRequestError) as error:
            KyuubiBatchClient(uri).get_batch("batch-1")
        assert isinstance(error.value, KyuubiHttpError)
        assert error.value.status_code == 503
        assert "do-not-expose" not in str(error.value)

    with kyuubi_server(response={}) as (uri, _):
        with pytest.raises(KyuubiProtocolError):
            KyuubiBatchClient(uri).get_batch("malformed")


def test_configuration_rejects_unsupported_schemes_and_embedded_credentials():
    with pytest.raises(ValueError):
        KyuubiBatchClient("ftp://kyuubi.example.internal")
    with pytest.raises(ValueError):
        KyuubiBatchClient("http://user:password@kyuubi.example.internal")
    with pytest.raises(ValueError):
        KyuubiBatchClient("http://kyuubi.example.internal?token=secret")
