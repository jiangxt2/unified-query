import json
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest

from unified_query_api import KyuubiSqlOperationRequestError, KyuubiSqlSessionClient


@contextmanager
def kyuubi_server(handler):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            return

        def _dispatch(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            request = {
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers),
                "body": body,
            }
            requests.append(request)
            try:
                response = handler(request)
            except Exception:
                self.close_connection = True
                self.connection.close()
                return
            if response is None:
                self.close_connection = True
                self.connection.close()
                return
            status, payload = response
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        do_DELETE = _dispatch  # noqa: N815
        do_GET = _dispatch  # noqa: N815
        do_POST = _dispatch  # noqa: N815
        do_PUT = _dispatch  # noqa: N815

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", requests
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def _session_body(uri, session_id):
    port = urlsplit(uri).port
    return {"identifier": session_id, "kyuubiInstance": f"0.0.0.0:{port}"}


def test_open_session_submit_and_fetch_paginated_result_with_null_value():
    submitted = []

    def handler(request):
        path = urlsplit(request["path"]).path
        if request["method"] == "POST" and path == "/gateway/api/v1/sessions":
            return 200, _session_body(uri, "session-1")
        if request["method"] == "GET" and path.endswith("/sessions/session-1/operations"):
            return 200, []
        if request["method"] == "POST" and path.endswith("/sessions/session-1/operations/statement"):
            submitted.append(json.loads(request["body"]))
            return 200, {"identifier": "operation-1"}
        if path.endswith("/operations/operation-1/event"):
            return 200, {
                "statementId": "operation-1",
                "statement": "SELECT NULL, 7",
                "state": "FINISHED_STATE",
                "createTime": 10,
                "startTime": 11,
                "completeTime": 12,
            }
        if path.endswith("/operations/operation-1/resultsetmetadata"):
            return 200, {
                "columns": [
                    {"columnName": "nothing", "dataType": "STRING", "columnIndex": 0},
                    {"columnName": "answer", "dataType": "INT", "columnIndex": 1},
                ]
            }
        if path.endswith("/operations/operation-1/rowset"):
            if "FETCH_FIRST" in request["path"]:
                return 200, {
                    "rowCount": 100,
                    "rows": [
                        {"fields": [
                            {"dataType": "STRING", "value": None if index == 0 else f"v{index}"},
                            {"dataType": "INT", "value": index + 7},
                        ]}
                        for index in range(100)
                    ],
                }
            if sum("FETCH_NEXT" in item["path"] for item in requests) == 1:
                return 200, {
                    "rowCount": 1,
                    "rows": [{"fields": [{"dataType": "STRING", "value": "last"}, {"dataType": "INT", "value": 107}]}],
                }
            return 200, {"rowCount": 0, "rows": []}
        return 404, {"error": "unexpected endpoint"}

    with kyuubi_server(handler) as (uri, requests):
        client = KyuubiSqlSessionClient(
            uri + "/gateway",
            username="user",
            password="password",
            request_timeout_seconds=3,
        )
        session = client.open_session({"kyuubi.session.engine.type": "SPARK_SQL"})
        result = client.execute_sql(session, "SELECT NULL, 7")

        assert session.session_id == "session-1"
        assert result.kind == "COMPLETED"
        assert [column.name for column in result.columns] == ["nothing", "answer"]
        assert len(result.rows) == 101
        assert result.rows[0] == (None, 7)
        assert result.rows[-1] == ("last", 107)
        assert submitted == [{"statement": "SELECT NULL, 7", "runAsync": True}]
        assert "queryTimeout" not in submitted[0]
        expected_auth = "Basic dXNlcjpwYXNzd29yZA=="
        assert requests[0]["headers"]["Authorization"] == expected_auth
        assert any("FETCH_FIRST" in request["path"] for request in requests)
        assert sum("FETCH_NEXT" in request["path"] for request in requests) == 2


def test_wait_timeout_returns_handle_then_later_fetches_result_without_cancel():
    state = ["RUNNING_STATE"]

    def handler(request):
        path = urlsplit(request["path"]).path
        if path == "/api/v1/sessions" and request["method"] == "POST":
            return 200, _session_body(uri, "session-2")
        if path.endswith("/sessions/session-2/operations"):
            return 200, []
        if path.endswith("/sessions/session-2/operations/statement"):
            return 200, {"identifier": "operation-2"}
        if path.endswith("/operations/operation-2/event"):
            return 200, {
                "statementId": "operation-2",
                "statement": "CREATE TEMPORARY VIEW uq_pending AS SELECT 1",
                "state": state[0],
            }
        if path.endswith("/operations/operation-2/resultsetmetadata"):
            return 200, {"columns": []}
        if path.endswith("/operations/operation-2/rowset"):
            return 200, {"rowCount": 0, "rows": []}
        if request["method"] == "PUT" and path.endswith("/operations/operation-2"):
            assert json.loads(request["body"]) == {"action": "close"}
            return 200, {}
        if request["method"] == "DELETE" and path.endswith("/sessions/session-2"):
            return 200, {}
        return 404, {"error": "unexpected endpoint"}

    with kyuubi_server(handler) as (uri, requests):
        client = KyuubiSqlSessionClient(uri, request_timeout_seconds=3)
        session = client.open_session()
        pending = client.execute_sql(
            session,
            "CREATE TEMPORARY VIEW uq_pending AS SELECT 1",
            sync_wait_timeout_seconds=1,
        )

        assert pending.kind == "PENDING"
        assert pending.handle.operation_id == "operation-2"
        assert client.get_operation_status(pending.handle).state == "RUNNING_STATE"
        assert not any(request["method"] in {"PUT", "DELETE"} for request in requests)

        state[0] = "FINISHED_STATE"
        completed = client.get_result(pending.handle, sync_wait_timeout_seconds=2)
        assert completed.kind == "COMPLETED"
        client.close_operation(pending.handle)
        client.close_session(session)


def test_zero_row_select_preserves_schema_and_sequential_sql_waits_for_terminal_state():
    trace = []
    submit_count = [0]
    first_sql = "SELECT 1 AS value WHERE 1 = 0"
    second_sql = "CREATE TEMPORARY VIEW uq_sequential AS SELECT 1 AS value"

    def handler(request):
        path = urlsplit(request["path"]).path
        method = request["method"]
        if method == "POST" and path.endswith("/sessions/sequential/operations/statement"):
            sql = json.loads(request["body"])["statement"]
            trace.append({"method": method, "path": path, "sql": sql})
            submit_count[0] += 1
            operation_id = "operation-empty" if sql == first_sql else "operation-ddl"
            return 200, {"identifier": operation_id}
        trace.append(request)
        if path == "/api/v1/sessions":
            return 200, _session_body(uri, "sequential")
        if path.endswith("/sessions/sequential/operations"):
            prior = [] if submit_count[0] == 0 else [{
                "identifier": "operation-empty",
                "statement": first_sql,
                "state": "FINISHED_STATE",
            }]
            return 200, prior
        if path.endswith("/operations/operation-empty/event"):
            return 200, {"statementId": "operation-empty", "state": "FINISHED_STATE"}
        if path.endswith("/operations/operation-ddl/event"):
            return 200, {"statementId": "operation-ddl", "state": "FINISHED_STATE"}
        if path.endswith("/operations/operation-empty/resultsetmetadata"):
            return 200, {"columns": [{"columnName": "value", "dataType": "INT", "columnIndex": 0}]}
        if path.endswith("/operations/operation-ddl/resultsetmetadata"):
            return 200, {"columns": []}
        if path.endswith("/operations/operation-empty/rowset") or path.endswith("/operations/operation-ddl/rowset"):
            return 200, {"rowCount": 0, "rows": []}
        return 404, {"error": "unexpected endpoint"}

    with kyuubi_server(handler) as (uri, requests):
        client = KyuubiSqlSessionClient(uri)
        session = client.open_session()
        empty_select = client.execute_sql(session, first_sql, sync_wait_timeout_seconds=3)
        assert empty_select.kind == "COMPLETED"
        assert [column.name for column in empty_select.columns] == ["value"]
        assert empty_select.rows == ()

        ddl = client.execute_sql(session, second_sql, sync_wait_timeout_seconds=3)
        assert ddl.kind == "COMPLETED"
        first_terminal = next(
            index for index, item in enumerate(trace)
            if item["method"] == "GET" and item["path"].endswith("/operations/operation-empty/event")
        )
        second_submit = next(
            index for index, item in enumerate(trace)
            if item.get("sql") == second_sql
        )
        assert second_submit > first_terminal


def test_metadata_404_after_sql_acceptance_preserves_operation_handle():
    def handler(request):
        path = urlsplit(request["path"]).path
        if path == "/api/v1/sessions":
            return 200, _session_body(uri, "session-metadata-error")
        if path.endswith("/sessions/session-metadata-error/operations"):
            return 200, []
        if path.endswith("/sessions/session-metadata-error/operations/statement"):
            return 200, {"identifier": "operation-metadata-error"}
        if path.endswith("/operations/operation-metadata-error/event"):
            return 200, {"statementId": "operation-metadata-error", "state": "FINISHED_STATE"}
        if path.endswith("/operations/operation-metadata-error/resultsetmetadata"):
            return 404, {"message": "metadata conversion failed"}
        return 404, {"error": "unexpected endpoint"}

    with kyuubi_server(handler) as (uri, _):
        client = KyuubiSqlSessionClient(uri)
        session = client.open_session()
        with pytest.raises(KyuubiSqlOperationRequestError) as error:
            client.execute_sql(session, "SELECT unsupported_type", sync_wait_timeout_seconds=3)
        assert error.value.handle.operation_id == "operation-metadata-error"


def test_server_query_timeout_is_terminal_failure_with_handle():
    def handler(request):
        path = urlsplit(request["path"]).path
        if path == "/api/v1/sessions":
            return 200, _session_body(uri, "session-3")
        if path.endswith("/sessions/session-3/operations"):
            return 200, []
        if path.endswith("/sessions/session-3/operations/statement"):
            return 200, {"identifier": "operation-3"}
        if path.endswith("/operations/operation-3/event"):
            return 200, {
                "statementId": "operation-3",
                "state": "TIMEDOUT_STATE",
                "exception": {"message": "server queryTimeout elapsed"},
            }
        return 404, {"error": "unexpected endpoint"}

    with kyuubi_server(handler) as (uri, _):
        client = KyuubiSqlSessionClient(uri)
        session = client.open_session()
        failed = client.execute_sql(session, "SELECT 1", sync_wait_timeout_seconds=3)
        assert failed.kind == "FAILED"
        assert failed.handle.operation_id == "operation-3"
        assert failed.status.state == "TIMEDOUT_STATE"
        assert failed.status.diagnostic == "server queryTimeout elapsed"


def test_lost_post_response_is_reconciled_without_resubmitting_sql():
    post_count = [0]

    def handler(request):
        path = urlsplit(request["path"]).path
        if path == "/api/v1/sessions":
            return 200, _session_body(uri, "session-4")
        if path.endswith("/sessions/session-4/operations"):
            if post_count[0] == 0:
                return 200, []
            return 200, [{
                "identifier": "operation-4",
                "statement": "CREATE TABLE t (id INT)",
                "state": "FINISHED_STATE",
            }]
        if path.endswith("/sessions/session-4/operations/statement"):
            post_count[0] += 1
            return None
        if path.endswith("/operations/operation-4/event"):
            return 200, {"statementId": "operation-4", "state": "FINISHED_STATE"}
        if path.endswith("/operations/operation-4/resultsetmetadata"):
            return 200, {"columns": []}
        if path.endswith("/operations/operation-4/rowset"):
            return 200, {"rowCount": 0, "rows": []}
        return 404, {"error": "unexpected endpoint"}

    with kyuubi_server(handler) as (uri, _):
        client = KyuubiSqlSessionClient(uri, request_timeout_seconds=2)
        session = client.open_session()
        result = client.execute_sql(session, "CREATE TABLE t (id INT)", sync_wait_timeout_seconds=3)
        assert result.kind == "COMPLETED"
        assert result.handle.operation_id == "operation-4"
        assert post_count[0] == 1


def test_config_rejects_unsupported_uri_and_nonpositive_timeouts():
    with pytest.raises(ValueError):
        KyuubiSqlSessionClient("ftp://kyuubi.example.internal")
    with pytest.raises(ValueError):
        KyuubiSqlSessionClient("http://kyuubi.example.internal", request_timeout_seconds=0)
