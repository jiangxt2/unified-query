"""Self-contained fixtures for the privilege-catalog service integration tests."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from tests.integration.native_container import NativeClickHouseEnvironment
from unified_query_api.connectors import ClickHouseConnector
from unified_query_api.core.config import ClickHouseConfig
from unified_query_api.core.connection_pools import EngineType, get_global_pools


@pytest.fixture(scope="session")
def service_clickhouse_config():
    environment = NativeClickHouseEnvironment()
    endpoint = environment.start()
    config = ClickHouseConfig(
        host=endpoint.host,
        port=endpoint.http_port,
        username=endpoint.username,
        password=endpoint.password,
        database=endpoint.database,
        protocol="http",
    )
    connector = ClickHouseConnector(config)
    try:
        connector.execute_update("CREATE DATABASE IF NOT EXISTS test_db")
        connector.create_table(
            "test_db",
            "cohort_assets",
            [
                {"name": "id", "type": "UInt32", "comment": "identifier"},
                {"name": "name", "type": "String", "comment": "asset name"},
            ],
            order_by="id",
        )
        yield config
    finally:
        try:
            connector.execute_update("DROP DATABASE IF EXISTS test_db")
        except Exception:
            pass
        get_global_pools().close_pool(
            EngineType.CLICKHOUSE,
            config.host,
            config.port,
            config.database,
            protocol=config._normalized_protocol,
        )
        environment.stop()


@pytest.fixture(scope="session")
def catalog_privilege_url():
    payload = json.dumps(
        {
            "code": 200,
            "data": {
                "tables": [
                    {"db_name": "test_db", "table_name_en": "cohort_assets"},
                    {"db_name": "other_db", "table_name_en": "other_table"},
                ]
            },
        }
    ).encode("utf-8")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - stdlib handler API
            if self.path != "/api/v1/catalog/privileges":
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/api/v1/catalog/privileges"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
