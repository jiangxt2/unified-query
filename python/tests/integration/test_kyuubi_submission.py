"""Real Kyuubi Batch REST integration tests against the pinned local image."""

import json
import os
import time
from uuid import uuid4

import pytest

from tests.integration.kyuubi_container import KyuubiDockerEnvironment
from unified_query_api import KyuubiBatchClient, KyuubiBatchRequest, KyuubiHttpError

pytestmark = pytest.mark.external_integration

TERMINAL_STATES = {"FINISHED", "ERROR", "CANCELED"}
SPARK_EXAMPLES_RESOURCE = "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.8.jar"


@pytest.fixture(scope="module")
def kyuubi_uri():
    with KyuubiDockerEnvironment() as uri:
        yield uri


def _client(uri: str) -> KyuubiBatchClient:
    return KyuubiBatchClient(
        uri,
        username=os.environ.get("UQ_KYUUBI_USERNAME", ""),
        password=os.environ.get("UQ_KYUUBI_PASSWORD", ""),
        request_timeout_seconds=int(os.environ.get("UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS", "30")),
    )


def _request(prefix: str) -> KyuubiBatchRequest:
    conf_json = os.environ.get("UQ_KYUUBI_CONF_JSON", "{}")
    default_args = {"SUCCESS": ["1"], "FAILURE": [], "CANCEL": ["1000"]}[prefix]
    args_json = os.environ.get(
        f"UQ_KYUUBI_{prefix}_ARGS_JSON",
        os.environ.get("UQ_KYUUBI_ARGS_JSON", json.dumps(default_args)),
    )
    conf = json.loads(conf_json)
    args = json.loads(args_json)
    if not isinstance(conf, dict) or not all(isinstance(key, str) and isinstance(value, str) for key, value in conf.items()):
        pytest.fail("UQ_KYUUBI_CONF_JSON must be a JSON object of string values")
    if not isinstance(args, list) or not all(isinstance(value, str) for value in args):
        pytest.fail("UQ_KYUUBI_ARGS_JSON must be a JSON array of strings")
    default_class = (
        "org.apache.spark.examples.DoesNotExist"
        if prefix == "FAILURE"
        else "org.apache.spark.examples.SparkPi"
    )
    return KyuubiBatchRequest(
        resource=os.environ.get(f"UQ_KYUUBI_{prefix}_RESOURCE", "").strip() or SPARK_EXAMPLES_RESOURCE,
        class_name=os.environ.get(f"UQ_KYUUBI_{prefix}_CLASS", "").strip() or default_class,
        name=os.environ.get(f"UQ_KYUUBI_{prefix}_NAME", f"unified-query-{prefix.lower()}"),
        conf=conf,
        args=args,
    )


def _wait_for_terminal(client: KyuubiBatchClient, batch_id: str):
    timeout = int(os.environ.get("UQ_KYUUBI_IT_TIMEOUT_SECONDS", "300"))
    deadline = time.monotonic() + timeout
    latest = client.get_batch(batch_id)
    while time.monotonic() < deadline:
        if latest.state in TERMINAL_STATES:
            return latest
        time.sleep(2)
        latest = client.get_batch(batch_id)
    raise AssertionError(f"Kyuubi batch {batch_id} did not finish within {timeout}s")


def test_real_kyuubi_success_status_and_local_log(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    submitted = client.submit(_request("SUCCESS"))
    assert submitted.id

    completed = _wait_for_terminal(client, submitted.id)
    assert completed.state == "FINISHED"
    assert completed.app_id is None or completed.app_id
    assert completed.app_state in {None, "SUCCEEDED", "FINISHED", "NOT_FOUND"}

    log = client.get_local_log(submitted.id)
    assert log.row_count >= len(log.log_row_set)


def test_real_kyuubi_failure_propagates_application_diagnostic(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    submitted = client.submit(_request("FAILURE"))
    completed = _wait_for_terminal(client, submitted.id)

    assert completed.state == "ERROR"
    log = client.get_local_log(submitted.id)
    assert log.log_row_set


def test_real_kyuubi_cancel_returns_success_and_terminal_state(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    submitted = client.submit(_request("CANCEL"))
    canceled = client.cancel(submitted.id)

    assert canceled.success is True
    completed = _wait_for_terminal(client, submitted.id)
    assert completed.state == "CANCELED"


def test_real_kyuubi_http_rejection_propagates(kyuubi_uri: str):
    client = _client(kyuubi_uri)
    unknown_batch_id = os.environ.get("UQ_KYUUBI_UNKNOWN_BATCH_ID", "").strip()
    if not unknown_batch_id:
        unknown_batch_id = f"uq-unknown-{uuid4().hex}"
    with pytest.raises(KyuubiHttpError) as rejection:
        client.get_batch(unknown_batch_id)
    assert rejection.value.status_code == 404
