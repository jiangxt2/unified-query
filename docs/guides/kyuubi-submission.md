# Kyuubi Batch REST and SQL Session

Unified Query provides two independent Kyuubi REST interfaces: Batch REST submits Spark applications and manages batch status, logs, and cancellation; SQL Session executes individual Spark SQL statements in a reusable session. SQL Session uses Kyuubi's native Session/Operation REST API without changing Batch behavior. Kyuubi marks the REST API experimental; the implementation targets Kyuubi 1.12.0. See [Kyuubi REST API v1](https://kyuubi.readthedocs.io/en/v1.12.0/client/rest/rest_api.html).

## SQL Session execution

Create a session and submit one statement per `executeSql`/`execute_sql` call. Split multi-statement workflows yourself and wait for the previous operation to reach a successful terminal state before executing dependent statements. The interface does not provide multi-statement atomicity or rollback.

Requests use `runAsync=true` and omit `queryTimeout`:

| Purpose | REST endpoint |
| --- | --- |
| Create session | POST /api/v1/sessions |
| Submit statement | POST /api/v1/sessions/{sessionHandle}/operations/statement |
| Operation status | GET /api/v1/operations/{operationHandle}/event |
| Result metadata | GET /api/v1/operations/{operationHandle}/resultsetmetadata |
| Row pages | GET /api/v1/operations/{operationHandle}/rowset |
| Reconcile session operations | GET /api/v1/sessions/{sessionHandle}/operations |
| Close operation | PUT /api/v1/operations/{operationHandle} with action=close |
| Close session | DELETE /api/v1/sessions/{sessionHandle} |

The client wait window defaults to 300 seconds and can be overridden per call. It controls when the SDK returns a handle, not cancellation or closure; it also applies while fetching pages after execution completes. Kyuubi's `kyuubi.operation.query.timeout` is separate and controls the server's execution limit. A server timeout may cancel SQL and returns a failed terminal state with a handle and diagnostic.

- `COMPLETED`: execution succeeded; the SDK returns Kyuubi's columns and rows. DDL/DML output is server-defined and does not promise a generic affected-row count.
- `PENDING`: the wait expired before execution or result fetching completed; the result carries the handle and latest status.
- `FAILED`: Kyuubi reported failure, cancellation, closure, or server timeout; the handle and available diagnostic are retained.

PENDING does not mean canceled. Use `getOperationStatus`/`get_operation_status` and `getResult`/`get_result` to continue. Handles contain session ID, operation ID, and Kyuubi instance routing information, not SQL or credentials. Status/result request failures after acceptance retain the handle in `KyuubiSqlOperationRequestException` or `KyuubiSqlOperationRequestError`; query it later rather than resubmitting. Handles are bounded by session/operation lifetime, idle timeout, and server availability and are not a persistent registry across restarts. Close operations and sessions when finished, or let server idle policies reclaim them.

A successful result with an empty column schema returns empty columns and rows. Metadata, status, or rowset request failures are errors, not successful empty results. The wait window covers the pre-submit operation snapshot, SQL submission, status wait, and result retrieval. Expiry before submission yields a transport timeout without a handle. If the POST response is lost or times out, the SDK makes one additional session-operations request after the window and uses the snapshot and SQL text to identify a unique operation. This can add one HTTP request timeout. SQL is not replayed; if reconciliation is ambiguous, the caller must inspect operations before resubmission.

Rowsets are fetched in pages but `COMPLETED` materializes the full result in memory. Limit large results in SQL. Expired operations and sessions cannot be queried reliably.

## Scala SQL Session

~~~scala
import com.portofino.unifiedquery.submission._
import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

val client = new KyuubiSqlSessionClient(KyuubiConfig(
  serverUri = sys.env("KYUUBI_URI"),
  username = sys.env.get("KYUUBI_USERNAME"),
  password = sys.env.get("KYUUBI_PASSWORD")
))

val session = Await.result(
  client.openSession(Map("kyuubi.session.engine.type" -> "SPARK_SQL")),
  40.seconds)

val outcome = Await.result(
  client.executeSql(session, "SELECT 1 AS value"),
  360.seconds)

val finalOutcome = outcome match {
  case pending: KyuubiSqlPending =>
    val status = Await.result(client.getOperationStatus(pending.handle), 35.seconds)
    println(status.state)
    Await.result(client.getResult(pending.handle), 330.seconds)
  case other => other
}

finalOutcome match {
  case completed: KyuubiSqlCompleted =>
    println(completed.result.columns.map(_.name))
    println(completed.result.rows)
  case pending: KyuubiSqlPending =>
    println(pending.handle.operationId)
    println("Keep the session open and query this handle later.")
  case failed: KyuubiSqlFailed =>
    println(failed.status.diagnostic)
}

if (!finalOutcome.isInstanceOf[KyuubiSqlPending]) {
  Await.result(client.closeOperation(finalOutcome.handle), 35.seconds)
  Await.result(client.closeSession(session), 35.seconds)
}
~~~

`openSession`, `executeSql`, `getOperationStatus`, `getResult`, `closeOperation`, and `closeSession` return Futures. `syncWaitTimeoutSeconds` defaults to 300 seconds; outer `Await` budgets should also include `KyuubiConfig.requestTimeoutSeconds` for individual HTTP requests.

## Java SQL Session

~~~java
import com.portofino.unifiedquery.submission.KyuubiSqlSessionClientJava;
import java.util.Map;

var client = new KyuubiSqlSessionClientJava(
    System.getenv("KYUUBI_URI"),
    System.getenv("KYUUBI_USERNAME"),
    System.getenv("KYUUBI_PASSWORD"),
    30);

var session = client.openSession(Map.of("kyuubi.session.engine.type", "SPARK_SQL"));
var outcome = client.executeSql(session, "SELECT 1 AS value", 300);
if ("PENDING".equals(outcome.getKind())) {
    System.out.println(client.getOperationStatus(outcome.getHandle()).getState());
    outcome = client.getResult(outcome.getHandle(), 300);
}

if ("COMPLETED".equals(outcome.getKind())) {
    System.out.println(outcome.getColumns());
    System.out.println(outcome.getRows());
} else if ("PENDING".equals(outcome.getKind())) {
    System.out.println("Keep the session open and query this handle later.");
} else {
    System.out.println(outcome.getStatus().getDiagnostic());
}
if (!"PENDING".equals(outcome.getKind())) {
    client.closeOperation(outcome.getHandle());
    client.closeSession(session);
}
~~~

The synchronous Java facade delegates HTTP, JSON, pagination, and errors to Scala. Override the wait window on `executeSql`/`getResult`; `requestTimeoutSeconds` controls each HTTP request. Java callers can restore a handle using the three-argument `KyuubiSqlOperationHandleJava` constructor with session ID, Kyuubi instance, and operation ID, while supplying credentials separately.

## Python SQL Session

~~~python
import os

from unified_query import KyuubiSqlSessionClient

client = KyuubiSqlSessionClient(
    os.environ["KYUUBI_URI"],
    username=os.environ.get("KYUUBI_USERNAME", ""),
    password=os.environ.get("KYUUBI_PASSWORD", ""),
)

session = client.open_session({"kyuubi.session.engine.type": "SPARK_SQL"})
outcome = client.execute_sql(session, "SELECT 1 AS value")

if outcome.kind == "COMPLETED":
    print([column.name for column in outcome.columns])
    print(outcome.rows)
elif outcome.kind == "PENDING":
    print(client.get_operation_status(outcome.handle).state)
    outcome = client.get_result(outcome.handle)
    if outcome.kind == "COMPLETED":
        print([column.name for column in outcome.columns])
        print(outcome.rows)
    elif outcome.kind == "FAILED":
        print(outcome.status.diagnostic)
    else:
        print("Keep the session open and query this handle later.")
elif outcome.kind == "FAILED":
    print(outcome.status.diagnostic)

if outcome.kind != "PENDING":
    client.close_operation(outcome.handle)
    client.close_session(session)
~~~

`sync_wait_timeout_seconds` defaults to 300 seconds per call; the client's `request_timeout_seconds` defaults to 30 seconds per HTTP request.

### Sequential statements

The caller submits one statement at a time, waiting for success before the next statement:

~~~python
import os
from uuid import uuid4

from unified_query import KyuubiSqlSessionClient

client = KyuubiSqlSessionClient(
    os.environ["KYUUBI_URI"],
    username=os.environ.get("KYUUBI_USERNAME", ""),
    password=os.environ.get("KYUUBI_PASSWORD", ""),
)
session = client.open_session({"kyuubi.session.engine.type": "SPARK_SQL"})
table_name = f"uq_example_{uuid4().hex}"


def execute_and_close(statement: str):
    outcome = client.execute_sql(session, statement, sync_wait_timeout_seconds=300)
    while outcome.kind == "PENDING":
        outcome = client.get_result(outcome.handle, sync_wait_timeout_seconds=300)
    if outcome.kind == "FAILED":
        diagnostic = outcome.status.diagnostic or outcome.status.state
        client.close_operation(outcome.handle)
        raise RuntimeError(diagnostic)
    client.close_operation(outcome.handle)
    return outcome


try:
    execute_and_close(f"DROP TABLE IF EXISTS {table_name}")
    execute_and_close(
        f"CREATE TABLE {table_name} (id INT, label STRING) USING PARQUET"
    )
    execute_and_close(
        f"INSERT INTO {table_name} VALUES (1, 'first'), (2, 'second')"
    )
    selected = execute_and_close(
        f"SELECT id, label FROM {table_name} ORDER BY id"
    )
    print(selected.rows)
finally:
    try:
        execute_and_close(f"DROP TABLE IF EXISTS {table_name}")
    finally:
        client.close_session(session)
~~~

## Batch REST

Batch REST submits generic Spark applications using caller-provided `resource`, `className`, `conf`, and `args`. Unified Query does not parse or execute the application, construct an assembly, or manage a Spark/YARN/Kubernetes cluster.

| Operation | Endpoint |
| --- | --- |
| Submit | POST /api/v1/batches |
| Query | GET /api/v1/batches/{batchId} |
| Logs | GET /api/v1/batches/{batchId}/localLog?from=&size= |
| Cancel | DELETE /api/v1/batches/{batchId} |

Scala:

~~~scala
import com.portofino.unifiedquery.submission.{KyuubiBatchClient, KyuubiBatchRequest, KyuubiConfig}
import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

val client = new KyuubiBatchClient(KyuubiConfig(
  serverUri = sys.env("KYUUBI_URI"),
  username = sys.env.get("KYUUBI_USERNAME"),
  password = sys.env.get("KYUUBI_PASSWORD")
))

val batch = Await.result(client.submit(KyuubiBatchRequest(
  resource = "hdfs:///jobs/example.jar",
  className = "example.Main",
  name = "example-batch",
  conf = Map("spark.master" -> "yarn"),
  args = Seq("--input", "hdfs:///data/input"))), 30.seconds)

println(batch.id)
~~~

Batch does not execute SQL; batch IDs and SQL operation handles are distinct. Submission is not automatically retried, routed to `spark-submit`, polled, or cached. Reconcile unknown submission outcomes through the existing Batch APIs.

Java:

~~~java
import com.portofino.unifiedquery.submission.KyuubiBatchClientJava;
import java.util.List;
import java.util.Map;

var client = new KyuubiBatchClientJava(
    System.getenv("KYUUBI_URI"),
    System.getenv("KYUUBI_USERNAME"),
    System.getenv("KYUUBI_PASSWORD"),
    30);

var batch = client.submit(
    "hdfs:///jobs/example.jar",
    "example.Main",
    "example-batch",
    Map.of("spark.master", "yarn"),
    List.of("--input", "hdfs:///data/input"));
System.out.println(batch.getId());
~~~

Python:

~~~python
import os

from unified_query import KyuubiBatchClient, KyuubiBatchRequest

client = KyuubiBatchClient(
    os.environ["KYUUBI_URI"],
    username=os.environ.get("KYUUBI_USERNAME", ""),
    password=os.environ.get("KYUUBI_PASSWORD", ""),
)
batch = client.submit(KyuubiBatchRequest(
    resource="hdfs:///jobs/example.jar",
    class_name="example.Main",
    conf={"spark.master": "yarn"},
    args=["--input", "hdfs:///data/input"],
))
print(batch.id)
~~~

Clients expose status, local logs, and cancellation through the existing Kyuubi REST API.

## External integration tests

Batch and SQL Session IT can use the pinned local `apache/kyuubi:1.12.0-spark-arm64` image, which must already be built and loaded; the tests do not pull this local tag. The container maps REST to `127.0.0.1:10099`, so confirm the port is free. Alternatively set `UQ_KYUUBI_URI` to a prepared Kyuubi/Spark service. Use a dedicated test environment: tests submit/cancel jobs and create/drop tables.

SQL Session IT:

~~~bash
mvn test -Pkyuubi-sql-integration
~~~

~~~bash
cd python
uv run --extra dev pytest --noconftest -m external_integration tests/integration/test_kyuubi_sql_session.py
~~~

Optional authentication/request settings are `UQ_KYUUBI_USERNAME`, `UQ_KYUUBI_PASSWORD`, and `UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS`; `UQ_KYUUBI_SQL_IT_WAIT_SECONDS` defaults to 300.

Batch IT:

~~~bash
mvn test -Pkyuubi-integration
~~~

~~~bash
cd python
uv run --extra dev pytest --noconftest -q -m external_integration tests/integration/test_kyuubi_submission.py
~~~

The local image uses the Spark 3.5.8 example JAR, `SparkPi` for success/cancel, and a nonexistent class for failure. Override with `UQ_KYUUBI_SUCCESS_RESOURCE`/`CLASS`, `UQ_KYUUBI_FAILURE_RESOURCE`/`CLASS`, `UQ_KYUUBI_CANCEL_RESOURCE`/`CLASS`, `UQ_KYUUBI_CONF_JSON`, `UQ_KYUUBI_ARGS_JSON`, per-scenario `*_ARGS_JSON`, `UQ_KYUUBI_UNKNOWN_BATCH_ID`, `UQ_KYUUBI_IT_TIMEOUT_SECONDS`, or `UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS` as needed.

Local Spark may not have a YARN application ID: `appId`, `appUrl`, `appDiagnostic`, and some `appState` values can be empty or `NOT_FOUND`, but batch ID, state, and local logs must remain queryable. Before real IT, verify Docker, the image tag, and REST port; retain test logs and record the test matrix. The protocol baseline is Kyuubi 1.12.0 with Spark 3.5.8.

## Errors and security

Non-2xx responses, transport failures, and invalid responses retain distinguishable errors. SQL POST is never automatically retried; ambiguous outcomes use session-operation reconciliation. SQL, passwords, and authentication headers must not enter logs or transport exception text. Basic Auth uses the Authorization header. Handles do not contain credentials, and expired handles may no longer be queryable.
