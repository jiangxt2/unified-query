# Kyuubi Spark 提交与 SQL Session 执行

Unified Query 提供两类互相独立的 Kyuubi REST 能力：

- Batch REST：提交通用 Spark 应用，跟踪 batch 状态、日志和取消结果；
- SQL Session REST：在可复用的 Kyuubi session 中逐条执行 SparkSQL，同步等待结果或返回 operation handle。

SQL Session 能力使用 Kyuubi 原生 Session/Operation REST API，不依赖 Pista，也不修改 Batch API。REST API 在 Kyuubi 中标记为 experimental；当前实现以 Kyuubi 1.12.0 协议为基线，详见 [Kyuubi REST API v1](https://kyuubi.readthedocs.io/en/v1.12.0/client/rest/rest_api.html)。

## SQL Session 执行模型

客户端创建一次 session，并复用该 session 执行后续 SQL。一次 executeSql / execute_sql 调用只接受一条 SQL。需要执行多条 SQL 时，由调用方按语句切分并顺序提交；前一条操作未进入终态前，不要提交依赖它的下一条 SQL。该接口不提供多语句原子性或事务回滚。

执行请求使用 Kyuubi REST 操作接口，设置 runAsync=true，并省略 queryTimeout：

| 用途 | Kyuubi REST endpoint |
| --- | --- |
| 创建 session | POST /api/v1/sessions |
| 提交一条 SQL | POST /api/v1/sessions/{sessionHandle}/operations/statement |
| 查询 operation 状态 | GET /api/v1/operations/{operationHandle}/event |
| 读取列信息 | GET /api/v1/operations/{operationHandle}/resultsetmetadata |
| 分页读取行 | GET /api/v1/operations/{operationHandle}/rowset |
| 对账 session operations | GET /api/v1/sessions/{sessionHandle}/operations |
| 关闭 operation | PUT /api/v1/operations/{operationHandle}，请求 action=close |
| 关闭 session | DELETE /api/v1/sessions/{sessionHandle} |

客户端等待窗口默认 300 秒，可在每次 SQL 调用时覆盖。它只控制 SDK 何时停止等待并返回 handle，不取消或关闭 SQL operation。operation 已完成但结果还在分页读取时，同一等待窗口仍然生效；调用方可稍后使用 handle 再取结果。

客户端等待窗口与 Kyuubi 服务端配置 kyuubi.operation.query.timeout 相互独立。SDK 不向 SQL 请求发送 queryTimeout，执行上限由 Kyuubi 服务端配置决定。服务端 queryTimeout 到期可能取消 SQL；SDK 会返回带 operation handle 的失败终态和诊断。Kyuubi 服务端未设置该项时，长 SQL 可以继续运行。

结果状态有三种：

- COMPLETED：operation 已成功完成；SDK 返回 Kyuubi 提供的列和行。DDL/DML 的命令输出由 Kyuubi 决定，SDK 不保证提供通用受影响行数；
- PENDING：客户端等待窗口已到，但 operation 还在运行或结果读取未完成；结果中带 operation handle 和最近一次状态；
- FAILED：Kyuubi 已返回失败、取消、关闭或服务端超时等终态；结果保留 operation handle、状态和可用诊断。

PENDING 不代表取消。调用方可用 getOperationStatus / get_operation_status 查询状态，并用 getResult / get_result 继续等待与取数。若需要顺序执行下一条 SQL，必须先确认前一 operation 已进入终态；只有成功终态才能继续业务流程。

Operation handle 包含 session ID、operation ID 和 Kyuubi instance 路由信息，不包含 SQL 文本或凭据。后续操作会路由到创建 session 的 Kyuubi 实例。SQL 已被接受后，如果后续状态或结果请求失败，Scala/Java 会抛出包含 operation handle 的 KyuubiSqlOperationRequestException，Python 会抛出包含 handle 的 KyuubiSqlOperationRequestError；调用方可据此稍后查询，不应重提 SQL。handle 的有效期受 Kyuubi session / operation 生命周期、idle timeout 和服务器可用性约束；SDK 不提供跨服务重启的持久任务注册表。调用方可在结果不再需要时显式关闭 operation，并在整组 SQL 完成后显式关闭 session；也可由 Kyuubi 服务端按 idle 生命周期回收。

SQL 执行成功但 Kyuubi 返回空列 schema 时，SDK 返回空列、空行；metadata、状态或 rowset 请求本身失败时，SDK 保留 operation handle 并报告取数/状态错误，不将其当作成功空结果。

同步等待窗口包含提交前的 operation 快照、SQL 提交、状态等待和结果读取。若窗口在 SQL 提交前耗尽，客户端报传输超时且没有 operation handle，因为服务端尚未收到 SQL。若 SQL POST 的响应丢失或传输超时，SDK 会在窗口到期后额外读取一次该 session 的 operation 列表，使用提交前快照和 SQL 文本尝试恢复唯一的新 operation；这次必要对账最多再占用一个 HTTP 请求超时。SDK 不会自动重放 SQL。若无法唯一确认 operation，会抛出“提交结果未知”的传输错误；调用方应先检查 Kyuubi session operations，再决定是否重提，避免重复执行有副作用的 SQL。

Kyuubi rowset 通过分页接口拉取，但 COMPLETED 返回的是完整内存结果。大结果集会占用客户端内存；应在 SQL 中控制返回数据量。operation/session 被服务端回收后，后续状态或结果查询会失败。

## Scala SQL Session API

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

Scala 的 openSession、executeSql、getOperationStatus、getResult、closeOperation 和 closeSession 均返回 Future。executeSql 和 getResult 的等待窗口参数 syncWaitTimeoutSeconds 默认 300 秒，可按次覆盖。Future 外层 Await 时间还应包含 KyuubiConfig.requestTimeoutSeconds 所代表的单次 HTTP 请求预算。

## Java SQL Session API

Java 使用 Scala 客户端的同步薄包装：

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

Java 同步包装只委托 Scala 实现，不重复 HTTP、JSON、分页和错误处理逻辑。等待窗口通过 executeSql / getResult 的参数覆盖；构造客户端的 requestTimeoutSeconds 仍然只控制单次 HTTP 请求。
Java 调用方可保存 sessionId、kyuubiInstance 和 operationId，并使用
KyuubiSqlOperationHandleJava 的三参数构造器在后续调用中恢复 handle；构造客户端时仍需提供凭据。

## Python SQL Session API

Python 使用标准库 HTTP，保持同步 API：

~~~python
import os

from unified_query_api import KyuubiSqlSessionClient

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

Python execute_sql 和 get_result 的 sync_wait_timeout_seconds 默认 300 秒，可按次覆盖；构造客户端的 request_timeout_seconds 是单次 HTTP 请求超时，默认 30 秒。

### 同一 session 顺序执行多条 SQL

多条 SQL 仍由调用方逐条提交。下面示例在同一个 session 中顺序执行 `DROP TABLE`、`CREATE TABLE`、`INSERT` 和 `SELECT`；每条调用只提交一条 SQL，等前一条成功完成后再继续：

~~~python
import os
from uuid import uuid4

from unified_query_api import KyuubiSqlSessionClient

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

## Batch REST 提交

Batch REST 适用于提交带 resource 和 className 的通用 Spark 应用。调用方负责提供 resource、className、conf 和 args；Unified Query 不解析或执行该 Spark 应用，不构造 Pista Assembly，也不管理 Spark/YARN/Kubernetes 集群。

客户端使用以下 API：

| 操作 | Endpoint |
| --- | --- |
| 提交 | POST /api/v1/batches |
| 查询 | GET /api/v1/batches/{batchId} |
| 日志 | GET /api/v1/batches/{batchId}/localLog?from=&size= |
| 取消 | DELETE /api/v1/batches/{batchId} |

Scala 示例：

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

Batch REST 不执行 SQL，也不改变上面的 SQL Session 执行语义。Batch ID 与 SQL operation handle 是不同资源标识。
Batch 提交不会自动重试、回退到 spark-submit、轮询等待或缓存 Batch 状态；提交结果未知时，由调用方使用已有 Batch 查询接口核实。

Java 示例：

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

Python 示例：

~~~python
import os

from unified_query_api import KyuubiBatchClient, KyuubiBatchRequest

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

Batch API 还提供 getBatch / get_batch、getLocalLog / get_local_log 和 cancel。Scala、Java 与 Python
只使用现有 Kyuubi REST 能力，不引入 Spark、Pista 或新的运行时依赖。

## 外部集成测试

### Kyuubi SQL Session IT

Kyuubi Batch 和 SQL Session IT 默认通过 Testcontainers 启动版本清单中的本地 Kyuubi 镜像，执行完毕后清理自己创建的容器。当前镜像为 `apache/kyuubi:1.12.0-spark-arm64`，需要预先构建并加载到本机 Docker；IT 不会从 registry 拉取该本地 tag。测试固定映射 REST 端口 `127.0.0.1:10099`，启动前确认端口空闲。

如果已经有可用的 Kyuubi/Spark 服务，可以设置 `UQ_KYUUBI_URI` 跳过容器启动。两种模式都执行有结果的 SELECT、零行 SELECT、预期失败 SQL、临时视图 DDL，以及在同一 session 中顺序执行 `DROP TABLE`、`CREATE TABLE`、`INSERT`、`SELECT` 的流程。

Scala SQL Session IT：

~~~bash
mvn test -Pkyuubi-sql-integration
~~~

Python SQL Session IT：

~~~bash
cd python
uv run --extra dev pytest --noconftest -m external_integration tests/integration/test_kyuubi_sql_session.py
~~~

两端可选使用 `UQ_KYUUBI_USERNAME`、`UQ_KYUUBI_PASSWORD` 和 `UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS`；等待窗口由 `UQ_KYUUBI_SQL_IT_WAIT_SECONDS` 配置，默认 300 秒。

### Kyuubi Batch IT

Scala：

~~~bash
mvn test -Pkyuubi-integration
~~~

Python：

~~~bash
cd python
uv run --extra dev pytest --noconftest -q -m external_integration tests/integration/test_kyuubi_submission.py
~~~

本地镜像模式默认使用 Spark 3.5.8 示例 JAR、`SparkPi` 成功/取消场景和不存在的主类失败场景。需要覆盖时可设置以下环境变量：

- `UQ_KYUUBI_URI`、`UQ_KYUUBI_USERNAME` 和 `UQ_KYUUBI_PASSWORD`；
- 按场景覆盖的 `UQ_KYUUBI_SUCCESS_RESOURCE`、`UQ_KYUUBI_SUCCESS_CLASS`、`UQ_KYUUBI_FAILURE_RESOURCE`、`UQ_KYUUBI_FAILURE_CLASS`、`UQ_KYUUBI_CANCEL_RESOURCE` 和 `UQ_KYUUBI_CANCEL_CLASS`；
- 可选的 `UQ_KYUUBI_CONF_JSON`、`UQ_KYUUBI_ARGS_JSON`，或 `UQ_KYUUBI_SUCCESS_ARGS_JSON`、`UQ_KYUUBI_FAILURE_ARGS_JSON`、`UQ_KYUUBI_CANCEL_ARGS_JSON`；
- 可选的 `UQ_KYUUBI_UNKNOWN_BATCH_ID`、`UQ_KYUUBI_IT_TIMEOUT_SECONDS` 和 `UQ_KYUUBI_REQUEST_TIMEOUT_SECONDS`。

Kyuubi 在 local Spark 模式下可能没有 YARN application ID；`appId`、`appUrl`、`appDiagnostic` 和部分 `appState` 字段允许为空或为 `NOT_FOUND`，Batch ID、state 和 local log 仍必须可查询。

真实 IT 运行前应确认 Docker daemon、镜像 tag 和 REST 端口；每个独立套件应建立测试矩阵和执行台账，并保留测试日志。当前协议基线为 Kyuubi 1.12.0 + Spark 3.5.8。

## 错误和安全

- 非 2xx 响应、传输错误和非法响应保持可识别的错误语义；
- SQL POST 不自动重试；响应不确定时只使用 session operations 对账，无法唯一确认时返回未知提交结果；
- SQL、密码和认证头不写入日志或传输异常文本；
- HTTP Basic Authentication 通过 Authorization header 发送；
- session 和 operation handle 不包含认证信息，调用方需妥善保存 handle 与自己的连接凭据；
- Kyuubi operation/session 过期后，handle 不保证仍然可查询。
