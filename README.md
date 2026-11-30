# Unified Query

Unified Query 是面向 Doris、ClickHouse、MySQL、PostgreSQL 和 Hive 的统一数据库操作库，
包含 Scala/Java 主实现、Python SDK，以及只提供元数据查询的 Go SDK。

## 能力边界

| 能力 | Scala/Java | Python | Go |
| --- | --- | --- | --- |
| 业务数据查询 | 五个引擎 | 五个引擎 | 不提供 |
| DDL/DML | 按引擎 capability | 按 connector 能力 | 不提供 |
| 流式与分页查询 | 支持 | 支持 | 不提供 |
| 批量写入 | Doris、ClickHouse、MySQL、PostgreSQL | Doris、ClickHouse、MySQL、PostgreSQL | 不提供 |
| Gravitino 元数据 | 支持 | 支持 | 支持 |
| 数据库/HS2 直连元数据 | 支持 | 支持 | 支持 |

当前业务 SQL 引擎为 Doris、ClickHouse、MySQL、PostgreSQL 和 HiveServer2。Go SDK 只提供
Gravitino、数据库直连和 HiveServer2 元数据查询，不提供业务 SQL、DDL、DML 或 SQL 资源预估。

| 引擎 | Scala/Java 业务 SQL | Python 业务 SQL | Go 能力 | SQL 资源与裁剪预估 |
| --- | --- | --- | --- | --- |
| Doris | 支持 | 支持 | 只支持元数据 | 支持 |
| ClickHouse | 支持 | 支持 | 只支持元数据 | 支持 |
| MySQL | 支持 | 支持 | 只支持元数据 | 本期不纳入 |
| PostgreSQL | 支持 | 支持 | 只支持元数据 | 本期不纳入 |
| HiveServer2 | 支持 | 支持 | 只支持元数据 | 本期不纳入 |
| Gravitino | 不提供业务 SQL | 不提供业务 SQL | 元数据来源 | 不适用 |

Scala/Java 使用 `estimateQueryAsync`/`estimateQuery`，Python 使用 `estimate_query` 获取结构化
计划级扫描与裁剪估算。该结果不等同于实际过滤行数、实际读取字节或原 SQL 的准确耗时；实际
执行后的 RowsRead、BytesRead、Profile 和 query log 属于独立的运行时观测能力。

Hive 支持查询、分页、`EXPLAIN`、表检查和兼容 HiveQL 的更新入口；通用类型化建表与批量写入
会明确拒绝 Hive。五类引擎均支持通过现有更新入口执行同一引擎内的
`INSERT INTO target SELECT ... FROM source`，但不提供跨引擎数据搬运。ClickHouse 不声明事务
语义。具体运行时版本和未声明能力见[兼容矩阵](docs/compatibility-matrix.md)。

## 技术基线

- Scala 2.13.12，Java 源码和字节码目标 11，Maven 构建；
- Python 3.12 及以上，UV 管理环境和依赖；
- Go 1.21 及以上；
- JVM 使用 HikariCP，Python 按协议使用各自的连接池实现；
- 真实集成测试版本统一读取仓库根目录的 `it-versions.json`。

依赖版本以 `pom.xml`、`python/pyproject.toml` 和 `go/go.mod` 为准。

## 仓库结构

```text
src/main/scala/com/portofino/unifiedquery/
├── connector/   引擎、连接池和客户端
├── config/      连接与 YAML 配置
├── metadata/    Gravitino、JDBC、HiveServer2 provider 与 resolver
├── operations/  查询、表操作和批量写入
├── service/     领域服务
└── utils/       EngineUtils、EngineUtilsJava 和安全工具

python/          Python SDK、单元测试和集成测试
go/              Go 元数据 SDK 及独立 provider 集成测试
hive/            HiveServer2 集成测试辅助资源
docs/            API、业务和专题文档
```

## Scala 快速开始

当前仓库构建坐标为 `2.1.0`。

```xml
<dependency>
  <groupId>com.portofino.unifiedquery</groupId>
  <artifactId>unified-query</artifactId>
  <version>2.1.0</version>
</dependency>
```

```scala
import com.portofino.unifiedquery.config.MySQLConfig
import com.portofino.unifiedquery.connector.MySQLEngine
import com.portofino.unifiedquery.utils.EngineUtils

import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

EngineUtils.register(
  MySQLEngine,
  MySQLConfig(
    host = "mysql.example.internal",
    port = "3306",
    username = "app_reader",
    password = sys.env("MYSQL_PASSWORD"),
    database = "application"
  )
)

val rows = Await.result(
  EngineUtils.queryAsync(
    MySQLEngine,
    "SELECT id, name FROM users WHERE status = ?",
    Seq("active")
  ),
  30.seconds
)

EngineUtils.closeAllPools()
```

所有引擎必须先通过 `EngineUtils.register` 注册对应配置。`queryIterator` 会一直持有连接，必须
耗尽或显式关闭。完整方法和配置见 [Scala API](docs/api/scala-api.md)。

## Java 快速开始

Java 调用优先使用同步包装 `EngineUtilsJava`：

```java
import com.portofino.unifiedquery.config.DorisConfig;
import com.portofino.unifiedquery.connector.DorisEngine$;
import com.portofino.unifiedquery.utils.EngineUtilsJava;

DorisConfig config = new DorisConfig(
    "doris.example.internal", "9030", "app_reader",
    System.getenv("DORIS_PASSWORD"), "application");

EngineUtilsJava.register(DorisEngine$.MODULE$, config);
String json = EngineUtilsJava.query(
    DorisEngine$.MODULE$,
    "SELECT id, name FROM users LIMIT 10");
```

包装层公开 `register`、`query`、`insert` 和 `execute`。需要流式、分页或元数据 resolver 时，
按 [Java API](docs/api/java-api.md) 中的 Scala 互操作说明调用对应接口。

## Python 快速开始

```bash
cd python
uv sync --extra dev --extra postgres --extra hive
```

```python
import os

from unified_query_api.connectors.mysql import MysqlConnector
from unified_query_api.core.config import MySQLConfig
from unified_query_api.core.connection_pools import ConnectionPools

config = MySQLConfig(
    host="mysql.example.internal",
    username="app_reader",
    password=os.environ["MYSQL_PASSWORD"],
    database="application",
)

with ConnectionPools() as pools:
    connector = MysqlConnector(config, pool_manager=pools)
    rows, columns, duration_ms = connector.execute_query(
        "SELECT id, name FROM users WHERE status = %s",
        params=("active",),
    )
```

PostgreSQL 需要 `postgres` extra，HiveServer2 需要 `hive` extra。完整配置、quick API 和资源
语义见 [Python README](python/README.md) 与 [Python API](docs/api/python-api.md)。

## Kyuubi Spark 提交与 SQL Session

### Batch REST

Scala 和 Python 提供通用 Kyuubi Batch REST 客户端，Java 提供 Scala 能力的同步薄包装。调用方传入
Spark 应用的 `resource`、`className`、`conf` 和 `args`；Unified Query 不依赖 Spark 或 Pista，不执行
Spark 应用，也不管理 Kyuubi/Spark 集群。详见 [Kyuubi 提交指南](docs/guides/kyuubi-submission.md)。

### 原生 SparkSQL Session

除 Batch 应用提交外，Scala、Java 和 Python 还提供原生 Kyuubi SparkSQL Session API：在复用的
session 中逐条提交 SQL，等待窗口默认 300 秒且可按次覆盖，超时返回可继续查询的 operation
handle。具体用法、状态模型和 Kyuubi 服务端超时语义见
[Kyuubi 提交指南](docs/guides/kyuubi-submission.md)。

## Go 快速开始

Go SDK 只提供元数据查询，源码模块路径为 `github.com/jiangxt2/unified-query/go/v2`。

```go
client := unifiedquery.NewGravitinoClient(unifiedquery.GravitinoConfig{
	URI:         "https://gravitino.example.internal",
	HTTPTimeout: 30 * time.Second,
	Username:    os.Getenv("GRAVITINO_USERNAME"),
	Password:    os.Getenv("GRAVITINO_PASSWORD"),
})

catalogs, err := client.ListCatalogs(context.Background(), "production")
```

Go 模块发布后可通过上述模块路径安装。详见 [Go README](go/README.md) 与 [Go API](docs/api/go-api.md)。

## 元数据解析与安全回退

Scala/Java、Python 和 Go 使用同一套结构化配置创建 `MetadataResolver`。Factory 在 SDK 内选择
驱动、构造连接并管理连接池；调用方不再拼接 DSN、注入数据库连接或管理 resolver 自有资源。
所有 resolver 均显式支持：

- `GRAVITINO_ONLY`；
- `DIRECT_ONLY`；
- `GRAVITINO_THEN_DIRECT`。

`DIRECT_ONLY` 必须提供 direct 配置，`GRAVITINO_ONLY` 必须提供 Gravitino Connection 与 metalake，
`GRAVITINO_THEN_DIRECT` 必须同时提供两者；缺少配置直接返回 `INVALID_CONFIG`，不会静默改成直连。
一个带直连配置的 resolver 对应一个逻辑 Catalog；未指定 Catalog 时使用 canonical engine 名。

统一下钻入口为 `ListCatalogs` → `ListSchemas(catalog, includeSystemSchemas)` →
`ListTables(catalog, schema)` → table/column。系统库参数默认 `true`，即保留当前身份和来源实际可见
的系统库；传 `false` 时按目标引擎规则过滤。MySQL 和 Doris 默认枚举当前身份可见的全部 database，
配置 database 只用于建立初始连接，不再限制元数据范围。Hive direct 只连接 HiveServer2。

具体回退类别和 fail-closed 边界以[兼容矩阵](docs/compatibility-matrix.md#错误与回退)为唯一说明。
认证信息只来自显式的结构化配置，不会从 Gravitino catalog properties 推断直连凭据或目标。

`MetadataResult` 会记录实际 `source`、是否发生 `fallback` 和安全的 `fallbackReason`。resolver
不提供缓存、stale 数据、熔断或业务数据代理。具体装配示例分别放在各语言 API 文档中。

库级权限是三端 `MetadataProvider` 和 resolver 的正式公共方法，不包含额外路由维度。Gravitino
能列出数据库但不能判定原生权限时，权限字段为未知（JSON `null`）；
直连使用 `CHECK GRANT` 返回可确定的整库读写、更新、删除、建表及 Distributed 表能力；
ClickHouse 23.3 不支持该语法，库级权限字段保持未知。对于不支持 `SHOW FULL COLUMNS` 的 23.3，
直连使用 `system.columns` 获取列及键标记，访问失败时返回具体错误。
Distributed 能力还要求可见 cluster、`TABLE ENGINE ON Distributed` 和全局 `REMOTE ON *.*`；
任一前提无法安全判断时保持未知。
Gravitino `LoadTable` 会把 `partitioning` 引用的源列填入现有 `partitionKeys` 并标记
`isPartitionKey`；字段类型仍是源列类型，不合成 transform 物理列。Gravitino 的
`list/map/struct/union/unparsed/external` 类型对象会递归转换为三端一致的非空字符串，非法类型
以带具体字段原因的 `MAPPING` 返回。三端共同限制成功 HTTP 响应为 10 MiB、类型嵌套为 64 层；HTTP
200 中的非零 Gravitino `code` 会保留经脱敏的服务端 `type`、`message` 和 code。`ListPartitions` 仅由
Gravitino 支持，直连继续返回 `UNAVAILABLE`，且 `GRAVITINO_THEN_DIRECT` 不为该操作回退直连。

要让直连账号得到确定的 Distributed=true，ClickHouse 25.3 测试环境还需授予：

```sql
GRANT SELECT(cluster) ON system.clusters TO metadata_user;
GRANT TABLE ENGINE ON Distributed TO metadata_user;
GRANT REMOTE ON *.* TO metadata_user;
```

代码仍只执行 `SHOW CLUSTERS`，不会直接查询 `system.clusters`；第一条授权是 ClickHouse 对该
SHOW 语句执行的服务端权限检查。

## 构建与验证

文档中的命令是项目入口，不代表当前工作区已经执行过对应验证。

```bash
# JVM 编译、单元测试与集成测试
mvn clean compile
mvn test
mvn test -Pintegration

# Hive 可选驱动与真实 Hive IT
mvn -Phive clean compile
mvn -Phive,hive-integration test

# Python 静态检查和单元测试
cd python
uv run --extra dev ruff check .
uv run --extra dev pytest -q tests/unit

# Go 单元测试
cd ../go
go test ./...
```

需要容器或数据库的测试必须按测试计划只运行一次完整套件，并保留日志。Python 和 Go 的真实
基础设施命令见 [Python 测试指南](docs/python-tests-guide.md)和 [Go README](go/README.md)。

## 持续集成

GitHub Actions 在 pull request、`main`/`master` 推送及手动触发时分别运行语言检查、数据库集成测试和 ClickHouse 多版本元数据兼容测试：

- JVM 使用 JDK 11 运行单元及真实数据库测试，JDK 17 执行兼容编译；Python 3.12 和 3.13 运行单测，Go 1.21 运行单测，Go 1.27 执行兼容编译。版本矩阵以实际 CI 结果为准。
- 数据库集成按 JVM、HiveServer2、Python、Go Gravitino 和 Go SQL/HiveServer2 拆分。ClickHouse 兼容测试的三个版本从 `it-versions.json` 读取，单独运行三端 metadata/权限测试。
- 数据库容器测试产生的诊断日志在失败时保留为 workflow artifact。外部服务测试不使用 pull request 的代码和凭据。

Lakehouse 和 Kyuubi 的真实测试在 `main`/`master` 推送和手动触发时运行。必须在 GitHub Actions secrets 配置以下值；缺失必需值时对应 job 失败，不把未执行测试显示为通过：

- Lakehouse：`GRAVITINO_URI`、`GRAVITINO_METALAKE`、`GRAVITINO_LAKEHOUSE_GENERIC_CATALOG`、`GRAVITINO_LAKEHOUSE_GENERIC_SCHEMA`、`GRAVITINO_LAKEHOUSE_GENERIC_TABLE`、`GRAVITINO_LAKEHOUSE_ICEBERG_CATALOG`、`GRAVITINO_LAKEHOUSE_ICEBERG_SCHEMA`、`GRAVITINO_LAKEHOUSE_ICEBERG_TABLE`；认证需要时另配 `GRAVITINO_USERNAME` 和 `GRAVITINO_PASSWORD`。
- Kyuubi：`UQ_KYUUBI_URI`；认证需要时另配 `UQ_KYUUBI_USERNAME` 和 `UQ_KYUUBI_PASSWORD`。Batch REST 和 SQL Session 分别运行 JVM/Python 测试；服务需提供测试使用的 Spark 3.5.8 示例 JAR，具体资源要求见 [Kyuubi 指南](docs/guides/kyuubi-submission.md)。

外部服务必须从 runner 可达，并专用于测试。Kyuubi 测试会提交和取消任务，创建、删除测试表；不要将生产服务或生产凭据接入 CI。旧 quick-query 和 `tests/gravitino` 入口依赖调用方预置的数据，不属于上述自动化测试。

## 文档

- [Scala API](docs/api/scala-api.md)
- [Java API](docs/api/java-api.md)
- [Python API](docs/api/python-api.md)
- [Go API](docs/api/go-api.md)
- [Scala 业务方指南](docs/scala-业务方使用文档.md)
- [Python 业务方指南](docs/python-业务方使用文档.md)
- [连接池指南](docs/guides/connection-pool.md)
- [RoaringBitmap 指南](docs/guides/roaringbitmap.md)
- [兼容矩阵](docs/compatibility-matrix.md)
- [Python 测试指南](docs/python-tests-guide.md)

## 许可证

本项目使用 [Apache License 2.0](LICENSE)。

## 安全要求

- SQL 值使用参数绑定，标识符通过现有校验工具；
- 密码、Token、Access Key 和证书密码从环境变量或受保护配置注入；
- 不在日志、异常、示例或 catalog properties 中暴露凭据和完整连接串；
- 生产密码认证必须使用匹配的 TLS 配置，不在认证失败后自动降级。
