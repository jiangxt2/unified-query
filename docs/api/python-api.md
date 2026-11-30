# Unified Query Python API

## 安装与导入

Python 要求 3.12 及以上：

```bash
cd python
uv sync --extra dev --extra postgres --extra hive
```

配置类位于 `unified_query_api.core.config`，connector 位于
`unified_query_api.connectors`。资源预估模型 `QueryResourceEstimate`、`ScanEstimate` 和
`PruningEstimate` 也从包根直接导出。

```python
from unified_query_api.connectors.postgresql import PostgresConnector
from unified_query_api.core.config import PostgreSQLConfig
from unified_query_api.core.connection_pools import ConnectionPools
```

## 配置类

| 配置 | 环境变量前缀 | 关键字段 |
| --- | --- | --- |
| `ClickHouseConfig` | `CLICKHOUSE_` | host、port、database、protocol |
| `DorisConfig` | `DORIS_` | host、port、database |
| `MySQLConfig` | `MYSQL_` | database、ssl_mode、超时、TLS 文件 |
| `PostgreSQLConfig` | `POSTGRESQL_` | database、schema、ssl_mode、超时 |
| `HiveConfig` | `HIVE_` | database、auth、transport、TLS、fetch size |
| `GravitinoConfig` | `GRAVITINO_` | host、port、metalake、可选 Basic Auth、`http_timeout_seconds` |

所有配置类可直接构造或使用 `from_env_file(path)`。凭据不应写入示例、日志或版本库。

## Kyuubi Spark 批作业提交

`unified_query_api.submission` 提供通用 Kyuubi Batch REST 客户端。调用方传入 Spark 应用的
`resource`、`class_name`、`conf` 和 `args`；客户端不依赖 Spark、Pista 或特定应用运行时。

```python
import os

from unified_query_api import KyuubiBatchClient, KyuubiBatchRequest

client = KyuubiBatchClient(
    "https://kyuubi.example.internal",
    username=os.environ.get("KYUUBI_USERNAME", ""),
    password=os.environ.get("KYUUBI_PASSWORD", ""),
)
batch = client.submit(KyuubiBatchRequest(
    resource="hdfs:///jobs/example.jar",
    class_name="example.Main",
    conf={"spark.master": "yarn"},
    args=["--input", "hdfs:///data/input"],
))
```

客户端提供 `submit`、`get_batch`、`get_local_log` 和 `cancel`。它不自动重试提交、回退
`spark-submit` 或轮询 Batch；状态未知时由调用方负责确认，避免重复作业。完整请求字段和错误
边界见[Kyuubi 提交指南](../guides/kyuubi-submission.md)。

## Kyuubi Spark SQL Session

unified_query_api 提供同步 Kyuubi SQL Session 客户端。调用方复用 session，一次只提交一条
SparkSQL；客户端等待窗口默认 300 秒，可按次覆盖。窗口到期后返回 operation handle，SQL 继续
由 Kyuubi 执行，调用方可以稍后查询状态和结果。SDK 不设置 Kyuubi 服务端 queryTimeout，也不
自动取消或重提 SQL。完整语义和 Scala/Java 示例见
[Kyuubi 提交指南](../guides/kyuubi-submission.md)。

ClickHouse 协议：

- `http` / `clickhouse`：HTTP，通常为 8123；
- `native` / `tcp`：native TCP，通常为 9000；
- `mysql`：MySQL wire，通常为 9004。

Hive 的 `auth_mechanism` 只接受 `PLAIN`、`NOSASL`；`transport_mode` 接受 `binary`、`http`。
`PLAIN` 由服务端决定使用 LDAP/CUSTOM/PAM/NONE 校验，不使用 `LDAP` 客户端枚举。`ca_cert`
要求 `use_ssl=true`。

## Connector

```python
import os

from unified_query_api.connectors.postgresql import PostgresConnector
from unified_query_api.core.config import PostgreSQLConfig

config = PostgreSQLConfig(
    host="postgresql.example.internal",
    username="app_reader",
    password=os.environ["POSTGRESQL_PASSWORD"],
    database="application",
    schema_name="public",
)

with ConnectionPools() as pools:
    connector = PostgresConnector(config, pool_manager=pools)
    rows, columns, duration_ms = connector.execute_query(
        "SELECT id, name FROM users WHERE status = %s",
        params=("active",),
    )
```

| 引擎 | Connector |
| --- | --- |
| ClickHouse | `ClickHouseConnector` |
| Doris | `DorisConnector` |
| MySQL | `MysqlConnector` |
| PostgreSQL | `PostgresConnector` |
| HiveServer2 | `HiveConnector` |

`BaseConnector.__exit__` 当前不关闭连接池或流式迭代器。普通查询和更新方法会在每次调用内部借还
连接；应用级 pool 生命周期由 `ConnectionPools` 或 `close_global_pools()` 管理，流式迭代器仍须
耗尽或显式关闭。

## 查询和更新方法

```python
execute_query(sql, database=None, *, params=None)
query_first(sql, database=None, *, params=None)
query_page(sql, offset, limit, database=None, *, params=None)
query_iterator(sql, database=None, *, params=None, fetch_size=1000)
query_consume(sql, database=None, *, params=None, consume_row=callback)
explain_query(sql, database=None, *, params=None)
estimate_query(sql, database=None, *, params=None)
execute_update(sql, database=None, *, params=None)
```

返回值：

| 方法 | 返回值 |
| --- | --- |
| `execute_query` / `query_page` | `(list[dict], list[str], duration_ms)` |
| `query_first` | `dict | None` |
| `query_iterator` | 可关闭的行迭代器 |
| `query_consume` | `None` |
| `explain_query` | `str` |
| `estimate_query` | `QueryResourceEstimate` |
| `execute_update` | `(affected_rows, duration_ms)` |

`query_iterator` 持有连接以及当前协议的 cursor 或 stream，直到迭代器耗尽或关闭。Python
PostgreSQL 路径使用普通 DB-API cursor，不创建 server-side cursor。Hive 分页使用有界前缀加
客户端切片，避免 Hive 3.1.x 原生 offset 问题。

### SQL 资源与裁剪预估

```python
estimate = connector.estimate_query(
    "SELECT count() FROM analytics.events WHERE uid = %s",
    params=(42,),
)
```

Python frozen dataclass 使用 snake_case 字段：`scan_id`、`estimated_read_rows` 和
`plan_cardinality`。limitation code 与 Scala/Java 一致。该入口只支持 ClickHouse 和 Doris；
MySQL、PostgreSQL 和 HiveServer2 会抛 `NotImplementedError`。

Python ClickHouse native 和 MySQL wire 的参数化预估均经过真实 IT；HTTP 路径复用
clickhouse-connect 的现有参数绑定。

ClickHouse 表达式位置的 IN/EXISTS/scalar 子查询只返回安全 Scan 拓扑和
`RESOURCE_EXPLAIN_SKIPPED_EXECUTABLE_SUBQUERY`，不会继续执行 indexes/ESTIMATE。

## 参数绑定

MySQL、PostgreSQL、Hive 和 ClickHouse MySQL wire 使用驱动对应的 DB-API 参数绑定；示例中的
位置参数写作 `%s`。Quick API 使用 dict 命名参数和 `%(name)s`。

ClickHouse native 另有以下明确契约：

- dict 参数使用 `%(name)s`，list/tuple 参数使用 `%s`；
- 带参数 SQL 中的字面百分号写作 `%%`；未转义的 `%`（包括 LIKE 通配符和取模表达式）会抛出
  `ValueError`，避免 clickhouse-driver 对整条 SQL 做 Python `%` 格式化时破坏语句；
- 无占位符的 INSERT/REPLACE 可把 list、tuple 或 generator 作为批量行数据；带 `%s` 的 INSERT
  标量 tuple 按单行参数绑定。

## 表方法

```python
table_exists(database, table_name) -> bool
describe_table(database, table_name) -> list[dict]
create_table(database, table_name, columns, order_by="id") -> None
```

`columns` 格式：

```python
columns = [
    {"name": "id", "type": "BIGINT", "comment": "identifier"},
    {"name": "name", "type": "VARCHAR(128)", "comment": "display name"},
]
```

Hive 只支持 `table_exists`、`describe_table` 和经过审查的 `execute_update` HiveQL；
`create_table` 的通用类型映射不支持 Hive。

## 批量写入

```python
insert_batch(
    database,
    table_name,
    columns,
    data,
    batch_size=10000,
    parallelism=1,
) -> tuple[int, float]

insert_ids_batch(
    database,
    table_name,
    ids,
    batch_size=1000,
    parallelism=1,
) -> tuple[int, float]

insert_roaring_bitmap(
    database,
    table_name,
    bitmap,
    batch_size=10000,
    parallelism=1,
) -> tuple[int, float]
```

返回 `(inserted_rows, duration_ms)`。目标表必须已经存在；这与 Scala
`insertIdsAsync`/`insertRoaringBitmapAsync` 自动创建或复用表的行为不同。Hive 明确拒绝批量
插入。ClickHouse 不提供事务回滚保证。

## Quick API

```python
from unified_query_api import close_global_pools, quick_command, quick_query

rows = quick_query(
    connection_string,
    "SELECT id FROM users WHERE status = %(status)s",
    params={"status": "active"},
)

quick_command(connection_string, "TRUNCATE TABLE staging_users")
close_global_pools()
```

`quick_query` 返回 `list[tuple]`，不包含列名；需要 `dict` 行时使用 connector。连接字符串 scheme
支持 `clickhouse`、`doris`、`mysql`、`postgresql`/`postgres`、`hive`。连接字符串可能携带
凭据，不应写入日志。`quick_query` 和 `quick_command` 当前保留的 `timeout` 关键字参数尚未传递
到底层执行逻辑，不能将其作为查询或命令超时控制。连接字符串中的 `?timeout=<秒>` 是另一个
参数：它只为 MySQL、PostgreSQL 和 Hive 设置连接超时，对 ClickHouse、Doris 不生效；Hive 的
查询超时使用连接字符串中的 `query_timeout`。

## 连接池和事件

```python
from unified_query_api.core.connection_pools import (
    close_global_pools,
    get_global_pools,
)

pools = get_global_pools()
pools.add_listener(listener)
pools.start_leak_detection(interval=10, threshold=300)

stats = pools.get_all_pool_stats()

pools.stop_leak_detection()
close_global_pools()
```

connector 也提供 `add_listener` / `remove_listener`。`QueryEventListener.on_query_event` 会收到
before/after 事件；监听器异常被记录但不传播。泄漏检测只报告超过 threshold 的借用连接，不会
强制回收业务连接。

## 权限目录兼容入口

`CatalogPrivilegeClient` 和 `PrivilegeCatalogService` 是现有兼容入口：前者通过权限服务读取
当前身份可见表，后者结合 `ClickHouseMetadataClient` 返回数据库、表和列的 JSON，并缓存当前
身份的权限结果。它与 `MetadataResolver` 相互独立，只过滤业务可见范围，不替代数据库或元数据
服务的底层授权。

```python
from unified_query_api.connectors import CatalogPrivilegeClient, ClickHouseMetadataClient
from unified_query_api.core.config import CatalogPrivilegeConfig
from unified_query_api.service import PrivilegeCatalogService

privilege_client = CatalogPrivilegeClient(CatalogPrivilegeConfig())
metadata_client = ClickHouseMetadataClient(clickhouse_config)
service = PrivilegeCatalogService(privilege_client, metadata_client)

schemas_json = service.privilege_fetch_schemas()
tables_json = service.privilege_fetch_tables("application")
columns_json = service.privilege_fetch_columns("application", "users")
service.clear_cache()
```

配置变量是 `CATALOG_PRIVILEGE_URL` 和可选的 `CATALOG_PRIVILEGE_ACCESS_TOKEN`。缓存有效期由
构造参数 `cache_ttl_ms` 控制。调用方不得记录 URL、Token 或完整返回 JSON；兼容入口可能把
服务端 message 放入返回的 `error` 字段，向外暴露前应再次脱敏。

权限请求和响应不再带额外路由字段，缓存也只有当前身份这一份。

## 兼容元数据客户端

现有 JSON 客户端继续保留，和 `MetadataResolver` 相互独立：

| 客户端 | 定向入口 | 全量入口 |
| --- | --- | --- |
| `GravitinoClient` | `fetch_catalogs`、`fetch_schemas`、`fetch_tables`、`fetch_columns` | `fetch_all_metadata`、`fetch_all_metadata_strict`、`fetch_all_metadata_lenient` |
| `ClickHouseMetadataClient` | `fetch_schemas`、`fetch_tables`、`fetch_columns`、`fetch_column_details` | `fetch_all_metadata` |

`fetch_all_metadata` 保持兼容的 lenient 行为；`fetch_all_metadata_strict` 在首个请求或映射错误时失败，
`fetch_all_metadata_lenient` 返回部分结果和 error 字段。三者都是无界全量入口，没有数量上限或分页参数。Gravitino
路径按 catalog、schema、table 逐层发起请求，ClickHouse 路径按 database、table 逐层查询并在
内存中组装完整 JSON；对象较多时可能产生大量串行调用、长耗时和较大结果。新调用优先使用定向
入口或 resolver 的定向方法。

## 元数据配置

Resolver 配置可以从 mapping 或 `UQ_METADATA_CONFIG` JSON 解析：

```python
from unified_query_api.metadata import ResolverConfig
from unified_query_api.metadata_factory import new_resolver

resolver_config = ResolverConfig.from_env()
resolver = new_resolver(resolver_config)
```

`UQ_METADATA_CONFIG` 的最小结构：

```json
{
  "metadata": {
    "mode": "GRAVITINO_THEN_DIRECT",
    "direct": {
      "catalog": "sales",
      "engine": "mysql",
      "host": "mysql.example.internal",
      "port": 3306,
      "username": "reader",
      "password": "${MYSQL_PASSWORD}",
      "database": "sales"
    },
    "gravitino": {
      "connection": {
        "host": "gravitino.example.internal",
        "port": 8090,
        "username": "metadata-user",
        "password": "${GRAVITINO_PASSWORD}",
        "httpTimeoutSeconds": 10
      },
      "metalake": "production"
    }
  }
}
```

`gravitino.connection` 也可以使用 `uri` 替代 `host`/`port`，例如
`"uri": "https://gravitino.example.internal/prefix"`。两种形式同时提供时 URI 优先；URI userinfo、
query 和 fragment 会被拒绝。现有 `GravitinoConnection.from_uri(...)` 入口保持 URI 调用兼容。

示例中的 `${...}` 不会自动展开。密码必须通过受保护的配置系统注入；配置对象 `repr` 会隐藏密码。
`httpTimeoutSeconds` 默认 10 秒，控制单个 Gravitino HTTP 请求。
`DIRECT_ONLY` 必须有 direct，`GRAVITINO_ONLY` 必须有 Gravitino Connection 与 metalake，
`GRAVITINO_THEN_DIRECT` 必须同时有两者。缺项在创建资源前以 `INVALID_CONFIG` 失败，不静默降级。
Factory 内部创建 connector 和连接池，resolver 关闭时释放这些资源。
metadata/direct/gravitino 及其 connection section 的未知字段会以 `INVALID_CONFIG` 失败；resolver-only
mapping 的外层也拒绝无关 root section。完整应用 mapping 请使用 `ResolverConfig.from_application_mapping`；logical
Catalog 允许 ASCII 字母、数字、`_`、`-`、`.`、`$`，不允许空白或控制字符。

Hive direct 可在 `direct` 中显式配置 `authMechanism`、`transportMode`、`httpPath`、
`connectTimeoutSeconds` 和 `operationTimeoutSeconds`；`queryTimeoutSeconds`、`connectTimeout`/
`operationTimeout` 作为旧字段继续兼容。只接受 `PLAIN/NOSASL` 与 `binary/http`，认证失败不会自动降级；CA 文件、
证书校验和 truststore 不属于元数据 Resolver 公共配置。

MySQL 和 Doris 默认枚举当前身份可见的全部 database；配置 database 只作为初始连接 database。
PostgreSQL 枚举配置 physical database 内当前身份可见的 schema。
`mysql-instance`、`doris-instance` 和 `postgresql-database` 只保留为兼容 engine 别名。

Doris 对象元数据不读取 `information_schema`，并根据
`SHOW GRANTS` 中 global、`internal` catalog 和 database 级 `SELECT_PRIV`/`LOAD_PRIV`
返回整库读写能力，忽略 table/column grant；`can_create_table` 和
`can_create_distributed_table` 始终为 `None`，`to_dict()` 保留对应 JSON `null`。
PostgreSQL provider 限定在配置的 database 内。

## 元数据方法与回退

```python
resolver.list_catalogs()
resolver.list_schemas(catalog)
resolver.list_schemas(catalog, include_system_schemas=False)
resolver.list_database_privileges(catalog)
resolver.list_tables(catalog, schema)
resolver.load_table(catalog, schema, table)
resolver.list_columns(catalog, schema, table)
resolver.get_catalog_properties(catalog)
resolver.list_partitions(catalog, schema, table, max_partitions)
resolver.close()
```

`list_schemas` 省略参数或显式传 `True` 时包含来源实际可见的系统库；传 `False` 时按目标引擎
过滤。对于 `lakehouse-generic` 和 `lakehouse-iceberg`，不套用数据库系统库规则，直接返回
Gravitino 当前身份可见 namespace。该参数在独立 Provider、Gravitino 成功路径和 direct fallback
路径上语义一致。由于这两个 Catalog 没有本项目对应的 direct provider，调用方应使用
`GRAVITINO_ONLY`；`GRAVITINO_THEN_DIRECT` 仅用于已有 direct-backed Gravitino provider。

`list_database_privileges` 返回 `DatabasePrivilegeMetadata`。六个 `can_*` 字段使用
`bool | None`：ClickHouse 直连按整库权限填充；Doris 填充四个读写字段但保持两个
创建字段为 `None`；Gravitino 无法判定原生数据库权限时保留 `None`，序列化为 JSON 时输出
`null`。ClickHouse Distributed 能力还要求可见 cluster、
`TABLE ENGINE ON Distributed` 和全局 `REMOTE ON *.*`。该方法属于正式 Provider 契约。

每个查询返回 `MetadataResult`：

- `data`：元数据；
- `source`：`GRAVITINO` 或 `JDBC`；HiveServer2 direct 返回 `JDBC`；
- `fallback`：是否发生回退；
- `fallback_reason`：经过清理的主路径错误摘要。

回退类别及主动取消、证书校验等 fail-closed 边界以[兼容矩阵](../compatibility-matrix.md#错误与回退)
为唯一说明。Gravitino 与 JDBC catalog properties 会过滤凭据键和带内嵌凭据的 URL。

Gravitino `load_table` 将 `partitioning` 引用的源列填入现有 `partition_keys`，并设置
`is_partition_key=True`；`day(event_time)` 返回源列 `event_time` 及其原始类型，不生成派生列。
列类型支持 Gravitino 普通字符串以及嵌套的 `list`、`map`、`struct`、`union`、`unparsed` 和
`external` 对象，并递归返回稳定的 Unified Query 字符串表示；不再把 Python `dict` 作为 `data_type` 穿透。
非法类型返回带 column index 和具体字段原因的 `MAPPING`，但不包含完整响应。成功响应上限为 10 MiB，
类型嵌套上限为 64 层；HTTP 200 中的非零 Gravitino `code` 保留经脱敏的服务端 `type`、`message` 和 code。
`list_partitions` 仅由 Gravitino 支持，`max_partitions` 必须大于零；identity 返回可表达字段值，
range/list 只返回名称和 properties。直连返回 `UNAVAILABLE`，且该方法不向 direct fallback。
Gravitino 与直连 provider 的对象集合差异见[兼容矩阵](../compatibility-matrix.md#元数据对象集合)。

Gravitino `load_table` 会将 table-level `properties` 映射到已有 `TableMetadata.properties`，并
从安全属性中填充 `storage_format`/`location`。Generic Lakehouse 本次只支持 `format=lance` 的
表；Catalog 名称不用于推断格式。凭据、access key、secret、token 和带凭据 URI 等敏感属性会
被过滤。Lance 不伪造 partition keys 或 partition instances，Iceberg 只投影当前模型能表达的
partition source columns。

`GRAVITINO_ONLY` 的 `list_catalogs` 返回 metalake 中全部可见 Catalog；
`GRAVITINO_THEN_DIRECT` 只返回与当前 direct 配置绑定的一个逻辑 Catalog。Gravitino 成功但该
Catalog 不存在时返回 `NOT_FOUND`，不触发 fallback。

Direct metadata resolver 的 ClickHouse 默认使用 native TCP 9000。Direct Catalog 的公共字段为
`catalog_type=RELATIONAL`、canonical `provider`，以及 `engine`、`database`、`metadataTransport`
三个稳定 properties；Hive 的 `metadataTransport` 为 `hiveserver2`，其他 direct 引擎为 `sql`。
ClickHouse 23.3 不支持 `SHOW FULL COLUMNS` 和 `CHECK GRANT`；直连使用 `system.columns` 获取列和
键标记，并将无法判断的库级权限返回为 `None`。系统表查询失败会返回错误。

## 异常

包根导出：

- `UnifiedQueryError`；
- `QueryExecutionError`；
- `ConnectionPoolExhaustedError`；
- `PoolClosedError`。

元数据层使用 `MetadataProviderError` 和 `ErrorClass`。调用方应按错误类别处理，不依赖完整错误
字符串，也不要把可能包含业务 SQL 的异常原样暴露给外部用户。

## 相关文档

- [Python README](../../python/README.md)
- [Python 业务方指南](../python-业务方使用文档.md)
- [Python 测试指南](../python-tests-guide.md)
- [兼容矩阵](../compatibility-matrix.md)
