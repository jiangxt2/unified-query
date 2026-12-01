# Unified Query Python SDK

Python SDK 为 Doris、ClickHouse、MySQL、PostgreSQL 和 HiveServer2 提供统一查询接口，并提供
Gravitino、JDBC 和 HiveServer2 的只读元数据解析能力。

## 安装

安装已发布的 PyPI 版本：`pip install unified-query-api`。

Python 要求 3.12 及以上，使用 UV 管理依赖：

```bash
cd python

# 基础依赖：Doris、ClickHouse、MySQL
uv sync

# 按需增加 PostgreSQL、Hive 和开发工具
uv sync --extra postgres --extra hive --extra dev
```

PostgreSQL 使用 `postgres` extra（包含 `psycopg`），HiveServer2 使用 `hive` extra（包含
`impyla`）。准确依赖和版本范围以 `pyproject.toml`、`uv.lock` 为准。

## 配置

配置类使用 Pydantic Settings，可从环境变量、`.env` 或代码参数加载。不要把真实凭据提交到
仓库。

```dotenv
CLICKHOUSE_HOST=clickhouse.example.internal
CLICKHOUSE_PORT=8123
CLICKHOUSE_USERNAME=app_reader
CLICKHOUSE_PASSWORD=
CLICKHOUSE_DATABASE=default
CLICKHOUSE_PROTOCOL=http

DORIS_HOST=doris.example.internal
DORIS_PORT=9030
DORIS_USERNAME=app_reader
DORIS_PASSWORD=
DORIS_DATABASE=application

MYSQL_HOST=mysql.example.internal
MYSQL_PORT=3306
MYSQL_USERNAME=app_reader
MYSQL_PASSWORD=
MYSQL_DATABASE=application
MYSQL_SSL_MODE=PREFERRED

POSTGRESQL_HOST=postgresql.example.internal
POSTGRESQL_PORT=5432
POSTGRESQL_USERNAME=app_reader
POSTGRESQL_PASSWORD=
POSTGRESQL_DATABASE=application
POSTGRESQL_SCHEMA=public
POSTGRESQL_SSL_MODE=disable

HIVE_HOST=hiveserver2.example.internal
HIVE_PORT=10000
HIVE_USERNAME=hive_reader
HIVE_PASSWORD=
HIVE_DATABASE=default
HIVE_AUTH_MECHANISM=PLAIN
HIVE_TRANSPORT_MODE=binary
HIVE_USE_SSL=true
HIVE_CA_CERT=/path/to/ca.pem
```

Hive 客户端只接受 `PLAIN` 或 `NOSASL`。`PLAIN` 表示提交用户名密码，HiveServer2 决定是否
交给 LDAP、CUSTOM、PAM 或 NONE 校验；客户端不使用 `LDAP` 枚举，也不会在认证失败后自动
降级到 `NOSASL`。密码认证应启用 TLS 并校验证书。

ClickHouse 支持 `http/clickhouse`、`native/tcp` 和 `mysql` 三种协议；端口通常分别为
8123、9000 和 9004。

## Connector 快速开始

```python
import os

from unified_query_api.connectors.mysql import MysqlConnector
from unified_query_api.core.config import MySQLConfig

config = MySQLConfig(
    host="mysql.example.internal",
    port=3306,
    username="app_reader",
    password=os.environ["MYSQL_PASSWORD"],
    database="application",
)

connector = MysqlConnector(config)
rows, columns, duration_ms = connector.execute_query(
    "SELECT id, name FROM users WHERE status = %s",
    params=("active",),
)
```

各引擎的公开 connector 和配置类：

| 引擎 | Connector | 配置 |
| --- | --- | --- |
| Doris | `DorisConnector` | `DorisConfig` |
| ClickHouse | `ClickHouseConnector` | `ClickHouseConfig` |
| MySQL | `MysqlConnector` | `MySQLConfig` |
| PostgreSQL | `PostgresConnector` | `PostgreSQLConfig` |
| Hive | `HiveConnector` | `HiveConfig` |

## 公共查询接口

| 方法 | 返回值 | 说明 |
| --- | --- | --- |
| `execute_query(sql, database=None, *, params=None)` | `(rows, columns, duration_ms)` | 返回全部结果 |
| `query_first(...)` | `dict | None` | 返回第一行 |
| `query_page(sql, offset, limit, ...)` | `(rows, columns, duration_ms)` | 分页查询 |
| `query_iterator(..., fetch_size=1000)` | 行迭代器 | 持有连接直到耗尽或关闭 |
| `query_consume(..., consume_row=callback)` | `None` | 逐行消费 |
| `explain_query(...)` | `str` | 查询计划 |
| `estimate_query(...)` | `QueryResourceEstimate` | ClickHouse/Doris 计划级资源与裁剪预估 |
| `execute_update(...)` | `(affected, duration_ms)` | DDL/DML 入口 |
| `table_exists(database, table)` | `bool` | 检查表 |
| `describe_table(database, table)` | `list[dict]` | 表结构 |

`create_table`、`insert_batch`、`insert_ids_batch` 和 `insert_roaring_bitmap` 对 Hive 明确拒绝。
Python 的 `insert_roaring_bitmap` 默认 `batch_size=10000`、`parallelism=1`，与 Scala 默认值
不是同一个 API 契约。

普通方法会在调用内部借还连接。`with connector` 当前不关闭 pool 或流式迭代器；流式迭代器必须
耗尽或显式关闭，应用退出时通过 `close_global_pools()` 或自有 `ConnectionPools` 关闭 pools。

## Quick API

`quick_query` 和 `quick_command` 接受连接字符串并复用全局连接池：

```python
import os
from urllib.parse import quote

from unified_query_api import close_global_pools, quick_query

password = quote(os.environ["MYSQL_PASSWORD"], safe="")
url = f"mysql://app_reader:{password}@mysql.example.internal:3306/application"

try:
    rows = quick_query(
        url,
        "SELECT id FROM users WHERE status = %(status)s",
        params={"status": "active"},
    )
finally:
    close_global_pools()
```

支持的 scheme 是 `clickhouse`、`doris`、`mysql`、`postgresql`/`postgres` 和 `hive`。
连接字符串可能包含凭据，不要写入日志或异常消息；长期服务更适合使用配置对象和 connector。

## 查询事件与泄漏检测

connector 与全局 `ConnectionPools` 都可注册 `QueryEventListener`。监听器收到 before/after 事件，
包含 query id、引擎、目标、SQL 哈希/预览、等待时间、耗时、成功状态和行数。监听器异常会被记录，
不会改变查询结果。

```python
from unified_query_api.core.connection_pools import get_global_pools

pools = get_global_pools()
pools.add_listener(listener)
pools.start_leak_detection(interval=10, threshold=300)

try:
    # execute work
    ...
finally:
    pools.stop_leak_detection()
```

阈值单位为秒。泄漏检测用于诊断长时间借用连接，不会强制关闭业务连接。

## 元数据 resolver

推荐使用结构化配置和统一 factory。Factory 负责选择 connector、创建连接池并在 resolver 关闭时
释放资源；使用方不再注入 connector 或连接池：

```python
import os

from unified_query_api.metadata import (
    DirectMetadataConfig,
    FallbackStrategy,
    GravitinoConnection,
    GravitinoMetadataConfig,
    ResolverConfig,
)
from unified_query_api.metadata_factory import new_resolver

config = ResolverConfig(
    mode=FallbackStrategy.GRAVITINO_THEN_DIRECT,
    direct=DirectMetadataConfig(
        catalog="sales",
        engine="mysql",
        host="mysql.example.internal",
        port=3306,
        username=os.environ["MYSQL_USERNAME"],
        password=os.environ["MYSQL_PASSWORD"],
        database="sales",
    ),
    gravitino=GravitinoMetadataConfig(
        connection=GravitinoConnection(
            host="gravitino.example.internal",
            port=8090,
            username=os.environ["GRAVITINO_USERNAME"],
            password=os.environ["GRAVITINO_PASSWORD"],
        ),
        metalake="production",
    ),
)

resolver = new_resolver(config)
try:
    catalogs = resolver.list_catalogs()
    schemas = resolver.list_schemas("sales")  # 默认包括系统库
    business_schemas = resolver.list_schemas("sales", include_system_schemas=False)
    tables = resolver.list_tables("sales", "orders")
finally:
    resolver.close()
```

配置也可以通过 mapping 或 `UQ_METADATA_CONFIG` JSON 加载：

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
        "password": "${GRAVITINO_PASSWORD}"
      },
      "metalake": "production"
    }
  }
}
```

真实密码必须通过受保护的环境或密钥系统注入，示例中的 `${...}` 只是配置形状说明，不会由
`ResolverConfig.from_mapping` 自动展开。`ResolverConfig.from_env()` 默认读取
`UQ_METADATA_CONFIG`。配置对象的 `repr` 隐藏密码。

`DIRECT_ONLY` 必须配置 direct，`GRAVITINO_ONLY` 必须配置 Gravitino Connection 与 metalake，
`GRAVITINO_THEN_DIRECT` 必须同时配置两者；缺项在创建连接前以 `INVALID_CONFIG` 失败。一个带
direct 的 resolver 对应一个逻辑 Catalog，catalog 为空时使用 canonical engine 名。

MySQL 和 Doris 默认枚举当前身份可见的全部 database；配置 database 只作为初始连接 database。
`list_schemas` 省略参数或传 `True` 时包含来源实际可见系统库，传 `False` 时按引擎规则过滤。
Hive direct 只通过 HiveServer2。具体回退类别和 fail-closed 边界见
[兼容矩阵](../docs/compatibility-matrix.md#错误与回退)。

`list_database_privileges` 是 Provider 和 resolver 的正式公共方法。ClickHouse 直连能够确定的字段为
`True`/`False`；Gravitino 不能提供原生 ClickHouse 权限时为 `None`。Distributed 能力还要求可见
cluster、`TABLE ENGINE ON Distributed`
和全局 `REMOTE ON *.*`；无法安全判断时保持 `None`。

Hive direct 复用现有 HiveServer2 连接池并调用结构化
`GetSchemas`、`GetTables`、`GetColumns`。结果来源为 `JDBC`，catalog properties 包含
`engine=hive`、初始 `database` 和 `metadataTransport=hiveserver2`；库级权限六个字段保持
`None`，分区枚举返回 `UNAVAILABLE`。

## 开发与验证

```bash
cd python
uv sync --extra dev --extra postgres --extra hive

uv run --extra dev ruff check .
uv run --extra dev pytest -q tests/unit
```

真实基础设施测试见 [Python 测试指南](../docs/python-tests-guide.md)。文档中的命令是验证入口，
不代表本次文档修改已经运行测试。

## 相关文档

- [Python API](../docs/api/python-api.md)
- [Python 业务方指南](../docs/python-业务方使用文档.md)
- [连接池指南](../docs/guides/connection-pool.md)
- [兼容矩阵](../docs/compatibility-matrix.md)
