# Unified Query Python 业务方使用指南

## 什么时候使用

Python SDK 适合统一访问 Doris、ClickHouse、MySQL、PostgreSQL 和 HiveServer2。普通业务查询
使用 connector；临时、小型调用可使用 quick API；跨 Gravitino/JDBC/HS2 的元数据查询使用
`MetadataResolver`。

## 安装

```bash
cd python

uv sync
uv sync --extra postgres --extra hive
```

Python 要求 3.12 及以上。PostgreSQL 和 Hive 驱动是可选 extras。

## 选择 connector

| 引擎 | Connector | 查询 | 建表/批量写入 |
| --- | --- | --- | --- |
| Doris | `DorisConnector` | 是 | 是 |
| ClickHouse | `ClickHouseConnector` | 是 | 是，无事务回滚保证 |
| MySQL | `MysqlConnector` | 是 | 是 |
| PostgreSQL | `PostgresConnector` | 是 | 是 |
| Hive | `HiveConnector` | 是 | 通用建表和批量写入不支持 |

## 创建连接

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

配置类也可以从 `.env` 读取。普通方法会在调用内部借还连接，但 `with connector` 当前不会关闭
pool 或流式迭代器；应用退出时显式关闭 pool。不要把真实地址、密码、Token 或证书材料提交到
仓库。

## 查询模式

返回全部行：

```python
rows, columns, duration_ms = connector.execute_query(
    "SELECT id, name FROM users WHERE created_at >= %s",
    params=(start_time,),
)
```

只取一行或分页：

```python
row = connector.query_first("SELECT id FROM users ORDER BY id")
rows, columns, duration_ms = connector.query_page(
    "SELECT id, name FROM users ORDER BY id",
    offset=100,
    limit=50,
)
```

大结果集使用迭代器并显式关闭：

```python
iterator = connector.query_iterator(
    "SELECT id, payload FROM events",
    fetch_size=1000,
)
try:
    for row in iterator:
        process(row)
finally:
    iterator.close()
```

也可以使用 `query_consume(..., consume_row=process)`。Python PostgreSQL 路径使用普通 DB-API
cursor，不创建 server-side cursor；迭代器仍会持有连接，不要跨长时间业务流程保存。

## 建表和批量写入

```python
connector.create_table(
    "application",
    "users",
    [
        {"name": "id", "type": "BIGINT", "comment": "identifier"},
        {"name": "name", "type": "VARCHAR(128)", "comment": "display name"},
    ],
    order_by="id",
)
```

```python
inserted, duration_ms = connector.insert_batch(
    "application",
    "users",
    ["id", "name"],
    iter([(1, "Alice"), (2, "Bob")]),
    batch_size=1000,
    parallelism=4,
)
```

目标表必须先存在。ID 和 RoaringBitmap 方法返回 `(inserted, duration_ms)`：

```python
inserted, duration_ms = connector.insert_ids_batch(
    "application",
    "active_user_ids",
    ids,
    batch_size=1000,
    parallelism=4,
)

inserted, duration_ms = connector.insert_roaring_bitmap(
    "application",
    "active_user_ids",
    bitmap,
    batch_size=10000,
    parallelism=4,
)
```

Python RoaringBitmap 默认 `batch_size=10000`；Scala 默认是 `1000`，两端契约不同。Hive 会明确
拒绝所有批量写入。

## Quick API

```python
from unified_query_api import close_global_pools, quick_query

try:
    rows = quick_query(
        connection_string,
        "SELECT id FROM users WHERE status = %(status)s",
        params={"status": "active"},
    )
finally:
    close_global_pools()
```

Quick API 返回 `list[tuple]`，适合无需列名映射的简单场景。连接字符串可能携带凭据，不应写入
日志。长期服务优先使用配置对象和 connector。

## Hive 使用注意

```python
from unified_query_api.connectors.hive import HiveConnector
from unified_query_api.core.config import HiveConfig

hive = HiveConfig(
    host="hiveserver2.example.internal",
    username="hive_reader",
    password=os.environ["HIVE_PASSWORD"],
    auth_mechanism="PLAIN",
    use_ssl=True,
    ca_cert="/path/to/ca.pem",
)

connector = HiveConnector(hive)
rows, columns, duration_ms = connector.execute_query("SELECT * FROM sample LIMIT 10")
```

`PLAIN` 可由 HiveServer2 的 LDAP/CUSTOM/PAM/NONE 校验；`NOSASL` 只连接无 SASL 端点。认证
失败不会自动降级。生产密码认证必须启用 TLS。

## 元数据 resolver

业务 SQL 始终直接访问目标引擎，不经过 Gravitino 或 resolver。元数据统一由 factory 从结构化
direct/Gravitino 配置创建；factory 负责 connector 和连接池生命周期：

```python
from unified_query_api.metadata import ResolverConfig
from unified_query_api.metadata_factory import new_resolver

resolver_config = ResolverConfig.from_env()  # UQ_METADATA_CONFIG
resolver = new_resolver(resolver_config)

try:
    catalogs = resolver.list_catalogs()
    schemas = resolver.list_schemas("sales")
    business_schemas = resolver.list_schemas("sales", include_system_schemas=False)
    result = resolver.list_tables("sales", "application")
    database_privileges = resolver.list_database_privileges("sales")
    for table in result.data:
        print(table.name)
finally:
    resolver.close()
```

策略包括 `GRAVITINO_ONLY`、`DIRECT_ONLY`、`GRAVITINO_THEN_DIRECT`。具体回退类别和 fail-closed
边界以[兼容矩阵](compatibility-matrix.md#错误与回退)为准。结果记录 `source`、`fallback` 和安全的
`fallback_reason`。

`GRAVITINO_THEN_DIRECT` 必须同时给出 direct 与 Gravitino Connection/metalake，缺项不会静默
降级。一个带 direct 的 resolver 对应一个逻辑 Catalog；未配置 catalog 时使用 canonical engine 名。
MySQL/Doris 默认列出当前身份可见的全部 database。`list_schemas` 默认包括来源可见系统库，显式
传 `False` 时过滤。Hive direct 只连接 HiveServer2。

库级权限使用独立模型：ClickHouse 直连返回能够确定的整库权限，Gravitino 路径的权限字段为
`None`。Distributed 建表能力同时要求可见 cluster、TABLE ENGINE 和全局 REMOTE 权限；
无法安全确认时为 `None`。调用方使用同一个 resolver 方法，不需要按元数据来源切换 API。

`CatalogPrivilegeClient` / `PrivilegeCatalogService` 使用当前身份请求权限，缓存不再包含额外路由维度。

Hive metadata direct source 复用 `HiveConfig` 和 HiveServer2 连接池，结果来源为 `JDBC`。
它不连接 metastore database，分区枚举返回 `UNAVAILABLE`，库级权限字段保持 `None`。

## 事件、连接池和关闭

```python
from unified_query_api.core.connection_pools import get_global_pools

pools = get_global_pools()
pools.add_listener(listener)
pools.start_leak_detection(interval=10, threshold=300)

try:
    ...
finally:
    pools.stop_leak_detection()
    pools.close_all_pools()
```

监听器异常不会影响查询结果；泄漏检测只告警，不强制关闭连接。应用应建立明确的关闭流程。

## 方法速查

| 类别 | 方法 |
| --- | --- |
| 查询 | `execute_query`、`query_first`、`query_page`、`query_iterator`、`query_consume` |
| 分析/更新 | `explain_query`、`execute_update` |
| 表 | `table_exists`、`describe_table`、`create_table` |
| 写入 | `insert_batch`、`insert_ids_batch`、`insert_roaring_bitmap` |
| Quick | `quick_query`、`quick_command`、`close_global_pools` |
| 元数据 | `list_schemas`、`list_tables`、`load_table`、`list_columns`、`list_partitions` |

完整签名见 [Python API](api/python-api.md)，连接管理见[连接池指南](guides/connection-pool.md)。
