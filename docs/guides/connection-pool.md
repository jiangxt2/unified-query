# 连接池使用指南

## 总则

- 复用 SDK 的 pool manager，不在业务代码中绕过它创建临时连接；
- 借出的连接或流式迭代器必须在所有成功、失败和提前终止路径归还；
- 应用启动阶段注册配置，关闭阶段显式关闭 pool；
- 统计、预热和泄漏检测用于诊断，不是可用性保证。

## JVM 连接池

Scala/Java 统一使用 HikariCP。`EngineUtils` 内部持有一个共享 `ConnectionPools`：

```scala
EngineUtils.register(MySQLEngine, mysqlConfig)
EngineUtils.register(PostgreSQLEngine, postgresqlConfig)

EngineUtils.preloadPools(Seq(
  MySQLEngine -> mysqlConfig,
  PostgreSQLEngine -> postgresqlConfig
))
```

公开生命周期方法：

| 方法 | 说明 |
| --- | --- |
| `register` / `registerEngine` | 注册或替换引擎配置 |
| `getSharedPools` | 获取共享 manager |
| `preloadPools` | 初始化给定配置的 pools |
| `getPoolStats` / `getAllPoolStats` | 统计 |
| `getActiveEngines` / `hasPool` | 已注册状态 |
| `evictIdleConnections` | 清理指定引擎空闲连接 |
| `closePool` / `closeAllPools` | 关闭一个或全部 pool |
| `registerShutdownHook` | 幂等注册关闭钩子 |

`getSharedPools` 主要用于 metadata resolver 复用同一物理配置。不要在 resolver 存活期间将同一
engine key 重新注册到另一物理目标。

### JVM 流式查询

```scala
val rows = EngineUtils.queryIterator(
  PostgreSQLEngine,
  "SELECT id, payload FROM events",
  fetchSize = 1000
)

try rows.foreach(process)
finally rows.close()
```

迭代器耗尽或关闭后才归还连接。PostgreSQL server-side cursor 会在这段时间持有事务快照。
`queryConsumeAsync` 由 SDK 在回调完成或失败后关闭资源。

### JVM 配置

公共 Hikari 参数来自 `src/main/resources/hikari.properties`。各 `EngineConfig` 可以设置只读、
初始化 SQL、超时和 datasource properties。敏感 datasource properties 不进入 JDBC URL。

Hive truststore 密码通过受保护的 datasource property 传递，不写入 JDBC URL 或日志。Hive
standalone JDBC 不打入核心 fat JAR。

## Python 连接池

Python 按引擎和协议使用现有 pool 实现，不存在统一的 `PooledConnector` 类型。Connector 默认
使用全局 `ConnectionPools`，也可以注入 manager：

```python
from unified_query_api.core.connection_pools import ConnectionPools

with ConnectionPools() as pools:
    connector = MysqlConnector(mysql_config, pool_manager=pools)
    rows, columns, duration_ms = connector.execute_query("SELECT 1")
```

外层 `ConnectionPools` 上下文会关闭 manager；`BaseConnector.__exit__` 当前不关闭 pool 或流式
迭代器，因此不要把 `with connector` 当作资源关闭边界。普通操作仍会在调用内部借还连接。

优先通过 connector 执行操作。必须直接借连接时成对调用：

```python
connection = pools.get_connection(engine_type, config)
try:
    ...
finally:
    pools.return_connection(engine_type, connection)
```

不要把底层连接的 `close()` 当作通用“归还到池”；不同协议实现的连接所有权不同。

### Python pool key

pool 至少按 engine、host、port、database 区分，并按协议、schema、认证方式或 username 增加
身份维度。相同地址的不同账号不会故意共享同一 pool。

```python
stats = pools.get_pool_stats(
    EngineType.POSTGRESQL,
    host="postgresql.example.internal",
    port=5432,
    database="application",
)
all_stats = pools.get_all_pool_stats()
```

未给 endpoint 时，`get_pool_stats` 返回该 engine 的第一个匹配 pool，主要用于向后兼容；精确
诊断应传 host、port、database。

### 事件与泄漏检测

```python
pools.add_listener(listener)
pools.start_leak_detection(interval=10, threshold=300)

try:
    ...
finally:
    pools.stop_leak_detection()
```

单位均为秒。检测线程按 interval 扫描，超过 threshold 的租约记录 warning；不会抢占或关闭业务
连接。重复启动无副作用。Listener 异常被记录但不传播。

## 关闭策略

JVM：

```scala
EngineUtils.closeAllPools()
```

Python：

```python
from unified_query_api import close_global_pools

close_global_pools()
```

显式创建的 Python manager 使用 `close_all_pools()` 或上下文管理器。关闭后的 manager 不应重用；
需要新生命周期时创建新实例。

## 故障排查

### Pool 耗尽

- 检查未耗尽或未关闭的流式迭代器；
- 检查业务回调是否在持有连接期间执行慢外部调用；
- 检查 pool key 是否因动态账号、schema 或协议产生过多 pools；
- 再依据真实并发和数据库容量调整 pool 大小，不凭固定推荐值修改。

### 连接初始化失败

- 核对引擎、协议、端口、database/schema 和驱动；
- 核对 TLS、证书和认证模式；
- 不在日志中输出 password、DSN 或完整 JDBC URL；
- Hive 不尝试从 PLAIN 自动降级到 NOSASL。

### 长时间连接

- Python 启用泄漏检测并查看 query event 的 wait/duration；
- JVM 检查 Hikari stats 和流式迭代器关闭路径；
- JVM PostgreSQL 注意 server-side cursor 事务；
- 不以直接强制关闭连接掩盖资源生命周期问题。

## 静态和运行时验证入口

```bash
# JVM 对应套件
mvn test -Dsuites=com.portofino.unifiedquery.connector.ConnectionPoolSuite

# Python pool 单元测试
cd python
uv run --extra dev pytest -q \
  tests/unit/test_connection_pools_concurrency.py \
  tests/unit/test_connection_pools_key.py \
  tests/unit/test_leak_detection.py
```

真实基础设施连接池验证属于集成测试，应按测试计划只运行一次并保留日志。文档修改本身不触发
容器测试。

## 相关文档

- [Scala API](../api/scala-api.md)
- [Python API](../api/python-api.md)
- [兼容矩阵](../compatibility-matrix.md)
