# Changelog

本文件记录本项目的所有重要变更。

变更记录格式参考 [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)，
版本管理遵循 [Semantic Versioning](https://semver.org/spec/v2.0.0.html)。

## [Unreleased]

暂无未发布变更。

## [2.1.0] - 2026-09-03

### ✨ 新增

- Scala/Java 和 Python 增加 SQL resource estimate 能力，Go 保持元数据 SDK 边界不变；
- Gravitino 元数据支持 Hive `list`、`map`、`struct`、`union`、`unparsed` 和 `external` 类型对象的递归解析；
- Gravitino 表详情支持分区源列投影、统一 nullable 兼容和结构化错误诊断；
- 三端共享复杂类型 fixture，并以真实 Hive 3.1.3 + Gravitino 1.2.0 IT 验证 `ListTables`、
  `LoadTable` 和 `ListColumns`。

### 🔒 修复

- 修复 Go SDK 读取 Hive 复杂类型表时将合法 Gravitino type object 误报为
  `invalid Gravitino table detail response` 的问题；
- 修复 Python legacy 解析路径让结构化 type object 直接穿透 `data_type` 的问题；
- 统一三端对 nullable、类型别名、缺失字段和非零 Gravitino `code` 的 fail-closed 语义；
- mapping error 保留字段级原因和安全 cause，服务端错误保留脱敏后的 `type`、`message` 和 code；
- 为 Gravitino 成功响应增加 10 MiB 大小限制和 64 层类型嵌套限制。

### 📝 文档

- 更新三端 API、兼容矩阵和发布指南，记录复杂类型字符串规则、错误语义和资源边界。

## [2.0.0] - 2026-08-24

### ⚠️ 破坏性变更

#### Hive direct metadata 立即迁移到 HiveServer2
- Hive direct metadata 只通过 HiveServer2，`source=JDBC`，通道由 `metadataTransport=hiveserver2` 标识
- 移除直接读取 metastore database 的 provider、配置、导出和测试
- HS2 基线不提供 owner、location、Serde、完整 table properties、独立 partition keys 和分区实例；`listPartitions` 返回 `UNAVAILABLE`
- Go 统一使用 `metadatafactory.NewResolver(config)`，SDK 内部创建连接

#### 三端统一 Metadata Resolver
- Scala/Java、Python、Go 同步提供 resolver 级 direct、Gravitino 与先 Gravitino 后直连三种显式模式
- Resolver 新增 `ListCatalogs`，并统一逐层下钻 API
- `ListSchemas` 默认包含来源可见系统库，可显式过滤
- MySQL 和 Doris 默认枚举当前身份可见的全部 database
- 移除 `tenant_id`、额外路由字段、binding/source map 以及旧 factory 兼容入口
- 调用方不再构造 DSN 或注入数据库连接；Factory 创建并关闭自有驱动、连接和连接池

### ✨ 新增

#### HiveServer2 基础元数据迁移
- Scala、Python 和 Go 的 Hive direct metadata 改用 HiveServer2 `GetSchemas`、`GetTables`、`GetColumns`
- Hive direct 结果来源统一为 `JDBC`，并通过 `metadataTransport=hiveserver2` 标识通道
- Go HiveServer2 进入统一 `NewResolver` 入口
- Hive 库级权限保持三态未知，分区枚举明确返回 `UNAVAILABLE`

#### 五引擎直连元数据
- Scala/Java、Python 和 Go 统一支持 ClickHouse、Doris、MySQL、PostgreSQL 和 HiveServer2
- MySQL、Doris 按当前身份枚举可见 database，并支持继续完成表、列和库级权限下钻
- `ListDatabasePrivileges` 进入正式 Provider API，未知权限在三端均保持 `null`/`None`/`nil`
- ClickHouse、Doris、MySQL 生产元数据路径使用普通用户可访问的 `SHOW`/`CHECK GRANT` 接口

#### ClickHouse native TCP 协议支持（Python）
- 新增基于 `clickhouse-driver` 的 native TCP 连接池（默认端口 9000）
- `ClickHouseConfig` 支持 `native/tcp` 协议别名；quick 连接字符串入口按端口推断协议（8123/9000/9004）
- 支持 native 查询、更新、批量插入、流式查询和直连元数据查询
- 增加 native 参数绑定、连接池生命周期及真实容器工作流测试
- native IT 默认使用 ClickHouse `25.3.2.39` 的 Testcontainers 隔离容器，随机映射端口并在测试结束后自动清理

### 🔒 修复
- 修复 native 参数绑定中的字面 `%`、INSERT 数据语义和占位符数量问题
- 修复连接池关闭与归还连接的并发竞态，以及关闭时唤醒阻塞借连接线程
- 修复低权限 MySQL 用户无法在不读取系统权限表的情况下完成元数据下钻的问题

### ✨ 其他新增

#### Gravitino 元数据客户端（Scala + Python）
- 获取 catalogs、schemas、tables、columns 元数据
- 自定义 JSON 格式化（简单对象一行，数组元素换行）
- URL 路径自动 percent-encoding
- Basic Auth 认证支持
- 支持从 application.yml / .env 文件 / 代码传参初始化

#### CatalogPrivilegeClient 权限客户端（Scala + Python）
- 通过权限服务 API 获取当前身份可访问的数据库和表信息
- Bearer Token 认证
- 错误消息提取和去重统计

#### PrivilegeCatalogService 权限编排服务（Scala + Python）
- 组合 CatalogPrivilegeClient 和 ClickHouseMetadataClient
- 当前身份的数据库、表、字段三级查询
- 线程安全缓存（Scala: TrieMap, Python: dict + RLock）

#### ClickHouse HTTP 协议支持（Python）
- `ClickHouseHttpPool` 基于 clickhouse-connect 的 HTTP 连接池
- 自动识别 HTTP/MySQL 协议
- 归还连接时恢复默认 database 避免连接池污染
- `ProtocolHandler` 封装 HTTP 和 MySQL 协议差异

#### 配置管理重构
- Scala: 从 .properties 迁移到 application.yml 统一配置
- 支持文件系统优先、classpath 兜底的加载策略
- Python: 基于 pydantic-settings，支持 .env 文件和环境变量
- `DynamicEngineConfig` 支持从 Gravitino 元数据动态创建连接配置
- `ConfigStreamResolver` 安全管理 InputStream 资源

#### 连接池管理增强
- Scala: `register()` / `preloadPools()` 显式注册引擎配置
- Scala: `getPoolStats()` / `getAllPoolStats()` / `evictIdleConnections()` 统计和管理
- Python: `PoolStats` 数据类和 `get_pool_stats()` 方法
- 懒加载池创建，线程安全的 ConcurrentHashMap 实现

#### SQL 注入防护增强
- 标识符验证默认启用（Scala），白名单正则 `[A-Za-z_][A-Za-z0-9_]*`
- `validate_sql_type` 验证 SQL 数据类型
- `validateQualifiedName` 验证限定名（如 `database.table`）
- `escape_sql_string_literal` 转义字符串字面量
- Python: `enable_identifier_validation()` / `disable_identifier_validation()` 动态控制

#### JSON 工具
- Scala: `JsonUtils` 基于 Jackson 的自定义紧凑格式化
- Python: `compact_json` 基于标准库 json 的紧凑格式化
- 确保所有特殊字符正确转义

#### 批量插入优化（Python）
- `_insert_batch_parallel` 使用信号量控制并发
- 流式分批次，避免全量数据加载到内存
- 错误处理和连接归还

#### 测试用例
- 三端补充配置、连接池、查询、表操作、插入、元数据、权限和资源关闭测试
- 真实基础设施覆盖 Doris、ClickHouse、MySQL、PostgreSQL、HiveServer2 和 Gravitino

### 🔒 安全修复

#### 依赖安全升级
- Bouncy Castle 升级到 1.84（修复超危安全漏洞）
- Netty 升级到 4.1.135.Final（修复安全漏洞）
- Protobuf 升级到 3.25.5（修复 CVE-2024-7254）
- MySQL Connector 升级到 8.4.0
- Log4j2 升级到 2.25.4
- ClickHouse JDBC 升级到 0.7.1
- Jackson 升级到 2.17.0

#### 密码安全
- Scala `EngineConfig.toString` 使用 `password=***` 隐藏密码
- Python GravitinoClient 使用 Base64 编码的 Basic Auth
- CatalogPrivilegeClient 使用 Bearer Token 认证

#### SQL 注入防护
- 标识符验证默认启用
- SQL 类型验证阻止危险 token（`;`, `--`, `/*`, `*/`）
- COMMENT 字段安全转义
- URL 路径自动编码

### 🐛 问题修复

#### 连接管理
- 修复 HTTP 连接未归还连接池问题
- 修复 queryIterator 连接泄漏问题（使用 `java.lang.ref.Cleaner`）
- 修复 MySQL autocommit 污染连接池问题
- 修复多线程 insert_batch 内存物化问题

#### ClickHouse 事务
- 明确禁用 ClickHouse 事务管理
- 避免 commit/rollback 产生警告
- `supportsTransactions(engine) != ClickHouseEngine`

#### 配置加载
- 修复 DorisConfig 加载空密码 NullPointerException
- 修复 InputStream 资源安全管理（使用 `Using()`）
- 修复 Gravitino 错误消息过长（提取简短 message）

#### 数据操作
- 修复 createTableAsync 忽略 columns 参数
- 修复 insertBatchAsync 丢失库名问题
- 修复 HTTP params 参数被忽略问题

### 📝 文档

- 更新 Scala 业务方使用文档
- 更新 Python 业务方使用文档
- 更新 README.md（Scala 和 Python 版本）
- 添加 Gravitino 配置说明
- 添加安全修复文档
- 更新 CHANGELOG.md

### ⚠️ 注意事项

- 已移除 `clickhouse.properties` 和 `doris.properties`，统一使用 `application.yml`
- Maven 与 Python SDK 坐标同步升级为 `2.0.0`
- Go 2.0 包含独立的元数据 SDK。

## [1.1.0] - 2026-02-09

### ⚠️ 破坏性变更

- 表操作与插入 API 重构，默认参数收紧（调用方需显式传 `database`）
- Python SDK 移除业务驱动表管理相关接口（改为显式建表 + 批量插入）

### ✨ 变更

- Scala/Java/Python API 对齐并优化表操作、插入流程
- 补充 SQL 标识符安全工具与校验

### 🧪 测试

- 更新 Scala/Python 测试用例以适配新 API

### 📝 文档

- 更新各语言 API 文档与指南，修正文档一致性问题

## [1.0.0] - 2026-02-06

### 🎉 首次正式发布

Unified Query 1.0.0 是第一个正式版本，提供跨多个 OLAP 引擎的统一数据库操作能力。

### ✨ 核心特性

#### 多引擎支持
- 统一接口操作 Apache Doris 和 ClickHouse
- 引擎无关的业务逻辑
- 灵活的引擎配置（基于 .properties 文件）

#### 异步执行
- 所有操作返回 `Future[T]`，支持高并发场景
- 非阻塞 I/O 设计
- 可配置执行上下文

#### 连接池管理
- 基于 HikariCP 5.1.0 的高性能连接池
- 每个引擎独立的连接池配置
- 自动连接获取和释放
- 线程安全保证

#### 批量插入优化
- 优化的批量数据插入实现
- 支持 RoaringBitmap 大规模整数插入
- 可配置批次大小和并行度
- 内存高效的流式处理

#### 流式查询处理
- 基于迭代器的流式数据处理
- 避免大结果集内存溢出
- 支持逐行消费模式
- 自动资源管理（AutoCloseable）

#### 双语言支持
- Scala/Java 原生库
- Python SDK（独立实现）
- 跨语言 API 一致性

### 📦 技术栈

**Scala/Java 版本:**
- Scala 2.13.12 + Java 11
- Maven 构建工具
- HikariCP 5.1.0 - 连接池管理
- RoaringBitmap 0.8.13 - 位图数据结构
- MySQL Connector 8.0.33 - Doris 连接
- Log4j2 2.20.0 - 日志框架

**Python 版本:**
- Python 3.12+
- UV 包管理
- mysql-connector-python - 数据库连接
- pyroaring - RoaringBitmap 支持
- pydantic - 数据验证

### 🏗️ 项目结构

- **connector/** - 连接与引擎定义
  - ConnectionPools.scala - 连接池管理
  - Engines.scala - 引擎定义
- **config/** - 配置加载
  - EngineConfig.scala - 配置文件解析
- **operations/** - 数据库操作
  - QueryOperations.scala - 查询操作
  - TableOperations.scala - DDL 操作
  - InsertOperations.scala - DML 批量插入
  - EngineHelper.scala - 工具方法
- **utils/** - 统一入口
  - EngineUtils.scala - Facade 模式统一接口
- **python/** - Python SDK 实现
  - unified_query_api/ - Python 包
  - tests/ - Python 测试

### 📚 文档

- 完整的 API 文档（Scala、Java、Python）
- 功能指南（连接池管理、RoaringBitmap 插入、业务驱动表管理）
- 项目协作指南（CLAUDE.md）
- README 文档（中英文）

### 🔧 配置文件

- doris.properties - Doris 引擎配置
- clickhouse.properties - ClickHouse 引擎配置
- hikari.properties - 连接池配置
- log4j2.properties - 日志配置

---

## 反馈和贡献

请通过项目仓库的 Issue 反馈问题和建议。
